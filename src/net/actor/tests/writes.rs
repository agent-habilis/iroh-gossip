use super::*;

/// Pushes `count` payloads of `len` bytes for `topic` into a large queue.
fn queue_payloads(topic: TopicId, count: usize, len: usize) -> QueueLease {
    let mut queue = SendQueue::new(64 << 20);
    for _ in 0..count {
        let message = ProtoMessage {
            topic,
            message: TopicMessage::test_gossip(len),
        };
        assert!(matches!(queue.send(message), Pushed::Queued));
    }
    queue.lease()
}

/// A write that makes no progress for the write timeout closes the connection.
///
/// The peer never reads, so flow control blocks every write once the
/// receive window is full. The writer never ended.
#[tokio::test]
#[traced_test]
async fn stalled_write_closes_the_connection() -> Result {
    let pair = TestPair::new(1).await?;
    let (conn, peer_conn) = pair.connect().await?;
    let topic: TopicId = blake3::hash(b"stalled").into();
    // More than the windows of the peer, which reads nothing.
    let queue_lease = queue_payloads(topic, 200, 60_000);
    let send_loop = SendLoop::new(
        conn,
        queue_lease,
        TEST_FRAME_LIMIT,
        unset_streams(),
        Vec::new(),
    );
    let result = timeout(wire::WRITE_TIMEOUT * 5, send_loop.run())
        .await
        .std_context("the writer never ended")?;
    assert!(
        matches!(result, Err(wire::WriteError::Stalled { .. })),
        "{result:?}"
    );
    closed_with(&peer_conn, conn::CLOSE_STALLED).await
}

/// A peer that reads one frame slower than the write timeout keeps the connection.
///
/// The timeout counts the time without progress, not the time of a frame.
#[tokio::test]
#[traced_test]
async fn slow_reader_keeps_the_connection() -> Result {
    let pair = TestPair::new(1).await?;
    let (conn, peer_conn) = pair.connect().await?;
    let topic: TopicId = blake3::hash(b"slow").into();
    // At most 64 KiB per 300 ms, the reader needs over 14 s. The sender buffers about
    // 1.25 MB ahead of it, so its write of the frame takes over 8 s, over the write timeout.
    let (count, len) = (1, 3_000_000);
    let queue_lease = queue_payloads(topic, count, len);
    let send_loop = SendLoop::new(conn, queue_lease, 4 << 20, unset_streams(), Vec::new());
    let send = AbortOnDropHandle::new(spawn(async move { send_loop.run().await }));

    let start = Instant::now();
    let mut stream = peer_conn.accept_uni().await.std_context("accept")?;
    let mut chunk = vec![0u8; 64 * 1024];
    let mut read = 0;
    while read < count * len {
        tokio::time::sleep(Duration::from_millis(300)).await;
        read += stream
            .read(&mut chunk)
            .await
            .std_context("read")?
            .std_context("the stream ended early")?;
    }
    assert!(
        start.elapsed() > wire::WRITE_TIMEOUT,
        "the reader was not slow"
    );
    let result = timeout(Duration::from_secs(5), send)
        .await
        .std_context("the writer did not end")?
        .std_context("send task")?;
    assert!(result.is_ok(), "{result:?}");
    Ok(())
}

/// The topics of the messages in the queue to `peer`, and whether each is a `Join`.
async fn queued_messages(
    actor: &Actor,
    peer: EndpointId,
) -> Vec<(TopicId, hyparview::Message<EndpointId>)> {
    let queue = &actor.state.peers.get(&peer).expect("the peer").queue;
    let mut reader = queue.try_reader().expect("no writer reads the queue");
    let mut messages = Vec::new();
    while !reader.is_empty() {
        reader.wait_next().await;
        if let queue::QueueItem::Message(item) = reader.current().expect("an item") {
            if let TopicMessage::Swarm(message) = &item.message.message {
                messages.push((item.message.topic, message.clone()));
            }
        }
        reader.advance();
    }
    messages
}

/// A topic that quits while the dial of a peer runs sends that peer no `Join`.
#[tokio::test]
#[traced_test]
async fn a_quit_drops_the_queued_join_of_its_topic() -> Result {
    let mut actor = t_actor().await?;
    let peer = SecretKey::generate().public();
    let (quit, kept): (TopicId, TopicId) =
        (blake3::hash(b"quit").into(), blake3::hash(b"kept").into());
    for topic in [quit, kept] {
        let join = ProtoCommand::Join(vec![peer]);
        actor.handle_in_event(InEvent::Command(topic, join), Instant::now());
    }
    assert!(actor.state.dialer.is_dialing(peer), "the premise");

    actor.state.quit_queue.push_back(quit);
    actor.process_quit_queue(Instant::now());

    let messages = queued_messages(&actor, peer).await;
    assert!(
        matches!(&messages[..], [(topic, hyparview::Message::Join(_))] if *topic == kept),
        "{messages:?}"
    );
    Ok(())
}

/// The `Disconnect` of a quit stays queued, without the messages before it.
#[tokio::test]
#[traced_test]
async fn a_quit_keeps_the_disconnect_of_its_topic() -> Result {
    let mut actor = t_actor().await?;
    let peer = SecretKey::generate().public();
    let topic: TopicId = blake3::hash(b"quit").into();
    let now = Instant::now();
    actor.handle_in_event(InEvent::Command(topic, ProtoCommand::Join(vec![])), now);
    let join = ProtoMessage {
        topic,
        message: TopicMessage::Swarm(hyparview::Message::Join(None)),
    };
    // The answer is a `Neighbor`, which waits for the dial.
    actor.handle_in_event(InEvent::RecvMessage(peer, join), now);

    actor.state.quit_queue.push_back(topic);
    actor.process_quit_queue(Instant::now());

    let messages = queued_messages(&actor, peer).await;
    assert!(
        matches!(
            &messages[..],
            [
                (_, hyparview::Message::ShuffleReply(_)),
                (_, hyparview::Message::Disconnect(_))
            ]
        ),
        "{messages:?}"
    );
    Ok(())
}

/// A peer at its stream limit loses the connection after the open timeout.
///
/// It accepts no stream, so no stream of ours ends, and the peer never
/// raises its stream limit.
#[tokio::test]
#[traced_test]
async fn stream_limit_closes_the_connection() -> Result {
    let pair = TestPair::new(1).await?;
    let (conn, peer_conn) = pair.connect().await?;
    let mut queue = SendQueue::new(64 << 20);
    for i in 0..1000u32 {
        let topic: TopicId = blake3::hash(&i.to_be_bytes()).into();
        assert!(matches!(queue.send(join_message(topic, 0)), Pushed::Queued));
    }
    let send_loop = SendLoop::new(
        conn,
        queue.lease(),
        TEST_FRAME_LIMIT,
        unset_streams(),
        Vec::new(),
    );
    let result = timeout(wire::OPEN_TIMEOUT * 5, send_loop.run())
        .await
        .std_context("the writer never ended")?;
    assert!(
        matches!(result, Err(wire::WriteError::OpenStalled { .. })),
        "{result:?}"
    );
    closed_with(&peer_conn, conn::CLOSE_STALLED).await
}

/// A send to a peer that its topic does not want finishes the stream of that topic.
///
/// Topic `other` answers a duplicate payload from a non-neighbor with a `Prune`,
/// which is no membership event. Topic `kept` keeps the queue open.
#[tokio::test]
#[traced_test]
async fn send_to_an_unwanted_peer_finishes_its_stream() -> Result {
    let mut actor = t_actor().await?;
    let peer = SecretKey::generate().public();
    let mut state = open_peer(queue::MIN_QUEUE_SIZE);
    let _lease = state
        .handle_connection(Side::Server, 1)
        .expect("an accepted connection takes the lease");
    actor.state.peers.insert(peer, state);
    let (kept, other): (TopicId, TopicId) =
        (blake3::hash(b"kept").into(), blake3::hash(b"other").into());
    let now = Instant::now();
    for topic in [kept, other] {
        actor.handle_in_event(InEvent::Command(topic, ProtoCommand::Join(vec![])), now);
    }
    let join = ProtoMessage {
        topic: kept,
        message: TopicMessage::Swarm(hyparview::Message::Join(None)),
    };
    actor.handle_in_event(InEvent::RecvMessage(peer, join), now);
    let payload = ProtoMessage {
        topic: other,
        message: TopicMessage::test_payload(Bytes::from_static(b"twice")),
    };
    actor.handle_in_event(InEvent::RecvMessage(peer, payload.clone()), now);
    actor.handle_in_event(InEvent::RecvMessage(peer, payload), now);

    let queue = &actor.state.peers.get(&peer).expect("the peer").queue;
    let mut reader = queue.try_reader().expect("no writer reads the queue");
    let mut items = Vec::new();
    while !reader.is_empty() {
        reader.wait_next().await;
        items.push(match reader.current().expect("an item") {
            queue::QueueItem::Message(item) => (item.message.topic, false),
            queue::QueueItem::Finish(topic) => (*topic, true),
        });
        reader.advance();
    }
    assert_eq!(items.last(), Some(&(other, true)), "{items:?}");
    assert_eq!(
        items[items.len() - 2],
        (other, false),
        "the prune comes first"
    );
    assert!(
        !items.contains(&(kept, true)),
        "the kept topic got a finish"
    );
    Ok(())
}

/// The sent counters count only the messages that a send queue took.
///
/// Nobody reads the queue, so a burst fills its data section. The broadcast whose
/// payload the queue drops adds to `msgs_dropped`, and not to the sent counters.
#[tokio::test]
#[traced_test]
async fn dropped_payload_is_not_counted_as_sent() -> Result {
    let mut actor = t_actor().await?;
    let peer = SecretKey::generate().public();
    let mut state = open_peer(queue::MIN_QUEUE_SIZE);
    let _lease = state
        .handle_connection(Side::Server, 1)
        .expect("an accepted connection takes the lease");
    actor.state.peers.insert(peer, state);
    let topic: TopicId = blake3::hash(b"dropped is not sent").into();
    let now = Instant::now();
    actor.handle_in_event(InEvent::Command(topic, ProtoCommand::Join(vec![])), now);
    let join = ProtoMessage {
        topic,
        message: TopicMessage::Swarm(hyparview::Message::Join(None)),
    };
    actor.handle_in_event(InEvent::RecvMessage(peer, join), now);

    let metrics = actor.state.metrics.clone();
    let sent = || {
        (
            metrics.msgs_data_sent.get(),
            metrics.msgs_data_sent_size.get(),
        )
    };
    for i in 0u32..1000 {
        let before = sent();
        let content = Bytes::from([vec![7u8; 1000], i.to_be_bytes().to_vec()].concat());
        let broadcast = ProtoCommand::Broadcast(content, Scope::Swarm);
        actor.handle_in_event(InEvent::Command(topic, broadcast), now);
        if metrics.msgs_dropped.get() > 0 {
            assert_eq!(metrics.msgs_dropped.get(), 1);
            assert_eq!(sent(), before, "the dropped payload counts as sent");
            return Ok(());
        }
        assert_eq!(sent().0, before.0 + 1, "a queued payload is not counted");
    }
    panic!("no payload dropped");
}

/// The node later announces a payload that a full queue dropped.
///
/// Nobody reads the queue to the neighbor, so a burst fills its data section and
/// drops the last payload. Plumtree notes the drop, and announces the payload
/// when its timer runs. The peer stays, and no announcement goes out at once.
#[tokio::test]
#[traced_test]
async fn dropped_payload_is_announced_later() -> Result {
    let mut actor = t_actor().await?;
    let peer = SecretKey::generate().public();
    let mut state = open_peer(queue::MIN_QUEUE_SIZE);
    let lease = state
        .handle_connection(Side::Server, 1)
        .expect("an accepted connection takes the lease");
    actor.state.peers.insert(peer, state);
    let topic: TopicId = blake3::hash(b"dropped payload").into();
    let now = Instant::now();
    actor.handle_in_event(InEvent::Command(topic, ProtoCommand::Join(vec![])), now);
    let join = ProtoMessage {
        topic,
        message: TopicMessage::Swarm(hyparview::Message::Join(None)),
    };
    actor.handle_in_event(InEvent::RecvMessage(peer, join), now);
    assert!(actor
        .proto
        .neighbors(&topic)
        .any(|neighbor| *neighbor == peer));

    // Broadcast until the queue drops a payload. The last one is the dropped one.
    let mut content = Bytes::new();
    for i in 0u32..1000 {
        if actor.state.metrics.msgs_dropped.get() > 0 {
            break;
        }
        content = Bytes::from([vec![7u8; 1000], i.to_be_bytes().to_vec()].concat());
        let broadcast = ProtoCommand::Broadcast(content.clone(), Scope::Swarm);
        actor.handle_in_event(InEvent::Command(topic, broadcast), now);
    }
    assert_eq!(
        actor.state.metrics.msgs_dropped.get(),
        1,
        "no payload dropped"
    );
    assert_eq!(
        actor.state.metrics.peers_send_queue_full.get(),
        0,
        "peer aborted"
    );
    let id = plumtree::MessageId::from_content(&content);

    // The writer reads what the queue holds: payloads, and no announcement.
    let mut reader = lease.lock().await;
    assert!(announced(&mut reader).await.is_empty(), "announced at once");

    // The announcement comes with the timers.
    for tick in 1..=3u32 {
        let at = now + Duration::from_millis(1500) * tick;
        while let Some((_, timer)) = actor.state.timers.pop_before(at) {
            actor.handle_in_event(InEvent::TimerExpired(timer), at);
        }
    }
    assert_eq!(announced(&mut reader).await, vec![id]);
    assert!(actor.state.peers.contains_key(&peer));
    assert_eq!(
        actor.state.metrics.peers_send_queue_full.get(),
        0,
        "peer aborted"
    );
    Ok(())
}

/// Takes the queued messages of `reader`, and returns the ids that its announcements name.
async fn announced(reader: &mut queue::QueueReader) -> Vec<plumtree::MessageId> {
    let mut ids = Vec::new();
    while let Ok(true) = timeout(Duration::from_millis(20), reader.wait_next()).await {
        let message = &reader
            .current_message()
            .expect("next found it")
            .message
            .message;
        if let TopicMessage::Gossip(plumtree::Message::IHave(ihaves)) = message {
            ids.extend(ihaves.iter().map(|ihave| ihave.id));
        }
        reader.advance();
    }
    ids
}

/// A message that the writer gives up is no progress of the peer.
#[tokio::test]
#[traced_test]
async fn a_message_that_the_writer_gives_up_did_not_leave() -> Result {
    let pair = TestPair::new(1).await?;
    let (conn, peer_conn) = pair.connect().await?;
    let topic: TopicId = blake3::hash(b"given_up").into();
    let mut queue = SendQueue::new(queue::MIN_QUEUE_SIZE);
    // Over the limit of the writer, so it writes no byte of it.
    for message in [join_message(topic, 4096), join_message(topic, 0)] {
        assert!(matches!(queue.send(message), Pushed::Queued));
    }
    let send_loop = SendLoop::new(conn, queue.lease(), 1024, unset_streams(), Vec::new());
    let _send = AbortOnDropHandle::new(spawn(async move { send_loop.run().await }));

    let mut stream = peer_conn.accept_uni().await.std_context("accept")?;
    let mut buffer = BytesMut::new();
    wire::StreamHeader::read(&mut stream, &mut buffer, TEST_FRAME_LIMIT)
        .await
        .std_context("read header")?;
    let read: Option<TopicMessage> = wire::read_message(&mut stream, &mut buffer, TEST_FRAME_LIMIT)
        .await
        .std_context("read frame")?;
    assert!(read.is_some(), "the small message came");
    // What a small one takes in a queue, from a queue with only that.
    let alone = SendQueue::new(queue::MIN_QUEUE_SIZE);
    assert!(matches!(alone.send(join_message(topic, 0)), Pushed::Queued));
    let mut reader = alone.try_reader().expect("no writer reads the queue");
    reader.wait_next().await;
    reader.written();
    let small = alone.left_bytes();
    let ended = async {
        while queue.left_bytes() < small {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    timeout(Duration::from_secs(5), ended)
        .await
        .std_context("the writer did not end the message")?;
    assert_eq!(queue.left_bytes(), small, "only the written one");
    Ok(())
}

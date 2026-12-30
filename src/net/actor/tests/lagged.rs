use super::*;

/// When the queue of a subscriber overflows, next to the two links that change.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Overflow {
    /// The events of the links are lost.
    AfterTheLinks,
    /// Only messages are lost.
    BeforeTheLinks,
    /// The events of the links are lost, and the subscriber has read nothing yet.
    BeforeTheFirstRead,
}

/// The events that wait for a subscriber, without the messages.
async fn link_events(events: &mut GossipReceiver) -> Result<Vec<Event>> {
    let mut out = Vec::new();
    while let Ok(event) = timeout(Duration::from_millis(200), events.try_next()).await {
        let event = event?.expect("the subscription is open");
        if !matches!(event, Event::Received(_)) {
            out.push(event);
        }
    }
    Ok(out)
}

/// Ends the link to one peer, starts the link to another one, and overflows the queue of a
/// subscriber. The events that the subscriber reads must add up to the neighbors of the topic:
/// each peer comes one time, and only a peer that came can leave.
async fn the_links_add_up_after(overflow: Overflow, end: fn(EndpointId) -> InEvent) -> Result {
    let mut actor = t_actor().await?;
    let topic: TopicId = [1; 32].into();
    let [stays, leaves, comes] = [(); 3].map(|()| SecretKey::generate().public());
    let now = Instant::now();
    let join = |peer| InEvent::RecvMessage(peer, join_message(topic, 0));

    let (_commands_tx, commands_rx) = tokio::sync::mpsc::channel(1);
    let (events_tx, events_rx) = tokio::sync::mpsc::channel(1);
    let (registered, _registered_rx) = tokio::sync::oneshot::channel();
    // The publisher that keeps the topic while it has no subscriber.
    let handles = TopicHandles::default();
    let _events = handles.events.subscribe();
    actor.state.topics.insert(topic, handles);
    actor.handle_in_event(InEvent::Command(topic, ProtoCommand::Join(vec![])), now);
    for peer in [stays, leaves] {
        actor.handle_in_event(join(peer), now);
    }
    let subscribe = Join {
        topic_id: topic,
        bootstrap: Default::default(),
        lazy_only: false,
        events_tx,
        commands_rx,
        registered,
    };
    actor.on_join(subscribe, now);
    let mut events = GossipReceiver::new(events_rx);
    let mut read = Vec::new();
    if overflow != Overflow::BeforeTheFirstRead {
        read = link_events(&mut events).await?;
        assert_eq!(read.len(), 2, "a new subscriber hears of each neighbor");
    }

    // The subscriber does not run until it is read below.
    let links_first = overflow != Overflow::BeforeTheLinks;
    for links in [links_first, !links_first] {
        if links {
            actor.handle_in_event(end(leaves), now);
            actor.handle_in_event(join(comes), now);
            continue;
        }
        for _ in 0..1000 {
            let message = ProtoEvent::Received(plumtree::GossipEvent {
                content: Bytes::from_static(b"message"),
                delivered_from: stays,
                scope: proto::DeliveryScope::Neighbors,
            });
            let sent = actor.state.topics[&topic].events.send(message);
            sent.std_context("a subscriber is there")?;
        }
    }
    read.extend(link_events(&mut events).await?);

    assert!(
        read.contains(&Event::Lagged),
        "no event was lost, so this test shows nothing: {read:?}"
    );
    let mut known = BTreeSet::new();
    for event in &read {
        match event {
            Event::NeighborUp(peer) => assert!(known.insert(*peer), "came again: {read:?}"),
            Event::NeighborDown(peer) => assert!(known.remove(peer), "never came: {read:?}"),
            _ => {}
        }
    }
    assert_eq!(
        known,
        BTreeSet::from([stays, comes]),
        "the subscriber knows other neighbors than the topic has"
    );
    Ok(())
}

/// The connection to the peer ends.
fn disconnect(peer: EndpointId) -> InEvent {
    InEvent::PeerDisconnected(peer)
}

/// The application drops the link to the peer.
fn leave(peer: EndpointId) -> InEvent {
    InEvent::Command([1; 32].into(), ProtoCommand::LeavePeers(vec![peer]))
}

/// A subscriber that reads too slowly misses events, and the end or the start of a link can be
/// among them. Nobody sends it again. The subscriber still hears of the peer that left and of
/// the peer that came.
#[tokio::test]
#[traced_test]
async fn a_subscriber_that_missed_the_events_of_two_links_still_hears_of_them() -> Result {
    the_links_add_up_after(Overflow::AfterTheLinks, disconnect).await
}

/// The same for a link that the application dropped with `leave_peers`.
#[tokio::test]
#[traced_test]
async fn a_subscriber_that_missed_the_end_of_a_left_link_still_hears_of_it() -> Result {
    the_links_add_up_after(Overflow::AfterTheLinks, leave).await
}

/// The events of the links wait in the queue behind the lost messages. The subscriber hears of
/// each link one time.
#[tokio::test]
#[traced_test]
async fn a_subscriber_that_missed_messages_hears_of_each_link_one_time() -> Result {
    the_links_add_up_after(Overflow::BeforeTheLinks, disconnect).await
}

/// The neighbors change between the request to subscribe and the first read.
#[tokio::test]
#[traced_test]
async fn a_subscriber_that_missed_events_at_its_start_knows_the_neighbors() -> Result {
    the_links_add_up_after(Overflow::BeforeTheFirstRead, disconnect).await
}

/// A new subscriber hears of the neighbors in the order in which the links started.
#[tokio::test]
#[traced_test]
async fn a_new_subscriber_hears_of_the_neighbors_in_the_order_of_their_links() -> Result {
    let mut actor = t_actor().await?;
    let topic: TopicId = [1; 32].into();
    let mut peers = [(); 3].map(|()| SecretKey::generate().public());
    // The reverse of the order of the ids.
    peers.sort_by(|a, b| b.cmp(a));
    let now = Instant::now();

    let handles = TopicHandles::default();
    let _events = handles.events.subscribe();
    actor.state.topics.insert(topic, handles);
    actor.handle_in_event(InEvent::Command(topic, ProtoCommand::Join(vec![])), now);
    for peer in peers {
        actor.handle_in_event(InEvent::RecvMessage(peer, join_message(topic, 0)), now);
    }
    let (_commands_tx, commands_rx) = tokio::sync::mpsc::channel(1);
    let (events_tx, events_rx) = tokio::sync::mpsc::channel(1);
    let (registered, _registered_rx) = tokio::sync::oneshot::channel();
    let subscribe = Join {
        topic_id: topic,
        bootstrap: Default::default(),
        lazy_only: false,
        events_tx,
        commands_rx,
        registered,
    };
    actor.on_join(subscribe, now);

    let read = link_events(&mut GossipReceiver::new(events_rx)).await?;
    assert_eq!(read, peers.map(Event::NeighborUp));
    Ok(())
}

/// What a subscriber of a node built by `builder` reads, when `sent` messages come to the topic
/// while the subscriber is not scheduled: the number of messages, and whether it lagged.
async fn read_after_a_burst(builder: crate::net::Builder, sent: usize) -> Result<(usize, bool)> {
    let endpoint = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .bind()
        .await?;
    let (mut actor, _to_actor) = Actor::new(
        endpoint,
        builder.config,
        Default::default(),
        Default::default(),
    );
    let topic: TopicId = [1; 32].into();
    let (_commands_tx, commands_rx) = tokio::sync::mpsc::channel(1);
    let (events_tx, events_rx) = tokio::sync::mpsc::channel(1);
    let (registered, _registered_rx) = tokio::sync::oneshot::channel();
    let subscribe = Join {
        topic_id: topic,
        bootstrap: Default::default(),
        lazy_only: false,
        events_tx,
        commands_rx,
        registered,
    };
    actor.on_join(subscribe, Instant::now());

    for _ in 0..sent {
        let message = ProtoEvent::Received(plumtree::GossipEvent {
            content: Bytes::from_static(b"message"),
            delivered_from: SecretKey::from_bytes(&[1; 32]).public(),
            scope: proto::DeliveryScope::Neighbors,
        });
        let delivered = actor.state.topics[&topic].events.send(message);
        delivered.std_context("a subscriber is there")?;
    }

    let mut events = GossipReceiver::new(events_rx);
    let (mut messages, mut lagged) = (0, false);
    while let Ok(event) = timeout(Duration::from_millis(200), events.try_next()).await {
        match event?.expect("the subscription is open") {
            Event::Received(_) => messages += 1,
            Event::Lagged => lagged = true,
            other => panic!("unexpected event {other:?}"),
        }
    }
    Ok((messages, lagged))
}

/// The queue of a topic holds 256 events unless the builder says otherwise.
#[tokio::test]
#[traced_test]
async fn a_burst_over_the_default_topic_event_capacity_makes_a_subscriber_lag() -> Result {
    let read = read_after_a_burst(Gossip::builder(), 700).await?;
    assert_eq!(read, (256, true));
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_set_topic_event_capacity_holds_a_burst_over_the_default() -> Result {
    let builder = Gossip::builder().topic_event_capacity(1024);
    let read = read_after_a_burst(builder, 700).await?;
    assert_eq!(read, (700, false));
    Ok(())
}

/// The queue cannot hold zero events.
#[tokio::test]
#[traced_test]
async fn a_topic_event_capacity_of_zero_counts_as_one() -> Result {
    let builder = Gossip::builder().topic_event_capacity(0);
    let read = read_after_a_burst(builder, 3).await?;
    assert_eq!(read, (1, true));
    Ok(())
}

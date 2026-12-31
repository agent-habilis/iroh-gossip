//! The room of a topic: what a sender reads to pace itself.

use super::*;
use crate::{
    api::{SendRoom, SendRoomWatch},
    net::stall::{STALL_AFTER, STALL_MIN_BYTES},
};

/// An actor with 1 topic and `N` eager peers whose queues nothing reads.
///
/// No network: the peers join by received messages.
async fn t_room<const N: usize>() -> Result<(Actor, TopicId, [EndpointId; N])> {
    let topic: TopicId = blake3::hash(b"room").into();
    let mut actor = t_actor().await?;
    actor.state.send_queue_size = queue::MIN_QUEUE_SIZE;
    actor.state.topics.insert(topic, TopicHandles::default());
    // A subscriber keeps the topic, which the actor quits otherwise.
    let events = actor.state.topics[&topic].events.subscribe();
    std::mem::forget(events);
    let join = ProtoCommand::Join(vec![]);
    actor.handle_in_event(InEvent::Command(topic, join), Instant::now());
    let mut peers = Vec::new();
    for id in 0..N {
        let peer = SecretKey::generate().public();
        let mut state = open_peer(queue::MIN_QUEUE_SIZE);
        let _lease = state
            .handle_connection(Side::Server, id)
            .expect("an accepted connection takes the lease");
        actor.state.peers.insert(peer, state);
        let join = join_message(topic, 0);
        actor.handle_in_event(InEvent::RecvMessage(peer, join), Instant::now());
        peers.push(peer);
    }
    assert_eq!(actor.proto.eager_peers(&topic).count(), N, "all eager");
    let peers: [EndpointId; N] = peers.try_into().expect("N peers");
    drain_all(&actor, &peers).await;
    Ok((actor, topic, peers))
}

fn room(actor: &Actor, topic: TopicId) -> SendRoom {
    actor.state.topics[&topic].room.borrow().clone()
}

/// Queues data to `peer` until its queue is busy.
fn fill(actor: &Actor, topic: TopicId, peer: EndpointId) {
    let queue = &actor.state.peers[&peer].queue;
    while !queue.is_busy() {
        assert!(matches!(queue.send(numbered(topic, 0)), Pushed::Queued));
    }
}

/// Reads 1 message of the queue to `peer`, and returns `false` if it holds none.
async fn read_one(actor: &Actor, peer: EndpointId) -> bool {
    let queue = &actor.state.peers[&peer].queue;
    let mut reader = queue.try_reader().expect("no writer reads the queue");
    if reader.is_empty() {
        return false;
    }
    reader.wait_next().await;
    reader.written();
    true
}

async fn drain_all(actor: &Actor, peers: &[EndpointId]) {
    for peer in peers {
        while read_one(actor, *peer).await {}
    }
}

#[tokio::test]
#[traced_test]
async fn a_held_eager_peer_gives_no_room_until_it_reads() -> Result {
    let (mut actor, topic, [peer]) = t_room::<1>().await?;
    let start = Instant::now();
    actor.update_room(start);
    assert!(room(&actor, topic).has_room, "empty queue");
    fill(&actor, topic, peer);
    actor.update_room(start);
    assert!(!room(&actor, topic).has_room, "busy queue");
    drain_all(&actor, &[peer]).await;
    actor.update_room(start);
    assert!(room(&actor, topic).has_room, "read again");
    Ok(())
}

/// The admission of a broadcast waits only while all eager peers are busy. Room is stricter.
#[tokio::test]
#[traced_test]
async fn one_held_peer_of_two_gives_no_room() -> Result {
    let (mut actor, topic, [held, _reading]) = t_room::<2>().await?;
    fill(&actor, topic, held);
    actor.update_room(Instant::now());
    assert!(!room(&actor, topic).has_room);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_held_peer_is_stalled_after_the_limit_and_the_topic_has_room() -> Result {
    let (mut actor, topic, [held, _reading]) = t_room::<2>().await?;
    let start = Instant::now();
    fill(&actor, topic, held);
    actor.update_room(start);
    actor.update_room(start + STALL_AFTER - Duration::from_millis(1));
    assert!(!room(&actor, topic).has_room, "before the limit");
    actor.update_room(start + STALL_AFTER);
    let stalled = room(&actor, topic);
    assert_eq!(stalled.stalled, [held]);
    assert!(stalled.has_room, "a stalled peer does not count");
    assert!(actor.state.peers.contains_key(&held), "it stays");

    drain_all(&actor, &[held]).await;
    actor.update_room(start + STALL_AFTER);
    assert_eq!(room(&actor, topic).stalled, []);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_slow_peer_that_takes_data_is_not_stalled() -> Result {
    let (mut actor, topic, [slow]) = t_room::<1>().await?;
    let mut now = Instant::now();
    fill(&actor, topic, slow);
    actor.update_room(now);
    for window in 0..3 {
        let before = actor.state.peers[&slow].queue.left_bytes();
        while actor.state.peers[&slow].queue.left_bytes() - before < STALL_MIN_BYTES {
            assert!(read_one(&actor, slow).await);
            fill(&actor, topic, slow);
        }
        now += STALL_AFTER;
        actor.update_room(now);
        let room = room(&actor, topic);
        assert_eq!(room.stalled, [], "window {window}");
        assert!(!room.has_room, "it still counts");
    }
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_peer_that_leaves_while_it_blocks_gives_room() -> Result {
    let (mut actor, topic, [held]) = t_room::<1>().await?;
    fill(&actor, topic, held);
    actor.update_room(Instant::now());
    assert!(!room(&actor, topic).has_room);
    actor.handle_in_event(InEvent::PeerDisconnected(held), Instant::now());
    actor.update_room(Instant::now());
    assert!(room(&actor, topic).has_room);
    Ok(())
}

/// Whether a broadcast of `topic` passes the admission with no wait.
async fn admitted_at_once(actor: &Actor, topic: TopicId) -> bool {
    let mut commands = SubscriptionCommands::default();
    let broadcast = Command::Broadcast(Bytes::from_static(b"next"));
    commands.insert(topic, commands_of(vec![broadcast]));
    let next = commands.next(|topic| all_eager_peers_busy(&actor.proto, &actor.state.peers, topic));
    // One poll and no clock: a held broadcast is pending, whatever the load of the machine.
    n0_future::future::poll_once(next).await.is_some()
}

/// Fills the queue of `peer`, and lets it take nothing until it counts as stalled.
fn stall(actor: &mut Actor, topic: TopicId, peer: EndpointId) {
    let start = Instant::now();
    fill(actor, topic, peer);
    actor.update_room(start);
    actor.update_room(start + STALL_AFTER);
    assert_eq!(room(actor, topic).stalled, [peer]);
}

#[tokio::test]
#[traced_test]
async fn a_broadcast_does_not_wait_for_a_stalled_only_eager_peer() -> Result {
    let (mut actor, topic, [held]) = t_room::<1>().await?;
    fill(&actor, topic, held);
    assert!(!admitted_at_once(&actor, topic).await, "busy, not stalled");
    stall(&mut actor, topic, held);
    assert!(admitted_at_once(&actor, topic).await);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_broadcast_waits_for_a_busy_peer_beside_a_stalled_one() -> Result {
    let (mut actor, topic, [held, busy]) = t_room::<2>().await?;
    stall(&mut actor, topic, held);
    fill(&actor, topic, busy);
    assert!(!admitted_at_once(&actor, topic).await);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_broadcast_goes_to_a_peer_with_room_beside_a_stalled_one() -> Result {
    let (mut actor, topic, [held, _reading]) = t_room::<2>().await?;
    stall(&mut actor, topic, held);
    assert!(admitted_at_once(&actor, topic).await);
    Ok(())
}

/// Runs the loop of the actor until `done` holds.
async fn run_until(actor: &mut Actor, done: impl Fn(&Actor) -> bool) -> bool {
    // A closed channel of the handle stops the actor.
    let (_handle, to_actor) = tokio::sync::mpsc::channel(1);
    actor.to_actor_rx = to_actor;
    let addrs = &mut n0_future::stream::pending();
    let run = async {
        while !done(actor) {
            assert!(actor.event_loop(addrs).await);
        }
    };
    timeout(Duration::from_secs(2), run).await.is_ok()
}

fn publish(actor: &mut Actor, topic: TopicId, commands: Vec<Command>) {
    actor.command_rx.insert(topic, commands_of(commands));
    let handles = actor.state.topics.get_mut(&topic).expect("joined");
    handles.command_receivers += 1;
}

/// With no eager peer there is no queue to push to, and the broadcast still counts.
#[tokio::test]
#[traced_test]
async fn admitted_counts_each_local_broadcast_once() -> Result {
    for peers in [false, true] {
        let (mut actor, topic) = if peers {
            let (actor, topic, _) = t_room::<2>().await?;
            (actor, topic)
        } else {
            let (actor, topic, []) = t_room::<0>().await?;
            (actor, topic)
        };
        let commands = vec![
            Command::Broadcast(Bytes::from_static(b"1")),
            Command::JoinPeers(vec![]),
            Command::BroadcastNeighbors(Bytes::from_static(b"2")),
            Command::Broadcast(Bytes::from_static(b"3")),
        ];
        publish(&mut actor, topic, commands);
        assert!(
            run_until(&mut actor, |actor| room(actor, topic).admitted == 3).await,
            "with peers: {peers}, admitted {}",
            room(&actor, topic).admitted
        );
        assert_eq!(actor.state.topics[&topic].admitted, 3);
    }
    Ok(())
}

/// A writer task reads a queue, so no event tells the actor about it: it looks again itself.
#[tokio::test]
#[traced_test]
async fn the_actor_looks_again_while_a_topic_has_no_room() -> Result {
    let (mut actor, topic, [peer]) = t_room::<1>().await?;
    fill(&actor, topic, peer);
    publish(&mut actor, topic, vec![Command::JoinPeers(vec![])]);
    assert!(run_until(&mut actor, |actor| !room(actor, topic).has_room).await);
    drain_all(&actor, &[peer]).await;
    assert!(run_until(&mut actor, |actor| room(actor, topic).has_room).await);
    Ok(())
}

/// The watch of the public API follows the topic, and ends with the actor.
#[tokio::test]
#[traced_test]
async fn a_sender_follows_the_room_of_its_topic() -> Result {
    let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(1);
    let (relay_map, _relay_url, _relay) = iroh::test_utils::run_relay_server()
        .await
        .std_context("relay")?;
    let cancel = CancellationToken::new();
    let (gossip, _ep, _ep_task, actor_task) =
        Gossip::t_new(rng, Default::default(), relay_map, &cancel).await?;
    let topic = gossip.subscribe([1; 32].into(), vec![]).await?;
    let (sender, _receiver) = topic.split();
    let mut room = sender.send_room();
    assert_eq!(room.current(), SendRoom::default());

    sender.broadcast(Bytes::from_static(b"alone")).await?;
    timeout(Duration::from_secs(5), room.changed())
        .await
        .std_context("no update")??;
    assert_eq!(room.current().admitted, 1);

    drop(actor_task);
    let last = room.current();
    let closed = timeout(Duration::from_secs(5), room.changed())
        .await
        .std_context("the watch stayed open")?;
    assert!(closed.is_err(), "{closed:?}");
    assert_eq!(room.current(), last, "a closed watch keeps its last value");
    cancel.cancel();
    Ok(())
}

/// `admitted` counts the 2 together, and a later subscription starts from the count as it is.
#[tokio::test]
#[traced_test]
async fn admitted_counts_every_subscription_of_a_topic() -> Result {
    let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(2);
    let (relay_map, _relay_url, _relay) = iroh::test_utils::run_relay_server()
        .await
        .std_context("relay")?;
    let cancel = CancellationToken::new();
    let (gossip, _ep, _ep_task, _actor_task) =
        Gossip::t_new(rng, Default::default(), relay_map, &cancel).await?;
    let first = gossip.subscribe([1; 32].into(), vec![]).await?;
    let (first, _first_events) = first.split();
    let mut of_first = first.send_room();
    first.broadcast(Bytes::from_static(b"1")).await?;
    first.broadcast(Bytes::from_static(b"2")).await?;
    let admitted = |count| move |room: &SendRoom| room.admitted == count;
    wait_for_room(&mut of_first, admitted(2)).await?;

    let second = gossip.subscribe([1; 32].into(), vec![]).await?;
    let mut of_second = second.send_room();
    assert_eq!(of_second.current().admitted, 2, "the base of the second");
    let (second, _second_events) = second.split();
    first.broadcast(Bytes::from_static(b"3")).await?;
    second.broadcast(Bytes::from_static(b"4")).await?;
    wait_for_room(&mut of_first, admitted(4)).await?;
    wait_for_room(&mut of_second, admitted(4)).await?;
    cancel.cancel();
    Ok(())
}

async fn wait_for_room(watch: &mut SendRoomWatch, wanted: impl Fn(&SendRoom) -> bool) -> Result {
    let wait = async {
        while !wanted(&watch.current()) {
            watch.changed().await?;
        }
        Ok::<_, crate::error::Error>(())
    };
    timeout(Duration::from_secs(5), wait)
        .await
        .std_context("the room in time")??;
    Ok(())
}

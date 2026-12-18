use iroh::EndpointId;

use super::*;

fn peer(seed: u64) -> EndpointId {
    SecretKey::from_bytes(&StdRng::seed_from_u64(seed).random()).public()
}

fn topic() -> TopicId {
    blake3::hash(b"walks").into()
}

async fn actor() -> Result<Actor, BindError> {
    let mut actor = t_actor().await?;
    actor.handle_in_event(
        InEvent::Command(topic(), ProtoCommand::Join(vec![])),
        Instant::now(),
    );
    Ok(actor)
}

fn receive(actor: &mut Actor, from: EndpointId, message: hyparview::Message<EndpointId>) {
    let message = ProtoMessage {
        topic: topic(),
        message: TopicMessage::Swarm(message),
    };
    actor.handle_in_event(InEvent::RecvMessage(from, message), Instant::now());
}

fn walk(actor: &mut Actor, id: EndpointId) {
    let data = PeerData::new(Vec::new());
    receive(
        actor,
        peer(1),
        hyparview::Message::test_forward_join(id, data),
    );
}

/// 200 walks, each of an unknown peer.
fn fill_walk_dials(actor: &mut Actor) {
    for seed in 1000..1200 {
        walk(actor, peer(seed));
    }
}

fn dials(actor: &Actor) -> usize {
    let peers = actor.state.peers.keys();
    peers
        .filter(|id| actor.state.dialer.is_dialing(**id))
        .count()
}

#[tokio::test]
async fn walks_of_unknown_peers_open_64_dials_at_most() -> Result {
    let mut actor = actor().await?;
    fill_walk_dials(&mut actor);
    assert_eq!(dials(&actor), 64);
    let wanted = (1000..1200).filter(|seed| actor.proto.wants_connection(&peer(*seed)));
    assert_eq!(wanted.count(), 64, "open neighbor requests");
    Ok(())
}

#[tokio::test]
async fn shuffles_of_unknown_origins_open_64_dials_at_most() -> Result {
    let mut actor = actor().await?;
    for seed in 1000..1200 {
        let shuffle = hyparview::Message::test_shuffle(peer(seed), 0);
        receive(&mut actor, peer(1), shuffle);
    }
    assert_eq!(dials(&actor), 64);
    Ok(())
}

#[tokio::test]
async fn join_peers_dials_while_walk_dials_are_full() -> Result {
    let mut actor = actor().await?;
    fill_walk_dials(&mut actor);
    let join = ProtoCommand::Join(vec![peer(5000)]);
    actor.handle_in_event(InEvent::Command(topic(), join), Instant::now());
    assert!(actor.state.dialer.is_dialing(peer(5000)));
    Ok(())
}

#[tokio::test]
async fn a_joiner_gets_in_while_walk_dials_are_full() -> Result {
    let mut actor = actor().await?;
    fill_walk_dials(&mut actor);
    receive(&mut actor, peer(6000), hyparview::Message::Join(None));
    let mut neighbors = actor.proto.neighbors(&topic());
    assert!(neighbors.any(|id| *id == peer(6000)), "the joiner is out");
    Ok(())
}

#[tokio::test]
async fn a_walk_dial_slot_frees_when_its_dial_ends() -> Result {
    let mut actor = actor().await?;
    fill_walk_dials(&mut actor);
    // The endpoint knows no address of these peers, so each dial fails at once.
    let (failed, result) = timeout(Duration::from_secs(5), actor.state.dialer.next_conn())
        .await
        .std_context("no dial ended")?;
    assert!(result.is_err(), "{failed} answered");
    walk(&mut actor, peer(7000));
    assert!(actor.state.dialer.is_dialing(peer(7000)));
    Ok(())
}

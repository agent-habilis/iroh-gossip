use std::net::SocketAddr;

use iroh::{address_lookup::AddressLookup, EndpointId, RelayUrl, TransportAddr};
use n0_future::StreamExt;

use super::*;
use crate::net::address_lookup::{encode_peer_data, AddrInfo, RetentionOpts};

fn peer(seed: u64) -> EndpointId {
    SecretKey::from_bytes(&StdRng::seed_from_u64(seed).random()).public()
}

fn ip(port: u16) -> SocketAddr {
    SocketAddr::from(([10, 0, 0, 1], port))
}

fn data(ports: impl IntoIterator<Item = u16>) -> PeerData {
    encode_peer_data(&AddrInfo {
        relay_url: None,
        direct_addresses: ports.into_iter().map(ip).collect(),
    })
}

async fn actor_on(topic: TopicId) -> Result<Actor, BindError> {
    let mut actor = t_actor().await?;
    actor.handle_in_event(
        InEvent::Command(topic, ProtoCommand::Join(vec![])),
        Instant::now(),
    );
    Ok(actor)
}

fn receive(
    actor: &mut Actor,
    topic: TopicId,
    from: EndpointId,
    message: hyparview::Message<EndpointId>,
) {
    let message = ProtoMessage {
        topic,
        message: TopicMessage::Swarm(message),
    };
    actor.handle_in_event(InEvent::RecvMessage(from, message), Instant::now());
}

async fn addresses(actor: &Actor, id: EndpointId) -> Vec<TransportAddr> {
    let mut stream = actor.state.address_lookup.resolve(id).expect("no entry");
    let item = stream
        .next()
        .await
        .expect("no item")
        .expect("lookup failed");
    item.into_endpoint_addr().addrs.into_iter().collect()
}

const RETENTION: Duration = Duration::from_millis(500);

/// An actor on `topic` with room for 1 neighbor, `neighbor`, and an address lookup that drops
/// an address after [`RETENTION`].
async fn full_actor(topic: TopicId, neighbor: EndpointId) -> Result<Actor, BindError> {
    let endpoint = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .bind()
        .await?;
    let mut config = ActorConfig::default();
    config.proto.membership.active_view_capacity = 1;
    let lookup = GossipAddressLookup::with_opts(RetentionOpts {
        retention: RETENTION,
        evict_interval: Duration::from_millis(50),
    });
    let (mut actor, _to_actor) = Actor::new(endpoint, config, Default::default(), lookup);
    actor.handle_in_event(
        InEvent::Command(topic, ProtoCommand::Join(vec![])),
        Instant::now(),
    );
    let join = hyparview::Message::Join(Some(data([1])));
    receive(&mut actor, topic, neighbor, join);
    Ok(actor)
}

/// Puts `id` in the passive view of `actor`, and lets its address expire.
async fn name_once_and_expire(
    actor: &mut Actor,
    topic: TopicId,
    from: EndpointId,
    id: EndpointId,
    named: PeerData,
) {
    let reply = hyparview::Message::test_shuffle_reply_with_data(&[id], named);
    receive(actor, topic, from, reply);
    assert!(!actor.state.dialer.is_dialing(id), "dialed when named");
    tokio::time::sleep(RETENTION * 3).await;
    assert!(!has_address(actor, id), "the address did not expire");
}

fn has_address(actor: &Actor, id: EndpointId) -> bool {
    actor.state.address_lookup.resolve(id).is_some()
}

fn disconnected(actor: &mut Actor, id: EndpointId) {
    actor.handle_in_event(InEvent::PeerDisconnected(id), Instant::now());
}

#[tokio::test]
#[traced_test]
async fn a_dial_of_a_refill_has_the_address() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let (neighbor, passive) = (peer(1), peer(2));
    let mut actor = full_actor(topic, neighbor).await?;
    name_once_and_expire(&mut actor, topic, neighbor, passive, data([2])).await;
    disconnected(&mut actor, neighbor);
    assert!(actor.state.dialer.is_dialing(passive), "no refill");
    assert_eq!(addresses(&actor, passive).await, [TransportAddr::Ip(ip(2))]);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_dial_of_a_shuffle_reply_has_the_address() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let (neighbor, origin) = (peer(1), peer(2));
    let mut actor = full_actor(topic, neighbor).await?;
    name_once_and_expire(&mut actor, topic, neighbor, origin, data([2])).await;
    // Without data, so that the shuffle itself tells the lookup nothing of the origin.
    let shuffle = hyparview::Message::test_shuffle_of(origin);
    receive(&mut actor, topic, neighbor, shuffle);
    assert!(actor.state.dialer.is_dialing(origin), "no reply");
    assert_eq!(addresses(&actor, origin).await, [TransportAddr::Ip(ip(2))]);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_dial_of_a_peer_that_no_view_holds_brings_no_address_back() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let (neighbor, gone) = (peer(1), peer(2));
    let mut actor = full_actor(topic, neighbor).await?;
    name_once_and_expire(&mut actor, topic, neighbor, gone, data([2])).await;
    // Its connection closed, so the protocol forgets it.
    disconnected(&mut actor, gone);
    let join = ProtoCommand::Join(vec![gone]);
    actor.handle_in_event(InEvent::Command(topic, join), Instant::now());
    assert!(actor.state.dialer.is_dialing(gone), "no dial");
    assert!(!has_address(&actor, gone));
    Ok(())
}

/// The protocol forgets a neighbor whose connection closed, and can dial it again: a node with no
/// neighbor rejoins a recent one. Only what the lookup heard of it lately helps that dial.
#[tokio::test]
#[traced_test]
async fn a_dial_of_a_forgotten_neighbor_that_was_named_lately_has_the_address() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let (neighbor, other) = (peer(1), peer(2));
    let mut actor = full_actor(topic, neighbor).await?;
    // The neighbor is named again and again, past the retention.
    for _ in 0..6 {
        tokio::time::sleep(RETENTION / 4).await;
        let reply = hyparview::Message::test_shuffle_reply_with_data(&[neighbor], data([1]));
        receive(&mut actor, topic, other, reply);
    }
    disconnected(&mut actor, neighbor);
    let join = ProtoCommand::Join(vec![neighbor]);
    actor.handle_in_event(InEvent::Command(topic, join), Instant::now());
    assert!(actor.state.dialer.is_dialing(neighbor), "no dial");
    assert_eq!(
        addresses(&actor, neighbor).await,
        [TransportAddr::Ip(ip(1))]
    );
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_dial_does_not_bring_in_a_relay_url_that_the_filter_refuses() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let (neighbor, passive) = (peer(1), peer(2));
    let mut actor = full_actor(topic, neighbor).await?;
    let refused: RelayUrl = "https://refused.example".parse()?;
    let taken = refused.clone();
    actor.state.accept_relay = RelayFilter(Arc::new(move |url| *url != taken));
    let named = encode_peer_data(&AddrInfo {
        relay_url: Some(refused),
        direct_addresses: [ip(2)].into(),
    });
    name_once_and_expire(&mut actor, topic, neighbor, passive, named).await;
    disconnected(&mut actor, neighbor);
    assert!(actor.state.dialer.is_dialing(passive), "no refill");
    assert_eq!(addresses(&actor, passive).await, [TransportAddr::Ip(ip(2))]);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn data_passed_on_by_others_does_not_change_an_address_entry() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let mut actor = actor_on(topic).await?;
    let join = hyparview::Message::Join(Some(data([1])));
    receive(&mut actor, topic, peer(1), join);
    let walk = hyparview::Message::test_forward_join(peer(1), data([2]));
    receive(&mut actor, topic, peer(2), walk);
    assert_eq!(addresses(&actor, peer(1)).await, [TransportAddr::Ip(ip(1))]);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn data_a_peer_sends_for_itself_replaces_its_address_entry() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let mut actor = actor_on(topic).await?;
    for port in [1, 2] {
        let join = hyparview::Message::Join(Some(data([port])));
        receive(&mut actor, topic, peer(1), join);
    }
    assert_eq!(addresses(&actor, peer(1)).await, [TransportAddr::Ip(ip(2))]);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_walk_does_not_change_an_entry_that_the_peer_made() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let mut actor = actor_on(topic).await?;
    // The protocol holds no data for the peer, the address lookup still does.
    let own = EndpointAddr::new(peer(1)).with_ip_addr(ip(1));
    actor.state.address_lookup.add(own);
    let walk = hyparview::Message::test_forward_join(peer(1), data([2]));
    receive(&mut actor, topic, peer(2), walk);
    assert_eq!(addresses(&actor, peer(1)).await, [TransportAddr::Ip(ip(1))]);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn a_relay_url_that_the_filter_refuses_is_not_stored() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let mut actor = actor_on(topic).await?;
    let refused: RelayUrl = "https://refused.example".parse()?;
    let taken = refused.clone();
    actor.state.accept_relay = RelayFilter(Arc::new(move |url| *url != taken));
    let named = encode_peer_data(&AddrInfo {
        relay_url: Some(refused),
        direct_addresses: [ip(1)].into(),
    });
    receive(
        &mut actor,
        topic,
        peer(1),
        hyparview::Message::Join(Some(named)),
    );
    assert_eq!(addresses(&actor, peer(1)).await, [TransportAddr::Ip(ip(1))]);
    Ok(())
}

#[tokio::test]
#[traced_test]
async fn an_address_entry_keeps_16_addresses_at_most() -> Result {
    let topic: TopicId = blake3::hash(b"addresses").into();
    let mut actor = actor_on(topic).await?;
    let join = hyparview::Message::Join(Some(data(1..=40)));
    receive(&mut actor, topic, peer(1), join);
    assert_eq!(addresses(&actor, peer(1)).await.len(), 16);
    Ok(())
}

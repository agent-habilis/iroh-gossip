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

/// Whether a new endpoint that uses the address lookup of `actor` can dial `id`. A new one has
/// no address of its own from an earlier dial.
async fn a_dial_finds_an_address(actor: &Actor, id: EndpointId) -> Result<bool> {
    let dialer = Endpoint::builder(presets::Minimal)
        .relay_mode(RelayMode::Disabled)
        .address_lookup(actor.state.address_lookup.clone())
        .bind()
        .await?;
    let dial = dialer.connect_with_opts(id, b"addresses", Default::default());
    let found = dial.await.is_ok();
    dialer.close().await;
    Ok(found)
}

/// A shuffle names a peer with the same data again and again, so its address stays past the
/// retention of the address lookup. The address of a peer that nobody names goes.
#[tokio::test]
#[traced_test]
async fn a_peer_that_is_named_again_keeps_its_address() -> Result {
    const RETENTION: Duration = Duration::from_secs(1);
    let topic: TopicId = blake3::hash(b"addresses").into();
    let mut actor = t_actor().await?;
    actor.state.address_lookup = GossipAddressLookup::with_opts(RetentionOpts {
        retention: RETENTION,
        evict_interval: Duration::from_millis(50),
    });
    actor.handle_in_event(
        InEvent::Command(topic, ProtoCommand::Join(vec![])),
        Instant::now(),
    );
    let (neighbor, named, unnamed) = (peer(1), peer(2), peer(3));
    let shuffle =
        |ids: &[EndpointId]| hyparview::Message::test_shuffle_reply_with_data(ids, data([1]));
    receive(&mut actor, topic, neighbor, shuffle(&[named, unnamed]));
    for _ in 0..10 {
        tokio::time::sleep(RETENTION / 4).await;
        receive(&mut actor, topic, neighbor, shuffle(&[named]));
    }
    assert!(
        a_dial_finds_an_address(&actor, named).await?,
        "the peer that is still named has no address"
    );
    assert!(
        !a_dial_finds_an_address(&actor, unnamed).await?,
        "the peer that nobody names kept its address"
    );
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

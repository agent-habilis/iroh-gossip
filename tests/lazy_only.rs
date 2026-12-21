//! A node that joins a topic with `JoinOptions::with_lazy_only` gets no message body, and still
//! takes part in the swarm.

use std::time::Duration;

use bytes::Bytes;
use iroh::{
    address_lookup::memory::MemoryLookup, endpoint::presets, Endpoint, EndpointId, RelayMode,
};
use iroh_gossip::{Error, Event, Gossip, GossipReceiver, GossipSender, JoinOptions, TopicId, ALPN};
use n0_future::StreamExt;
use tokio::time::{sleep, timeout};

struct Node {
    endpoint: Endpoint,
    gossip: Gossip,
    _router: iroh::protocol::Router,
}

impl Node {
    async fn spawn(lookup: &MemoryLookup) -> Self {
        let endpoint = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .bind()
            .await
            .expect("bind");
        endpoint
            .address_lookup()
            .expect("open endpoint")
            .add(lookup.clone());
        lookup.set_endpoint_info(endpoint.addr());
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let router = iroh::protocol::Router::builder(endpoint.clone())
            .accept(ALPN, gossip.clone())
            .spawn();
        Self {
            endpoint,
            gossip,
            _router: router,
        }
    }

    fn id(&self) -> EndpointId {
        self.endpoint.id()
    }
}

struct Sub {
    tx: GossipSender,
    rx: GossipReceiver,
    received: usize,
}

impl Sub {
    async fn join(node: &Node, topic: TopicId, bootstrap: Vec<EndpointId>, lazy: bool) -> Self {
        // The first node of a topic has no neighbor to wait for.
        let first = bootstrap.is_empty();
        let opts = JoinOptions::with_bootstrap(bootstrap).with_lazy_only(lazy);
        let topic = node
            .gossip
            .subscribe_with_opts(topic, opts)
            .await
            .expect("the subscription works");
        let (tx, mut rx) = topic.split();
        if !first && !rx.is_joined() {
            timeout(Duration::from_secs(10), rx.joined())
                .await
                .expect("the join completes")
                .expect("the join works");
        }
        Self {
            tx,
            rx,
            received: 0,
        }
    }

    /// Takes the events that wait, and counts the messages among them.
    async fn drain(&mut self, wait: Duration) {
        while let Ok(Some(event)) = timeout(wait, self.rx.next()).await {
            if let Ok(Event::Received(_)) = event {
                self.received += 1;
            }
        }
    }

    async fn wait_for_neighbors(&mut self, count: usize) {
        for _ in 0..100 {
            self.drain(Duration::from_millis(50)).await;
            if self.rx.neighbors().count() >= count {
                return;
            }
        }
        panic!(
            "the node has {} neighbors, not {count}",
            self.rx.neighbors().count()
        );
    }
}

const MESSAGES: usize = 10;

/// What the nodes counted on the wire, and what the third node received.
struct Counts {
    bob_received: usize,
    /// Events of messages that the third node handed to its application.
    third_events: usize,
    /// Bodies that reached the third node, counted when they arrive from the network.
    third_bodies_received: u64,
    /// Bodies that alice sent.
    alice_bodies_sent: u64,
    /// Bodies that bob sent.
    bob_bodies_sent: u64,
    third_neighbors: usize,
}

/// Waits until the nodes receive no control message for 500 ms, for 10 s at most.
async fn wait_for_quiet_wire(nodes: &[&Node]) {
    let received = || -> u64 {
        nodes
            .iter()
            .map(|node| node.gossip.metrics().msgs_ctrl_recv.get())
            .sum()
    };
    let mut last = received();
    let mut quiet = 0;
    for _ in 0..100 {
        sleep(Duration::from_millis(100)).await;
        let now = received();
        quiet = if now == last { quiet + 1 } else { 0 };
        last = now;
        if quiet >= 5 {
            return;
        }
    }
    panic!("control messages still arrive after 10 s");
}

/// Alice broadcasts.
async fn run(third_is_lazy: bool) -> Counts {
    let lookup = MemoryLookup::new();
    let (alice, bob, third) = (
        Node::spawn(&lookup).await,
        Node::spawn(&lookup).await,
        Node::spawn(&lookup).await,
    );
    let topic = TopicId::from_bytes([9u8; 32]);
    let mut alice_sub = Sub::join(&alice, topic, vec![], false).await;
    let mut bob_sub = Sub::join(&bob, topic, vec![alice.id()], false).await;
    let mut third_sub = Sub::join(&third, topic, vec![alice.id()], third_is_lazy).await;
    third_sub.wait_for_neighbors(2).await;
    alice_sub.wait_for_neighbors(2).await;
    bob_sub.wait_for_neighbors(2).await;
    // The `Prune` of the third node follows its link: wait until no control message arrives.
    wait_for_quiet_wire(&[&alice, &bob]).await;
    for index in 0..MESSAGES {
        alice_sub
            .tx
            .broadcast(Bytes::from(format!("message {index}")))
            .await
            .expect("broadcast");
    }
    sleep(Duration::from_secs(1)).await;
    bob_sub.drain(Duration::from_millis(500)).await;
    third_sub.drain(Duration::from_millis(500)).await;
    Counts {
        bob_received: bob_sub.received,
        third_events: third_sub.received,
        third_bodies_received: third.gossip.metrics().msgs_data_recv.get(),
        alice_bodies_sent: alice.gossip.metrics().msgs_data_sent.get(),
        bob_bodies_sent: bob.gossip.metrics().msgs_data_sent.get(),
        third_neighbors: third_sub.rx.neighbors().count(),
    }
}

/// The control: without the option the bodies reach the third node, so the tests count something.
#[tokio::test]
async fn a_node_without_the_option_gets_the_bodies() {
    let counts = run(false).await;
    assert_eq!(counts.bob_received, MESSAGES);
    assert_eq!(counts.third_events, MESSAGES);
    assert!(
        counts.third_bodies_received >= MESSAGES as u64,
        "{} bodies",
        counts.third_bodies_received
    );
}

/// No body reaches the lazy-only node on the wire, from alice or from bob, and the node keeps
/// its neighbors.
#[tokio::test]
async fn no_body_reaches_a_lazy_only_node() {
    let counts = run(true).await;
    assert_eq!(
        counts.bob_received, MESSAGES,
        "the other node gets every message"
    );
    assert_eq!(
        counts.third_bodies_received, 0,
        "bodies reached the lazy-only node"
    );
    assert_eq!(counts.third_events, 0);
    assert_eq!(
        counts.alice_bodies_sent, MESSAGES as u64,
        "alice sends 1 body of each message, to bob"
    );
    assert_eq!(
        counts.bob_bodies_sent, 0,
        "bob pushes no body to the lazy-only node"
    );
    assert_eq!(
        counts.third_neighbors, 2,
        "the lazy-only node keeps its neighbors"
    );
}

/// A node that joins through the lazy-only node gets a link and the messages that follow.
#[tokio::test]
async fn a_joiner_through_a_lazy_only_node_gets_the_messages() {
    let lookup = MemoryLookup::new();
    let (alice, lazy, dave) = (
        Node::spawn(&lookup).await,
        Node::spawn(&lookup).await,
        Node::spawn(&lookup).await,
    );
    let topic = TopicId::from_bytes([8u8; 32]);
    let mut alice_sub = Sub::join(&alice, topic, vec![], false).await;
    let mut lazy_sub = Sub::join(&lazy, topic, vec![alice.id()], true).await;
    let mut dave_sub = Sub::join(&dave, topic, vec![lazy.id()], false).await;
    dave_sub.wait_for_neighbors(1).await;
    alice_sub.wait_for_neighbors(1).await;
    sleep(Duration::from_secs(1)).await;
    alice_sub
        .tx
        .broadcast(Bytes::from_static(b"after the join"))
        .await
        .expect("broadcast");
    sleep(Duration::from_secs(1)).await;
    dave_sub.drain(Duration::from_millis(500)).await;
    lazy_sub.drain(Duration::from_millis(500)).await;
    assert_eq!(dave_sub.received, 1, "the joiner gets the message");
    assert_eq!(lazy.gossip.metrics().msgs_data_recv.get(), 0);
}

/// A topic has 1 mode on a node. A subscription with the other mode returns an error, and
/// the first subscription keeps its mode.
#[tokio::test]
async fn a_subscription_with_the_other_mode_returns_an_error() {
    for first_is_lazy in [true, false] {
        let lookup = MemoryLookup::new();
        let node = Node::spawn(&lookup).await;
        let topic = TopicId::from_bytes([7u8; 32]);
        let options = |lazy: bool| JoinOptions::with_bootstrap([]).with_lazy_only(lazy);
        let first = node
            .gossip
            .subscribe_with_opts(topic, options(first_is_lazy))
            .await
            .expect("the first subscription works");
        let err = node
            .gossip
            .subscribe_with_opts(topic, options(!first_is_lazy))
            .await
            .map(|_| ())
            .expect_err("the other mode is refused");
        assert!(
            matches!(&err, Error::TopicMode { lazy_only, .. } if *lazy_only == first_is_lazy),
            "{err:?}"
        );
        // The same mode joins the topic as a second handle.
        node.gossip
            .subscribe_with_opts(topic, options(first_is_lazy))
            .await
            .expect("the same mode works");
        drop(first);
    }
}

/// A lazy-only topic takes no broadcast.
#[tokio::test]
async fn a_lazy_only_topic_takes_no_broadcast() {
    let lookup = MemoryLookup::new();
    let node = Node::spawn(&lookup).await;
    let topic = TopicId::from_bytes([6u8; 32]);
    let opts = JoinOptions::with_bootstrap([]).with_lazy_only(true);
    let topic = node
        .gossip
        .subscribe_with_opts(topic, opts)
        .await
        .expect("the subscription works");
    let (tx, _rx) = topic.split();
    let err = tx
        .broadcast(Bytes::from_static(b"x"))
        .await
        .expect_err("refused");
    assert!(matches!(err, Error::LazyOnlyBroadcast { .. }), "{err:?}");
    let err = tx
        .broadcast_neighbors(Bytes::from_static(b"x"))
        .await
        .expect_err("refused");
    assert!(matches!(err, Error::LazyOnlyBroadcast { .. }), "{err:?}");
}

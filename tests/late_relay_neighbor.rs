//! A node that links to a relay of a message, and not to the author, still gets the message.
//!
//! Gossip pushes a message to the neighbors that exist when a node first holds it. Alice sends a
//! message that only bob holds when carol comes up. Carol links to bob alone: alice and carol refuse
//! each other's connections, so no `ForwardJoin` can give carol a second link. Bob is a relay, not the
//! author. Carol gets the message only if bob offers it to a neighbor that comes up later.

use std::{collections::BTreeSet, sync::Arc, time::Duration};

use bytes::Bytes;
use iroh::{
    address_lookup::memory::MemoryLookup,
    endpoint::{presets, Connection},
    Endpoint, EndpointId, RelayMode, SecretKey,
};
use iroh_gossip::{Event, Gossip, GossipReceiver, GossipSender, TopicId, ALPN};
use n0_future::StreamExt;
use tokio::time::{sleep, timeout, Instant};

type Refuse = Arc<dyn Fn(&Connection) -> bool + Send + Sync>;

struct Node {
    endpoint: Endpoint,
    gossip: Gossip,
    _accept: tokio::task::JoinHandle<()>,
}

impl Node {
    /// `refuse` names the peer whose connections this node closes at once.
    async fn spawn(lookup: &MemoryLookup, secret: SecretKey, refuse: Option<EndpointId>) -> Self {
        let endpoint = Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .secret_key(secret)
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await
            .expect("bind");
        endpoint
            .address_lookup()
            .expect("open endpoint")
            .add(lookup.clone());
        lookup.set_endpoint_info(endpoint.addr());
        let gossip = Gossip::builder().spawn(endpoint.clone());
        let filter: Refuse = Arc::new(move |conn: &Connection| Some(conn.remote_id()) == refuse);
        let accept = {
            let endpoint = endpoint.clone();
            let gossip = gossip.clone();
            tokio::spawn(async move {
                while let Some(incoming) = endpoint.accept().await {
                    let Ok(conn) = incoming.await else { continue };
                    if filter(&conn) {
                        conn.close(403u32.into(), b"refused");
                        continue;
                    }
                    if gossip.handle_connection(conn).await.is_err() {
                        break;
                    }
                }
            })
        };
        Self {
            endpoint,
            gossip,
            _accept: accept,
        }
    }

    fn id(&self) -> EndpointId {
        self.endpoint.id()
    }
}

struct Sub {
    tx: GossipSender,
    rx: GossipReceiver,
    /// The contents that this node received, with the time of each, so that `drain` does not lose one.
    seen: Vec<(Bytes, Instant)>,
    /// When the subscription began to exist; for `open` it is the call, for `join` it is the first neighbor.
    up_at: Instant,
}

impl Sub {
    /// Subscribes and returns at once. The first node of a topic has no neighbor to wait for.
    async fn open(node: &Node, topic: TopicId) -> Self {
        let topic = node
            .gossip
            .subscribe(topic, vec![])
            .await
            .expect("the subscription works");
        let (tx, rx) = topic.split();
        Self {
            tx,
            rx,
            seen: Vec::new(),
            up_at: Instant::now(),
        }
    }

    async fn join(node: &Node, topic: TopicId, bootstrap: Vec<EndpointId>) -> Self {
        let topic = timeout(
            Duration::from_secs(10),
            node.gossip.subscribe_and_join(topic, bootstrap),
        )
        .await
        .expect("the join completes")
        .expect("the join works");
        let (tx, rx) = topic.split();
        Self {
            tx,
            rx,
            seen: Vec::new(),
            up_at: Instant::now(),
        }
    }

    /// Waits for `content`; false at the deadline. A content that `drain` took counts.
    async fn received(&mut self, content: &'static [u8], within: Duration) -> bool {
        if self.seen.iter().any(|(seen, _)| seen == content) {
            return true;
        }
        timeout(within, async {
            while let Some(Ok(event)) = self.rx.next().await {
                if let Event::Received(message) = &event {
                    self.seen.push((message.content.clone(), Instant::now()));
                    if message.content == content {
                        return true;
                    }
                }
            }
            false
        })
        .await
        .unwrap_or(false)
    }

    /// Takes the events that wait, so that `neighbors()` is current. It keeps each received content.
    async fn drain(&mut self) {
        while let Ok(Some(event)) = timeout(Duration::from_millis(50), self.rx.next()).await {
            if let Ok(Event::Received(message)) = event {
                self.seen.push((message.content.clone(), Instant::now()));
            }
        }
    }
}

#[tokio::test]
async fn a_node_that_links_to_a_relay_alone_gets_the_message() {
    let lookup = MemoryLookup::new();
    let alice_secret = SecretKey::generate();
    let carol_secret = SecretKey::generate();
    let (alice_id, carol_id) = (alice_secret.public(), carol_secret.public());
    let alice = Node::spawn(&lookup, alice_secret, Some(carol_id)).await;
    let bob = Node::spawn(&lookup, SecretKey::generate(), None).await;
    let carol = Node::spawn(&lookup, carol_secret, Some(alice_id)).await;
    let topic = TopicId::from_bytes([7u8; 32]);

    let mut alice_sub = Sub::open(&alice, topic).await;
    let mut bob_sub = Sub::join(&bob, topic, vec![alice.id()]).await;
    alice_sub.drain().await;
    alice_sub
        .tx
        .broadcast(Bytes::from_static(b"late"))
        .await
        .expect("broadcast");
    assert!(
        bob_sub.received(b"late", Duration::from_secs(10)).await,
        "premise: bob, a neighbor of alice, gets the message"
    );

    let mut carol_sub = Sub::join(&carol, topic, vec![bob.id()]).await;
    sleep(Duration::from_secs(2)).await;
    carol_sub.drain().await;
    let late_ms = carol_sub
        .seen
        .iter()
        .find(|(content, _)| content == "late")
        .map(|(_, at)| at.duration_since(carol_sub.up_at).as_millis().to_string())
        .unwrap_or_else(|| "none".into());
    println!("RESULT late_after_carol_join_ms={late_ms} (carol's join returns at her first neighbor, bob)");
    let links: BTreeSet<EndpointId> = carol_sub.rx.neighbors().collect();
    assert_eq!(
        links,
        BTreeSet::from([bob.id()]),
        "premise: carol links to bob alone"
    );

    assert!(
        carol_sub.received(b"late", Duration::from_secs(5)).await,
        "C did not receive the message of A, that only B held when C linked to B"
    );
}

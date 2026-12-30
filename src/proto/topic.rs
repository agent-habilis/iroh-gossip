//! This module contains the implementation of the gossiping protocol for an individual topic

#[cfg(test)]
use std::collections::VecDeque;

use bytes::Bytes;
use derive_more::From;
use n0_future::time::{Duration, Instant};
use rand::Rng;
use serde::{Deserialize, Serialize};

use super::{
    hyparview::{self, InEvent as SwarmIn},
    plumtree::{self, GossipEvent, InEvent as GossipIn, Scope},
    state::MessageKind,
    PeerData, PeerIdentity, DEFAULT_MAX_MESSAGE_SIZE,
};
use crate::proto::MIN_MAX_MESSAGE_SIZE;

/// Input event to the topic state handler.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub enum InEvent<PI> {
    /// Message received from the network.
    RecvMessage(PI, Message<PI>),
    /// Execute a command from the application.
    Command(Command<PI>),
    /// Trigger a previously scheduled timer.
    TimerExpired(Timer<PI>),
    /// Peer disconnected on the network level.
    PeerDisconnected(PI),
    /// Update the opaque peer data about yourself.
    UpdatePeerData(PeerData),
}

/// The receiver of the actions of the topic state.
///
/// The state calls this while it handles an event, and never waits on it.
pub trait IO<PI> {
    /// Sends `message` to `peer`. Returns the message if the queue dropped it.
    ///
    /// A queue may drop a broadcast message to a slow peer that stays
    /// connected. The state then announces the message to the peer, which
    /// can request it once it has room.
    fn send(&mut self, peer: PI, message: impl Into<Message<PI>>) -> Option<Message<PI>>;

    /// Hands `event` to the application.
    fn emit(&mut self, event: Event<PI>);

    /// Arms `timer`, which comes back as [`InEvent::TimerExpired`] after `delay`.
    fn schedule(&mut self, delay: Duration, timer: impl Into<Timer<PI>>);

    /// Hands the runtime new [`PeerData`] of `peer`, for example its addresses.
    fn peer_data(&mut self, peer: PI, data: PeerData);
}

/// Returns the largest encoded Plumtree message that fits a frame.
///
/// A frame holds the enum tag of [`Message`] and the Plumtree message, as the
/// stream header carries the topic. It must be shorter than `max_message_size`,
/// as nodes up to 0.101 refuse to write a frame of that size.
pub(crate) fn max_plumtree_size(max_message_size: usize) -> usize {
    max_message_size - 2
}

/// Returns the largest content that a broadcast takes, so that it fits a frame at every hop.
///
/// A broadcast to the neighbors encodes no larger than one to the swarm, so the
/// limit holds for both.
#[cfg(feature = "net")]
pub(crate) fn max_content_size(max_message_size: usize) -> usize {
    (0..=max_plumtree_size(max_message_size))
        .rev()
        .find(|len| broadcast_fits(*len, Scope::Swarm, max_message_size))
        .unwrap_or(0)
}

/// Returns whether a broadcast with `content_len` bytes of content fits a frame at every hop.
#[cfg(feature = "net")]
pub(crate) fn broadcast_fits(content_len: usize, scope: Scope, max_message_size: usize) -> bool {
    plumtree::max_gossip_size(content_len, scope) <= max_plumtree_size(max_message_size)
}

/// A protocol message for a particular topic
#[derive(From, Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Message<PI> {
    /// A message of the swarm membership layer
    Swarm(hyparview::Message<PI>),
    /// A message of the gossip broadcast layer
    Gossip(plumtree::Message),
}

#[cfg(all(test, feature = "net"))]
impl<PI> Message<PI> {
    /// Returns a `Disconnect`, for the network tests.
    pub(crate) fn test_disconnect() -> Self {
        Message::Swarm(hyparview::Message::test_disconnect())
    }

    /// Returns a payload of `len` bytes, as an eager push sends it, for the network tests.
    pub(crate) fn test_gossip(len: usize) -> Self {
        Message::Gossip(plumtree::Message::test_gossip(len))
    }

    /// Returns a payload with `content`, as its publisher sends it, for the network tests.
    pub(crate) fn test_payload(content: Bytes) -> Self {
        Message::Gossip(plumtree::Message::test_payload(content))
    }

    /// Returns an `IHave` of one message, for the network tests.
    pub(crate) fn test_ihave() -> Self {
        Message::Gossip(plumtree::Message::test_ihave())
    }

    /// Returns a `Prune`, for the network tests.
    pub(crate) fn test_prune() -> Self {
        Message::Gossip(plumtree::Message::test_prune())
    }

    /// Returns a shuffle from `origin` carrying no nodes, for the network tests.
    pub(crate) fn test_shuffle(origin: PI, ttl: u16) -> Self {
        Message::Swarm(hyparview::Message::test_shuffle(origin, ttl))
    }
}

impl<PI> Message<PI> {
    /// Get the kind of this message
    pub fn kind(&self) -> MessageKind {
        match self {
            Message::Swarm(_) => MessageKind::Control,
            Message::Gossip(message) => match message {
                plumtree::Message::Gossip(_) => MessageKind::Data,
                _ => MessageKind::Control,
            },
        }
    }

    /// Returns `true` if this is a disconnect message (which is the last message sent to a peer per topic).
    pub fn is_disconnect(&self) -> bool {
        matches!(self, Message::Swarm(hyparview::Message::Disconnect(_)))
    }

    /// Returns `true` if this is a `Neighbor` request that the peer can refuse.
    #[cfg(feature = "net")]
    pub(crate) fn is_refusable_request(&self) -> bool {
        matches!(self, Message::Swarm(message) if message.is_refusable_request())
    }

    /// Returns `true` if this announces messages, which the peer can still request.
    #[cfg(feature = "net")]
    pub(crate) fn is_announcement(&self) -> bool {
        matches!(self, Message::Gossip(plumtree::Message::IHave(_)))
    }
}

/// An event to be emitted to the application for a particular topic.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Debug, Serialize, Deserialize)]
#[non_exhaustive]
pub enum Event<PI> {
    /// We have a new, direct neighbor in the swarm membership layer for this topic
    NeighborUp(PI),
    /// We dropped a direct neighbor in the swarm membership layer for this topic
    NeighborDown(PI),
    /// A gossip message was received for this topic
    Received(GossipEvent<PI>),
}

/// A timer to be registered for a particular topic.
///
/// This should be treated as an opaque value by the implementer and, once emitted, simply returned
/// to the protocol through [`InEvent::TimerExpired`].
#[derive(Clone, From, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub enum Timer<PI> {
    /// A timer for the swarm layer
    Swarm(hyparview::Timer<PI>),
    /// A timer for the gossip layer
    Gossip(plumtree::Timer),
}

/// A command to the protocol state for a particular topic.
#[derive(Clone, derive_more::Debug)]
#[non_exhaustive]
pub enum Command<PI> {
    /// Join this topic and connect to peers.
    ///
    /// If the list of peers is empty, will prepare the state and accept incoming join requests,
    /// but only become operational after the first join request by another peer.
    Join(Vec<PI>),
    /// Join this topic as [`Command::Join`] does, and ask the peers for no message body.
    ///
    /// The node keeps its place in the membership layer: it is introduced to joiners, it gets
    /// neighbor events, and it takes part in the healing of the membership. Each neighbor puts
    /// it in its lazy set, so it gets no message body. It does not repair messages and it does
    /// not broadcast: a [`Command::Broadcast`] is dropped.
    ///
    /// The command that creates the topic state sets the mode, and the mode stays. On a topic
    /// that exists, this command does the same as [`Command::Join`].
    JoinLazyOnly(Vec<PI>),
    /// Ask peers to be neighbors, with low priority. It does nothing before a
    /// [`Command::Join`].
    Neighbor(Vec<PI>),
    /// Broadcast a message for this topic.
    Broadcast(#[debug("<{}b>", _0.len())] Bytes, Scope),
    /// Drop these neighbors, and do not dial them until they are joined again.
    LeavePeers(Vec<PI>),
    /// Name the peers that take no slot of the active view. The list replaces the last one.
    UncountedPeers(Vec<PI>),
    /// Leave this topic and drop all state.
    Quit,
}

/// Protocol configuration
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Config {
    /// Configuration for the swarm membership layer
    pub membership: hyparview::Config,
    /// Configuration for the gossip broadcast layer
    pub broadcast: plumtree::Config,
    /// Max message size in bytes.
    ///
    /// This size should be the same across a network to ensure all nodes can transmit and read large messages.
    ///
    /// At minimum, this size should be large enough to send gossip control messages. This can vary, depending on the size of the [`PeerIdentity`] you use and the size of the [`PeerData`] you transmit in your messages.
    ///
    /// The default is [`DEFAULT_MAX_MESSAGE_SIZE`].
    pub max_message_size: usize,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            membership: Default::default(),
            broadcast: Default::default(),
            max_message_size: DEFAULT_MAX_MESSAGE_SIZE,
        }
    }
}

/// The topic state maintains the swarm membership and broadcast tree for a particular topic.
#[derive(Debug)]
pub struct State<PI, R> {
    pub(crate) swarm: hyparview::State<PI, R>,
    pub(crate) gossip: plumtree::State<PI>,
}

impl<PI: PeerIdentity, R: Rng> State<PI, R> {
    /// Initialize the local state with a custom random number generator.
    ///
    /// ## Panics
    ///
    /// Panics if [`Config::max_message_size`] is below [`MIN_MAX_MESSAGE_SIZE`].
    #[cfg(any(test, feature = "experimental-proto-internals"))]
    pub fn with_rng(me: PI, me_data: Option<PeerData>, config: Config, rng: R) -> Self {
        Self::with_rng_and_lazy_only(me, me_data, config, rng, false)
    }

    /// Initialize the local state with a custom random number generator. A `lazy_only` node asks
    /// for no message body, see [`Command::JoinLazyOnly`].
    ///
    /// ## Panics
    ///
    /// Panics if [`Config::max_message_size`] is below [`MIN_MAX_MESSAGE_SIZE`].
    pub fn with_rng_and_lazy_only(
        me: PI,
        me_data: Option<PeerData>,
        config: Config,
        rng: R,
        lazy_only: bool,
    ) -> Self {
        assert!(
            config.max_message_size >= MIN_MAX_MESSAGE_SIZE,
            "max_message_size must be at least {MIN_MAX_MESSAGE_SIZE}"
        );
        Self {
            swarm: hyparview::State::new(me, me_data, config.membership, rng),
            gossip: plumtree::State::with_lazy_only(
                me,
                config.broadcast,
                max_plumtree_size(config.max_message_size),
                lazy_only,
            ),
        }
    }

    /// Returns whether this node asks for no message body, see [`Command::JoinLazyOnly`].
    pub fn is_lazy_only(&self) -> bool {
        self.gossip.is_lazy_only()
    }

    /// Handles an incoming event, and puts what it does into `io`.
    pub fn handle(&mut self, event: InEvent<PI>, now: Instant, io: &mut impl IO<PI>) {
        let swarm = &mut self.swarm;
        // The membership layer writes through the wrapper. The broadcast layer writes to `io`
        // directly.
        let mut io = SwarmIO {
            io,
            gossip: &mut self.gossip,
        };
        match event {
            InEvent::Command(command) => match command {
                Command::Join(peers) => {
                    for peer in peers {
                        swarm.handle(SwarmIn::RequestJoin(peer), &mut io);
                    }
                }
                Command::JoinLazyOnly(peers) => {
                    for peer in peers {
                        swarm.handle(SwarmIn::RequestJoin(peer), &mut io);
                    }
                }
                Command::Neighbor(peers) => {
                    for peer in peers {
                        swarm.handle(SwarmIn::RequestNeighbor(peer), &mut io);
                    }
                }
                Command::Broadcast(data, scope) => {
                    io.gossip
                        .handle(GossipIn::Broadcast(data, scope), now, io.io)
                }
                Command::LeavePeers(peers) => swarm.handle(SwarmIn::Leave(peers), &mut io),
                Command::UncountedPeers(peers) => {
                    swarm.handle(SwarmIn::UncountedPeers(peers), &mut io)
                }
                Command::Quit => {
                    // The quit empties the active view without a `NeighborDown`.
                    for peer in swarm.active_view.iter() {
                        io.gossip.on_neighbor_down(*peer);
                    }
                    swarm.handle(SwarmIn::Quit, &mut io);
                }
            },
            InEvent::RecvMessage(from, message) => match message {
                Message::Swarm(message) => {
                    swarm.handle(SwarmIn::RecvMessage(from, message), &mut io)
                }
                Message::Gossip(message) => {
                    io.gossip
                        .handle(GossipIn::RecvMessage(from, message), now, io.io)
                }
            },
            InEvent::TimerExpired(timer) => match timer {
                Timer::Swarm(timer) => swarm.handle(SwarmIn::TimerExpired(timer), &mut io),
                Timer::Gossip(timer) => io.gossip.handle(GossipIn::TimerExpired(timer), now, io.io),
            },
            InEvent::PeerDisconnected(peer) => {
                swarm.handle(SwarmIn::PeerDisconnected(peer), &mut io);
                io.gossip.on_neighbor_down(peer);
            }
            InEvent::UpdatePeerData(data) => swarm.handle(SwarmIn::UpdatePeerData(data), &mut io),
        }

        #[cfg(test)]
        self.check_invariants();
    }

    /// Panics if Plumtree's peers are not exactly HyParView's neighbors.
    #[cfg(test)]
    fn check_invariants(&self) {
        let gossip = &self.gossip;
        let peers: std::collections::BTreeSet<_> = gossip
            .eager_push_peers
            .union(&gossip.lazy_push_peers)
            .collect();
        let neighbors: std::collections::BTreeSet<_> = self.swarm.active_view.iter().collect();
        assert_eq!(peers, neighbors, "Plumtree's peers are not the neighbors");
    }

    /// Reset all statistics.
    #[cfg(feature = "experimental-proto-internals")]
    pub fn reset_stats(&mut self) {
        self.gossip.stats = Default::default();
    }

    /// Get statistics for the gossip broadcast state
    ///
    /// TODO: Remove/replace with metrics?
    #[cfg(feature = "experimental-proto-internals")]
    pub fn gossip_stats(&self) -> &plumtree::Stats {
        self.gossip.stats()
    }

    /// Returns whether the topic wants a connection to `peer`.
    ///
    /// See [`hyparview::State::wants_connection`].
    pub(crate) fn wants_connection(&self, peer: &PI) -> bool {
        self.swarm.wants_connection(peer)
    }

    #[cfg(feature = "net")]
    pub(crate) fn join_is_pending(&self, peer: &PI) -> bool {
        self.swarm.join_is_pending(peer)
    }

    /// Check if this topic has any active (connected) peers.
    #[cfg(any(test, feature = "experimental-proto-internals"))]
    pub fn has_active_peers(&self) -> bool {
        !self.swarm.active_view.is_empty()
    }
}

/// The IO of the membership layer: its neighbor changes reach the broadcast layer first.
struct SwarmIO<'a, PI, E> {
    io: &'a mut E,
    gossip: &'a mut plumtree::State<PI>,
}

impl<PI: PeerIdentity, E: IO<PI>> IO<PI> for SwarmIO<'_, PI, E> {
    fn send(&mut self, peer: PI, message: impl Into<Message<PI>>) -> Option<Message<PI>> {
        let message = message.into();
        let completes_link = matches!(&message, Message::Swarm(hyparview::Message::Neighbor(_)));
        let dropped = self.io.send(peer, message);
        if completes_link {
            self.gossip.on_neighbor_message_sent(peer, self.io);
        }
        dropped
    }

    fn emit(&mut self, event: Event<PI>) {
        match &event {
            Event::NeighborUp(peer) => self.gossip.on_neighbor_up(*peer, self.io),
            Event::NeighborDown(peer) => self.gossip.on_neighbor_down(*peer),
            _ => {}
        }
        self.io.emit(event);
    }

    fn schedule(&mut self, delay: Duration, timer: impl Into<Timer<PI>>) {
        self.io.schedule(delay, timer);
    }

    fn peer_data(&mut self, peer: PI, data: PeerData) {
        self.io.peer_data(peer, data);
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    /// An output of the topic state, as a value, for the tests.
    ///
    /// A `VecDeque` of these implements [`IO`].
    #[derive(Debug, PartialEq, Eq)]
    pub(crate) enum OutEvent<PI> {
        /// Send a message on the network
        SendMessage(PI, Message<PI>),
        /// Emit an event to the application.
        EmitEvent(Event<PI>),
        /// Schedules a timer.
        ///
        /// The runtime sends an [InEvent::TimerExpired] after the duration.
        ScheduleTimer(Duration, Timer<PI>),
        /// Emitted when new [`PeerData`] was received for a peer.
        PeerData(PI, PeerData),
    }

    impl<PI> IO<PI> for VecDeque<OutEvent<PI>> {
        fn send(&mut self, peer: PI, message: impl Into<Message<PI>>) -> Option<Message<PI>> {
            self.push_back(OutEvent::SendMessage(peer, message.into()));
            None
        }

        fn emit(&mut self, event: Event<PI>) {
            self.push_back(OutEvent::EmitEvent(event));
        }

        fn schedule(&mut self, delay: Duration, timer: impl Into<Timer<PI>>) {
            self.push_back(OutEvent::ScheduleTimer(delay, timer.into()));
        }

        fn peer_data(&mut self, peer: PI, data: PeerData) {
            self.push_back(OutEvent::PeerData(peer, data));
        }
    }

    /// A broadcast goes out if its frame fits the limit at every round, and not otherwise.
    #[test]
    fn broadcast_fits_the_frame_limit_at_every_round() {
        let content = Bytes::from(vec![1; 1024]);
        let goes_out = |max_message_size: usize| {
            let now = Instant::now();
            let config = Config {
                max_message_size,
                ..Config::default()
            };
            let mut state = State::with_rng(0u32, None, config, rand::rng());
            let join = InEvent::RecvMessage(1, Message::Swarm(hyparview::Message::Join(None)));
            state.handle(join, now, &mut VecDeque::new());
            let broadcast = InEvent::Command(Command::Broadcast(content.clone(), Scope::Swarm));
            let mut out = VecDeque::new();
            state.handle(broadcast, now, &mut out);
            out.iter().any(|event| {
                matches!(
                    event,
                    OutEvent::SendMessage(1, Message::Gossip(plumtree::Message::Gossip(_)))
                )
            })
        };
        // The frame holds the enum tag of the topic message, and must be shorter than the limit.
        let limit = plumtree::max_gossip_size(content.len(), Scope::Swarm) + 2;
        assert!(goes_out(limit));
        assert!(!goes_out(limit - 1));
    }
}

/// Tests of a node that asks for no message body, with every message delivered by hand.
#[cfg(test)]
mod lazy_only_tests {
    use std::collections::BTreeMap;

    use rand::{rngs::ChaCha12Rng, SeedableRng};

    use super::{tests::OutEvent, *};

    type Node = State<u32, ChaCha12Rng>;

    /// The node that asks for no body.
    const LAZY: u32 = 2;

    /// A mesh of nodes. Node `i` is at index `i`. Only the timers of the broadcast layer fire,
    /// and only when a test says so.
    struct Mesh {
        nodes: Vec<Node>,
        queue: VecDeque<(u32, u32, Message<u32>)>,
        timers: Vec<(u32, plumtree::Timer)>,
        /// The bodies on the wire, per sender and receiver.
        bodies: BTreeMap<(u32, u32), usize>,
        /// The `Prune` messages on the wire, per sender and receiver.
        prunes: BTreeMap<(u32, u32), usize>,
        grafts: usize,
        /// The announcements on the wire, per sender and receiver.
        ihaves: BTreeMap<(u32, u32), usize>,
        /// The messages that each node handed to its application.
        delivered: BTreeMap<u32, usize>,
        lifo: bool,
    }

    impl Mesh {
        /// A mesh of `size` nodes. If `lazy` is true, node `LAZY` asks for no body.
        fn new(size: u32, lifo: bool, lazy: bool) -> Self {
            let nodes = (0..size)
                .map(|id| {
                    let rng = ChaCha12Rng::seed_from_u64(u64::from(id));
                    let lazy_only = lazy && id == LAZY;
                    State::with_rng_and_lazy_only(id, None, Config::default(), rng, lazy_only)
                })
                .collect();
            Self {
                nodes,
                queue: VecDeque::new(),
                timers: Vec::new(),
                bodies: BTreeMap::new(),
                prunes: BTreeMap::new(),
                grafts: 0,
                ihaves: BTreeMap::new(),
                delivered: BTreeMap::new(),
                lifo,
            }
        }

        fn handle(&mut self, node: u32, event: InEvent<u32>) {
            let mut out = VecDeque::new();
            self.nodes[node as usize].handle(event, Instant::now(), &mut out);
            for event in out {
                match event {
                    OutEvent::SendMessage(to, message) => {
                        match &message {
                            Message::Gossip(plumtree::Message::Gossip(_)) => {
                                *self.bodies.entry((node, to)).or_default() += 1;
                            }
                            Message::Gossip(plumtree::Message::Prune) => {
                                *self.prunes.entry((node, to)).or_default() += 1;
                            }
                            Message::Gossip(plumtree::Message::Graft(_)) => self.grafts += 1,
                            Message::Gossip(plumtree::Message::IHave(_)) => {
                                *self.ihaves.entry((node, to)).or_default() += 1;
                            }
                            _ => {}
                        }
                        self.queue.push_back((node, to, message));
                    }
                    OutEvent::EmitEvent(Event::Received(_)) => {
                        *self.delivered.entry(node).or_default() += 1;
                    }
                    OutEvent::ScheduleTimer(_, Timer::Gossip(timer))
                        if !matches!(timer, plumtree::Timer::EvictCache) =>
                    {
                        self.timers.push((node, timer));
                    }
                    _ => {}
                }
            }
        }

        fn command(&mut self, node: u32, command: Command<u32>) {
            self.handle(node, InEvent::Command(command));
        }

        /// Delivers the message that is next in the order of this mesh. Returns false if none.
        fn step(&mut self) -> bool {
            let next = if self.lifo {
                self.queue.pop_back()
            } else {
                self.queue.pop_front()
            };
            let Some((from, to, message)) = next else {
                return false;
            };
            self.handle(to, InEvent::RecvMessage(from, message));
            true
        }

        /// Delivers messages, and fires the broadcast timers, until nothing is left.
        fn settle(&mut self) {
            for _ in 0..10_000 {
                if self.step() {
                    continue;
                }
                if self.timers.is_empty() {
                    return;
                }
                for (node, timer) in std::mem::take(&mut self.timers) {
                    self.handle(node, InEvent::TimerExpired(Timer::Gossip(timer)));
                }
            }
            panic!("the exchange did not end");
        }

        /// Starts the topic on node 0, and joins each other node through node 0.
        fn join_all(&mut self) {
            self.command(0, Command::Join(vec![]));
            for node in 1..self.nodes.len() as u32 {
                self.command(node, Command::Join(vec![0]));
                self.settle();
            }
        }

        fn broadcast(&mut self, node: u32, content: &'static str) {
            self.command(
                node,
                Command::Broadcast(Bytes::from_static(content.as_bytes()), Scope::Swarm),
            );
            self.settle();
        }

        fn bodies_to(&self, to: u32) -> usize {
            self.bodies
                .iter()
                .filter(|((_, receiver), _)| *receiver == to)
                .map(|(_, count)| count)
                .sum()
        }

        fn delivered_to(&self, node: u32) -> usize {
            self.delivered.get(&node).copied().unwrap_or(0)
        }

        /// Forgets the counts, so a test counts from this point.
        fn reset_counts(&mut self) {
            self.bodies.clear();
            self.prunes.clear();
            self.grafts = 0;
            self.ihaves.clear();
            self.delivered.clear();
        }

        fn neighbors(&self, node: u32) -> Vec<u32> {
            self.nodes[node as usize]
                .swarm
                .active_view
                .iter()
                .copied()
                .collect()
        }

        /// The nodes that hold `LAZY` in their eager set.
        fn eager_holders(&self) -> Vec<u32> {
            (0..self.nodes.len() as u32)
                .filter(|id| {
                    self.nodes[*id as usize]
                        .gossip
                        .eager_push_peers
                        .contains(&LAZY)
                })
                .collect()
        }
    }

    const CONTENT: [&str; 6] = ["m0", "m1", "m2", "m3", "m4", "m5"];

    /// The control: a node that does not ask for the mode gets the bodies, so the tests below
    /// count something.
    #[test]
    fn a_node_in_the_default_mode_gets_the_bodies() {
        let mut mesh = Mesh::new(4, false, false);
        mesh.join_all();
        mesh.reset_counts();
        mesh.broadcast(0, CONTENT[0]);
        assert!(mesh.bodies_to(LAZY) >= 1, "no body reached the node");
        assert_eq!(mesh.delivered_to(LAZY), 1);
    }

    /// After the settle, no neighbor sends a body to the node, whatever the origin of the
    /// message. A receiver that pushes on counts as a sender.
    #[test]
    fn a_lazy_only_node_gets_no_body_from_any_neighbor() {
        let mut mesh = Mesh::new(4, false, true);
        mesh.join_all();
        mesh.reset_counts();
        for (index, origin) in [0, 1, 3, 0, 1, 3].into_iter().enumerate() {
            mesh.broadcast(origin, CONTENT[index]);
        }
        assert_eq!(mesh.bodies_to(LAZY), 0, "{:?}", mesh.bodies);
        assert_eq!(mesh.delivered_to(LAZY), 0);
        assert!(
            mesh.eager_holders().is_empty(),
            "{:?}",
            mesh.eager_holders()
        );
        for node in [0, 1, 3] {
            assert_eq!(mesh.delivered_to(node), 4, "node {node} missed a message");
        }
    }

    /// The node answers a body with a `Prune`, drops it, and forwards nothing.
    #[test]
    fn a_lazy_only_node_answers_a_body_with_a_prune_and_drops_it() {
        let mut mesh = Mesh::new(3, false, true);
        mesh.join_all();
        mesh.reset_counts();
        // A body from a neighbor that has the node in its eager set: the state of the race.
        let body = {
            let mut sender = Mesh::new(2, false, false);
            sender.join_all();
            sender.command(
                0,
                Command::Broadcast(Bytes::from_static(b"raced"), Scope::Swarm),
            );
            sender
                .queue
                .iter()
                .find_map(|(_, _, message)| match message {
                    Message::Gossip(plumtree::Message::Gossip(gossip)) => Some(gossip.clone()),
                    _ => None,
                })
                .expect("the broadcast has a body")
        };
        mesh.handle(
            LAZY,
            InEvent::RecvMessage(0, Message::Gossip(plumtree::Message::Gossip(body))),
        );
        mesh.settle();
        assert_eq!(mesh.delivered_to(LAZY), 0);
        assert_eq!(mesh.prunes.get(&(LAZY, 0)).copied(), Some(1));
        assert_eq!(
            mesh.bodies
                .iter()
                .filter(|((from, _), _)| *from == LAZY)
                .count(),
            0
        );
    }

    /// The node never asks for a body: an `IHave` that times out leads to no `Graft`.
    #[test]
    fn a_lazy_only_node_sends_no_graft_on_an_announcement() {
        let mut mesh = Mesh::new(3, false, true);
        mesh.join_all();
        mesh.reset_counts();
        let ihave = plumtree::Message::test_ihave();
        mesh.handle(LAZY, InEvent::RecvMessage(0, Message::Gossip(ihave)));
        mesh.settle();
        assert_eq!(mesh.grafts, 0);
        assert_eq!(mesh.delivered_to(LAZY), 0);
    }

    /// A joiner through the node is still introduced, and the swarm still serves the joiner.
    #[test]
    fn a_joiner_through_a_lazy_only_node_is_introduced() {
        let mut mesh = Mesh::new(5, false, true);
        mesh.command(0, Command::Join(vec![]));
        mesh.command(1, Command::Join(vec![0]));
        mesh.settle();
        mesh.command(LAZY, Command::Join(vec![0]));
        mesh.settle();
        mesh.command(3, Command::Join(vec![LAZY]));
        mesh.settle();
        assert!(!mesh.neighbors(3).is_empty(), "the joiner has no neighbor");
        assert!(
            mesh.neighbors(3).iter().any(|peer| *peer != LAZY),
            "the joiner is linked to {:?} only",
            mesh.neighbors(3)
        );
        mesh.reset_counts();
        mesh.broadcast(0, CONTENT[0]);
        assert_eq!(mesh.delivered_to(3), 1);
        assert_eq!(mesh.bodies_to(LAZY), 0);
    }

    /// A neighbor that leaves and comes back puts the node in its lazy set again, before any
    /// body.
    #[test]
    fn a_lazy_only_node_prunes_again_when_a_neighbor_comes_back() {
        let mut mesh = Mesh::new(3, false, true);
        mesh.join_all();
        mesh.handle(LAZY, InEvent::PeerDisconnected(0));
        mesh.handle(0, InEvent::PeerDisconnected(LAZY));
        mesh.settle();
        assert!(
            !mesh.neighbors(0).contains(&LAZY),
            "setup: the link is down"
        );
        mesh.reset_counts();
        mesh.command(0, Command::Neighbor(vec![LAZY]));
        mesh.settle();
        assert!(mesh.neighbors(0).contains(&LAZY), "setup: the link is up");
        assert!(
            mesh.prunes.get(&(LAZY, 0)).copied().unwrap_or(0) >= 1,
            "no Prune: {:?}",
            mesh.prunes
        );
        mesh.broadcast(1, CONTENT[0]);
        mesh.broadcast(0, CONTENT[1]);
        assert_eq!(mesh.bodies_to(LAZY), 0, "{:?}", mesh.bodies);
        assert!(mesh.eager_holders().is_empty());
    }

    /// A command does not change the mode of a node that exists: `JoinLazyOnly` on a node that
    /// the constructor made a default node does not make it prune.
    #[test]
    fn the_command_does_not_change_the_mode() {
        let mut mesh = Mesh::new(3, false, false);
        mesh.command(0, Command::Join(vec![]));
        mesh.command(1, Command::Join(vec![0]));
        mesh.settle();
        mesh.command(LAZY, Command::JoinLazyOnly(vec![0]));
        mesh.settle();
        assert!(!mesh.nodes[LAZY as usize].is_lazy_only());
        mesh.reset_counts();
        mesh.broadcast(0, CONTENT[0]);
        assert!(mesh.bodies_to(LAZY) >= 1, "the node was lazy-only");
        assert_eq!(mesh.prunes.get(&(LAZY, 0)).copied().unwrap_or(0), 0);
    }

    /// A lazy-only node does not broadcast: no body and no announcement leave it.
    #[test]
    fn a_lazy_only_node_does_not_broadcast() {
        let mut mesh = Mesh::new(3, false, true);
        mesh.join_all();
        mesh.reset_counts();
        mesh.broadcast(LAZY, CONTENT[0]);
        assert!(mesh.bodies.is_empty(), "{:?}", mesh.bodies);
        assert!(mesh.ihaves.is_empty(), "{:?}", mesh.ihaves);
        assert_eq!(mesh.delivered_to(0), 0);
        assert_eq!(mesh.delivered_to(1), 0);
    }

    /// The node asks first for the link, and its neighbors still send it no body.
    #[test]
    fn a_lazy_only_node_that_asks_for_the_link_gets_no_body() {
        let mut mesh = Mesh::new(3, false, true);
        mesh.command(0, Command::Join(vec![]));
        mesh.command(1, Command::Join(vec![0]));
        mesh.settle();
        mesh.command(LAZY, Command::Join(vec![]));
        mesh.command(LAZY, Command::Neighbor(vec![0]));
        mesh.settle();
        assert!(mesh.neighbors(LAZY).contains(&0), "setup: the link is up");
        mesh.reset_counts();
        mesh.broadcast(0, CONTENT[0]);
        mesh.broadcast(1, CONTENT[1]);
        assert_eq!(mesh.bodies_to(LAZY), 0, "{:?}", mesh.bodies);
        assert!(mesh.eager_holders().is_empty());
    }

    /// A neighbor that joins the node again with a `Join` still sends it no body.
    #[test]
    fn a_neighbor_that_joins_the_lazy_only_node_again_sends_no_body() {
        let mut mesh = Mesh::new(3, false, true);
        mesh.join_all();
        mesh.command(1, Command::Join(vec![LAZY]));
        mesh.settle();
        mesh.reset_counts();
        mesh.broadcast(0, CONTENT[0]);
        mesh.broadcast(1, CONTENT[1]);
        assert_eq!(mesh.bodies_to(LAZY), 0, "{:?}", mesh.bodies);
        assert!(mesh.eager_holders().is_empty());
    }

    /// Measures the race of the `Prune`: a broadcast that starts while the join is in flight. It
    /// prints, for each order of delivery and each point of the join, how many bodies reach the
    /// node. After the join settles, no body reaches it.
    #[test]
    fn the_prune_race_ends_after_one_body_per_neighbor() {
        for lifo in [false, true] {
            let mut first_body = Vec::new();
            for point in 0..40 {
                let mut mesh = Mesh::new(4, lifo, true);
                mesh.command(0, Command::Join(vec![]));
                mesh.command(1, Command::Join(vec![0]));
                mesh.settle();
                mesh.command(3, Command::Join(vec![0]));
                mesh.settle();
                mesh.reset_counts();
                mesh.command(LAZY, Command::Join(vec![0]));
                for _ in 0..point {
                    mesh.step();
                }
                mesh.command(
                    0,
                    Command::Broadcast(Bytes::from_static(b"in flight"), Scope::Swarm),
                );
                mesh.settle();
                assert!(
                    mesh.bodies_to(LAZY) <= mesh.neighbors(LAZY).len(),
                    "more than 1 body per neighbor: {:?}",
                    mesh.bodies
                );
                first_body.push(mesh.bodies_to(LAZY));
                for (index, content) in CONTENT.iter().enumerate() {
                    let before = mesh.bodies_to(LAZY);
                    mesh.broadcast(index as u32 % 2, content);
                    assert_eq!(
                        mesh.bodies_to(LAZY),
                        before,
                        "a body after the settle, order lifo={lifo}, point {point}"
                    );
                }
                assert_eq!(mesh.delivered_to(LAZY), 0);
            }
            let with_body = first_body.iter().filter(|count| **count > 0).count();
            println!(
                "LAZYRACE lifo={lifo} points=40 with_body={with_body} max_bodies={}",
                first_body.iter().max().unwrap()
            );
        }
    }
}

//! Implementation of the HyParView membership protocol
//!
//! The implementation is based on [this paper][paper] by Joao Leitao, Jose Pereira, Luís Rodrigues
//! and the [example implementation][impl] by Bartosz Sypytkowski
//!
//! [paper]: https://asc.di.fct.unl.pt/~jleitao/pdf/dsn07-leitao.pdf
//! [impl]: https://gist.github.com/Horusiath/84fac596101b197da0546d1697580d99

use std::collections::{hash_map, HashMap, HashSet, VecDeque};

use derive_more::{From, Sub};
use n0_future::time::Duration;
use rand::{
    rngs::ThreadRng,
    seq::{IndexedRandom, IteratorRandom},
    Rng, RngExt,
};
use serde::{Deserialize, Serialize};
use tracing::debug;

use super::{
    topic::{Event, IO},
    util::IndexSet,
    PeerData, PeerIdentity, PeerInfo,
};

/// Delay before the first shuffle.
///
/// The interval doubles after each shuffle up to [`Config::shuffle_interval`].
/// A join leaves the passive view small and lopsided: it holds only the peers
/// that `ForwardJoin` walks passed through. The first shuffles fill it. The HyParView
/// paper shuffles at a fixed period, without jitter.
const INITIAL_SHUFFLE_INTERVAL: Duration = Duration::from_secs(1);

/// Interval of the maintenance pass.
///
/// In each pass, a node without any peer rejoins through its bootstrap peers,
/// and a node short of neighbors starts a refill. A node is short of neighbors
/// when its active view is less than half full.
///
/// The HyParView paper has no such pass. Partisan runs the same check, which
/// it calls "random promotion", every 5s.
const MAINTENANCE_INTERVAL: Duration = Duration::from_secs(5);

/// The most peers for which we keep the data that others pass on.
const MAX_PEER_DATA: usize = 1024;

/// How long past its timeout the request of a left peer stays, so that a late answer is not read
/// as a request.
///
/// The net layer sets no limit for a dial, so the one of QUIC ends it: `max_idle_timeout` of the
/// transport config, 30 s by default in noq, which iroh keeps.
const LATE_ANSWER_TIMEOUT: Duration = Duration::from_secs(30);

/// How long a request with high priority holds back the next one. A dial to a peer that is gone
/// can hang for the whole timeout of the request, and longer than that the node does not wait.
const HIGH_ASK_WAIT: Duration = Duration::from_secs(1);

/// Delay before the one retry of a Join requested by the caller.
///
/// Allow time for a first dial and the reply, including over a relay.
const JOIN_RETRY_DELAY: Duration = Duration::from_secs(10);

/// Maximum number of maintenance passes between two rejoins, or between two refills.
///
/// A node without any peer rejoins in its 1st, 2nd, 4th, and 8th pass alone,
/// and then in every 12th: first after 5s, later once a minute. A short node
/// refills on the same schedule, counted from the last time it gained a
/// neighbor.
const MAX_BACKOFF_PASSES: u32 = 12;

/// Maximum number of neighbor requests a short node sends in one refill.
///
/// When a request fails, the node asks the next passive peer right away. If
/// all passive peers have full active views, every request fails, and without
/// a limit the node would dial each of them in every refill.
const MAX_REQUESTS_PER_REFILL: usize = 3;

/// Returns whether the `n`th pass of a backoff rejoins or refills, see [`MAX_BACKOFF_PASSES`].
fn backoff_due(n: u32) -> bool {
    if n < MAX_BACKOFF_PASSES {
        n.is_power_of_two()
    } else {
        n.is_multiple_of(MAX_BACKOFF_PASSES)
    }
}

/// Maximum number of contacts a topic remembers for a rejoin.
///
/// The topic keeps the contacts of the latest joins. An isolated node sends a
/// join to each of them.
const MAX_BOOTSTRAP_PEERS: usize = 8;

/// Maximum number of recent neighbors a topic remembers for a rejoin.
const MAX_RECENT_NEIGHBORS: usize = 8;

/// How many peers the application can name as uncounted. The rest of a longer list is ignored.
pub(crate) const MAX_UNCOUNTED_PEERS: usize = 4;

/// Input event for HyParView
#[derive(Debug)]
pub enum InEvent<PI> {
    /// A [`Message`] was received from a peer.
    RecvMessage(PI, Message<PI>),
    /// A timer has expired.
    TimerExpired(Timer<PI>),
    /// A peer was disconnected on the IO layer.
    PeerDisconnected(PI),
    /// Send a join request to a peer.
    RequestJoin(PI),
    /// Ask a peer to be a neighbor, with low priority.
    RequestNeighbor(PI),
    /// Name the peers that take no slot of the active view. The list replaces the last one.
    UncountedPeers(Vec<PI>),
    /// Update the peer data that is transmitted on join requests.
    UpdatePeerData(PeerData),
    /// Drop these peers, and do not dial them until the application joins them again.
    Leave(Vec<PI>),
    /// Quit the swarm, informing peers about us leaving.
    Quit,
}

/// Kinds of timers HyParView needs to schedule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Timer<PI> {
    DoShuffle,
    DoMaintenance,
    /// The timeout of the `Neighbor` to the peer with the given id.
    ///
    /// The id tells it from the timer of an earlier `Neighbor` to the same peer.
    PendingNeighborRequest(PI, u64),
    /// The end of the request of a left peer, see `LATE_ANSWER_TIMEOUT`.
    LeftNeighborRequest(PI, u64),
    /// The request with high priority to the peer no longer holds back the next one.
    HighAskWaited(PI, u64),
    /// The one retry of an unanswered Join, with its request id.
    RetryJoin(PI, u64),
}

/// Messages that we can send and receive from peers within the topic.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum Message<PI> {
    /// Sent to a peer if you want to join the swarm
    Join(Option<PeerData>),
    /// Introduces a new member to the receiver.
    ///
    /// A node that receives a `Join` sends a `ForwardJoin` to the peers of its active view.
    ForwardJoin(ForwardJoin<PI>),
    /// Asks a peer to exchange contacts, to refresh the passive views.
    ///
    /// A node sends it from time to time.
    Shuffle(Shuffle<PI>),
    /// Answers a [`Message::Shuffle`] with random peers from the active and passive views.
    ShuffleReply(ShuffleReply<PI>),
    /// Asks the receiver to add the sender to its active view.
    ///
    /// If [`Neighbor::priority`] is [`Priority::High`], the receiver cannot deny the request.
    Neighbor(Neighbor),
    /// Asks the receiver to drop the sender from its active view.
    ///
    /// If [`Disconnect::alive`] is true, the sender does not shut down, so the receiver adds it to
    /// its passive view.
    Disconnect(Disconnect),
}

impl<PI> Message<PI> {
    /// The message without the data of the peers that it names.
    pub(super) fn without_peer_data(self) -> Self {
        let without = |nodes: Vec<PeerInfo<PI>>| {
            nodes
                .into_iter()
                .map(|peer| PeerInfo { data: None, ..peer })
                .collect()
        };
        match self {
            Self::Join(_) => Self::Join(None),
            Self::ForwardJoin(ForwardJoin { peer, ttl }) => Self::ForwardJoin(ForwardJoin {
                peer: PeerInfo { data: None, ..peer },
                ttl,
            }),
            Self::Shuffle(Shuffle { origin, nodes, ttl }) => Self::Shuffle(Shuffle {
                origin,
                nodes: without(nodes),
                ttl,
            }),
            Self::ShuffleReply(ShuffleReply { nodes }) => Self::ShuffleReply(ShuffleReply {
                nodes: without(nodes),
            }),
            Self::Neighbor(Neighbor { priority, data: _ }) => Self::Neighbor(Neighbor {
                priority,
                data: None,
            }),
            Self::Disconnect(details) => Self::Disconnect(details),
        }
    }
}

/// The time-to-live for this message.
///
/// Each time a message is forwarded, the `Ttl` is decreased by 1. If the `Ttl` reaches 0, it
/// should not be forwarded further.
#[derive(From, Sub, Eq, PartialEq, Clone, Debug, Copy, Serialize, Deserialize)]
pub struct Ttl(pub(crate) u16);
impl Ttl {
    /// Returns `true` once the message may not be forwarded any further.
    pub fn expired(&self) -> bool {
        *self == Ttl(0)
    }
    /// Returns the `Ttl` to forward a message with, one hop lower.
    pub fn next(&self) -> Ttl {
        Ttl(self.0.saturating_sub(1))
    }
}

impl<PI> Message<PI> {
    /// Returns whether this is a `Neighbor` that the receiver can refuse.
    ///
    /// The reply that accepts a request has the priority of the request, so this
    /// also holds for an accepting reply.
    #[cfg(feature = "net")]
    pub(crate) fn is_refusable_request(&self) -> bool {
        matches!(
            self,
            Message::Neighbor(Neighbor {
                priority: Priority::Low,
                ..
            })
        )
    }

    /// Returns a `Disconnect` that says that we are not on the topic.
    pub(crate) fn left() -> Self {
        Message::Disconnect(Disconnect {
            alive: false,
            _respond: false,
        })
    }
}

#[cfg(test)]
impl<PI> Message<PI> {
    /// Returns a shuffle from `origin` carrying no nodes, for tests outside this module.
    pub(crate) fn test_shuffle(origin: PI, ttl: u16) -> Self {
        Message::Shuffle(Shuffle {
            origin,
            nodes: Vec::new(),
            ttl: Ttl(ttl),
        })
    }

    /// Returns a neighbor request of low priority, for tests outside this module.
    pub(crate) fn test_neighbor() -> Self {
        Message::Neighbor(Neighbor {
            priority: Priority::Low,
            data: None,
        })
    }

    /// Returns a `Disconnect` from a peer that stays alive, for tests outside this module.
    pub(crate) fn test_disconnect() -> Self {
        Message::Disconnect(Disconnect {
            alive: true,
            _respond: false,
        })
    }

    /// Returns a shuffle reply carrying `peers` without data, for tests outside this module.
    pub(crate) fn test_shuffle_reply_with(peers: Vec<PI>) -> Self {
        let nodes = peers
            .into_iter()
            .map(|id| PeerInfo { id, data: None })
            .collect();
        Message::ShuffleReply(ShuffleReply { nodes })
    }
}

/// A message informing other peers that a new peer joined the swarm for this topic.
///
/// Will be forwarded in a random walk until `ttl` reaches 0.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct ForwardJoin<PI> {
    /// The peer that newly joined the swarm
    peer: PeerInfo<PI>,
    /// The time-to-live for this message
    ttl: Ttl,
}

/// Exchanges contacts between the passive views of two peers.
///
/// A node sends it from time to time, with peers from its active and passive views.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Shuffle<PI> {
    /// The peer that initiated the shuffle request.
    origin: PI,
    /// A random subset of the active and passive peers of the `origin` peer.
    nodes: Vec<PeerInfo<PI>>,
    /// The time-to-live for this message.
    ttl: Ttl,
}

/// Once a shuffle message reaches a [`Ttl`] of 0, a peer replies with a `ShuffleReply`.
///
/// The reply is sent to the peer that initiated the shuffle and contains a subset of the active
/// and passive views of the peer at the end of the random walk.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct ShuffleReply<PI> {
    /// A random subset of the active and passive peers of the peer sending the `ShuffleReply`.
    nodes: Vec<PeerInfo<PI>>,
}

/// The priority of a `Neighbor` request.
///
/// This is `High` if the sender does not have any active peers, and `Low` otherwise.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum Priority {
    /// High priority join that may not be denied.
    ///
    /// A peer may only send high priority joins if it doesn't have any active peers at the moment.
    High,
    /// Low priority join that can be denied.
    Low,
}

/// Tells a peer that we added it to our active view.
///
/// From then on, the two peers are neighbors.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Neighbor {
    /// The priority of the `Join` or `ForwardJoin` message that triggered this neighbor request.
    priority: Priority,
    /// The user data of the peer sending this message.
    data: Option<PeerData>,
}

/// Message sent when leaving the swarm or closing down to inform peers about us being gone.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Disconnect {
    /// Whether we stay on the topic, and only drop the link, as when our limits are reached.
    ///
    /// `false` means that we leave the topic, or are not on it.
    alive: bool,
    /// Obsolete field (kept in the struct to maintain wire compatibility).
    _respond: bool,
}

/// Configuration for the swarm membership layer
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
#[non_exhaustive]
pub struct Config {
    /// Number of peers to which active connections are maintained
    pub active_view_capacity: usize,
    /// Number of peers whose contact information we keep, without a connection to them.
    pub passive_view_capacity: usize,
    /// Number of hops a `ForwardJoin` travels before a peer adds the new peer to its active view.
    pub active_random_walk_length: u16,
    /// Number of hops a `ForwardJoin` travels before a peer adds the new peer to its passive view.
    pub passive_random_walk_length: u16,
    /// Number of hops a `Shuffle` message is propagated until a peer replies to it.
    pub shuffle_random_walk_length: u16,
    /// Number of active peers to be included in a `Shuffle` request.
    pub shuffle_active_view_count: usize,
    /// Number of passive peers to be included in a `Shuffle` request.
    pub shuffle_passive_view_count: usize,
    /// Interval between shuffle requests, once the first shuffles are done.
    ///
    /// Shuffles keep the passive view a live sample of the swarm. A node
    /// falls back on its passive view when its neighbors fail.
    pub shuffle_interval: Duration,
    /// Timeout after which a neighbor request is considered failed.
    ///
    /// It runs from when we send the request, so it covers a dial to the peer
    /// on a slow network. A dial that fails ends the request earlier.
    pub neighbor_request_timeout: Duration,
}
impl Config {
    /// Returns the [`Ttl`] that a `ForwardJoin` starts with.
    fn active_walk_ttl(&self) -> Ttl {
        Ttl(self.active_random_walk_length)
    }

    /// Returns the [`Ttl`] at which a `ForwardJoin` adds the new peer to the passive view.
    fn passive_walk_ttl(&self) -> Ttl {
        Ttl(self.passive_random_walk_length)
    }

    /// Returns the [`Ttl`] that a `Shuffle` starts with.
    fn shuffle_walk_ttl(&self) -> Ttl {
        Ttl(self.shuffle_random_walk_length)
    }
}

impl Default for Config {
    /// Default values for the HyParView layer
    fn default() -> Self {
        Self {
            // From the paper (p9)
            active_view_capacity: 5,
            // From the paper (p9)
            passive_view_capacity: 30,
            // From the paper (p9)
            active_random_walk_length: 6,
            // From the paper (p9)
            passive_random_walk_length: 3,
            // From the paper (p9)
            shuffle_random_walk_length: 6,
            // From the paper (p9)
            shuffle_active_view_count: 3,
            // From the paper (p9)
            shuffle_passive_view_count: 4,
            // Wild guess
            shuffle_interval: Duration::from_secs(60),
            // A dial and a round trip on a slow network. Each dead candidate
            // holds a refill slot this long.
            neighbor_request_timeout: Duration::from_secs(3),
        }
    }
}

#[derive(Default, Debug, Clone)]
pub struct Stats {
    total_connections: usize,
}

/// The state of the HyParView protocol
#[derive(Debug)]
pub struct State<PI, RG = ThreadRng> {
    /// Our peer identity
    me: PI,
    /// Our opaque user data to transmit to peers on join messages
    me_data: Option<PeerData>,
    /// The active view, i.e. peers we are connected to
    pub(crate) active_view: IndexSet<PI>,
    /// The passive view, i.e. peers we know about but are not connected to at the moment
    pub(crate) passive_view: IndexSet<PI>,
    /// Protocol configuration (cannot change at runtime)
    config: Config,
    /// Whether the shuffle and maintenance timers are scheduled
    timers_scheduled: bool,
    /// Delay before the next shuffle, see [`INITIAL_SHUFFLE_INTERVAL`].
    next_shuffle_interval: Duration,
    /// The latest peers the application asked us to join, oldest first.
    ///
    /// A node with empty views has only them and its recent neighbors left to
    /// dial. See [`MAX_BOOTSTRAP_PEERS`].
    bootstrap_peers: VecDeque<PI>,
    /// Maintenance passes in a row with both views empty, see [`MAX_BACKOFF_PASSES`].
    passes_alone: u32,
    /// Maintenance passes with a short active view since we last gained a neighbor.
    ///
    /// Passes during a recovery do not count.
    passes_short: u32,
    /// The latest peers that were our neighbors, least recently seen first.
    ///
    /// Peers leave when newer neighbors push them out, or when they leave the
    /// topic. They do not leave because they failed: a node that loses its own
    /// network takes every peer as failed, and empties its views of exactly the
    /// peers it needs once it is back. See [`MAX_RECENT_NEIGHBORS`].
    recent_neighbors: VecDeque<PI>,
    /// Random number generator
    rng: RG,
    /// Statistics
    pub(crate) stats: Stats,
    /// The neighbor requests we sent out but did not yet receive a reply for, with their ids
    pending_neighbor_requests: HashMap<PI, u64>,
    /// The peers that a random eviction removed while an entry of theirs was in
    /// `pending_neighbor_requests`. The entry stays, so that their connection does, but a `Neighbor`
    /// from such a peer is not read as the answer to it.
    evicted: HashSet<PI>,
    /// The request of a refill with high priority that holds back the next one: its peer and id.
    high_ask: Option<(PI, u64)>,
    /// The id of the next neighbor request
    next_neighbor_request: u64,
    /// Joins awaiting their one retry, limited to the retained bootstrap peers.
    pending_joins: HashMap<PI, u64>,
    next_join: u64,
    /// The opaque user peer data we received for other peers
    peer_data: HashMap<PI, PeerData>,
    /// The peer that sent the message of the current event.
    sender: Option<PI>,
    /// List of peers that are disconnecting, but which we want to keep in the passive set once the connection closes
    alive_disconnect_peers: HashSet<PI>,
    /// Passive peers that refused our neighbor request because their active view was full.
    ///
    /// Requests with low priority skip them, so that a short node does not ask
    /// the same full peers again and again. Requests with high priority do not
    /// skip them, as no peer refuses those. We clear the set when a neighbor
    /// leaves, when a maintenance pass starts a refill, and in each pass while
    /// the node is not short.
    refused: HashSet<PI>,
    /// Peers that take no slot of the active view: the view holds them beside its capacity.
    ///
    /// They count neither for the capacity nor for a neighbor request, and a random eviction
    /// never picks one. The application names them, for example a node that serves only to let
    /// others in, so that its link does not cost the member that holds it a place for a peer.
    uncounted: HashSet<PI>,
    /// Peers that the application left, oldest first, at most `passive_view_capacity`. We do not
    /// keep them as passive peers, so that we do not dial them. A `Join` from either side ends
    /// this, and so do a `Quit` and a request with high priority, which a peer sends when it has
    /// no neighbor. A node with no peer at all joins one of them again.
    left: VecDeque<PI>,
    /// How many more requests a refill may send, see [`RefillLimit`].
    refill: RefillLimit,
}

impl<PI, RG> State<PI, RG>
where
    PI: PeerIdentity,
    RG: Rng,
{
    pub fn new(me: PI, me_data: Option<PeerData>, config: Config, rng: RG) -> Self {
        Self {
            me,
            me_data,
            active_view: IndexSet::new(),
            passive_view: IndexSet::new(),
            next_shuffle_interval: INITIAL_SHUFFLE_INTERVAL.min(config.shuffle_interval),
            config,
            timers_scheduled: false,
            bootstrap_peers: VecDeque::new(),
            passes_alone: 0,
            passes_short: 0,
            recent_neighbors: VecDeque::new(),
            rng,
            stats: Stats::default(),
            pending_neighbor_requests: Default::default(),
            evicted: Default::default(),
            next_neighbor_request: 0,
            high_ask: None,
            pending_joins: Default::default(),
            next_join: 0,
            peer_data: Default::default(),
            sender: None,
            alive_disconnect_peers: Default::default(),
            refused: Default::default(),
            uncounted: Default::default(),
            left: VecDeque::new(),
            refill: RefillLimit::Automatic,
        }
    }

    pub fn handle(&mut self, event: InEvent<PI>, io: &mut impl IO<PI>) {
        self.sender = match &event {
            InEvent::RecvMessage(from, _) => Some(*from),
            _ => None,
        };
        match event {
            InEvent::RecvMessage(from, message) => self.handle_message(from, message, io),
            InEvent::TimerExpired(timer) => match timer {
                Timer::DoShuffle => self.handle_shuffle_timer(io),
                Timer::DoMaintenance => self.handle_maintenance_timer(io),
                Timer::PendingNeighborRequest(peer, id) => {
                    self.handle_pending_neighbor_timer(peer, id, io)
                }
                Timer::LeftNeighborRequest(peer, id) => {
                    if self.pending_neighbor_requests.get(&peer) == Some(&id) {
                        self.end_request(&peer);
                    }
                }
                Timer::HighAskWaited(peer, id) => self.handle_high_ask_timer(peer, id, io),
                Timer::RetryJoin(peer, id) => {
                    if self.pending_joins.get(&peer) == Some(&id) {
                        self.pending_joins.remove(&peer);
                        self.join(peer, io);
                    }
                }
            },
            InEvent::PeerDisconnected(peer) => self.handle_connection_closed(peer, io),
            InEvent::RequestJoin(peer) => self.handle_join(peer, io),
            InEvent::RequestNeighbor(peer) => self.handle_request_neighbor(peer, io),
            InEvent::UncountedPeers(peers) => {
                self.uncounted = peers.into_iter().take(MAX_UNCOUNTED_PEERS).collect();
            }
            InEvent::UpdatePeerData(data) => {
                self.me_data = Some(data);
            }
            InEvent::Leave(peers) => self.handle_leave(peers, io),
            InEvent::Quit => self.handle_quit(io),
        }

        // this will only happen on the first call
        if !self.timers_scheduled {
            self.timers_scheduled = true;
            self.schedule_shuffle(io);
            io.schedule(MAINTENANCE_INTERVAL, Timer::DoMaintenance);
        }

        #[cfg(test)]
        self.check_invariants();
    }

    /// Panics if the per-peer bookkeeping disagrees with the views.
    ///
    /// Runs after every event in the unit tests. Every leak fixed so far
    /// was an entry that outlived its peer's place in a view.
    #[cfg(test)]
    fn check_invariants(&self) {
        let in_a_view =
            |peer: &PI| self.active_view.contains(peer) || self.passive_view.contains(peer);
        assert!(
            self.counted_active_len() <= self.config.active_view_capacity,
            "active view over capacity: {:?}",
            self.active_view
        );
        assert!(
            self.passive_view.len() <= self.config.passive_view_capacity,
            "passive view over capacity: {:?}",
            self.passive_view
        );
        assert!(!in_a_view(&self.me), "we are in our own view");
        for peer in self.active_view.iter() {
            assert!(
                !self.passive_view.contains(peer),
                "{peer:?} is in both views"
            );
        }
        for peer in self.peer_data.keys() {
            // A forwarded join stores the peer's data while our request to it is out.
            assert!(
                in_a_view(peer) || self.pending_neighbor_requests.contains_key(peer),
                "data kept for {peer:?}, which is in no view and not asked"
            );
        }
        for peer in self.alive_disconnect_peers.iter() {
            assert!(
                self.passive_view.contains(peer),
                "{peer:?} marked alive but not passive"
            );
        }
        for peer in self.evicted.iter() {
            assert!(
                self.pending_neighbor_requests.contains_key(peer),
                "{peer:?} marked evicted with no request left"
            );
        }
        // A peer enters the active view only by a `Neighbor` or `Join`, which cancel the retry.
        for peer in self.pending_joins.keys() {
            assert!(
                !self.active_view.contains(peer),
                "{peer:?} is a neighbor with a Join retry pending"
            );
        }
    }

    fn handle_message(&mut self, from: PI, message: Message<PI>, io: &mut impl IO<PI>) {
        let is_disconnect = matches!(message, Message::Disconnect(Disconnect { .. }));
        if !is_disconnect && !self.active_view.contains(&from) {
            self.stats.total_connections += 1;
        }
        match message {
            Message::Join(data) => self.on_join(from, data, io),
            Message::ForwardJoin(details) => self.on_forward_join(from, details, io),
            Message::Shuffle(details) => self.on_shuffle(from, details, io),
            Message::ShuffleReply(details) => self.on_shuffle_reply(from, details, io),
            Message::Neighbor(details) => self.on_neighbor(from, details, io),
            Message::Disconnect(details) => self.on_disconnect(from, details, io),
        }
    }

    /// Returns whether we want a connection to `peer`.
    ///
    /// That is the case for a neighbor, and for a peer whose reply to our
    /// `Neighbor` or `Join` we wait for: the reply can come on the connection,
    /// and a closed connection would lose it. Other peers need no connection.
    pub(crate) fn wants_connection(&self, peer: &PI) -> bool {
        self.active_view.contains(peer)
            || self.pending_neighbor_requests.contains_key(peer)
            || self.pending_joins.contains_key(peer)
    }

    /// Returns whether a `Join` to `peer` still waits for its answer.
    #[cfg(feature = "net")]
    pub(crate) fn join_is_pending(&self, peer: &PI) -> bool {
        self.pending_joins.contains_key(peer)
    }

    /// Ends the entry of `peer` in `pending_neighbor_requests`, and returns whether it had one.
    fn end_request(&mut self, peer: &PI) -> bool {
        self.evicted.remove(peer);
        self.pending_neighbor_requests.remove(peer).is_some()
    }

    fn handle_join(&mut self, peer: PI, io: &mut impl IO<PI>) {
        if self.left.contains(&peer) {
            self.end_request(&peer);
        }
        self.end_leave(&peer);
        self.bootstrap_peers.retain(|known| *known != peer);
        self.bootstrap_peers.push_back(peer);
        if self.bootstrap_peers.len() > MAX_BOOTSTRAP_PEERS {
            if let Some(evicted) = self.bootstrap_peers.pop_front() {
                self.pending_joins.remove(&evicted);
            }
        }
        // A neighbor would forward the Join to all its neighbors, which can
        // rewire the overlay for nothing.
        if self.active_view.contains(&peer) {
            debug!(other = ?peer, "join: already a neighbor");
            return;
        }
        self.join(peer, io);
        // A Join can get lost when the peer retires the connection at the same
        // moment, and nothing reports it. Retry once even if we have neighbors.
        if peer != self.me {
            let id = self.next_join;
            self.next_join += 1;
            self.pending_joins.insert(peer, id);
            io.schedule(JOIN_RETRY_DELAY, Timer::RetryJoin(peer, id));
        }
    }

    /// Asks `peer` to be a neighbor. A full peer refuses, and evicts nobody.
    ///
    /// A full node does not ask: it would refuse the reply.
    fn handle_request_neighbor(&mut self, peer: PI, io: &mut impl IO<PI>) {
        if peer != self.me
            && !self.left.contains(&peer)
            && !self.active_view.contains(&peer)
            && !self.active_is_full()
        {
            self.send_neighbor(peer, Priority::Low, io);
        }
    }

    /// Sends a join to `peer`.
    fn join(&self, peer: PI, io: &mut impl IO<PI>) {
        io.send(peer, Message::Join(self.me_data.clone()));
    }

    /// We received a disconnect message.
    fn on_disconnect(&mut self, peer: PI, details: Disconnect, io: &mut impl IO<PI>) {
        self.pending_joins.remove(&peer);
        if !details.alive {
            // The peer left the topic, a rejoin through it would fail.
            self.recent_neighbors.retain(|known| *known != peer);
        }
        let requested = self.end_request(&peer);
        let is_active = self.active_view.contains(&peer);
        if requested && details.alive && !is_active {
            self.refused.insert(peer);
        }
        if is_active {
            self.remove_active(
                &peer,
                RemovalReason::DisconnectReceived {
                    is_alive: details.alive,
                },
                io,
            );
        } else if details.alive {
            if self.passive_view.contains(&peer) {
                self.alive_disconnect_peers.insert(peer);
            }
        } else {
            // The peer left the topic, or never joined it. So stop asking it.
            self.passive_view.remove(&peer);
            self.forget_peer(&peer);
            if requested {
                self.refill_active_from_passive(&[&peer], io);
            }
        }
    }

    /// A connection was closed by the peer.
    fn handle_connection_closed(&mut self, peer: PI, io: &mut impl IO<PI>) {
        let requested = self.end_request(&peer);
        if self.active_view.contains(&peer) {
            self.remove_active(&peer, RemovalReason::ConnectionClosed, io);
        } else {
            if !self.alive_disconnect_peers.remove(&peer) {
                self.passive_view.remove(&peer);
                self.peer_data.remove(&peer);
            }
            // The request failed with its dial, long before its timer fires.
            if requested {
                self.refill_active_from_passive(&[&peer], io);
            }
        }
    }

    /// Drops the given peers. The other neighbors stay, and nothing takes the free slots at
    /// once. The `Disconnect` says that we stay on the topic, so the peer keeps us as a passive
    /// peer and can reach us when it has no neighbor.
    fn handle_leave(&mut self, peers: Vec<PI>, io: &mut impl IO<PI>) {
        for peer in peers {
            if peer == self.me {
                continue;
            }
            self.end_leave(&peer);
            self.left.push_back(peer);
            if self.left.len() > self.config.passive_view_capacity {
                // No timer may be left for its request, so the entry ends here.
                if let Some(dropped) = self.left.pop_front() {
                    self.end_request(&dropped);
                }
            }
            self.passive_view.remove(&peer);
            self.alive_disconnect_peers.remove(&peer);
            // A pending request stays: the reply of the peer can be in flight, see `on_neighbor`.
            // So can the answer to a pending `Join`, which we then wait for in the same way.
            if self.pending_joins.remove(&peer).is_some()
                && !self.pending_neighbor_requests.contains_key(&peer)
            {
                self.await_late_join_answer(peer, io);
            }
            self.refused.remove(&peer);
            if let Some(index) = self.active_view.get_index_of(&peer) {
                self.active_view.remove_index(index);
                io.emit(Event::NeighborDown(peer));
                self.send_disconnect(peer, true, io);
            }
            self.forget_peer(&peer);
        }
    }

    /// Keeps the `Join` to the left `peer` as a request, so that its `Neighbor` is read as the
    /// answer to it and does not end the leave. The entry ends with the answer, at the latest
    /// after `LATE_ANSWER_TIMEOUT`, or when `peer` drops out of the list of left peers.
    fn await_late_join_answer(&mut self, peer: PI, io: &mut impl IO<PI>) {
        let id = self.next_neighbor_request;
        self.next_neighbor_request += 1;
        self.pending_neighbor_requests.insert(peer, id);
        io.schedule(LATE_ANSWER_TIMEOUT, Timer::LeftNeighborRequest(peer, id));
    }

    /// Forgets that the application left `peer`.
    fn end_leave(&mut self, peer: &PI) {
        self.left.retain(|left| left != peer);
    }

    fn handle_quit(&mut self, io: &mut impl IO<PI>) {
        self.left.clear();
        for peer in self.active_view.clone().into_iter() {
            self.active_view.remove(&peer);
            self.send_disconnect(peer, false, io);
        }
        self.pending_neighbor_requests.clear();
        self.evicted.clear();
        self.passive_view = IndexSet::new();
        self.peer_data.clear();
        self.alive_disconnect_peers.clear();
        self.refused.clear();
    }

    fn send_disconnect(&mut self, peer: PI, alive: bool, io: &mut impl IO<PI>) {
        // Before disconnecting, send a `ShuffleReply` with some of our nodes to
        // prevent the other node from running out of connections. This is especially
        // relevant if the other node just joined the swarm.
        self.send_shuffle_reply(
            peer,
            self.config.shuffle_active_view_count + self.config.shuffle_passive_view_count,
            io,
        );
        let message = Message::Disconnect(Disconnect {
            alive,
            _respond: false,
        });
        io.send(peer, message);
    }

    fn on_join(&mut self, peer: PI, data: Option<PeerData>, io: &mut impl IO<PI>) {
        self.pending_joins.remove(&peer);
        self.end_leave(&peer);
        // Drop a neighbor request we may still have pending to this peer. The peer
        // is joining, usually after a restart, so it has no memory of a request we
        // sent it before and will not answer it. While that request is pending,
        // `send_neighbor` would send nothing, and the Join would go unanswered.
        // The request and the Join can also cross in flight: another of the
        // peer's bootstrap peers forwarded its join to us, and we sent the peer a
        // request before its own Join reached us. Then the peer gets one Neighbor
        // more than needed and takes it as the reply to its own.
        self.end_request(&peer);
        let already_active = self.active_view.contains(&peer);
        // "A node that receives a join request will start by adding the new
        // node to its active view, even if it has to drop a random node from it. (6)"
        self.add_active(peer, data.clone(), Priority::High, true, io);

        // "The contact node c will then send to all other nodes in its active view a ForwardJoin
        // request containing the new node identifier. Associated to the join procedure,
        // there are two configuration parameters, named Active Random Walk Length (ARWL),
        // that specifies the maximum number of hops a ForwardJoin request is propagated,
        // and Passive Random Walk Length (PRWL), that specifies at which point in the walk the node
        // is inserted in a passive view. To use these parameters, the ForwardJoin request carries
        // a “time to live” field that is initially set to ARWL and decreased at every hop. (7)"
        // A joiner that waits for a slow link sends its `Join` again and again, and the first copy
        // ran the walk. A peer whose connection was lost is not active, so its next `Join` is a
        // first one. A peer that restarts while we still hold its old connection gets its answer
        // but no walk until that connection ends.
        if already_active {
            return;
        }
        let ttl = self.config.active_walk_ttl();
        let peer_info = PeerInfo { id: peer, data };
        // One counted member gets a walk that is at its end already, so that it adopts the joiner
        // at once. A walk of the full length can end at this node, which holds the joiner and
        // adopts nobody, and in a small mesh every walk can do so. The pick is among the counted
        // peers: a walk that ends at an uncounted peer gives the joiner no member. The candidates
        // are in the order of the active view, so the pick depends on the seed alone.
        let counted: Vec<PI> = self
            .active_view
            .iter_without(&peer)
            .filter(|node| !self.uncounted.contains(node))
            .copied()
            .collect();
        let introduced = counted.choose(&mut self.rng).copied();
        for node in self.active_view.iter_without(&peer) {
            let ttl = if introduced == Some(*node) {
                Ttl(0)
            } else {
                ttl
            };
            let message = Message::ForwardJoin(ForwardJoin {
                peer: peer_info.clone(),
                ttl,
            });
            io.send(*node, message);
        }
    }

    fn on_forward_join(&mut self, sender: PI, message: ForwardJoin<PI>, io: &mut impl IO<PI>) {
        let peer_id = message.peer.id;
        // We do not adopt a peer that we left, but its walk is for the swarm.
        if self.left.contains(&peer_id) {
            if !message.ttl.expired() {
                if let Some(next) = self
                    .active_view
                    .pick_random_without(&[&sender, &peer_id], &mut self.rng)
                {
                    let message = Message::ForwardJoin(ForwardJoin {
                        peer: message.peer,
                        ttl: message.ttl.next(),
                    });
                    io.send(*next, message);
                }
            }
            return;
        }
        // If the peer is already in our active view, we renew our neighbor relationship.
        if self.active_view.contains(&peer_id) {
            self.insert_peer_info(message.peer.clone(), io);
            self.send_neighbor(peer_id, Priority::High, io);
            // The walk goes on. The contact node of a `Join` holds the joiner already, so a walk
            // that stopped here would stop there, and the joiner would get no other link.
            if !message.ttl.expired() {
                if let Some(next) = self
                    .active_view
                    .pick_random_without(&[&sender, &peer_id], &mut self.rng)
                {
                    let message = Message::ForwardJoin(ForwardJoin {
                        peer: message.peer,
                        ttl: message.ttl.next(),
                    });
                    io.send(*next, message);
                }
            }
        }
        // "i) If the time to live is equal to zero or if the number of nodes in p’s active view is equal to one,
        // it will add the new node to its active view (7)"
        else if message.ttl.expired() || self.active_view.len() <= 1 {
            self.insert_peer_info(message.peer, io);
            // Modification from paper: Instead of adding the peer directly to our active view,
            // we only send the Neighbor message. We will add the peer to our active view once we receive a
            // reply from our neighbor.
            // This prevents us adding unreachable peers to our active view.
            self.send_neighbor(peer_id, Priority::High, io);
        } else {
            // "ii) If the time to live is equal to PRWL, p will insert the new node into its passive view"
            if message.ttl == self.config.passive_walk_ttl() {
                self.add_passive(peer_id, message.peer.data.clone(), io);
            }
            // "iii) The time to live field is decremented."
            // "iv) If, at this point, n has not been inserted
            // in p’s active view, p will forward the request to a random node in its active view
            // (different from the one from which the request was received)."
            if !self.pending_neighbor_requests.contains_key(&peer_id) {
                match self
                    .active_view
                    .pick_random_without(&[&sender], &mut self.rng)
                {
                    None => {
                        unreachable!("if the peer was not added, there are at least two peers in our active view.");
                    }
                    Some(next) => {
                        let message = Message::ForwardJoin(ForwardJoin {
                            peer: message.peer,
                            ttl: message.ttl.next(),
                        });
                        io.send(*next, message);
                    }
                }
            }
        }
    }

    fn on_neighbor(&mut self, from: PI, details: Neighbor, io: &mut impl IO<PI>) {
        self.pending_joins.remove(&from);
        // A peer that we left gets in only when it has no neighbor, which its priority says. The
        // reply to a request of ours keeps the priority of the join, so it is not a request.
        if self.left.contains(&from) {
            let reply = self.end_request(&from);
            if reply || matches!(details.priority, Priority::Low) {
                self.send_disconnect(from, true, io);
                return;
            }
            self.end_leave(&from);
        }
        // A `Neighbor` is a reply if we have a request out to the peer, and a
        // request otherwise. See `send_neighbor` for the full picture.
        // A peer that we evicted has maybe no neighbor left, or room for us again. It gets an
        // answer, else the link is up on one side only.
        let evicted = self.evicted.contains(&from);
        let is_reply = self.end_request(&from) && !evicted;
        let do_reply = !is_reply;
        // "A node q that receives a high priority neighbor request will always accept the request, even
        // if it has to drop a random member from its active view (again, the member that is dropped will
        // receive a Disconnect notification). If a node q receives a low priority Neighbor request, it will
        // only accept the request if it has a free slot in its active view, otherwise it will refuse the request."
        if !self.add_active(from, details.data, details.priority, do_reply, io) {
            self.send_disconnect(from, true, io);
            // `add_active` stored the peer's data before it refused the peer.
            self.forget_peer(&from);
        }
    }

    /// The data that we hold for `peer`.
    #[cfg(feature = "net")]
    pub(crate) fn data_of(&self, peer: &PI) -> Option<&PeerData> {
        self.peer_data.get(peer)
    }

    /// Get the peer [`PeerInfo`] for a peer.
    fn peer_info(&self, id: &PI) -> PeerInfo<PI> {
        let data = self.peer_data.get(id).cloned();
        PeerInfo { id: *id, data }
    }

    fn insert_peer_info(&mut self, peer_info: PeerInfo<PI>, io: &mut impl IO<PI>) {
        if peer_info.id == self.me {
            return;
        }
        // Empty data is no data, also from the peer itself: it has no address to tell yet.
        let Some(data) = peer_info.data.filter(|data| !data.as_bytes().is_empty()) else {
            return;
        };
        // Data that another peer passes on only fills a gap: only the peer itself changes it.
        // The data that we hold is told again each time it is heard, from any peer: the address
        // lookup drops what it does not hear of.
        let from_itself = self.sender == Some(peer_info.id);
        let stored = self.peer_data.get(&peer_info.id);
        let is_new = stored.is_none();
        let is_same = stored == Some(&data);
        if !from_itself && !is_same && !is_new {
            return;
        }
        io.peer_data(peer_info.id, data.clone());
        if from_itself || !is_new || self.peer_data.len() < MAX_PEER_DATA {
            self.peer_data.insert(peer_info.id, data);
        }
    }

    /// Handle a [`Message::Shuffle`]
    ///
    /// > A node q that receives a Shuffle request will first decrease its time to live. If the time
    /// > to live of the message is greater than zero and the number of nodes in q’s active view is
    /// > greater than 1, the node will select a random node from its active view, different from the
    /// > one he received this shuffle message from, and simply forwards the Shuffle request.
    /// > Otherwise, node q accepts the Shuffle request and send back (p.8)
    fn on_shuffle(&mut self, from: PI, shuffle: Shuffle<PI>, io: &mut impl IO<PI>) {
        if shuffle.ttl.expired() || self.active_view.len() <= 1 {
            let len = shuffle.nodes.len();
            let mut new_peers = false;
            for node in shuffle.nodes {
                new_peers |= self.add_passive(node.id, node.data, io);
            }
            self.send_shuffle_reply(shuffle.origin, len, io);
            // A node with no neighbor does not wait for the next maintenance pass.
            if new_peers && self.counted_active_len() == 0 {
                self.start_refill(RefillLimit::Recovery, &[], io);
            }
        } else if let Some(node) = self
            .active_view
            .pick_random_without(&[&shuffle.origin, &from], &mut self.rng)
        {
            let message = Message::Shuffle(Shuffle {
                origin: shuffle.origin,
                nodes: shuffle.nodes,
                ttl: shuffle.ttl.next(),
            });
            io.send(*node, message);
        }
    }

    fn send_shuffle_reply(&mut self, to: PI, len: usize, io: &mut impl IO<PI>) {
        let mut nodes = self.passive_view.shuffled_and_capped(len, &mut self.rng);
        // If we don't have enough passive nodes for the expected length, we fill with
        // active nodes.
        if nodes.len() < len {
            nodes.extend(
                self.active_view
                    .shuffled_and_capped(len - nodes.len(), &mut self.rng),
            );
        }
        let nodes = nodes.into_iter().map(|id| self.peer_info(&id));
        let message = Message::ShuffleReply(ShuffleReply {
            nodes: nodes.collect(),
        });
        io.send(to, message);
    }

    fn on_shuffle_reply(&mut self, from: PI, message: ShuffleReply<PI>, io: &mut impl IO<PI>) {
        let mut new_peers = false;
        for node in message.nodes {
            new_peers |= self.add_passive(node.id, node.data, io);
        }
        // A peer that refuses our request sends this reply before its
        // `Disconnect`. After a refusal, only a short node asks the next
        // passive peer. Any other reply answers our shuffle. It lets a node
        // with a free slot ask a passive peer, which is the only refill of a
        // node that is not short.
        let has_pending_neighbor = self.pending_neighbor_requests.contains_key(&from);
        if has_pending_neighbor && !self.is_short() {
            return;
        }
        // A reply to our shuffle with new peers renews a used-up limit. A
        // refusal does not.
        if !has_pending_neighbor && new_peers && self.refill == RefillLimit::Requests(0) {
            self.start_refill(RefillLimit::Requests(MAX_REQUESTS_PER_REFILL), &[], io);
        } else {
            self.refill_active_from_passive(&[], io);
        }
    }

    fn handle_shuffle_timer(&mut self, io: &mut impl IO<PI>) {
        if let Some(node) = self.active_view.pick_random(&mut self.rng) {
            let active = self.active_view.shuffled_without_and_capped(
                &[node],
                self.config.shuffle_active_view_count,
                &mut self.rng,
            );
            let passive = self.passive_view.shuffled_without_and_capped(
                &[node],
                self.config.shuffle_passive_view_count,
                &mut self.rng,
            );
            let nodes = active
                .iter()
                .chain(passive.iter())
                .map(|id| self.peer_info(id));
            let me = PeerInfo {
                id: self.me,
                data: self.me_data.clone(),
            };
            let nodes = nodes.chain([me]);
            let message = Shuffle {
                origin: self.me,
                nodes: nodes.collect(),
                ttl: self.config.shuffle_walk_ttl(),
            };
            io.send(*node, Message::Shuffle(message));
        }
        self.schedule_shuffle(io);
    }

    /// Runs a maintenance pass, see [`MAINTENANCE_INTERVAL`].
    ///
    /// - A node without any peer rejoins through its bootstrap peers and a
    ///   recent neighbor, with a backoff. Without neighbors it cannot shuffle,
    ///   so nothing else fills its views.
    /// - A node with passive peers but no neighbor starts a refill without a
    ///   limit, in every pass. Its requests have high priority, which no peer
    ///   refuses.
    /// - A short node starts a refill of a few requests, with a backoff, as its
    ///   passive peers are likely full.
    ///
    /// Other refills start when a neighbor leaves, and on shuffle replies.
    fn handle_maintenance_timer(&mut self, io: &mut impl IO<PI>) {
        // Neighbors that stay count as seen again, so that churn does not push
        // them out.
        let active: Vec<_> = self.active_view.iter().copied().collect();
        for peer in active {
            self.remember_neighbor(peer);
        }
        if self.active_view.is_empty() && self.passive_view.is_empty() {
            self.passes_alone += 1;
            if backoff_due(self.passes_alone) {
                debug!("no neighbors and no passive peers, rejoin");
                for peer in self.bootstrap_peers.iter() {
                    self.join(*peer, io);
                }
                // The bootstrap peers may be gone for good. Also try a random
                // recent neighbor that is not one of them.
                let recent = self
                    .recent_neighbors
                    .iter()
                    .filter(|peer| !self.bootstrap_peers.contains(peer))
                    .choose(&mut self.rng);
                if let Some(peer) = recent {
                    self.join(*peer, io);
                }
                // To have no neighbor is worse than a link that the application did not want.
                if let Some(peer) = self.left.iter().choose(&mut self.rng) {
                    self.join(*peer, io);
                }
            }
        } else {
            self.passes_alone = 0;
            // A recovery ends when no request is left in flight.
            let requesting = self
                .pending_neighbor_requests
                .keys()
                .any(|peer| !self.active_view.contains(peer) && !self.left.contains(peer));
            if self.refill == RefillLimit::Recovery && !requesting {
                self.refill = RefillLimit::Automatic;
            }
            // An uncounted peer is no neighbor, so a node with only such peers recovers too.
            if self.counted_active_len() == 0 {
                self.start_refill(RefillLimit::Recovery, &[], io);
            } else if self.is_short() {
                // The backoff pauses during a recovery.
                if self.refill != RefillLimit::Recovery {
                    self.passes_short += 1;
                    if backoff_due(self.passes_short) {
                        self.refused.clear();
                        self.start_refill(RefillLimit::Requests(MAX_REQUESTS_PER_REFILL), &[], io);
                    }
                }
            } else {
                self.refused.clear();
            }
        }
        io.schedule(MAINTENANCE_INTERVAL, Timer::DoMaintenance);
    }

    /// Schedules the next shuffle, with the interval doubled up to its maximum.
    ///
    /// The delay varies by 25 percent either way. Else the nodes of a swarm
    /// that started together shuffle at the same moments for good.
    fn schedule_shuffle(&mut self, io: &mut impl IO<PI>) {
        let interval = self.next_shuffle_interval;
        self.next_shuffle_interval = (interval * 2).min(self.config.shuffle_interval);
        let jitter = self.rng.random_range(0.75..1.25);
        io.schedule(interval.mul_f64(jitter), Timer::DoShuffle);
    }

    /// Returns whether the active view is below half its capacity.
    ///
    /// One slot short is the normal state: the peer that would fill it is
    /// usually full itself. Partisan refills below half its capacity.
    fn is_short(&self) -> bool {
        self.counted_active_len() < self.config.active_view_capacity.div_ceil(2)
    }

    fn passive_is_full(&self) -> bool {
        self.passive_view.len() >= self.config.passive_view_capacity
    }

    fn active_is_full(&self) -> bool {
        self.counted_active_len() >= self.config.active_view_capacity
    }

    /// How many peers of the active view take a slot: all but the uncounted ones.
    fn counted_active_len(&self) -> usize {
        self.active_view
            .iter()
            .filter(|peer| !self.uncounted.contains(peer))
            .count()
    }

    /// Add a peer to the passive view.
    ///
    /// If the passive view is full, it will first remove a random peer and then insert the new peer.
    /// If a peer is currently in the active view it will not be added.
    ///
    /// Returns whether the peer was added to the passive view.
    fn add_passive(&mut self, peer: PI, data: Option<PeerData>, io: &mut impl IO<PI>) -> bool {
        if self.left.contains(&peer) {
            return false;
        }
        self.insert_peer_info((peer, data).into(), io);
        if peer == self.me || self.active_view.contains(&peer) || self.passive_view.contains(&peer)
        {
            return false;
        }
        if self.passive_is_full() {
            if let Some(evicted) = self.passive_view.remove_random(&mut self.rng) {
                self.forget_peer(&evicted);
            }
        }
        self.passive_view.insert(peer);
        true
    }

    /// Drops the metadata we hold for a peer, unless it is still in a view.
    ///
    /// `peer_data` and `alive_disconnect_peers` describe peers in a view, so
    /// every path out of a view has to clear them. The membership check is for
    /// callers that cannot tell: a neighbor request can time out after the peer
    /// joined the active view through a forwarded join.
    fn forget_peer(&mut self, peer: &PI) {
        if self.active_view.contains(peer) || self.passive_view.contains(peer) {
            return;
        }
        self.peer_data.remove(peer);
        self.alive_disconnect_peers.remove(peer);
    }

    /// Remove a peer from the active view.
    ///
    /// If `reason` is [`RemovalReason::Random`], a [`Disconnect`] message will be sent to the peer.
    fn remove_active(&mut self, peer: &PI, reason: RemovalReason, io: &mut impl IO<PI>) {
        if let Some(idx) = self.active_view.get_index_of(peer) {
            let removed_peer = self.remove_active_by_index(idx, reason, io).unwrap();
            // Peers that refused may have room now.
            self.refused.clear();
            self.start_refill(RefillLimit::Recovery, &[&removed_peer], io);
        }
    }

    /// Starts a refill with `limit`, unless a recovery runs, and asks a passive peer.
    fn start_refill(&mut self, limit: RefillLimit, skip_peers: &[&PI], io: &mut impl IO<PI>) {
        if self.refill != RefillLimit::Recovery {
            self.refill = limit;
        }
        self.refill_active_from_passive(skip_peers, io);
    }

    /// Asks a passive peer to become a neighbor, within the limit of the refill.
    fn refill_active_from_passive(&mut self, skip_peers: &[&PI], io: &mut impl IO<PI>) {
        // A pending reply is to a peer already in the active view; count it once. The entry of a
        // left peer only guards its late reply, see `on_neighbor`, and asks nothing.
        let pending_outside = self
            .pending_neighbor_requests
            .keys()
            .filter(|peer| !self.active_view.contains(*peer) && !self.left.contains(*peer))
            .count();
        if self.counted_active_len() + pending_outside >= self.config.active_view_capacity
            || self.refill == RefillLimit::Requests(0)
        {
            return;
        }
        // "When a node p suspects that one of the nodes present in its active view has failed
        // (by either disconnecting or blocking), it selects a random node q from its passive view and
        // attempts to establish a TCP connection with q. If the connection fails to establish,
        // node q is considered failed and removed from p’s passive view; another node q′ is selected
        // at random and a new attempt is made. The procedure is repeated until a connection is established
        // with success." (p7)
        // An uncounted peer takes no slot, so a node with only such peers has no neighbor. It asks
        // with high priority, which a full peer must accept: with low priority every full peer
        // refuses, and the node stays alone.
        let priority = match self.counted_active_len() == 0 {
            true => Priority::High,
            false => Priority::Low,
        };
        // Each ask with high priority makes a full peer drop a link, and 1 link is enough. The
        // next one waits until this one ends, or for `HIGH_ASK_WAIT`.
        if priority == Priority::High && self.high_ask_in_flight() {
            return;
        }
        // A short node always refills with a limit.
        if self.refill == RefillLimit::Automatic && priority == Priority::Low && self.is_short() {
            self.refill = RefillLimit::Requests(MAX_REQUESTS_PER_REFILL);
        }
        let mut skip_peers = skip_peers.to_vec();
        skip_peers.extend(self.pending_neighbor_requests.keys());
        // No peer refuses a request with high priority.
        if priority == Priority::Low {
            skip_peers.extend(self.refused.iter());
        }

        let Some(node) = self
            .passive_view
            .pick_random_without(&skip_peers, &mut self.rng)
            .copied()
        else {
            // Replies to pending requests can still bring new peers, so a
            // recovery lasts until they arrive.
            if self.refill == RefillLimit::Recovery && pending_outside == 0 {
                self.refill = RefillLimit::Automatic;
            }
            return;
        };
        if priority == Priority::High {
            let id = self.next_neighbor_request;
            self.high_ask = Some((node, id));
            io.schedule(HIGH_ASK_WAIT, Timer::HighAskWaited(node, id));
        }
        self.send_neighbor(node, priority, io);
        if let RefillLimit::Requests(left) = &mut self.refill {
            *left -= 1;
        }
    }

    /// Handles a `Neighbor` to `peer` that was not answered in time.
    ///
    /// For a request, the peer is taken as failed and dropped from the passive
    /// view. For a reply, which is never answered, the peer is in the active
    /// view and keeps its data; the entry is cleared, and the refill below
    /// only acts if the active view has room. A timer whose `id` is not the
    /// pending one belongs to an earlier `Neighbor`, and does nothing.
    fn handle_pending_neighbor_timer(&mut self, peer: PI, id: u64, io: &mut impl IO<PI>) {
        // The answer of a peer that we left can come late, on a slow dial. The entry stays, so
        // that it is read as an answer and not as a request that ends the leave.
        if self.left.contains(&peer) {
            if self.pending_neighbor_requests.get(&peer) == Some(&id) {
                let timer = Timer::LeftNeighborRequest(peer, id);
                io.schedule(LATE_ANSWER_TIMEOUT, timer);
            }
            self.refill_active_from_passive(&[], io);
            return;
        }
        if self.pending_neighbor_requests.get(&peer) == Some(&id) {
            self.end_request(&peer);
            self.passive_view.remove(&peer);
            self.forget_peer(&peer);
            self.refill_active_from_passive(&[], io);
        }
    }

    /// Ends the wait for the request `id` with high priority. The request itself stays until its
    /// own timer, so a late answer still counts.
    fn handle_high_ask_timer(&mut self, peer: PI, id: u64, io: &mut impl IO<PI>) {
        if self.high_ask != Some((peer, id)) {
            return;
        }
        self.high_ask = None;
        if self.counted_active_len() == 0 {
            self.refill_active_from_passive(&[&peer], io);
        }
    }

    /// Whether a refill ask with high priority still holds back the next one. The ask of a peer
    /// that we left does not.
    fn high_ask_in_flight(&self) -> bool {
        self.high_ask.is_some_and(|(peer, id)| {
            self.pending_neighbor_requests.get(&peer) == Some(&id) && !self.left.contains(&peer)
        })
    }

    fn remove_active_by_index(
        &mut self,
        peer_index: usize,
        reason: RemovalReason,
        io: &mut impl IO<PI>,
    ) -> Option<PI> {
        if let Some(peer) = self.active_view.remove_index(peer_index) {
            io.emit(Event::NeighborDown(peer));

            // Send a disconnect message. After the other reasons, the peer knows already.
            if matches!(reason, RemovalReason::Random) {
                // The peer can have no neighbor now and ask at once.
                if self.pending_neighbor_requests.contains_key(&peer) {
                    self.evicted.insert(peer);
                }
                self.send_disconnect(peer, true, io);
            }

            let keep_as_passive = match reason {
                // keep alive if previously marked as alive.
                RemovalReason::ConnectionClosed => self.alive_disconnect_peers.remove(&peer),
                // keep alive if other peer said to be still alive.
                RemovalReason::DisconnectReceived { is_alive } => is_alive,
                // keep alive (only we are removing for now)
                RemovalReason::Random => true,
            };

            if keep_as_passive {
                let data = self.peer_data.remove(&peer);
                self.add_passive(peer, data, io);
                // mark peer as alive, so it doesn't get removed from the passive view if the conn closes.
                if !matches!(reason, RemovalReason::ConnectionClosed) {
                    self.alive_disconnect_peers.insert(peer);
                }
            } else {
                self.forget_peer(&peer);
            }
            debug!(other = ?peer, "removed from active view, reason: {reason:?}");
            Some(peer)
        } else {
            None
        }
    }

    /// Remove a random peer from the active view.
    fn free_random_slot_in_active_view(&mut self, io: &mut impl IO<PI>) {
        let counted: Vec<usize> = self
            .active_view
            .iter()
            .enumerate()
            .filter(|(_, peer)| !self.uncounted.contains(peer))
            .map(|(index, _)| index)
            .collect();
        if let Some(index) = counted.choose(&mut self.rng).copied() {
            self.remove_active_by_index(index, RemovalReason::Random, io);
        }
    }

    /// Adds a peer to the active view, and returns whether the peer is in it.
    ///
    /// If the active view is full, a high priority request removes a random
    /// peer first, and a low priority request fails. Sends a `Neighbor` to the
    /// peer if `reply` is true.
    fn add_active(
        &mut self,
        peer: PI,
        data: Option<PeerData>,
        priority: Priority,
        reply: bool,
        io: &mut impl IO<PI>,
    ) -> bool {
        if peer == self.me {
            return false;
        }
        self.insert_peer_info((peer, data).into(), io);
        if self.active_view.contains(&peer) {
            if reply {
                self.send_neighbor(peer, priority, io);
            }
            return true;
        }
        // An uncounted peer takes no slot: it makes no room and is never refused for lack of one.
        let is_full = self.active_is_full() && !self.uncounted.contains(&peer);
        match (priority, is_full) {
            (Priority::High, is_full) => {
                if is_full {
                    self.free_random_slot_in_active_view(io);
                }
                self.add_active_unchecked(peer, Priority::High, reply, io);
                true
            }
            (Priority::Low, false) => {
                self.add_active_unchecked(peer, Priority::Low, reply, io);
                true
            }
            (Priority::Low, true) => false,
        }
    }

    fn add_active_unchecked(
        &mut self,
        peer: PI,
        priority: Priority,
        reply: bool,
        io: &mut impl IO<PI>,
    ) {
        self.passive_view.remove(&peer);
        self.alive_disconnect_peers.remove(&peer);
        if self.active_view.insert(peer) {
            debug!(other = ?peer, "add to active view");
            self.remember_neighbor(peer);
            io.emit(Event::NeighborUp(peer));
            // A recovery goes on, as more neighbors may be missing.
            if self.refill != RefillLimit::Recovery {
                self.refill = RefillLimit::Automatic;
            }
            self.passes_short = 0;
            if reply {
                self.send_neighbor(peer, priority, io);
            }
        }
    }

    /// Moves a peer to the end of the recent neighbors, see [`MAX_RECENT_NEIGHBORS`].
    fn remember_neighbor(&mut self, peer: PI) {
        self.recent_neighbors.retain(|known| *known != peer);
        self.recent_neighbors.push_back(peer);
        if self.recent_neighbors.len() > MAX_RECENT_NEIGHBORS {
            self.recent_neighbors.pop_front();
        }
    }

    /// Sends a `Neighbor` unless one is pending for the peer, and arms its timer.
    ///
    /// `Neighbor` is both the request to become neighbors and the reply that
    /// accepts it. `on_neighbor` tells them apart by `pending_neighbor_requests`:
    /// a `Neighbor` from a peer we have one pending for is the reply, any other
    /// is a request. Replies are recorded as pending too. That is what stops two
    /// peers from answering each other forever when a request is duplicated: the
    /// extra `Neighbor` is taken as the reply and not answered. The entry for a
    /// reply is cleared by the timer alone.
    fn send_neighbor(&mut self, peer: PI, priority: Priority, io: &mut impl IO<PI>) {
        if let hash_map::Entry::Vacant(entry) = self.pending_neighbor_requests.entry(peer) {
            self.evicted.remove(&peer);
            let id = self.next_neighbor_request;
            self.next_neighbor_request += 1;
            entry.insert(id);
            let message = Message::Neighbor(Neighbor {
                priority,
                data: self.me_data.clone(),
            });
            io.send(peer, message);
            io.schedule(
                self.config.neighbor_request_timeout,
                Timer::PendingNeighborRequest(peer, id),
            );
        }
    }
}

/// How many more neighbor requests a refill of the active view may send.
///
/// A refill asks one passive peer at a time. When a request fails, because the
/// peer refuses, cannot be dialed, or does not answer in time, the refill asks
/// the next passive peer right away, if the limit allows. Requests can
/// overlap, and all of them share this limit.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum RefillLimit {
    /// No limit is set yet.
    ///
    /// The next refill of a short node sets [`RefillLimit::Requests`]. Other
    /// nodes need no limit. A node without neighbors asks with high priority,
    /// which no peer refuses. A node with half its active view or more stops at
    /// the first refusal.
    Automatic,
    /// A short node may send this many more requests.
    ///
    /// A due maintenance pass, a reply to our shuffle with new peers, or a new
    /// neighbor renews the limit. A refusal does not.
    Requests(usize),
    /// A neighbor left, or the node has no neighbor at all.
    ///
    /// The refill has no limit, and asks until a peer accepts, as in the paper.
    /// The failure may have made room in the views of other peers. Maintenance
    /// passes and new neighbors do not end it. It ends when no passive peer is
    /// left and no request is in flight, or in a maintenance pass with no
    /// request in flight.
    Recovery,
}

#[derive(Debug)]
enum RemovalReason {
    /// A peer is removed because the connection was closed ungracefully.
    ConnectionClosed,
    /// A peer is removed because we received a disconnect message.
    DisconnectReceived { is_alive: bool },
    /// A peer is removed after random selection to make room for a newly joined peer.
    Random,
}

#[cfg(test)]
impl<PI> Message<PI> {
    /// A shuffle reply that names `peers`, each with `data`.
    pub(crate) fn test_shuffle_reply_with_data(peers: &[PI], data: PeerData) -> Self
    where
        PI: Copy,
    {
        let nodes = peers
            .iter()
            .map(|id| (*id, Some(data.clone())).into())
            .collect();
        Self::ShuffleReply(ShuffleReply { nodes })
    }

    /// A shuffle of `origin` that ends at the receiver and names `origin` without data.
    pub(crate) fn test_shuffle_of(origin: PI) -> Self
    where
        PI: Copy,
    {
        Self::Shuffle(Shuffle {
            origin,
            nodes: vec![(origin, None).into()],
            ttl: Ttl(0),
        })
    }

    /// A walk of `id` that ends at the receiver.
    pub(crate) fn test_forward_join(id: PI, data: PeerData) -> Self {
        Self::ForwardJoin(ForwardJoin {
            peer: (id, Some(data)).into(),
            ttl: Ttl(0),
        })
    }
}

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;

    use rand::{rngs::StdRng, SeedableRng};

    use super::*;
    use crate::proto::topic::{self, tests::OutEvent as TopicOut};

    type Io = VecDeque<TopicOut<u32>>;

    /// A state for peer `0` with the default config.
    fn new_state() -> State<u32, StdRng> {
        State::new(0, None, Config::default(), StdRng::seed_from_u64(1))
    }

    /// Each message kind with data of a peer in each place that has one.
    fn messages_with_data() -> Vec<Message<u64>> {
        let peer = |id: u64| PeerInfo {
            id,
            data: Some(PeerData::new(vec![1, 2, 3])),
        };
        vec![
            Message::Join(peer(5).data),
            Message::ForwardJoin(ForwardJoin {
                peer: peer(6),
                ttl: Ttl(3),
            }),
            Message::Shuffle(Shuffle {
                origin: 7,
                nodes: vec![peer(8), peer(9)],
                ttl: Ttl(3),
            }),
            Message::Shuffle(Shuffle {
                origin: 7,
                nodes: vec![peer(8), peer(9)],
                ttl: Ttl(0),
            }),
            Message::ShuffleReply(ShuffleReply {
                nodes: vec![peer(10), peer(11)],
            }),
            Message::Neighbor(Neighbor {
                priority: Priority::High,
                data: peer(5).data,
            }),
            Message::test_disconnect(),
        ]
    }

    /// The count of the peer data that a node with 2 neighbors tells the application, and of the
    /// peer data in the messages that it sends. It has data of its own, receives each message
    /// kind, joins 2 peers, and then each of its timers ends.
    fn peer_data_told_and_sent(carry: bool) -> (usize, usize) {
        use n0_future::time::Instant;
        use rand::rngs::ChaCha12Rng;

        use crate::proto::{
            state::tests::OutEvent, InEvent, Message as TopicMessage, State, TopicId,
        };

        let topic = TopicId::from([0u8; 32]);
        let own = PeerData::new(vec![9]);
        let rng = ChaCha12Rng::seed_from_u64(1);
        let node = State::new(1u64, own, Default::default(), rng);
        let mut node = if carry {
            node
        } else {
            node.without_peer_data()
        };
        let join = |peer: u64| InEvent::Command(topic, topic::Command::Join(vec![peer]));
        let from = |peer: u64, message: Message<u64>| {
            let message = topic::Message::Swarm(message);
            InEvent::RecvMessage(peer, TopicMessage { topic, message })
        };
        let neighbor = Neighbor {
            priority: Priority::High,
            data: None,
        };
        let mut events = vec![join(12)];
        events.extend([2, 3].map(|peer| from(peer, Message::Neighbor(neighbor.clone()))));
        events.extend(
            messages_with_data()
                .into_iter()
                .map(|message| from(2, message)),
        );
        events.push(InEvent::UpdatePeerData(PeerData::new(vec![9, 9])));
        events.push(join(13));

        let mut out: Vec<OutEvent<u64>> = Vec::new();
        for event in events {
            node.handle(event, Instant::now(), &mut out);
        }
        let timers: Vec<_> = out
            .iter()
            .filter_map(|event| match event {
                OutEvent::ScheduleTimer(_, timer) => Some(timer.clone()),
                _ => None,
            })
            .collect();
        for timer in timers {
            node.handle(InEvent::TimerExpired(timer), Instant::now(), &mut out);
        }

        let with_data = |nodes: &[PeerInfo<u64>]| nodes.iter().filter(|p| p.data.is_some()).count();
        let told = out
            .iter()
            .filter(|event| matches!(event, OutEvent::PeerData(..)));
        let sent = out.iter().map(|event| match event {
            OutEvent::SendMessage(_, TopicMessage { message, .. }) => match message {
                topic::Message::Swarm(Message::Join(data)) => usize::from(data.is_some()),
                topic::Message::Swarm(Message::ForwardJoin(forward)) => {
                    usize::from(forward.peer.data.is_some())
                }
                topic::Message::Swarm(Message::Shuffle(shuffle)) => with_data(&shuffle.nodes),
                topic::Message::Swarm(Message::ShuffleReply(reply)) => with_data(&reply.nodes),
                topic::Message::Swarm(Message::Neighbor(neighbor)) => {
                    usize::from(neighbor.data.is_some())
                }
                topic::Message::Swarm(Message::Disconnect(_)) | topic::Message::Gossip(_) => 0,
            },
            _ => 0,
        });
        (told.count(), sent.sum())
    }

    #[test]
    fn a_node_without_peer_data_tells_none_and_sends_none() {
        assert_eq!(peer_data_told_and_sent(false), (0, 0));
        let (told, sent) = peer_data_told_and_sent(true);
        assert!(
            told > 0 && sent > 0,
            "the messages of this test carry data: told {told}, sent {sent}"
        );
    }

    #[test]
    fn a_forward_join_does_not_replace_the_data_of_a_known_peer() {
        let mut state = new_state();
        let mut io = Io::new();
        let walk = |data| Message::test_forward_join(1, PeerData::new(vec![data]));
        state.handle(InEvent::RecvMessage(2, walk(1)), &mut io);
        state.handle(InEvent::RecvMessage(3, walk(2)), &mut io);
        assert_eq!(state.peer_data.get(&1), Some(&PeerData::new(vec![1])));
    }

    #[cfg(feature = "net")]
    #[test]
    fn another_peer_fills_own_data_that_has_no_address() {
        use crate::net::address_lookup::{encode_peer_data, AddrInfo};

        let mut state = new_state();
        let mut io = Io::new();
        let join = Message::Join(Some(encode_peer_data(&AddrInfo::default())));
        state.handle(InEvent::RecvMessage(1, join), &mut io);
        let data = PeerData::new(vec![1]);
        let walk = Message::test_forward_join(1, data.clone());
        state.handle(InEvent::RecvMessage(2, walk), &mut io);
        assert_eq!(state.peer_data.get(&1), Some(&data));
    }

    #[test]
    fn own_data_wins_over_the_data_from_another_peer() {
        let mut state = new_state();
        let mut io = Io::new();
        let walk = |byte| Message::test_forward_join(1, PeerData::new(vec![byte]));
        let own = Some(PeerData::new(vec![1]));
        state.handle(InEvent::RecvMessage(2, walk(2)), &mut io);
        state.handle(InEvent::RecvMessage(1, Message::Join(own.clone())), &mut io);
        assert_eq!(state.peer_data.get(&1), own.as_ref(), "own after other");
        state.handle(InEvent::RecvMessage(3, walk(3)), &mut io);
        assert_eq!(state.peer_data.get(&1), own.as_ref(), "other after own");
    }

    /// The address lookup of the application keeps an address for a time after it last heard of
    /// it, so it must hear of data that is named again.
    #[test]
    fn data_that_is_heard_again_is_told_again() {
        let mut state = new_state();
        let data = |byte: u8| PeerData::new(vec![byte]);
        let mut told = |from: u32, named: u8| {
            let mut io = Io::new();
            let walk = Message::test_forward_join(1, data(named));
            state.handle(InEvent::RecvMessage(from, walk), &mut io);
            io.iter()
                .filter_map(|event| match event {
                    TopicOut::PeerData(1, told) => Some(told.clone()),
                    _ => None,
                })
                .collect::<Vec<_>>()
        };
        assert_eq!(told(2, 1), [data(1)], "new data");
        assert_eq!(
            told(2, 1),
            [data(1)],
            "the same data from the same other peer"
        );
        assert_eq!(
            told(3, 1),
            [data(1)],
            "the same data from a second other peer"
        );
        assert_eq!(told(1, 1), [data(1)], "the same data from the peer itself");
        assert_eq!(
            told(2, 9),
            [],
            "other data from another peer changes nothing"
        );
        assert_eq!(told(2, 1), [data(1)], "the stored data is still the first");
    }

    #[test]
    fn peer_data_of_unknown_peers_stays_bounded() {
        let mut state = new_state();
        let mut io = Io::new();
        for peer in 100..2100 {
            let walk = Message::test_forward_join(peer, PeerData::new(vec![1]));
            state.handle(InEvent::RecvMessage(2, walk), &mut io);
        }
        assert!(state.peer_data.len() <= 1024, "{}", state.peer_data.len());
    }

    /// Seeds the metadata a peer accumulates while it is known to us.
    fn seed_metadata(state: &mut State<u32, StdRng>, peer: u32) {
        state.peer_data.insert(peer, PeerData::new(vec![1]));
        state.alive_disconnect_peers.insert(peer);
    }

    /// Returns whether any metadata for `peer` is left.
    fn has_metadata(state: &State<u32, StdRng>, peer: u32) -> bool {
        state.peer_data.contains_key(&peer) || state.alive_disconnect_peers.contains(&peer)
    }

    /// Returns whether a `Join` to `peer` was sent.
    fn sent_join(io: &Io, peer: u32) -> bool {
        io.iter().any(|event| {
            matches!(
                event,
                TopicOut::SendMessage(to, topic::Message::Swarm(Message::Join(_))) if *to == peer
            )
        })
    }

    #[test]
    fn the_left_peers_are_bounded_and_the_latest_stay() {
        let mut state = new_state();
        let mut io = Io::new();
        let bound = state.config.passive_view_capacity as u32;
        for peer in 1..=bound + 10 {
            state.handle(InEvent::Leave(vec![peer]), &mut io);
        }
        assert_eq!(state.left.len(), bound as usize);
        assert!(!state.left.contains(&10), "an old leave is forgotten");
        assert!(state.left.contains(&11));
        assert!(state.left.contains(&(bound + 10)));
    }

    #[test]
    fn a_quit_forgets_the_left_peers() {
        let mut state = new_state();
        let mut io = Io::new();
        state.handle(InEvent::Leave(vec![5]), &mut io);
        state.handle(InEvent::Quit, &mut io);
        assert!(state.left.is_empty());
    }

    /// No answer comes to the `Join`, so only the call itself can end the leave.
    #[test]
    fn a_join_ends_the_leave_when_no_answer_comes() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::Leave(vec![5]), io);
        state.handle(InEvent::RequestJoin(5), io);
        state.handle(InEvent::RecvMessage(5, neighbor_request(Priority::Low)), io);

        assert!(state.active_view.contains(&5), "{io:?}");
    }

    /// The peer was never a neighbor nor asked for, so only the set of left peers holds it.
    #[test]
    fn a_node_alone_joins_a_left_peer_again() {
        let mut state = new_state();
        let mut io = Io::new();
        state.passive_view.insert(5);
        state.handle(InEvent::Leave(vec![5]), &mut io);
        io.clear();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut io);
        assert!(sent_join(&io, 5), "{io:?}");
    }

    /// A leave that comes while the reply of the peer to our `Neighbor` is in flight.
    ///
    /// The peer joined us, so our `Neighbor` to it is pending as a request for a reply. The reply
    /// keeps the high priority of the join. The leave must not take it for a new request.
    #[test]
    fn a_reply_in_flight_does_not_end_a_leave() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.active_view.insert(2);
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        assert!(state.active_view.contains(&1));
        state.handle(InEvent::Leave(vec![1]), io);
        io.clear();
        let reply = Neighbor {
            priority: Priority::High,
            data: None,
        };
        state.handle(InEvent::RecvMessage(1, Message::Neighbor(reply)), io);

        assert!(!state.active_view.contains(&1), "the reply ended the leave");
        assert!(state.active_view.contains(&2));
        assert!(!io
            .iter()
            .any(|event| matches!(event, TopicOut::EmitEvent(Event::NeighborUp(1)))));
    }

    /// A join after a leave is not blocked by the request that the leave kept.
    #[test]
    fn a_join_after_a_leave_drops_the_kept_request() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.active_view.insert(2);
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        state.handle(InEvent::Leave(vec![1]), io);
        io.clear();
        state.handle(InEvent::RequestJoin(1), io);

        assert!(sent_join(io, 1));
        assert!(!state.pending_neighbor_requests.contains_key(&1));
    }

    /// The request that a leave kept does not count as a request in flight: the refill goes on.
    #[test]
    fn a_leave_with_a_reply_in_flight_still_refills() {
        let config = Config {
            active_view_capacity: 1,
            ..Config::default()
        };
        let mut state = State::new(0, None, config, StdRng::seed_from_u64(1));
        let io = &mut Io::new();
        state.passive_view.insert(3);
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        state.handle(InEvent::Leave(vec![1]), io);
        io.clear();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);

        assert!(sent_neighbor(io, 3), "{io:?}");
    }

    /// The request that a leave kept does not hold a recovery open.
    #[test]
    fn a_kept_request_does_not_hold_a_recovery() {
        let mut state = new_state();
        let io = &mut Io::new();
        for peer in [2, 3, 4] {
            state.active_view.insert(peer);
        }
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        state.handle(InEvent::Leave(vec![1]), io);
        state.refill = RefillLimit::Recovery;
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);

        assert_eq!(state.refill, RefillLimit::Automatic);
    }

    /// A state for peer `0` with an active view of `capacity` slots and the uncounted `peers`.
    fn state_with_uncounted(capacity: usize, seed: u64, peers: &[u32]) -> State<u32, StdRng> {
        let config = Config {
            active_view_capacity: capacity,
            ..Config::default()
        };
        let mut state = State::new(0, None, config, StdRng::seed_from_u64(seed));
        state.handle(InEvent::UncountedPeers(peers.to_vec()), &mut Io::new());
        state
    }

    fn neighbor_request(priority: Priority) -> Message<u32> {
        Message::Neighbor(Neighbor {
            priority,
            data: None,
        })
    }

    /// The priority of the `Neighbor` message that `io` holds for `peer`.
    fn neighbor_priority(io: &Io, peer: u32) -> Option<Priority> {
        io.iter().find_map(|event| match event {
            TopicOut::SendMessage(to, topic::Message::Swarm(Message::Neighbor(neighbor)))
                if *to == peer =>
            {
                Some(neighbor.priority.clone())
            }
            _ => None,
        })
    }

    /// An uncounted peer takes no slot: a request with low priority finds room beside it.
    #[test]
    fn an_uncounted_peer_takes_no_slot_of_the_view() {
        let mut state = state_with_uncounted(2, 1, &[9]);
        let io = &mut Io::new();
        state.active_view.insert(9);
        state.active_view.insert(1);
        state.handle(InEvent::RecvMessage(3, neighbor_request(Priority::Low)), io);

        assert!(state.active_view.contains(&3), "{io:?}");
    }

    /// The control of the test above: a peer that nobody named takes a slot, so a remote cannot
    /// make itself uncounted.
    #[test]
    fn only_a_named_peer_is_uncounted() {
        let mut state = state_with_uncounted(2, 1, &[]);
        let io = &mut Io::new();
        state.active_view.insert(9);
        state.active_view.insert(1);
        state.handle(InEvent::RecvMessage(3, neighbor_request(Priority::Low)), io);

        assert!(!state.active_view.contains(&3), "{io:?}");
    }

    /// A join to a full view evicts a counted peer and never the uncounted one. The seeds make
    /// the pick of a random eviction differ, so one that could pick node 9 does so in some.
    #[test]
    fn a_join_to_a_full_view_never_evicts_an_uncounted_peer() {
        for seed in 0..32 {
            let mut state = state_with_uncounted(2, seed, &[9]);
            let io = &mut Io::new();
            for peer in [9, 1, 2] {
                state.active_view.insert(peer);
            }
            state.handle(InEvent::RecvMessage(3, Message::Join(None)), io);

            assert!(state.active_view.contains(&3), "seed {seed}: {io:?}");
            assert!(state.active_view.contains(&9), "seed {seed}: {io:?}");
            assert!(
                !io.iter()
                    .any(|event| matches!(event, TopicOut::EmitEvent(Event::NeighborDown(9)))),
                "seed {seed}: {io:?}"
            );
        }
    }

    /// The application names at most `MAX_UNCOUNTED_PEERS` peers, and the last naming replaces
    /// the set.
    #[test]
    fn the_uncounted_peers_are_bounded_and_the_last_naming_replaces_the_set() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::UncountedPeers((1..=100).collect()), io);

        assert_eq!(state.uncounted.len(), MAX_UNCOUNTED_PEERS);
        assert!(state.uncounted.contains(&1), "the first of the list stay");
        assert!(!state.uncounted.contains(&100));

        state.handle(InEvent::UncountedPeers(vec![7]), io);

        assert_eq!(state.uncounted, HashSet::from([7]));
    }

    /// A node whose only link is an uncounted peer has no neighbor. It asks with high priority,
    /// which a full peer cannot refuse.
    #[test]
    fn a_node_with_only_uncounted_links_asks_with_high_priority() {
        let mut state = state_with_uncounted(2, 1, &[9]);
        let io = &mut Io::new();
        state.active_view.insert(9);
        state.passive_view.insert(5);
        state.refill_active_from_passive(&[], io);

        assert_eq!(neighbor_priority(io, 5), Some(Priority::High), "{io:?}");
    }

    /// The control of the test above: a node with a counted link asks with low priority.
    #[test]
    fn a_node_with_a_counted_link_asks_with_low_priority() {
        let mut state = state_with_uncounted(3, 1, &[9]);
        let io = &mut Io::new();
        state.active_view.insert(9);
        state.active_view.insert(1);
        state.passive_view.insert(5);
        state.refill_active_from_passive(&[], io);

        assert_eq!(neighbor_priority(io, 5), Some(Priority::Low), "{io:?}");
    }

    /// The refill counts the counted peers against the capacity: with 1 slot used and 1 free, it
    /// asks, though the active view holds 2 peers.
    #[test]
    fn an_uncounted_peer_leaves_room_for_a_refill() {
        let mut state = state_with_uncounted(2, 1, &[9]);
        let io = &mut Io::new();
        state.active_view.insert(9);
        state.active_view.insert(1);
        state.passive_view.insert(5);
        state.refill_active_from_passive(&[], io);

        assert!(sent_neighbor(io, 5), "{io:?}");
    }

    /// A node is short when its counted peers are below half the capacity.
    #[test]
    fn a_node_that_holds_one_counted_peer_of_four_slots_is_short() {
        let mut state = state_with_uncounted(4, 1, &[9]);
        state.active_view.insert(9);
        state.active_view.insert(1);

        assert!(state.is_short());
    }

    /// A full node accepts a request with low priority from an uncounted peer: that link takes no
    /// slot, so it has no reason to be refused.
    #[test]
    fn an_uncounted_peer_is_never_refused_for_lack_of_a_slot() {
        let mut state = state_with_uncounted(1, 1, &[9]);
        let io = &mut Io::new();
        state.active_view.insert(1);
        state.handle(InEvent::RecvMessage(9, neighbor_request(Priority::Low)), io);

        assert!(state.active_view.contains(&9), "{io:?}");
        assert!(state.active_view.contains(&1), "{io:?}");
    }

    /// The `Swarm` messages that `io` holds, with their receivers. It empties `io`.
    fn swarm_messages(io: &mut Io) -> Vec<(u32, Message<u32>)> {
        io.drain(..)
            .filter_map(|event| match event {
                TopicOut::SendMessage(to, topic::Message::Swarm(message)) => Some((to, message)),
                _ => None,
            })
            .collect()
    }

    /// A peer with `slots` links in its active view, so that it is full.
    fn full_peer(me: u32, slots: usize) -> State<u32, StdRng> {
        let config = Config {
            active_view_capacity: slots,
            ..Config::default()
        };
        let mut peer = State::new(me, None, config, StdRng::seed_from_u64(u64::from(me)));
        for link in 0..slots {
            peer.active_view.insert(1000 + me * 10 + link as u32);
        }
        peer
    }

    /// Runs `rounds` maintenance rounds of `asker` against `fulls`, which answer as the protocol
    /// does, and carries all messages until none is left. Returns how many `Neighbor` requests
    /// `asker` sent.
    fn count_requests_against_full_peers(
        asker: &mut State<u32, StdRng>,
        fulls: &mut [State<u32, StdRng>],
        rounds: usize,
    ) -> usize {
        let mut requests = 0;
        let asker_io = &mut Io::new();
        for _ in 0..rounds {
            asker.handle(InEvent::TimerExpired(Timer::DoMaintenance), asker_io);
            for _ in 0..20 {
                let out = swarm_messages(asker_io);
                if out.is_empty() {
                    break;
                }
                for (to, message) in out {
                    if matches!(message, Message::Neighbor(_)) {
                        requests += 1;
                    }
                    let Some(peer) = fulls.iter_mut().find(|peer| peer.me == to) else {
                        continue;
                    };
                    let peer_io = &mut Io::new();
                    peer.handle(InEvent::RecvMessage(asker.me, message), peer_io);
                    for (dest, answer) in swarm_messages(peer_io) {
                        if dest != asker.me {
                            continue;
                        }
                        let refused = matches!(answer, Message::Disconnect(_));
                        asker.handle(InEvent::RecvMessage(to, answer), asker_io);
                        if refused {
                            asker.handle(InEvent::PeerDisconnected(to), asker_io);
                        }
                    }
                }
            }
        }
        requests
    }

    /// A node whose only link is an uncounted peer asks the full peers that it knows. They accept
    /// a request with high priority, so the node finds a neighbor with 1 request. With low
    /// priority every full peer refuses, and the node stays alone.
    #[test]
    fn a_node_with_only_uncounted_links_finds_a_neighbor_among_full_peers() {
        let mut asker = state_with_uncounted(2, 1, &[100]);
        asker.active_view.insert(100);
        let mut fulls = vec![full_peer(2, 2), full_peer(3, 2)];
        for peer in &fulls {
            asker.passive_view.insert(peer.me);
        }
        let requests = count_requests_against_full_peers(&mut asker, &mut fulls, 100);

        assert!(requests < 10, "{requests} requests in 100 rounds");
        assert!(asker.counted_active_len() >= 1, "the node found a neighbor");
    }

    /// A request of the application finds room beside an uncounted peer.
    #[test]
    fn an_uncounted_peer_does_not_stop_a_request_for_a_link() {
        let mut state = state_with_uncounted(1, 1, &[9]);
        let io = &mut Io::new();
        state.active_view.insert(9);
        state.handle(InEvent::RequestNeighbor(4), io);

        assert!(sent_neighbor(io, 4), "{io:?}");
    }

    /// Returns whether a `Neighbor` to `peer` was sent.
    fn sent_neighbor(io: &Io, peer: u32) -> bool {
        io.iter().any(|event| {
            matches!(
                event,
                TopicOut::SendMessage(to, topic::Message::Swarm(Message::Neighbor(_))) if *to == peer
            )
        })
    }

    /// A join from a peer we still hold as a neighbor is answered.
    ///
    /// The peer restarted while a neighbor request to it was pending. The
    /// request is void and must not silence our answer.
    #[test]
    fn join_from_a_held_neighbor_is_answered() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.active_view.insert(1);
        state.pending_neighbor_requests.insert(1, 0);

        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);

        assert!(sent_neighbor(io, 1), "the join was not answered");
    }

    /// Every `Neighbor` sent arms its timer, not only those refilling the active view.
    ///
    /// Without the timer a request the peer never answers blocks every later
    /// request to that peer.
    #[test]
    fn neighbor_request_schedules_a_timeout() {
        let mut state = new_state();
        let io = &mut Io::new();

        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);

        assert!(sent_neighbor(io, 1));
        let timer = topic::Timer::Swarm(Timer::PendingNeighborRequest(1, 0));
        assert!(
            io.iter()
                .any(|event| matches!(event, TopicOut::ScheduleTimer(_, t) if *t == timer)),
            "no timeout scheduled for the neighbor request"
        );
    }

    /// Delivers the `Swarm` messages between `a` and `b` until neither has any left.
    ///
    /// Returns the number of messages ferried. Bounded, so two peers answering
    /// each other without end fail the test instead of hanging it.
    fn ferry(a: &mut State<u32, StdRng>, b: &mut State<u32, StdRng>, io: &mut Io) -> usize {
        let (a_id, b_id) = (a.me, b.me);
        let mut count = 0;
        for _ in 0..20 {
            let outgoing: Vec<_> = io
                .drain(..)
                .filter_map(|event| match event {
                    TopicOut::SendMessage(to, topic::Message::Swarm(message)) => {
                        Some((to, message))
                    }
                    _ => None,
                })
                .collect();
            if outgoing.is_empty() {
                return count;
            }
            for (to, message) in outgoing {
                count += 1;
                if to == b_id {
                    b.handle(InEvent::RecvMessage(a_id, message), io);
                } else if to == a_id {
                    a.handle(InEvent::RecvMessage(b_id, message), io);
                }
            }
        }
        panic!("the two sides kept answering each other");
    }

    /// Returns a node with the id `me`, `room` places and the neighbors `neighbors`.
    fn node(me: u32, room: usize, neighbors: &[u32]) -> State<u32, StdRng> {
        let config = Config {
            active_view_capacity: room,
            ..Config::default()
        };
        let mut state = State::new(me, None, config, StdRng::seed_from_u64(me.into()));
        for peer in neighbors {
            state.active_view.insert(*peer);
        }
        state
    }

    /// A full peer refuses an ask, and keeps each of its neighbors.
    #[test]
    fn a_full_peer_refuses_an_ask_and_evicts_nobody() {
        let (mut asker, mut full) = (node(0, 5, &[4]), node(1, 2, &[2, 3]));
        let io = &mut Io::new();
        asker.handle(InEvent::RequestNeighbor(1), io);
        ferry(&mut asker, &mut full, io);

        assert_eq!(full.active_view.iter().collect::<Vec<_>>(), [&2, &3]);
        assert_eq!(asker.active_view.iter().collect::<Vec<_>>(), [&4]);
        // The refusal names other peers, and the refill can ask one of them.
        assert!(!asker.pending_neighbor_requests.contains_key(&1));
    }

    /// A peer with a free place takes an ask.
    #[test]
    fn a_free_peer_links_on_an_ask() {
        let (mut asker, mut free) = (node(0, 5, &[2]), node(1, 5, &[3]));
        let io = &mut Io::new();
        asker.handle(InEvent::RequestNeighbor(1), io);
        ferry(&mut asker, &mut free, io);

        assert!(asker.active_view.contains(&1) && free.active_view.contains(&0));
    }

    /// Two asks that cross give 1 link, and end.
    #[test]
    fn two_asks_that_cross_give_one_link() {
        let (mut a, mut b) = (node(0, 5, &[]), node(1, 5, &[]));
        let (from_a, from_b) = (&mut Io::new(), &mut Io::new());
        a.handle(InEvent::RequestNeighbor(1), from_a);
        b.handle(InEvent::RequestNeighbor(0), from_b);
        from_a.append(from_b);
        // Each ask arrives after the other side sent its own.
        let asks: Vec<_> = from_a
            .drain(..)
            .filter_map(|event| match event {
                TopicOut::SendMessage(to, topic::Message::Swarm(message)) => Some((to, message)),
                _ => None,
            })
            .collect();
        assert_eq!(asks.len(), 2);
        for (to, message) in asks {
            match to {
                1 => b.handle(InEvent::RecvMessage(0, message), from_a),
                _ => a.handle(InEvent::RecvMessage(1, message), from_a),
            }
        }

        assert!(
            neighbors_sent(from_a).is_empty(),
            "an ask was answered twice"
        );
        assert_eq!(a.active_view.iter().collect::<Vec<_>>(), [&1]);
        assert_eq!(b.active_view.iter().collect::<Vec<_>>(), [&0]);
    }

    /// An ask without an answer ends with its timer.
    #[test]
    fn an_ask_without_an_answer_leaves_nothing_pending() {
        let mut asker = node(0, 5, &[2]);
        let io = &mut Io::new();
        asker.handle(InEvent::RequestNeighbor(1), io);
        assert!(asker.pending_neighbor_requests.contains_key(&1));
        let timer = io
            .iter()
            .find_map(|event| match event {
                TopicOut::ScheduleTimer(_, topic::Timer::Swarm(timer)) => {
                    matches!(timer, Timer::PendingNeighborRequest(1, _)).then(|| timer.clone())
                }
                _ => None,
            })
            .expect("no timeout for the ask");

        asker.handle(InEvent::TimerExpired(timer), io);

        assert!(asker.pending_neighbor_requests.is_empty());
    }

    /// A full node does not ask: it would refuse the reply.
    #[test]
    fn a_full_node_sends_no_ask() {
        let mut asker = node(0, 2, &[2, 3]);
        let io = &mut Io::new();
        asker.handle(InEvent::RequestNeighbor(1), io);

        assert!(neighbors_sent(io).is_empty());
    }

    /// An ask to a peer that the node left sends nothing: `join_peers` ends a leave, an ask does not.
    #[test]
    fn an_ask_to_a_left_peer_does_nothing() {
        let mut asker = node(0, 5, &[2]);
        let io = &mut Io::new();
        asker.handle(InEvent::Leave(vec![1]), io);
        io.clear();
        asker.handle(InEvent::RequestNeighbor(1), io);

        assert!(neighbors_sent(io).is_empty());
        assert!(asker.pending_neighbor_requests.is_empty());
    }

    /// An ask to a neighbor sends nothing.
    #[test]
    fn an_ask_to_a_neighbor_does_nothing() {
        let mut asker = node(0, 5, &[1]);
        let io = &mut Io::new();
        asker.handle(InEvent::RequestNeighbor(1), io);

        assert!(neighbors_sent(io).is_empty());
        assert!(asker.pending_neighbor_requests.is_empty());
    }

    /// A `Disconnect` that arrives after the peer joined again removes the new neighbor (known bug).
    ///
    /// The peer drops us and joins again. The network delivers its `Join`
    /// before its `Disconnect`: v1 sends them on different streams, maybe on
    /// different connections, and the receiver reads each stream on its own. The
    /// `Disconnect` then ends the new membership, and the two views differ until
    /// a later message changes them. Only a wire change can fix it, for example
    /// a membership epoch that a `Disconnect` names.
    #[test]
    #[ignore = "a cost of the v1 wire, see SendQueue"]
    fn late_disconnect_keeps_a_rejoined_neighbor() {
        let mut contact = new_state();
        let mut joiner = State::new(1, None, Config::default(), StdRng::seed_from_u64(2));
        let io = &mut Io::new();
        joiner.handle(InEvent::RequestJoin(0), io);
        ferry(&mut joiner, &mut contact, io);

        // The joiner drops the contact, and the network holds its `Disconnect` back.
        joiner.remove_active(&0, RemovalReason::Random, io);
        let late: Vec<_> = io
            .drain(..)
            .filter_map(|event| match event {
                TopicOut::SendMessage(
                    0,
                    topic::Message::Swarm(message @ Message::Disconnect(_)),
                ) => Some(message),
                _ => None,
            })
            .collect();
        assert_eq!(late.len(), 1, "no Disconnect");
        joiner.handle(InEvent::RequestJoin(0), io);
        ferry(&mut joiner, &mut contact, io);
        assert!(joiner.active_view.contains(&0) && contact.active_view.contains(&1));

        for message in late {
            contact.handle(InEvent::RecvMessage(1, message), io);
        }
        assert_eq!(
            contact.active_view.contains(&1),
            joiner.active_view.contains(&0),
            "the late Disconnect left the views apart"
        );
    }

    /// A Join to a neighbor sends nothing, as the peer would forward it to all its neighbors.
    #[test]
    fn join_to_a_neighbor_sends_nothing() {
        let mut state = new_state();
        state.active_view.insert(1);
        let mut io = Io::new();
        state.handle(InEvent::RequestJoin(1), &mut io);
        assert!(joined(&io).is_empty(), "joining a neighbor sent a Join");
        assert!(
            state.pending_joins.is_empty(),
            "joining a neighbor armed a retry"
        );
        assert!(state.bootstrap_peers.contains(&1));
    }

    fn join_retry_timer(io: &Io) -> Timer<u32> {
        io.iter()
            .find_map(|event| match event {
                TopicOut::ScheduleTimer(_, topic::Timer::Swarm(timer @ Timer::RetryJoin(..))) => {
                    Some(timer.clone())
                }
                _ => None,
            })
            .expect("join scheduled its retry")
    }

    #[test]
    fn join_retry_recovers_a_lost_join_with_existing_neighbors_once() {
        let mut joiner = new_state();
        joiner.active_view.insert(2);
        let mut contact = State::new(1, None, Config::default(), StdRng::seed_from_u64(2));
        let mut io = Io::new();
        joiner.handle(InEvent::RequestJoin(1), &mut io);
        let timer = join_retry_timer(&io);
        assert!(io.iter().any(|event| matches!(event,
            TopicOut::ScheduleTimer(delay, topic::Timer::Swarm(Timer::RetryJoin(..)))
                if *delay == JOIN_RETRY_DELAY
        )));
        io.clear(); // Lose the first Join without reporting a transport failure.
        joiner.handle(InEvent::TimerExpired(timer.clone()), &mut io);
        assert_eq!(joined(&io), vec![1]);
        assert!(!io
            .iter()
            .any(|event| matches!(event, TopicOut::ScheduleTimer(..))));
        ferry(&mut joiner, &mut contact, &mut io);
        assert!(joiner.active_view.contains(&1));
        assert!(joiner.active_view.contains(&2));
        assert!(contact.active_view.contains(&0));
        joiner.handle(InEvent::TimerExpired(timer), &mut io);
        assert!(joined(&io).is_empty());
        assert!(joiner.pending_joins.is_empty());
    }

    #[test]
    fn join_retry_stays_cancelled_after_a_successful_handshake_and_eviction() {
        let mut joiner = new_state();
        let mut contact = State::new(1, None, Config::default(), StdRng::seed_from_u64(2));
        let mut io = Io::new();
        joiner.handle(InEvent::RequestJoin(1), &mut io);
        let timer = join_retry_timer(&io);
        assert_eq!(ferry(&mut joiner, &mut contact, &mut io), 3);
        assert!(joiner.pending_joins.is_empty());
        // A later local eviction must not revive a Join that already worked.
        joiner.remove_active(&1, RemovalReason::Random, &mut io);
        io.clear();
        joiner.handle(InEvent::TimerExpired(timer), &mut io);
        assert!(joined(&io).is_empty());
    }

    #[test]
    fn join_retry_stops_after_a_disconnect_or_crossed_join() {
        for response in [
            Message::Disconnect(Disconnect {
                alive: false,
                _respond: false,
            }),
            Message::Disconnect(Disconnect {
                alive: true,
                _respond: false,
            }),
            Message::Join(None),
        ] {
            let mut state = new_state();
            let mut io = Io::new();
            state.handle(InEvent::RequestJoin(1), &mut io);
            let timer = join_retry_timer(&io);
            state.handle(InEvent::RecvMessage(1, response), &mut io);
            assert!(state.pending_joins.is_empty());
            // This also covers a crossed Join followed by local eviction.
            state.remove_active(&1, RemovalReason::Random, &mut io);
            io.clear();
            state.handle(InEvent::TimerExpired(timer), &mut io);
            assert!(joined(&io).is_empty());
            assert!(state.pending_joins.is_empty());
        }
    }

    #[test]
    fn join_retry_ignores_superseded_and_evicted_requests() {
        let mut state = new_state();
        let mut io = Io::new();
        state.handle(InEvent::RequestJoin(1), &mut io);
        let old = join_retry_timer(&io);
        io.clear();
        state.handle(
            InEvent::RecvMessage(
                1,
                Message::Disconnect(Disconnect {
                    alive: false,
                    _respond: false,
                }),
            ),
            &mut io,
        );
        state.handle(InEvent::RequestJoin(1), &mut io);
        let current = join_retry_timer(&io);
        io.clear();
        state.handle(InEvent::TimerExpired(old), &mut io);
        assert!(joined(&io).is_empty());
        state.handle(InEvent::TimerExpired(current.clone()), &mut io);
        assert_eq!(joined(&io), vec![1]);

        let mut evicted_io = Io::new();
        state.handle(InEvent::RequestJoin(1), &mut evicted_io);
        let evicted = join_retry_timer(&evicted_io);
        for peer in 2..=MAX_BOOTSTRAP_PEERS as u32 + 1 {
            state.handle(InEvent::RequestJoin(peer), &mut Io::new());
        }
        assert_eq!(state.pending_joins.len(), MAX_BOOTSTRAP_PEERS);
        assert!(!state.pending_joins.contains_key(&1));
        io.clear();
        state.handle(InEvent::TimerExpired(evicted), &mut io);
        assert!(joined(&io).is_empty());
    }

    #[test]
    fn join_retry_settles_when_the_first_reply_is_delayed() {
        let mut joiner = new_state();
        let mut contact = State::new(1, None, Config::default(), StdRng::seed_from_u64(2));
        let mut io = Io::new();
        joiner.handle(InEvent::RequestJoin(1), &mut io);
        let timer = join_retry_timer(&io);
        io.clear();
        contact.handle(InEvent::RecvMessage(0, Message::Join(None)), &mut io);
        let delayed: Vec<_> = io.drain(..).collect();
        joiner.handle(InEvent::TimerExpired(timer), &mut io);
        ferry(&mut joiner, &mut contact, &mut io);
        io.extend(delayed);
        ferry(&mut joiner, &mut contact, &mut io);
        assert!(joiner.active_view.contains(&1));
        assert!(contact.active_view.contains(&0));
        assert!(joiner.pending_joins.is_empty());
    }

    /// A join handshake ends with both sides neighbors after three messages.
    ///
    /// The contact's answer to the join is a request the joiner answers, and
    /// the joiner's answer is a reply the contact does not answer. The joiner's
    /// reply stays recorded until its timer clears it.
    #[test]
    fn join_handshake_settles() {
        let mut contact = new_state();
        let mut joiner = State::new(1, None, Config::default(), StdRng::seed_from_u64(2));
        let io = &mut Io::new();

        joiner.handle(InEvent::RequestJoin(0), io);
        let messages = ferry(&mut joiner, &mut contact, io);

        assert_eq!(messages, 3, "join, neighbor request, neighbor reply");
        assert!(contact.active_view.contains(&1));
        assert!(joiner.active_view.contains(&0));
        assert!(contact.pending_neighbor_requests.is_empty());
        assert!(joiner.pending_neighbor_requests.contains_key(&0));
    }

    /// A request to a peer that crosses with the peer's join settles.
    ///
    /// We sent the peer a request, as after a forwarded join from another of its
    /// bootstrap peers, and its own `Join` arrives before the answer. Clearing
    /// the pending request on the `Join` makes us send a second request; the
    /// peer takes it as the reply to the one it sent, and nothing loops.
    #[test]
    fn crossed_request_and_join_settle() {
        let mut us = new_state();
        let mut peer = State::new(1, None, Config::default(), StdRng::seed_from_u64(2));
        let io = &mut Io::new();

        us.send_neighbor(1, Priority::High, io);
        peer.handle(InEvent::RequestJoin(0), io);
        let messages = ferry(&mut us, &mut peer, io);

        assert_eq!(messages, 4, "request, join, second request, reply");
        assert!(us.active_view.contains(&1));
        assert!(peer.active_view.contains(&0));
        assert!(us.pending_neighbor_requests.is_empty());
    }

    /// Counts the shuffle replies sent to `peer`.
    fn shuffle_replies_sent(io: &Io, peer: u32) -> usize {
        io.iter()
            .filter(|event| {
                matches!(
                    event,
                    TopicOut::SendMessage(to, topic::Message::Swarm(Message::ShuffleReply(_))) if *to == peer
                )
            })
            .count()
    }

    /// After a shuffle reply to a non-neighbor, we do not want it.
    ///
    /// The reply goes over a connection opened for it. The origin drops us once
    /// it read the reply, but cannot close the connection while our stream is
    /// open.
    #[test]
    fn shuffle_reply_wants_no_non_neighbor() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        assert!(state.active_view.contains(&1));
        io.clear();

        state.handle(InEvent::RecvMessage(1, Message::test_shuffle(2, 0)), io);

        assert_eq!(shuffle_replies_sent(io, 2), 1);
        assert!(!state.wants_connection(&2), "the origin is wanted");
        assert!(
            state.wants_connection(&1),
            "the forwarding neighbor is not wanted"
        );
    }

    /// A shuffle reply to a neighbor leaves it wanted.
    #[test]
    fn shuffle_reply_keeps_a_neighbor() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        io.clear();

        state.handle(InEvent::RecvMessage(1, Message::test_shuffle(1, 0)), io);

        assert_eq!(shuffle_replies_sent(io, 1), 1);
        assert!(state.wants_connection(&1), "the neighbor is not wanted");
    }

    #[test]
    fn refused_request_forgets_peer() {
        let mut state = new_state();
        state.config.active_view_capacity = 1;
        let io = &mut Io::new();
        state.active_view.insert(1);
        let request = Neighbor {
            priority: Priority::Low,
            data: Some(PeerData::new(vec![2])),
        };

        state.handle(InEvent::RecvMessage(2, Message::Neighbor(request)), io);

        assert!(
            !state.active_view.contains(&2),
            "a low request filled a full view"
        );
        assert!(!has_metadata(&state, 2));
    }

    /// A peer evicted from a full passive view loses its metadata.
    #[test]
    fn passive_eviction_forgets_peer() {
        let mut state = new_state();
        state.config.passive_view_capacity = 1;
        let io = &mut Io::new();
        state.add_passive(1, None, io);
        seed_metadata(&mut state, 1);

        // The passive view is full, so peer 1 is the one evicted to make room.
        state.add_passive(2, None, io);

        assert!(!has_metadata(&state, 1));
    }

    /// A peer removed from the active view and not kept as passive loses its metadata.
    #[test]
    fn active_discard_forgets_peer() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.active_view.insert(1);
        seed_metadata(&mut state, 1);

        // A peer that is not alive is dropped rather than kept as passive.
        let reason = RemovalReason::DisconnectReceived { is_alive: false };
        state.remove_active(&1, reason, io);

        assert!(!has_metadata(&state, 1));
    }

    /// The timer of an earlier `Neighbor` leaves a later one to the same peer alone (#174).
    ///
    /// The timer was keyed by the peer only, so it ended the new request
    /// early and dropped the peer from the passive view.
    #[test]
    fn stale_neighbor_timer_keeps_a_new_request() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.passive_view.insert(1);
        state.send_neighbor(1, Priority::Low, io);
        let first = io
            .iter()
            .find_map(|event| match event {
                TopicOut::ScheduleTimer(_, topic::Timer::Swarm(timer)) => Some(timer.clone()),
                _ => None,
            })
            .expect("the request armed a timer");
        let disconnect = Disconnect {
            alive: true,
            _respond: false,
        };
        state.handle(InEvent::RecvMessage(1, Message::Disconnect(disconnect)), io);
        state.send_neighbor(1, Priority::Low, io);

        state.handle(InEvent::TimerExpired(first), io);

        assert!(
            state.pending_neighbor_requests.contains_key(&1),
            "the new request ended"
        );
        assert!(state.passive_view.contains(&1), "the peer was dropped");
    }

    /// A request whose dial failed is replaced by one to another passive peer.
    ///
    /// The request timer is long enough for a slow dial, so it must not be
    /// what moves on from a peer we cannot reach.
    #[test]
    fn failed_dial_of_a_request_refills_at_once() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.passive_view.insert(1);
        state.passive_view.insert(2);
        state.send_neighbor(1, Priority::High, io);
        io.clear();

        state.handle(InEvent::PeerDisconnected(1), io);

        assert!(sent_neighbor(io, 2), "no request to another passive peer");
        assert!(!state.passive_view.contains(&1));
        assert!(!state.pending_neighbor_requests.contains_key(&1));
        assert!(state.pending_neighbor_requests.contains_key(&2));
    }

    /// A peer that answers our neighbor request with "I left" goes, and we ask another one.
    #[test]
    fn left_peer_answering_a_request_is_dropped() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.passive_view.insert(1);
        state.passive_view.insert(2);
        state.send_neighbor(1, Priority::High, io);
        io.clear();

        let left = Disconnect {
            alive: false,
            _respond: false,
        };
        state.handle(InEvent::RecvMessage(1, Message::Disconnect(left)), io);

        assert!(sent_neighbor(io, 2), "no request to another passive peer");
        assert!(!state.passive_view.contains(&1));
        assert!(!state.pending_neighbor_requests.contains_key(&1));
    }

    /// A passive peer that says it left, without a request of ours, leaves the passive view.
    #[test]
    fn left_passive_peer_is_dropped_without_a_refill() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.passive_view.insert(1);
        state.passive_view.insert(2);

        let left = Disconnect {
            alive: false,
            _respond: false,
        };
        state.handle(InEvent::RecvMessage(1, Message::Disconnect(left)), io);

        assert!(!state.passive_view.contains(&1));
        assert!(!sent_neighbor(io, 2), "a refill started without a request");
    }

    /// A passive peer whose neighbor request timed out loses its metadata.
    #[test]
    fn neighbor_request_timeout_forgets_peer() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.pending_neighbor_requests.insert(1, 0);
        state.passive_view.insert(1);
        seed_metadata(&mut state, 1);

        state.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1, 0)),
            io,
        );

        assert!(!has_metadata(&state, 1));
        assert!(
            !state.wants_connection(&1),
            "the peer that did not answer is wanted"
        );
    }

    /// A pending reply to an active peer does not count twice against the active view.
    ///
    /// The active view has room, so losing a peer must refill it at once
    /// rather than when the reply's timer fires.
    #[test]
    fn refill_counts_active_peer_once() {
        let mut state = new_state();
        state.config.active_view_capacity = 2;
        let io = &mut Io::new();
        state.active_view.insert(1);
        state.passive_view.insert(3);
        // Peer 2 joins: it becomes active, and our reply to it is pending.
        state.handle(InEvent::RecvMessage(2, Message::Join(None)), io);
        io.clear();

        let reason = RemovalReason::DisconnectReceived { is_alive: false };
        state.remove_active(&1, reason, io);

        assert!(sent_neighbor(io, 3), "the active view was not refilled");
    }

    /// A timed-out neighbor request does not drop the data of an active peer.
    ///
    /// The request can time out after the peer joined the active view through
    /// a forwarded join, where its data is still in use.
    #[test]
    fn neighbor_request_timeout_keeps_active_peer() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.pending_neighbor_requests.insert(1, 0);
        state.active_view.insert(1);
        state.peer_data.insert(1, PeerData::new(vec![1]));

        state.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1, 0)),
            io,
        );

        assert!(
            state.peer_data.contains_key(&1),
            "data of an active peer was dropped"
        );
    }

    /// A shuffle reply that names us stores no data about us.
    #[test]
    fn shuffle_reply_naming_us_stores_nothing_about_us() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        let us = PeerInfo {
            id: 0,
            data: Some(PeerData::new(vec![1])),
        };
        let reply = Message::ShuffleReply(ShuffleReply { nodes: vec![us] });

        state.handle(InEvent::RecvMessage(1, reply), io);

        assert!(!state.peer_data.contains_key(&0));
    }

    /// A neighbor that left alive and comes back loses its alive mark.
    ///
    /// The mark kept the peer in the passive view when its connection closed.
    /// Kept on a neighbor, it made a later crash look like a graceful leave.
    #[test]
    fn returning_neighbor_loses_the_alive_mark() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        let leave = Message::Disconnect(Disconnect {
            alive: true,
            _respond: false,
        });
        state.handle(InEvent::RecvMessage(1, leave), io);
        assert!(state.alive_disconnect_peers.contains(&1));

        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);

        assert!(state.active_view.contains(&1));
        assert!(!state.alive_disconnect_peers.contains(&1));
    }

    /// A quit leaves nothing about any peer behind.
    #[test]
    fn quit_leaves_nothing_behind() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        let nodes = Message::test_shuffle_reply_with(vec![2, 3]);
        state.handle(InEvent::RecvMessage(1, nodes), io);

        state.handle(InEvent::Quit, io);

        assert!(state.active_view.is_empty() && state.passive_view.is_empty());
        assert!(state.peer_data.is_empty() && state.alive_disconnect_peers.is_empty());
        assert!(state.pending_neighbor_requests.is_empty());
    }

    /// A `Disconnect` from a peer that is no neighbor leaves it unwanted.
    ///
    /// Two peers that evict each other at once both send one. The second
    /// arrives from a peer that we dropped already.
    #[test]
    fn disconnect_from_a_non_neighbor_wants_no_peer() {
        let mut state = new_state();
        let io = &mut Io::new();
        let disconnect = Message::Disconnect(Disconnect {
            alive: true,
            _respond: false,
        });
        state.handle(InEvent::RecvMessage(1, disconnect), io);
        assert!(!state.wants_connection(&1));
    }

    /// An unrelated passive reply keeps a connection that waits for a `Neighbor` acceptance.
    ///
    /// This is the race of #178.
    #[test]
    fn passive_reply_keeps_a_pending_neighbor_connection() {
        let mut state = new_state();
        state.passive_view.insert(1);
        state.send_neighbor(1, Priority::High, &mut Io::new());
        let io = &mut Io::new();
        state.handle(
            InEvent::RecvMessage(1, Message::ShuffleReply(ShuffleReply { nodes: vec![] })),
            io,
        );
        assert!(
            state.wants_connection(&1),
            "a passive reply dropped the peer before the Neighbor reply"
        );
    }

    /// A request that ends without a neighbor leaves its peer unwanted.
    ///
    /// A passive message keeps the peer wanted while the request is out. If the
    /// reply never comes, the timeout must drop it, or the peer stays wanted.
    #[test]
    fn timed_out_request_leaves_its_peer_unwanted() {
        let mut state = new_state();
        state.passive_view.insert(1);
        state.send_neighbor(1, Priority::High, &mut Io::new());
        let reply = Message::ShuffleReply(ShuffleReply { nodes: vec![] });
        state.handle(InEvent::RecvMessage(1, reply), &mut Io::new());
        let io = &mut Io::new();
        state.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1, 0)),
            io,
        );
        assert!(!state.wants_connection(&1), "the peer outlived its request");
    }

    /// An accepted request keeps its connection, also after a passive message came first.
    #[test]
    fn accepted_request_keeps_its_connection() {
        let mut state = new_state();
        state.passive_view.insert(1);
        state.send_neighbor(1, Priority::High, &mut Io::new());
        let io = &mut Io::new();
        let reply = Message::ShuffleReply(ShuffleReply { nodes: vec![] });
        state.handle(InEvent::RecvMessage(1, reply), io);
        let accept = Message::Neighbor(Neighbor {
            priority: Priority::High,
            data: None,
        });
        state.handle(InEvent::RecvMessage(1, accept), io);
        assert!(state.active_view.contains(&1));
        assert!(
            state.wants_connection(&1),
            "dropped the connection of a new neighbor"
        );
    }

    /// A topic wants a neighbor, and a peer it waits on, but not a passive peer.
    #[test]
    fn wants_connection_to_neighbors_and_pending_peers() {
        let mut state = new_state();
        let io = &mut Io::new();
        assert!(!state.wants_connection(&1));
        // A pending join.
        state.handle(InEvent::RequestJoin(1), io);
        assert!(state.wants_connection(&1));
        // A neighbor.
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        assert!(state.wants_connection(&1));
        // A passive peer, and a passive peer with a request out.
        state.passive_view.insert(2);
        assert!(!state.wants_connection(&2));
        state.send_neighbor(2, Priority::High, io);
        assert!(state.wants_connection(&2));
    }

    /// A peer is no longer wanted once it is gone from the views and the requests.
    #[test]
    fn wants_connection_ends_with_the_peer() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), io);
        assert!(state.wants_connection(&1));
        state.handle(InEvent::PeerDisconnected(1), io);
        assert!(!state.wants_connection(&1));
        // A join that the peer answers with a disconnect.
        state.handle(InEvent::RequestJoin(2), io);
        assert!(state.wants_connection(&2));
        state.handle(
            InEvent::RecvMessage(
                2,
                Message::Disconnect(Disconnect {
                    alive: false,
                    _respond: false,
                }),
            ),
            io,
        );
        assert!(!state.wants_connection(&2));
    }

    /// Returns the peers that got a join.
    fn joined(io: &Io) -> Vec<u32> {
        io.iter()
            .filter_map(|event| match event {
                TopicOut::SendMessage(peer, topic::Message::Swarm(Message::Join(_))) => Some(*peer),
                _ => None,
            })
            .collect()
    }

    /// An isolated node without bootstrap peers rejoins through a recent neighbor.
    #[test]
    fn rejoin_tries_a_recent_neighbor() {
        let mut state = new_state();
        state.active_view.insert(1);
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut Io::new());
        state.active_view.remove(&1);
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert_eq!(joined(io), vec![1]);
    }

    /// The recent neighbor of a rejoin is never a bootstrap peer, which gets a join anyway.
    #[test]
    fn rejoin_picks_a_recent_neighbor_that_is_no_bootstrap_peer() {
        // A pick before the filter misses the other neighbor for about half the seeds.
        for seed in 0..16 {
            let mut state = State::new(0, None, Config::default(), StdRng::seed_from_u64(seed));
            state.bootstrap_peers.push_back(1);
            state.active_view.insert(1);
            state.active_view.insert(2);
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut Io::new());
            state.active_view.remove(&1);
            state.active_view.remove(&2);
            let io = &mut Io::new();
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
            assert_eq!(joined(io), vec![1, 2], "seed {seed}");
        }
    }

    /// A neighbor is remembered when it joins, without waiting for a maintenance pass.
    #[test]
    fn recent_neighbors_record_a_new_neighbor_at_once() {
        let mut state = new_state();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), &mut Io::new());
        assert_eq!(state.recent_neighbors, [1]);
    }

    /// A neighbor that failed stays a recent neighbor, and a rejoin tries it.
    #[test]
    fn recent_neighbors_keep_a_failed_neighbor() {
        let mut state = new_state();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), &mut Io::new());
        state.handle(InEvent::PeerDisconnected(1), &mut Io::new());
        assert!(state.active_view.is_empty() && state.passive_view.is_empty());
        assert_eq!(state.recent_neighbors, [1]);

        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert_eq!(joined(io), vec![1]);
    }

    /// A neighbor that left the topic is no recent neighbor anymore.
    #[test]
    fn recent_neighbors_forget_a_neighbor_that_left() {
        let mut state = new_state();
        state.handle(InEvent::RecvMessage(1, Message::Join(None)), &mut Io::new());
        let leave = Message::Disconnect(Disconnect {
            alive: false,
            _respond: false,
        });
        state.handle(InEvent::RecvMessage(1, leave), &mut Io::new());
        assert!(state.recent_neighbors.is_empty());
    }

    /// The recent neighbors keep the latest ones, and drop the oldest beyond the limit.
    #[test]
    fn recent_neighbors_drop_the_oldest() {
        let mut state = new_state();
        let last = MAX_RECENT_NEIGHBORS as u32 + 2;
        for peer in 1..=last {
            state.handle(
                InEvent::RecvMessage(peer, Message::Join(None)),
                &mut Io::new(),
            );
        }
        let expected: Vec<u32> = (3..=last).collect();
        assert_eq!(Vec::from(state.recent_neighbors.clone()), expected);
    }

    /// A node without neighbors and passive peers rejoins through its bootstrap peers.
    #[test]
    fn maintenance_rejoins_when_isolated() {
        let mut state = new_state();
        state.handle(InEvent::RequestJoin(1), &mut Io::new());
        let accept = Message::Neighbor(Neighbor {
            priority: Priority::High,
            data: None,
        });
        state.handle(InEvent::RecvMessage(1, accept), &mut Io::new());
        assert!(state.active_view.contains(&1));

        state.handle(InEvent::PeerDisconnected(1), &mut Io::new());
        assert!(state.active_view.is_empty() && state.passive_view.is_empty());

        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert_eq!(joined(io), vec![1], "no rejoin through the bootstrap peer");
    }

    /// An isolated node rejoins less often the longer it stays alone.
    #[test]
    fn rejoins_back_off() {
        let mut state = new_state();
        state.handle(InEvent::RequestJoin(1), &mut Io::new());
        let mut rejoins = Vec::new();
        for tick in 0..60 {
            let io = &mut Io::new();
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
            assert!(io.iter().any(|event| matches!(
                event,
                TopicOut::ScheduleTimer(delay, topic::Timer::Swarm(Timer::DoMaintenance))
                    if *delay == MAINTENANCE_INTERVAL
            )));
            if !joined(io).is_empty() {
                rejoins.push(tick);
            }
        }
        assert_eq!(rejoins, vec![0, 1, 3, 7, 11, 23, 35, 47, 59]);
    }

    /// Recovery must reset a long isolation backoff before a later failure.
    #[test]
    fn rejoin_backoff_resets_after_recovery() {
        let mut state = new_state();
        state.handle(InEvent::RequestJoin(1), &mut Io::new());
        for _ in 0..60 {
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut Io::new());
        }
        assert_eq!(state.passes_alone, 60);
        state.handle(
            InEvent::RecvMessage(
                1,
                Message::Neighbor(Neighbor {
                    priority: Priority::High,
                    data: None,
                }),
            ),
            &mut Io::new(),
        );
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut Io::new());
        assert_eq!(state.passes_alone, 0);
        state.handle(InEvent::PeerDisconnected(1), &mut Io::new());
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert_eq!(joined(io), vec![1]);
    }

    /// A node below half its active view capacity refills from its passive view.
    #[test]
    fn maintenance_refills_a_short_active_view() {
        let mut state = new_state();
        state.active_view.insert(1);
        for peer in 10..20 {
            state.passive_view.insert(peer);
        }

        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        let requested: Vec<u32> = (10..20).filter(|peer| sent_neighbor(io, *peer)).collect();
        assert_eq!(requested.len(), 1, "expected one neighbor request: {io:?}");
    }

    /// A node with half its active view or more sends nothing.
    ///
    /// One slot short is the normal state. Requests there would only be refused.
    #[test]
    fn maintenance_is_quiet_on_a_healthy_view() {
        let mut state = new_state();
        for peer in 1..=3 {
            state.active_view.insert(peer);
        }
        for peer in 10..20 {
            state.passive_view.insert(peer);
        }

        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert!(
            !io.iter()
                .any(|event| matches!(event, TopicOut::SendMessage(..))),
            "a healthy node sent messages: {io:?}"
        );
    }

    /// The remembered bootstrap contacts stay within their bound, newest first.
    ///
    /// An application can pass every peer it discovers to a join. Before, the
    /// topic kept all of them for good, and an isolated node sent a join to each.
    #[test]
    fn bootstrap_contacts_stay_bounded() {
        let mut state = new_state();
        let max = MAX_BOOTSTRAP_PEERS as u32;
        for peer in 1..=max + 5 {
            state.handle(InEvent::RequestJoin(peer), &mut Io::new());
        }
        assert_eq!(state.bootstrap_peers.len(), MAX_BOOTSTRAP_PEERS);
        assert!(
            !state.bootstrap_peers.contains(&5),
            "the oldest contacts go first"
        );
        // A repeated contact moves to the newest place instead of growing the set.
        state.handle(InEvent::RequestJoin(7), &mut Io::new());
        assert_eq!(state.bootstrap_peers.len(), MAX_BOOTSTRAP_PEERS);
        state.handle(InEvent::RequestJoin(max + 6), &mut Io::new());
        assert!(
            !state.bootstrap_peers.contains(&6),
            "the oldest contact goes"
        );
        assert!(
            state.bootstrap_peers.contains(&7),
            "a repeated contact stays"
        );

        // An isolated node rejoins through every remembered contact.
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        let mut rejoined = joined(io);
        rejoined.sort();
        let mut expected: Vec<u32> = state.bootstrap_peers.iter().copied().collect();
        expected.sort();
        assert_eq!(rejoined, expected);
    }

    /// Returns the peers that `io` sent a `Neighbor`.
    fn neighbors_sent(io: &Io) -> Vec<u32> {
        io.iter()
            .filter_map(|event| match event {
                TopicOut::SendMessage(to, topic::Message::Swarm(Message::Neighbor(_))) => Some(*to),
                _ => None,
            })
            .collect()
    }

    /// Refuses the pending requests as full peers do, including those the refusals start.
    ///
    /// In each round, all replies come before the first `Disconnect`, as replies
    /// of different peers can overtake each other. Returns the peers asked
    /// during the refusals.
    fn refuse_pending(state: &mut State<u32, StdRng>) -> Vec<u32> {
        let mut asked = Vec::new();
        loop {
            // A pending entry for a neighbor is a reply, which is never answered.
            let peers: Vec<u32> = state
                .pending_neighbor_requests
                .keys()
                .filter(|peer| !state.active_view.contains(*peer))
                .copied()
                .collect();
            if peers.is_empty() {
                return asked;
            }
            let io = &mut Io::new();
            for peer in &peers {
                let reply = Message::ShuffleReply(ShuffleReply {
                    nodes: state
                        .passive_view
                        .iter()
                        .map(|id| (*id, None).into())
                        .collect(),
                });
                state.handle(InEvent::RecvMessage(*peer, reply), io);
            }
            for peer in &peers {
                let refusal = Message::Disconnect(Disconnect {
                    alive: true,
                    _respond: false,
                });
                state.handle(InEvent::RecvMessage(*peer, refusal), io);
                state.handle(InEvent::PeerDisconnected(*peer), io);
            }
            asked.extend(neighbors_sent(io));
        }
    }

    /// Returns a short node with the neighbor 1 and the passive peers `passive`.
    fn short_state(passive: std::ops::Range<u32>) -> State<u32, StdRng> {
        let mut state = new_state();
        state.active_view.insert(1);
        for peer in passive {
            state.passive_view.insert(peer);
        }
        state
    }

    /// A node asks each passive peer at most once between two refill passes.
    ///
    /// A peer with a full active view refuses with a `ShuffleReply` and a
    /// `Disconnect`. The `ShuffleReply` starts a refill. If the refill could
    /// pick peers that refused, a node short of neighbors whose passive peers
    /// are all full would ask them in turn without end.
    #[test]
    fn refused_peers_are_asked_again_only_after_maintenance() {
        let mut state = short_state(10..12);
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        let mut asked = neighbors_sent(io);
        asked.extend(refuse_pending(&mut state));
        asked.sort();
        assert_eq!(asked, vec![10, 11], "each passive peer once");

        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert_eq!(neighbors_sent(io).len(), 1, "the next pass asks again");
    }

    /// A refill from a maintenance pass sends only a few requests, whether they are refused or fail.
    #[test]
    fn maintenance_refill_sends_a_few_requests() {
        let mut state = short_state(10..20);
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        let mut asked = neighbors_sent(io);
        // The first request fails with its dial.
        let io = &mut Io::new();
        state.handle(InEvent::PeerDisconnected(asked[0]), io);
        asked.extend(neighbors_sent(io));
        asked.extend(refuse_pending(&mut state));
        assert_eq!(asked.len(), MAX_REQUESTS_PER_REFILL, "asked {asked:?}");
    }

    /// A node with a free slot asks a passive peer on each shuffle reply, even one without new peers.
    ///
    /// In a swarm smaller than the passive view, shuffles soon bring no new
    /// peers.
    #[test]
    fn shuffle_reply_fills_a_free_slot() {
        let mut state = short_state(10..20);
        state.active_view.insert(2);
        state.active_view.insert(3);
        for _ in 0..3 {
            let reply = Message::ShuffleReply(ShuffleReply {
                nodes: (10..20).map(|id| (id, None).into()).collect(),
            });
            let io = &mut Io::new();
            state.handle(InEvent::RecvMessage(1, reply), io);
            assert_eq!(neighbors_sent(io).len(), 1);
            assert!(
                refuse_pending(&mut state).is_empty(),
                "went on after a refusal"
            );
        }
    }

    /// A short node limits a refill that a shuffle reply starts.
    #[test]
    fn shuffle_reply_refill_of_a_short_node_has_a_limit() {
        let mut state = short_state(10..30);
        let reply = Message::ShuffleReply(ShuffleReply {
            nodes: (10..30).map(|id| (id, None).into()).collect(),
        });
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(2, reply), io);
        let mut asked = neighbors_sent(io);
        asked.extend(refuse_pending(&mut state));
        assert_eq!(asked.len(), MAX_REQUESTS_PER_REFILL, "asked {asked:?}");
    }

    /// A node with one neighbor limits the refill that a new peer in a shuffle reply starts.
    ///
    /// This is the state of a node that just joined.
    #[test]
    fn shuffle_reply_with_a_new_peer_starts_a_limited_refill() {
        let mut state = short_state(10..40);
        let reply = Message::ShuffleReply(ShuffleReply {
            nodes: vec![(40, None).into()],
        });
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, reply), io);
        let mut asked = neighbors_sent(io);
        asked.extend(refuse_pending(&mut state));
        assert!(asked.len() <= MAX_REQUESTS_PER_REFILL, "asked {asked:?}");
    }

    /// A refill whose passive peers are all pending keeps its limit, and a recovery goes on.
    ///
    /// The replies of the pending peers can still bring new peers.
    #[test]
    fn refill_keeps_its_limit_while_all_peers_are_pending() {
        for recovery in [false, true] {
            let mut state = short_state(10..11);
            let io = &mut Io::new();
            if recovery {
                state.active_view.insert(2);
                state.handle(InEvent::PeerDisconnected(2), io);
            } else {
                state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
            }
            assert_eq!(neighbors_sent(io), vec![10]);
            let mut asked = neighbors_sent(io);

            // A shuffle starts a second request while the first is pending.
            let reply = Message::ShuffleReply(ShuffleReply {
                nodes: vec![(11, None).into()],
            });
            io.clear();
            state.handle(InEvent::RecvMessage(1, reply), io);
            assert_eq!(neighbors_sent(io), vec![11]);
            asked.extend(neighbors_sent(io));

            // Peer 11 refuses first. Both passive peers are still pending, so
            // the refill finds no peer to ask, but peer 10 can still bring some.
            io.clear();
            state.handle(
                InEvent::RecvMessage(11, Message::ShuffleReply(ShuffleReply { nodes: vec![] })),
                io,
            );
            assert!(neighbors_sent(io).is_empty());
            state.handle(
                InEvent::RecvMessage(
                    11,
                    Message::Disconnect(Disconnect {
                        alive: true,
                        _respond: false,
                    }),
                ),
                io,
            );
            state.handle(InEvent::PeerDisconnected(11), io);
            if recovery {
                state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
                assert!(
                    neighbors_sent(io).is_empty(),
                    "maintenance interrupted recovery"
                );
            }

            let reply = Message::ShuffleReply(ShuffleReply {
                nodes: (20..30).map(|peer| (peer, None).into()).collect(),
            });
            io.clear();
            state.handle(InEvent::RecvMessage(10, reply), io);
            state.handle(
                InEvent::RecvMessage(
                    10,
                    Message::Disconnect(Disconnect {
                        alive: true,
                        _respond: false,
                    }),
                ),
                io,
            );
            state.handle(InEvent::PeerDisconnected(10), io);
            asked.extend(neighbors_sent(io));
            asked.extend(refuse_pending(&mut state));

            let expected = if recovery {
                12
            } else {
                MAX_REQUESTS_PER_REFILL
            };
            assert_eq!(
                asked.len(),
                expected,
                "recovery={recovery}, asked={asked:?}"
            );
            assert!(state.pending_neighbor_requests.is_empty());
            // Once all Disconnects arrived, maintenance may start a new refill.
            io.clear();
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
            assert_eq!(neighbors_sent(io).len(), 1);
        }
    }

    /// Only a shuffle reply with new peers renews a used-up limit.
    #[test]
    fn new_shuffle_contacts_restart_an_exhausted_refill() {
        let mut state = short_state(10..20);
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        let mut asked = neighbors_sent(io);
        for request in 0..MAX_REQUESTS_PER_REFILL {
            let peer = *state.pending_neighbor_requests.keys().next().unwrap();
            // The last refusal brings new peers, but does not renew the limit.
            let nodes = if request + 1 == MAX_REQUESTS_PER_REFILL {
                (20..30).map(|peer| (peer, None).into()).collect()
            } else {
                vec![]
            };
            io.clear();
            state.handle(
                InEvent::RecvMessage(peer, Message::ShuffleReply(ShuffleReply { nodes })),
                io,
            );
            state.handle(
                InEvent::RecvMessage(
                    peer,
                    Message::Disconnect(Disconnect {
                        alive: true,
                        _respond: false,
                    }),
                ),
                io,
            );
            state.handle(InEvent::PeerDisconnected(peer), io);
            asked.extend(neighbors_sent(io));
        }
        assert_eq!(asked.len(), MAX_REQUESTS_PER_REFILL);
        assert!(state.pending_neighbor_requests.is_empty());

        // Known peers do not renew the limit. New peers do, without waiting
        // for maintenance.
        for (contacts, expected) in [(20..30, 0), (30..40, MAX_REQUESTS_PER_REFILL), (30..40, 0)] {
            let reply = Message::ShuffleReply(ShuffleReply {
                nodes: contacts.map(|peer| (peer, None).into()).collect(),
            });
            io.clear();
            state.handle(InEvent::RecvMessage(1, reply), io);
            let mut asked = neighbors_sent(io);
            asked.extend(refuse_pending(&mut state));
            assert_eq!(asked.len(), expected, "asked={asked:?}");
        }
    }

    /// A node that loses a neighbor asks passive peers until one accepts, as in the paper.
    ///
    /// The failure may have made room, also at peers that refused before. A
    /// maintenance pass during the refill does not limit it.
    #[test]
    fn refill_after_a_neighbor_left_has_no_limit() {
        let mut state = short_state(10..20);
        state.active_view.insert(2);
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut Io::new());
        refuse_pending(&mut state);

        let io = &mut Io::new();
        state.handle(InEvent::PeerDisconnected(2), io);
        let mut asked = neighbors_sent(io);
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        asked.extend(neighbors_sent(io));
        asked.extend(refuse_pending(&mut state));
        asked.sort();
        assert_eq!(asked, (10..20).collect::<Vec<_>>());
    }

    /// A node that stays short refills less often, and starts over once it gains a neighbor.
    #[test]
    fn refills_back_off() {
        let mut state = short_state(10..40);
        let mut refills = Vec::new();
        for tick in 0..60 {
            let io = &mut Io::new();
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
            refuse_pending(&mut state);
            if !neighbors_sent(io).is_empty() {
                refills.push(tick);
            }
        }
        assert_eq!(refills, vec![0, 1, 3, 7, 11, 23, 35, 47, 59]);

        let join = Message::Join(None);
        state.handle(InEvent::RecvMessage(2, join), &mut Io::new());
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert!(!neighbors_sent(io).is_empty(), "the backoff went on");
    }

    /// The backoff pauses during a recovery, so that the recovery costs no refill pass.
    #[test]
    fn backoff_waits_during_a_recovery() {
        let mut state = short_state(10..40);
        state.active_view.insert(2);
        for _ in 0..3 {
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut Io::new());
            refuse_pending(&mut state);
        }
        // The recovery still waits for a reply in the 4th pass, which is due.
        state.handle(InEvent::PeerDisconnected(2), &mut Io::new());
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut Io::new());
        refuse_pending(&mut state);

        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert!(!neighbors_sent(io).is_empty(), "the due pass got lost");
    }

    /// A node that lost its last neighbor asks a peer whose refusal came after the loss.
    ///
    /// Its requests have high priority, which no peer refuses. If it skipped the
    /// peer, it would never rejoin either, as its passive view is not empty.
    #[test]
    fn node_without_neighbors_asks_a_peer_that_refused() {
        let mut state = short_state(10..11);
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), &mut Io::new());
        state.handle(InEvent::PeerDisconnected(1), &mut Io::new());
        refuse_pending(&mut state);
        assert!(state.active_view.is_empty() && state.refused.contains(&10));

        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert_eq!(neighbors_sent(io), vec![10]);
    }

    /// A recovery goes on when the node gains a neighbor but is still short.
    #[test]
    fn recovery_survives_a_new_neighbor() {
        let mut state = short_state(10..20);
        state.active_view.insert(2);
        let io = &mut Io::new();
        state.handle(InEvent::PeerDisconnected(2), io);
        let mut asked = neighbors_sent(io);
        state.handle(
            InEvent::RecvMessage(30, Message::Join(None)),
            &mut Io::new(),
        );
        assert!(state.is_short());
        asked.extend(refuse_pending(&mut state));
        asked.sort();
        assert_eq!(asked, (10..20).collect::<Vec<_>>());
    }

    /// A node with no neighbors asks until a peer accepts, also when its requests time out.
    ///
    /// It asks with high priority, which no peer refuses, so there is nothing to limit.
    #[test]
    fn node_without_neighbors_has_no_limit() {
        let mut state = new_state();
        for peer in 10..20 {
            state.passive_view.insert(peer);
        }
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        let mut asked = neighbors_sent(io);
        while let Some((peer, id)) = state
            .pending_neighbor_requests
            .iter()
            .next()
            .map(|(peer, id)| (*peer, *id))
        {
            let io = &mut Io::new();
            let timer = Timer::PendingNeighborRequest(peer, id);
            state.handle(InEvent::TimerExpired(timer), io);
            asked.extend(neighbors_sent(io));
        }
        assert_eq!(asked.len(), 10, "asked {asked:?}");
    }

    /// A node with half its active view or more stops at a refusal.
    ///
    /// One slot short is the normal state, and the next passive peer is
    /// usually full too.
    #[test]
    fn healthy_node_stops_at_a_refusal() {
        let mut state = new_state();
        for peer in 1..=3 {
            state.active_view.insert(peer);
        }
        for peer in 10..13 {
            state.passive_view.insert(peer);
        }
        state.pending_neighbor_requests.insert(10, 0);
        let io = &mut Io::new();
        let reply = Message::ShuffleReply(ShuffleReply {
            nodes: (10..13).map(|id| (id, None).into()).collect(),
        });
        let refusal = Message::Disconnect(Disconnect {
            alive: true,
            _respond: false,
        });
        state.handle(InEvent::RecvMessage(10, reply), io);
        state.handle(InEvent::RecvMessage(10, refusal), io);
        let requested: Vec<u32> = (11..13).filter(|peer| sent_neighbor(io, *peer)).collect();
        assert!(requested.is_empty(), "asked {requested:?} after a refusal");
    }

    /// The first shuffle comes soon after a join, and the interval grows to the configured one.
    #[test]
    fn shuffle_interval_backs_off_to_the_configured_one() {
        let mut state = new_state();
        let mut delays = Vec::new();
        let mut handle = |event: InEvent<u32>| {
            let mut io = Io::new();
            state.handle(event, &mut io);
            delays.extend(io.into_iter().filter_map(|event| match event {
                TopicOut::ScheduleTimer(delay, topic::Timer::Swarm(Timer::DoShuffle)) => {
                    Some(delay)
                }
                _ => None,
            }));
        };
        handle(InEvent::RequestJoin(1));
        for _ in 0..7 {
            handle(InEvent::TimerExpired(Timer::DoShuffle));
        }

        let nominal = [1, 2, 4, 8, 16, 32, 60, 60].map(Duration::from_secs);
        assert_eq!(delays.len(), nominal.len());
        for (delay, nominal) in delays.iter().zip(nominal) {
            assert!(
                *delay >= nominal.mul_f64(0.75) && *delay <= nominal.mul_f64(1.25),
                "delay {delay:?} is not within jitter of {nominal:?}, all delays {delays:?}"
            );
        }
        assert!(
            delays[6] != delays[7],
            "the delays should vary, got {delays:?}"
        );
    }

    /// How the joins of one kind of mesh ended, over all the seeds. The joins that did not end
    /// are in `endless` only.
    #[derive(Default)]
    struct JoinCount {
        /// The joins that left no counted member holding the joiner.
        lost: u64,
        /// The joins that still sent messages after [`MAX_JOIN_MESSAGES`].
        endless: u64,
        /// The most messages that one join sent.
        worst_messages: usize,
        /// The `Disconnect` messages that the joins sent. A node that makes room for a new link
        /// sends one, so this counts the evictions.
        disconnects: u64,
    }

    /// The messages after which [`deliver_join`] takes a join as one that does not end.
    const MAX_JOIN_MESSAGES: usize = 5_000;

    /// What [`deliver_join`] delivered.
    #[derive(Default)]
    struct Delivered {
        messages: usize,
        /// The `Disconnect` messages among them.
        disconnects: usize,
    }

    /// The messages on their way and the timers that wait, each with the time at which it is due.
    #[derive(Default)]
    struct Wire {
        /// Every message takes the same time, so the order of sending is the order of arrival.
        messages: VecDeque<(Duration, u32, u32, Message<u32>)>,
        timers: Vec<(Duration, u32, Timer<u32>)>,
    }

    impl Wire {
        /// Takes what `node` did at the time `now`. The periodic timers stay out, so that the
        /// exchange of one join can end.
        fn take(&mut self, now: Duration, node: u32, io: &mut Io) {
            const LATENCY: Duration = Duration::from_millis(50);
            for event in io.drain(..) {
                match event {
                    TopicOut::SendMessage(to, topic::Message::Swarm(message)) => {
                        self.messages.push_back((now + LATENCY, node, to, message));
                    }
                    TopicOut::ScheduleTimer(after, topic::Timer::Swarm(timer))
                        if !matches!(timer, Timer::DoShuffle | Timer::DoMaintenance) =>
                    {
                        self.timers.push((now + after, node, timer));
                    }
                    _ => {}
                }
            }
        }
    }

    /// Carries every message that `io` holds from `from`, and every one that they cause, and fires
    /// the timers of the requests when they are due. A peer that no state answers for (an id above
    /// the last state) takes its message and says nothing.
    fn deliver_join(states: &mut [State<u32, StdRng>], from: u32, io: &mut Io) -> Delivered {
        let mut wire = Wire::default();
        let mut delivered = Delivered::default();
        wire.take(Duration::ZERO, from, io);
        while delivered.messages <= MAX_JOIN_MESSAGES {
            let timer = (0..wire.timers.len()).min_by_key(|index| wire.timers[*index].0);
            let arrival = wire.messages.front().map(|message| message.0);
            match timer {
                Some(index) if arrival.is_none_or(|arrival| wire.timers[index].0 < arrival) => {
                    let (now, node, timer) = wire.timers.remove(index);
                    states[node as usize].handle(InEvent::TimerExpired(timer), io);
                    wire.take(now, node, io);
                }
                _ => {
                    let Some((now, sender, to, message)) = wire.messages.pop_front() else {
                        break;
                    };
                    delivered.messages += 1;
                    delivered.disconnects += usize::from(matches!(message, Message::Disconnect(_)));
                    if let Some(state) = states.get_mut(to as usize) {
                        state.handle(InEvent::RecvMessage(sender, message), io);
                        wire.take(now, to, io);
                    }
                }
            }
        }
        delivered
    }

    /// How the views of a mesh are made before the joiner asks.
    #[derive(Debug, Clone, Copy)]
    enum Mesh {
        /// Every view is set by hand: the contact node (0) holds all the members, and each member
        /// holds the other members and the contact node. A view has room for at least as many
        /// peers as there are members.
        Clique,
        /// The views come from the protocol: each member sends a `Join` to the contact node in
        /// turn, so the capacity of the views and its evictions apply.
        Built,
    }

    /// A joiner (`members + 1`) asks the contact node (0) of a mesh of `members` members
    /// (`1..=members`). With `uncounted_contact`, the node 0 is a member and not the rendezvous:
    /// it also holds an uncounted peer (100) that no state answers for, as a member holds the
    /// rendezvous. Each state is seeded with `seed * 64 + id`.
    ///
    /// The uncounted peer answers nothing here. A real one, the rendezvous, passes a walk on, so
    /// the count of lost joins of that case is an upper bound and not a rate of the product.
    fn count_lost_joins(members: u32, mesh: Mesh, uncounted_contact: bool) -> JoinCount {
        const UNCOUNTED: u32 = 100;
        const SEEDS: u64 = 10_000;
        let joiner = members + 1;
        let config = match mesh {
            Mesh::Clique => Config {
                active_view_capacity: Config::default().active_view_capacity.max(members as usize),
                ..Config::default()
            },
            Mesh::Built => Config::default(),
        };
        let mut count = JoinCount::default();
        for seed in 0..SEEDS {
            let mut states: Vec<State<u32, StdRng>> = (0..=joiner)
                .map(|id| {
                    let rng = StdRng::seed_from_u64(seed * 64 + u64::from(id));
                    State::new(id, None, config.clone(), rng)
                })
                .collect();
            let mut io = Io::new();
            match mesh {
                Mesh::Clique => {
                    for id in 0..=members {
                        for peer in (0..=members).filter(|peer| *peer != id) {
                            states[id as usize].active_view.insert(peer);
                        }
                    }
                }
                Mesh::Built => {
                    for member in 1..=members {
                        states[member as usize].handle(InEvent::RequestJoin(0), &mut io);
                        let _ = deliver_join(&mut states, member, &mut io);
                    }
                }
            }
            if uncounted_contact {
                states[0].active_view.insert(UNCOUNTED);
                states[0].uncounted.insert(UNCOUNTED);
            }
            states[joiner as usize].handle(InEvent::RequestJoin(0), &mut io);
            let delivered = deliver_join(&mut states, joiner, &mut io);
            if delivered.messages > MAX_JOIN_MESSAGES {
                count.endless += 1;
                continue;
            }
            count.worst_messages = count.worst_messages.max(delivered.messages);
            count.disconnects += delivered.disconnects as u64;
            let adopted =
                (1..=members).any(|member| states[member as usize].active_view.contains(&joiner));
            if !adopted {
                count.lost += 1;
            }
        }
        count
    }

    /// The bounds of the joins of one mesh: the number of members, the most messages of one join,
    /// the `Disconnect` messages of all the joins, and the joins that do not end.
    ///
    /// The messages and the `Disconnect` messages are bounded by what the commit before the rule
    /// of the contact node gave on the same seeds. The joins that do not end are the exact count.
    /// They are all in the hand-set clique of 8 members, where every view is full, a state that
    /// the protocol did not build in the other mesh. In the first such join (seed 54) the members
    /// exchange `Neighbor` with low priority (2467 of 5001 messages), `Disconnect` and
    /// `ShuffleReply` (1237 each) among each other; the joiner takes part in 17.
    type Bounds = (u32, usize, u64, u64);

    const CLIQUE: [Bounds; 4] = [
        (2, 22, 0, 0),
        (3, 31, 0, 0),
        (5, 77, 45_061, 0),
        (8, 140, 75_517, 26),
    ];
    const BUILT: [Bounds; 4] = [
        (2, 22, 0, 0),
        (3, 31, 0, 0),
        (5, 80, 21_944, 0),
        (8, 106, 59_933, 0),
    ];

    fn assert_joins(count: &JoinCount, cell: &str, worst: usize, endless: u64) {
        assert_eq!(count.lost, 0, "{cell}: lost joins");
        assert!(
            count.worst_messages <= worst,
            "{cell}: one join sent {} messages, the bound is {worst}",
            count.worst_messages
        );
        assert_eq!(count.endless, endless, "{cell}: joins that did not end");
    }

    /// A walk that ends at the contact node adopts nobody: the contact holds the joiner already.
    /// In a small mesh every walk of the full length can end there. The commit before the rule of
    /// the contact node loses 208 of 10 000 joins in the clique of 3 members and 204 in the built
    /// mesh of 3.
    #[test]
    fn a_joiner_that_asks_a_contact_node_gets_a_member_neighbor() {
        for (mesh, bounds) in [(Mesh::Clique, CLIQUE), (Mesh::Built, BUILT)] {
            for (members, worst, disconnects, endless) in bounds {
                let count = count_lost_joins(members, mesh, false);
                let cell = format!("{mesh:?} mesh of {members} members");
                assert_joins(&count, &cell, worst, endless);
                assert!(
                    count.disconnects <= disconnects,
                    "{cell}: {} disconnects, the bound is {disconnects}",
                    count.disconnects
                );
            }
        }
    }

    /// A member that is the contact node holds the rendezvous too, an uncounted peer that is no
    /// member. The walk that ends at it adopts nobody, so the introduction must go to a counted
    /// peer.
    #[test]
    fn a_contact_node_that_holds_an_uncounted_peer_introduces_the_joiner_to_a_member() {
        for (mesh, bounds) in [(Mesh::Clique, CLIQUE), (Mesh::Built, BUILT)] {
            for (members, worst, _, endless) in bounds {
                let count = count_lost_joins(members, mesh, true);
                let cell = format!("{mesh:?} mesh of {members} members and an uncounted peer");
                // 1 join more than without the uncounted peer does not end in the clique of 8.
                let endless = endless + u64::from(endless > 0);
                assert_joins(&count, &cell, worst, endless);
            }
        }
    }

    /// A shuffle whose walk ends at the receiver, from `origin`, with the peers `nodes`.
    fn shuffle_of(origin: u32, nodes: &[u32]) -> Message<u32> {
        Message::Shuffle(Shuffle {
            origin,
            nodes: nodes.iter().map(|id| (*id, None).into()).collect(),
            ttl: Ttl(0),
        })
    }

    fn shuffle_reply_of(nodes: &[u32]) -> Message<u32> {
        Message::ShuffleReply(ShuffleReply {
            nodes: nodes.iter().map(|id| (*id, None).into()).collect(),
        })
    }

    /// The peers that `io` holds a `Neighbor` for, with the priorities.
    fn asks(io: &Io) -> Vec<(u32, Priority)> {
        io.iter()
            .filter_map(|event| match event {
                TopicOut::SendMessage(to, topic::Message::Swarm(Message::Neighbor(neighbor))) => {
                    Some((*to, neighbor.priority.clone()))
                }
                _ => None,
            })
            .collect()
    }

    #[test]
    fn a_lone_node_asks_the_peer_of_a_shuffle_at_once() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_of(1, &[5])), io);

        assert_eq!(asks(io), vec![(5, Priority::High)], "{io:?}");
    }

    #[test]
    fn a_lone_node_asks_the_peer_of_a_shuffle_reply_at_once() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[5])), io);

        assert_eq!(asks(io), vec![(5, Priority::High)], "{io:?}");
    }

    #[test]
    fn a_lone_node_asks_the_joiner_of_a_forward_join_at_once() {
        let mut state = new_state();
        let io = &mut Io::new();
        let walk = Message::ForwardJoin(ForwardJoin {
            peer: (5, None).into(),
            ttl: Ttl(6),
        });
        state.handle(InEvent::RecvMessage(1, walk), io);

        assert_eq!(asks(io), vec![(5, Priority::High)], "{io:?}");
    }

    /// A node whose only link is an uncounted peer has no neighbor, however long it was so.
    #[test]
    fn a_node_with_only_an_uncounted_peer_asks_the_peer_of_a_shuffle_at_once() {
        let mut state = state_with_uncounted(5, 1, &[9]);
        let io = &mut Io::new();
        state.active_view.insert(9);
        for _ in 0..13 {
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        }
        io.clear();
        state.handle(InEvent::RecvMessage(9, shuffle_of(9, &[5])), io);

        assert_eq!(asks(io), vec![(5, Priority::High)], "{io:?}");
    }

    /// The maintenance pass recovers a node whose only link is an uncounted peer, in every pass.
    #[test]
    fn the_pass_recovers_a_node_with_only_an_uncounted_peer() {
        let mut state = state_with_uncounted(5, 1, &[9]);
        let io = &mut Io::new();
        state.active_view.insert(9);
        for _ in 0..13 {
            state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        }
        state.passive_view.insert(5);
        io.clear();
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);

        assert_eq!(asks(io), vec![(5, Priority::High)], "{io:?}");
    }

    /// An unanswered request of the application ends at its timer, and a node with no neighbor
    /// then asks a passive peer.
    #[test]
    fn the_end_of_an_unanswered_application_request_asks_a_passive_peer() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RequestNeighbor(10), io);
        let timer = request_timer(io, 10);
        state.passive_view.insert(11);
        io.clear();
        state.handle(InEvent::TimerExpired(timer), io);

        assert_eq!(asks(io), vec![(11, Priority::High)], "{io:?}");
    }

    #[test]
    fn a_high_priority_request_after_a_refused_low_one_is_answered() {
        let mut state = full_peer(2, 1);
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(5, neighbor_request(Priority::Low)), io);
        assert!(asks(io).is_empty(), "the premise: refused. {io:?}");
        io.clear();
        state.handle(
            InEvent::RecvMessage(5, neighbor_request(Priority::High)),
            io,
        );

        assert_eq!(asks(io), vec![(5, Priority::High)], "{io:?}");
    }

    /// A peer that a random eviction removed has maybe no neighbor left, and asks again at once.
    /// It gets an answer, else the link is up on one side only.
    #[test]
    fn a_peer_that_a_random_eviction_removed_gets_an_answer_to_its_next_request() {
        let mut state = node(0, 1, &[]);
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(5, neighbor_request(Priority::Low)), io);
        state.handle(
            InEvent::RecvMessage(6, neighbor_request(Priority::High)),
            io,
        );
        assert!(!state.active_view.contains(&5), "the premise: evicted");
        io.clear();
        state.handle(
            InEvent::RecvMessage(5, neighbor_request(Priority::High)),
            io,
        );

        assert_eq!(asks(io), vec![(5, Priority::High)], "{io:?}");
    }

    /// Each ask with high priority makes a full peer drop a link, and 1 link is enough: a node
    /// with no neighbor asks 1 peer of a batch.
    #[test]
    fn a_lone_node_that_learns_a_batch_of_peers_asks_one_of_them() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[10, 11, 12])), io);

        assert_eq!(asks(io).len(), 1, "{io:?}");
    }

    #[test]
    fn a_lone_node_with_an_ask_in_flight_asks_no_second_peer() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[10])), io);
        io.clear();
        for peer in 11..20 {
            state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[peer])), io);
        }

        assert!(asks(io).is_empty(), "{io:?}");
    }

    /// The timer that `io` holds for the request to `peer`.
    fn request_timer(io: &Io, peer: u32) -> Timer<u32> {
        io.iter()
            .find_map(|event| match event {
                TopicOut::ScheduleTimer(
                    _,
                    topic::Timer::Swarm(timer @ Timer::PendingNeighborRequest(to, _)),
                ) if *to == peer => Some(timer.clone()),
                _ => None,
            })
            .expect("the request has a timer")
    }

    /// A lone node that asked 1 of the peers 10 and 11. Returns the peer that it asked, the other
    /// one, and the timer of the ask.
    fn lone_node_with_an_ask(state: &mut State<u32, StdRng>) -> (u32, u32, Timer<u32>) {
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[10, 11])), io);
        let asked = asks(io).first().expect("an ask").0;
        (asked, 21 - asked, request_timer(io, asked))
    }

    #[test]
    fn a_refused_high_ask_is_followed_by_the_next_peer_at_its_timer() {
        let mut state = new_state();
        let (asked, other, _) = lone_node_with_an_ask(&mut state);
        let timer = Timer::HighAskWaited(asked, 0);
        let io = &mut Io::new();
        let refusal = Message::Disconnect(Disconnect {
            alive: true,
            _respond: false,
        });
        state.handle(InEvent::RecvMessage(asked, refusal), io);
        state.handle(InEvent::TimerExpired(timer), io);

        assert_eq!(asks(io), vec![(other, Priority::High)], "{io:?}");
    }

    #[test]
    fn an_unanswered_high_ask_is_followed_by_the_next_peer_at_its_timer() {
        let mut state = new_state();
        let (_, other, timer) = lone_node_with_an_ask(&mut state);
        let io = &mut Io::new();
        state.handle(InEvent::TimerExpired(timer), io);

        assert_eq!(asks(io), vec![(other, Priority::High)], "{io:?}");
    }

    #[test]
    fn a_high_ask_whose_connection_closes_is_followed_at_once() {
        let mut state = new_state();
        let (asked, other, _) = lone_node_with_an_ask(&mut state);
        let io = &mut Io::new();
        state.handle(InEvent::PeerDisconnected(asked), io);

        assert_eq!(asks(io), vec![(other, Priority::High)], "{io:?}");
    }

    /// The application leaves the peer that the node asked: the node asks the next one, at the
    /// latest at the timer of the ask.
    #[test]
    fn a_high_ask_of_a_left_peer_is_followed_at_its_timer() {
        let mut state = new_state();
        let (asked, other, timer) = lone_node_with_an_ask(&mut state);
        let io = &mut Io::new();
        state.handle(InEvent::Leave(vec![asked]), io);
        state.handle(InEvent::TimerExpired(timer), io);

        assert_eq!(asks(io), vec![(other, Priority::High)], "{io:?}");
    }

    /// The refill with no limit of a node with no neighbor ends when no peer is left to ask.
    #[test]
    fn the_recovery_of_a_lone_node_ends_when_no_peer_is_left() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.passive_view.insert(10);
        state.handle(InEvent::TimerExpired(Timer::DoMaintenance), io);
        assert_eq!(state.refill, RefillLimit::Recovery, "the premise");
        let timer = request_timer(io, 10);
        state.handle(InEvent::TimerExpired(timer), io);

        assert_eq!(state.refill, RefillLimit::Automatic);
        assert!(state.pending_neighbor_requests.is_empty());
    }

    /// A request with low priority that still waits does not hold back the ask of a node that
    /// lost its last neighbor.
    #[test]
    fn a_low_request_in_flight_does_not_hold_back_the_high_one() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.active_view.insert(1);
        state.handle(InEvent::RequestNeighbor(10), io);
        state.passive_view.insert(11);
        io.clear();
        state.handle(InEvent::PeerDisconnected(1), io);

        assert_eq!(asks(io), vec![(11, Priority::High)], "{io:?}");
    }

    #[test]
    fn a_node_with_a_neighbor_asks_nobody_because_of_a_shuffle_that_it_takes_in() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.active_view.insert(1);
        state.handle(InEvent::RecvMessage(1, shuffle_of(2, &[5])), io);

        assert!(asks(io).is_empty(), "{io:?}");
    }

    /// The application leaves a peer that the node asked and that has not answered yet, on a slow
    /// dial. The answer comes after the timer of the request: it does not end the leave.
    #[test]
    fn a_late_answer_of_a_left_peer_does_not_end_the_leave() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[5])), io);
        let timer = io
            .iter()
            .find_map(|event| match event {
                TopicOut::ScheduleTimer(
                    _,
                    topic::Timer::Swarm(timer @ Timer::PendingNeighborRequest(5, _)),
                ) => Some(timer.clone()),
                _ => None,
            })
            .expect("the request has a timer");
        state.handle(InEvent::Leave(vec![5]), io);
        state.handle(InEvent::TimerExpired(timer), io);
        io.clear();
        state.handle(
            InEvent::RecvMessage(5, neighbor_request(Priority::High)),
            io,
        );

        assert!(!state.active_view.contains(&5), "{io:?}");
    }
    /// The list of left peers holds as many peers as the passive view.
    #[test]
    fn a_left_peer_that_the_list_drops_keeps_no_request() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[5])), io);
        state.handle(InEvent::Leave(vec![5]), io);
        let more = u32::try_from(state.config.passive_view_capacity).unwrap();
        state.handle(InEvent::Leave((100..100 + more).collect()), io);
        assert!(!state.left.contains(&5), "the premise: dropped");

        assert!(!state.wants_connection(&5));
        io.clear();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[6])), io);
        assert_eq!(asks(io), vec![(6, Priority::High)], "{io:?}");
    }
    /// A lone node asks 5 and leaves it, and the timer of the request fires. Returns the timers
    /// that this schedules.
    fn leave_with_a_request_that_ran_out(state: &mut State<u32, StdRng>) -> Vec<Timer<u32>> {
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[5])), io);
        let timer = request_timer(io, 5);
        state.handle(InEvent::Leave(vec![5]), io);
        io.clear();
        state.handle(InEvent::TimerExpired(timer), io);
        io.iter()
            .filter_map(|event| match event {
                TopicOut::ScheduleTimer(_, topic::Timer::Swarm(timer)) => Some(timer.clone()),
                _ => None,
            })
            .collect()
    }

    /// The request of a left peer ends also when no answer and no `PeerDisconnected` comes, as
    /// after a dial that the net layer dropped.
    #[test]
    fn the_request_of_a_left_peer_ends_in_the_end() {
        let mut state = new_state();
        let io = &mut Io::new();
        for timer in leave_with_a_request_that_ran_out(&mut state) {
            state.handle(InEvent::TimerExpired(timer), io);
        }

        assert!(!state.wants_connection(&5));
        assert!(state.left.contains(&5), "the leave stays");
    }

    #[test]
    fn a_high_priority_request_of_a_left_peer_gets_in_after_the_limit() {
        let mut state = new_state();
        let io = &mut Io::new();
        for timer in leave_with_a_request_that_ran_out(&mut state) {
            state.handle(InEvent::TimerExpired(timer), io);
        }
        io.clear();
        state.handle(
            InEvent::RecvMessage(5, neighbor_request(Priority::High)),
            io,
        );

        assert!(state.active_view.contains(&5), "{io:?}");
    }
    /// A node joins 5 and leaves it before the answer. Returns the timers of the leave.
    fn leave_with_a_join_in_flight(state: &mut State<u32, StdRng>) -> Vec<Timer<u32>> {
        let io = &mut Io::new();
        state.handle(InEvent::RequestJoin(5), io);
        io.clear();
        state.handle(InEvent::Leave(vec![5]), io);
        io.iter()
            .filter_map(|event| match event {
                TopicOut::ScheduleTimer(_, topic::Timer::Swarm(timer)) => Some(timer.clone()),
                _ => None,
            })
            .collect()
    }

    fn sent_disconnect(io: &Io, peer: u32) -> bool {
        io.iter().any(|event| {
            matches!(
                event,
                TopicOut::SendMessage(to, topic::Message::Swarm(Message::Disconnect(_)))
                    if *to == peer
            )
        })
    }

    fn recv_high_request_of_5(state: &mut State<u32, StdRng>) -> Io {
        let mut io = Io::new();
        let message = neighbor_request(Priority::High);
        state.handle(InEvent::RecvMessage(5, message), &mut io);
        io
    }

    /// The peer answers a `Join` with high priority, which also a request of a lone peer has.
    #[test]
    fn a_late_answer_to_a_join_does_not_end_a_leave() {
        let mut state = new_state();
        leave_with_a_join_in_flight(&mut state);
        let io = recv_high_request_of_5(&mut state);

        assert!(!state.active_view.contains(&5), "{io:?}");
        assert!(sent_disconnect(&io, 5), "{io:?}");
        assert!(!state.wants_connection(&5));
    }

    /// The answer took the mark of the `Join`, so the next request is one of the peer.
    #[test]
    fn a_left_peer_gets_in_with_a_request_after_its_late_answer() {
        let mut state = new_state();
        leave_with_a_join_in_flight(&mut state);
        recv_high_request_of_5(&mut state);
        let io = recv_high_request_of_5(&mut state);

        assert!(state.active_view.contains(&5), "{io:?}");
    }

    #[test]
    fn the_join_of_a_left_peer_is_forgotten_in_the_end() {
        let mut state = new_state();
        for timer in leave_with_a_join_in_flight(&mut state) {
            state.handle(InEvent::TimerExpired(timer), &mut Io::new());
        }
        assert!(!state.wants_connection(&5));
        let io = recv_high_request_of_5(&mut state);

        assert!(state.active_view.contains(&5), "{io:?}");
    }

    #[test]
    fn a_rejoin_after_a_leave_with_a_join_in_flight_gets_in() {
        let mut state = new_state();
        leave_with_a_join_in_flight(&mut state);
        state.handle(InEvent::RequestJoin(5), &mut Io::new());
        let io = recv_high_request_of_5(&mut state);

        assert!(state.active_view.contains(&5), "{io:?}");
    }

    /// The list of left peers bounds the marks.
    #[test]
    fn a_left_peer_that_the_list_drops_keeps_no_join() {
        let mut state = new_state();
        leave_with_a_join_in_flight(&mut state);
        let more = u32::try_from(state.config.passive_view_capacity).unwrap();
        state.handle(InEvent::Leave((100..100 + more).collect()), &mut Io::new());

        assert!(!state.wants_connection(&5));
    }

    /// A peer that was evicted can ask with low priority, and the node can have room again.
    #[test]
    fn an_evicted_peer_with_a_free_slot_gets_an_answer_to_a_low_request() {
        let mut state = node(0, 1, &[]);
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(5, neighbor_request(Priority::Low)), io);
        state.handle(
            InEvent::RecvMessage(6, neighbor_request(Priority::High)),
            io,
        );
        assert!(!state.active_view.contains(&5), "the premise: evicted");
        state.handle(InEvent::PeerDisconnected(6), io);
        io.clear();
        state.handle(InEvent::RecvMessage(5, neighbor_request(Priority::Low)), io);

        assert!(state.active_view.contains(&5), "{io:?}");
        assert_eq!(asks(io), vec![(5, Priority::Low)], "{io:?}");
    }
    /// The timer of 1 s that `io` holds.
    fn timer_of_1_s(io: &Io) -> Timer<u32> {
        io.iter()
            .find_map(|event| match event {
                TopicOut::ScheduleTimer(after, topic::Timer::Swarm(timer))
                    if *after == Duration::from_secs(1) =>
                {
                    Some(timer.clone())
                }
                _ => None,
            })
            .expect("a timer of 1 s")
    }

    /// A dial to a peer that is gone can hang: the ask holds back the next one for 1 s only.
    #[test]
    fn a_silent_high_ask_holds_back_the_next_one_for_1_s() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[10, 11])), io);
        let first = asks(io).first().expect("an ask").0;
        let timer = timer_of_1_s(io);
        io.clear();
        state.handle(InEvent::TimerExpired(timer), io);

        assert_eq!(asks(io), vec![(21 - first, Priority::High)], "{io:?}");
        io.clear();
        state.handle(
            InEvent::RecvMessage(first, neighbor_request(Priority::High)),
            io,
        );
        assert!(state.active_view.contains(&first), "{io:?}");
        assert!(asks(io).is_empty(), "the first ask is still valid: {io:?}");
    }

    #[test]
    fn an_answer_to_a_high_ask_ends_the_row() {
        let mut state = new_state();
        let io = &mut Io::new();
        state.handle(InEvent::RecvMessage(1, shuffle_reply_of(&[10, 11])), io);
        let first = asks(io).first().expect("an ask").0;
        let timer = timer_of_1_s(io);
        state.handle(
            InEvent::RecvMessage(first, neighbor_request(Priority::High)),
            io,
        );
        io.clear();
        state.handle(InEvent::TimerExpired(timer), io);

        assert!(asks(io).is_empty(), "{io:?}");
    }
}

/// Tests of single nodes and of small meshes with every message delivered by hand.
#[cfg(test)]
mod delivery_tests {
    use std::collections::VecDeque;

    use rand::{rngs::ChaCha12Rng, SeedableRng};

    use super::*;
    use crate::proto::topic;

    type Io = VecDeque<topic::tests::OutEvent<u64>>;
    type TestState = State<u64, ChaCha12Rng>;

    fn state(me: u64, seed: u64) -> TestState {
        State::new(
            me,
            None,
            Config::default(),
            ChaCha12Rng::seed_from_u64(seed),
        )
    }

    fn with_active(me: u64, peers: &[u64]) -> TestState {
        let mut state = state(me, me);
        for peer in peers {
            state.active_view.insert(*peer);
        }
        state
    }

    fn recv(state: &mut TestState, from: u64, message: Message<u64>, io: &mut Io) {
        state.handle(InEvent::RecvMessage(from, message), io);
    }

    fn sent(io: &Io) -> Vec<(u64, Message<u64>)> {
        io.iter()
            .filter_map(|event| match event {
                topic::tests::OutEvent::SendMessage(to, topic::Message::Swarm(message)) => {
                    Some((*to, message.clone()))
                }
                _ => None,
            })
            .collect()
    }

    /// Delivers in order each message that `from` sent and each answer to it. Node `i` is at
    /// index `i`. No timer fires.
    fn deliver_all(states: &mut [TestState], from: u64, io: &mut Io) {
        let mut queue: VecDeque<(u64, u64, Message<u64>)> =
            sent(io).into_iter().map(|(to, m)| (from, to, m)).collect();
        io.clear();
        for _ in 0..1000 {
            let Some((from, to, message)) = queue.pop_front() else {
                return;
            };
            recv(&mut states[to as usize], from, message, io);
            queue.extend(sent(io).into_iter().map(|(next, m)| (to, next, m)));
            io.clear();
        }
        panic!("the exchange did not end");
    }

    #[test]
    fn a_joiner_gets_a_link_to_a_peer_that_it_did_not_join_through() {
        let mut nodes = [
            with_active(0, &[1, 2]),
            with_active(1, &[0, 2]),
            with_active(2, &[0, 1]),
            state(3, 3),
        ];
        let mut io = Io::new();
        nodes[3].handle(InEvent::RequestJoin(0), &mut io);
        deliver_all(&mut nodes, 3, &mut io);

        let view = &nodes[3].active_view;
        assert!(
            view.contains(&1) || view.contains(&2),
            "the joiner is linked to {:?} only",
            view.iter().collect::<Vec<_>>()
        );
    }

    fn forward_joins_of(io: &Io, joiner: u64) -> Vec<u64> {
        let mut to: Vec<u64> = sent(io)
            .into_iter()
            .filter_map(|(to, message)| match message {
                Message::ForwardJoin(forward) if forward.peer.id == joiner => Some(to),
                _ => None,
            })
            .collect();
        to.sort_unstable();
        to
    }

    #[test]
    fn a_repeated_join_of_an_active_peer_starts_no_forward_join() {
        let mut contact = with_active(0, &[2, 3]);
        let mut io = Io::new();
        recv(&mut contact, 1, Message::Join(None), &mut io);
        assert_eq!(forward_joins_of(&io, 1), vec![2, 3]);
        io.clear();

        recv(&mut contact, 1, Message::Join(None), &mut io);

        assert!(forward_joins_of(&io, 1).is_empty(), "{:?}", sent(&io));
        assert!(contact.active_view.contains(&1));
    }

    // A peer that restarted sends a `Join` while our request to it has no answer.
    #[test]
    fn a_join_of_an_active_peer_with_an_unanswered_request_is_answered() {
        let mut contact = state(0, 0);
        let mut io = Io::new();
        recv(&mut contact, 1, Message::Join(None), &mut io);
        io.clear();

        recv(&mut contact, 1, Message::Join(None), &mut io);

        assert!(
            sent(&io)
                .iter()
                .any(|(to, message)| *to == 1 && matches!(message, Message::Neighbor(_))),
            "{:?}",
            sent(&io)
        );
    }

    #[test]
    fn a_join_of_a_peer_that_was_dropped_starts_a_walk() {
        let mut contact = with_active(0, &[2, 3]);
        let mut io = Io::new();
        recv(&mut contact, 1, Message::Join(None), &mut io);
        contact.handle(InEvent::PeerDisconnected(1), &mut io);
        assert!(!contact.active_view.contains(&1));
        io.clear();

        recv(&mut contact, 1, Message::Join(None), &mut io);

        assert_eq!(forward_joins_of(&io, 1), vec![2, 3]);
    }

    #[test]
    fn a_join_of_a_peer_in_the_passive_view_starts_a_walk() {
        let mut contact = with_active(0, &[2, 3]);
        let mut io = Io::new();
        recv(&mut contact, 1, Message::Join(None), &mut io);
        let disconnect = Disconnect {
            alive: true,
            _respond: false,
        };
        recv(&mut contact, 1, Message::Disconnect(disconnect), &mut io);
        assert!(contact.passive_view.contains(&1));
        io.clear();

        recv(&mut contact, 1, Message::Join(None), &mut io);

        assert_eq!(forward_joins_of(&io, 1), vec![2, 3]);
    }
}

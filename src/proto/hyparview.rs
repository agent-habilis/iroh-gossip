//! Implementation of the HyParView membership protocol
//!
//! The implementation is based on [this paper][paper] by Joao Leitao, Jose Pereira, Luıs Rodrigues
//! and the [example implementation][impl] by Bartosz Sypytkowski
//!
//! [paper]: https://asc.di.fct.unl.pt/~jleitao/pdf/dsn07-leitao.pdf
//! [impl]: https://gist.github.com/Horusiath/84fac596101b197da0546d1697580d99

use std::collections::{HashMap, HashSet};

use derive_more::{From, Sub};
use n0_future::time::Duration;
use rand::{rngs::ThreadRng, seq::IndexedRandom, Rng};
use serde::{Deserialize, Serialize};
use tracing::debug;

use super::{util::IndexSet, PeerData, PeerIdentity, PeerInfo, IO};

/// Input event for HyParView
#[derive(Debug)]
pub enum InEvent<PI> {
    /// A [`Message`] was received from a peer.
    RecvMessage(PI, Message<PI>),
    /// A timer has expired.
    TimerExpired(Timer<PI>),
    /// A peer was disconnected on the IO layer.
    PeerDisconnected(PI),
    /// A dial to a peer failed, and the IO layer keeps what it queued for the peer, for a
    /// connection that the peer opens to us. Unlike [`InEvent::PeerDisconnected`], a `Join` that
    /// waits for the peer keeps waiting.
    DialFailed(PI),
    /// Send a join request to a peer.
    RequestJoin(PI),
    /// Ask the given peers for a link with low priority, while the active view has a free slot.
    RequestNeighbors(Vec<PI>),
    /// Replace the set of peers that take no slot of the active view.
    UncountedPeers(Vec<PI>),
    /// Update the peer data that is transmitted on join requests.
    UpdatePeerData(PeerData),
    /// Drop the given peers from the active view, telling each that we are not coming back.
    Leave(Vec<PI>),
    /// Quit the swarm, informing peers about us leaving.
    Quit,
}

/// Output event for HyParView
#[derive(Debug)]
pub enum OutEvent<PI> {
    /// Ask the IO layer to send a [`Message`] to peer `PI`.
    SendMessage(PI, Message<PI>),
    /// Schedule a [`Timer`].
    ScheduleTimer(Duration, Timer<PI>),
    /// Ask the IO layer to close the connection to peer `PI`.
    DisconnectPeer(PI),
    /// Emit an [`Event`] to the application.
    EmitEvent(Event<PI>),
    /// New [`PeerData`] was received for peer `PI`.
    PeerData(PI, PeerData),
}

/// Event emitted by the [`State`] to the application.
#[derive(Clone, Debug)]
pub enum Event<PI> {
    /// A peer was added to our set of active connections.
    NeighborUp(PI),
    /// A peer was removed from our set of active connections.
    NeighborDown(PI),
}

/// Kinds of timers HyParView needs to schedule.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Timer<PI> {
    DoShuffle,
    PendingNeighborRequest(PI),
    /// A request made with [`InEvent::RequestNeighbors`] got no answer: forget that it is pending.
    NeighborRequestExpired(PI),
    /// We answered a `Neighbor` request of the peer a while ago: forget that we did, so that its
    /// next `Neighbor` is read as a request.
    AnsweredNeighborExpired(PI),
    /// A `Join` that we sent got no answer: stop waiting for it (see [`State::pending_joins`]).
    /// The number is the generation of that `Join`, so that the timer of an older `Join` to the
    /// same peer does not end the wait of a newer one.
    JoinExpired(PI, u64),
}

/// How long a request made with [`InEvent::RequestNeighbors`] stays pending without an answer.
const NEIGHBOR_REQUEST_EXPIRY: Duration = Duration::from_secs(20);

/// How long a `Join` that we sent waits for its `Neighbor` answer. The same bound as a neighbor
/// request: both wait for one `Neighbor` from the peer.
const JOIN_EXPIRY: Duration = NEIGHBOR_REQUEST_EXPIRY;

/// A `Join` that waits for its answer, see [`State::pending_joins`].
#[derive(Debug)]
pub(crate) struct PendingJoin {
    /// Tells this `Join` from an older one to the same peer, when the older timer ends.
    generation: u64,
    /// The peer sent a message while it was outside the active view. A `Join` sent again keeps it:
    /// the connection of that message is still there.
    peer_sent: bool,
    /// A dial to the peer failed. A `Join` sent again starts a new dial, so it does not keep it.
    dial_failed: bool,
}

impl PendingJoin {
    /// Whether a disconnect of the peer waits for the expiry. At the expiry the peer is
    /// disconnected if it is still outside the active view. A peer that neither sent a message nor
    /// failed a dial keeps its connection or its dial: a slow dial (a relay path) must not lose the
    /// `Join` it carries.
    fn disconnect_at_expiry(&self) -> bool {
        self.peer_sent || self.dial_failed
    }
}

/// Who made the request that waits for an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AskOrigin {
    /// `InEvent::RequestNeighbors`. It has its own expiry ([`Timer::NeighborRequestExpired`]).
    Application,
    /// The refill from the passive view. It has its own timer ([`Timer::PendingNeighborRequest`]),
    /// and that timer is its retry.
    Refill,
    /// A `Neighbor` that the protocol sends: the ask of a `ForwardJoin`, or the one that adopts a
    /// peer. It has no timer.
    Protocol,
}

/// The priority of a request that waits for an answer.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum AskPriority {
    Low,
    /// `held`: the cleanup after a message of the peer put off the close of its connection,
    /// because the answer comes on it. The timer of the ask closes the connection if no answer
    /// comes. Only a High ask can hold one, so a hold without a High ask cannot be built.
    High {
        held: bool,
    },
}

/// A request that waits for an answer, by who made it. The kind decides the priority that it can
/// have and what ends it, so a combination that cannot happen (an application request with high
/// priority, a hold on a request of the protocol) cannot be built.
///
/// - `Application`: low priority only. `handle_request_neighbors` begins it. The answer, a refusal,
///   a closed connection or failed dial, a leave, a `Join` of the peer, or the last 20 s expiry of
///   the peer ([`Timer::NeighborRequestExpired`]) ends it.
/// - `Protocol`: the high ask of a `ForwardJoin` (`on_forward_join`) and the `Neighbor` that adopts a
///   peer (`add_active`). It has no timer: the answer, a refusal, a closed connection or failed
///   dial, a leave or a `Join` of the peer ends it. A peer that connects and never answers keeps
///   it, as in main.
/// - `Refill`: low priority, or high priority with a hold. `refill_active_from_passive` begins it.
///   The enders of the others end it, and so does the last [`Timer::PendingNeighborRequest`] of the
///   peer: that timer is its retry.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum InFlight {
    Application,
    Protocol,
    Refill(AskPriority),
}

/// What the node waits for from a peer.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
enum Phase {
    /// No answer is awaited: the request ended (an answer, a closed connection, a failed dial or
    /// an expiry), and only a timer can be left.
    #[default]
    Idle,
    /// An answer is awaited. The peer is in [`State::pending_neighbor_requests`].
    Awaiting(InFlight),
}

/// The request in flight to one peer, and the timers that are left of earlier requests. A request
/// that ended early leaves its timer, so an older timer must not end a newer request: the owner
/// of the awaited request decides.
#[derive(Debug, Default)]
struct PeerAsk {
    phase: Phase,
    /// The peer answered a refill ask with a `Disconnect` and a refill timer of the peer still
    /// runs: that timer is the retry, so no other trigger asks the peer again before it ends. It
    /// holds whatever the next ask of the peer is, so it is not a phase.
    cooldown: bool,
    /// How many [`Timer::NeighborRequestExpired`] timers of the application are still to run.
    app_expiries: u32,
}

/// How many peers the application can name as uncounted. The rest of a longer list is ignored.
pub(crate) const MAX_UNCOUNTED_PEERS: usize = 4;

/// Messages that we can send and receive from peers within the topic.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub enum Message<PI> {
    /// Sent to a peer if you want to join the swarm
    Join(Option<PeerData>),
    /// When receiving Join, ForwardJoin is forwarded to the peer's ActiveView to introduce the
    /// new member.
    ForwardJoin(ForwardJoin<PI>),
    /// A shuffle request is sent occasionally to re-shuffle the PassiveView with contacts from
    /// other peers.
    Shuffle(Shuffle<PI>),
    /// Peers reply to [`Message::Shuffle`] requests with a random peers from their active and
    /// passive views.
    ShuffleReply(ShuffleReply<PI>),
    /// Request to add sender to an active view of recipient. If [`Neighbor::priority`] is
    /// [`Priority::High`], the request cannot be denied.
    Neighbor(Neighbor),
    /// Request to disconnect from a peer.
    /// If [`Disconnect::alive`] is true, the other peer is not shutting down, so it should be
    /// added to the passive set.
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
pub struct Ttl(pub u16);
impl Ttl {
    pub fn expired(&self) -> bool {
        *self == Ttl(0)
    }
    pub fn next(&self) -> Ttl {
        Ttl(self.0.saturating_sub(1))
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

/// Shuffle messages are sent occasionally to shuffle our passive view with peers from other peer's
/// active and passive views.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Shuffle<PI> {
    /// The peer that initiated the shuffle request.
    origin: PI,
    /// A random subset of the active and passive peers of the `origin` peer.
    nodes: Vec<PeerInfo<PI>>,
    /// The time-to-live for this message.
    ttl: Ttl,
}

/// Once a shuffle messages reaches a [`Ttl`] of 0, a peer replies with a `ShuffleReply`.
///
/// The reply is sent to the peer that initiated the shuffle and contains a subset of the active
/// and passive views of the peer at the end of the random walk.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct ShuffleReply<PI> {
    /// A random subset of the active and passive peers of the peer sending the `ShuffleReply`.
    nodes: Vec<PeerInfo<PI>>,
}

#[cfg(test)]
impl<PI> ShuffleReply<PI> {
    /// A reply with no nodes: a message that a peer outside the active view can send.
    pub(crate) fn empty() -> Self {
        Self { nodes: Vec::new() }
    }
}

/// The priority of a `Join` message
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

/// A neighbor message is sent after adding a peer to our active view to inform them that we are
/// now neighbors.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Neighbor {
    /// The priority of the `Join` or `ForwardJoin` message that triggered this neighbor request.
    priority: Priority,
    /// The user data of the peer sending this message.
    data: Option<PeerData>,
}

#[cfg(all(test, feature = "net"))]
impl Neighbor {
    /// A low priority `Neighbor` without user data.
    pub(crate) fn low() -> Self {
        Self {
            priority: Priority::Low,
            data: None,
        }
    }
}

/// Message sent when leaving the swarm or closing down to inform peers about us being gone.
#[derive(Debug, Serialize, Deserialize, Clone, PartialEq, Eq)]
pub struct Disconnect {
    /// Whether we are actually shutting down or closing the connection only because our limits are
    /// reached.
    alive: bool,
    /// Whether the sender left on purpose and wants to stay unlinked until a [`Message::Join`].
    ///
    /// This reuses the obsolete `respond` field, so the wire format is unchanged. No peer of
    /// this fork ever sent `true` there.
    left: bool,
}

#[cfg(all(test, feature = "net"))]
impl Disconnect {
    /// The `Disconnect` of a peer that stays alive and did not leave.
    pub(crate) fn alive() -> Self {
        Self {
            alive: true,
            left: false,
        }
    }
}

/// Configuration for the swarm membership layer
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(default)]
pub struct Config {
    /// Number of peers to which active connections are maintained
    pub active_view_capacity: usize,
    /// Number of peers for which contact information is remembered,
    /// but to which we are not actively connected to.
    pub passive_view_capacity: usize,
    /// Number of hops a `ForwardJoin` message is propagated until the new peer's info
    /// is added to a peer's active view.
    pub active_random_walk_length: Ttl,
    /// Number of hops a `ForwardJoin` message is propagated until the new peer's info
    /// is added to a peer's passive view.
    pub passive_random_walk_length: Ttl,
    /// Number of hops a `Shuffle` message is propagated until a peer replies to it.
    pub shuffle_random_walk_length: Ttl,
    /// Number of active peers to be included in a `Shuffle` request.
    pub shuffle_active_view_count: usize,
    /// Number of passive peers to be included in a `Shuffle` request.
    pub shuffle_passive_view_count: usize,
    /// Interval duration for shuffle requests
    pub shuffle_interval: Duration,
    /// Timeout after which a `Neighbor` request is considered failed
    pub neighbor_request_timeout: Duration,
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
            active_random_walk_length: Ttl(6),
            // From the paper (p9)
            passive_random_walk_length: Ttl(3),
            // From the paper (p9)
            shuffle_random_walk_length: Ttl(6),
            // From the paper (p9)
            shuffle_active_view_count: 3,
            // From the paper (p9)
            shuffle_passive_view_count: 4,
            // Wild guess
            shuffle_interval: Duration::from_secs(60),
            // Wild guess
            neighbor_request_timeout: Duration::from_millis(500),
        }
    }
}

#[derive(Default, Debug, Clone)]
pub struct Stats {
    total_connections: usize,
}

/// A node remembers at most this many times `passive_view_capacity` peers that left on purpose.
const LEFT_CAPACITY_FACTOR: usize = 8;

/// A node remembers the peers it answered with a `Neighbor`, at most this many in all: the active
/// and the passive view together, `1` at least. See [`State::answered_neighbors`].
const ANSWERED_CAPACITY_MIN: usize = 1;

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
    /// Whether a shuffle timer is currently scheduled
    shuffle_scheduled: bool,
    /// Random number generator
    rng: RG,
    /// Statistics
    pub(crate) stats: Stats,
    /// The set of neighbor requests we sent out but did not yet receive a reply for
    pending_neighbor_requests: HashSet<PI>,
    /// How many `PendingNeighborRequest` timers are scheduled for each peer. A refusal takes the
    /// request out of `pending_neighbor_requests` at once, but its timer is still the retry, so
    /// the refill counts the timers too: the requests in flight and the retries to come never
    /// pass the free slots. A request of the application or a `ForwardJoin` request has no timer
    /// of this kind, so it counts from `pending_neighbor_requests`.
    request_timers: HashMap<PI, usize>,
    /// The request in flight to each peer: its owner, its priority, whether the close of its
    /// connection is put off, and the expiry timers of the application that are left. A node has
    /// at most 1 refill ask with high priority in flight: each one makes a full peer drop a link,
    /// and 1 link is enough. `pending_neighbor_requests` holds a peer exactly while its phase is
    /// `Phase::Awaiting`; only `begin_ask` and `end_ask` write that set. An entry lives while a
    /// request is awaited or a timer of the peer is left, and a refill timer is counted in
    /// `request_timers`, which keeps its own meaning.
    asks: HashMap<PI, PeerAsk>,
    /// The peers we answered with a `Neighbor` and that did not send us anything since. Oldest first.
    ///
    /// A `Neighbor` message does not say whether it is a request or an answer: a node reads it as an
    /// answer only when it holds an entry for the sender, either in `pending_neighbor_requests`
    /// (we asked) or here (we answered). Without the second, a node that forgot its own answer reads
    /// a late or doubled `Neighbor` as a new request and answers it, and two such nodes answer each
    /// other for ever. The entry is spent by the next `Neighbor` from that peer and dropped with the
    /// link, the request or the peer, or after [`NEIGHBOR_REQUEST_EXPIRY`]: the entry outlives the
    /// link it belongs to when our connection to the peer stays up with no `Disconnect` and no
    /// close, for example after the peer shed its side, and a genuine request of the peer would
    /// then read as an answer. Each answer schedules its own expiry and does not carry a
    /// generation, so a second answer to the same peer inside the period can be dropped by the
    /// first timer. It is a separate set so that an answered peer does not look like a request in
    /// flight (`handle_request_neighbors` skips pending peers and counts them against the free
    /// slots of the active view).
    answered_neighbors: indexmap::IndexSet<PI>,
    /// The peers that we sent a `Join` to and that did not answer it yet.
    ///
    /// The peer stays outside our active view until its `Neighbor` answer comes. A message from a
    /// peer outside the active view disconnects it (see [`Self::handle_message`]), but not while
    /// its `Join` waits: the disconnect would close the connection that carries the answer. A
    /// failed dial does not end the wait either ([`InEvent::DialFailed`]): the IO layer keeps the
    /// `Join` for a connection that the peer opens to us. The entry is spent by the `Neighbor` of
    /// the peer, and dropped with a `Disconnect`, a closed connection, a leave, or after
    /// [`JOIN_EXPIRY`] (see [`PendingJoin`]).
    pub(crate) pending_joins: HashMap<PI, PendingJoin>,
    /// The generation of the next `Join`, see [`Timer::JoinExpired`].
    next_join_generation: u64,
    /// The opaque user peer data we received for other peers
    peer_data: HashMap<PI, PeerData>,
    /// List of peers that are disconnecting, but which we want to keep in the passive set once the connection closes
    alive_disconnect_peers: HashSet<PI>,
    /// Peers that left us, or that we left, on purpose. Oldest first.
    ///
    /// A peer in this set is not added to the passive view and not adopted from a `ForwardJoin`.
    /// Its `Neighbor` request is refused. Only a `Join` from either side clears it.
    left: indexmap::IndexSet<PI>,
    /// Peers that take no slot of the active view: the view holds them beside its capacity.
    ///
    /// They count neither for the capacity nor for a neighbor request, and a random eviction
    /// never picks one. The application names them, for example a node that serves only to let
    /// others in, so that its link does not cost the member that holds it a place for a peer.
    uncounted: HashSet<PI>,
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
            config,
            shuffle_scheduled: false,
            rng,
            stats: Stats::default(),
            pending_neighbor_requests: Default::default(),
            request_timers: Default::default(),
            asks: Default::default(),
            answered_neighbors: Default::default(),
            pending_joins: Default::default(),
            next_join_generation: 0,
            peer_data: Default::default(),
            alive_disconnect_peers: Default::default(),
            left: Default::default(),
            uncounted: Default::default(),
        }
    }

    pub fn handle(&mut self, event: InEvent<PI>, io: &mut impl IO<PI>) {
        match event {
            InEvent::RecvMessage(from, message) => self.handle_message(from, message, io),
            InEvent::TimerExpired(timer) => match timer {
                Timer::DoShuffle => self.handle_shuffle_timer(io),
                Timer::PendingNeighborRequest(peer) => self.handle_pending_neighbor_timer(peer, io),
                Timer::NeighborRequestExpired(peer) => {
                    self.handle_neighbor_request_expired(peer, io)
                }
                Timer::AnsweredNeighborExpired(peer) => {
                    self.answered_neighbors.shift_remove(&peer);
                }
                Timer::JoinExpired(peer, generation) => {
                    self.handle_join_expired(peer, generation, io)
                }
            },
            InEvent::PeerDisconnected(peer) => self.handle_connection_closed(peer, io),
            InEvent::DialFailed(peer) => self.handle_dial_failed(peer, io),
            InEvent::RequestJoin(peer) => self.handle_join(peer, io),
            InEvent::RequestNeighbors(peers) => self.handle_request_neighbors(peers, io),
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
        if !self.shuffle_scheduled {
            io.push(OutEvent::ScheduleTimer(
                self.config.shuffle_interval,
                Timer::DoShuffle,
            ));
            self.shuffle_scheduled = true;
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

        // Disconnect from passive nodes right after receiving a message.
        // TODO(frando): I'm not sure anymore that this is correct. Maybe remove?
        if !is_disconnect && !self.active_view.contains(&from) {
            // The answer to our `Join` comes on this connection: the disconnect waits.
            let join_waits = match self.pending_joins.get_mut(&from) {
                Some(join) => {
                    join.peer_sent = true;
                    true
                }
                None => false,
            };
            // The answer to our high priority ask comes on this connection too (a lone node that a
            // shuffle taught its sender asks that sender in the same step): the disconnect waits,
            // and the timer of the ask closes the connection if no answer comes
            // (`handle_pending_neighbor_timer`). The ask records that we hold this connection.
            let ask_waits = self.awaits_high_answer(&from);
            if ask_waits {
                self.hold(&from);
            }
            if !join_waits && !ask_waits {
                io.push(OutEvent::DisconnectPeer(from));
            }
        }
    }

    fn handle_join(&mut self, peer: PI, io: &mut impl IO<PI>) {
        self.left.shift_remove(&peer);
        io.push(OutEvent::SendMessage(
            peer,
            Message::Join(self.me_data.clone()),
        ));
        let generation = self.next_join_generation;
        self.next_join_generation += 1;
        // A `Join` sent again while one waits keeps a disconnect that a message of the peer put
        // off to the expiry. A failed dial does not carry over: this `Join` starts a new dial.
        let peer_sent = self
            .pending_joins
            .get(&peer)
            .is_some_and(|join| join.peer_sent);
        self.pending_joins.insert(
            peer,
            PendingJoin {
                generation,
                peer_sent,
                dial_failed: false,
            },
        );
        io.push(OutEvent::ScheduleTimer(
            JOIN_EXPIRY,
            Timer::JoinExpired(peer, generation),
        ));
    }

    /// The `Join` of this generation got no answer in time. If a disconnect of the peer waited for
    /// it (see [`PendingJoin::disconnect_at_expiry`]) and the peer is still outside the active
    /// view, the peer is disconnected now. If a High ask of the peer still waits for its answer,
    /// the disconnect goes to that ask when the peer sent a message: the ask holds the connection,
    /// and its timer closes it. After a failed dial there is no connection to hold, and the timer
    /// of the ask must not cancel the dial of the ask. The timer of an older `Join` does nothing.
    fn handle_join_expired(&mut self, peer: PI, generation: u64, io: &mut impl IO<PI>) {
        let Some(join) = self.pending_joins.get(&peer) else {
            return;
        };
        if join.generation != generation {
            return;
        }
        let disconnect = join.disconnect_at_expiry();
        // A connection exists only when the peer sent a message. A failed dial leaves the frame of
        // the `Join` queued and no connection to hold.
        let connection_sent = join.peer_sent;
        self.pending_joins.remove(&peer);
        if disconnect && !self.active_view.contains(&peer) {
            if self.awaits_high_answer(&peer) {
                if connection_sent {
                    self.hold(&peer);
                }
            } else {
                io.push(OutEvent::DisconnectPeer(peer));
            }
        }
    }

    /// A dial to the peer failed. A `Join` that waits for the peer keeps waiting, because the IO
    /// layer keeps it for a connection that the peer opens to us; the disconnect waits for the
    /// expiry. Without a waiting `Join` it is a closed connection, and a peer outside the active
    /// view is disconnected, so that the IO layer drops what it kept for it.
    fn handle_dial_failed(&mut self, peer: PI, io: &mut impl IO<PI>) {
        match self.pending_joins.remove(&peer) {
            Some(mut join) => {
                // The failed dial is a closed connection for every other state (the passive view
                // and the peer data go, as on `PeerDisconnected`); only the waiting `Join` is put
                // back, because the IO layer still holds it for the peer.
                self.handle_connection_closed(peer, io);
                // The IO layer reports a failed dial only for a peer with no connection, so the
                // connection of an earlier message of the peer is closed: that message no longer
                // puts the disconnect off, the failed dial does.
                join.peer_sent = false;
                join.dial_failed = true;
                self.pending_joins.insert(peer, join);
            }
            None => {
                // An active peer is disconnected by the close itself (`remove_active`).
                let was_active = self.active_view.contains(&peer);
                self.handle_connection_closed(peer, io);
                if !was_active {
                    io.push(OutEvent::DisconnectPeer(peer));
                }
            }
        }
    }

    /// Ask peers for a link with low priority, for as many free slots as the active view has.
    ///
    /// A peer with a full active view refuses a low priority request and keeps its neighbors,
    /// where a `Join` always gets in and evicts one. No `ForwardJoin` goes out. There is no refill
    /// timer: a dial that fails clears the pending request through `PeerDisconnected`, and the
    /// application decides when to ask again. A request that nobody answers stops being pending
    /// after [`NEIGHBOR_REQUEST_EXPIRY`] (`Timer::NeighborRequestExpired`), which clears the pending
    /// entry and, for a node with no counted active peer, runs the refill.
    fn handle_request_neighbors(&mut self, peers: Vec<PI>, io: &mut impl IO<PI>) {
        for peer in peers {
            if self.counted_active_len() + self.pending_neighbor_requests.len()
                >= self.config.active_view_capacity
            {
                break;
            }
            if peer == self.me
                || self.left.contains(&peer)
                || self.active_view.contains(&peer)
                || self.pending_neighbor_requests.contains(&peer)
            {
                continue;
            }
            self.send_neighbor(peer, Priority::Low, AskOrigin::Application, io);
            self.asks.entry(peer).or_default().app_expiries += 1;
            io.push(OutEvent::ScheduleTimer(
                NEIGHBOR_REQUEST_EXPIRY,
                Timer::NeighborRequestExpired(peer),
            ));
        }
    }

    /// A request that nobody answered stops being pending, so that the application can ask again.
    /// Unlike [`Self::handle_pending_neighbor_timer`], it does not touch the passive view. A node
    /// with no counted active peer runs the refill: the pending request held a slot of the budget,
    /// and a lone node must not wait for the application to use the slot. A node with an active
    /// peer does not refill: the application decides when to ask again.
    fn handle_neighbor_request_expired(&mut self, peer: PI, io: &mut impl IO<PI>) {
        // The expiry of a request of the application is not cancelled when the request ends early.
        // The last expiry of the peer ends the request of the application, with an older refill
        // timer left or not. An older expiry does not end a newer request, and a request of the
        // refill or of the protocol is not the application's to end (see [`InFlight`]).
        let last = self.spend_app_expiry(&peer);
        let ended = last && self.app_expiry_ends(&peer) && self.end_ask(&peer, false).is_some();
        self.prune_ask(&peer);
        self.answered_neighbors.shift_remove(&peer);
        // The refill is for the slot that the ended ask held. An expiry that ended nothing (a leave
        // or an answer ended the ask before) frees no slot.
        if ended {
            self.refill_when_alone(io);
        }
    }

    /// We received a disconnect message.
    fn on_disconnect(&mut self, peer: PI, details: Disconnect, io: &mut impl IO<PI>) {
        // A refusal ends the ask, and whoever ends a held ask owes the close of the connection that
        // the hold kept (the timer, a leave and the hand-over of a `Join` close it too). The
        // refusing peer normally closes its side as well; this does not rely on it.
        let held = self.is_held(&peer);
        let ended_unwatched = self.end_pending_neighbor_request(&peer, true);
        if held && !self.active_view.contains(&peer) {
            io.push(OutEvent::DisconnectPeer(peer));
        }
        self.answered_neighbors.shift_remove(&peer);
        self.pending_joins.remove(&peer);
        let is_alive = details.alive && !details.left;
        if self.active_view.contains(&peer) {
            self.remove_active(&peer, RemovalReason::DisconnectReceived { is_alive }, io);
        } else if is_alive && self.passive_view.contains(&peer) {
            self.alive_disconnect_peers.insert(peer);
        }
        // After `remove_active`, so that the tombstone also drops the peer data of a neighbor.
        if details.left {
            self.add_tombstone(peer);
        }
        if ended_unwatched {
            self.refill_when_alone_without(&peer, io);
        }
    }

    /// A connection was closed by the peer.
    fn handle_connection_closed(&mut self, peer: PI, io: &mut impl IO<PI>) {
        let ended_unwatched = self.end_pending_neighbor_request(&peer, false);
        self.answered_neighbors.shift_remove(&peer);
        self.pending_joins.remove(&peer);
        if self.active_view.contains(&peer) {
            self.remove_active(&peer, RemovalReason::ConnectionClosed, io);
        } else if !self.alive_disconnect_peers.remove(&peer) {
            self.passive_view.remove(&peer);
            self.peer_data.remove(&peer);
        }
        if ended_unwatched {
            self.refill_when_alone_without(&peer, io);
        }
    }

    /// The refill of a lone node for a request that just ended: it asks another peer, never the
    /// peer whose request ended. A refusal comes from a full peer, and a high priority ask makes it
    /// drop a link; the peer stays in the passive view for the next refill.
    fn refill_when_alone_without(&mut self, peer: &PI, io: &mut impl IO<PI>) {
        if self.counted_active_len() == 0 {
            self.refill_active_from_passive(&[peer], io);
        }
    }

    /// End the pending request to `peer`. It returns `true` when a request ended that no refill
    /// timer watches: the ask of a `ForwardJoin` and a request of the application have none, or
    /// only the slow [`Timer::NeighborRequestExpired`]. The ended request freed a slot of the
    /// budget, and a lone node must not wait for that expiry (or for ever) to use it. A refill ask
    /// has its own [`Timer::PendingNeighborRequest`], and that timer is its retry: an ask at once
    /// after each refusal would loop at the speed of the network.
    /// `refusal`: the peer answered with a `Disconnect` (see [`PeerAsk::cooldown`]).
    fn end_pending_neighbor_request(&mut self, peer: &PI, refusal: bool) -> bool {
        match self.end_ask(peer, refusal) {
            None => false,
            // The ask of a refill has its own timer, and that timer is its retry.
            Some(Some(InFlight::Refill(_))) => false,
            Some(Some(InFlight::Application | InFlight::Protocol)) => true,
            // A test wrote the pending set: a timer of the peer is taken as watching it.
            Some(None) => !self.request_timers.contains_key(peer),
        }
    }

    /// Leave the given peers only. Other neighbors are kept and the active view is not refilled.
    ///
    /// Each peer in the active view gets a `Disconnect` with `alive = false` and `left = true`.
    /// We tombstone every named peer, also when it is only in the passive view: after a leave,
    /// only a `Join` from either side links the pair again.
    fn handle_leave(&mut self, peers: Vec<PI>, io: &mut impl IO<PI>) {
        for peer in peers {
            if peer == self.me {
                continue;
            }
            if self.active_view.remove(&peer).is_some() {
                io.push(OutEvent::EmitEvent(Event::NeighborDown(peer)));
                // `send_disconnect` sends a `ShuffleReply` first, so the far side learns some of
                // our other peers. Look here first if links to the leaver still come back.
                self.send_disconnect(peer, false, true, io);
            } else {
                // The IO layer can still hold a `Join` or a `Neighbor` request for a dial, or the
                // connection that a High ask waited on. The record cannot tell whether a dial still
                // runs: the refill timer ends the request and keeps the dial on purpose. So a leave
                // drops the in-flight work of every peer that is not active. The event is cheap: the
                // state level (`state.rs`) turns it into nothing for a peer that no topic uses, into
                // a `DisconnectPeerTopic` for a peer that another topic uses, and into a
                // `DisconnectPeer` that drops the dial and its queue otherwise. A
                // message that goes out after the leave would link the other side to us again.
                // Only this topic drops it: the state level makes this a `DisconnectPeerTopic`
                // while another topic uses the peer.
                io.push(OutEvent::DisconnectPeer(peer));
            }
            self.add_tombstone(peer);
        }
    }

    /// Remember that `peer` left on purpose and forget everything else we know about it.
    ///
    /// The set is bounded and the oldest tombstone goes first. It has no deadline: a leave on
    /// purpose ends when either side sends a `Join`, not after a time.
    ///
    /// Limit: a peer can only tombstone itself, but one that leaves under more than `capacity`
    /// identities pushes older tombstones out. Then the first dial from a forgotten peer is
    /// accepted again.
    fn add_tombstone(&mut self, peer: PI) {
        self.passive_view.remove(&peer);
        self.alive_disconnect_peers.remove(&peer);
        self.end_ask(&peer, false);
        self.answered_neighbors.shift_remove(&peer);
        self.pending_joins.remove(&peer);
        if !self.active_view.contains(&peer) {
            self.peer_data.remove(&peer);
        }
        self.left.shift_remove(&peer);
        self.left.insert(peer);
        let capacity = (LEFT_CAPACITY_FACTOR * self.config.passive_view_capacity).max(1);
        while self.left.len() > capacity {
            // O(n) on an `IndexSet`, but n is at most `capacity` and this runs once per leave.
            self.left.shift_remove_index(0);
        }
    }

    fn handle_quit(&mut self, io: &mut impl IO<PI>) {
        for peer in self.active_view.clone().into_iter() {
            self.active_view.remove(&peer);
            self.send_disconnect(peer, false, false, io);
        }
    }

    fn send_disconnect(&mut self, peer: PI, alive: bool, left: bool, io: &mut impl IO<PI>) {
        // Before disconnecting, send a `ShuffleReply` with some of our nodes to
        // prevent the other node from running out of connections. This is especially
        // relevant if the other node just joined the swarm.
        self.send_shuffle_reply(
            peer,
            self.config.shuffle_active_view_count + self.config.shuffle_passive_view_count,
            io,
        );
        let message = Message::Disconnect(Disconnect { alive, left });
        io.push(OutEvent::SendMessage(peer, message));
        io.push(OutEvent::DisconnectPeer(peer));
        self.pending_joins.remove(&peer);
        // A random eviction can follow an answer that we remembered. The peer asks again at once,
        // before the IO layer reports the closed connection, and that request is no answer to ours.
        self.answered_neighbors.shift_remove(&peer);
    }

    fn on_join(&mut self, peer: PI, data: Option<PeerData>, io: &mut impl IO<PI>) {
        // A `Join` is the application of the peer asking for the link, so it ends a leave.
        self.left.shift_remove(&peer);
        // It is also a new start of the peer. A request that we sent before and that the peer never
        // answered (it died, or it is a restart on a new connection) would stop our answer to this
        // `Join`, and the peer would wait for a link that does not come.
        self.end_ask(&peer, false);
        let already_active = self.active_view.contains(&peer);
        // "A node that receives a join request will start by adding the new
        // node to its active view, even if it has to drop a random node from it. (6)"
        self.add_active(peer, data.clone(), Priority::High, true, io);
        // The walk below puts the new node into the views of the swarm, and the first `Join`
        // of the peer ran it. A joiner that waits for a slow link sends its `Join` again and
        // again, and every copy would start the walk again. A peer whose connection was lost is
        // not active any more (`PeerDisconnected`), so its next `Join` is a first one.
        //
        // Known cost: a peer that restarts, or dials again, while we still hold its old
        // connection is still active here, and its `Join` is answered and starts no walk. The old
        // connection ends at the idle timeout of QUIC, and then the next `Join` runs the walk.
        // The protocol cannot tell a copy of a `Join` from the first `Join` of a restarted peer;
        // the network layer could, but telling the protocol on a re-dial broke a live link
        // when two sides raced a connection at once (see the revert of that change).
        if already_active {
            return;
        }

        // "The contact node c will then send to all other nodes in its active view a ForwardJoin
        // request containing the new node identifier. Associated to the join procedure,
        // there are two configuration parameters, named Active Random Walk Length (ARWL),
        // that specifies the maximum number of hops a ForwardJoin request is propagated,
        // and Passive Random Walk Length (PRWL), that specifies at which point in the walk the node
        // is inserted in a passive view. To use these parameters, the ForwardJoin request carries
        // a “time to live” field that is initially set to ARWL and decreased at every hop. (7)"
        let ttl = self.config.active_random_walk_length;
        let peer_info = PeerInfo { id: peer, data };
        // One counted member gets a walk that is at its end already, so that it adopts the joiner at
        // once. A walk of the full length can end at this node, which holds the joiner and adopts
        // nobody, and in a small mesh every walk can do so. The pick is among the counted peers: an
        // uncounted peer is no member, and a walk that ends there gives the joiner no member.
        // A member that holds the joiner already, or holds its tombstone, still spends this walk.
        // The candidates are in the order of the active view, so the pick is a function of the seed
        // and of nothing else. Filter by the uncounted set, and never iterate it: it has no order.
        let counted: Vec<PI> = self
            .active_view
            .iter_without(&peer)
            .filter(|node| !self.uncounted.contains(node))
            .copied()
            .collect();
        let introduced = counted.choose(&mut self.rng).copied();
        for node in self.active_view.iter_without(&peer) {
            let ttl = if introduced == Some(*node) {
                // The value that `Ttl::expired` reads as the end of a walk.
                Ttl(0)
            } else {
                ttl
            };
            let message = Message::ForwardJoin(ForwardJoin {
                peer: peer_info.clone(),
                ttl,
            });
            io.push(OutEvent::SendMessage(*node, message));
        }
    }

    fn on_forward_join(&mut self, sender: PI, message: ForwardJoin<PI>, io: &mut impl IO<PI>) {
        let peer_id = message.peer.id;
        // The leave is between the joiner and us. Do not adopt it, but the walk is for the swarm,
        // so pass it on while its ttl lasts. At ttl 0 we drop it: a node without the tombstone
        // adopts at ttl 0, and if every node of a group holds the tombstone, a walk that is
        // forwarded at ttl 0 would go round the group for ever.
        if self.left.contains(&peer_id) {
            if !message.ttl.expired() {
                if let Some(next) = self
                    .active_view
                    .pick_random_without(&[&sender], &mut self.rng)
                {
                    let message = Message::ForwardJoin(ForwardJoin {
                        peer: message.peer,
                        ttl: message.ttl.next(),
                    });
                    io.push(OutEvent::SendMessage(*next, message));
                }
            }
            return;
        }
        // If the peer is already in our active view, we renew our neighbor relationship.
        if self.active_view.contains(&peer_id) {
            self.insert_peer_info(message.peer.clone(), io);
            // A renew is not tracked: the peer is already in the active view, so a pending entry
            // for it would count the same peer twice in `handle_request_neighbors`. A peer that
            // answered us before reads the renew as an answer, and nothing comes back.
            io.push(OutEvent::SendMessage(
                peer_id,
                Message::Neighbor(Neighbor {
                    priority: Priority::High,
                    data: self.me_data.clone(),
                }),
            ));
            // The walk goes on while its ttl lasts. The contact node of a Join holds the joiner
            // already, so a walk that stopped here would stop at the contact node as soon as the
            // other nodes are linked to each other, and the joiner would get no link to a real
            // peer. The joiner is never the next hop.
            if !message.ttl.expired() {
                if let Some(next) = self
                    .active_view
                    .pick_random_without(&[&sender, &peer_id], &mut self.rng)
                {
                    let message = Message::ForwardJoin(ForwardJoin {
                        peer: message.peer,
                        ttl: message.ttl.next(),
                    });
                    io.push(OutEvent::SendMessage(*next, message));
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
            self.send_neighbor(peer_id, Priority::High, AskOrigin::Protocol, io);
        } else {
            // "ii) If the time to live is equal to PRWL, p will insert the new node into its passive view"
            if message.ttl == self.config.passive_random_walk_length {
                self.add_passive(peer_id, message.peer.data.clone(), io);
            }
            // "iii) The time to live field is decremented."
            // "iv) If, at this point, n has not been inserted
            // in p’s active view, p will forward the request to a random node in its active view
            // (different from the one from which the request was received)."
            if !self.active_view.contains(&peer_id)
                && !self.pending_neighbor_requests.contains(&peer_id)
            {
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
                        io.push(OutEvent::SendMessage(*next, message));
                    }
                }
            }
            // A lone node with 2 or more uncounted peers does not adopt the joiner above, and the
            // walk can have put the joiner into the passive view. The ask comes after the forward,
            // so that the walk goes on: an ask before it can make the joiner pending, and the
            // walk then stops here.
            self.refill_when_alone(io);
        }
    }

    fn on_neighbor(&mut self, from: PI, details: Neighbor, io: &mut impl IO<PI>) {
        // Both entries are spent by this message, so that a doubled `Neighbor` is read as an
        // answer once and not answered, whichever of the two the first one found.
        // A `Neighbor` is the answer to a `Join` that we sent, if one waits.
        self.pending_joins.remove(&from);
        let was_asked = self.end_ask(&from, false).is_some();
        let was_answered = self.answered_neighbors.shift_remove(&from);
        let is_reply = was_asked || was_answered;
        // This refuses a `High` priority request on purpose, against the HyParView paper: after a
        // leave, only a `Join` links the pair again. The refusal tells the far side to tombstone
        // us too, which ends a joint dial.
        if self.left.contains(&from) {
            self.send_disconnect(from, false, true, io);
            return;
        }
        let do_reply = !is_reply;
        // "A node q that receives a high priority neighbor request will always accept the request, even
        // if it has to drop a random member from its active view (again, the member that is dropped will
        // receive a Disconnect notification). If a node q receives a low priority Neighbor request, it will
        // only accept the request if it has a free slot in its active view, otherwise it will refuse the request."
        if !self.add_active(from, details.data, details.priority, do_reply, io) {
            // A refusal sends a `Disconnect` and no `Neighbor`: there is no answer to remember. If
            // it were remembered, a new request of this peer would be read as the answer to the
            // refused one, and a high priority request would be accepted with no reply.
            self.send_disconnect(from, true, false, io);
        } else if do_reply {
            // The Neighbor message that `add_active` just sent answers the request we received. It
            // is not a request in flight, so it must not wait in the pending set; the answer is
            // remembered in its own set, so that the next `Neighbor` from this peer is read as an
            // answer (and not answered again).
            self.end_ask(&from, false);
            self.remember_answer(from, io);
        } else if was_asked {
            // The answer ended our ask and freed its slot of the refill budget. An uncounted peer
            // takes no slot of the view, so the node can still be alone, and a passive peer that it
            // learned while the ask was pending was not asked. Nothing else asks it then: the
            // expiry of an application ask finds no ask to end. A counted answer ends the loneliness
            // and `refill_when_alone` does nothing.
            self.refill_when_alone(io);
        }
    }

    /// Remember that we answered a `Neighbor` request of `peer` (see [`State::answered_neighbors`]).
    fn remember_answer(&mut self, peer: PI, io: &mut impl IO<PI>) {
        self.answered_neighbors.shift_remove(&peer);
        self.answered_neighbors.insert(peer);
        // The entry lives as long as a request. It outlives the link it belongs to when our
        // connection to the peer stays up with no `Disconnect` and no close (for example after the
        // peer shed its side); nothing else drops it then, and a genuine request of the peer would
        // read as an answer.
        io.push(OutEvent::ScheduleTimer(
            NEIGHBOR_REQUEST_EXPIRY,
            Timer::AnsweredNeighborExpired(peer),
        ));
        let capacity = (self.config.active_view_capacity + self.config.passive_view_capacity)
            .max(ANSWERED_CAPACITY_MIN);
        while self.answered_neighbors.len() > capacity {
            // O(n) on an `IndexSet`, but n is at most `capacity` and this runs once per answer.
            self.answered_neighbors.shift_remove_index(0);
        }
    }

    /// Get the peer [`PeerInfo`] for a peer.
    fn peer_info(&self, id: &PI) -> PeerInfo<PI> {
        let data = self.peer_data.get(id).cloned();
        PeerInfo { id: *id, data }
    }

    fn insert_peer_info(&mut self, peer_info: PeerInfo<PI>, io: &mut impl IO<PI>) {
        if let Some(data) = peer_info.data {
            let old = self.peer_data.remove(&peer_info.id);
            let same = matches!(old, Some(old) if old == data);
            if !same && !data.0.is_empty() {
                io.push(OutEvent::PeerData(peer_info.id, data.clone()));
            }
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
            for node in shuffle.nodes {
                self.add_passive(node.id, node.data, io);
            }
            self.send_shuffle_reply(shuffle.origin, len, io);
            self.refill_when_alone(io);
        } else if let Some(node) = self
            .active_view
            .pick_random_without(&[&shuffle.origin, &from], &mut self.rng)
        {
            let message = Message::Shuffle(Shuffle {
                origin: shuffle.origin,
                nodes: shuffle.nodes,
                ttl: shuffle.ttl.next(),
            });
            io.push(OutEvent::SendMessage(*node, message));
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
        io.push(OutEvent::SendMessage(to, message));
    }

    fn on_shuffle_reply(&mut self, from: PI, message: ShuffleReply<PI>, io: &mut impl IO<PI>) {
        for node in message.nodes {
            self.add_passive(node.id, node.data, io);
        }
        // A node with no counted active peer asks with high priority, which the protocol does not
        // let a peer refuse, so no loop of refusals follows, and it does not wait for the timer of
        // a request that it made.
        if self.counted_active_len() == 0 {
            self.refill_when_alone(io);
            return;
        }
        // A peer that refuses our `Neighbor` request sends this reply before its `Disconnect`. The
        // next request waits for the timer of the refused one: when every passive peer is full,
        // a request at once makes a loop of refusals, one round trip each.
        if self.pending_neighbor_requests.contains(&from) {
            return;
        }
        self.refill_active_from_passive(&[], io);
    }

    /// A node with no counted active peer asks a passive peer at once, with high priority, which
    /// cannot be refused. The refill runs when the node loses its last active peer, and then the
    /// passive view can be empty: nothing else asks again, and the node waits for a link that never
    /// comes while shuffles fill its passive view. Call this after the passive view learns a peer.
    /// One high priority ask is in flight at a time (the refill step keeps that rule for every
    /// caller): while it is, a node that learns another peer does not ask it, since each such ask
    /// makes a full peer drop a link. The timer asks the next peer when the first does not answer.
    fn refill_when_alone(&mut self, io: &mut impl IO<PI>) {
        if self.counted_active_len() == 0 {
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
                ttl: self.config.shuffle_random_walk_length,
            };
            io.push(OutEvent::SendMessage(*node, Message::Shuffle(message)));
        }
        io.push(OutEvent::ScheduleTimer(
            self.config.shuffle_interval,
            Timer::DoShuffle,
        ));
    }

    fn passive_is_full(&self) -> bool {
        self.passive_view.len() >= self.config.passive_view_capacity
    }

    fn active_is_full(&self) -> bool {
        self.counted_active_len() >= self.config.active_view_capacity
    }

    /// A request to `peer` starts to wait for an answer. It returns `false` when one already
    /// waits (that request stays as it is). Together with `end_ask`, this is the only code that
    /// writes `pending_neighbor_requests`, so the set and the phase cannot drift apart.
    fn begin_ask(&mut self, peer: PI, origin: AskOrigin, high: bool) -> bool {
        if !self.pending_neighbor_requests.insert(peer) {
            return false;
        }
        let in_flight = match origin {
            AskOrigin::Application => {
                debug_assert!(!high, "a request of the application has low priority");
                InFlight::Application
            }
            AskOrigin::Protocol => InFlight::Protocol,
            AskOrigin::Refill if high => InFlight::Refill(AskPriority::High { held: false }),
            AskOrigin::Refill => InFlight::Refill(AskPriority::Low),
        };
        self.asks.entry(peer).or_default().phase = Phase::Awaiting(in_flight);
        self.check_ask(&peer);
        true
    }

    /// The request to `peer` stops waiting: an answer, a refusal, a close, an expiry or the last
    /// refill timer. It returns `None` when nothing was awaited, and else the kind of the request
    /// that ended (`None` inside when no record knew it). A hold ends with its request: a hold
    /// that outlived it would let a later ask of the same peer close a connection that the node
    /// never put off closing. `refusal`: the peer answered with a `Disconnect`; when the refused
    /// ask is a refill ask (or no record knows it) and a refill timer of the peer runs, the cooldown
    /// is set, and the refill skips the peer.
    fn end_ask(&mut self, peer: &PI, refusal: bool) -> Option<Option<InFlight>> {
        if !self.pending_neighbor_requests.remove(peer) {
            self.check_ask(peer);
            return None;
        }
        let ask = self.asks.entry(*peer).or_default();
        let ended = match ask.phase {
            Phase::Awaiting(in_flight) => Some(in_flight),
            // A test wrote the pending set without a record.
            Phase::Idle => None,
        };
        // The timer is the retry of a refill ask only: the refusal of another kind of ask is not
        // retried by the timer that an earlier refill ask left.
        let cooldown = refusal
            && !matches!(ended, Some(InFlight::Application | InFlight::Protocol))
            && self.request_timers.contains_key(peer);
        ask.phase = Phase::Idle;
        ask.cooldown |= cooldown;
        self.prune_ask(peer);
        self.check_ask(peer);
        Some(ended)
    }

    /// Whether a timer of the peer is left that can still end a request: a refill timer or an
    /// expiry of the application. This alone decides when the record of a peer ends.
    fn timers_outstanding(&self, peer: &PI) -> bool {
        self.request_timers.contains_key(peer)
            || self.asks.get(peer).is_some_and(|ask| ask.app_expiries > 0)
    }

    /// Drop the record of a peer when nothing is awaited and no timer is left.
    fn prune_ask(&mut self, peer: &PI) {
        let drop_it = self.asks.get(peer).is_some_and(|ask| {
            !matches!(ask.phase, Phase::Awaiting(_)) && !self.timers_outstanding(peer)
        });
        if drop_it {
            self.asks.remove(peer);
        }
    }

    /// One expiry timer of the application ran. It returns `true` for the last one of the peer.
    fn spend_app_expiry(&mut self, peer: &PI) -> bool {
        match self.asks.get_mut(peer) {
            Some(ask) if ask.app_expiries > 1 => {
                ask.app_expiries -= 1;
                false
            }
            Some(ask) => {
                ask.app_expiries = 0;
                true
            }
            None => true,
        }
    }

    /// The last expiry of the application for `peer` may end the awaited request when the
    /// application made it, or when no record says otherwise (a test can write the pending set
    /// directly). A request of the refill or of the protocol is not its to end.
    fn app_expiry_ends(&self, peer: &PI) -> bool {
        !matches!(
            self.asks.get(peer).map(|ask| ask.phase),
            Some(Phase::Awaiting(InFlight::Protocol | InFlight::Refill(_)))
        )
    }

    /// The last refill timer of `peer` may end the awaited request when the refill made it, or
    /// when no record says otherwise. A request of the application or of the protocol is not its
    /// to end: it belongs to an older ask whose timer is left.
    fn refill_timer_ends(&self, peer: &PI) -> bool {
        !matches!(
            self.asks.get(peer).map(|ask| ask.phase),
            Some(Phase::Awaiting(InFlight::Application | InFlight::Protocol))
        )
    }

    /// A request of the application or of the protocol waits for the answer of `peer`. A timer of
    /// the peer is then not its retry: it belongs to an older refill ask.
    fn awaits_non_refill(&self, peer: &PI) -> bool {
        matches!(
            self.asks.get(peer).map(|ask| ask.phase),
            Some(Phase::Awaiting(InFlight::Application | InFlight::Protocol))
        )
    }

    /// A refill ask with high priority waits for the answer of `peer`.
    fn awaits_high_answer(&self, peer: &PI) -> bool {
        matches!(
            self.asks.get(peer).map(|ask| ask.phase),
            Some(Phase::Awaiting(InFlight::Refill(AskPriority::High { .. })))
        )
    }

    /// The close of the connection of `peer` is put off for the High ask that waits for it.
    fn is_held(&self, peer: &PI) -> bool {
        matches!(
            self.asks.get(peer).map(|ask| ask.phase),
            Some(Phase::Awaiting(InFlight::Refill(AskPriority::High {
                held: true
            })))
        )
    }

    /// Put off the close of the connection of `peer`, because the answer to the High ask that
    /// waits for it comes on that connection.
    fn hold(&mut self, peer: &PI) {
        if let Some(PeerAsk {
            phase: Phase::Awaiting(InFlight::Refill(AskPriority::High { held })),
            ..
        }) = self.asks.get_mut(peer)
        {
            *held = true;
        }
    }

    /// A refill ask with high priority that its peer has not answered. A node has 1 at a time.
    fn high_ask_in_flight(&self) -> bool {
        self.asks.keys().any(|peer| self.awaits_high_answer(peer))
    }

    /// The set and the phase of a peer agree. A peer in the set with no record is allowed: a test
    /// can write the set directly.
    fn check_ask(&self, peer: &PI) {
        if let Some(ask) = self.asks.get(peer) {
            debug_assert_eq!(
                matches!(ask.phase, Phase::Awaiting(_)),
                self.pending_neighbor_requests.contains(peer),
                "the pending set and the phase of a peer must agree"
            );
        }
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
    /// If a peer is currently in the active view, or left on purpose, it will not be added.
    fn add_passive(&mut self, peer: PI, data: Option<PeerData>, io: &mut impl IO<PI>) {
        // Check before `insert_peer_info`: a peer in no view must not keep peer data.
        if self.left.contains(&peer) {
            return;
        }
        self.insert_peer_info((peer, data).into(), io);
        if self.active_view.contains(&peer) || self.passive_view.contains(&peer) || peer == self.me
        {
            return;
        }
        if self.passive_is_full() {
            self.passive_view.remove_random(&mut self.rng);
        }
        self.passive_view.insert(peer);
    }

    /// Remove a peer from the active view.
    ///
    /// If `reason` is [`RemovalReason::Random`], a [`Disconnect`] message will be sent to the peer.
    fn remove_active(&mut self, peer: &PI, reason: RemovalReason, io: &mut impl IO<PI>) {
        if let Some(idx) = self.active_view.get_index_of(peer) {
            let removed_peer = self.remove_active_by_index(idx, reason, io).unwrap();
            self.refill_active_from_passive(&[&removed_peer], io);
        }
    }

    fn refill_active_from_passive(&mut self, skip_peers: &[&PI], io: &mut impl IO<PI>) {
        let untimed = self
            .pending_neighbor_requests
            .iter()
            .filter(|peer| !self.request_timers.contains_key(*peer) || self.awaits_non_refill(peer))
            .count();
        let asked = untimed + self.request_timers.values().sum::<usize>();
        if self.counted_active_len() + asked >= self.config.active_view_capacity {
            return;
        }
        // "When a node p suspects that one of the nodes present in its active view has failed
        // (by either disconnecting or blocking), it selects a random node q from its passive view and
        // attempts to establish a TCP connection with q. If the connection fails to establish,
        // node q is considered failed and removed from p’s passive view; another node q′ is selected
        // at random and a new attempt is made. The procedure is repeated until a connection is established
        // with success." (p7)
        let mut skip_peers = skip_peers.to_vec();
        skip_peers.extend(self.pending_neighbor_requests.iter());
        // A peer that refused is not asked again before the timer of its ask ends: the timer is the
        // retry. A failed dial is not a refusal: the peer left the passive view, and a peer that a
        // shuffle teaches again is a new candidate.
        skip_peers.extend(
            self.asks
                .iter()
                .filter(|(_, ask)| ask.cooldown)
                .map(|(peer, _)| peer),
        );

        // An uncounted peer takes no slot, so a node with only such peers has no neighbor. It asks
        // with high priority, which a full peer must accept: with low priority every full peer
        // refuses, and the node stays alone.
        let priority = match self.counted_active_len() == 0 {
            true => Priority::High,
            false => Priority::Low,
        };
        if priority == Priority::High && self.high_ask_in_flight() {
            return;
        }
        if let Some(node) = self
            .passive_view
            .pick_random_without(&skip_peers, &mut self.rng)
            .copied()
        {
            self.send_neighbor(node, priority, AskOrigin::Refill, io);
            // schedule a timer that checks if the node replied with a neighbor message,
            // otherwise try again with another passive node.
            io.push(OutEvent::ScheduleTimer(
                self.config.neighbor_request_timeout,
                Timer::PendingNeighborRequest(node),
            ));
            *self.request_timers.entry(node).or_default() += 1;
        };
    }

    fn handle_pending_neighbor_timer(&mut self, peer: PI, io: &mut impl IO<PI>) {
        // A peer can hold 2 timers: an ask ended early (a refusal or a failed dial), and the node
        // asked the same peer again before the first timer ran out. The pending entry then belongs
        // to the second ask, and only its timer, the last one, ends it.
        let was_held = self.is_held(&peer);
        let last_timer = match self.request_timers.get_mut(&peer) {
            Some(timers) => {
                *timers -= 1;
                let last = *timers == 0;
                if last {
                    self.request_timers.remove(&peer);
                    // The retry that a refusal waited for is spent.
                    if let Some(ask) = self.asks.get_mut(&peer) {
                        ask.cooldown = false;
                    }
                }
                last
            }
            None => true,
        };
        if last_timer && self.refill_timer_ends(&peer) && self.end_ask(&peer, false).is_some() {
            self.passive_view.remove(&peer);
            // Only a connection that we hold closes here: the disconnect after a message of the
            // peer waited for this answer (see `handle_message`). A peer that sent nothing is a
            // dial that can still finish, and a `DisconnectPeer` would cancel it and drop the
            // queued `Neighbor`. A `Join` that waits for the peer takes the close to its expiry.
            if was_held && !self.active_view.contains(&peer) {
                match self.pending_joins.get_mut(&peer) {
                    Some(join) => join.peer_sent = true,
                    None => io.push(OutEvent::DisconnectPeer(peer)),
                }
            }
        }
        self.prune_ask(&peer);
        // Also when the peer already refused: its `Disconnect` took the entry, and this timer is
        // the retry (see `on_shuffle_reply`).
        self.refill_active_from_passive(&[], io);
    }

    fn remove_active_by_index(
        &mut self,
        peer_index: usize,
        reason: RemovalReason,
        io: &mut impl IO<PI>,
    ) -> Option<PI> {
        if let Some(peer) = self.active_view.remove_index(peer_index) {
            io.push(OutEvent::EmitEvent(Event::NeighborDown(peer)));

            match reason {
                // send a disconnect message, then close connection.
                RemovalReason::Random => self.send_disconnect(peer, true, false, io),
                // close connection without sending anything further.
                RemovalReason::DisconnectReceived { is_alive: _ } => {
                    io.push(OutEvent::DisconnectPeer(peer))
                }
                RemovalReason::ConnectionClosed => io.push(OutEvent::DisconnectPeer(peer)),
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
            }
            debug!(other = ?peer, "removed from active view, reason: {reason:?}");
            Some(peer)
        } else {
            None
        }
    }

    /// Remove a random peer that takes a slot from the active view.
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

    /// Add a peer to the active view.
    ///
    /// If the active view is currently full, a random peer will be removed first.
    /// Sends a Neighbor message to the peer. If high_priority is true, the peer
    /// may not deny the Neighbor request.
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
                self.send_neighbor(peer, priority, AskOrigin::Protocol, io);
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
        if self.active_view.insert(peer) {
            debug!(other = ?peer, "add to active view");
            io.push(OutEvent::EmitEvent(Event::NeighborUp(peer)));
            if reply {
                self.send_neighbor(peer, priority, AskOrigin::Protocol, io);
            }
        }
    }

    fn send_neighbor(
        &mut self,
        peer: PI,
        priority: Priority,
        origin: AskOrigin,
        io: &mut impl IO<PI>,
    ) {
        if self.begin_ask(peer, origin, priority == Priority::High) {
            let message = Message::Neighbor(Neighbor {
                priority,
                data: self.me_data.clone(),
            });
            io.push(OutEvent::SendMessage(peer, message));
        }
    }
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
mod tests {
    use std::collections::VecDeque;

    use rand::{rngs::ChaCha12Rng, SeedableRng};

    use super::*;
    use crate::proto::{topic, Event as TopicEvent};

    type Io = VecDeque<topic::OutEvent<u64>>;
    type TestState = State<u64, ChaCha12Rng>;

    fn state(me: u64) -> TestState {
        State::new(me, None, Config::default(), ChaCha12Rng::seed_from_u64(me))
    }

    fn with_active(me: u64, peers: &[u64]) -> TestState {
        let mut state = state(me);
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
                topic::OutEvent::SendMessage(to, topic::Message::Swarm(message)) => {
                    Some((*to, message.clone()))
                }
                _ => None,
            })
            .collect()
    }

    fn neighbor_ups(io: &Io) -> usize {
        io.iter()
            .filter(|e| matches!(e, topic::OutEvent::EmitEvent(TopicEvent::NeighborUp(_))))
            .count()
    }

    fn disconnect(alive: bool, left: bool) -> Message<u64> {
        Message::Disconnect(Disconnect { alive, left })
    }

    fn neighbor(priority: Priority) -> Message<u64> {
        Message::Neighbor(Neighbor {
            priority,
            data: None,
        })
    }

    fn forward_join(joiner: u64, ttl: u16) -> Message<u64> {
        Message::ForwardJoin(ForwardJoin {
            peer: PeerInfo {
                id: joiner,
                data: None,
            },
            ttl: Ttl(ttl),
        })
    }

    // The answer to a Neighbor request is a Neighbor message too, but nobody answers it. If it
    // is recorded as a pending request, the entry stays for the life of the link, and
    // the refill rule that counts pending requests stops short of the active view capacity.
    #[test]
    fn a_join_handshake_leaves_no_pending_neighbor_request() {
        let mut a = state(0);
        let mut b = state(1);
        let mut io = Io::new();
        let neighbor_to = |io: &Io, peer: u64| {
            sent(io)
                .into_iter()
                .find(|(to, message)| *to == peer && matches!(message, Message::Neighbor(_)))
                .map(|(_, message)| message)
                .expect("a Neighbor message")
        };

        // b joins a. a asks b for the link, and b answers.
        recv(&mut a, 1, Message::Join(None), &mut io);
        let request = neighbor_to(&io, 1);
        io.clear();
        recv(&mut b, 0, request, &mut io);
        let answer = neighbor_to(&io, 0);
        io.clear();
        recv(&mut a, 1, answer, &mut io);

        assert!(a.active_view.contains(&1) && b.active_view.contains(&0));
        assert!(
            a.pending_neighbor_requests.is_empty(),
            "a: {:?}",
            a.pending_neighbor_requests
        );
        assert!(
            b.pending_neighbor_requests.is_empty(),
            "b: {:?}",
            b.pending_neighbor_requests
        );
    }

    // A failed dial clears the pending request, and the next ForwardJoin asks again, so the peer
    // gets two Neighbor requests and answers both. The first answer ends the request of the
    // asking side; the second one finds no entry. Nobody answers an answer, so the exchange must
    // end. When a node forgets its own answer at once, no node holds an entry that tells it that
    // the next Neighbor is an answer, and each side answers the answer of the other for ever.
    #[test]
    fn two_requests_after_a_failed_dial_do_not_start_a_ping_pong() {
        let mut carol = state(0);
        let mut bob = state(1);
        let rendezvous = 2;
        let (mut carol_io, mut bob_io) = (Io::new(), Io::new());

        recv(&mut bob, rendezvous, forward_join(0, 0), &mut bob_io);
        bob.handle(InEvent::PeerDisconnected(0), &mut bob_io);
        recv(&mut bob, rendezvous, forward_join(0, 0), &mut bob_io);
        let requests: Vec<_> = sent(&bob_io)
            .into_iter()
            .filter(|(to, message)| *to == 0 && matches!(message, Message::Neighbor(_)))
            .collect();
        assert_eq!(requests.len(), 2, "bob asked carol twice");
        bob_io.clear();

        for (_, message) in requests {
            recv(&mut carol, 1, message, &mut carol_io);
        }
        let mut crossed = 0;
        let mut to_bob = sent(&carol_io);
        carol_io.clear();
        for _ in 0..200 {
            crossed += to_bob.len();
            for (_, message) in to_bob {
                recv(&mut bob, 0, message, &mut bob_io);
            }
            let to_carol = sent(&bob_io);
            bob_io.clear();
            crossed += to_carol.len();
            for (_, message) in to_carol {
                recv(&mut carol, 1, message, &mut carol_io);
            }
            to_bob = sent(&carol_io);
            carol_io.clear();
            if to_bob.is_empty() {
                break;
            }
        }
        assert!(
            crossed <= 4,
            "the exchange did not stop: {crossed} Neighbor messages crossed"
        );
    }

    // A second copy of a Neighbor request reaches a node after the link is up. Nobody answers
    // an answer, so the exchange must end.
    #[test]
    fn a_late_copy_of_a_neighbor_request_does_not_start_a_ping_pong() {
        let mut a = state(0);
        let mut b = state(1);
        let mut io = Io::new();
        let neighbor_to = |io: &Io, peer: u64| {
            sent(io)
                .into_iter()
                .find(|(to, message)| *to == peer && matches!(message, Message::Neighbor(_)))
                .map(|(_, message)| message)
                .expect("a Neighbor message")
        };

        recv(&mut a, 1, Message::Join(None), &mut io);
        let request = neighbor_to(&io, 1);
        io.clear();
        recv(&mut b, 0, request.clone(), &mut io);
        let answer = neighbor_to(&io, 0);
        io.clear();
        recv(&mut a, 1, answer, &mut io);

        recv(&mut b, 0, request, &mut io);
        let mut crossed = 0;
        let mut to_a = sent(&io);
        io.clear();
        for _ in 0..200 {
            crossed += to_a.len();
            for (_, message) in to_a {
                recv(&mut a, 1, message, &mut io);
            }
            let to_b = sent(&io);
            io.clear();
            crossed += to_b.len();
            for (_, message) in to_b {
                recv(&mut b, 0, message, &mut io);
            }
            to_a = sent(&io);
            io.clear();
            if to_a.is_empty() {
                break;
            }
        }
        assert!(
            crossed <= 4,
            "the exchange did not stop: {crossed} Neighbor messages crossed"
        );
    }

    // A renew (a ForwardJoin for a peer that is already in the active view) sends a Neighbor
    // that no entry tracks, so the active peer is not counted a second time as a request in
    // flight. A peer that answered us before reads the renew as an answer and sends nothing back.
    #[test]
    fn a_renew_of_an_active_peer_holds_no_pending_entry_and_gets_no_answer() {
        let mut a = state(0);
        let mut b = state(1);
        let rendezvous = 2;
        let mut io = Io::new();
        let neighbor_to = |io: &Io, peer: u64| {
            sent(io)
                .into_iter()
                .find(|(to, message)| *to == peer && matches!(message, Message::Neighbor(_)))
                .map(|(_, message)| message)
                .expect("a Neighbor message")
        };

        a.handle(InEvent::RequestNeighbors(vec![1]), &mut io);
        let request = neighbor_to(&io, 1);
        io.clear();
        recv(&mut b, 0, request, &mut io);
        let answer = neighbor_to(&io, 0);
        io.clear();
        recv(&mut a, 1, answer, &mut io);
        io.clear();
        assert!(a.active_view.contains(&1), "a holds b after the answer");
        assert!(a.pending_neighbor_requests.is_empty());

        recv(&mut a, rendezvous, forward_join(1, 0), &mut io);
        let renew = neighbor_to(&io, 1);
        io.clear();
        assert!(
            a.pending_neighbor_requests.is_empty(),
            "a renew must not wait in the pending set"
        );
        recv(&mut b, 0, renew, &mut io);
        assert!(
            sent(&io).is_empty(),
            "b answered the renew: {:?}",
            sent(&io)
        );
    }

    // The entry that an answer left outlives the link it belongs to when our connection to the peer
    // stays up with no Disconnect and no close, for example after the peer shed its side. Nothing
    // else drops it then, and a genuine request of the peer would be read as an answer: it would
    // get no Neighbor back, and the pair would be a half link.
    #[test]
    fn a_stale_answer_does_not_absorb_a_genuine_request_after_its_expiry() {
        let mut a = state(0);
        let mut io = Io::new();
        let answered_to_one = |io: &Io| {
            sent(io)
                .iter()
                .any(|(to, message)| *to == 1 && matches!(message, Message::Neighbor(_)))
        };

        recv(&mut a, 1, neighbor(Priority::High), &mut io);
        assert!(answered_to_one(&io), "a answers the first request");
        let expiries: Vec<_> = io
            .iter()
            .filter_map(|event| match event {
                topic::OutEvent::ScheduleTimer(after, topic::Timer::Swarm(timer))
                    if *after == NEIGHBOR_REQUEST_EXPIRY =>
                {
                    Some(timer.clone())
                }
                _ => None,
            })
            .collect();
        assert!(!expiries.is_empty(), "the answer schedules no expiry");
        io.clear();

        for timer in expiries {
            a.handle(InEvent::TimerExpired(timer), &mut io);
        }
        io.clear();
        recv(&mut a, 1, neighbor(Priority::High), &mut io);
        assert!(
            answered_to_one(&io),
            "the genuine request after the expiry got no answer: {:?}",
            sent(&io)
        );
    }

    // Three nodes are linked to each other, and a fourth one joins through the first. Its Join
    // starts a ForwardJoin walk, and the walk must end in a Neighbor request to the joiner from
    // a node that is not the one it joined through. No network: every message is delivered.
    #[test]
    fn a_joiner_gets_a_link_to_a_peer_that_it_did_not_join_through() {
        let (rendezvous, creator, a, joiner) = (0u64, 1u64, 2u64, 3u64);
        let mut nodes = [
            with_active(rendezvous, &[creator, a]),
            with_active(creator, &[rendezvous, a]),
            with_active(a, &[rendezvous, creator]),
            state(joiner),
        ];
        let mut io = Io::new();
        let mut queue: VecDeque<(u64, u64, Message<u64>)> = VecDeque::new();

        nodes[joiner as usize].handle(InEvent::RequestJoin(rendezvous), &mut io);
        queue.extend(
            sent(&io)
                .into_iter()
                .map(|(to, message)| (joiner, to, message)),
        );
        io.clear();
        let mut joiner_neighbors = 0;
        for _ in 0..200 {
            let Some((from, to, message)) = queue.pop_front() else {
                break;
            };
            if matches!(message, Message::Neighbor(_)) && (from == joiner || to == joiner) {
                joiner_neighbors += 1;
            }
            recv(&mut nodes[to as usize], from, message, &mut io);
            queue.extend(
                sent(&io)
                    .into_iter()
                    .map(|(next, message)| (to, next, message)),
            );
            io.clear();
        }

        let joiner_view = &nodes[joiner as usize].active_view;
        assert!(
            joiner_view.contains(&creator) || joiner_view.contains(&a),
            "the joiner is linked to {:?} only, after {joiner_neighbors} Neighbor messages",
            joiner_view.iter().collect::<Vec<_>>()
        );
        assert!(
            queue.is_empty(),
            "the exchange did not end: {} messages left",
            queue.len()
        );
        // A guard against a storm, and a count that is exact on purpose. The exchange has 4 Neighbor
        // messages that name the joiner, in this order. The contact node gives the walk at its end to
        // `a`, and the walk of the full length goes to the creator:
        //  1-2   the handshake: the request of the contact node and the answer of the joiner;
        //  3-4   the Neighbor request of `a`, the end of the short walk (ttl 0), and the answer of the
        //        joiner.
        // The walk of the creator (ttl 5 at `a`) adds none: `a` has a request to the joiner pending,
        // so it does not forward the walk. Before the contact node introduced the joiner the exchange
        // had 13 Neighbor messages: the walks went round the clique and made renews, and a change of
        // that cost shows here, and the table must be updated with it.
        assert_eq!(
            joiner_neighbors, 4,
            "{joiner_neighbors} Neighbor messages named the joiner"
        );
    }

    fn low_neighbor_requests(io: &Io) -> Vec<u64> {
        sent(io)
            .into_iter()
            .filter(|(_, message)| {
                matches!(
                    message,
                    Message::Neighbor(Neighbor {
                        priority: Priority::Low,
                        ..
                    })
                )
            })
            .map(|(to, _)| to)
            .collect()
    }

    #[test]
    fn request_neighbors_asks_with_low_priority_up_to_the_free_slots() {
        // Capacity 5, three neighbors: two free slots, so two requests of ten ids.
        let mut a = with_active(0, &[1, 2, 3]);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors((10..20).collect()), &mut io);

        assert_eq!(low_neighbor_requests(&io), vec![10, 11]);
        assert_eq!(sent(&io).len(), 2, "no Join and no other message");
        assert!(
            a.active_view.len() == 3,
            "a request does not add a neighbor"
        );
    }

    #[test]
    fn request_neighbors_skips_neighbors_pending_requests_and_left_peers() {
        let mut a = with_active(0, &[1]);
        a.left.insert(2);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![1, 2, 3]), &mut io);
        assert_eq!(low_neighbor_requests(&io), vec![3]);

        // 3 is pending now: a second call does not ask again, and asks 4 within the budget.
        io.clear();
        a.handle(InEvent::RequestNeighbors(vec![3, 4]), &mut io);
        assert_eq!(low_neighbor_requests(&io), vec![4]);
    }

    fn disconnects(io: &Io, peer: u64) -> usize {
        io.iter()
            .filter(|e| matches!(e, topic::OutEvent::DisconnectPeer(p) if *p == peer))
            .count()
    }

    // A peer that we sent a `Join` to is outside our active view until its `Neighbor` answer
    // comes. Another message from it before the answer (a `ShuffleReply` of an older shuffle) must
    // not disconnect it: the network layer would close the connection that carries the answer.
    #[test]
    fn a_message_before_the_answer_to_a_join_does_not_disconnect_the_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        io.clear();

        recv(
            &mut a,
            10,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );
        assert_eq!(disconnects(&io, 10), 0, "the Join waits for its answer");

        recv(&mut a, 10, neighbor(Priority::High), &mut io);
        assert!(a.active_view.contains(&10), "the answer makes the link");
        assert_eq!(disconnects(&io, 10), 0);
    }

    /// The one `JoinExpired` timer that `io` scheduled for `peer`, with its delay.
    fn join_timer(io: &Io, peer: u64) -> (Duration, Timer<u64>) {
        let mut timers: Vec<_> = io
            .iter()
            .filter_map(|event| match event {
                topic::OutEvent::ScheduleTimer(
                    after,
                    topic::Timer::Swarm(timer @ Timer::JoinExpired(p, _)),
                ) if *p == peer => Some((*after, timer.clone())),
                _ => None,
            })
            .collect();
        assert_eq!(timers.len(), 1, "one Join timer for {peer}");
        timers.remove(0)
    }

    fn expire(state: &mut TestState, timer: Timer<u64>, io: &mut Io) {
        state.handle(InEvent::TimerExpired(timer), io);
    }

    fn shuffle_reply() -> Message<u64> {
        Message::ShuffleReply(ShuffleReply::empty())
    }

    // The wait for the answer to a `Join` is bounded: at its expiry a peer that sent a message
    // while it waited is disconnected, as that message would have done. A peer that answered
    // stays.
    #[test]
    fn an_unanswered_join_disconnects_the_peer_at_its_expiry() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        a.handle(InEvent::RequestJoin(11), &mut io);
        let (after, timer_10) = join_timer(&io, 10);
        let (_, timer_11) = join_timer(&io, 11);
        assert_eq!(after, JOIN_EXPIRY);
        recv(&mut a, 10, shuffle_reply(), &mut io);
        recv(&mut a, 11, neighbor(Priority::High), &mut io);
        io.clear();

        expire(&mut a, timer_10, &mut io);
        expire(&mut a, timer_11, &mut io);

        assert_eq!(
            disconnects(&io, 10),
            1,
            "no answer: the peer is disconnected"
        );
        assert_eq!(disconnects(&io, 11), 0, "the peer answered: the link stays");
        assert!(a.active_view.contains(&11));
        assert!(a.pending_joins.is_empty());
    }

    // A peer that sent nothing while its `Join` waited is not disconnected at the expiry: the
    // dial that carries the `Join` can still be running (a relay path can take longer than the
    // expiry), and the disconnect would drop it.
    #[test]
    fn the_expiry_keeps_the_dial_of_a_peer_that_sent_nothing() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        let (_, timer) = join_timer(&io, 10);
        io.clear();

        expire(&mut a, timer, &mut io);

        assert_eq!(disconnects(&io, 10), 0, "the dial of the Join stays");
        assert!(a.pending_joins.is_empty(), "the wait ends");
    }

    // A `Join` sent again while the first one waits keeps the disconnect that a message of the
    // peer put off to the expiry: the peer is still outside the active view, and the new wait
    // must not forget it.
    #[test]
    fn a_join_sent_again_keeps_the_disconnect_put_off_to_the_expiry() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        recv(&mut a, 10, shuffle_reply(), &mut io);
        io.clear();
        a.handle(InEvent::RequestJoin(10), &mut io);
        let (_, newer) = join_timer(&io, 10);
        io.clear();

        expire(&mut a, newer, &mut io);

        assert_eq!(
            disconnects(&io, 10),
            1,
            "the put-off disconnect comes at the expiry of the new Join"
        );
    }

    // A `Join` sent again after a failed dial starts a new dial, and that dial can take longer than
    // the expiry on a relay path. The failed dial does not carry over: only a message of the peer
    // does, so the new `Join` keeps its slow dial at the expiry.
    #[test]
    fn a_join_sent_again_after_a_failed_dial_keeps_its_slow_dial() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        a.handle(InEvent::DialFailed(10), &mut io);
        io.clear();
        a.handle(InEvent::RequestJoin(10), &mut io);
        let (_, newer) = join_timer(&io, 10);
        io.clear();

        expire(&mut a, newer, &mut io);

        assert_eq!(disconnects(&io, 10), 0, "the dial of the new Join stays");
    }

    // A failed dial comes only for a peer that has no connection at the IO layer, so the
    // connection of a message that the peer sent before is closed. A `Join` sent again after it
    // starts a new dial, and the old message must not cut that dial at the expiry.
    #[test]
    fn a_failed_dial_ends_what_an_earlier_message_of_the_peer_put_off() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        recv(&mut a, 10, shuffle_reply(), &mut io);
        a.handle(InEvent::DialFailed(10), &mut io);
        io.clear();
        a.handle(InEvent::RequestJoin(10), &mut io);
        let (_, newer) = join_timer(&io, 10);
        io.clear();

        expire(&mut a, newer, &mut io);

        assert_eq!(disconnects(&io, 10), 0, "the dial of the new Join stays");
    }

    // A leave of a peer whose `Join` waits disconnects the peer, so that the IO layer drops the
    // `Join` that it still holds for the dial. The protocol forgets the `Join`, and without the
    // disconnect a dial that connects later would deliver it to a peer that we left.
    #[test]
    fn a_leave_of_a_peer_whose_join_waits_disconnects_it() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        io.clear();

        a.handle(InEvent::Leave(vec![10]), &mut io);

        assert_eq!(
            disconnects(&io, 10),
            1,
            "the IO layer drops the waiting Join"
        );
        assert!(a.pending_joins.is_empty());
    }

    // The timer of an older `Join` does not end the wait of a newer `Join` to the same peer
    // (leave, then join again within the expiry).
    #[test]
    fn an_older_join_timer_does_not_end_a_newer_join() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        let (_, older) = join_timer(&io, 10);
        a.handle(InEvent::Leave(vec![10]), &mut io);
        io.clear();
        a.handle(InEvent::RequestJoin(10), &mut io);
        let (_, newer) = join_timer(&io, 10);

        expire(&mut a, older, &mut io);
        io.clear();
        recv(&mut a, 10, shuffle_reply(), &mut io);
        assert_eq!(disconnects(&io, 10), 0, "the newer Join still waits");

        expire(&mut a, newer, &mut io);
        assert_eq!(disconnects(&io, 10), 1, "its own timer ends it");
    }

    // A failed dial keeps a waiting `Join` waiting: the IO layer keeps the `Join` for a
    // connection that the peer opens to us, and a message on that connection before the
    // `Neighbor` must not disconnect the peer. At the expiry the peer is disconnected, so that the
    // IO layer drops the queue. A failed dial without a waiting `Join` disconnects at once.
    #[test]
    fn a_failed_dial_keeps_a_waiting_join() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(10), &mut io);
        a.handle(InEvent::RequestJoin(11), &mut io);
        let (_, timer_11) = join_timer(&io, 11);
        io.clear();

        a.handle(InEvent::DialFailed(10), &mut io);
        recv(&mut a, 10, shuffle_reply(), &mut io);
        assert_eq!(disconnects(&io, 10), 0, "the Join of 10 still waits");
        recv(&mut a, 10, neighbor(Priority::High), &mut io);
        assert!(a.active_view.contains(&10), "the answer makes the link");

        a.handle(InEvent::DialFailed(11), &mut io);
        assert_eq!(disconnects(&io, 11), 0);
        expire(&mut a, timer_11, &mut io);
        assert_eq!(disconnects(&io, 11), 1, "the expiry drops the kept queue");

        a.handle(InEvent::DialFailed(12), &mut io);
        assert_eq!(disconnects(&io, 12), 1, "no Join waits: disconnect at once");
    }

    #[test]
    fn request_neighbors_sends_nothing_when_the_active_view_is_full() {
        let mut a = with_active(0, &[1, 2, 3, 4, 5]);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![10, 11]), &mut io);
        assert!(sent(&io).is_empty());
    }

    #[test]
    fn request_neighbors_sets_no_refill_timer() {
        // A failed dial clears the pending request through `PeerDisconnected`, and the
        // application asks again later. A refill timer here would also take a peer from the
        // passive view. The only timer is the expiry of the pending entry.
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![10]), &mut io);
        assert!(!io.iter().any(|event| matches!(
            event,
            topic::OutEvent::ScheduleTimer(
                _,
                topic::Timer::Swarm(Timer::PendingNeighborRequest(_))
            )
        )));
        let expiries: Vec<_> = io
            .iter()
            .filter_map(|event| match event {
                topic::OutEvent::ScheduleTimer(
                    after,
                    topic::Timer::Swarm(Timer::NeighborRequestExpired(peer)),
                ) => Some((*after, *peer)),
                _ => None,
            })
            .collect();
        assert_eq!(expiries, vec![(NEIGHBOR_REQUEST_EXPIRY, 10)]);
        a.handle(InEvent::PeerDisconnected(10), &mut io);
        assert!(a.pending_neighbor_requests.is_empty());
    }

    // A lone node holds only an uncounted peer (the rendezvous). A shuffle from it teaches the node
    // 2 peers and starts 1 high priority ask. The uncounted peer then disconnects, and the removal
    // runs the refill. One ask is in flight, so the refill asks no second peer: each high priority
    // ask makes a full peer drop a link, and 1 link is enough.
    #[test]
    fn a_lone_node_with_an_ask_in_flight_asks_no_second_peer_when_its_uncounted_peer_leaves() {
        let rendezvous = 100;
        let mut a = with_active(0, &[rendezvous]);
        let mut io = Io::new();
        a.handle(InEvent::UncountedPeers(vec![rendezvous]), &mut io);
        recv(
            &mut a,
            rendezvous,
            shuffle_of(rendezvous, &[2, 3], 0),
            &mut io,
        );
        assert_eq!(high_neighbors(&io).len(), 1, "the shuffle starts 1 ask");
        io.clear();

        recv(&mut a, rendezvous, disconnect(true, false), &mut io);

        let second = high_neighbors(&io);
        assert_eq!(
            second.len(),
            0,
            "an ask is in flight: the removal of the uncounted peer asks no second peer, got 1 or more: {second:?}"
        );
    }

    // A lone node holds as many unanswered low priority requests as its active view has slots. A
    // reply of one of them teaches it a passive peer, and the budget is full, so no ask goes out.
    // When a request expires with no link, the node runs the refill step again and asks that peer
    // with high priority. Without it, the node waits for the application.
    #[test]
    fn a_lone_node_asks_a_passive_peer_when_a_request_expires_with_no_link() {
        let mut a = state(0);
        let mut io = Io::new();
        let cap = a.config.active_view_capacity;
        let asked: Vec<u64> = (1..=cap as u64).collect();
        a.handle(InEvent::RequestNeighbors(asked.clone()), &mut io);
        assert_eq!(low_neighbor_requests(&io), asked, "the budget is full");
        io.clear();
        recv(
            &mut a,
            1,
            Message::ShuffleReply(ShuffleReply {
                nodes: vec![PeerInfo { id: 99, data: None }],
            }),
            &mut io,
        );
        assert!(
            high_neighbors(&io).is_empty(),
            "the budget is full: no ask yet"
        );
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(1)),
            &mut io,
        );

        assert_eq!(
            high_neighbors(&io),
            vec![99],
            "the request ended with no link: the lone node asks the passive peer"
        );
    }

    #[test]
    fn an_expired_request_stops_being_pending_and_changes_nothing_else() {
        let mut a = with_active(0, &[1]);
        a.passive_view.insert(20);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![10]), &mut io);
        assert!(a.pending_neighbor_requests.contains(&10));
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(10)),
            &mut io,
        );

        assert!(a.pending_neighbor_requests.is_empty());
        assert!(
            a.passive_view.contains(&20),
            "the passive view is untouched"
        );
        assert!(sent(&io).is_empty(), "no refill: nothing is sent");
        // The application can ask again.
        a.handle(InEvent::RequestNeighbors(vec![10]), &mut io);
        assert_eq!(low_neighbor_requests(&io), vec![10]);
    }

    #[test]
    fn crossing_requests_link_both_sides_with_no_third_message() {
        // a and b ask each other for a link at the same time. Each takes the request of the
        // other as the answer to its own, so both link, and nobody sends a third message.
        let mut a = state(0);
        let mut b = state(1);
        let (mut io_a, mut io_b) = (Io::new(), Io::new());
        a.handle(InEvent::RequestNeighbors(vec![1]), &mut io_a);
        b.handle(InEvent::RequestNeighbors(vec![0]), &mut io_b);
        let to_b = low_neighbor_requests(&io_a);
        let to_a = low_neighbor_requests(&io_b);
        assert_eq!((to_b, to_a), (vec![1], vec![0]));
        let (request_of_a, request_of_b) = (sent(&io_a).remove(0).1, sent(&io_b).remove(0).1);
        io_a.clear();
        io_b.clear();

        recv(&mut b, 0, request_of_a, &mut io_b);
        recv(&mut a, 1, request_of_b, &mut io_a);

        assert!(a.active_view.contains(&1) && b.active_view.contains(&0));
        assert!(
            sent(&io_a).is_empty() && sent(&io_b).is_empty(),
            "no third message"
        );
        assert!(a.pending_neighbor_requests.is_empty());
        assert!(b.pending_neighbor_requests.is_empty());
    }

    /// Delivers what the states 0 (`a`) and 1 (`b`) send to each other, until nothing is left.
    /// Returns the number of messages delivered, or `None` if more than `limit` rounds were needed.
    fn settle(
        a: &mut TestState,
        b: &mut TestState,
        io_a: &mut Io,
        io_b: &mut Io,
        limit: usize,
    ) -> Option<usize> {
        let mut delivered = 0;
        for _ in 0..limit {
            let to_b: Vec<_> = sent(io_a)
                .into_iter()
                .filter(|(to, _)| *to == 1)
                .map(|(_, message)| message)
                .collect();
            let to_a: Vec<_> = sent(io_b)
                .into_iter()
                .filter(|(to, _)| *to == 0)
                .map(|(_, message)| message)
                .collect();
            io_a.clear();
            io_b.clear();
            if to_a.is_empty() && to_b.is_empty() {
                return Some(delivered);
            }
            for message in to_b {
                delivered += 1;
                recv(b, 0, message, io_b);
            }
            for message in to_a {
                delivered += 1;
                recv(a, 1, message, io_a);
            }
        }
        None
    }

    #[test]
    fn one_request_costs_two_messages() {
        let mut a = state(0);
        let mut b = state(1);
        let (mut io_a, mut io_b) = (Io::new(), Io::new());
        a.handle(InEvent::RequestNeighbors(vec![1]), &mut io_a);

        let delivered = settle(&mut a, &mut b, &mut io_a, &mut io_b, 20);

        assert_eq!(delivered, Some(2), "the request and its answer");
        assert!(a.active_view.contains(&1) && b.active_view.contains(&0));
    }

    #[test]
    fn crossing_requests_settle_with_at_most_one_extra_message() {
        let mut a = state(0);
        let mut b = state(1);
        let (mut io_a, mut io_b) = (Io::new(), Io::new());
        a.handle(InEvent::RequestNeighbors(vec![1]), &mut io_a);
        b.handle(InEvent::RequestNeighbors(vec![0]), &mut io_b);

        let delivered = settle(&mut a, &mut b, &mut io_a, &mut io_b, 20);

        assert!(a.active_view.contains(&1) && b.active_view.contains(&0));
        let delivered = delivered.expect("the exchange ends");
        assert!(
            delivered <= 3,
            "two requests and at most one extra message: {delivered}"
        );
    }

    #[test]
    fn a_crossing_request_that_is_lost_still_links_both_sides() {
        // a and b ask each other at once. The request of a never arrives (its connection was
        // the loser of a crossing, and was closed unread). b's request does arrive, and a
        // reads it as the answer to its own.
        let mut a = state(0);
        let mut b = state(1);
        let (mut io_a, mut io_b) = (Io::new(), Io::new());
        a.handle(InEvent::RequestNeighbors(vec![1]), &mut io_a);
        b.handle(InEvent::RequestNeighbors(vec![0]), &mut io_b);
        io_a.clear();
        let request_of_b = sent(&io_b).remove(0).1;
        io_b.clear();

        recv(&mut a, 1, request_of_b, &mut io_a);
        let delivered = settle(&mut a, &mut b, &mut io_a, &mut io_b, 20);
        assert!(delivered.is_some(), "the exchange ends");
        // b still waits for an answer that will not come. Its request expires, and the
        // application asks again: a holds b and answers, and b reads that as the answer.
        assert!(b.pending_neighbor_requests.contains(&0));
        b.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(0)),
            &mut io_b,
        );
        b.handle(InEvent::RequestNeighbors(vec![0]), &mut io_b);
        let delivered = settle(&mut a, &mut b, &mut io_a, &mut io_b, 20);

        assert!(delivered.is_some(), "the exchange ends");
        assert!(
            a.active_view.contains(&1) && b.active_view.contains(&0),
            "a holds b: {}, b holds a: {}",
            a.active_view.contains(&1),
            b.active_view.contains(&0)
        );
    }

    #[test]
    fn a_late_answer_to_a_request_still_links_the_pair() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![10]), &mut io);
        io.clear();
        recv(&mut a, 10, neighbor(Priority::Low), &mut io);
        assert!(a.active_view.contains(&10));
        assert_eq!(neighbor_ups(&io), 1);
        assert!(a.pending_neighbor_requests.is_empty());
    }

    #[test]
    fn a_refused_request_keeps_the_peer_in_the_passive_view() {
        let mut a = state(0);
        a.passive_view.insert(10);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![10]), &mut io);
        recv(&mut a, 10, disconnect(true, false), &mut io);
        assert!(a.active_view.is_empty());
        assert!(a.pending_neighbor_requests.is_empty());
        assert!(a.passive_view.contains(&10));
    }

    #[test]
    fn disconnect_wire_format_is_unchanged() {
        let bytes = |alive, left| postcard::to_stdvec(&Disconnect { alive, left }).unwrap();
        assert_eq!(bytes(true, false), [1, 0]);
        assert_eq!(bytes(false, true), [0, 1]);
    }

    #[test]
    fn leave_tombstones_a_peer_that_is_only_in_the_passive_view() {
        let mut a = state(0);
        a.passive_view.insert(1);
        let mut io = Io::new();
        a.handle(InEvent::Leave(vec![1]), &mut io);
        assert!(a.left.contains(&1));
        assert!(!a.passive_view.contains(&1));
        assert!(sent(&io).is_empty());
    }

    #[test]
    fn leave_sends_a_left_disconnect_and_keeps_other_neighbors() {
        let mut a = with_active(0, &[1, 2]);
        let mut io = Io::new();
        a.handle(InEvent::Leave(vec![1]), &mut io);
        assert!(sent(&io).contains(&(1, disconnect(false, true))));
        assert!(a.active_view.contains(&2));
        assert!(!a.active_view.contains(&1));
    }

    #[test]
    fn neighbor_request_from_a_left_peer_is_refused_even_with_high_priority() {
        let mut a = state(0);
        a.passive_view.insert(1);
        let mut io = Io::new();
        a.handle(InEvent::Leave(vec![1]), &mut io);
        io.clear();
        recv(&mut a, 1, neighbor(Priority::High), &mut io);
        assert!(!a.active_view.contains(&1));
        assert!(sent(&io).contains(&(1, disconnect(false, true))));
        assert_eq!(neighbor_ups(&io), 0);
    }

    #[test]
    fn received_left_disconnect_tombstones_and_forgets_the_peer() {
        let mut b = with_active(1, &[0, 2]);
        b.passive_view.insert(3);
        b.peer_data.insert(0, PeerData::new(vec![1]));
        let mut io = Io::new();
        recv(&mut b, 0, disconnect(false, true), &mut io);
        assert!(b.left.contains(&0));
        assert!(!b.active_view.contains(&0));
        assert!(!b.passive_view.contains(&0));
        assert!(!b.peer_data.contains_key(&0));
    }

    #[test]
    fn refused_high_priority_neighbor_is_healed_by_a_join_in_one_flow() {
        let mut a = with_active(0, &[1]);
        let mut io = Io::new();
        a.handle(InEvent::Leave(vec![1]), &mut io);
        io.clear();

        // The peer asks for a link with high priority, as an isolated node does.
        recv(&mut a, 1, neighbor(Priority::High), &mut io);
        assert!(a.active_view.is_empty());
        assert!(sent(&io).contains(&(1, disconnect(false, true))));

        // The same peer sends a Join. The link comes back and a Neighbor works again.
        recv(&mut a, 1, Message::Join(None), &mut io);
        assert!(a.active_view.contains(&1));
        assert!(a.left.is_empty());
    }

    #[test]
    fn plain_disconnect_does_not_tombstone() {
        let mut b = with_active(1, &[0]);
        let mut io = Io::new();
        recv(&mut b, 0, disconnect(false, false), &mut io);
        assert!(b.left.is_empty());
        recv(&mut b, 0, neighbor(Priority::High), &mut io);
        assert!(b.active_view.contains(&0));
    }

    #[test]
    fn shuffle_reply_naming_a_left_peer_adds_neither_view_nor_peer_data() {
        let mut b = with_active(1, &[2]);
        let mut io = Io::new();
        recv(&mut b, 2, disconnect(false, true), &mut io);
        recv(&mut b, 3, disconnect(false, true), &mut io);
        let reply = Message::ShuffleReply(ShuffleReply {
            nodes: vec![
                PeerInfo {
                    id: 2,
                    data: Some(PeerData::new(vec![1, 2, 3])),
                },
                PeerInfo { id: 4, data: None },
            ],
        });
        recv(&mut b, 5, reply, &mut io);
        assert!(!b.passive_view.contains(&2));
        assert!(!b.peer_data.contains_key(&2));
        assert!(b.passive_view.contains(&4));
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
            disconnect(true, false),
        ]
    }

    /// The count of the peer data that a node with 2 neighbors tells the application, and of the peer data in the
    /// messages that it sends. It has data of its own, receives each message kind, joins 2 peers, and then each of its timers ends.
    fn peer_data_told_and_sent(carry: bool) -> (usize, usize) {
        use n0_future::time::Instant;

        use crate::proto::{InEvent, Message as TopicMessage, OutEvent, State, TopicId};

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
            out.extend(node.handle(event, Instant::now(), None));
        }
        let timers: Vec<_> = out
            .iter()
            .filter_map(|event| match event {
                OutEvent::ScheduleTimer(_, timer) => Some(timer.clone()),
                _ => None,
            })
            .collect();
        for timer in timers {
            out.extend(node.handle(InEvent::TimerExpired(timer), Instant::now(), None));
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

    fn forward_joins_of(io: &Io, joiner: u64) -> Vec<u64> {
        sent(io)
            .into_iter()
            .filter_map(|(to, message)| match message {
                Message::ForwardJoin(forward) if forward.peer.id == joiner => Some(to),
                _ => None,
            })
            .collect()
    }

    // A joiner that waits for a slow link sends its `Join` again and again, and the copies arrive
    // together. The walk of a `Join` puts the joiner into the views of the swarm. The first
    // `Join` ran it, so a copy that finds the joiner active answers the joiner and starts no walk.
    #[test]
    fn a_repeated_join_of_an_active_peer_starts_no_forward_join() {
        let mut contact = with_active(0, &[2, 3]);
        let mut io = Io::new();

        recv(&mut contact, 1, Message::Join(None), &mut io);
        let mut first = forward_joins_of(&io, 1);
        first.sort_unstable();
        assert_eq!(
            first,
            vec![2, 3],
            "the first Join starts a walk to each other neighbor"
        );
        io.clear();

        recv(&mut contact, 1, Message::Join(None), &mut io);
        assert!(
            forward_joins_of(&io, 1).is_empty(),
            "a repeated Join starts no walk: {:?}",
            sent(&io)
        );
        assert!(contact.active_view.contains(&1));
    }

    // The peer that a `Join` brought in dies before it answers our `Neighbor` request. The request
    // stays pending, because only an answer or a lost connection clears it, and the connection of
    // a peer that died with no close lasts until the idle timeout. The peer starts again and sends
    // a new `Join` on a new connection. That `Join` must get its answer, or the restarted peer
    // waits for a link that does not come.
    #[test]
    fn a_join_of_an_active_peer_with_an_unanswered_request_is_answered() {
        let mut contact = state(0);
        let mut io = Io::new();
        recv(&mut contact, 1, Message::Join(None), &mut io);
        io.clear();

        recv(&mut contact, 1, Message::Join(None), &mut io);

        assert!(
            sent(&io)
                .iter()
                .any(|(to, message)| *to == 1 && matches!(message, Message::Neighbor(_))),
            "the second Join gets a Neighbor message: {:?}",
            sent(&io)
        );
    }

    // The rule above must not hide the walk of a joiner that came back: once the connection of the
    // peer was lost, the peer is not active, and its next `Join` is a first `Join` again.
    #[test]
    fn a_join_of_a_peer_that_was_dropped_starts_a_walk() {
        let mut contact = with_active(0, &[2, 3]);
        let mut io = Io::new();
        recv(&mut contact, 1, Message::Join(None), &mut io);
        io.clear();

        contact.handle(InEvent::PeerDisconnected(1), &mut io);
        assert!(!contact.active_view.contains(&1));
        io.clear();

        recv(&mut contact, 1, Message::Join(None), &mut io);
        let mut again = forward_joins_of(&io, 1);
        again.sort_unstable();
        assert_eq!(again, vec![2, 3], "a Join after the drop starts a walk");
    }

    #[test]
    fn forward_join_for_a_left_joiner_is_passed_on_while_the_ttl_lasts() {
        let mut b = with_active(1, &[2, 3]);
        let mut io = Io::new();
        recv(&mut b, 0, disconnect(false, true), &mut io);
        io.clear();
        recv(&mut b, 2, forward_join(0, 3), &mut io);
        // No Neighbor to the joiner, and the walk goes on to the other neighbor.
        assert_eq!(sent(&io), vec![(3, forward_join(0, 2))]);

        // At ttl 0 the walk ends here.
        io.clear();
        recv(&mut b, 2, forward_join(0, 0), &mut io);
        assert!(sent(&io).is_empty());
        assert!(!b.pending_neighbor_requests.contains(&0));
    }

    /// Three nodes, each with the other two active, all holding the tombstone of the joiner.
    #[test]
    fn forward_join_walk_ends_when_every_node_holds_the_tombstone() {
        let mut nodes: Vec<TestState> = (1..=3)
            .map(|me| {
                let others: Vec<u64> = (1..=3).filter(|p| *p != me).collect();
                let mut node = with_active(me, &others);
                node.left.insert(9);
                node
            })
            .collect();
        let mut in_flight = vec![(1u64, 2u64, forward_join(9, 6))];
        let mut sends = 0;
        while let Some((from, to, message)) = in_flight.pop() {
            sends += 1;
            assert!(sends <= 20, "the walk does not end");
            let mut io = Io::new();
            recv(&mut nodes[to as usize - 1], from, message, &mut io);
            for (next, message) in sent(&io) {
                in_flight.push((to, next, message));
            }
        }
        assert!(sends <= 7, "one send per ttl step at most, got {sends}");
    }

    #[test]
    fn forward_join_for_a_left_joiner_is_dropped_without_another_neighbor() {
        let mut b = with_active(1, &[2]);
        let mut io = Io::new();
        recv(&mut b, 0, disconnect(false, true), &mut io);
        io.clear();
        recv(&mut b, 2, forward_join(0, 0), &mut io);
        assert!(sent(&io).is_empty());
        assert!(!b.pending_neighbor_requests.contains(&0));
    }

    #[test]
    fn join_from_either_side_clears_the_tombstone() {
        // The leaver rejoins.
        let mut b = with_active(1, &[0]);
        let mut io = Io::new();
        recv(&mut b, 0, disconnect(false, true), &mut io);
        assert!(b.left.contains(&0));
        recv(&mut b, 0, Message::Join(None), &mut io);
        assert!(b.left.is_empty());
        assert!(b.active_view.contains(&0));

        // The side that left asks for the link again.
        let mut a = with_active(0, &[1]);
        a.handle(InEvent::Leave(vec![1]), &mut io);
        assert!(a.left.contains(&1));
        io.clear();
        a.handle(InEvent::RequestJoin(1), &mut io);
        assert!(a.left.is_empty());
        assert!(sent(&io)
            .iter()
            .any(|(to, m)| *to == 1 && matches!(m, Message::Join(_))));
    }

    #[test]
    fn tombstones_are_bounded_and_the_oldest_goes_first() {
        let config = Config {
            passive_view_capacity: 2,
            ..Default::default()
        };
        let mut a = State::new(0u64, None, config, ChaCha12Rng::seed_from_u64(0));
        let mut io = Io::new();
        a.handle(InEvent::Leave((1..=20).collect()), &mut io);
        assert_eq!(a.left.len(), 16);
        assert!(!a.left.contains(&1));
        assert!(a.left.contains(&20));
    }

    #[test]
    fn the_uncounted_peers_are_bounded_and_the_last_naming_replaces_the_set() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::UncountedPeers((1..=100).collect()), &mut io);
        assert_eq!(a.uncounted.len(), MAX_UNCOUNTED_PEERS);
        assert!(a.uncounted.contains(&1), "the first of the list are kept");
        assert!(!a.uncounted.contains(&100));

        a.handle(InEvent::UncountedPeers(vec![7]), &mut io);
        assert_eq!(
            a.uncounted,
            HashSet::from([7]),
            "the new set replaces the old"
        );
    }

    /// Sends the messages of `asker` to the full peers in `fulls` and carries each answer back
    /// into `asker_io`. Returns how many `Neighbor` requests were among the messages.
    fn carry(
        asker: &mut TestState,
        fulls: &mut [TestState],
        out: Vec<(u64, Message<u64>)>,
        asker_io: &mut Io,
    ) -> usize {
        let mut requests = 0;
        for (to, message) in out {
            if matches!(message, Message::Neighbor(_)) {
                requests += 1;
            }
            let Some(peer) = fulls.iter_mut().find(|peer| peer.me == to) else {
                continue;
            };
            let mut peer_io = Io::new();
            recv(peer, asker.me, message, &mut peer_io);
            for (dest, answer) in sent(&peer_io) {
                if dest == asker.me {
                    recv(asker, to, answer, asker_io);
                }
            }
        }
        requests
    }

    /// Sends the requests of `asker` to the full peers in `fulls` and carries each answer back,
    /// for at most `limit` rounds. Returns how many `Neighbor` requests `asker` sent.
    fn count_neighbor_requests(
        asker: &mut TestState,
        fulls: &mut [TestState],
        limit: usize,
    ) -> usize {
        let mut asker_io = Io::new();
        asker.refill_active_from_passive(&[], &mut asker_io);
        let mut requests = 0;
        for _ in 0..limit {
            let out = sent(&asker_io);
            asker_io.clear();
            if out.is_empty() {
                break;
            }
            requests += carry(asker, fulls, out, &mut asker_io);
        }
        requests
    }

    /// A state with an active view of `slots`, as a mesh of `max_peers` `slots` has.
    fn with_slots(me: u64, slots: usize, active: &[u64]) -> TestState {
        let config = Config {
            active_view_capacity: slots,
            ..Config::default()
        };
        let mut state = State::new(me, None, config, ChaCha12Rng::seed_from_u64(me));
        for peer in active {
            state.active_view.insert(*peer);
        }
        state
    }

    /// Peers that hold each other, so that every one of them is full: `slots` + 1 of them.
    fn full_peers(first: u64, slots: usize) -> Vec<TestState> {
        let ids: Vec<u64> = (first..first + slots as u64 + 1).collect();
        ids.iter()
            .map(|me| {
                let others: Vec<u64> = ids.iter().copied().filter(|id| id != me).collect();
                with_slots(*me, slots, &others)
            })
            .collect()
    }

    /// A node whose only link is an uncounted peer has no neighbor. It asks with `High` priority,
    /// so that a full peer makes room. With `Low`, every full peer refuses, and each refusal
    /// starts the next request at once: the pair loops until a slot frees.
    #[test]
    fn a_node_with_only_uncounted_links_asks_for_a_neighbor_with_high_priority() {
        let mut asker = with_slots(1, 2, &[100]);
        asker.uncounted.insert(100);
        asker.passive_view.insert(2);
        let mut io = Io::new();
        asker.refill_active_from_passive(&[], &mut io);
        let asked = sent(&io);
        assert!(
            matches!(
                asked.as_slice(),
                [(
                    2,
                    Message::Neighbor(Neighbor {
                        priority: Priority::High,
                        ..
                    })
                )]
            ),
            "{asked:?}"
        );
    }

    #[test]
    fn a_node_with_only_uncounted_links_does_not_loop_against_full_peers() {
        let mut asker = with_slots(1, 2, &[100]);
        asker.uncounted.insert(100);
        let mut fulls = full_peers(2, 2);
        for peer in &fulls {
            asker.passive_view.insert(peer.me);
        }
        let requests = count_neighbor_requests(&mut asker, &mut fulls, 100);
        assert!(requests < 10, "{requests} requests in 100 rounds");
        assert!(asker.counted_active_len() >= 1, "the node found a neighbor");
    }

    /// A node with a counted link and room for more asks a full peer. The refusal does not start
    /// the next request at once: with an active view of three, the request in flight does not fill
    /// the cap, so a request at once made a loop of refusals, one round trip each.
    #[test]
    fn a_refusal_does_not_start_the_next_request_at_once() {
        let mut asker = with_slots(1, 3, &[9]);
        let mut fulls = full_peers(2, 3);
        for peer in &fulls {
            asker.passive_view.insert(peer.me);
        }
        let requests = count_neighbor_requests(&mut asker, &mut fulls, 100);
        assert_eq!(requests, 1, "requests in 100 rounds");
    }

    /// The timer of the refused request is the retry: it asks a passive peer again.
    #[test]
    fn the_timer_of_a_refused_request_asks_again() {
        let mut asker = with_slots(1, 3, &[9]);
        let mut fulls = full_peers(2, 3);
        for peer in &fulls {
            asker.passive_view.insert(peer.me);
        }
        assert_eq!(count_neighbor_requests(&mut asker, &mut fulls, 100), 1);
        let refused = *fulls
            .iter()
            .map(|peer| &peer.me)
            .find(|me| {
                !asker.pending_neighbor_requests.contains(*me)
                    && asker.passive_view.contains(*me)
                    && asker.alive_disconnect_peers.contains(*me)
            })
            .expect("the refused peer");
        let mut io = Io::new();
        asker.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(refused)),
            &mut io,
        );
        let asked = sent(&io);
        assert!(
            matches!(asked.as_slice(), [(_, Message::Neighbor(_))]),
            "{asked:?}"
        );
    }

    fn request_timers_of(io: &Io) -> Vec<u64> {
        io.iter()
            .filter_map(|event| match event {
                topic::OutEvent::ScheduleTimer(
                    _,
                    topic::Timer::Swarm(Timer::PendingNeighborRequest(peer)),
                ) => Some(*peer),
                _ => None,
            })
            .collect()
    }

    /// Requests of the application and `ForwardJoin` requests are pending without a timer. They
    /// count beside the retry timers that refused requests leave: 1 counted link, 2 requests
    /// without a timer, 2 retry timers and a cap of 5 leave no free slot.
    #[test]
    fn requests_without_a_timer_count_beside_the_retry_timers() {
        let mut asker = with_slots(1, 5, &[9]);
        for peer in 20..30 {
            asker.passive_view.insert(peer);
        }
        asker.pending_neighbor_requests.extend([10, 11]);
        asker.request_timers.extend([(12, 1), (13, 1)]);
        let mut io = Io::new();
        asker.refill_active_from_passive(&[], &mut io);
        assert_eq!(sent(&io), vec![], "no request when no slot is free");
    }

    /// Every full peer refuses, and a shuffle answer of the counted neighbor comes in each tick.
    /// Each of them can start a refill, but the requests in flight and the retries to come stay
    /// within the free slots (3 slots, 1 counted link: 2 free).
    #[test]
    fn the_retries_of_refused_requests_stay_within_the_free_slots() {
        let mut asker = with_slots(1, 3, &[9]);
        let mut fulls = full_peers(2, 3);
        for peer in &fulls {
            asker.passive_view.insert(peer.me);
        }
        let mut asker_io = Io::new();
        asker.refill_active_from_passive(&[], &mut asker_io);
        let (mut most_requests, mut most_timers) = (0, 0);
        let mut due = Vec::new();
        for _ in 0..200 {
            let shuffle_answer = Message::ShuffleReply(ShuffleReply { nodes: vec![] });
            recv(&mut asker, 9, shuffle_answer, &mut asker_io);
            due.extend(request_timers_of(&asker_io));
            let out = sent(&asker_io);
            asker_io.clear();
            most_requests = most_requests.max(carry(&mut asker, &mut fulls, out, &mut asker_io));
            most_timers = most_timers.max(asker.request_timers.values().sum());
            for peer in std::mem::take(&mut due) {
                asker.handle(
                    InEvent::TimerExpired(Timer::PendingNeighborRequest(peer)),
                    &mut asker_io,
                );
            }
        }
        assert!(most_requests <= 2, "{most_requests} requests in one tick");
        assert!(most_timers <= 2, "{most_timers} retry timers at once");
    }

    /// A `Neighbor` from B is already on its way when A leaves B.
    #[test]
    fn crossing_neighbor_and_leave_end_with_tombstones_on_both_sides() {
        let mut a = with_active(0, &[1]);
        let mut b = state(1);
        b.passive_view.insert(0);
        let (mut a_io, mut b_io) = (Io::new(), Io::new());

        b.refill_active_from_passive(&[], &mut b_io);
        let b_to_a = sent(&b_io);
        assert!(matches!(b_to_a.as_slice(), [(0, Message::Neighbor(_))]));
        b_io.clear();

        a.handle(InEvent::Leave(vec![1]), &mut a_io);
        let a_to_b_leave = sent(&a_io);
        a_io.clear();

        for (_, message) in b_to_a {
            recv(&mut a, 1, message, &mut a_io);
        }
        let a_to_b_refusal = sent(&a_io);

        for (_, message) in a_to_b_leave.into_iter().chain(a_to_b_refusal) {
            recv(&mut b, 0, message, &mut b_io);
        }

        assert!(a.left.contains(&1) && b.left.contains(&0));
        assert!(a.active_view.is_empty() && b.active_view.is_empty());
        assert_eq!(neighbor_ups(&a_io) + neighbor_ups(&b_io), 0);
        assert!(sent(&b_io)
            .iter()
            .all(|(_, m)| !matches!(m, Message::Neighbor(_))));
    }

    /// How the joins of one kind of mesh ended, over all the seeds.
    struct JoinCount {
        /// The seeds in which no counted member held the joiner when the messages were all delivered.
        lost: u64,
        /// The most messages that one join sent.
        worst_messages: usize,
        /// The `Disconnect` messages that the joins sent, all seeds together. A node that makes room
        /// for a new link sends one, so this counts the evictions.
        disconnects: u64,
    }

    /// What `deliver_all` delivered.
    struct Delivered {
        /// All the messages.
        messages: usize,
        /// The `Disconnect` messages among them.
        disconnects: usize,
    }

    /// How the views of a mesh are made before the joiner asks.
    #[derive(Clone, Copy)]
    enum Mesh {
        /// Every view is set by hand: the contact node (0) holds all the members, and each member
        /// holds the other members and the contact node.
        Clique,
        /// The views come from the protocol: each member sends a `Join` to the contact node in turn,
        /// and every message is delivered, so the capacity of the views and its evictions apply.
        Built,
    }

    /// Delivers, in order, every message that `io` holds from `from` and every message that they cause,
    /// until none is left. It returns how many messages it delivered. A peer that no state answers for
    /// (an id above the last state) takes its message and says nothing.
    fn deliver_all(states: &mut [TestState], from: u64, io: &mut Io) -> Delivered {
        let collect = |origin: u64, io: &mut Io, queue: &mut VecDeque<(u64, u64, Message<u64>)>| {
            for event in io.drain(..) {
                if let topic::OutEvent::SendMessage(to, topic::Message::Swarm(message)) = event {
                    queue.push_back((origin, to, message));
                }
            }
        };
        let mut queue = VecDeque::new();
        let mut delivered = Delivered {
            messages: 0,
            disconnects: 0,
        };
        collect(from, io, &mut queue);
        while let Some((sender, to, message)) = queue.pop_front() {
            delivered.messages += 1;
            delivered.disconnects += usize::from(matches!(message, Message::Disconnect(_)));
            assert!(delivered.messages < 100_000, "a walk that never ends");
            if let Some(state) = states.get_mut(usize::try_from(to).expect("a small id")) {
                state.handle(InEvent::RecvMessage(sender, message), io);
                collect(to, io, &mut queue);
            }
        }
        delivered
    }

    /// A joiner (`members + 1`) asks the contact node (0) of a mesh of `members` members (`1..=members`).
    /// With `uncounted_contact`, the node 0 is a member and not the rendezvous: it also holds an uncounted
    /// peer (100) that no state answers for, as a member holds the rendezvous. Every message is delivered
    /// in order until none is left. Each state is seeded with `seed * 64 + id`.
    ///
    /// The uncounted peer answers nothing here. A real one, the rendezvous, passes a walk on, so the
    /// old-rule count of that case is an upper bound and not a rate of the product.
    fn count_lost_joins(
        members: u64,
        mesh: Mesh,
        uncounted_contact: bool,
        seeds: u64,
    ) -> JoinCount {
        const UNCOUNTED: u64 = 100;
        let joiner = members + 1;
        let index = |id: u64| usize::try_from(id).expect("a small id");
        let mut count = JoinCount {
            lost: 0,
            worst_messages: 0,
            disconnects: 0,
        };
        for seed in 0..seeds {
            let mut states: Vec<TestState> = (0..=joiner)
                .map(|id| {
                    State::new(
                        id,
                        None,
                        Config::default(),
                        ChaCha12Rng::seed_from_u64(seed * 64 + id),
                    )
                })
                .collect();
            let mut io = Io::new();
            match mesh {
                Mesh::Clique => {
                    for id in 0..=members {
                        for peer in (0..=members).filter(|peer| *peer != id) {
                            states[index(id)].active_view.insert(peer);
                        }
                    }
                }
                Mesh::Built => {
                    for member in 1..=members {
                        states[index(member)].handle(InEvent::RequestJoin(0), &mut io);
                        let _ = deliver_all(&mut states, member, &mut io);
                    }
                }
            }
            if uncounted_contact {
                states[0].active_view.insert(UNCOUNTED);
                states[0].uncounted.insert(UNCOUNTED);
            }
            states[index(joiner)].handle(InEvent::RequestJoin(0), &mut io);
            let delivered = deliver_all(&mut states, joiner, &mut io);
            count.worst_messages = count.worst_messages.max(delivered.messages);
            count.disconnects += delivered.disconnects as u64;
            let adopted =
                (1..=members).any(|member| states[index(member)].active_view.contains(&joiner));
            if !adopted {
                count.lost += 1;
            }
        }
        count
    }

    /// Before the contact node introduced the joiner, a walk that ended at the contact node adopted
    /// nobody: the contact holds the joiner already, and `on_forward_join` does nothing there at the
    /// end of a walk. In a mesh of the contact node and 3 members the 3 walks of 6 hops ended there
    /// in 228 of 10 000 seeds (2.3 percent), on the commit before this rule. The other sizes lost
    /// 0 of 10 000 at 2 members, 4 at 5 and 0 at 8 when the views are set by hand, and 0, 6 and 2
    /// when the protocol builds them.
    ///
    /// A join may not cost more than it did. The messages of the worst join, and the evictions of
    /// all the joins (a node that makes room for a new link sends one `Disconnect`), stay at or
    /// under the old counts below, for 2, 3, 5 and 8 members. A view is never full below 5 members.
    /// The fix evicts less at 5 and 8 members: 33 680 and 54 933 times in the clique, 11 729 and
    /// 36 219 times in the built mesh, against the 42 307, 62 880, 19 188 and 39 169 below.
    ///
    /// One bound is higher than the old rule: the worst join of the clique of 8 members may send 108
    /// messages, 3 more than the 105 of the old rule. After a random eviction a node no longer
    /// reads the next request of the evicted peer as the answer to an earlier one (`send_disconnect`
    /// forgets the answer), so it sends the `Neighbor` reply that a link on one side only lacked.
    /// Measured on the same 10 000 seeds of the clique of 8 members, with and without that line: 305
    /// joins send more messages (3.05 percent), none sends fewer, the mean goes from 68.545 to
    /// 68.671 and the worst from 102 to 108.
    #[test]
    fn a_joiner_that_asks_a_contact_node_gets_a_member_neighbor() {
        const SEEDS: u64 = 10_000;
        // (members, the most messages of one join, the `Disconnect` messages of all the joins).
        const OLD_CLIQUE: [(u64, usize, u64); 4] =
            [(2, 28, 0), (3, 42, 0), (5, 74, 42_307), (8, 108, 62_880)];
        const OLD_BUILT: [(u64, usize, u64); 4] =
            [(2, 28, 0), (3, 42, 0), (5, 72, 19_188), (8, 73, 39_169)];
        for (mesh, name, old) in [
            (Mesh::Clique, "clique", OLD_CLIQUE),
            (Mesh::Built, "built", OLD_BUILT),
        ] {
            for (members, old_worst, old_disconnects) in old {
                let count = count_lost_joins(members, mesh, false, SEEDS);
                assert_eq!(
                    count.lost, 0,
                    "{name} mesh of {members} members: {} of {SEEDS} joins left no member holding the joiner",
                    count.lost
                );
                assert!(
                    count.worst_messages <= old_worst,
                    "{name} mesh of {members} members: one join sent {} messages, the old rule sent {old_worst} at most",
                    count.worst_messages
                );
                assert!(
                    count.disconnects <= old_disconnects,
                    "{name} mesh of {members} members: the joins evicted {} times, the old rule {old_disconnects}",
                    count.disconnects
                );
            }
        }
    }

    /// A member that is the contact node holds the rendezvous too, an uncounted peer that is no
    /// member. The walk that ends at it adopts nobody, so the introduction must go to a counted peer:
    /// with the pick among all the active peers, 1 walk in 3 went to the rendezvous.
    #[test]
    fn a_contact_node_that_holds_an_uncounted_peer_introduces_the_joiner_to_a_member() {
        const SEEDS: u64 = 10_000;
        for (mesh, name) in [(Mesh::Clique, "clique"), (Mesh::Built, "built")] {
            for members in [2, 3] {
                let count = count_lost_joins(members, mesh, true, SEEDS);
                assert_eq!(
                    count.lost, 0,
                    "{name} mesh of {members} members and an uncounted peer: {} of {SEEDS} joins left no member holding the joiner",
                    count.lost
                );
            }
        }
    }

    fn shuffle_of(origin: u64, nodes: &[u64], ttl: u16) -> Message<u64> {
        let nodes = nodes.iter().map(|id| PeerInfo {
            id: *id,
            data: None,
        });
        Message::Shuffle(Shuffle {
            origin,
            nodes: nodes.collect(),
            ttl: Ttl(ttl),
        })
    }

    fn high_neighbors(io: &Io) -> Vec<u64> {
        sent(io)
            .into_iter()
            .filter_map(|(to, message)| match message {
                Message::Neighbor(Neighbor {
                    priority: Priority::High,
                    ..
                }) => Some(to),
                _ => None,
            })
            .collect()
    }

    // A node with no active peer and an empty passive view asks nobody. A shuffle then teaches it
    // a peer. The rule of the protocol is that a node with an empty active view asks a passive
    // peer with high priority, which cannot be refused, and the node must not wait for the next
    // loss of a link to ask.
    #[test]
    fn a_node_with_no_active_peer_asks_a_peer_that_a_shuffle_teaches_it_with_high_priority() {
        let mut a = state(0);
        let mut io = Io::new();

        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "the node learned a passive peer and has no active one: it asks that peer at once"
        );
    }

    // The reply to a shuffle comes from a peer that the node asked with low priority and that has
    // not answered. The node has no active peer: the reply teaches it a peer, and it asks that
    // peer with high priority at once. A high priority request is never refused, so no loop of
    // refusals follows.
    #[test]
    fn a_shuffle_reply_from_a_peer_with_a_pending_request_still_starts_the_ask_of_a_lone_node() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![5]), &mut io);
        io.clear();

        recv(
            &mut a,
            5,
            Message::ShuffleReply(ShuffleReply {
                nodes: vec![PeerInfo { id: 6, data: None }],
            }),
            &mut io,
        );

        assert_eq!(
            high_neighbors(&io),
            vec![6],
            "the node has no active peer: the peer that the reply names is asked with high priority"
        );
    }

    // Control: a node that holds an active peer asks nobody when a shuffle teaches it a peer.
    // This test sees the asks with high priority only; the next test sees every ask.
    #[test]
    fn a_node_with_an_active_peer_asks_nobody_when_a_shuffle_teaches_it_a_peer() {
        let mut a = with_active(0, &[9]);
        let mut io = Io::new();

        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);

        assert!(
            high_neighbors(&io).is_empty(),
            "the node has an active peer: no ask"
        );
    }

    // The node with an active peer asks with low priority when it asks at all, so the test above
    // cannot see a wrong ask. This one sees a `Neighbor` of any priority.
    #[test]
    fn a_node_with_an_active_peer_sends_no_neighbor_of_any_priority_when_a_shuffle_teaches_it_a_peer(
    ) {
        let mut a = with_active(0, &[9]);
        let mut io = Io::new();

        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);

        assert!(
            !sent(&io)
                .iter()
                .any(|(_, message)| matches!(message, Message::Neighbor(_))),
            "the node has an active peer: no ask of any priority, got {:?}",
            sent(&io)
        );
    }

    // One shuffle teaches a lone node 3 peers. It asks 1 of them, not each: every high priority ask
    // makes a full peer drop a link, and the timer asks the next peer if the first does not answer.
    #[test]
    fn a_lone_node_that_learns_a_batch_of_peers_asks_one_of_them() {
        let mut a = state(0);
        let mut io = Io::new();

        recv(&mut a, 1, shuffle_of(1, &[2, 3, 4], 0), &mut io);

        let asked = high_neighbors(&io);
        assert_eq!(asked.len(), 1, "one ask for one batch: {asked:?}");
        assert!(
            [2, 3, 4].contains(&asked[0]),
            "the peer that is asked is one that the shuffle taught: {asked:?}"
        );
    }

    // A lone node has an ask in flight. Another shuffle teaches it a peer, and it asks nobody
    // new: the first ask holds until its timer runs out.
    #[test]
    fn a_lone_node_with_an_ask_in_flight_asks_no_second_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![2], "the first ask");
        io.clear();

        recv(&mut a, 1, shuffle_of(1, &[3], 0), &mut io);

        assert!(
            high_neighbors(&io).is_empty(),
            "the first ask is in flight: no second ask"
        );
    }

    // Control: a lone node that gets a ForwardJoin adopts the joiner at once, since it holds 1 or
    // fewer active peers. It never adds the joiner to the passive view, so the rule needs no call
    // site there.
    #[test]
    fn a_lone_node_that_gets_a_forward_join_asks_the_joiner_and_adds_no_passive_peer() {
        let mut a = state(0);
        let mut io = Io::new();

        recv(&mut a, 1, forward_join(7, 3), &mut io);

        assert_eq!(high_neighbors(&io), vec![7], "the joiner is asked at once");
        assert!(
            a.passive_view.is_empty(),
            "the joiner is not added to the passive view"
        );
    }

    fn neighbors_to(io: &Io, peer: u64) -> usize {
        sent(io)
            .into_iter()
            .filter(|(to, message)| *to == peer && matches!(message, Message::Neighbor(_)))
            .count()
    }

    fn full_node(me: u64) -> TestState {
        let capacity = u64::try_from(state(me).config.active_view_capacity).unwrap();
        let peers: Vec<u64> = (100..100 + capacity).collect();
        with_active(me, &peers)
    }

    // A full node refuses a low priority request: it sends a Disconnect and keeps no link. The
    // refusal is no answer of ours to remember. The peer asks again with high priority, which a
    // full node must accept, and this is a new request: the node answers it with a Neighbor. If
    // it reads the new request as the answer to the refused one, it adds the peer and sends
    // nothing, and the peer never learns that the link is up.
    #[test]
    fn a_high_priority_request_after_a_refused_low_one_is_answered() {
        let mut a = full_node(0);
        let mut io = Io::new();

        recv(&mut a, 7, neighbor(Priority::Low), &mut io);
        assert!(
            !a.active_view.contains(&7),
            "the full node refuses the low request"
        );
        assert_eq!(
            neighbors_to(&io, 7),
            0,
            "a refusal is a Disconnect, no Neighbor"
        );
        assert!(
            sent(&io).into_iter().any(|(to, message)| to == 7
                && matches!(
                    message,
                    Message::Disconnect(Disconnect {
                        alive: true,
                        left: false
                    })
                )),
            "the refusal is a Disconnect with alive set: {:?}",
            sent(&io)
        );
        io.clear();

        recv(&mut a, 7, neighbor(Priority::High), &mut io);

        assert!(
            a.active_view.contains(&7),
            "a high priority request is accepted"
        );
        assert_eq!(
            neighbors_to(&io, 7),
            1,
            "the request is new: the node answers it, or the peer waits for a link that is up"
        );
    }

    // Control: the first request of a peer, with high priority, is answered by a full node.
    #[test]
    fn a_high_priority_request_of_an_unknown_peer_is_answered() {
        let mut a = full_node(0);
        let mut io = Io::new();

        recv(&mut a, 7, neighbor(Priority::High), &mut io);

        assert!(
            a.active_view.contains(&7),
            "a high priority request is accepted"
        );
        assert_eq!(neighbors_to(&io, 7), 1, "the node answers the request");
    }

    // A lone node whose budget is full of low priority requests, and whose passive view then
    // learns a peer. The refusing peer sent its `ShuffleReply` before its `Disconnect`, so the
    // reply found no free slot and asked nobody. The `Disconnect` frees the slot, and the requests
    // of the application have no timer that is short: the next ask would wait for their expiry.
    fn a_lone_node_with_a_full_budget_and_a_passive_peer() -> (TestState, Io) {
        let mut a = state(0);
        let mut io = Io::new();
        let cap = a.config.active_view_capacity;
        let asked: Vec<u64> = (1..=cap as u64).collect();
        a.handle(InEvent::RequestNeighbors(asked.clone()), &mut io);
        assert_eq!(low_neighbor_requests(&io), asked, "the budget is full");
        io.clear();
        recv(
            &mut a,
            1,
            Message::ShuffleReply(ShuffleReply {
                nodes: vec![PeerInfo { id: 99, data: None }],
            }),
            &mut io,
        );
        assert!(
            high_neighbors(&io).is_empty(),
            "the budget is full: no ask yet"
        );
        io.clear();
        (a, io)
    }

    #[test]
    fn a_lone_node_asks_a_passive_peer_when_a_refusal_frees_a_slot_of_the_budget() {
        let (mut a, mut io) = a_lone_node_with_a_full_budget_and_a_passive_peer();

        recv(&mut a, 1, disconnect(true, false), &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![99],
            "the refusal freed a slot: the lone node asks the passive peer at once"
        );
    }

    #[test]
    fn a_lone_node_asks_a_passive_peer_when_a_closed_connection_frees_a_slot_of_the_budget() {
        let (mut a, mut io) = a_lone_node_with_a_full_budget_and_a_passive_peer();

        a.handle(InEvent::PeerDisconnected(1), &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![99],
            "the close freed a slot: the lone node asks the passive peer at once"
        );
    }

    #[test]
    fn a_lone_node_asks_a_passive_peer_when_a_failed_dial_frees_a_slot_of_the_budget() {
        let (mut a, mut io) = a_lone_node_with_a_full_budget_and_a_passive_peer();

        a.handle(InEvent::DialFailed(1), &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![99],
            "the failed dial freed a slot: the lone node asks the passive peer at once"
        );
    }

    // A node accepts a request and remembers the answer. It then evicts the peer at random to make
    // room, and the peer sends a new request before the IO layer reports the closed connection. The
    // new request is not the answer to the old one: the node answers it, or the peer waits for a
    // link that is up on one side only.
    #[test]
    fn a_peer_that_a_random_eviction_removed_gets_an_answer_to_its_next_request() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 7, neighbor(Priority::High), &mut io);
        assert_eq!(neighbors_to(&io, 7), 1, "the first request is answered");
        io.clear();
        a.free_random_slot_in_active_view(&mut io);
        assert!(
            !a.active_view.contains(&7),
            "the only peer that takes a slot is the one that goes"
        );
        io.clear();

        recv(&mut a, 7, neighbor(Priority::High), &mut io);

        assert_eq!(
            neighbors_to(&io, 7),
            1,
            "the new request of the evicted peer is answered"
        );
    }

    // A lone node holds 2 uncounted peers, so its active view has 2 entries and `ForwardJoin` does
    // not adopt the joiner. At the passive walk length the joiner goes into the passive view, and
    // the lone node must ask it, as for every other peer that the passive view learns. The walk
    // goes on to the other peer as before.
    #[test]
    fn a_lone_node_with_two_uncounted_peers_asks_the_peer_that_a_forward_join_teaches_it() {
        let mut a = with_active(0, &[100, 101]);
        a.uncounted.insert(100);
        a.uncounted.insert(101);
        let mut io = Io::new();
        assert_eq!(a.config.passive_random_walk_length, Ttl(3));

        recv(&mut a, 100, forward_join(7, 3), &mut io);

        assert!(
            a.passive_view.contains(&7),
            "the walk puts the joiner into the passive view"
        );
        assert_eq!(
            high_neighbors(&io),
            vec![7],
            "the lone node asks the peer that its passive view learned"
        );
        assert_eq!(
            forward_joins_of(&io, 7),
            vec![101],
            "the walk goes on to the other peer"
        );
    }

    // A failed dial ends the ask to a peer, and a shuffle teaches the same peer again before the
    // timer of the first ask runs out: the node asks it again, so it holds 2 timers for that peer.
    // The first timer must not end the second ask, or the node asks another peer while the second
    // ask is in flight.
    #[test]
    fn the_timer_of_an_earlier_ask_does_not_end_a_later_ask_of_the_same_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![2], "the first ask");
        a.handle(InEvent::DialFailed(2), &mut io);
        io.clear();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![2], "the same peer is asked again");
        io.clear();
        recv(&mut a, 1, shuffle_of(1, &[3], 0), &mut io);
        assert!(
            high_neighbors(&io).is_empty(),
            "the second ask is in flight: no ask of the peer 3"
        );
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
            &mut io,
        );
        assert!(
            high_neighbors(&io).is_empty(),
            "the timer of the first ask ran out and the second ask is still in flight: no ask of the peer 3, got {:?}",
            high_neighbors(&io)
        );
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
            &mut io,
        );
        assert_eq!(
            high_neighbors(&io),
            vec![3],
            "the second ask ran out: the node asks the next passive peer"
        );
    }

    // The lifecycle of a high priority ask that nobody answers: its timer ends it, the set of
    // high priority asks forgets the peer, and the node asks the next passive peer.
    #[test]
    fn an_unanswered_high_priority_ask_ends_at_its_timer_and_the_next_passive_peer_is_asked() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![2], "the first ask");
        recv(&mut a, 1, shuffle_of(1, &[3], 0), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
            &mut io,
        );

        assert_eq!(
            high_neighbors(&io),
            vec![3],
            "the first ask ran out: the node asks the next passive peer"
        );
        io.clear();
        recv(&mut a, 1, shuffle_of(1, &[4], 0), &mut io);
        assert!(
            high_neighbors(&io).is_empty(),
            "the ask of the peer 3 is in flight: no second high priority ask, got {:?}",
            high_neighbors(&io)
        );
        assert!(
            !a.request_timers.contains_key(&2),
            "the timer of the first ask is spent"
        );
        assert!(
            !a.pending_neighbor_requests.contains(&2) && !a.passive_view.contains(&2),
            "the first ask is no longer pending, and its peer left the passive view"
        );
    }

    // A request of the application ends early (a refusal), and its expiry is still scheduled. A
    // shuffle then teaches the same peer, the lone node asks it with high priority, and the old
    // expiry runs inside the retry window of that ask. The expiry belongs to the old request: it
    // must not end the new ask, or the node asks a second peer while the first ask is in flight.
    #[test]
    fn the_expiry_of_an_old_request_does_not_end_a_later_high_priority_ask_of_the_same_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![5]), &mut io);
        recv(&mut a, 5, disconnect(true, false), &mut io);
        io.clear();
        recv(&mut a, 1, shuffle_of(1, &[5], 0), &mut io);
        assert_eq!(
            high_neighbors(&io),
            vec![5],
            "the shuffle taught the peer 5"
        );
        recv(&mut a, 1, shuffle_of(1, &[6], 0), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(5)),
            &mut io,
        );

        assert!(
            high_neighbors(&io).is_empty(),
            "the ask of the peer 5 is in flight: the old expiry asks no second peer, got {:?}",
            high_neighbors(&io)
        );
    }

    // A shuffle teaches a lone node the peer that sent it, and the node asks that peer with high
    // priority. The peer is not active yet, so the cleanup after every message would disconnect it
    // in the same step, while the answer to the ask comes on that connection. The disconnect waits
    // for the ask, as it waits for the answer to a `Join`.
    #[test]
    fn a_lone_node_does_not_disconnect_the_shuffle_sender_that_it_asks() {
        let mut a = state(0);
        let mut io = Io::new();

        recv(&mut a, 1, shuffle_of(1, &[1], 0), &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![1],
            "the node asks the sender at once"
        );
        assert_eq!(
            disconnects(&io, 1),
            0,
            "the answer to the ask comes on the connection of the sender"
        );
    }

    #[test]
    fn the_answer_of_the_shuffle_sender_that_a_lone_node_asked_makes_it_active() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[1], 0), &mut io);

        recv(&mut a, 1, neighbor(Priority::High), &mut io);

        assert!(a.active_view.contains(&1), "the answer links the pair");
        assert_eq!(
            disconnects(&io, 1),
            0,
            "nothing disconnected the peer before or after its answer"
        );
    }

    #[test]
    fn the_shuffle_sender_that_a_lone_node_asked_is_disconnected_when_the_ask_runs_out() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[1], 0), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );

        assert_eq!(
            disconnects(&io, 1),
            1,
            "no answer came and the peer is not active: its connection closes now"
        );
    }

    // A High ask of a passive peer that sent nothing is a dial. Its timer ends the ask, and it must
    // not close the dial: a `DisconnectPeer` cancels the dial and drops the queued `Neighbor`, so a
    // slow dial (a relay path) would never carry the ask.
    #[test]
    fn the_end_of_a_high_priority_ask_does_not_disconnect_a_peer_that_sent_nothing() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "the node asks the passive peer 2, which it has not dialed yet"
        );
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
            &mut io,
        );

        assert_eq!(
            disconnects(&io, 2),
            0,
            "the peer 2 never connected: a DisconnectPeer would cancel its dial"
        );
        assert!(
            !a.passive_view.contains(&2),
            "the ask is over: the peer left the passive view"
        );
    }

    // A High ask of a shuffle sender holds the connection of its message. The application then
    // sends a `Join` to the same peer. The timer of the ask must not close the connection: the
    // answer to the `Join` can come on it. The close goes to the expiry of the `Join`.
    #[test]
    fn the_end_of_a_high_priority_ask_leaves_the_close_to_a_waiting_join() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[1], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![1], "the node asks the sender");
        a.handle(InEvent::RequestJoin(1), &mut io);
        let (_, join) = join_timer(&io, 1);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );
        assert_eq!(
            disconnects(&io, 1),
            0,
            "a `Join` waits for its answer on this connection"
        );

        expire(&mut a, join, &mut io);
        assert_eq!(
            disconnects(&io, 1),
            1,
            "no answer to the `Join`: the connection closes at its expiry"
        );
    }

    // A `Join` waits 20 s. A shuffle of the same peer teaches the lone node that peer, and the node
    // asks it with High priority. The expiry of the `Join` must not close the connection while
    // that ask waits for its answer. The timer of the ask closes it.
    #[test]
    fn the_expiry_of_a_join_does_not_disconnect_a_peer_that_a_high_priority_ask_waits_for() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(1), &mut io);
        let (_, join) = join_timer(&io, 1);
        recv(&mut a, 1, shuffle_of(1, &[1], 0), &mut io);
        assert_eq!(
            high_neighbors(&io),
            vec![1],
            "the shuffle taught the node the peer, and it asks it"
        );
        io.clear();

        expire(&mut a, join, &mut io);
        assert_eq!(
            disconnects(&io, 1),
            0,
            "the ask of the peer still waits for its answer on this connection"
        );

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );
        assert_eq!(
            disconnects(&io, 1),
            1,
            "no answer came: the timer of the ask closes the connection"
        );
    }

    // A peer sent a message while its `Join` waited, so the `Join` owes a disconnect at its expiry.
    // A High ask of the same peer starts later, from a shuffle of another peer, so no message of
    // the peer put its disconnect off for the ask. The expiry skips the disconnect while the ask
    // waits, and it must hand the debt to the ask: the timer of the ask closes the connection. If
    // it did not, nothing would close it.
    #[test]
    fn the_expiry_of_a_join_hands_its_disconnect_to_the_ask_that_waits_for_the_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(1), &mut io);
        let (_, join) = join_timer(&io, 1);
        recv(
            &mut a,
            1,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );
        recv(&mut a, 2, shuffle_of(2, &[1], 0), &mut io);
        assert_eq!(
            high_neighbors(&io),
            vec![1],
            "a shuffle of another peer taught the node the peer 1, and it asks it"
        );
        io.clear();

        expire(&mut a, join, &mut io);
        assert_eq!(
            disconnects(&io, 1),
            0,
            "the ask of the peer still waits for its answer"
        );

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );
        assert_eq!(
            disconnects(&io, 1),
            1,
            "the `Join` owed a disconnect and the ask took the debt: its timer closes the connection"
        );
    }

    // A shuffle sender that a lone node asked with High priority is held: the disconnect after its
    // message waited for the answer. The application then leaves that peer. The tombstone ends the
    // ask and its hold, so the timer of the ask cannot close the connection: the leave must.
    #[test]
    fn a_leave_of_a_held_peer_disconnects_it() {
        let (mut a, mut io) = a_lone_node_that_holds_the_connection_of_its_shuffle_sender();

        a.handle(InEvent::Leave(vec![1]), &mut io);

        assert_eq!(
            disconnects(&io, 1),
            1,
            "the leave ends the ask and its hold, so nothing else closes the connection"
        );
    }

    // A High ask to a passive peer that sent nothing is a dial: the IO layer holds the queued
    // `Neighbor` until the dial ends. The application then leaves that peer. The tombstone forgets
    // the ask in the state, so the leave must drop the dial and its queue, as it does for a `Join`
    // that waits: a `Neighbor` that goes out after a leave links the other side to us again.
    #[test]
    fn a_leave_of_a_peer_with_an_ask_in_flight_drops_its_dial() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "the node asks the passive peer 2, which has not connected"
        );
        io.clear();

        a.handle(InEvent::Leave(vec![2]), &mut io);

        assert_eq!(
            disconnects(&io, 2),
            1,
            "the queued `Neighbor` of the ask must not reach the peer that we left"
        );
    }

    #[test]
    fn a_leave_of_a_peer_with_an_application_request_in_flight_drops_its_dial() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![5]), &mut io);
        io.clear();

        a.handle(InEvent::Leave(vec![5]), &mut io);

        assert_eq!(
            disconnects(&io, 5),
            1,
            "the queued `Neighbor` of the request must not reach the peer that we left"
        );
    }

    // A peer that answers a High ask with a `Disconnect` ends the pending entry of the ask, but the
    // timer of the ask still runs, and the timer is the retry. Another trigger in that time (the
    // reply of a shuffle) must not ask the same peer again: each High ask can make a full peer
    // drop a link, and a node has 1 ask per timer.
    #[test]
    fn a_peer_with_a_running_ask_timer_is_not_asked_again_by_another_trigger() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![2], "the first ask");
        recv(&mut a, 2, disconnect(true, false), &mut io);
        io.clear();

        recv(
            &mut a,
            3,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );

        assert!(
            high_neighbors(&io).is_empty(),
            "the timer of the ask of the peer 2 still runs and is its retry, got {:?}",
            high_neighbors(&io)
        );
    }

    #[test]
    fn a_peer_with_a_running_ask_timer_leaves_the_next_ask_to_another_passive_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        recv(&mut a, 2, disconnect(true, false), &mut io);
        io.clear();

        let reply = Message::ShuffleReply(ShuffleReply {
            nodes: vec![PeerInfo { id: 4, data: None }],
        });
        recv(&mut a, 3, reply, &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![4],
            "a lone node still asks an eligible passive peer while the timer of the peer 2 runs"
        );
    }

    // A High ask to a peer fails at the dial: the failure ends the pending request, and the timer
    // of the ask stays. The application then sends its own request to the same peer. The old timer
    // runs inside the 20 s of that request and must not end it: the request is the application's.
    #[test]
    fn the_timer_of_an_old_refill_ask_does_not_end_a_later_application_request() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "the refill asks the passive peer 2"
        );
        a.handle(InEvent::DialFailed(2), &mut io);
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        assert!(
            a.pending_neighbor_requests.contains(&2),
            "the application request is pending"
        );
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
            &mut io,
        );

        assert!(
            a.pending_neighbor_requests.contains(&2),
            "the old timer of a refill ask must not end the application request"
        );
    }

    // The expiry of a request of the application is the only retry of a lone node whose sole
    // passive peer stayed silent: such a request has no refill timer. The refill after the expiry
    // therefore asks that peer again with High priority. A refusal, a close or a failed dial end
    // a request at once and skip the peer.
    #[test]
    fn the_expiry_of_an_application_request_asks_the_sole_passive_peer_again() {
        let mut a = state(0);
        a.passive_view.insert(2);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(2)),
            &mut io,
        );

        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "no refill timer exists for the request: the expiry is the retry"
        );
    }

    // A `Join` to a peer fails at the dial, so the `Join` owes a cleanup at its expiry, but the
    // peer never sent anything: there is no connection to close. A shuffle then teaches the same
    // peer, and the node asks it with High priority on a fresh dial. The expiry of the `Join` must
    // not make that peer a held connection: the timer of the ask would close it and cancel the
    // dial with its queued `Neighbor`.
    #[test]
    fn a_failed_join_dial_does_not_make_the_peer_a_held_connection() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestJoin(2), &mut io);
        let (_, join) = join_timer(&io, 2);
        a.handle(InEvent::DialFailed(2), &mut io);
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "the shuffle teaches the peer 2 and the node asks it on a new dial"
        );
        io.clear();

        expire(&mut a, join, &mut io);
        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
            &mut io,
        );
        assert_eq!(
            disconnects(&io, 2),
            0,
            "the peer sent nothing, so no connection of it is held: the timer of the ask must not cancel the dial that is still running"
        );
    }

    // A High dial fails and the application then sends its own Low request to the same peer. The
    // refill timer of the dead ask is still scheduled. The 20 s expiry of the application request
    // must end its own request: with a long refill timeout the old timer is still there, and the
    // slot would stay taken for ever.
    #[test]
    fn the_expiry_of_an_application_request_ends_it_while_an_old_refill_timer_exists() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        a.handle(InEvent::DialFailed(2), &mut io);
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        assert!(a.pending_neighbor_requests.contains(&2));
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(2)),
            &mut io,
        );

        assert!(
            !a.pending_neighbor_requests.contains(&2),
            "the application request ran out: its slot is free, whatever the refill timer does"
        );
    }

    // A request of the application ends early (a refusal), and its expiry is still scheduled. The
    // application sends a new request to the same peer. The old expiry must not end the new
    // request: only the last expiry of the peer does.
    #[test]
    fn an_older_application_expiry_does_not_end_a_newer_application_request() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![5]), &mut io);
        recv(&mut a, 5, disconnect(true, false), &mut io);
        a.handle(InEvent::RequestNeighbors(vec![5]), &mut io);
        assert!(a.pending_neighbor_requests.contains(&5), "the new request");
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(5)),
            &mut io,
        );
        assert!(
            a.pending_neighbor_requests.contains(&5),
            "the old expiry must not end the new request"
        );

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(5)),
            &mut io,
        );
        assert!(
            !a.pending_neighbor_requests.contains(&5),
            "the expiry of the new request ends it"
        );
    }

    // The set of High asks keeps a peer until the timer of its ask ends. After a failed dial the
    // application sends a Low request to that peer: the pending entry is the application's, and
    // it is not a High ask in flight. A shuffle that teaches another peer must still get its High
    // ask.
    #[test]
    fn a_stale_high_marker_does_not_turn_a_later_application_request_into_a_high_ask() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        a.handle(InEvent::DialFailed(2), &mut io);
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        io.clear();

        recv(&mut a, 3, shuffle_of(3, &[4], 0), &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![4],
            "the Low request of the application is no High ask in flight"
        );
    }

    #[test]
    fn a_message_of_a_peer_with_a_later_application_request_is_cleaned_up_as_usual() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        a.handle(InEvent::DialFailed(2), &mut io);
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        io.clear();

        recv(
            &mut a,
            2,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );

        assert_eq!(
            disconnects(&io, 2),
            1,
            "no High ask waits for this peer, so the cleanup after its message closes it as usual"
        );
    }

    // The timer of a High ask ends the ask and keeps the dial (a slow dial must finish). The
    // application then leaves the peer. The state has no pending request any more, but the IO layer
    // still holds the dial and the queued `Neighbor`: the leave must drop them.
    #[test]
    fn a_leave_after_the_timer_of_an_ask_drops_the_dial_that_is_still_running() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
            &mut io,
        );
        assert_eq!(
            disconnects(&io, 2),
            0,
            "the timer keeps a dial that never connected"
        );
        io.clear();

        a.handle(InEvent::Leave(vec![2]), &mut io);

        assert_eq!(
            disconnects(&io, 2),
            1,
            "the queued `Neighbor` must not reach the peer that we left"
        );
    }

    // A request of the application ends early (a refusal), and its expiry is still scheduled. A
    // `ForwardJoin` then makes the node ask the same peer. The old expiry of the application must
    // not end that ask: it is not a request of the application.
    #[test]
    fn an_application_expiry_does_not_end_the_ask_of_a_forward_join() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![5]), &mut io);
        recv(&mut a, 5, disconnect(true, false), &mut io);
        recv(&mut a, 1, forward_join(5, 0), &mut io);
        assert!(
            a.pending_neighbor_requests.contains(&5),
            "the ForwardJoin makes the node ask the joiner"
        );
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(5)),
            &mut io,
        );

        assert!(
            a.pending_neighbor_requests.contains(&5),
            "the old expiry of the application must not end the ask of the ForwardJoin"
        );
    }

    // A refill ask fails at the dial, and its timer stays. A `ForwardJoin` then makes the node ask
    // the same peer. The old refill timer must not end that ask: it belongs to the ask before.
    #[test]
    fn the_timer_of_an_old_refill_ask_does_not_end_the_ask_of_a_forward_join() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        a.handle(InEvent::DialFailed(2), &mut io);
        recv(&mut a, 1, forward_join(2, 0), &mut io);
        assert!(
            a.pending_neighbor_requests.contains(&2),
            "the ForwardJoin makes the node ask the joiner"
        );
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
            &mut io,
        );

        assert!(
            a.pending_neighbor_requests.contains(&2),
            "the old refill timer must not end the ask of the ForwardJoin"
        );
    }

    // A leave of a peer with nothing in flight (no pending request, no timer, no `Join`) still
    // emits the `DisconnectPeer` of the leave: the record cannot know about a dial that the refill
    // timer kept on purpose. The event is idempotent, because the state level drops it for a peer
    // that no topic uses (`state.rs`) and the network level ignores a peer with no dial and no
    // queue (`forget_peer` in `net.rs`). This test pins the rule.
    #[test]
    fn a_leave_of_a_peer_with_nothing_in_flight_emits_one_idempotent_disconnect() {
        let mut a = state(0);
        a.passive_view.insert(1);
        let mut io = Io::new();

        a.handle(InEvent::Leave(vec![1]), &mut io);

        assert_eq!(
            disconnects(&io, 1),
            1,
            "the leave drops the in-flight work of a peer that is not active, whatever it is"
        );
        assert!(a.left.contains(&1));
        assert!(sent(&io).is_empty());
    }

    // The refill budget counts an application ask beside the retry timer of the same peer. A
    // refill ask that ended early leaves its timer, and the application then asks the same peer:
    // the peer holds 1 ask and 1 timer, 2 slots of the budget. Without the second the budget is 1
    // low and a High refill can overshoot it.
    #[test]
    fn an_application_ask_counts_beside_the_retry_timer_of_the_same_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![11, 12, 13, 14]), &mut io);
        a.request_timers.insert(11, 1);
        a.passive_view.insert(3);
        io.clear();

        recv(
            &mut a,
            20,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );

        assert!(
            high_neighbors(&io).is_empty(),
            "4 asks and 1 retry timer fill the 5 slots, got {:?}",
            high_neighbors(&io)
        );
    }

    // A High ask is refused, and the timer of the ask is the retry. The application then sends a
    // Low ask to the same peer, and its expiry runs the refill. The cooldown of the refusal still
    // holds: the same peer gets no second High ask before that timer ends.
    #[test]
    fn a_refusal_cooldown_survives_a_later_application_ask() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![2], "the first ask");
        recv(&mut a, 2, disconnect(true, false), &mut io);
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(2)),
            &mut io,
        );

        assert!(
            high_neighbors(&io).is_empty(),
            "the retry timer of the refusal still runs, got {:?}",
            high_neighbors(&io)
        );
    }

    // The expiry of an application ask refills a lone node only when it ended an ask. A leave ended
    // the ask before: the old expiry ends nothing, and it must not ask a passive peer.
    #[test]
    fn an_application_expiry_that_ends_nothing_does_not_refill() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        a.handle(InEvent::Leave(vec![2]), &mut io);
        a.passive_view.insert(3);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::NeighborRequestExpired(2)),
            &mut io,
        );

        assert!(
            high_neighbors(&io).is_empty(),
            "the expiry ended nothing: no refill, got {:?}",
            high_neighbors(&io)
        );
    }

    // An application ask to a peer is refused while an older refill timer of the same peer is left.
    // The refusal ends an ask that no refill timer retries, so a lone node asks another peer at
    // once, as for any other ask that no timer watches.
    #[test]
    fn the_refusal_of_an_application_ask_refills_although_an_old_refill_timer_is_left() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        a.request_timers.insert(2, 1);
        a.passive_view.insert(3);
        io.clear();

        recv(&mut a, 2, disconnect(true, false), &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![3],
            "the refusal ended an ask that no timer retries: the node asks another peer"
        );
    }

    // An application ask is refused while an older refill timer of the same peer is left (the
    // refill ask ended early, for example with a failed dial). The cooldown is the retry of a
    // refused refill ask. The refusal of an application ask starts none: the timer is not its
    // retry, and the peer, which a later shuffle teaches again, is a candidate of the refill.
    #[test]
    fn the_refusal_of_an_application_ask_starts_no_cooldown_beside_an_old_refill_timer() {
        let mut a = state(0);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![2]), &mut io);
        a.request_timers.insert(2, 1);
        a.passive_view.insert(2);
        recv(&mut a, 2, disconnect(true, false), &mut io);
        io.clear();

        recv(
            &mut a,
            20,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );

        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "the refused ask was not a refill ask: no cooldown, the peer is a candidate again"
        );
    }

    // The answer of an uncounted peer to an ask of the application takes no slot of the active view,
    // so the node still has no counted neighbor. The ask held a slot of the refill budget while it
    // was pending: a passive peer that the node learned meanwhile was not asked. The answer ends the
    // ask and frees that slot, and a lone node uses it at once. Nothing else asks then: the expiry
    // of the application finds no ask to end.
    #[test]
    fn the_answer_of_an_uncounted_peer_frees_the_budget_for_a_lone_node() {
        let mut a = state(0);
        a.config.active_view_capacity = 1;
        a.uncounted.insert(1);
        let mut io = Io::new();
        a.handle(InEvent::RequestNeighbors(vec![1]), &mut io);
        a.passive_view.insert(2);
        recv(
            &mut a,
            20,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );
        assert!(
            high_neighbors(&io).is_empty(),
            "the pending ask of the application fills the budget, got {:?}",
            high_neighbors(&io)
        );
        io.clear();

        recv(&mut a, 1, neighbor(Priority::Low), &mut io);

        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "the answer freed the slot and the node has no counted neighbor: it asks the passive peer"
        );
    }

    // The same refill must not run for an answer that gives the node a counted neighbor: a High ask
    // makes a full peer drop a link.
    #[test]
    fn the_answer_of_a_counted_peer_starts_no_second_high_ask() {
        let mut a = state(0);
        let mut io = Io::new();
        a.passive_view.insert(1);
        a.passive_view.insert(2);
        recv(
            &mut a,
            20,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );
        let asked = high_neighbors(&io);
        assert_eq!(asked.len(), 1, "one High ask in flight, got {asked:?}");
        io.clear();

        recv(&mut a, asked[0], neighbor(Priority::High), &mut io);

        assert!(
            high_neighbors(&io).is_empty(),
            "the answer gave the node a counted neighbor, got {:?}",
            high_neighbors(&io)
        );
    }

    // A lone node has a High refill ask in flight to P, and learns Q meanwhile (no second ask goes
    // out). The application then leaves P. The leave ends the ask of P and does not refill, and the
    // old refill timer of P is the retry of the lone node: it asks Q. Without it the node would
    // wait with Q in its passive view for the next shuffle. Pins the retry (it is not a retry of P).
    #[test]
    fn the_refill_timer_of_a_peer_that_left_still_asks_the_next_passive_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        a.passive_view.insert(1);
        recv(
            &mut a,
            20,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );
        assert_eq!(high_neighbors(&io), vec![1], "the refill ask to P");
        a.passive_view.insert(2);
        a.handle(InEvent::Leave(vec![1]), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );

        assert_eq!(
            high_neighbors(&io),
            vec![2],
            "the timer is the retry of the lone node: it asks Q, never P"
        );
    }

    // A refused ask ends the hold on the connection of its peer. The timer of that ask is the
    // retry, and the retry asks the same peer again with no message of it. The timer of the retry
    // must not close a connection that the node never put off closing.
    #[test]
    fn a_refused_ask_leaves_no_hold_for_the_retry_of_the_same_peer() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[1], 0), &mut io);
        recv(&mut a, 1, disconnect(true, false), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );
        assert_eq!(
            high_neighbors(&io),
            vec![1],
            "the timer of the refused ask is the retry: the only passive peer is asked again"
        );
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );

        assert_eq!(
            disconnects(&io, 1),
            0,
            "the peer sent nothing since its refusal: no connection of it is held"
        );
    }

    // The hold on a connection ends with the pending request, whichever way the request ends. A
    // hold that outlived its request would let a later ask of the same peer close a connection
    // that the node never put off closing.
    fn a_lone_node_that_holds_the_connection_of_its_shuffle_sender() -> (TestState, Io) {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[1], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![1], "the node asks the sender");
        assert_eq!(
            disconnects(&io, 1),
            0,
            "the cleanup put the disconnect of the sender off"
        );
        io.clear();
        (a, io)
    }

    #[test]
    fn the_answer_of_a_held_peer_ends_the_hold() {
        let (mut a, mut io) = a_lone_node_that_holds_the_connection_of_its_shuffle_sender();

        recv(&mut a, 1, neighbor(Priority::High), &mut io);

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );
        assert_eq!(disconnects(&io, 1), 0, "the peer is active: its link stays");
    }

    // A lone node holds the connection of its shuffle sender while its High ask waits for the
    // answer. The sender refuses with a `Disconnect`. The refusal ends the ask, and whoever ends a
    // held ask owes the close of the connection: the timer closes it, a leave closes it, and so
    // does a refusal. Nothing else closes it.
    #[test]
    fn the_refusal_of_a_held_peer_releases_its_connection() {
        let (mut a, mut io) = a_lone_node_that_holds_the_connection_of_its_shuffle_sender();

        recv(&mut a, 1, disconnect(true, false), &mut io);

        assert_eq!(
            disconnects(&io, 1),
            1,
            "the refusal ended the held ask: the connection that the hold kept is released"
        );
        io.clear();

        recv(
            &mut a,
            3,
            Message::ShuffleReply(ShuffleReply::empty()),
            &mut io,
        );

        assert!(
            high_neighbors(&io).is_empty(),
            "the cooldown of the refusal still holds after the release, got {:?}",
            high_neighbors(&io)
        );
    }

    #[test]
    fn the_refusal_of_a_held_peer_ends_the_hold() {
        let (mut a, mut io) = a_lone_node_that_holds_the_connection_of_its_shuffle_sender();

        recv(&mut a, 1, disconnect(true, false), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );

        assert_eq!(
            disconnects(&io, 1),
            0,
            "the refusal ended the ask and its hold: the timer closes nothing"
        );
    }

    #[test]
    fn the_close_of_a_held_connection_ends_the_hold() {
        let (mut a, mut io) = a_lone_node_that_holds_the_connection_of_its_shuffle_sender();

        a.handle(InEvent::PeerDisconnected(1), &mut io);
        io.clear();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );

        assert_eq!(
            disconnects(&io, 1),
            0,
            "the close ended the ask and its hold: the timer closes nothing"
        );
    }

    #[test]
    fn the_last_timer_of_a_held_peer_ends_the_hold() {
        let (mut a, mut io) = a_lone_node_that_holds_the_connection_of_its_shuffle_sender();

        a.handle(
            InEvent::TimerExpired(Timer::PendingNeighborRequest(1)),
            &mut io,
        );

        assert_eq!(
            disconnects(&io, 1),
            1,
            "no answer came: the timer closes the held connection"
        );
    }

    // A refused high priority ask has its own timer, and the timer is the retry. A refusal that
    // asked at once would make a loop at the speed of the network when the only passive peer
    // refuses every time. A lone node asks 1 time per timer.
    #[test]
    fn a_lone_node_whose_only_passive_peer_refuses_every_time_asks_once_per_timer() {
        let mut a = state(0);
        let mut io = Io::new();
        recv(&mut a, 1, shuffle_of(1, &[2], 0), &mut io);
        assert_eq!(high_neighbors(&io), vec![2], "the first ask");

        for round in 0..3 {
            io.clear();
            recv(
                &mut a,
                2,
                Message::ShuffleReply(ShuffleReply { nodes: vec![] }),
                &mut io,
            );
            recv(&mut a, 2, disconnect(true, false), &mut io);
            assert!(
                high_neighbors(&io).is_empty(),
                "round {round}: a refusal asks nobody, the timer of the refused ask is the retry"
            );
            io.clear();

            a.handle(
                InEvent::TimerExpired(Timer::PendingNeighborRequest(2)),
                &mut io,
            );

            assert_eq!(
                high_neighbors(&io),
                vec![2],
                "round {round}: 1 ask for each timer"
            );
        }
    }

    // A leave by the application does not refill the active view. This is the contract of
    // `handle_leave`, and the refill of a lone node on a freed slot does not change it.
    #[test]
    fn a_leave_of_a_peer_with_a_pending_request_does_not_refill_a_lone_node() {
        let (mut a, mut io) = a_lone_node_with_a_full_budget_and_a_passive_peer();

        a.handle(InEvent::Leave(vec![1]), &mut io);

        assert!(
            high_neighbors(&io).is_empty(),
            "a leave asks nobody: {:?}",
            sent(&io)
        );
    }
}

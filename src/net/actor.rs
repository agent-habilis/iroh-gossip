//! The actor that owns the protocol state and drives the connections.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::Arc,
};

use bytes::Bytes;
use iroh::{
    endpoint::{Connection, ConnectionError},
    Endpoint, EndpointAddr, EndpointId, PublicKey, RelayUrl, Watcher,
};
use n0_error::e;
use n0_future::{
    task::JoinSet,
    time::{self, Duration, Instant, Interval, MissedTickBehavior},
    Stream, StreamExt as _,
};
use rand::{rngs::StdRng, SeedableRng};
use tokio::sync::mpsc;
use tracing::{debug, error_span, trace, warn, Instrument};

use super::{
    address_lookup::{decode_peer_data, encode_peer_data, GossipAddressLookup},
    conn::{connection_loop, task_output, ConnectionLoopError, Leases, CLOSE_QUEUE_FULL},
    dial_log::{DialFailure, DialLog, Level},
    dialer::Dialer,
    peers::{Finished, PeerState, PEER_RETENTION},
    queue::{self, Pushed},
    subscriptions::{
        all_eager_peers_busy, topic_subscriber_loop, SubscriptionCommands, TopicHandles,
        BROADCAST_RECHECK_INTERVAL, STALLED_RECHECK_INTERVAL, TOPIC_EVENT_CAP,
    },
    InEvent, Join, ProtoCommand, ProtoEvent, ProtoMessage, QueueOptions, Timer, ToActor, ALPN,
};
use crate::{
    api::{Command, SendRoom},
    error::Error,
    metrics::Metrics,
    proto::{self, hyparview, state::MessageKind, util::TimerMap, PeerData, Scope, TopicId, IO},
};

#[cfg(test)]
mod tests;

/// The settings that the [`Builder`] passes to the actor.
///
/// [`Builder`]: super::Builder
#[derive(Debug, Clone)]
pub(super) struct ActorConfig {
    pub(super) proto: proto::Config,
    pub(super) alpn: Bytes,
    pub(super) send_queue: QueueOptions,
    /// See [`Builder::max_peer_streams`]. `None` keeps the limit of the endpoint.
    ///
    /// [`Builder::max_peer_streams`]: super::Builder::max_peer_streams
    pub(super) max_peer_streams: Option<u32>,
    /// See [`Builder::accept_relay`].
    ///
    /// [`Builder::accept_relay`]: super::Builder::accept_relay
    pub(super) accept_relay: RelayFilter,
    /// See [`Builder::peer_data`].
    ///
    /// [`Builder::peer_data`]: super::Builder::peer_data
    pub(super) peer_data: bool,
    /// See [`Builder::topic_event_capacity`].
    ///
    /// [`Builder::topic_event_capacity`]: super::Builder::topic_event_capacity
    pub(super) topic_event_capacity: usize,
}

/// Decides which relay URLs of other peers the address lookup takes.
#[derive(Clone)]
pub(super) struct RelayFilter(pub(super) Arc<dyn Fn(&RelayUrl) -> bool + Send + Sync>);

impl Default for RelayFilter {
    fn default() -> Self {
        Self(Arc::new(|_| true))
    }
}

impl std::fmt::Debug for RelayFilter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("RelayFilter")
    }
}

impl Default for ActorConfig {
    fn default() -> Self {
        Self {
            proto: Default::default(),
            alpn: ALPN.to_vec().into(),
            send_queue: Default::default(),
            max_peer_streams: None,
            accept_relay: Default::default(),
            peer_data: true,
            topic_event_capacity: TOPIC_EVENT_CAP,
        }
    }
}

/// The capacity of the channel from the [`Gossip`] handle to the actor.
///
/// [`Gossip`]: super::Gossip
const TO_ACTOR_CAP: usize = 64;
/// The capacity of the channel from the connection tasks to the actor.
const IN_EVENT_CAP: usize = 1024;

/// The actor that owns the protocol state and the peers, and runs the connection tasks.
pub(super) struct Actor {
    /// The state of the gossip protocol.
    proto: proto::State<PublicKey, StdRng>,
    state: ActorState,
    /// The endpoint of this node.
    endpoint: Endpoint,
    /// Messages from the [`Gossip`] handle.
    ///
    /// [`Gossip`]: super::Gossip
    to_actor_rx: mpsc::Receiver<ToActor>,
    /// Sender for the state input (cloned into the connection loops)
    in_event_tx: mpsc::Sender<InEvent>,
    /// Input events to the state (emitted from the connection loops)
    in_event_rx: mpsc::Receiver<InEvent>,
    /// Sweeps idle peers after their retention period.
    peer_cleanup: Interval,
    /// Receives subscription commands and applies broadcast backpressure.
    command_rx: SubscriptionCommands,
    /// Tasks for the connection loops, to keep track of panics.
    connection_tasks: JoinSet<(EndpointId, Connection, Result<bool, ConnectionLoopError>)>,
    topic_event_forwarders: JoinSet<TopicId>,
    metrics: Arc<Metrics>,
}

/// The most dials that run at once for peers that the walks of others name.
const MAX_WALK_DIALS: usize = 64;

/// The state of the actor that the protocol reads and changes through [`ActorIO`].
struct ActorState {
    /// Map of peers to their state.
    peers: HashMap<EndpointId, PeerState>,
    /// The size of the queue to each peer, see [`QueueOptions::size`].
    send_queue_size: usize,
    /// See [`ActorConfig::max_peer_streams`].
    max_peer_streams: Option<u32>,
    /// The capacity of the event queue of each topic.
    topic_event_capacity: usize,
    accept_relay: RelayFilter,
    /// The peers that the walks of others made us dial, see [`MAX_WALK_DIALS`].
    walk_dials: HashSet<EndpointId>,
    /// Dial machine to connect to peers.
    dialer: Dialer,
    /// The dials that the current event asked for, started right after it.
    wanted_dials: Vec<EndpointId>,
    /// The log level of each failed dial.
    dial_log: DialLog,
    /// Map of topics to their state.
    topics: HashMap<TopicId, TopicHandles>,
    /// Internal queue of topics to close because all handles were dropped.
    quit_queue: VecDeque<TopicId>,
    /// Events that the handling of an event caused, handled after it.
    follow_ups: VecDeque<InEvent>,
    /// Queued timers
    timers: TimerMap<Timer>,
    address_lookup: GossipAddressLookup,
    metrics: Arc<Metrics>,
    /// The peers that overflowed in the current call of [`Actor::run_proto`].
    overflowed_peers: Vec<EndpointId>,
    /// How soon [`Actor::update_room`] must run again if no event comes.
    room_recheck: Option<Duration>,
}

impl ActorState {
    /// Whether a dial of `peer` runs, or starts after the current event.
    fn is_dialing(&self, peer: EndpointId) -> bool {
        self.dialer.is_dialing(peer) || self.wanted_dials.contains(&peer)
    }
}

impl Actor {
    pub(super) fn new(
        endpoint: Endpoint,
        config: ActorConfig,
        metrics: Arc<Metrics>,
        address_lookup: GossipAddressLookup,
    ) -> (Self, mpsc::Sender<ToActor>) {
        let ActorConfig {
            proto: proto_config,
            alpn,
            send_queue,
            max_peer_streams,
            accept_relay,
            peer_data,
            topic_event_capacity,
        } = config;
        let peer_id = endpoint.id();
        let proto = proto::State::new(
            peer_id,
            Default::default(),
            proto_config,
            rand::rngs::StdRng::from_rng(&mut rand::rng()),
        );
        let proto = if peer_data {
            proto
        } else {
            proto.without_peer_data()
        };
        let send_queue_size = queue::queue_size(send_queue.size, proto.max_message_size());
        let (to_actor_tx, to_actor_rx) = mpsc::channel(TO_ACTOR_CAP);
        let (in_event_tx, in_event_rx) = mpsc::channel(IN_EVENT_CAP);
        let mut peer_cleanup = time::interval(PEER_RETENTION);
        peer_cleanup.set_missed_tick_behavior(MissedTickBehavior::Delay);

        let state = ActorState {
            peers: Default::default(),
            send_queue_size,
            max_peer_streams,
            accept_relay,
            topic_event_capacity,
            walk_dials: Default::default(),
            dialer: Dialer::new(endpoint.clone(), alpn),
            wanted_dials: Default::default(),
            dial_log: Default::default(),
            topics: Default::default(),
            quit_queue: Default::default(),
            follow_ups: Default::default(),
            timers: TimerMap::default(),
            address_lookup,
            metrics: metrics.clone(),
            overflowed_peers: Vec::new(),
            room_recheck: None,
        };

        let actor = Actor {
            proto,
            state,
            endpoint,
            to_actor_rx,
            in_event_rx,
            in_event_tx,
            command_rx: SubscriptionCommands::default(),
            peer_cleanup,
            connection_tasks: Default::default(),
            topic_event_forwarders: Default::default(),
            metrics,
        };

        (actor, to_actor_tx)
    }

    pub(super) async fn run(mut self) {
        let mut addr_update_stream = self.setup();

        while self.event_loop(&mut addr_update_stream).await {}
    }

    /// Handles a message from the [`Gossip`] handle, and returns `false` to stop the actor.
    ///
    /// [`Gossip`]: super::Gossip
    fn on_message(&mut self, msg: Option<ToActor>) -> bool {
        if msg.is_some() {
            self.metrics.actor_tick_rx.inc();
        }
        match msg {
            Some(ToActor::Join(join)) => {
                self.on_join(join, Instant::now());
                true
            }
            Some(ToActor::Connection(conn)) => {
                self.add_connection(conn);
                true
            }
            Some(ToActor::Shutdown { reply }) => {
                debug!("received shutdown message, quit all topics");
                self.state
                    .quit_queue
                    .extend(self.state.topics.keys().copied());
                self.process_quit_queue(Instant::now());
                debug!("all topics quit, stop gossip actor");
                reply.send(()).ok();
                false
            }
            None => {
                debug!("all gossip handles dropped, stop gossip actor");
                false
            }
        }
    }

    /// Performs the initial actor setup to run the [`Actor::event_loop`].
    ///
    /// Passes our current address to the protocol state as our peer data, and returns the stream
    /// of address updates.
    fn setup(&mut self) -> impl Stream<Item = EndpointAddr> + Send + Unpin + use<> {
        let addr_update_stream = self.endpoint.watch_addr().stream();
        let initial_addr = self.endpoint.addr();
        self.on_addr_update(initial_addr);
        addr_update_stream
    }

    /// One event loop processing step.
    ///
    /// Returns `false` when the actor should stop.
    async fn event_loop(
        &mut self,
        addr_updates: &mut (impl Stream<Item = EndpointAddr> + Send + Unpin),
    ) -> bool {
        self.metrics.actor_tick_main.inc();
        // A shutdown skips the other branches. It waits only for the messages of the
        // handle queued before it. Each tick still runs the select below, so these
        // messages starve no other branch.
        if let Ok(msg) = self.to_actor_rx.try_recv() {
            if !self.on_message(Some(msg)) {
                return false;
            }
        }
        // Not biased: a publisher that always has a command ready would starve the
        // branches after it, such as received messages, timers and closed connections.
        tokio::select! {
            msg = self.to_actor_rx.recv() => {
                if !self.on_message(msg) {
                    return false;
                }
            }
            Some((topic, command)) = self.command_rx.next(|topic| {
                all_eager_peers_busy(&self.proto, &self.state.peers, topic)
            }), if !self.command_rx.is_empty() => {
                self.on_command(topic, command);
            },
            // A writer task makes room, and no event tells us.
            _ = async {
                match self.state.room_recheck {
                    Some(after) => time::sleep(after).await,
                    None => std::future::pending().await,
                }
            } => {},
            _ = self.peer_cleanup.tick(), if !self.state.peers.is_empty() => {
                self.forget_peers(Instant::now());
            },
            Some(new_address) = addr_updates.next() => {
                self.metrics.actor_tick_endpoint.inc();
                self.on_addr_update(new_address);
            }
            (peer_id, res) = self.state.dialer.next_conn() => {
                self.metrics.actor_tick_dialer.inc();
                match res {
                    Ok(conn) => {
                        debug!(peer = %peer_id.fmt_short(), "dial successful");
                        self.state.dial_log.succeeded(peer_id);
                        self.metrics.actor_tick_dialer_success.inc();
                        self.add_connection(conn);
                    }
                    Err(err) => {
                        self.log_failed_dial(peer_id, &err);
                        self.metrics.actor_tick_dialer_failure.inc();
                        self.on_dial_failed(peer_id);
                    }
                }
            }
            event = self.in_event_rx.recv() => {
                self.metrics.actor_tick_in_event_rx.inc();
                let event = event.expect("unreachable: in_event_tx is never dropped before receiver");
                self.handle_in_event(event, Instant::now());
            }
            _ = async {
                match self.state.timers.first() {
                    Some(instant) => time::sleep_until(*instant).await,
                    None => std::future::pending().await,
                }
            } => {
                self.metrics.actor_tick_timers.inc();
                let now = Instant::now();
                while let Some((_instant, timer)) = self.state.timers.pop_before(now) {
                    self.handle_in_event(InEvent::TimerExpired(timer), now);
                }
            }
            Some(res) = self.connection_tasks.join_next(), if !self.connection_tasks.is_empty() => {
                let Some((peer_id, conn, result)) = task_output(res) else {
                    debug!("connection task cancelled, the runtime shuts down");
                    return false;
                };
                self.on_conn_task_finished(peer_id, conn, result);
            }
            Some(res) = self.topic_event_forwarders.join_next(), if !self.topic_event_forwarders.is_empty() => {
                let Some(topic_id) = task_output(res) else {
                    debug!("topic task cancelled, the runtime shuts down");
                    return false;
                };
                if let Some(handles) = self.state.topics.get_mut(&topic_id) {
                    if handles.is_empty() {
                        self.state.quit_queue.push_back(topic_id);
                        self.process_quit_queue(Instant::now());
                    }
                }
            }
        }

        // After what the event pushed, released or changed.
        self.update_room(Instant::now());
        true
    }

    fn on_addr_update(&mut self, endpoint_addr: EndpointAddr) {
        let peer_data = encode_peer_data(&endpoint_addr.into());
        self.handle_in_event(InEvent::UpdatePeerData(peer_data), Instant::now());
    }

    fn on_command(&mut self, topic: TopicId, command: Option<Command>) {
        trace!(?topic, ?command, "handle command");
        let Some(handles) = self.state.topics.get_mut(&topic) else {
            warn!("received command for unknown topic");
            return;
        };
        match command {
            Some(command) => {
                let command = match command {
                    Command::Broadcast(message) => ProtoCommand::Broadcast(message, Scope::Swarm),
                    Command::BroadcastNeighbors(message) => {
                        ProtoCommand::Broadcast(message, Scope::Neighbors)
                    }
                    Command::JoinPeers(peers) => {
                        for peer in &peers {
                            self.add_held_address(*peer);
                            self.state.dialer.redial_if_old(*peer);
                        }
                        ProtoCommand::Join(peers)
                    }
                    Command::LeavePeers(peers) => ProtoCommand::LeavePeers(peers),
                    Command::NeighborPeers(peers) => ProtoCommand::Neighbor(peers),
                    Command::UncountedPeers(peers) => ProtoCommand::UncountedPeers(peers),
                };
                let is_broadcast = matches!(command, ProtoCommand::Broadcast(..));
                self.handle_in_event(proto::InEvent::Command(topic, command), Instant::now());
                if is_broadcast {
                    if let Some(handles) = self.state.topics.get_mut(&topic) {
                        handles.admitted += 1;
                    }
                }
            }
            None => {
                handles.command_receivers = handles
                    .command_receivers
                    .checked_sub(1)
                    .expect("finished command receiver must have been registered");
                if handles.is_empty() {
                    self.state.quit_queue.push_back(topic);
                    self.process_quit_queue(Instant::now());
                }
            }
        }
    }

    fn add_connection(&mut self, conn: Connection) {
        if let Some(max) = self.state.max_peer_streams {
            conn.set_max_concurrent_uni_streams(max.into());
        }
        let peer_id = conn.remote_id();
        let side = conn.side();
        let size = self.state.send_queue_size;
        let peer = self
            .state
            .peers
            .entry(peer_id)
            .or_insert_with(|| PeerState::new(size));
        // A failed dial dropped the queue, and with it a Join that waits for its answer.
        let lost_queue = peer.queue.is_closed();
        let queue_lease = peer.handle_connection(side, conn.stable_id());
        let lost_joins: Vec<TopicId> = match queue_lease {
            Some(_) if lost_queue => self.proto.topics_joining(&peer_id).collect(),
            _ => Vec::new(),
        };
        let initial_topics: Vec<TopicId> = match queue_lease {
            Some(_) => self.proto.topics_wanting(&peer_id).collect(),
            None => Vec::new(),
        };
        peer.add_topic_streams(&initial_topics);

        let leases = Leases {
            first: queue_lease,
            later: Some(peer.add_takeover(conn.stable_id())),
        };
        let aborted = peer.aborted.clone();
        let handles_close = peer.handles_close.clone();
        let max_message_size = self.proto.max_message_size();
        let in_event_tx = self.in_event_tx.clone();

        // Spawn a task for this connection
        self.connection_tasks.spawn(
            async move {
                let res = connection_loop(
                    peer_id,
                    conn.clone(),
                    aborted,
                    leases,
                    initial_topics,
                    in_event_tx,
                    max_message_size,
                    handles_close,
                )
                .await;
                // Closed here, so that a busy actor does not delay the close.
                if conn.close_reason().is_none() {
                    conn.close(0u32.into(), b"close from disconnect");
                }
                (peer_id, conn, res)
            }
            .instrument(error_span!("conn", peer = %peer_id.fmt_short())),
        );

        for topic in lost_joins {
            let join = InEvent::Command(topic, ProtoCommand::Join(vec![peer_id]));
            self.handle_in_event(join, Instant::now());
        }
    }

    fn log_failed_dial(&mut self, peer_id: EndpointId, err: &iroh::endpoint::ConnectError) {
        let failure = DialFailure::of(err, &self.endpoint);
        let level = self.state.dial_log.level(peer_id, failure, Instant::now());
        match level {
            Level::Debug => debug!(peer = %peer_id.fmt_short(), "dial failed: {err}"),
            Level::Warn => warn!(peer = %peer_id.fmt_short(), "dial failed: {err:#}"),
        }
    }

    fn on_dial_failed(&mut self, peer_id: EndpointId) {
        // A connection writes the queue, so the failed dial loses nothing.
        if self
            .state
            .peers
            .get(&peer_id)
            .is_none_or(|peer| peer.writer.is_none())
        {
            self.handle_in_event(InEvent::PeerDisconnected(peer_id), Instant::now());
        }
    }

    /// Removes the peers whose retention ended.
    fn forget_peers(&mut self, now: Instant) {
        // A pending dial may still need the capability learned on an earlier connection.
        self.state
            .peers
            .retain(|id, peer| self.state.dialer.is_dialing(*id) || !peer.can_forget(now));
    }

    #[tracing::instrument(name = "conn", skip_all, fields(peer = %peer_id.fmt_short()))]
    fn on_conn_task_finished(
        &mut self,
        peer_id: EndpointId,
        conn: Connection,
        task_result: Result<bool, ConnectionLoopError>,
    ) {
        // The receive loop sends its messages before its task ends. Handle the ones
        // still queued first, so that a message never comes after its own close.
        // Only those: other connections can refill the queue while we handle it.
        for _ in 0..self.in_event_rx.len() {
            let Ok(event) = self.in_event_rx.try_recv() else {
                break;
            };
            self.handle_in_event(event, Instant::now());
        }
        let reason = conn.close_reason().expect("closed by its task");
        let retired = matches!(task_result, Ok(true));
        let error = task_result.err();
        debug!(%reason, ?error, "connection closed");
        let now = Instant::now();
        let peer = self
            .state
            .peers
            .get_mut(&peer_id)
            .expect("unfinished connection must keep its peer state");
        if matches!(
            &reason,
            ConnectionError::ApplicationClosed(close) if close.error_code == CLOSE_QUEUE_FULL.into()
        ) {
            peer.forget_takeovers();
        }
        let finished = peer.connection_finished(conn.stable_id(), now, retired);
        match finished {
            Finished::Quiet => {}
            Finished::Handover => {
                let topics: Vec<TopicId> = self.proto.topics_wanting(&peer_id).collect();
                let peer = self.state.peers.get_mut(&peer_id).expect("checked above");
                if !peer.hand_over(topics) {
                    self.handle_in_event(InEvent::PeerDisconnected(peer_id), now);
                }
            }
            Finished::Disconnected => {
                debug!("active send connection closed, mark peer as disconnected");
                self.handle_in_event(InEvent::PeerDisconnected(peer_id), now);
            }
            Finished::Redial => {
                debug!("retired connection left messages, dial again");
                self.start_dial(peer_id);
            }
        }
    }

    /// Registers the topic of a join, and starts the join.
    fn on_join(&mut self, join: Join, now: Instant) {
        trace!(?join, "handle join");
        // The mode of a topic stays while the node has the topic.
        if let Some(mode) = self.proto.state(&join.topic_id).map(|s| s.is_lazy_only()) {
            if mode != join.lazy_only {
                join.registered
                    .send(Err(e!(Error::TopicMode { lazy_only: mode })))
                    .ok();
                return;
            }
        }
        let Join {
            topic_id,
            bootstrap,
            lazy_only,
            events_tx,
            commands_rx,
            registered,
        } = join;
        let TopicHandles {
            neighbors,
            room,
            events,
            command_receivers,
            ..
        } =
            self.state.topics.entry(topic_id).or_insert_with(|| {
                TopicHandles::with_event_capacity(self.state.topic_event_capacity)
            });
        // The watch is a copy of the neighbors of the protocol, and follows its events.
        debug_assert_eq!(
            *neighbors.borrow(),
            self.proto
                .neighbors(&topic_id)
                .copied()
                .collect::<indexmap::IndexSet<_>>(),
            "the watch and the protocol do not hold the same neighbors"
        );
        let subscriber =
            topic_subscriber_loop(events_tx, events.subscribe(), neighbors.subscribe());
        let forwarder = async move {
            subscriber.await;
            topic_id
        };
        self.topic_event_forwarders
            .spawn(forwarder.instrument(tracing::Span::current()));
        self.command_rx.insert(topic_id, commands_rx);
        *command_receivers += 1;
        let room = room.subscribe();

        let bootstrap = bootstrap.into_iter().collect();
        let join = if lazy_only {
            ProtoCommand::JoinLazyOnly(bootstrap)
        } else {
            ProtoCommand::Join(bootstrap)
        };
        self.handle_in_event(InEvent::Command(topic_id, join), now);
        // The caller may be gone already.
        registered.send(Ok(room)).ok();
    }

    fn handle_in_event(&mut self, event: InEvent, now: Instant) {
        self.handle_with_follow_ups(event, now);
        self.process_quit_queue(now);
    }

    /// Tells the dial log whether the node is alone. Each change of a topic or of a neighbor
    /// ends in [`Self::process_quit_queue`], so this runs at its end.
    fn note_alone(&mut self, now: Instant) {
        let mut topics = self.state.topics.keys();
        let alone = !self.state.topics.is_empty()
            && !topics.any(|topic| self.proto.neighbors(topic).next().is_some());
        self.state.dial_log.note_alone(alone, now);
    }

    /// Starts a dial of `peer`, if none runs. Each dial starts here or after
    /// [`Self::add_held_address`].
    fn start_dial(&mut self, peer: EndpointId) {
        self.add_held_address(peer);
        self.state.dialer.queue_dial(peer);
    }

    /// Gives the address lookup the address of `peer` that a topic holds. The lookup drops an
    /// address after a time, while the protocol still holds it and dials the peer. It counts as
    /// data from another peer: it fills a gap, and never replaces what the peer sent itself.
    /// When 2 topics hold different data for a peer, any 1 of them fills the gap.
    ///
    /// Each new place that starts a dial must go through [`Self::start_dial`].
    fn add_held_address(&mut self, peer: EndpointId) {
        for data in self.proto.data_of(&peer) {
            add_known_addrs(&self.state, peer, data, false);
        }
    }

    fn process_quit_queue(&mut self, now: Instant) {
        while let Some(topic_id) = self.state.quit_queue.pop_front() {
            self.drop_unsent_messages(topic_id);
            self.handle_with_follow_ups(InEvent::Command(topic_id, ProtoCommand::Quit), now);
            if self.state.topics.remove(&topic_id).is_some() {
                debug!(%topic_id, "no publisher or subscriber left, leave the topic");
            }
        }
        self.note_alone(now);
    }

    /// Drops what `topic_id` queued for each peer that no connection writes to yet, as a `Join`
    /// that waits for the dial. A `Disconnect` stays: the peer may hold us from before.
    fn drop_unsent_messages(&self, topic_id: TopicId) {
        let peers = self.state.peers.values();
        for peer in peers.filter(|peer| peer.writer.is_none()) {
            peer.queue.drop_unsent(topic_id, |message| {
                !matches!(
                    message.message,
                    proto::topic::Message::Swarm(hyparview::Message::Disconnect(_))
                )
            });
        }
    }

    fn handle_with_follow_ups(&mut self, event: InEvent, now: Instant) {
        self.run_proto(event, now);
        while let Some(event) = self.state.follow_ups.pop_front() {
            self.run_proto(event, now);
        }
    }

    /// Handles one event of the protocol, and queues the events it causes in [`ActorState::follow_ups`].
    fn run_proto(&mut self, event: InEvent, now: Instant) {
        // Drop the queue first, so that a message the event causes dials anew.
        if let InEvent::PeerDisconnected(peer) = &event {
            if let Some(peer) = self.state.peers.get_mut(peer) {
                peer.discard_queue(now);
            }
        }
        // The follow-up disconnect drops what we would queue for the peers that
        // overflowed, so we neither reopen their queue nor dial them.
        self.state.overflowed_peers.clear();
        trace!(?event, "handle in_event");
        if let InEvent::RecvMessage(_from, message) = &event {
            let len = postcard::experimental::serialized_size(&message.message).ok();
            track_message(message.kind(), len, false, &self.metrics);
        }
        let may_affect_membership = event.may_affect_membership();
        let sender = match &event {
            InEvent::RecvMessage(from, _) => Some(*from),
            _ => None,
        };
        let walk_from = match &event {
            InEvent::RecvMessage(from, message) => match message.message {
                proto::topic::Message::Swarm(
                    hyparview::Message::ForwardJoin(_) | hyparview::Message::Shuffle(_),
                ) => Some(*from),
                _ => None,
            },
            _ => None,
        };
        let mut io = ActorIO {
            sender,
            walk_from,
            state: &mut self.state,
            now,
            opened_queue: false,
            new_topic_streams: Vec::new(),
        };
        self.proto.handle(event, now, &mut io);
        let (opened_queue, new_topic_streams) = (io.opened_queue, io.new_topic_streams);
        for peer in std::mem::take(&mut self.state.wanted_dials) {
            self.start_dial(peer);
        }
        let proto = &self.proto;
        // Close the queue of each peer that no topic wants, and finish the stream of each
        // topic that no longer wants its peer. After a membership event, any topic can stop
        // wanting a peer, so check all of them. Other events change no wants, so only a topic
        // with a new stream can be unwanted, as for a Plumtree reply or a shuffle.
        if may_affect_membership || opened_queue {
            for (peer_id, peer) in self.state.peers.iter_mut() {
                if !peer.queue.is_closed() && !proto.wants_connection(peer_id) {
                    peer.queue.close();
                }
                peer.finish_unwanted_streams(|topic| proto.topic_wants_connection(topic, peer_id));
            }
        } else {
            for (peer_id, topic) in new_topic_streams {
                if let Some(peer) = self.state.peers.get_mut(&peer_id) {
                    if !proto.topic_wants_connection(&topic, &peer_id) {
                        peer.finish_topic_stream(topic);
                    }
                }
            }
        }
    }

    /// Publishes the [`SendRoom`] of each topic.
    fn update_room(&mut self, now: Instant) {
        for peer in self.state.peers.values_mut() {
            let (busy, left) = (peer.queue.is_busy(), peer.queue.left_bytes());
            peer.stall.observe(now, busy, left);
        }
        let mut recheck = None;
        for (topic, handles) in &self.state.topics {
            let mut has_room = true;
            let mut stalled = Vec::new();
            for id in self.proto.eager_peers(topic) {
                let Some(peer) = self.state.peers.get(id) else {
                    continue;
                };
                if peer.stall.is_stalled() {
                    stalled.push(*id);
                } else if peer.queue.is_busy() {
                    has_room = false;
                }
            }
            // A sender waits for room, so look soon. A stalled peer only leaves a list.
            let after = if !has_room {
                Some(BROADCAST_RECHECK_INTERVAL)
            } else if !stalled.is_empty() {
                Some(STALLED_RECHECK_INTERVAL)
            } else {
                None
            };
            recheck = recheck.into_iter().chain(after).min();
            let room = SendRoom {
                has_room,
                stalled,
                admitted: handles.admitted,
            };
            handles.room.send_if_modified(|old| {
                let changed = *old != room;
                *old = room;
                changed
            });
        }
        self.state.room_recheck = recheck;
    }

    #[cfg(test)]
    fn joined(&self, topic: &TopicId) -> bool {
        self.proto.neighbors(topic).next().is_some()
    }
}

/// Counts a message of `len` encoded bytes in the metrics, sent or received.
fn track_message(kind: MessageKind, len: Option<usize>, sent: bool, metrics: &Metrics) {
    let len = len.unwrap_or(0) as u64;
    let (count, size) = match (kind, sent) {
        (MessageKind::Data, true) => (&metrics.msgs_data_sent, &metrics.msgs_data_sent_size),
        (MessageKind::Data, false) => (&metrics.msgs_data_recv, &metrics.msgs_data_recv_size),
        (MessageKind::Control, true) => (&metrics.msgs_ctrl_sent, &metrics.msgs_ctrl_sent_size),
        (MessageKind::Control, false) => (&metrics.msgs_ctrl_recv, &metrics.msgs_ctrl_recv_size),
    };
    count.inc();
    size.inc_by(len);
}

/// The [`IO`] of the protocol state for one call of [`proto::State::handle`].
///
/// It sends to the peers and the topics, and sets the timers.
struct ActorIO<'a> {
    /// The sender of the walk that the current event carries.
    walk_from: Option<PublicKey>,
    /// The peer that sent the message of the current event.
    sender: Option<PublicKey>,
    state: &'a mut ActorState,
    now: Instant,
    /// Whether a send opened a closed queue.
    opened_queue: bool,
    /// The topics that send their first message to a peer in this event, so that the writer opens a new stream for them.
    ///
    /// It stays empty while the topics send only to peers that they already use.
    new_topic_streams: Vec<(PublicKey, TopicId)>,
}

impl IO<PublicKey> for ActorIO<'_> {
    fn send(&mut self, peer_id: PublicKey, message: ProtoMessage) -> Option<ProtoMessage> {
        let state = &mut *self.state;
        trace!(peer = %peer_id.fmt_short(), ?message, "send");
        if state.overflowed_peers.contains(&peer_id) {
            return None;
        }
        // A walk makes us send to a peer that another one names. A new dial for it takes a slot.
        let needs_dial = self.walk_from.is_some_and(|from| from != peer_id)
            && !state.is_dialing(peer_id)
            && state
                .peers
                .get(&peer_id)
                .is_none_or(|peer| peer.writer.is_none());
        if needs_dial {
            let (dialer, wanted) = (&state.dialer, &state.wanted_dials);
            state
                .walk_dials
                .retain(|id| dialer.is_dialing(*id) || wanted.contains(id));
            if state.walk_dials.len() >= MAX_WALK_DIALS {
                state.overflowed_peers.push(peer_id);
                // A neighbor request waits for an answer: tell the protocol that none comes.
                if matches!(
                    message.message,
                    proto::topic::Message::Swarm(hyparview::Message::Neighbor(_))
                ) {
                    state
                        .follow_ups
                        .push_back(InEvent::PeerDisconnected(peer_id));
                }
                return None;
            }
            state.walk_dials.insert(peer_id);
        }
        let size = state.send_queue_size;
        let peer = state
            .peers
            .entry(peer_id)
            .or_insert_with(|| PeerState::new(size));
        self.opened_queue |= peer.queue.is_closed();
        let len = postcard::experimental::serialized_size(&message.message).ok();
        let (kind, topic) = (message.kind(), message.topic);
        let dropped = match peer.push(message, len) {
            Pushed::Queued => {
                track_message(kind, len, true, &state.metrics);
                // A dropped message opens no stream, so only a queued one counts.
                if peer.add_topic_stream(topic) {
                    self.new_topic_streams.push((peer_id, topic));
                }
                None
            }
            Pushed::Dropped(message) => {
                trace!(peer = %peer_id.fmt_short(), "send queue full, drop the message");
                state.metrics.msgs_dropped.inc();
                Some(message)
            }
            Pushed::Overflow => {
                warn!(peer = %peer_id.fmt_short(), "send queue full with a control message, abort the peer");
                peer.abort(self.now);
                state.overflowed_peers.push(peer_id);
                state
                    .follow_ups
                    .push_back(InEvent::PeerDisconnected(peer_id));
                state.metrics.peers_send_queue_full.inc();
                None
            }
        };
        // Also after a dropped message, which can reopen a full closed queue.
        // The protocol state is borrowed here, so the dial starts after the event.
        // `peer` is borrowed from the state, so this reads the fields and not `is_dialing`.
        let dials = state.dialer.is_dialing(peer_id) || state.wanted_dials.contains(&peer_id);
        if peer.needs_dial() && !dials {
            debug!(peer = %peer_id.fmt_short(), "start to dial");
            state.wanted_dials.push(peer_id);
        }
        // An open queue without a writer relies on the dial: it either
        // supplies the writer, or its failure disconnects the peer.
        debug_assert!(
            peer.writer.is_some()
                || peer.queue.is_closed()
                || dials
                || state.wanted_dials.contains(&peer_id),
            "open queue without a writer or a dial"
        );
        dropped
    }

    fn emit(&mut self, topic_id: TopicId, event: ProtoEvent) {
        trace!(?topic_id, ?event, "emit");
        match &event {
            ProtoEvent::NeighborUp(_) => {
                self.state.metrics.neighbor_up.inc();
            }
            ProtoEvent::NeighborDown(_) => {
                self.state.metrics.neighbor_down.inc();
            }
            _ => {}
        }
        let Some(handles) = self.state.topics.get_mut(&topic_id) else {
            warn!(?topic_id, "gossip state emitted event for unknown topic");
            return;
        };
        match &event {
            ProtoEvent::NeighborUp(peer) => {
                handles.neighbors.send_modify(|set| _ = set.insert(*peer))
            }
            ProtoEvent::NeighborDown(peer) => handles
                .neighbors
                .send_modify(|set| _ = set.shift_remove(peer)),
            _ => {}
        }
        handles.events.send(event).ok();
        if handles.is_empty() {
            self.state.quit_queue.push_back(topic_id);
        }
    }

    fn schedule(&mut self, delay: Duration, timer: Timer) {
        trace!(?delay, ?timer, "schedule");
        self.state.timers.insert(self.now + delay, timer);
    }

    fn peer_data(&mut self, endpoint_id: PublicKey, data: PeerData) {
        let from_itself = self.sender == Some(endpoint_id);
        add_known_addrs(self.state, endpoint_id, &data, from_itself);
    }
}

/// Puts the addresses in `data` of `peer` into the address lookup, with the relay url only if the
/// filter accepts it.
fn add_known_addrs(state: &ActorState, peer: EndpointId, data: &PeerData, from_itself: bool) {
    let addr_info = match decode_peer_data(data) {
        Ok(addr_info) => addr_info,
        Err(err) => {
            // `debug`: a remote peer decides how often this comes.
            let len = data.as_bytes().len();
            debug!(peer = %peer.fmt_short(), len, "Failed to decode peer data: {err}");
            return;
        }
    };
    debug!(peer = ?peer, "add known addrs: {addr_info:?}");
    let mut endpoint_addr = EndpointAddr::new(peer);
    for addr in addr_info.direct_addresses {
        endpoint_addr = endpoint_addr.with_ip_addr(addr);
    }
    let accept = &state.accept_relay.0;
    if let Some(relay_url) = addr_info.relay_url.filter(|url| accept(url)) {
        endpoint_addr = endpoint_addr.with_relay_url(relay_url);
    }
    if from_itself {
        state.address_lookup.add(endpoint_addr);
    } else {
        state.address_lookup.add_from_other(endpoint_addr);
    }
}

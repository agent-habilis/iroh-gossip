//! The state of subscribed topics, and the loops that feed commands into the protocol.

use std::{
    collections::{BTreeSet, HashMap},
    future::Future,
    pin::Pin,
    task::{ready, Context, Poll},
    time::Duration,
};

use indexmap::IndexSet;
use iroh::{EndpointId, PublicKey};
use n0_future::{
    time::{self, Instant, Sleep},
    FuturesUnordered, StreamExt as _,
};
use rand::rngs::StdRng;
use tokio::sync::{broadcast, mpsc, watch};

use super::{peers::PeerState, ProtoEvent};
use crate::{
    api::{Command, Event, SendRoom},
    proto::{self, TopicId},
};

/// Channel capacity for broadcast subscriber event queue (one per topic)
pub(super) const TOPIC_EVENT_CAP: usize = 256;

/// How often a waiting broadcast checks the current queue pressure again.
pub(super) const BROADCAST_RECHECK_INTERVAL: Duration = Duration::from_millis(10);

/// How often the actor looks again for a stalled peer whose queue drained.
pub(super) const STALLED_RECHECK_INTERVAL: Duration = Duration::from_secs(1);

/// How long one broadcast may wait for queue pressure to ease.
///
/// This bounds admission waiting, not API channel backlog or delivery time.
pub(super) const BROADCAST_WAIT_LIMIT: Duration = Duration::from_millis(100);

/// The senders and subscribers of a topic.
#[derive(Debug)]
pub(super) struct TopicHandles {
    /// The neighbors now, in the order in which the links started. It changes before the event of the change goes to `events`, so a
    /// subscriber that missed events finds here at least what it missed.
    pub(super) neighbors: watch::Sender<IndexSet<EndpointId>>,
    pub(super) events: broadcast::Sender<ProtoEvent>,
    /// See [`SendRoom`].
    pub(super) room: watch::Sender<SendRoom>,
    /// The local broadcasts that the actor handled, see [`SendRoom::admitted`].
    pub(super) admitted: u64,
    /// Counts subscription command receivers, including those waiting to publish.
    ///
    /// A receiver remains counted until the actor processes its end.
    pub(super) command_receivers: usize,
}

impl Default for TopicHandles {
    fn default() -> Self {
        Self::with_event_capacity(TOPIC_EVENT_CAP)
    }
}

impl TopicHandles {
    /// The handles of a topic whose event queue holds `capacity` events, 1 at least.
    pub(super) fn with_event_capacity(capacity: usize) -> Self {
        let (events, _) = broadcast::channel(capacity.max(1));
        Self {
            neighbors: Default::default(),
            room: Default::default(),
            admitted: 0,
            command_receivers: 0,
            events,
        }
    }
}

/// Returns whether all eager targets that are not stalled have busy data queues.
///
/// No such targets, or one of them with room, lets a local broadcast proceed. A stalled
/// target takes too little to be worth a wait, so it counts neither way. The receiver
/// calls this before admitting a broadcast and when retrying one.
/// Pressure can come from local publications, relayed traffic, or slow receivers.
pub(super) fn all_eager_peers_busy(
    state: &proto::State<PublicKey, StdRng>,
    peers: &HashMap<EndpointId, PeerState>,
    topic: TopicId,
) -> bool {
    let mut counted = state
        .eager_peers(&topic)
        .map(|peer| peers.get(peer))
        .filter(|peer| !peer.is_some_and(|peer| peer.stall.is_stalled()))
        .peekable();
    counted.peek().is_some() && counted.all(|peer| peer.is_some_and(|peer| peer.queue.is_busy()))
}

impl TopicHandles {
    /// Returns whether the topic has no publisher and no subscriber left.
    pub(super) fn is_empty(&self) -> bool {
        self.command_receivers == 0 && self.events.receiver_count() == 0
    }
}

/// Sends the events of a topic to one subscriber, until the topic or the subscriber ends.
///
/// `known` is what the events that the subscriber got add up to. The events of a topic are the
/// changes of `neighbors`, but a subscriber does not see each of them: not those from before it
/// subscribed, and not those that it missed because it read too slowly ([`Event::Lagged`]). In both
/// cases it gets the difference to the neighbors of the topic. An event of the queue that the
/// difference had already is not sent again.
pub(super) async fn topic_subscriber_loop(
    sender: mpsc::Sender<Event>,
    mut topic_events: broadcast::Receiver<ProtoEvent>,
    neighbors: watch::Receiver<IndexSet<EndpointId>>,
) {
    let mut known = BTreeSet::new();
    let mut out = catch_up(&mut known, &neighbors.borrow());
    loop {
        for event in out.drain(..) {
            if sender.send(event).await.is_err() {
                return;
            }
        }
        tokio::select! {
           biased;
           msg = topic_events.recv() => match msg {
               Err(broadcast::error::RecvError::Closed) => break,
               Err(broadcast::error::RecvError::Lagged(_)) => {
                   out.push(Event::Lagged);
                   out.extend(catch_up(&mut known, &neighbors.borrow()));
               }
               Ok(ProtoEvent::NeighborUp(peer)) if !known.insert(peer) => {}
               Ok(ProtoEvent::NeighborDown(peer)) if !known.remove(&peer) => {}
               Ok(event) => out.push(event.into()),
           },
           _ = sender.closed() => break,
        }
    }
}

/// The events that turn the neighbors in `known` into the ones in `current`.
fn catch_up(known: &mut BTreeSet<EndpointId>, current: &IndexSet<EndpointId>) -> Vec<Event> {
    let gone = known.iter().filter(|peer| !current.contains(*peer));
    let new = current.iter().filter(|peer| !known.contains(*peer));
    let events = gone
        .copied()
        .map(Event::NeighborDown)
        .chain(new.copied().map(Event::NeighborUp))
        .collect();
    *known = current.iter().copied().collect();
    events
}

/// Receives subscription commands, delaying broadcasts while their targets are busy.
///
/// A held broadcast keeps ownership of its receiver, so later commands on that
/// subscription cannot pass it. Other subscriptions continue independently.
/// Operations use pooled storage; only a held broadcast allocates a retry timer.
#[derive(Debug, Default)]
pub(super) struct SubscriptionCommands {
    pending: FuturesUnordered<RecvFut>,
}

impl SubscriptionCommands {
    /// Registers a subscription's command receiver.
    pub(super) fn insert(&mut self, topic: TopicId, commands: mpsc::Receiver<Command>) {
        let receiver = CommandReceiver {
            topic,
            commands,
            wait: None,
        };
        self.pending.push(receiver.recv_next());
    }

    /// Returns whether all subscription receivers have ended.
    pub(super) fn is_empty(&self) -> bool {
        self.pending.is_empty()
    }

    /// Returns the next command or the end of one subscription receiver.
    ///
    /// `topic_is_blocked(topic)` checks the actor's current queues before
    /// broadcast admission. It is never called for other commands or after a
    /// held broadcast's deadline. Each admitted command returns to the actor
    /// before another is checked, so its queue changes affect the next check.
    ///
    /// `Some((topic, None))` reports one receiver ending; `None` means no
    /// receivers remain. Cancelling this future preserves receivers, commands,
    /// and deadlines: every unfinished receiver is put back before another await.
    pub(super) async fn next(
        &mut self,
        topic_is_blocked: impl Fn(TopicId) -> bool,
    ) -> Option<(TopicId, Option<Command>)> {
        while let Some((receiver, item)) = self.pending.next().await {
            let topic = receiver.topic;
            let Some(item) = item else {
                return Some((topic, None));
            };
            let now = Instant::now();
            if item.is_broadcast() && !receiver.wait_expired(now) && topic_is_blocked(topic) {
                self.pending.push(receiver.retry(item, now));
                continue;
            } else {
                self.pending.push(receiver.recv_next());
                return Some((topic, Some(item)));
            }
        }
        None
    }
}

/// Keeps a subscription's stream, current command, and admission timing together.
#[derive(derive_more::Debug)]
struct CommandReceiver {
    topic: TopicId,
    commands: mpsc::Receiver<Command>,
    wait: Option<(Instant, Pin<Box<Sleep>>, Option<Command>)>,
}

impl CommandReceiver {
    fn wait_expired(&self, now: Instant) -> bool {
        match self.wait.as_ref() {
            None => false,
            Some((deadline, _timer, _)) => now >= *deadline,
        }
    }

    fn recv_next(mut self) -> RecvFut {
        self.wait = None;
        RecvFut(Some(self))
    }

    fn retry(mut self, item: Command, now: Instant) -> RecvFut {
        let (deadline, timer) = if let Some((deadline, mut timer, _)) = self.wait.take() {
            let next_retry = (now + BROADCAST_RECHECK_INTERVAL).min(deadline);
            timer.as_mut().reset(next_retry);
            (deadline, timer)
        } else {
            let deadline = now + BROADCAST_WAIT_LIMIT;
            let next_retry = (now + BROADCAST_RECHECK_INTERVAL).min(deadline);
            let timer = Box::pin(time::sleep_until(next_retry));
            (deadline, timer)
        };
        self.wait = Some((deadline, timer, Some(item)));
        RecvFut(Some(self))
    }
}

#[derive(Debug, Default)]
struct RecvFut(Option<CommandReceiver>);

impl Future for RecvFut {
    type Output = (CommandReceiver, Option<Command>);

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        let this = self.get_mut();
        let receiver = this.0.as_mut().expect("RecvFut polled after completion");
        let item = if let Some((_deadline, timer, item)) = &mut receiver.wait {
            ready!(timer.as_mut().poll(cx));
            item.take()
        } else {
            ready!(receiver.commands.poll_recv(cx))
        };
        let receiver = this.0.take().expect("checked above");
        Poll::Ready((receiver, item))
    }
}

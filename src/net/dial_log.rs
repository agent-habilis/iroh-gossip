//! The level of the log line for a failed dial.
//!
//! A gossip node dials peers that it learned by id, peers of a passive view that are gone, and
//! peers that close. Most failed dials are the normal case and stay at `debug`. A dial that
//! fails for a reason that the node must fix, or that lasts, is a `warn`.
//!
//! A dial that times out is one of the normal cases while the node has a neighbor, or for a short
//! time without one. A node that stays alone has lost the swarm, and the log says so.

use std::collections::HashMap;

use iroh::{endpoint::ConnectError, Endpoint, EndpointId};
use n0_future::time::{Duration, Instant};

/// How long a peer can fail the dial for want of an address before the log says so at `warn`.
/// The address of a peer that the gossip learned from the overlay comes from the application a
/// few hundred ms later, so a short gap is the normal case.
pub(super) const NO_ADDRESS_WARN_AFTER: Duration = Duration::from_secs(30);

/// How long a node can have a topic and no neighbor before a dial that times out is a warning.
///
/// A dial to a silent peer lasts the idle timeout of its connection, 30 s by default. The limit
/// is longer than 1 whole dial: 1 dead peer is no warning, and a second round that fails is. A
/// user who configures a dial limit longer than this can get the warning at the first dial.
pub(super) const ALONE_WARN_AFTER: Duration = Duration::from_secs(60);

/// A run of failed dials for want of an address ends when the peer is not dialed for this long,
/// so the entry of a peer that is gone does not stay. Twice the bound of the warning, so that a
/// peer that is dialed with each message is not cut short.
pub(super) const NO_ADDRESS_SPELL_ENDS_AFTER: Duration = Duration::from_secs(60);

/// How many peers [`DialLog`] keeps. The oldest one goes out when a new one comes in.
pub(super) const MAX_NO_ADDRESS_SPELLS: usize = 1024;

/// The log level of a failed dial.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Level {
    Debug,
    Warn,
}

/// Why a dial failed, as far as the log level cares.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum DialFailure {
    /// The endpoint knows no address of the peer.
    NoAddress,
    /// The peer answered with a refusal or closed the connection in the handshake.
    Refused,
    /// Our own endpoint closed the dial.
    ClosedLocally,
    /// The peer never answered.
    TimedOut,
    /// Any other error. These are faults.
    Other,
}

impl DialFailure {
    /// `endpoint` is the one that dialed.
    pub(super) fn of(err: &ConnectError, endpoint: &Endpoint) -> Self {
        if dial_had_no_address(err) {
            Self::NoAddress
        } else if dial_was_refused(err) {
            Self::Refused
        } else if dial_was_closed_locally(err)
            || (dial_found_an_actor_stopped(err) && close_has_started(endpoint))
        {
            Self::ClosedLocally
        } else if dial_timed_out(err) {
            Self::TimedOut
        } else {
            Self::Other
        }
    }
}

/// Since when the dials of a peer fail for want of an address, and whether the log said so.
#[derive(Debug)]
struct NoAddressSpell {
    since: Instant,
    /// The last failed dial.
    last: Instant,
    warned: bool,
}

/// Since when the node has a topic and no neighbor, and whether the log said so.
#[derive(Debug)]
struct AloneSpell {
    since: Instant,
    warned: bool,
}

/// Decides the level of each failed dial. It keeps the peers whose last dial failed for want of
/// an address, and the time the node has been alone, so that the log says each once per spell and
/// not once per dial.
#[derive(Debug, Default)]
pub(super) struct DialLog {
    spells: HashMap<EndpointId, NoAddressSpell>,
    alone: Option<AloneSpell>,
}

impl DialLog {
    /// Notes whether the node is alone: it has a topic, and no neighbor in any topic. A node
    /// with no topic has nobody to miss.
    pub(super) fn note_alone(&mut self, alone: bool, now: Instant) {
        if alone {
            self.alone.get_or_insert(AloneSpell {
                since: now,
                warned: false,
            });
        } else {
            self.alone = None;
        }
    }

    /// The level for a failed dial of `peer`.
    pub(super) fn level(&mut self, peer: EndpointId, failure: DialFailure, now: Instant) -> Level {
        if failure != DialFailure::NoAddress {
            self.spells.remove(&peer);
        }
        match failure {
            DialFailure::NoAddress if self.no_address_warning_is_due(peer, now) => Level::Warn,
            DialFailure::TimedOut if self.alone_warning_is_due(now) => Level::Warn,
            DialFailure::NoAddress
            | DialFailure::Refused
            | DialFailure::ClosedLocally
            | DialFailure::TimedOut => Level::Debug,
            DialFailure::Other => Level::Warn,
        }
    }

    /// Ends the spell of a peer whose dial worked.
    pub(super) fn succeeded(&mut self, peer: EndpointId) {
        self.spells.remove(&peer);
    }

    /// Returns `true` once per spell: when the node has been alone for longer than
    /// [`ALONE_WARN_AFTER`].
    fn alone_warning_is_due(&mut self, now: Instant) -> bool {
        let Some(spell) = &mut self.alone else {
            return false;
        };
        let due = !spell.warned && now.saturating_duration_since(spell.since) > ALONE_WARN_AFTER;
        spell.warned |= due;
        due
    }

    /// Returns `true` once per spell: when the peer has had no address for longer than
    /// [`NO_ADDRESS_WARN_AFTER`].
    fn no_address_warning_is_due(&mut self, peer: EndpointId, now: Instant) -> bool {
        self.spells.retain(|_, spell| {
            now.saturating_duration_since(spell.last) <= NO_ADDRESS_SPELL_ENDS_AFTER
        });
        if self.spells.len() >= MAX_NO_ADDRESS_SPELLS && !self.spells.contains_key(&peer) {
            let oldest = self
                .spells
                .iter()
                .min_by_key(|(_, spell)| spell.last)
                .map(|(id, _)| *id);
            if let Some(oldest) = oldest {
                self.spells.remove(&oldest);
            }
        }
        let spell = self.spells.entry(peer).or_insert(NoAddressSpell {
            since: now,
            last: now,
            warned: false,
        });
        spell.last = now;
        let too_long = now.saturating_duration_since(spell.since) > NO_ADDRESS_WARN_AFTER;
        let due = too_long && !spell.warned;
        spell.warned |= too_long;
        due
    }
}

/// Whether the peer answered the dial with a refusal, as an endpoint that is closing does, or as
/// an application does that closes the connection before the handshake ends (the gate of a mesh
/// at its ceiling). QUIC sends that close as `APPLICATION_ERROR`, because an application close
/// cannot ride a packet of the handshake. That is a clear answer, and the caller retries or gives
/// up, so it is not a fault to warn about.
fn dial_was_refused(err: &ConnectError) -> bool {
    use iroh::endpoint::{ConnectingError, ConnectionError, TransportErrorCode};
    let (ConnectError::Connection { source, .. }
    | ConnectError::Connecting {
        source: ConnectingError::ConnectionError { source, .. },
        ..
    }) = err
    else {
        return false;
    };
    matches!(
        source,
        ConnectionError::ConnectionClosed(close)
            if close.error_code == TransportErrorCode::CONNECTION_REFUSED
                || close.error_code == TransportErrorCode::APPLICATION_ERROR
    )
}

/// Whether our own side closed the dial, as the close of our endpoint does. A dial in flight ends
/// with `LocallyClosed`. A dial that starts after the close has begun is refused by the endpoint:
/// noq answers `EndpointStopping` ("Unable to connect to remote") from the first instant of the
/// close, and iroh answers `EndpointClosed` once the close is done. A node that shuts down or
/// crashes chose all of these, so the dial is not a fault. The other errors of noq (`CidsExhausted`,
/// an invalid address) are faults of this node and stay out.
fn dial_was_closed_locally(err: &ConnectError) -> bool {
    use iroh::endpoint::{
        ConnectWithOptsError, ConnectingError, ConnectionError, QuicConnectError,
    };
    matches!(
        err,
        ConnectError::Connection {
            source: ConnectionError::LocallyClosed,
            ..
        } | ConnectError::Connecting {
            source: ConnectingError::ConnectionError {
                source: ConnectionError::LocallyClosed,
                ..
            },
            ..
        } | ConnectError::Connect {
            source: ConnectWithOptsError::Noq {
                source: QuicConnectError::EndpointStopping,
                ..
            } | ConnectWithOptsError::EndpointClosed { .. },
            ..
        }
    )
}

/// Whether a part of our endpoint that the dial needs had stopped. The close of the endpoint
/// stops these parts, so this is our own close only if [`close_has_started`]. On an open
/// endpoint a part that stopped is a fault.
///
/// The limit of this rule: a part that dies by a real fault while a close runs is read as our own
/// close and logged at `debug`. That is fine, because the endpoint goes away.
fn dial_found_an_actor_stopped(err: &ConnectError) -> bool {
    use iroh::endpoint::{ConnectWithOptsError, ConnectingError};
    matches!(
        err,
        ConnectError::Connect {
            source: ConnectWithOptsError::InternalConsistencyError { .. },
            ..
        } | ConnectError::Connecting {
            source: ConnectingError::InternalConsistencyError { .. },
            ..
        }
    )
}

/// Whether the close of `endpoint` has begun. [`Endpoint::is_closed`] is true only when the
/// close is done, and the parts of the endpoint stop before that.
fn close_has_started(endpoint: &Endpoint) -> bool {
    n0_future::future::now_or_never(endpoint.closed()).is_some()
}

/// Whether the dial ended because the peer never answered.
fn dial_timed_out(err: &ConnectError) -> bool {
    use iroh::endpoint::{ConnectingError, ConnectionError};
    matches!(
        err,
        ConnectError::Connection {
            source: ConnectionError::TimedOut,
            ..
        } | ConnectError::Connecting {
            source: ConnectingError::ConnectionError {
                source: ConnectionError::TimedOut,
                ..
            },
            ..
        }
    )
}

/// Whether the dialer knows no address of the peer. The gossip learns a peer by id, often before
/// anyone told the endpoint where to reach it, and the actor dials again when it knows.
fn dial_had_no_address(err: &ConnectError) -> bool {
    use iroh::endpoint::ConnectWithOptsError;
    matches!(
        err,
        ConnectError::Connect {
            source: ConnectWithOptsError::NoAddress { .. },
            ..
        }
    )
}

#[cfg(test)]
mod tests {
    use iroh::{
        address_lookup::{self, AddressLookup},
        endpoint::presets,
        Endpoint, SecretKey,
    };
    use n0_future::boxed::BoxStream;

    use super::*;
    use crate::net::ALPN;

    fn peer(n: u8) -> EndpointId {
        SecretKey::from_bytes(&[n; 32]).public()
    }

    fn secs(n: u64) -> Duration {
        Duration::from_secs(n)
    }

    #[test]
    fn a_dial_without_an_address_is_debug_for_a_short_gap() {
        let (mut log, t0) = (DialLog::default(), Instant::now());
        for s in [0, 10, 30] {
            let level = log.level(peer(1), DialFailure::NoAddress, t0 + secs(s));
            assert_eq!(level, Level::Debug, "at {s} s");
        }
    }

    #[test]
    fn a_dial_without_an_address_warns_once_per_spell() {
        let (mut log, t0) = (DialLog::default(), Instant::now());
        log.level(peer(1), DialFailure::NoAddress, t0);
        let level = log.level(peer(1), DialFailure::NoAddress, t0 + secs(31));
        assert_eq!(level, Level::Warn);
        let level = log.level(peer(1), DialFailure::NoAddress, t0 + secs(40));
        assert_eq!(level, Level::Debug);
    }

    #[test]
    fn a_spell_without_an_address_ends_after_60_s_without_a_dial() {
        let (mut log, t0) = (DialLog::default(), Instant::now());
        log.level(peer(1), DialFailure::NoAddress, t0);
        log.level(peer(1), DialFailure::NoAddress, t0 + secs(31));
        // 61 s after the last dial: a new spell, so a short gap again.
        let level = log.level(peer(1), DialFailure::NoAddress, t0 + secs(92));
        assert_eq!(level, Level::Debug);
        let level = log.level(peer(1), DialFailure::NoAddress, t0 + secs(124));
        assert_eq!(level, Level::Warn);
    }

    #[test]
    fn another_failure_ends_the_spell_without_an_address() {
        let (mut log, t0) = (DialLog::default(), Instant::now());
        log.level(peer(1), DialFailure::NoAddress, t0);
        log.level(peer(1), DialFailure::Refused, t0 + secs(20));
        let level = log.level(peer(1), DialFailure::NoAddress, t0 + secs(35));
        assert_eq!(level, Level::Debug);
    }

    #[test]
    fn a_dial_that_works_ends_the_spell_without_an_address() {
        let (mut log, t0) = (DialLog::default(), Instant::now());
        log.level(peer(1), DialFailure::NoAddress, t0);
        log.succeeded(peer(1));
        let level = log.level(peer(1), DialFailure::NoAddress, t0 + secs(35));
        assert_eq!(level, Level::Debug);
    }

    #[test]
    fn a_spell_of_one_peer_does_not_warn_for_another() {
        let (mut log, t0) = (DialLog::default(), Instant::now());
        log.level(peer(1), DialFailure::NoAddress, t0);
        let level = log.level(peer(2), DialFailure::NoAddress, t0 + secs(31));
        assert_eq!(level, Level::Debug);
    }

    #[test]
    fn a_refusal_is_debug() {
        let level = DialLog::default().level(peer(1), DialFailure::Refused, Instant::now());
        assert_eq!(level, Level::Debug);
    }

    #[test]
    fn a_dial_that_our_own_close_ends_is_debug() {
        let log = &mut DialLog::default();
        let level = log.level(peer(1), DialFailure::ClosedLocally, Instant::now());
        assert_eq!(level, Level::Debug);
    }

    /// A log of a node that has been alone since `since`.
    fn alone_since(since: Instant) -> DialLog {
        let mut log = DialLog::default();
        log.note_alone(true, since);
        log
    }

    #[test]
    fn a_timeout_of_a_node_that_is_not_alone_is_debug() {
        let (mut log, t0) = (DialLog::default(), Instant::now());
        log.note_alone(false, t0);
        let level = log.level(peer(1), DialFailure::TimedOut, t0 + secs(61));
        assert_eq!(level, Level::Debug);
    }

    #[test]
    fn a_timeout_of_a_node_alone_for_a_short_time_is_debug() {
        let t0 = Instant::now();
        let mut log = alone_since(t0);
        for s in [0, 30, 60] {
            let level = log.level(peer(1), DialFailure::TimedOut, t0 + secs(s));
            assert_eq!(level, Level::Debug, "at {s} s");
        }
    }

    #[test]
    fn a_timeout_of_a_node_that_stays_alone_warns_once() {
        let t0 = Instant::now();
        let mut log = alone_since(t0);
        // A later note of the same spell does not start it again.
        log.note_alone(true, t0 + secs(20));
        let level = log.level(peer(1), DialFailure::TimedOut, t0 + secs(61));
        assert_eq!(level, Level::Warn);
        // 1 warning per time alone, also when it lasts for hours.
        for s in [70, 3600, 36_000] {
            let level = log.level(peer(2), DialFailure::TimedOut, t0 + secs(s));
            assert_eq!(level, Level::Debug, "at {s} s");
        }
    }

    #[test]
    fn a_neighbor_ends_the_time_alone() {
        let t0 = Instant::now();
        let mut log = alone_since(t0);
        log.note_alone(false, t0 + secs(20));
        log.note_alone(true, t0 + secs(25));
        let level = log.level(peer(1), DialFailure::TimedOut, t0 + secs(85));
        assert_eq!(level, Level::Debug);
        let level = log.level(peer(1), DialFailure::TimedOut, t0 + secs(86));
        assert_eq!(level, Level::Warn);
    }

    #[test]
    fn another_error_is_a_warning_from_the_first_moment() {
        let t0 = Instant::now();
        for mut log in [DialLog::default(), alone_since(t0)] {
            let level = log.level(peer(1), DialFailure::Other, t0);
            assert_eq!(level, Level::Warn);
        }
    }

    #[test]
    fn the_spells_are_bounded_and_the_oldest_peer_goes_out() {
        let (mut log, t0) = (DialLog::default(), Instant::now());
        // 1025 distinct peers need 1025 distinct keys.
        let key = |i: usize| {
            let mut bytes = [0u8; 32];
            bytes[..8].copy_from_slice(&(i as u64 + 1).to_le_bytes());
            SecretKey::from_bytes(&bytes).public()
        };
        for i in 0..=MAX_NO_ADDRESS_SPELLS {
            let at = t0 + Duration::from_millis(i as u64);
            log.level(key(i), DialFailure::NoAddress, at);
        }
        assert_eq!(log.spells.len(), MAX_NO_ADDRESS_SPELLS);
        assert!(!log.spells.contains_key(&key(0)), "the oldest peer stays");
        // The first peer lost its spell, so its next dial starts a new one.
        let level = log.level(key(0), DialFailure::NoAddress, t0 + secs(31));
        assert_eq!(level, Level::Debug);
    }

    async fn failure_of_a_dial(
        endpoint: &Endpoint,
        to: impl Into<iroh::EndpointAddr>,
    ) -> DialFailure {
        let err = endpoint
            .connect_with_opts(to, ALPN, Default::default())
            .await
            .expect_err("the dial fails");
        DialFailure::of(&ConnectError::from(err), endpoint)
    }

    async fn endpoint() -> Endpoint {
        Endpoint::builder(presets::Minimal)
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await
            .expect("bind")
    }

    #[tokio::test]
    async fn a_dial_to_a_peer_without_an_address_is_read_as_no_address() {
        let endpoint = endpoint().await;
        assert_eq!(
            failure_of_a_dial(&endpoint, peer(9)).await,
            DialFailure::NoAddress
        );
        endpoint.close().await;
    }

    #[tokio::test]
    async fn a_dial_of_ourselves_is_read_as_another_error() {
        let endpoint = endpoint().await;
        assert_eq!(
            failure_of_a_dial(&endpoint, endpoint.id()).await,
            DialFailure::Other
        );
        endpoint.close().await;
    }

    /// An address lookup that never answers, so a dial of a peer without an address waits
    /// until the endpoint closes.
    #[derive(Debug)]
    struct SilentLookup;

    impl AddressLookup for SilentLookup {
        fn resolve(
            &self,
            _id: EndpointId,
        ) -> Option<BoxStream<Result<address_lookup::Item, address_lookup::Error>>> {
            Some(Box::pin(n0_future::stream::pending()))
        }
    }

    /// The error of a dial that waits when its endpoint closes, and that endpoint.
    async fn dial_cut_by_a_close() -> (ConnectError, Endpoint) {
        let endpoint = Endpoint::builder(presets::Minimal)
            .address_lookup(SilentLookup)
            .bind()
            .await
            .expect("bind");
        let dialer = endpoint.clone();
        let dial = tokio::spawn(async move { dialer.connect(peer(9), ALPN).await });
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(!dial.is_finished(), "the dial waits for the lookup");
        endpoint.close().await;
        let err = dial.await.unwrap().expect_err("the dial fails");
        (err, endpoint)
    }

    #[tokio::test]
    async fn a_dial_that_waits_when_our_endpoint_closes_is_read_as_our_own_close() {
        let (err, closed) = dial_cut_by_a_close().await;
        let failure = DialFailure::of(&err, &closed);
        assert_eq!(failure, DialFailure::ClosedLocally, "{err:#}");
    }

    /// The same error on an endpoint that is open means that a part of it stopped, which is a
    /// fault.
    #[tokio::test]
    async fn the_error_of_a_close_is_another_error_on_an_open_endpoint() {
        let (err, _closed) = dial_cut_by_a_close().await;
        let open = endpoint().await;
        assert_eq!(DialFailure::of(&err, &open), DialFailure::Other, "{err:#}");
        open.close().await;
    }

    #[tokio::test]
    async fn a_dial_of_a_closed_endpoint_is_read_as_our_own_close() {
        let endpoint = endpoint().await;
        endpoint.close().await;
        assert_eq!(
            failure_of_a_dial(&endpoint, peer(9)).await,
            DialFailure::ClosedLocally
        );
    }
}

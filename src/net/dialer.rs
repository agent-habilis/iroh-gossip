use std::{collections::HashMap, time::Duration};

use bytes::Bytes;
use iroh::{endpoint::Connection, Endpoint, EndpointId};
use n0_future::{
    task::{AbortHandle, JoinSet},
    time::Instant,
};
use tracing::{error, Instrument};

/// When the app names a peer again and its youngest dial is this old, a new one starts.
///
/// A dial takes the addresses of its peer when it starts, so an old one can miss a peer that can
/// be reached now.
const SECOND_DIAL_AFTER: Duration = Duration::from_secs(5);

/// The oldest dial, which can be only slow and is never ended for a new one, and the newest.
const MAX_DIALS_PER_PEER: usize = 2;

#[derive(Debug)]
struct PendingDial {
    number: u64,
    started: Instant,
    handle: AbortHandle,
}

#[derive(Debug)]
pub(super) struct Dialer {
    endpoint: Endpoint,
    /// The ALPN of every dial.
    alpn: Bytes,
    pending: JoinSet<(
        EndpointId,
        u64,
        Result<Connection, iroh::endpoint::ConnectError>,
    )>,
    /// The running dials of each peer, oldest first.
    pending_dials: HashMap<EndpointId, Vec<PendingDial>>,
    /// The number of the next dial. A later dial has a higher one.
    next_dial: u64,
}

impl Dialer {
    /// Creates a dialer that connects with `alpn` through `endpoint`.
    pub(super) fn new(endpoint: Endpoint, alpn: Bytes) -> Self {
        Self {
            endpoint,
            alpn,
            pending: Default::default(),
            pending_dials: Default::default(),
            next_dial: 0,
        }
    }

    /// Starts to dial an endpoint by [`EndpointId`], if no dial to it runs.
    pub(super) fn queue_dial(&mut self, endpoint_id: EndpointId) {
        if !self.is_dialing(endpoint_id) {
            self.start_dial(endpoint_id);
        }
    }

    /// Starts a dial if the youngest one is older than [`SECOND_DIAL_AFTER`]. It takes the place
    /// of the youngest one if [`MAX_DIALS_PER_PEER`] run.
    pub(super) fn redial_if_old(&mut self, endpoint_id: EndpointId) {
        let Some(dials) = self.pending_dials.get_mut(&endpoint_id) else {
            return;
        };
        if !dials
            .last()
            .is_some_and(|dial| dial.started.elapsed() >= SECOND_DIAL_AFTER)
        {
            return;
        }
        if dials.len() >= MAX_DIALS_PER_PEER {
            if let Some(youngest) = dials.pop() {
                youngest.handle.abort();
            }
        }
        self.start_dial(endpoint_id);
    }

    fn start_dial(&mut self, endpoint_id: EndpointId) {
        let endpoint = self.endpoint.clone();
        let alpn = self.alpn.clone();
        let number = self.next_dial;
        self.next_dial += 1;
        let handle = self.pending.spawn(
            async move {
                let res = endpoint.connect(endpoint_id, &alpn).await;
                (endpoint_id, number, res)
            }
            .instrument(tracing::Span::current()),
        );
        self.pending_dials
            .entry(endpoint_id)
            .or_default()
            .push(PendingDial {
                number,
                started: Instant::now(),
                handle,
            });
    }

    /// Checks if an endpoint is currently being dialed.
    pub(super) fn is_dialing(&self, endpoint: EndpointId) -> bool {
        self.pending_dials.contains_key(&endpoint)
    }

    /// Waits for the next dial that connects, or for the failure of the last dial of a peer.
    ///
    /// The first dial of a peer that connects ends all others. Each connection that completes is
    /// returned, also one that completed before its end took effect: the peer can use it.
    pub(super) async fn next_conn(
        &mut self,
    ) -> (EndpointId, Result<Connection, iroh::endpoint::ConnectError>) {
        loop {
            match self.pending.join_next().await {
                Some(Ok((endpoint_id, _, Ok(conn)))) => {
                    for dial in self.pending_dials.remove(&endpoint_id).unwrap_or_default() {
                        dial.handle.abort();
                    }
                    return (endpoint_id, Ok(conn));
                }
                Some(Ok((endpoint_id, number, Err(err)))) => {
                    let Some(dials) = self.pending_dials.get_mut(&endpoint_id) else {
                        continue;
                    };
                    let before = dials.len();
                    dials.retain(|dial| dial.number != number);
                    if dials.len() < before && dials.is_empty() {
                        self.pending_dials.remove(&endpoint_id);
                        return (endpoint_id, Err(err));
                    }
                }
                Some(Err(err)) if err.is_cancelled() => {}
                Some(Err(err)) => error!("next conn error: {err:?}"),
                None => std::future::pending().await,
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::{
        net::SocketAddr,
        sync::{Arc, Mutex},
        time::Duration,
    };

    use iroh::{
        address_lookup::memory::MemoryLookup,
        endpoint::{presets, Connection, ConnectionError},
        Endpoint, RelayMode, SecretKey,
    };
    use n0_future::{
        task::AbortOnDropHandle,
        time::{sleep, timeout, Instant},
    };

    use super::Dialer;

    const ALPN: &[u8] = b"dialer-test";

    /// Forwards datagrams between 1 client and `server`. The long-header packets to the client
    /// for its connection `i` are `delays[i]` late, so that dial completes that much later, and
    /// the peer accepts it right after.
    async fn slow_handshakes(
        server: SocketAddr,
        delays: [Duration; 4],
    ) -> (SocketAddr, AbortOnDropHandle<()>) {
        let socket = Arc::new(tokio::net::UdpSocket::bind("127.0.0.1:0").await.unwrap());
        let address = socket.local_addr().unwrap();
        let task = tokio::spawn(async move {
            let mut client = None;
            let mut connections: Vec<Vec<u8>> = Vec::new();
            let mut buffer = vec![0; 65536];
            while let Ok((len, from)) = socket.recv_from(&mut buffer).await {
                let to_client = from == server;
                let to = if to_client {
                    let Some(client) = client else { continue };
                    client
                } else {
                    client = Some(from);
                    server
                };
                let datagram = buffer[..len].to_vec();
                let mut delay = Duration::ZERO;
                // The connection ID of the client: the source one from it, the destination one
                // to it.
                if let Some((dcid, scid)) = long_header_cids(&datagram) {
                    let cid = if to_client { dcid } else { scid };
                    if !to_client && !connections.iter().any(|known| known == cid) {
                        connections.push(cid.to_vec());
                    }
                    let index = connections.iter().position(|known| known == cid);
                    if to_client {
                        delay = index
                            .and_then(|index| delays.get(index).copied())
                            .unwrap_or_default();
                    }
                }
                let socket = socket.clone();
                tokio::spawn(async move {
                    sleep(delay).await;
                    socket.send_to(&datagram, to).await.ok();
                });
            }
        });
        (address, AbortOnDropHandle::new(task))
    }

    /// The destination and source connection IDs of a QUIC packet with a long header.
    fn long_header_cids(datagram: &[u8]) -> Option<(&[u8], &[u8])> {
        if datagram.first()? & 0x80 == 0 {
            return None;
        }
        let dcid_end = 6 + usize::from(*datagram.get(5)?);
        let scid_end = dcid_end + 1 + usize::from(*datagram.get(dcid_end)?);
        Some((
            datagram.get(6..dcid_end)?,
            datagram.get(dcid_end + 1..scid_end)?,
        ))
    }

    async fn endpoint() -> Endpoint {
        Endpoint::builder(presets::Minimal)
            .relay_mode(RelayMode::Disabled)
            .secret_key(SecretKey::generate())
            .alpns(vec![ALPN.to_vec()])
            .bind()
            .await
            .unwrap()
    }

    /// The connections that the dialing side closed, other than the one the test closed.
    fn closed_by_dialer(connections: &Mutex<Vec<Connection>>) -> usize {
        let connections = connections.lock().expect("poisoned");
        connections
            .iter()
            .filter(|connection| {
                matches!(
                    connection.close_reason(),
                    Some(ConnectionError::ApplicationClosed(close))
                        if close.reason.as_ref() != b"lost"
                )
            })
            .count()
    }

    /// A young dial wins, the link is lost, and new dials run while the first one would succeed.
    #[tokio::test]
    async fn a_completed_dial_is_never_dropped_and_2_dials_run_at_most() {
        let (a, b) = (endpoint().await, endpoint().await);
        let accepted: Arc<Mutex<Vec<Connection>>> = Arc::default();
        let _accept = AbortOnDropHandle::new(tokio::spawn({
            let (b, accepted) = (b.clone(), accepted.clone());
            async move {
                while let Some(incoming) = b.accept().await {
                    let accepted = accepted.clone();
                    tokio::spawn(async move {
                        if let Ok(connection) = incoming.await {
                            accepted.lock().expect("poisoned").push(connection);
                        }
                    });
                }
            }
        }));
        let port = b
            .addr()
            .ip_addrs()
            .find(|address| address.is_ipv4())
            .expect("no IPv4 address")
            .port();
        let slow = Duration::from_secs(20);
        let server = SocketAddr::from(([127, 0, 0, 1], port));
        let (proxy, _path) = slow_handshakes(server, [slow, Duration::ZERO, slow, slow]).await;
        let lookup = MemoryLookup::new();
        lookup.set_endpoint_info(iroh::EndpointAddr::new(b.id()).with_ip_addr(proxy));
        a.address_lookup().expect("closed").add(lookup);

        let mut dialer = Dialer::new(a.clone(), ALPN.to_vec().into());
        let start = Instant::now();
        dialer.queue_dial(b.id());
        sleep(Duration::from_secs(6)).await;
        dialer.redial_if_old(b.id());
        let (_, young) = timeout(Duration::from_secs(3), dialer.next_conn())
            .await
            .expect("VOID: the second dial did not win");
        let young = young.expect("VOID: the second dial failed");
        println!("YOUNG won after {:?}", start.elapsed());

        // The link is lost, and the app names the peer again, then once more 6 s later.
        young.close(0u32.into(), b"lost");
        dialer.queue_dial(b.id());
        let mut again = true;
        let mut returned = Vec::new();
        let mut most = 0;
        while start.elapsed() < Duration::from_secs(28) {
            if again && start.elapsed() >= Duration::from_secs(12) {
                dialer.redial_if_old(b.id());
                again = false;
            }
            // Takes the ended dials out, so that the count is of those that run.
            if let Ok((_, connection)) =
                timeout(Duration::from_millis(500), dialer.next_conn()).await
            {
                returned.push(connection.expect("a dial failed"));
            }
            most = most.max(dialer.pending.len());
        }
        sleep(Duration::from_secs(1)).await;
        let closed = closed_by_dialer(&accepted);
        println!(
            "AFTER {:?}: most dials at once={most}, completed conns closed by the dialer={closed}, conns returned={}",
            start.elapsed(),
            returned.len()
        );
        assert_eq!(closed, 0, "the dialer closed a completed conn");
        assert!(most <= 2, "{most} dials ran at once");
        assert_eq!(returned.len(), 1, "1 dial of the lost link must win");
        assert!(!dialer.is_dialing(b.id()), "a dial still runs");
    }
}

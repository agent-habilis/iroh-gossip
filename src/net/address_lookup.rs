//! An address lookup service to gather addressing info collected from gossip Join and ForwardJoin messages.

use std::{
    collections::{BTreeMap, BTreeSet},
    net::{IpAddr, SocketAddr},
    sync::{Arc, RwLock},
    time::Duration,
};

use iroh::{
    address_lookup::{self, AddressLookup, EndpointData, EndpointInfo},
    EndpointAddr, RelayUrl, TransportAddr,
};
use iroh_base::EndpointId;
use n0_future::{
    boxed::BoxStream,
    stream::{self, StreamExt},
    task::AbortOnDropHandle,
    time::SystemTime,
};
use serde::{Deserialize, Serialize};

use crate::proto::PeerData;

/// The most IP addresses we keep for an endpoint. A host with several interfaces has about 10.
const MAX_IP_ADDRS: usize = 16;

/// The most endpoints we keep addresses for. The views of 1 topic hold 35 peers by default.
const MAX_ENDPOINTS: usize = 1024;

pub(super) struct RetentionOpts {
    /// How long to keep received endpoint info records alive before pruning them
    pub(super) retention: Duration,
    /// How often to check for expired entries
    pub(super) evict_interval: Duration,
}

impl Default for RetentionOpts {
    fn default() -> Self {
        Self {
            retention: Duration::from_secs(60 * 5),
            evict_interval: Duration::from_secs(30),
        }
    }
}

/// An address lookup service that expires endpoints after some time.
///
/// It is added to the endpoint when constructing a gossip instance, and the gossip actor
/// then adds endpoint addresses as received with Join or ForwardJoin messages.
#[derive(Debug, Clone)]
pub(super) struct GossipAddressLookup {
    endpoints: NodeMap,
    _task_handle: Arc<AbortOnDropHandle<()>>,
}

type NodeMap = Arc<RwLock<BTreeMap<EndpointId, StoredEndpointInfo>>>;

#[derive(Debug)]
struct StoredEndpointInfo {
    data: EndpointData,
    last_updated: SystemTime,
    /// Whether the endpoint itself sent the data.
    from_itself: bool,
}

impl Default for GossipAddressLookup {
    fn default() -> Self {
        Self::new()
    }
}

impl GossipAddressLookup {
    const PROVENANCE: &'static str = "gossip";

    /// Creates a new gossip address lookup instance.
    fn new() -> Self {
        Self::with_opts(Default::default())
    }

    pub(super) fn with_opts(opts: RetentionOpts) -> Self {
        let endpoints: NodeMap = Default::default();
        let task = {
            let endpoints = Arc::downgrade(&endpoints);
            n0_future::task::spawn(async move {
                let mut interval = n0_future::time::interval(opts.evict_interval);
                loop {
                    interval.tick().await;
                    let Some(endpoints) = endpoints.upgrade() else {
                        break;
                    };
                    let now = SystemTime::now();
                    endpoints.write().expect("poisoned").retain(|_k, v| {
                        let age = now.duration_since(v.last_updated).unwrap_or(Duration::MAX);
                        age <= opts.retention
                    });
                }
            })
        };
        Self {
            endpoints,
            _task_handle: Arc::new(AbortOnDropHandle::new(task)),
        }
    }

    /// Replaces the addresses of an endpoint with the ones that the endpoint itself sent.
    pub(super) fn add(&self, endpoint_info: impl Into<EndpointInfo>) {
        self.insert(endpoint_info.into(), true);
    }

    /// Takes addresses of an endpoint that another peer passed on. They only fill a gap.
    pub(super) fn add_from_other(&self, endpoint_info: impl Into<EndpointInfo>) {
        self.insert(endpoint_info.into(), false);
    }

    /// Keeps at most [`MAX_ENDPOINTS`] entries. When full, the oldest entry that another peer
    /// passed on goes first, and such data never pushes out what an endpoint sent itself.
    /// Data with no address changes nothing, so the address that is stored stays until it expires,
    /// and a repeat of it renews it.
    fn insert(&self, EndpointInfo { endpoint_id, data }: EndpointInfo, from_itself: bool) {
        let relay = data.relay_urls().next().cloned().map(TransportAddr::Relay);
        let ips = addrs_to_keep(data.ip_addrs().copied());
        let addrs: Vec<_> = relay
            .into_iter()
            .chain(ips.into_iter().map(TransportAddr::Ip))
            .collect();
        if addrs.is_empty() {
            return;
        }
        let mut kept = EndpointData::new(addrs);
        kept.set_user_data(data.user_data().cloned());
        let entry = StoredEndpointInfo {
            data: kept,
            last_updated: SystemTime::now(),
            from_itself,
        };
        let mut guard = self.endpoints.write().expect("poisoned");
        if let Some(stored) = guard.get_mut(&endpoint_id) {
            if from_itself {
                *stored = entry;
            } else if stored.data == entry.data {
                stored.last_updated = entry.last_updated;
            }
            return;
        }
        if guard.len() >= MAX_ENDPOINTS {
            let oldest = guard
                .iter()
                .min_by_key(|(_, stored)| (stored.from_itself, stored.last_updated))
                .map(|(id, stored)| (*id, stored.from_itself));
            if let Some((id, oldest_from_itself)) = oldest {
                if oldest_from_itself && !from_itself {
                    return;
                }
                guard.remove(&id);
            }
        }
        guard.insert(endpoint_id, entry);
    }
}

/// Picks at most [`MAX_IP_ADDRS`] addresses: 1 of each kind in turn, so that many addresses of 1
/// kind, as of container bridges, leave room for the others. A peer sends a set, which has no order.
fn addrs_to_keep(addrs: impl Iterator<Item = SocketAddr>) -> Vec<SocketAddr> {
    let mut seen = [0usize; 8];
    let mut ranked: Vec<_> = addrs
        .map(|addr| {
            let kind = addr_kind(addr.ip());
            seen[kind] += 1;
            ((seen[kind], kind), addr)
        })
        .collect();
    ranked.sort();
    let kept = ranked.into_iter().take(MAX_IP_ADDRS);
    kept.map(|(_, addr)| addr).collect()
}

/// The kind of an address, the most useful first.
fn addr_kind(ip: IpAddr) -> usize {
    match ip {
        IpAddr::V4(ip) => match ip.octets() {
            [192, 168, ..] => 2,
            [10, ..] => 3,
            [172, 16..=31, ..] => 4,
            [100, 64..=127, ..] => 5,
            [127, ..] | [169, 254, ..] => 7,
            _ => 0,
        },
        IpAddr::V6(ip) if ip.segments()[0] & 0xfe00 == 0xfc00 => 6,
        IpAddr::V6(ip) if ip.is_loopback() || ip.segments()[0] & 0xffc0 == 0xfe80 => 7,
        IpAddr::V6(_) => 1,
    }
}

impl AddressLookup for GossipAddressLookup {
    fn resolve(
        &self,
        endpoint_id: EndpointId,
    ) -> Option<BoxStream<Result<address_lookup::Item, address_lookup::Error>>> {
        let guard = self.endpoints.read().expect("poisoned");
        let info = guard.get(&endpoint_id)?;
        let last_updated = info
            .last_updated
            .duration_since(SystemTime::UNIX_EPOCH)
            .expect("time drift")
            .as_micros() as u64;
        let item = address_lookup::Item::new(
            EndpointInfo::from_parts(endpoint_id, info.data.clone()),
            Self::PROVENANCE,
            Some(last_updated),
        );
        Some(stream::iter(Some(Ok(item))).boxed())
    }
}

#[derive(Default, Debug, Clone, Serialize, Deserialize)]
pub(super) struct AddrInfo {
    pub(super) relay_url: Option<RelayUrl>,
    pub(super) direct_addresses: BTreeSet<SocketAddr>,
}

impl From<EndpointAddr> for AddrInfo {
    fn from(endpoint_addr: EndpointAddr) -> Self {
        Self {
            relay_url: endpoint_addr.relay_urls().next().cloned(),
            direct_addresses: endpoint_addr.ip_addrs().cloned().collect(),
        }
    }
}

/// An info with no address gives empty data, which no layer stores.
pub(super) fn encode_peer_data(info: &AddrInfo) -> PeerData {
    if info.relay_url.is_none() && info.direct_addresses.is_empty() {
        return PeerData::default();
    }
    let bytes = postcard::to_stdvec(info).expect("serializing AddrInfo may not fail");
    PeerData::new(bytes)
}

pub(super) fn decode_peer_data(peer_data: &PeerData) -> Result<AddrInfo, postcard::Error> {
    let bytes = peer_data.as_bytes();
    if bytes.is_empty() {
        return Ok(AddrInfo::default());
    }
    let info = postcard::from_bytes(bytes)?;
    Ok(info)
}

#[cfg(test)]
mod tests {
    use std::{net::SocketAddr, time::Duration};

    use iroh::{address_lookup::AddressLookup, EndpointAddr, SecretKey, TransportAddr};
    use n0_future::StreamExt;
    use rand::{RngExt, SeedableRng};

    use super::{encode_peer_data, AddrInfo, GossipAddressLookup, RetentionOpts, MAX_IP_ADDRS};

    #[tokio::test]
    async fn test_retention() {
        let opts = RetentionOpts {
            evict_interval: Duration::from_millis(100),
            retention: Duration::from_millis(500),
        };
        let disco = GossipAddressLookup::with_opts(opts);

        let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(1);
        let k1 = SecretKey::from_bytes(&rng.random());
        let a1 = EndpointAddr::new(k1.public()).with_ip_addr(SocketAddr::from(([10, 0, 0, 1], 1)));

        disco.add(a1);

        assert!(matches!(
            disco.resolve(k1.public()).unwrap().next().await,
            Some(Ok(_))
        ));

        tokio::time::sleep(Duration::from_millis(200)).await;

        assert!(matches!(
            disco.resolve(k1.public()).unwrap().next().await,
            Some(Ok(_))
        ));

        tokio::time::sleep(Duration::from_millis(700)).await;

        assert!(disco.resolve(k1.public()).is_none());
    }

    #[tokio::test]
    async fn another_peer_fills_own_data_that_has_no_address() {
        let disco = GossipAddressLookup::new();
        let id = SecretKey::from_bytes(&[1; 32]).public();
        let addr = SocketAddr::from(([10, 0, 0, 1], 1));
        disco.add(EndpointAddr::new(id));
        disco.add_from_other(EndpointAddr::new(id).with_ip_addr(addr));
        let item = disco.resolve(id).expect("an entry").next().await;
        let info = item.expect("an item").expect("no error");
        assert_eq!(info.ip_addrs().copied().collect::<Vec<_>>(), [addr]);
    }

    #[tokio::test]
    async fn own_data_with_no_address_keeps_the_addresses() {
        let disco = GossipAddressLookup::new();
        let id = SecretKey::from_bytes(&[1; 32]).public();
        let addr = SocketAddr::from(([10, 0, 0, 1], 1));
        disco.add(EndpointAddr::new(id).with_ip_addr(addr));
        disco.add(EndpointAddr::new(id));
        let item = disco.resolve(id).expect("an entry").next().await;
        let info = item.expect("an item").expect("no error");
        assert_eq!(info.ip_addrs().copied().collect::<Vec<_>>(), [addr]);
    }

    #[tokio::test]
    async fn data_with_no_address_does_not_renew_an_entry() {
        let disco = GossipAddressLookup::new();
        let id = SecretKey::from_bytes(&[1; 32]).public();
        disco.add(EndpointAddr::new(id).with_ip_addr(SocketAddr::from(([10, 0, 0, 1], 1))));
        let renewed = || disco.endpoints.read().expect("poisoned")[&id].last_updated;
        let first = renewed();
        tokio::time::sleep(Duration::from_millis(10)).await;
        disco.add(EndpointAddr::new(id));
        disco.add_from_other(EndpointAddr::new(id));
        assert_eq!(renewed(), first);
    }

    #[tokio::test]
    async fn own_addresses_win_over_the_ones_from_another_peer() {
        let disco = GossipAddressLookup::new();
        let id = SecretKey::from_bytes(&[1; 32]).public();
        let own = SocketAddr::from(([10, 0, 0, 1], 1));
        let other = SocketAddr::from(([10, 0, 0, 2], 2));
        let own_data = || EndpointAddr::new(id).with_ip_addr(own);
        let other_data = || EndpointAddr::new(id).with_ip_addr(other);
        let stored = || {
            disco.endpoints.read().expect("poisoned")[&id]
                .data
                .ip_addrs()
                .copied()
                .collect::<Vec<_>>()
        };
        disco.add_from_other(other_data());
        disco.add(own_data());
        assert_eq!(stored(), [own], "own data after other data");
        disco.add_from_other(other_data());
        assert_eq!(stored(), [own], "other data after own data");
    }

    #[test]
    fn peer_data_with_no_address_is_empty() {
        let data = encode_peer_data(&AddrInfo::default());
        assert!(data.as_bytes().is_empty(), "{:?}", data.as_bytes());
    }

    #[tokio::test]
    async fn a_full_lookup_keeps_what_an_endpoint_sent_itself() {
        let disco = GossipAddressLookup::new();
        let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(1);
        let mut new_addr = || {
            let id = SecretKey::from_bytes(&rng.random()).public();
            EndpointAddr::new(id).with_ip_addr(SocketAddr::from(([10, 0, 0, 1], 1)))
        };
        let own = new_addr();
        disco.add(own.clone());
        let mut last = own.id;
        for _ in 0..2000 {
            let other = new_addr();
            last = other.id;
            disco.add_from_other(other);
        }
        assert!(disco.resolve(own.id).is_some(), "the own data went out");
        assert!(disco.resolve(last).is_some(), "no room for new data");
    }

    #[tokio::test]
    async fn data_from_others_never_pushes_out_own_data() {
        let disco = GossipAddressLookup::new();
        let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(1);
        let mut new_addr = || {
            let id = SecretKey::from_bytes(&rng.random()).public();
            EndpointAddr::new(id).with_ip_addr(SocketAddr::from(([10, 0, 0, 1], 1)))
        };
        for _ in 0..1024 {
            disco.add(new_addr());
        }
        let other = new_addr();
        disco.add_from_other(other.clone());
        assert!(disco.resolve(other.id).is_none());
    }

    #[tokio::test]
    async fn the_address_lookup_keeps_1024_entries_at_most() {
        let disco = GossipAddressLookup::new();
        let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(1);
        for _ in 0..2000 {
            let id = SecretKey::from_bytes(&rng.random()).public();
            disco.add(EndpointAddr::new(id).with_ip_addr(SocketAddr::from(([10, 0, 0, 1], 1))));
        }
        let len = disco.endpoints.read().expect("poisoned").len();
        assert!(len <= 1024, "{len}");
    }

    /// A peer whose address keeps changing has its newest addresses kept, up to the cap.
    #[tokio::test]
    async fn changing_addresses_stay_capped() {
        let disco = GossipAddressLookup::new();
        let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(1);
        let id = SecretKey::from_bytes(&rng.random()).public();
        let addr = |port| SocketAddr::from(([10, 0, 0, 1], port));
        let stored = || -> Vec<SocketAddr> {
            let endpoints = disco.endpoints.read().expect("poisoned");
            endpoints[&id].data.ip_addrs().copied().collect()
        };
        let many = (0..1000).map(|port| TransportAddr::Ip(addr(port)));
        disco.add(EndpointAddr::from_parts(id, many));
        assert_eq!(stored().len(), MAX_IP_ADDRS);
        disco.add(EndpointAddr::new(id).with_ip_addr(addr(2000)));
        assert_eq!(stored(), [addr(2000)], "the new data replaces the old");
    }

    #[tokio::test]
    async fn many_bridge_addresses_leave_room_for_the_others() {
        let disco = GossipAddressLookup::new();
        let rng = &mut rand::rngs::ChaCha12Rng::seed_from_u64(1);
        let id = SecretKey::from_bytes(&rng.random()).public();
        let others: [SocketAddr; 4] = [
            "203.0.113.7:1".parse().expect("public"),
            "[2001:db8::7]:1".parse().expect("public"),
            "192.168.1.7:1".parse().expect("lan"),
            "100.64.0.7:1".parse().expect("vpn"),
        ];
        let bridges = (17..=31)
            .chain(16..17)
            .map(|net| SocketAddr::from(([172, net, 0, 1], 1)));
        let bridges = bridges.chain((0..20).map(|net| SocketAddr::from(([10, net, 0, 1], 1))));
        let addrs = bridges.chain(others).map(TransportAddr::Ip);
        disco.add(EndpointAddr::from_parts(id, addrs));
        let endpoints = disco.endpoints.read().expect("poisoned");
        let kept: Vec<_> = endpoints[&id].data.ip_addrs().copied().collect();
        assert_eq!(kept.len(), MAX_IP_ADDRS);
        for other in others {
            assert!(kept.contains(&other), "{other} is not in {kept:?}");
        }
    }
}

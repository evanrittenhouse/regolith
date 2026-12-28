use std::collections::{BTreeMap, HashSet};
use std::io;
use std::net::SocketAddr;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use chitchat::transport::UdpTransport;
use chitchat::{
    ChitchatConfig, ChitchatHandle, ChitchatId, FailureDetectorConfig, NodeState, ProtocolVersion,
    spawn_chitchat,
};
use tokio::sync::watch;

use super::settings::GossipSettings;
use crate::error::Error;

const DEFAULT_GOSSIP_INTERVAL: Duration = Duration::from_millis(500);
const PEER_ADDR_KEY: &str = "peer_addr";

/// A live peer discovered via gossip, with its advertised transfer address.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PeerNode {
    pub node_id: String,
    pub peer_addr: SocketAddr,
    pub is_self: bool,
}

/// Wraps a running `chitchat` gossip node for peer discovery and Rendezvous (HRW) routing.
pub struct PeerGossip {
    node_id: String,
    peer_addr: SocketAddr,
    live_nodes_rx: watch::Receiver<BTreeMap<ChitchatId, NodeState>>,
    handle: ChitchatHandle,
}

impl PeerGossip {
    pub async fn start(settings: &GossipSettings) -> Result<Self, Error> {
        let listen_addr: SocketAddr = settings.listen_addr.into();
        let peer_addr: SocketAddr = settings.peer_addr.into();
        let node_id = if settings.node_id.is_empty() {
            format!("regolith-{listen_addr}")
        } else {
            settings.node_id.clone()
        };
        let generation_id = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();

        let chitchat_id = ChitchatId::new(node_id.clone(), generation_id, listen_addr);
        let config = ChitchatConfig {
            chitchat_id,
            cluster_id: settings.cluster_id.clone(),
            extra_cluster_ids: HashSet::new(),
            gossip_interval: DEFAULT_GOSSIP_INTERVAL,
            listen_addr,
            seed_nodes: settings.seed_nodes.clone(),
            failure_detector_config: FailureDetectorConfig::default(),
            marked_for_deletion_grace_period: Duration::from_secs(10_000),
            catchup_callback: None,
            extra_liveness_predicate: None,
            protocol_version: ProtocolVersion::V0,
        };

        let initial_kvs = vec![(PEER_ADDR_KEY.to_owned(), peer_addr.to_string())];
        let handle = spawn_chitchat(config, initial_kvs, &UdpTransport)
            .await
            .map_err(|err| Error::Io(io::Error::other(format!("chitchat start failed: {err}"))))?;
        let live_nodes_rx = handle.chitchat().lock().await.live_nodes_watcher();

        Ok(Self {
            node_id,
            peer_addr,
            live_nodes_rx,
            handle,
        })
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn peer_addr(&self) -> SocketAddr {
        self.peer_addr
    }

    pub fn live_nodes_watcher(&self) -> watch::Receiver<BTreeMap<ChitchatId, NodeState>> {
        self.live_nodes_rx.clone()
    }

    /// Returns all live peers (including self) ordered by Rendezvous (HRW) score descending for `key`.
    pub fn rank_peers(&self, key: &str) -> Vec<PeerNode> {
        let mut nodes = Vec::new();
        let mut saw_self = false;

        for (id, state) in self.live_nodes_rx.borrow().iter() {
            let Some(addr_str) = state.get(PEER_ADDR_KEY) else {
                continue;
            };
            let Ok(addr) = addr_str.parse::<SocketAddr>() else {
                continue;
            };
            let is_self = id.node_id.as_ref() == self.node_id;
            if is_self {
                saw_self = true;
            }
            nodes.push(PeerNode {
                node_id: id.node_id.to_string(),
                peer_addr: addr,
                is_self,
            });
        }

        if !saw_self {
            nodes.push(PeerNode {
                node_id: self.node_id.clone(),
                peer_addr: self.peer_addr,
                is_self: true,
            });
        }

        nodes.sort_by(|a, b| {
            let score_a = hrw_score(&a.node_id, key);
            let score_b = hrw_score(&b.node_id, key);
            score_b.cmp(&score_a).then_with(|| a.node_id.cmp(&b.node_id))
        });

        nodes
    }

    pub async fn shutdown(self) -> Result<(), Error> {
        self.handle
            .shutdown()
            .await
            .map_err(|err| Error::Io(io::Error::other(format!("chitchat shutdown failed: {err}"))))
    }
}

/// Deterministic 64-bit FNV-1a + SplitMix64 avalanche hash for Rendezvous (HRW) routing.
fn hrw_score(node_id: &str, key: &str) -> u64 {
    const FNV_OFFSET: u64 = 0xcbf2_9ce4_8422_2325;
    const FNV_PRIME: u64 = 0x0000_0100_0000_01b3;

    let mut h = FNV_OFFSET;
    for b in node_id.as_bytes().iter().chain(&[0xff]).chain(key.as_bytes()) {
        h ^= u64::from(*b);
        h = h.wrapping_mul(FNV_PRIME);
    }

    // SplitMix64 finalizer for uniform avalanche across similar node IDs (e.g. node-1, node-2).
    h ^= h >> 30;
    h = h.wrapping_mul(0xbf58_476d_1ce4_e5b9);
    h ^= h >> 27;
    h = h.wrapping_mul(0x94d0_49bb_1331_11eb);
    h ^ (h >> 31)
}

#[cfg(test)]
mod tests {
    use std::net::UdpSocket;

    use super::*;

    fn free_udp_addr() -> SocketAddr {
        UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    #[tokio::test]
    async fn two_daemon_nodes_discover_each_other_and_agree_on_hrw_owner() {
        let addr_a = free_udp_addr();
        let addr_b = free_udp_addr();
        let peer_a: SocketAddr = "127.0.0.1:17281".parse().unwrap();
        let peer_b: SocketAddr = "127.0.0.1:17282".parse().unwrap();

        let node_a = PeerGossip::start(&GossipSettings {
            node_id: "node-a".into(),
            cluster_id: "regolith-test".into(),
            listen_addr: addr_a.into(),
            peer_addr: peer_a.into(),
            seed_nodes: vec![addr_b.to_string()],
            ..GossipSettings::default()
        })
        .await
        .unwrap();

        let node_b = PeerGossip::start(&GossipSettings {
            node_id: "node-b".into(),
            cluster_id: "regolith-test".into(),
            listen_addr: addr_b.into(),
            peer_addr: peer_b.into(),
            seed_nodes: vec![addr_a.to_string()],
            ..GossipSettings::default()
        })
        .await
        .unwrap();

        let mut watcher_a = node_a.live_nodes_watcher();
        let mut watcher_b = node_b.live_nodes_watcher();

        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let a_sees_b = watcher_a
                    .borrow()
                    .keys()
                    .any(|id| id.node_id.as_ref() == "node-b");
                let b_sees_a = watcher_b
                    .borrow()
                    .keys()
                    .any(|id| id.node_id.as_ref() == "node-a");
                if a_sees_b && b_sees_a {
                    break;
                }
                tokio::select! {
                    _ = watcher_a.changed() => {}
                    _ = watcher_b.changed() => {}
                }
            }
        })
        .await
        .expect("nodes did not discover each other over chitchat");

        for digest in ["sha256:layer-1", "sha256:layer-2", "sha256:layer-3"] {
            let ranked_a = node_a.rank_peers(digest);
            let ranked_b = node_b.rank_peers(digest);
            assert_eq!(ranked_a.len(), 2);
            assert_eq!(ranked_b.len(), 2);
            assert_eq!(ranked_a[0].node_id, ranked_b[0].node_id);
            assert_eq!(ranked_a[0].peer_addr, ranked_b[0].peer_addr);
            assert_ne!(ranked_a[0].is_self, ranked_b[0].is_self);
        }

        node_a.shutdown().await.unwrap();
        node_b.shutdown().await.unwrap();
    }
}

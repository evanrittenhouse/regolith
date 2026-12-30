use std::collections::HashMap;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};

use foundations::telemetry::log;
use foundations::telemetry::metrics::{HistogramBuilder, TimeHistogram, metrics};

use super::{
    ChainFetcher, CoalescedFetchesMap, FetchedLayer, UpstreamFetcher, coalesce_fetch, fetch_metrics,
};
use crate::chain_cache::daemon::cache::{CachePolicy, SecondTouchLru};
use crate::chain_cache::daemon::cache_metrics;
use crate::chain_cache::daemon::gossip::PeerGossip;
use crate::chain_cache::daemon::server::{FetchLayerRequest, LAYER_SIZE_HEADER, PeerCacheClient};
use crate::chain_cache::pmem::{InsertReservation, PmemPool};
use crate::error::Error;
use crate::snapshotter::proto::OciLayerSource;

/// Transport abstraction for fetching a pre-built EROFS layer image from a peer daemon. Currently,
/// only gRPC is supported, but there are plans for RDMA as well.
///
/// Implementations learn the total EROFS size from the peer, call `allocate(size_bytes)` to
/// reserve slabs in [`PmemPool`], and stream bytes directly into the pool without a scratch file.
pub trait PeerTransport: Send + Sync + 'static {
    fn latency_hist(&self) -> TimeHistogram;

    fn fetch_layer<A>(
        &self,
        peer_addr: SocketAddr,
        source: &OciLayerSource,
        allocate: A,
    ) -> impl Future<Output = Result<(), Error>> + Send
    where
        A: FnOnce(u64) -> Result<InsertReservation, Error> + Send;
}

/// Client-side gRPC server-streaming implementation of [`PeerTransport`].
#[derive(Debug, Default, Clone)]
pub struct GrpcPeerTransport;

impl PeerTransport for GrpcPeerTransport {
    fn latency_hist(&self) -> TimeHistogram {
        peer_metrics::peer_transfer_duration_seconds("grpc")
    }

    /// Fetch a layer from a peer node.
    async fn fetch_layer<A>(
        &self,
        peer_addr: SocketAddr,
        source: &OciLayerSource,
        allocate: A,
    ) -> Result<(), Error>
    where
        A: FnOnce(u64) -> Result<InsertReservation, Error> + Send,
    {
        let _timer = self.latency_hist().start_timer();
        let endpoint = format!("http://{peer_addr}");
        let mut client = PeerCacheClient::connect(endpoint).await?;

        // Request the layer from the peer node
        let response = client
            .fetch_layer(FetchLayerRequest {
                image_ref: source.image_ref.clone(),
                layer_digest: source.layer_digest.clone(),
            })
            .await?;

        let size_bytes: u64 = response
            .metadata()
            .get(LAYER_SIZE_HEADER)
            .and_then(|v| v.to_str().ok())
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| {
                Error::Io(io::Error::new(
                    io::ErrorKind::InvalidData,
                    format!("peer response missing valid {LAYER_SIZE_HEADER} header"),
                ))
            })?;

        // Write the layer into our pool
        let mut writer = match allocate(size_bytes)? {
            InsertReservation::AlreadyPresent(_) => return Ok(()),
            InsertReservation::Writer(writer) => writer,
        };

        let mut stream = response.into_inner();
        while let Some(chunk) = stream.message().await? {
            writer.write_chunk(&chunk.data)?;
        }
        writer.finish()?;

        Ok(())
    }
}

/// Peer-to-peer [`ChainFetcher`] that routes layer fetches via HRW hashing over [`PeerGossip`],
/// streams layers from peers over `T: PeerTransport` directly into [`PmemPool`], and falls back to
/// [`UpstreamFetcher`].
pub struct PeerFetcher<T: PeerTransport = GrpcPeerTransport, C: CachePolicy = SecondTouchLru> {
    pool: Arc<PmemPool>,
    cache: C,
    upstream: Arc<UpstreamFetcher>,
    gossip: PeerGossip,
    transport: T,
    coalesced_fetches: CoalescedFetchesMap,
}

impl<T: PeerTransport, C: CachePolicy> PeerFetcher<T, C> {
    pub fn new(
        pool: Arc<PmemPool>,
        cache: C,
        upstream: Arc<UpstreamFetcher>,
        gossip: PeerGossip,
        transport: T,
    ) -> Self {
        Self {
            pool,
            cache,
            upstream,
            gossip,
            transport,
            coalesced_fetches: Mutex::new(HashMap::default()),
        }
    }

    pub fn gossip(&self) -> &PeerGossip {
        &self.gossip
    }
}

impl<T: PeerTransport, C: CachePolicy> ChainFetcher for PeerFetcher<T, C> {
    fn latency_hist(&self) -> TimeHistogram {
        fetch_metrics::layer_fetch_duration_seconds("peer")
    }

    async fn fetch(&self, source: &OciLayerSource) -> Result<Option<FetchedLayer>, Error> {
        let _timer = self.latency_hist().start_timer();
        let layer_ref = source.layer_digest.as_str();

        coalesce_fetch(&self.coalesced_fetches, layer_ref, || async {
            for peer in self.gossip.rank_peers(layer_ref) {
                if peer.is_self {
                    break;
                }

                log::debug!(
                    "fetching layer from peer";
                    "layer_digest" => layer_ref,
                    "peer_node_id" => &peer.node_id,
                    "peer_addr" => %peer.peer_addr,
                );

                match self
                    .transport
                    .fetch_layer(peer.peer_addr, source, |size_bytes| {
                        begin_insert_with_eviction(&self.pool, &self.cache, layer_ref, size_bytes)
                    })
                    .await
                {
                    Ok(()) => return Ok(Some(FetchedLayer::InPool)),
                    Err(err @ Error::PoolExhausted { .. }) => return Err(err),
                    Err(_) => continue,
                }
            }

            log::debug!("fetching layer from upstream"; "layer_digest" => layer_ref);

            self.upstream.fetch(source).await
        })
        .await
    }
}

fn begin_insert_with_eviction<C: CachePolicy>(
    pool: &Arc<PmemPool>,
    cache: &C,
    layer_digest: &str,
    size_bytes: u64,
) -> Result<InsertReservation, Error> {
    match pool.reserve_slabs(layer_digest, size_bytes) {
        Ok(reservation) => Ok(reservation),

        Err(Error::PoolExhausted { needed_slabs, .. }) => {
            let deficit = needed_slabs.saturating_sub(pool.free_slab_count());
            let unleased = pool.unleased_chains();
            let victims = cache.select_evictions(deficit, &unleased);

            if victims.is_empty() {
                return Err(Error::PoolExhausted {
                    needed_slabs,
                    available_slabs: pool.free_slab_count(),
                });
            }

            // Force eviction(s) and re-attempt the insertion.
            for victim in &victims {
                if pool.remove_chain(victim).unwrap_or(false) {
                    cache.record_evict(victim);
                    cache_metrics::cache_evictions_total().inc();
                }
            }

            pool.reserve_slabs(layer_digest, size_bytes)
        }

        Err(err) => Err(err),
    }
}

#[metrics]
pub mod peer_metrics {
    /// Peer-to-peer layer transfer latency in seconds.
    #[ctor = HistogramBuilder {
        buckets: &[
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
        ],
    }]
    pub fn peer_transfer_duration_seconds(transport: &'static str) -> TimeHistogram;
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::net::UdpSocket;
    use std::path::PathBuf;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use tokio::net::TcpListener;

    use super::*;
    use crate::chain_cache::daemon::cache::LruCache;
    use crate::chain_cache::daemon::server::GrpcPeerServer;
    use crate::chain_cache::daemon::settings::{GossipSettings, PeerTransportMethod};
    use crate::chain_cache::pmem::SLAB_SIZE_BYTES;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = PathBuf::from(format!(
                "/tmp/els-peer-{label}-{}-{nanos}",
                std::process::id()
            ));
            fs::create_dir_all(&path).unwrap();

            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn free_udp_addr() -> SocketAddr {
        UdpSocket::bind("127.0.0.1:0")
            .unwrap()
            .local_addr()
            .unwrap()
    }

    #[tokio::test]
    async fn streams_layer_from_hrw_owner_peer_over_grpc_and_coalesces_requests() {
        let dir_a = TempDir::new("node-a");
        let dir_b = TempDir::new("node-b");

        let gossip_addr_a = free_udp_addr();
        let gossip_addr_b = free_udp_addr();
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr_a = listener_a.local_addr().unwrap();
        let listener_b = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr_b = listener_b.local_addr().unwrap();

        let settings_a = GossipSettings {
            node_id: "node-a".into(),
            cluster_id: "regolith-p2p-test".into(),
            listen_addr: gossip_addr_a.into(),
            peer_addr: peer_addr_a.into(),
            seed_nodes: vec![gossip_addr_b.to_string()],
            transport: PeerTransportMethod::Grpc,
        };
        let settings_b = GossipSettings {
            node_id: "node-b".into(),
            cluster_id: "regolith-p2p-test".into(),
            listen_addr: gossip_addr_b.into(),
            peer_addr: peer_addr_b.into(),
            seed_nodes: vec![gossip_addr_a.to_string()],
            transport: PeerTransportMethod::Grpc,
        };

        let gossip_a = PeerGossip::start(&settings_a).await.unwrap();
        let gossip_b = PeerGossip::start(&settings_b).await.unwrap();

        let mut watcher_a = gossip_a.live_nodes_watcher();
        let mut watcher_b = gossip_b.live_nodes_watcher();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let a_ok = watcher_a
                    .borrow()
                    .keys()
                    .any(|id| id.node_id.as_ref() == "node-b");
                let b_ok = watcher_b
                    .borrow()
                    .keys()
                    .any(|id| id.node_id.as_ref() == "node-a");
                if a_ok && b_ok {
                    break;
                }
                tokio::select! {
                    _ = watcher_a.changed() => {}
                    _ = watcher_b.changed() => {}
                }
            }
        })
        .await
        .expect("peers did not converge");

        // Find a digest whose HRW owner is node-a.
        let digest = (0..1000)
            .map(|n| format!("sha256:test-layer-{n}"))
            .find(|d| gossip_b.rank_peers(d)[0].node_id == "node-a")
            .expect("should find a digest owned by node-a");

        // Pre-populate a multi-chunk (> 256 KiB) EROFS payload in owner node-a's PmemPool.
        let payload: Vec<u8> = (0..(600 * 1024)).map(|i| (i % 251) as u8).collect();
        let pool_a =
            Arc::new(PmemPool::create(dir_a.path.join("pool.img"), 2 * SLAB_SIZE_BYTES).unwrap());
        pool_a
            .insert_chain_from_reader(
                &digest,
                &mut io::Cursor::new(&payload),
                payload.len() as u64,
            )
            .unwrap();
        let pool_b =
            Arc::new(PmemPool::create(dir_b.path.join("pool.img"), 2 * SLAB_SIZE_BYTES).unwrap());

        let upstream_a = Arc::new(UpstreamFetcher::new(&dir_a.path));
        let upstream_b = Arc::new(UpstreamFetcher::new(&dir_b.path));
        let fetcher_b = Arc::new(PeerFetcher::new(
            Arc::clone(&pool_b),
            LruCache::default(),
            Arc::clone(&upstream_b),
            gossip_b,
            GrpcPeerTransport,
        ));

        let server_a = tokio::spawn(async move {
            GrpcPeerServer::new(pool_a, upstream_a)
                .serve(listener_a)
                .await
                .unwrap();
        });
        let pool_b_server = Arc::clone(&pool_b);
        let server_b = tokio::spawn(async move {
            GrpcPeerServer::new(pool_b_server, upstream_b)
                .serve(listener_b)
                .await
                .unwrap();
        });

        let source = OciLayerSource {
            image_ref: "docker.io/library/ubuntu:24.04".into(),
            layer_digest: digest.clone(),
        };

        // Issue 3 concurrent requests on node-b; all should coalesce and stream straight into pool_b.
        let mut tasks = Vec::new();
        for _ in 0..3 {
            let fb = Arc::clone(&fetcher_b);
            let src = source.clone();
            tasks.push(tokio::spawn(async move { fb.fetch(&src).await.unwrap() }));
        }

        for task in tasks {
            assert_eq!(task.await.unwrap(), Some(FetchedLayer::InPool));
        }

        // Verify bytes were written directly into pool_b with no scratch .erofs files left behind.
        let lease = pool_b
            .acquire_lease("verify-vm", &digest)
            .expect("layer should be in pool_b");
        assert_eq!(lease.size_bytes as usize, payload.len());
        let mut got = vec![0u8; payload.len()];
        let mut offset = 0usize;
        while offset < got.len() {
            let n = pool_b
                .read_lease_at(&lease, offset as u64, &mut got[offset..])
                .unwrap();
            assert!(n > 0);
            offset += n;
        }
        assert_eq!(got, payload);
        assert!(
            fs::read_dir(&dir_b.path)
                .unwrap()
                .filter_map(Result::ok)
                .all(|e| e.path().extension().and_then(|s| s.to_str()) != Some("erofs"))
        );

        server_a.abort();
        server_b.abort();
        let _ = gossip_a.shutdown().await;
    }

    #[tokio::test]
    async fn aborts_peer_stream_with_pool_exhausted_when_pool_is_full_of_leased_layers() {
        let dir_a = TempDir::new("full-node-a");
        let dir_b = TempDir::new("full-node-b");

        let gossip_addr_a = free_udp_addr();
        let gossip_addr_b = free_udp_addr();
        let listener_a = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let peer_addr_a = listener_a.local_addr().unwrap();

        let settings_a = GossipSettings {
            node_id: "node-a".into(),
            cluster_id: "regolith-p2p-full-test".into(),
            listen_addr: gossip_addr_a.into(),
            peer_addr: peer_addr_a.into(),
            seed_nodes: vec![gossip_addr_b.to_string()],
            transport: PeerTransportMethod::Grpc,
        };
        let settings_b = GossipSettings {
            node_id: "node-b".into(),
            cluster_id: "regolith-p2p-full-test".into(),
            listen_addr: gossip_addr_b.into(),
            peer_addr: "127.0.0.1:1".parse::<SocketAddr>().unwrap().into(),
            seed_nodes: vec![gossip_addr_a.to_string()],
            transport: PeerTransportMethod::Grpc,
        };

        let gossip_a = PeerGossip::start(&settings_a).await.unwrap();
        let gossip_b = PeerGossip::start(&settings_b).await.unwrap();

        let mut watcher_b = gossip_b.live_nodes_watcher();
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                if watcher_b
                    .borrow()
                    .keys()
                    .any(|id| id.node_id.as_ref() == "node-a")
                {
                    break;
                }
                let _ = watcher_b.changed().await;
            }
        })
        .await
        .expect("node-b did not discover node-a");

        let digest = (0..1000)
            .map(|n| format!("sha256:full-layer-{n}"))
            .find(|d| gossip_b.rank_peers(d)[0].node_id == "node-a")
            .expect("should find a digest owned by node-a");

        let pool_a = Arc::new(PmemPool::create(dir_a.path.join("pool.img"), SLAB_SIZE_BYTES).unwrap());
        let payload = vec![0x42u8; 4096];
        pool_a
            .insert_chain_from_reader(
                &digest,
                &mut io::Cursor::new(&payload),
                payload.len() as u64,
            )
            .unwrap();

        // Fill pool_b's single slab and pin it with an active lease.
        let pool_b = Arc::new(PmemPool::create(dir_b.path.join("pool.img"), SLAB_SIZE_BYTES).unwrap());
        pool_b
            .insert_chain_from_reader(
                "sha256:pinned",
                &mut io::Cursor::new(&payload),
                payload.len() as u64,
            )
            .unwrap();
        let _pin = pool_b.acquire_lease("vm-pin", "sha256:pinned").unwrap();

        let upstream_a = Arc::new(UpstreamFetcher::new(&dir_a.path));
        let upstream_b = Arc::new(UpstreamFetcher::new(&dir_b.path));
        let server_a = tokio::spawn(async move {
            GrpcPeerServer::new(pool_a, upstream_a)
                .serve(listener_a)
                .await
                .unwrap();
        });

        let fetcher_b = PeerFetcher::new(
            Arc::clone(&pool_b),
            LruCache::default(),
            upstream_b,
            gossip_b,
            GrpcPeerTransport,
        );

        let err = fetcher_b
            .fetch(&OciLayerSource {
                image_ref: "docker.io/library/ubuntu:24.04".into(),
                layer_digest: digest,
            })
            .await
            .unwrap_err();
        assert!(matches!(err, Error::PoolExhausted { .. }));

        server_a.abort();
        let _ = gossip_a.shutdown().await;
    }
}

use std::collections::HashMap;
use std::fs;
use std::future::Future;
use std::io;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use foundations::telemetry::log;
use foundations::telemetry::metrics::{HistogramBuilder, TimeHistogram, metrics};
use futures::Stream;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream};
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use super::fetcher::{
    ChainFetcher, CoalescedFetchesMap, UpstreamFetcher, coalesce_fetch, fetch_metrics,
};
use super::gossip::PeerGossip;
use crate::chain_cache::pmem::PmemPool;
use crate::error::Error;
use crate::snapshotter::proto::{ChainLease, OciLayerSource};

pub mod pb {
    tonic::include_proto!("erofs.peer.v1");
}

pub use pb::peer_cache_client::PeerCacheClient;
pub use pb::peer_cache_server::{PeerCache, PeerCacheServer};
pub use pb::{FetchLayerRequest, LayerChunk};

const STREAM_CHUNK_BYTES: usize = 256 * 1024;
const STREAM_CHANNEL_CAPACITY: usize = 8;
const PEER_LEASE_VM_ID: &str = "__peer__";

static TEMP_COUNTER: AtomicU64 = AtomicU64::new(0);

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

/// Transport abstraction for fetching a pre-built EROFS layer image from a peer daemon.
///
/// Implementations write the complete layer bytes to `dest_path` (e.g., via gRPC streaming or a
/// future RDMA transport).
pub trait PeerTransport: Send + Sync + 'static {
    fn latency_hist(&self) -> TimeHistogram;

    fn fetch_layer(
        &self,
        peer_addr: SocketAddr,
        source: &OciLayerSource,
        dest_path: &Path,
    ) -> impl Future<Output = Result<(), Error>> + Send;
}

/// Client-side gRPC server-streaming implementation of [`PeerTransport`].
#[derive(Debug, Default, Clone)]
pub struct GrpcPeerTransport;

impl PeerTransport for GrpcPeerTransport {
    fn latency_hist(&self) -> TimeHistogram {
        peer_metrics::peer_transfer_duration_seconds("grpc")
    }

    async fn fetch_layer(
        &self,
        peer_addr: SocketAddr,
        source: &OciLayerSource,
        dest_path: &Path,
    ) -> Result<(), Error> {
        let _timer = self.latency_hist().start_timer();
        let endpoint = format!("http://{peer_addr}");
        let mut client = PeerCacheClient::connect(endpoint).await?;

        let mut stream = client
            .fetch_layer(FetchLayerRequest {
                image_ref: source.image_ref.clone(),
                layer_digest: source.layer_digest.clone(),
            })
            .await?
            .into_inner();

        let seq = TEMP_COUNTER.fetch_add(1, Ordering::Relaxed);
        let tmp_path = dest_path.with_extension(format!("peer.{seq}.tmp"));

        let write_result: Result<(), Error> = async {
            let mut file = tokio::fs::File::create(&tmp_path).await?;
            while let Some(chunk) = stream.message().await? {
                file.write_all(&chunk.data).await?;
            }
            file.flush().await?;
            tokio::fs::rename(&tmp_path, dest_path).await?;

            Ok(())
        }
        .await;

        if write_result.is_err() {
            let _ = fs::remove_file(&tmp_path);
        }

        write_result
    }
}

/// Peer-to-peer [`ChainFetcher`] that routes layer fetches via HRW hashing over [`PeerGossip`],
/// fetches from peers over `T: PeerTransport`, and falls back to [`UpstreamFetcher`].
pub struct PeerFetcher<T: PeerTransport = GrpcPeerTransport> {
    upstream: Arc<UpstreamFetcher>,
    gossip: PeerGossip,
    transport: T,
    coalesced_fetches: CoalescedFetchesMap,
}

impl<T: PeerTransport> PeerFetcher<T> {
    pub fn new(upstream: Arc<UpstreamFetcher>, gossip: PeerGossip, transport: T) -> Self {
        Self {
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

impl<T: PeerTransport> ChainFetcher for PeerFetcher<T> {
    fn latency_hist(&self) -> TimeHistogram {
        fetch_metrics::layer_fetch_duration_seconds("peer")
    }

    async fn fetch(&self, source: &OciLayerSource) -> Result<Option<PathBuf>, Error> {
        let _timer = self.latency_hist().start_timer();
        fs::create_dir_all(self.upstream.work_dir())?;

        let layer_ref = source.layer_digest.as_str();
        let erofs_path = self.upstream.erofs_path(layer_ref);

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

                if self
                    .transport
                    .fetch_layer(peer.peer_addr, source, &erofs_path)
                    .await
                    .is_ok()
                {
                    return Ok(Some(erofs_path));
                }
            }

            log::debug!("fetching layer from upstream"; "layer_digest" => layer_ref);

            self.upstream.fetch(source).await
        })
        .await
    }
}

/// gRPC server that serves locally cached (or coalesced upstream-fetched) EROFS layers to peers
/// directly from [`PmemPool`].
pub struct GrpcPeerServer {
    pool: Arc<PmemPool>,
    upstream: Arc<UpstreamFetcher>,
}

impl GrpcPeerServer {
    pub fn new(pool: Arc<PmemPool>, upstream: Arc<UpstreamFetcher>) -> Self {
        Self { pool, upstream }
    }

    pub async fn serve(self, listener: TcpListener) -> Result<(), Error> {
        Server::builder()
            .add_service(PeerCacheServer::new(self))
            .serve_with_incoming(TcpListenerStream::new(listener))
            .await?;

        Ok(())
    }

    pub async fn serve_with_shutdown<S>(
        self,
        listener: TcpListener,
        shutdown: S,
    ) -> Result<(), Error>
    where
        S: Future<Output = ()> + Send,
    {
        Server::builder()
            .add_service(PeerCacheServer::new(self))
            .serve_with_incoming_shutdown(TcpListenerStream::new(listener), shutdown)
            .await?;

        Ok(())
    }
}

type LayerChunkStream = Pin<Box<dyn Stream<Item = Result<LayerChunk, Status>> + Send + 'static>>;

#[tonic::async_trait]
impl PeerCache for GrpcPeerServer {
    type FetchLayerStream = LayerChunkStream;

    async fn fetch_layer(
        &self,
        request: Request<FetchLayerRequest>,
    ) -> Result<Response<Self::FetchLayerStream>, Status> {
        let req = request.into_inner();
        if req.image_ref.is_empty() || req.layer_digest.is_empty() {
            return Err(Status::invalid_argument(
                "image_ref and layer_digest must not be empty",
            ));
        }

        let source = OciLayerSource {
            image_ref: req.image_ref,
            layer_digest: req.layer_digest,
        };

        let (tx, rx) = mpsc::channel(STREAM_CHANNEL_CAPACITY);

        if let Some(lease) = self
            .pool
            .acquire_lease(PEER_LEASE_VM_ID, &source.layer_digest)
        {
            let pool = Arc::clone(&self.pool);
            tokio::spawn(async move {
                if let Err(err) = stream_lease(pool, lease, &tx).await {
                    let _ = tx.send(Err(Status::internal(err.to_string()))).await;
                }
            });

            return Ok(Response::new(Box::pin(ReceiverStream::new(rx))));
        }

        let erofs_path = self
            .upstream
            .fetch(&source)
            .await
            .map_err(|err| Status::internal(err.to_string()))?
            .ok_or_else(|| Status::not_found(format!("layer {} not found", source.layer_digest)))?;

        if self
            .pool
            .insert_chain_file(&source.layer_digest, &erofs_path)
            .is_ok()
            && let Some(lease) = self
                .pool
                .acquire_lease(PEER_LEASE_VM_ID, &source.layer_digest)
        {
            let _ = fs::remove_file(&erofs_path);
            let pool = Arc::clone(&self.pool);
            tokio::spawn(async move {
                if let Err(err) = stream_lease(pool, lease, &tx).await {
                    let _ = tx.send(Err(Status::internal(err.to_string()))).await;
                }
            });

            return Ok(Response::new(Box::pin(ReceiverStream::new(rx))));
        }

        tokio::spawn(async move {
            if let Err(err) = stream_file(&erofs_path, &tx).await {
                let _ = tx.send(Err(Status::internal(err.to_string()))).await;
            }
            let _ = fs::remove_file(&erofs_path);
        });

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }
}

struct PeerLeaseGuard {
    pool: Arc<PmemPool>,
    lease_id: String,
}

impl Drop for PeerLeaseGuard {
    fn drop(&mut self) {
        let _ = self.pool.release_lease(PEER_LEASE_VM_ID, &self.lease_id);
    }
}

async fn stream_lease(
    pool: Arc<PmemPool>,
    lease: ChainLease,
    tx: &mpsc::Sender<Result<LayerChunk, Status>>,
) -> Result<(), io::Error> {
    let _guard = PeerLeaseGuard {
        pool: Arc::clone(&pool),
        lease_id: lease.lease_id.clone(),
    };

    let mut buf = vec![0u8; STREAM_CHUNK_BYTES];
    let mut offset = 0u64;

    while offset < lease.size_bytes {
        let n = pool.read_lease_at(&lease, offset, &mut buf)?;
        if n == 0 {
            break;
        }
        offset += n as u64;
        if tx
            .send(Ok(LayerChunk {
                data: buf[..n].to_vec(),
            }))
            .await
            .is_err()
        {
            break;
        }
    }

    Ok(())
}

async fn stream_file(
    path: &PathBuf,
    tx: &mpsc::Sender<Result<LayerChunk, Status>>,
) -> Result<(), io::Error> {
    let mut file = tokio::fs::File::open(path).await?;
    let mut buf = vec![0u8; STREAM_CHUNK_BYTES];

    loop {
        let n = file.read(&mut buf).await?;
        if n == 0 {
            break;
        }
        if tx
            .send(Ok(LayerChunk {
                data: buf[..n].to_vec(),
            }))
            .await
            .is_err()
        {
            break;
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::net::UdpSocket;
    use std::time::{Duration, SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::chain_cache::daemon::settings::{GossipSettings, PeerTransportMethod};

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
        let pool_a = Arc::new(
            PmemPool::create(
                dir_a.path.join("pool.img"),
                2 * crate::chain_cache::pmem::SLAB_SIZE_BYTES,
            )
            .unwrap(),
        );
        pool_a
            .insert_chain_from_reader(
                &digest,
                &mut io::Cursor::new(&payload),
                payload.len() as u64,
            )
            .unwrap();
        let pool_b = Arc::new(
            PmemPool::create(
                dir_b.path.join("pool.img"),
                2 * crate::chain_cache::pmem::SLAB_SIZE_BYTES,
            )
            .unwrap(),
        );

        let upstream_a = Arc::new(UpstreamFetcher::new(&dir_a.path));
        let upstream_b = Arc::new(UpstreamFetcher::new(&dir_b.path));
        let fetcher_b = Arc::new(PeerFetcher::new(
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
        let server_b = tokio::spawn(async move {
            GrpcPeerServer::new(pool_b, upstream_b)
                .serve(listener_b)
                .await
                .unwrap();
        });

        let source = OciLayerSource {
            image_ref: "docker.io/library/ubuntu:24.04".into(),
            layer_digest: digest,
        };

        // Issue 3 concurrent requests on node-b; all should coalesce and receive node-a's bytes.
        let mut tasks = Vec::new();
        for _ in 0..3 {
            let fb = Arc::clone(&fetcher_b);
            let src = source.clone();
            tasks.push(tokio::spawn(async move { fb.fetch(&src).await.unwrap() }));
        }

        for task in tasks {
            let path = task.await.unwrap().expect("expected erofs path");
            assert_eq!(fs::read(&path).unwrap(), payload);
        }

        server_a.abort();
        server_b.abort();
        let _ = gossip_a.shutdown().await;
    }
}

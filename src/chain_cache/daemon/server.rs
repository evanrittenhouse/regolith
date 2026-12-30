//! gRPC servers for peer-to-peer caching and per-VM control plane logic.

use std::fs;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::sync::Arc;

use futures::Stream;
use tokio::io::AsyncReadExt;
use tokio::net::{TcpListener, UnixListener};
use tokio::sync::mpsc;
use tokio_stream::wrappers::{ReceiverStream, TcpListenerStream, UnixListenerStream};
use tonic::metadata::MetadataValue;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use super::fetcher::{ChainFetcher, FetchedLayer, UpstreamFetcher};
use super::{CachePolicy, HostDaemon, SecondTouchLru};
use crate::chain_cache::pmem::PmemPool;
use crate::error::Error;
use crate::snapshotter::proto::pb::control_plane_server::{ControlPlane, ControlPlaneServer};
use crate::snapshotter::proto::{
    AcquireChainLeaseRequest, AcquireChainLeaseResponse, ChainLease, OciLayerSource,
    ReleaseChainLeaseRequest, ReleaseChainLeaseResponse,
};

pub mod peer_pb {
    tonic::include_proto!("erofs.peer.v1");
}

pub use peer_pb::peer_cache_client::PeerCacheClient;
pub use peer_pb::peer_cache_server::{PeerCache, PeerCacheServer};
pub use peer_pb::{FetchLayerRequest, LayerChunk};

const STREAM_CHUNK_BYTES: usize = 256 * 1024;
const STREAM_CHANNEL_CAPACITY: usize = 8;
const PEER_LEASE_VM_ID: &str = "__peer__";
pub(crate) const LAYER_SIZE_HEADER: &str = "x-layer-size-bytes";

/// Socket wrapper around the core daemon. Each VM has its own host-side UDS, so the struct must be
/// per-VM.
pub struct VmControlServer<F, C = SecondTouchLru> {
    vm_id: Arc<str>,
    listener: UnixListener,
    daemon: Arc<HostDaemon<F, C>>,
}

impl<F: ChainFetcher, C: CachePolicy> VmControlServer<F, C> {
    pub fn bind(
        vm_id: impl Into<String>,
        socket_path: impl AsRef<Path>,
        daemon: Arc<HostDaemon<F, C>>,
    ) -> Result<Self, Error> {
        let listener = UnixListener::bind(socket_path)?;

        Ok(Self {
            vm_id: Arc::from(vm_id.into()),
            listener,
            daemon,
        })
    }

    pub async fn run(self) -> Result<(), Error> {
        let service = VmControlService {
            vm_id: self.vm_id,
            daemon: self.daemon,
        };

        Server::builder()
            .add_service(ControlPlaneServer::new(service))
            .serve_with_incoming(UnixListenerStream::new(self.listener))
            .await?;

        Ok(())
    }

    pub async fn run_with_shutdown<S>(self, shutdown: S) -> Result<(), Error>
    where
        S: Future<Output = ()> + Send,
    {
        let service = VmControlService {
            vm_id: self.vm_id,
            daemon: self.daemon,
        };

        Server::builder()
            .add_service(ControlPlaneServer::new(service))
            .serve_with_incoming_shutdown(UnixListenerStream::new(self.listener), shutdown)
            .await?;

        Ok(())
    }
}

struct VmControlService<F, C> {
    vm_id: Arc<str>,
    daemon: Arc<HostDaemon<F, C>>,
}

#[tonic::async_trait]
impl<F: ChainFetcher, C: CachePolicy> ControlPlane for VmControlService<F, C> {
    async fn acquire_chain_lease(
        &self,
        request: Request<AcquireChainLeaseRequest>,
    ) -> Result<Response<AcquireChainLeaseResponse>, Status> {
        let resp = self
            .daemon
            .acquire_chain_lease(&self.vm_id, request.into_inner())
            .await?;

        Ok(Response::new(resp))
    }

    async fn release_chain_lease(
        &self,
        request: Request<ReleaseChainLeaseRequest>,
    ) -> Result<Response<ReleaseChainLeaseResponse>, Status> {
        let resp = self
            .daemon
            .release_chain_lease(&self.vm_id, request.into_inner())
            .await?;

        Ok(Response::new(resp))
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
            let size_bytes = lease.size_bytes;
            let pool = Arc::clone(&self.pool);
            tokio::spawn(async move {
                if let Err(err) = stream_lease(pool, lease, &tx).await {
                    let _ = tx.send(Err(Status::internal(err.to_string()))).await;
                }
            });

            return Ok(response_with_size(rx, size_bytes));
        }

        // Since the layer isn't already in the cache, fetch from upstream.
        let fetched = self
            .upstream
            .fetch(&source)
            .await
            .map_err(|err| Status::internal(err.to_string()))?
            .ok_or_else(|| Status::not_found(format!("layer {} not found", source.layer_digest)))?;

        let FetchedLayer::File(erofs_path) = fetched else {
            return Err(Status::internal(
                "upstream fetcher returned InPool without pool entry",
            ));
        };

        // Try to insert the newly-fetched layer into the cache.
        if self
            .pool
            .insert_chain_file(&source.layer_digest, &erofs_path)
            .is_ok()
            && let Some(lease) = self
                .pool
                .acquire_lease(PEER_LEASE_VM_ID, &source.layer_digest)
        {
            let _ = fs::remove_file(&erofs_path);
            let size_bytes = lease.size_bytes;
            let pool = Arc::clone(&self.pool);
            tokio::spawn(async move {
                if let Err(err) = stream_lease(pool, lease, &tx).await {
                    let _ = tx.send(Err(Status::internal(err.to_string()))).await;
                }
            });

            return Ok(response_with_size(rx, size_bytes));
        }

        let size_bytes = fs::metadata(&erofs_path)
            .map_err(|err| Status::internal(err.to_string()))?
            .len();

        tokio::spawn(async move {
            // Stream the file to the requester, even if we can't cache it.
            if let Err(err) = stream_file(&erofs_path, &tx).await {
                let _ = tx.send(Err(Status::internal(err.to_string()))).await;
            }
            let _ = fs::remove_file(&erofs_path);
        });

        Ok(response_with_size(rx, size_bytes))
    }
}

fn response_with_size(
    rx: mpsc::Receiver<Result<LayerChunk, Status>>,
    size_bytes: u64,
) -> Response<LayerChunkStream> {
    let mut response = Response::new(Box::pin(ReceiverStream::new(rx)) as LayerChunkStream);
    response
        .metadata_mut()
        .insert(LAYER_SIZE_HEADER, MetadataValue::from(size_bytes));

    response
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
    use std::fs;
    use std::io::Cursor;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::chain_cache::pmem::{PmemPool, SLAB_SIZE_BYTES};
    use crate::snapshotter::proto::{ControlPlaneClient, LinearSegment, OciLayerSource};

    struct TempPath {
        path: PathBuf,
    }

    impl TempPath {
        fn new(label: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = PathBuf::from(format!(
                "/tmp/els-ctrl-{label}-{}-{nanos}",
                std::process::id()
            ));
            let _ = fs::remove_file(&path);

            Self { path }
        }
    }

    impl Drop for TempPath {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.path);
        }
    }

    struct NoopFetcher;

    impl ChainFetcher for NoopFetcher {
        fn latency_hist(&self) -> foundations::telemetry::metrics::TimeHistogram {
            foundations::telemetry::metrics::TimeHistogram::new(std::iter::empty())
        }

        async fn fetch(
            &self,
            _source: &OciLayerSource,
        ) -> Result<Option<crate::chain_cache::daemon::FetchedLayer>, Error> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn acquire_and_release_chain_round_trip() {
        let pool_file = TempPath::new("pool.img");
        let sock = TempPath::new("roundtrip.sock");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 4 * SLAB_SIZE_BYTES).unwrap());
        let data = vec![0x33u8; (2 * SLAB_SIZE_BYTES) as usize];
        pool.insert_chain_from_reader(
            "sha256:base-layer",
            &mut Cursor::new(&data),
            2 * SLAB_SIZE_BYTES,
        )
        .unwrap();

        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let server = VmControlServer::bind("vm-42", &sock.path, daemon).unwrap();
        let server_task = tokio::spawn(async move { server.run().await.unwrap() });

        let client = ControlPlaneClient::connect(&sock.path).await.unwrap();

        let miss = client
            .acquire_chain_lease(AcquireChainLeaseRequest {
                layer_digest: "sha256:missing".into(),
                source: None,
            })
            .await
            .unwrap_err();
        assert_eq!(miss.code(), tonic::Code::InvalidArgument);

        let lease: crate::snapshotter::ChainLease = client
            .acquire_chain_lease(AcquireChainLeaseRequest {
                layer_digest: "sha256:base-layer".into(),
                source: None,
            })
            .await
            .unwrap()
            .lease
            .unwrap()
            .into();
        assert_eq!(lease.lease_id, "vm-42-1");
        assert_eq!(lease.layer_digest, "sha256:base-layer");
        assert_eq!(
            lease.segments,
            vec![LinearSegment {
                logical_start_sector: 0,
                sector_count: 8192,
                physical_start_sector: 0,
            }]
        );

        client
            .release_chain_lease(ReleaseChainLeaseRequest {
                lease_id: lease.lease_id,
            })
            .await
            .unwrap();

        drop(client);
        server_task.abort();
    }
}

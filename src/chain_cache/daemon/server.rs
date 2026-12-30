use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use super::{CachePolicy, HostDaemon, SecondTouchLru};
use crate::chain_cache::ChainFetcher;
use crate::error::Error;
use crate::snapshotter::proto::pb::control_plane_server::{ControlPlane, ControlPlaneServer};
use crate::snapshotter::proto::{
    AcquireChainLeaseRequest, AcquireChainLeaseResponse, ReleaseChainLeaseRequest,
    ReleaseChainLeaseResponse,
};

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

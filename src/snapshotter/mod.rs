pub mod proto;

pub use proto::{
    ChainLease, ControlPlaneClient, ControlRequest, ControlResponse, LinearSegment,
    vsock_host_socket_path,
};

use std::collections::HashMap;
use std::path::Path;
use std::vec::IntoIter;

use containerd_snapshots::api::types::Mount;
use containerd_snapshots::tonic;
use containerd_snapshots::{Info, Snapshotter, Usage};
use tokio::sync::Mutex;
use tokio_stream::Iter;

use crate::error::Error;

const SNAPSHOT_REF_LABEL: &str = "containerd.io/snapshot.ref";

pub struct ErofsSnapshotter {
    client: Mutex<ControlPlaneClient>,
}

impl ErofsSnapshotter {
    pub async fn connect(vsock_port: u32) -> Result<Self, Error> {
        #[cfg(target_os = "linux")]
        {
            let client = ControlPlaneClient::connect_vsock(vsock_port).await?;

            return Ok(Self {
                client: Mutex::new(client),
            });
        }

        #[cfg(not(target_os = "linux"))]
        {
            let _ = vsock_port;

            Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "AF_VSOCK is only supported on Linux",
            )))
        }
    }

    pub async fn connect_unix(socket_path: impl AsRef<Path>) -> Result<Self, Error> {
        let client = ControlPlaneClient::connect(socket_path).await?;

        Ok(Self {
            client: Mutex::new(client),
        })
    }

    pub async fn request_chain(&self, chain_id: &str) -> Result<Option<ChainLease>, Error> {
        let response = self
            .client
            .lock()
            .await
            .send(&ControlRequest::AcquireChain {
                chain_id: chain_id.to_owned(),
            })
            .await?;

        match response {
            ControlResponse::Acquired(lease) => Ok(Some(lease)),
            ControlResponse::NotFound { .. } => Ok(None),
            ControlResponse::Error { message } => Err(Error::InvalidChain(message)),
            ControlResponse::Released => {
                Err(Error::InvalidChain("unexpected released response".into()))
            }
        }
    }
}

#[tonic::async_trait]
impl Snapshotter for ErofsSnapshotter {
    type Error = tonic::Status;
    type InfoStream = Iter<IntoIter<Result<Info, Self::Error>>>;

    async fn stat(&self, _key: String) -> Result<Info, Self::Error> {
        todo!()
    }

    async fn update(
        &self,
        _info: Info,
        _fieldpaths: Option<Vec<String>>,
    ) -> Result<Info, Self::Error> {
        todo!()
    }

    async fn usage(&self, _key: String) -> Result<Usage, Self::Error> {
        todo!()
    }

    async fn mounts(&self, _key: String) -> Result<Vec<Mount>, Self::Error> {
        todo!()
    }

    async fn prepare(
        &self,
        _key: String,
        parent: String,
        labels: HashMap<String, String>,
    ) -> Result<Vec<Mount>, Self::Error> {
        // Containerd passes the target ChainID in containerd.io/snapshot.ref for remote snapshotters.
        let chain_id = labels
            .get(SNAPSHOT_REF_LABEL)
            .map(String::as_str)
            .filter(|id| !id.is_empty())
            .or_else(|| (!parent.is_empty()).then_some(parent.as_str()));

        if let Some(chain_id) = chain_id {
            let _lease = self
                .request_chain(chain_id)
                .await
                .map_err(|err| tonic::Status::internal(err.to_string()))?;
        }

        todo!()
    }

    async fn view(
        &self,
        _key: String,
        _parent: String,
        _labels: HashMap<String, String>,
    ) -> Result<Vec<Mount>, Self::Error> {
        todo!()
    }

    async fn commit(
        &self,
        _name: String,
        _key: String,
        _labels: HashMap<String, String>,
    ) -> Result<(), Self::Error> {
        todo!()
    }

    async fn remove(&self, _key: String) -> Result<(), Self::Error> {
        todo!()
    }

    async fn list(
        &self,
        _snapshotter: String,
        _filters: Vec<String>,
    ) -> Result<Self::InfoStream, Self::Error> {
        todo!()
    }
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Cursor;
    use std::path::PathBuf;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::chain_cache::daemon::{ControlHandler, VmControlServer};
    use crate::chain_cache::pmem::{PmemPool, SLAB_SIZE_BYTES};

    struct PoolHandler(Arc<PmemPool>);

    impl ControlHandler for PoolHandler {
        async fn handle(&self, vm_id: &str, request: ControlRequest) -> ControlResponse {
            match request {
                ControlRequest::AcquireChain { chain_id } => {
                    match self.0.acquire_lease(vm_id, &chain_id) {
                        Some(lease) => ControlResponse::Acquired(lease),
                        None => ControlResponse::NotFound { chain_id },
                    }
                }
                ControlRequest::ReleaseChain { lease_id } => {
                    match self.0.release_lease(vm_id, &lease_id) {
                        Ok(()) => ControlResponse::Released,
                        Err(err) => ControlResponse::Error {
                            message: err.to_string(),
                        },
                    }
                }
            }
        }
    }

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
                "/tmp/els-snap-{label}-{}-{nanos}",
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

    #[tokio::test]
    async fn snapshotter_requests_chains_from_host_pool() {
        let pool_file = TempPath::new("pool.img");
        let sock_file = TempPath::new("vm.sock");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let data = vec![0x5Au8; 4096];
        pool.insert_chain_from_reader("sha256:base", &mut Cursor::new(&data), 4096)
            .unwrap();

        let server =
            VmControlServer::bind("vm-1", &sock_file.path, Arc::new(PoolHandler(pool))).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let snapshotter = ErofsSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap();

        let miss = snapshotter.request_chain("sha256:missing").await.unwrap();
        assert!(miss.is_none());

        let hit = snapshotter
            .request_chain("sha256:base")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hit.chain_id, "sha256:base");
        assert_eq!(hit.to_dm_table("/dev/pmem0"), "0 8 linear /dev/pmem0 0");

        drop(snapshotter);
        server_task.await.unwrap();
    }
}

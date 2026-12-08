pub mod dm;
pub mod proto;

pub use dm::DmLinearDevice;
pub use proto::{
    ChainLease, ControlPlaneClient, ControlRequest, ControlResponse, LinearSegment, OciLayerSource,
    vsock_host_socket_path,
};

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::vec::IntoIter;

use containerd_snapshots::api::types::Mount;
use containerd_snapshots::tonic;
use containerd_snapshots::{Info, Snapshotter, Usage};
use tokio::sync::Mutex;
use tokio_stream::Iter;

use crate::error::Error;

const DEFAULT_PMEM_DEVICE: &str = "/dev/pmem0";
const DEFAULT_SNAPSHOT_ROOT: &str = "/var/lib/erofs-layer-share";
const SNAPSHOT_REF_LABEL: &str = "containerd.io/snapshot.ref";
const CRI_IMAGE_NAME_LABEL: &str = "containerd.io/snapshot/cri.image-name";
const CRI_LAYER_DIGEST_LABEL: &str = "containerd.io/snapshot/cri.layer-digest";

pub struct ErofsSnapshotter {
    client: Mutex<ControlPlaneClient>,
    pmem_device: PathBuf,
    root: PathBuf,
}

impl ErofsSnapshotter {
    pub async fn connect(vsock_port: u32) -> Result<Self, Error> {
        #[cfg(target_os = "linux")]
        {
            let client = ControlPlaneClient::connect_vsock(vsock_port).await?;

            return Ok(Self {
                client: Mutex::new(client),
                pmem_device: PathBuf::from(DEFAULT_PMEM_DEVICE),
                root: PathBuf::from(DEFAULT_SNAPSHOT_ROOT),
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
            pmem_device: PathBuf::from(DEFAULT_PMEM_DEVICE),
            root: PathBuf::from(DEFAULT_SNAPSHOT_ROOT),
        })
    }

    pub fn with_pmem_device(mut self, pmem_device: impl Into<PathBuf>) -> Self {
        self.pmem_device = pmem_device.into();

        self
    }

    pub fn with_root(mut self, root: impl Into<PathBuf>) -> Self {
        self.root = root.into();

        self
    }

    pub async fn request_chain(
        &self,
        chain_id: &str,
        source: Option<OciLayerSource>,
    ) -> Result<Option<ChainLease>, Error> {
        let response = self
            .client
            .lock()
            .await
            .send(&ControlRequest::AcquireChainLease {
                chain_id: chain_id.to_owned(),
                source,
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

    fn build_overlay_mount(&self, dir_name: &str, lowerdir: &Path) -> Result<Mount, Error> {
        let snap_dir = self.root.join("snapshots").join(dir_name);
        let upperdir = snap_dir.join("upper");
        let workdir = snap_dir.join("work");
        std::fs::create_dir_all(&upperdir)?;
        std::fs::create_dir_all(&workdir)?;

        Ok(Mount {
            r#type: "overlay".into(),
            source: "overlay".into(),
            target: String::new(),
            options: vec![
                format!("workdir={}", workdir.display()),
                format!("upperdir={}", upperdir.display()),
                format!("lowerdir={}", lowerdir.display()),
            ],
        })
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
            .or_else(|| (!parent.is_empty()).then_some(parent.as_str()))
            .ok_or_else(|| {
                tonic::Status::invalid_argument("missing chain_id in labels or parent")
            })?;

        let source = match (
            labels.get(CRI_IMAGE_NAME_LABEL).filter(|s| !s.is_empty()),
            labels.get(CRI_LAYER_DIGEST_LABEL).filter(|s| !s.is_empty()),
        ) {
            (Some(image_ref), Some(layer_digest)) => Some(OciLayerSource {
                image_ref: image_ref.clone(),
                layer_digest: layer_digest.clone(),
            }),
            _ => None,
        };

        let lease = self
            .request_chain(chain_id, source)
            .await
            .map_err(|err| tonic::Status::internal(err.to_string()))?
            .ok_or_else(|| tonic::Status::not_found(format!("chain {chain_id} not found")))?;

        // TODO: we can reuse the same dm-linear devices between containers on the same guest
        // rather than blindly creating new ones for each chain that we see.
        let device = DmLinearDevice::create(&lease, &self.pmem_device)
            .map_err(|err| tonic::Status::internal(err.to_string()))?;

        let lowerdir = self.root.join("lower").join(device.name());
        if let Err(err) = device.mount_erofs_dax(&lowerdir) {
            let _ = device.remove();

            return Err(tonic::Status::internal(err.to_string()));
        }

        let mount = self
            .build_overlay_mount(device.name(), &lowerdir)
            .map_err(|err| tonic::Status::internal(err.to_string()))?;

        Ok(vec![mount])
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
    use crate::chain_cache::ChainFetcher;
    use crate::chain_cache::daemon::{HostDaemon, VmControlServer};
    use crate::chain_cache::pmem::{PmemPool, SLAB_SIZE_BYTES};

    struct NoopFetcher;

    impl ChainFetcher for NoopFetcher {
        async fn fetch(&self, _source: &OciLayerSource) -> Result<Option<PathBuf>, Error> {
            Ok(None)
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

        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let server = VmControlServer::bind("vm-1", &sock_file.path, daemon).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let snapshotter = ErofsSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap();

        let miss = snapshotter
            .request_chain("sha256:missing", None)
            .await
            .unwrap();
        assert!(miss.is_none());

        let hit = snapshotter
            .request_chain("sha256:base", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hit.chain_id, "sha256:base");
        assert_eq!(hit.to_dm_table("/dev/pmem0"), "0 8 linear /dev/pmem0 0");

        drop(snapshotter);
        server_task.await.unwrap();
    }

    #[tokio::test]
    async fn builds_overlay_mount_with_upper_work_and_lower_dirs() {
        let pool_file = TempPath::new("ovl-pool.img");
        let sock_file = TempPath::new("ovl-vm.sock");
        let root_dir = TempPath::new("ovl-root");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let server = VmControlServer::bind("vm-1", &sock_file.path, daemon).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let snapshotter = ErofsSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap()
            .with_root(&root_dir.path);

        let lowerdir = root_dir.path.join("lower").join("els-vm-1-1");
        let mount = snapshotter
            .build_overlay_mount("els-vm-1-1", &lowerdir)
            .unwrap();

        let expected_upper = root_dir.path.join("snapshots/els-vm-1-1/upper");
        let expected_work = root_dir.path.join("snapshots/els-vm-1-1/work");
        assert!(expected_upper.is_dir());
        assert!(expected_work.is_dir());
        assert_eq!(mount.r#type, "overlay");
        assert_eq!(mount.source, "overlay");
        assert_eq!(
            mount.options,
            vec![
                format!("workdir={}", expected_work.display()),
                format!("upperdir={}", expected_upper.display()),
                format!("lowerdir={}", lowerdir.display()),
            ]
        );

        let _ = fs::remove_dir_all(&root_dir.path);
        drop(snapshotter);
        server_task.await.unwrap();
    }
}

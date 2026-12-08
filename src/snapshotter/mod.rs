pub mod dm;
pub mod proto;

pub use dm::DmLinearDevice;
pub use proto::{
    ChainLease, ControlPlaneClient, ControlRequest, ControlResponse, LinearSegment, OciLayerSource,
    vsock_host_socket_path,
};

use std::collections::HashMap;
use std::path::{Path, PathBuf};
use std::sync::Mutex as StdMutex;
use std::time::SystemTime;
use std::vec::IntoIter;

use containerd_snapshots::api::types::Mount;
use containerd_snapshots::tonic;
use containerd_snapshots::{Info, Kind, Snapshotter, Usage};
use tokio::sync::Mutex;
use tokio_stream::Iter;

use crate::error::Error;

const DEFAULT_PMEM_DEVICE: &str = "/dev/pmem0";
const DEFAULT_SNAPSHOT_ROOT: &str = "/var/lib/erofs-layer-share";
const SNAPSHOT_REF_LABEL: &str = "containerd.io/snapshot.ref";
const CRI_IMAGE_NAME_LABEL: &str = "containerd.io/snapshot/cri.image-name";
const CRI_LAYER_DIGEST_LABEL: &str = "containerd.io/snapshot/cri.layer-digest";

struct SnapshotRecord {
    name: String,
    parent: String,
    labels: HashMap<String, String>,
    created_at: SystemTime,
    updated_at: SystemTime,
    _lowerdir: PathBuf,
    _lease_id: Option<String>,
    _device: Option<DmLinearDevice>,
}

impl SnapshotRecord {
    /// Constructs a fresh `Info` because `containerd_snapshots::Info` does not implement `Clone`.
    fn to_info(&self) -> Info {
        Info {
            kind: Kind::Committed,
            name: self.name.clone(),
            parent: self.parent.clone(),
            labels: self.labels.clone(),
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

pub struct ErofsSnapshotter {
    client: Mutex<ControlPlaneClient>,
    pmem_device: PathBuf,
    root: PathBuf,
    snapshots: StdMutex<HashMap<String, SnapshotRecord>>,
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
                snapshots: StdMutex::new(HashMap::new()),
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
            snapshots: StdMutex::new(HashMap::new()),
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

    #[allow(dead_code)]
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

    /// Mount a chain's snapshot as a lowerdir. We first create a dm-linear device off the pmem
    /// pools' backing blocks, then mount it as EROFS and dax=always.
    async fn mount_chain_snapshot(
        &self,
        chain_id: &str,
        parent: String,
        labels: HashMap<String, String>,
        source: Option<OciLayerSource>,
    ) -> Result<(), tonic::Status> {
        let lease = self
            .request_chain(chain_id, source)
            .await
            .map_err(|err| tonic::Status::internal(err.to_string()))?
            .ok_or_else(|| tonic::Status::not_found(format!("chain {chain_id} not found")))?;

        let device = DmLinearDevice::create(&lease, &self.pmem_device)
            .map_err(|err| tonic::Status::internal(err.to_string()))?;

        let lowerdir = self.root.join("lower").join(device.name());
        if let Err(err) = device.mount_erofs_dax(&lowerdir) {
            let _ = device.remove();

            return Err(tonic::Status::internal(err.to_string()));
        }

        let now = SystemTime::now();
        self.snapshots.lock().unwrap().insert(
            chain_id.to_owned(),
            SnapshotRecord {
                name: chain_id.to_owned(),
                parent,
                labels,
                created_at: now,
                updated_at: now,
                _lowerdir: lowerdir,
                _lease_id: Some(lease.lease_id),
                _device: Some(device),
            },
        );

        Ok(())
    }
}

#[tonic::async_trait]
impl Snapshotter for ErofsSnapshotter {
    type Error = tonic::Status;
    type InfoStream = Iter<IntoIter<Result<Info, Self::Error>>>;

    async fn stat(&self, key: String) -> Result<Info, Self::Error> {
        let snapshots = self.snapshots.lock().unwrap();
        let record = snapshots
            .get(&key)
            .ok_or_else(|| tonic::Status::not_found(format!("snapshot {key} not found")))?;

        Ok(record.to_info())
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
        let snapshot_ref = labels
            .get(SNAPSHOT_REF_LABEL)
            .map(String::as_str)
            .filter(|id| !id.is_empty());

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

        // Containerd sets containerd.io/snapshot.ref during image pull. Returning AlreadyExists
        // after committing the remote layer tells containerd to skip downloading/unpacking it.
        // https://containerd.io/docs/2.1/remote-snapshotter/#snapshotter-apis-for-querying-remote-snapshots
        if let Some(target_ref) = snapshot_ref {
            let already_committed = self.snapshots.lock().unwrap().contains_key(target_ref);
            if !already_committed {
                self.mount_chain_snapshot(target_ref, parent, labels.clone(), source)
                    .await?;
            }

            return Err(tonic::Status::already_exists(target_ref));
        }

        todo!("container creation prepare")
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
        let infos: Vec<_> = self
            .snapshots
            .lock()
            .unwrap()
            .values()
            .map(|record| Ok(record.to_info()))
            .collect();

        Ok(tokio_stream::iter(infos))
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

    #[tokio::test]
    async fn prepare_returns_already_exists_and_stat_returns_committed_on_pull() {
        let pool_file = TempPath::new("prep-pool.img");
        let sock_file = TempPath::new("prep-vm.sock");
        let root_dir = TempPath::new("prep-root");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let server = VmControlServer::bind("vm-1", &sock_file.path, daemon).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let snapshotter = ErofsSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap()
            .with_root(&root_dir.path);

        let not_found = snapshotter.stat("sha256:missing".into()).await.unwrap_err();
        assert_eq!(not_found.code(), tonic::Code::NotFound);

        let now = SystemTime::now();
        snapshotter.snapshots.lock().unwrap().insert(
            "sha256:base".into(),
            SnapshotRecord {
                name: "sha256:base".into(),
                parent: String::new(),
                labels: HashMap::new(),
                created_at: now,
                updated_at: now,
                _lowerdir: root_dir.path.join("lower/els-vm-1-1"),
                _lease_id: None,
                _device: None,
            },
        );

        let mut pull_labels = HashMap::new();
        pull_labels.insert(SNAPSHOT_REF_LABEL.into(), "sha256:base".into());
        let pull_err = snapshotter
            .prepare("extract-1".into(), String::new(), pull_labels)
            .await
            .unwrap_err();
        assert_eq!(pull_err.code(), tonic::Code::AlreadyExists);

        let info = snapshotter.stat("sha256:base".into()).await.unwrap();
        assert_eq!(info.kind, Kind::Committed);

        let _ = fs::remove_dir_all(&root_dir.path);
        drop(snapshotter);
        server_task.await.unwrap();
    }
}

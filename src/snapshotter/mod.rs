pub mod dm;
pub mod proto;

pub use dm::DmLinearDevice;
pub use proto::{
    AcquireChainLeaseRequest, AcquireChainLeaseResponse, ChainLease, ControlPlaneClient,
    LinearSegment, OciLayerSource, ReleaseChainLeaseRequest, ReleaseChainLeaseResponse,
    vsock_host_socket_path,
};

use std::collections::HashMap;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Mutex as StdMutex;
use std::time::SystemTime;
use std::vec::IntoIter;

use containerd_snapshots::api::types::Mount;
use containerd_snapshots::tonic;
use containerd_snapshots::{Info, Kind, Snapshotter, Usage};
use tokio_stream::Iter;

use crate::error::Error;

const DEFAULT_PMEM_DEVICE: &str = "/dev/pmem0";
const DEFAULT_SNAPSHOT_ROOT: &str = "/var/lib/erofs-layer-share";
const SNAPSHOT_REF_LABEL: &str = "containerd.io/snapshot.ref";
const CRI_IMAGE_REF_LABEL: &str = "containerd.io/snapshot/cri.image-ref";
const CRI_LAYER_DIGEST_LABEL: &str = "containerd.io/snapshot/cri.layer-digest";

#[derive(Clone, Copy, PartialEq, Eq)]
enum SnapshotKind {
    Active,
    Committed,
}

struct SnapshotRecord {
    kind: SnapshotKind,
    name: String,
    parent: String,
    labels: HashMap<String, String>,
    created_at: SystemTime,
    updated_at: SystemTime,
    /// Upperdir and workdir for the snapshot.
    snapshot_dir: Option<PathBuf>,
    lowerdir: Option<PathBuf>,
    mount: Option<Mount>,
    lease_id: Option<String>,
    device: Option<DmLinearDevice>,
}

impl SnapshotRecord {
    /// Constructs a fresh `Info` because `containerd_snapshots::Info` does not implement `Clone`.
    fn to_info(&self) -> Info {
        Info {
            kind: match self.kind {
                SnapshotKind::Active => Kind::Active,
                SnapshotKind::Committed => Kind::Committed,
            },
            name: self.name.clone(),
            parent: self.parent.clone(),
            labels: self.labels.clone(),
            created_at: self.created_at,
            updated_at: self.updated_at,
        }
    }
}

pub struct RegolithSnapshotter {
    client: ControlPlaneClient,
    pmem_device: PathBuf,
    root: PathBuf,
    snapshots: StdMutex<HashMap<String, SnapshotRecord>>,
}

impl RegolithSnapshotter {
    pub async fn connect(vsock_port: u32) -> Result<Self, Error> {
        #[cfg(target_os = "linux")]
        {
            let client = ControlPlaneClient::connect_vsock(vsock_port).await?;

            return Ok(Self {
                client,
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
            client,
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

    pub async fn request_layer(
        &self,
        layer_digest: &str,
        source: Option<OciLayerSource>,
    ) -> Result<Option<ChainLease>, Error> {
        let req = AcquireChainLeaseRequest {
            layer_digest: layer_digest.to_owned(),
            source,
        };

        match self.client.acquire_chain_lease(req).await {
            Ok(resp) => {
                let lease = resp
                    .lease
                    .ok_or_else(|| Error::InvalidLease("missing lease in response".into()))?
                    .into();

                Ok(Some(lease))
            }
            Err(status) if status.code() == tonic::Code::NotFound => Ok(None),
            Err(status) => Err(Error::InvalidChain(status.message().to_owned())),
        }
    }

    /// Create a [`MountInfo`] for a given `key`, with parent `parent`. This walks the snapshot
    /// tree, gathering the lowerdirs from the entire thing, then sticks them together. This also
    /// creates the requisite upperdir and workdir for the mount.
    fn create_mount(&self, key: &str, parent: &str) -> Result<MountInfo, Error> {
        let mut lowerdirs = Vec::new();
        let mut current = parent;

        {
            let snapshots = self.snapshots.lock().unwrap();
            while !current.is_empty() {
                let record = snapshots.get(current).ok_or_else(|| {
                    tonic::Status::not_found(format!("parent snapshot {current} not found"))
                })?;
                lowerdirs.push(record.lowerdir.clone());
                current = record.parent.as_str();
            }
        }

        let dir_name = Self::sanitize_dir_name(&key);
        let snapshot_dir = self.root.join("snapshots").join(dir_name);

        let upperdir = snapshot_dir.join("upper");
        std::fs::create_dir_all(&upperdir)?;

        if lowerdirs.is_empty() {
            // Without a parent, we should just return a bind mount at the container's root.
            // OverlayFS doesn't allow mounting without a lowerdir.
            return Ok(MountInfo {
                mount: Mount {
                    r#type: "bind".into(),
                    source: upperdir.display().to_string(),
                    target: String::new(),
                    options: vec!["rbind".into(), "rw".into()],
                },
                snapshot_dir: Some(snapshot_dir),
                lowerdir: None,
            });
        }

        let workdir = snapshot_dir.join("work");
        std::fs::create_dir_all(&workdir)?;

        let lowerdir = lowerdirs[0].clone();
        let lowerdirs = lowerdirs
            .iter()
            // Creating a new mount and we're guaranteed to have lowerdirs.
            .map(|p| p.as_ref().unwrap().display().to_string())
            .collect::<Vec<_>>();

        Ok(MountInfo {
            mount: Mount {
                r#type: "overlay".into(),
                source: "overlay".into(),
                target: String::new(),
                options: vec![
                    format!("workdir={}", workdir.display()),
                    format!("upperdir={}", upperdir.display()),
                    format!("lowerdir={}", lowerdirs.join(":")),
                ],
            },
            snapshot_dir: Some(snapshot_dir),
            lowerdir,
        })
    }

    /// Mount a chain's snapshot as a lowerdir. We first create a dm-linear device off the pmem
    /// pools' backing blocks, then mount it as EROFS and dax=always.
    async fn mount_chain_snapshot(
        &self,
        snapshot_ref: &str,
        layer_digest: &str,
        parent: &str,
        labels: HashMap<String, String>,
        source: Option<OciLayerSource>,
    ) -> Result<(), tonic::Status> {
        let lease = self
            .request_layer(layer_digest, source)
            .await
            .map_err(|err| tonic::Status::internal(err.to_string()))?
            .ok_or_else(|| {
                tonic::Status::not_found(format!("layer {layer_digest} not found"))
            })?;

        // !!! TODO !!! reuse dm-linear devices rather than creating new ones each time.
        let device = DmLinearDevice::create(&lease, &self.pmem_device)
            .map_err(|err| tonic::Status::internal(err.to_string()))?;

        let lowerdir = self.root.join("lower").join(device.name());
        if let Err(err) = device.mount_erofs_dax(&lowerdir) {
            let _ = device.remove();

            return Err(tonic::Status::internal(err.to_string()));
        }

        let now = SystemTime::now();
        self.snapshots.lock().unwrap().insert(
            snapshot_ref.to_owned(),
            SnapshotRecord {
                kind: SnapshotKind::Committed,
                name: snapshot_ref.to_owned(),
                parent: parent.to_string(),
                labels,
                created_at: now,
                updated_at: now,
                snapshot_dir: None,
                lowerdir: Some(lowerdir),
                mount: None,
                lease_id: Some(lease.lease_id),
                device: Some(device),
            },
        );

        Ok(())
    }

    /// Containerd's metadata wrapper (core/metadata/snapshot.go) sends internal keys
    /// formatted like <namespace>/<id>/<key> (e.g. default/42/sha256:abc...). Sanitize to avoid
    /// breaking overlayfs/creating nested directories.
    fn sanitize_dir_name(key: &str) -> String {
        key.chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                    ch
                } else {
                    '-'
                }
            })
            .collect()
    }
}

#[tonic::async_trait]
impl Snapshotter for RegolithSnapshotter {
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
        Err(tonic::Status::unimplemented("update is not implemented"))
    }

    async fn usage(&self, _key: String) -> Result<Usage, Self::Error> {
        Ok(Usage::default())
    }

    async fn mounts(&self, key: String) -> Result<Vec<Mount>, Self::Error> {
        let snapshots = self.snapshots.lock().unwrap();
        let mount = snapshots
            .get(&key)
            .and_then(|record| record.mount.clone())
            .ok_or_else(|| tonic::Status::not_found(format!("mounts for {key} not found")))?;

        Ok(vec![mount])
    }

    async fn prepare(
        &self,
        key: String,
        parent: String,
        labels: HashMap<String, String>,
    ) -> Result<Vec<Mount>, Self::Error> {
        let snapshot_ref = labels
            .get(SNAPSHOT_REF_LABEL)
            .map(String::as_str)
            .filter(|id| !id.is_empty());

        let layer_digest = labels
            .get(CRI_LAYER_DIGEST_LABEL)
            .map(String::as_str)
            .filter(|s| !s.is_empty());

        let source = match (
            labels.get(CRI_IMAGE_REF_LABEL).filter(|s| !s.is_empty()),
            layer_digest,
        ) {
            (Some(image_ref), Some(layer_digest)) => Some(OciLayerSource {
                image_ref: image_ref.clone(),
                layer_digest: layer_digest.to_owned(),
            }),
            _ => None,
        };

        // !!! TODO !!! multiple concurrent pulls on the same microVM could ask for the same base
        // layer, which could leak devices here. We should coalesce requests here.
        if let Some(target_ref) = snapshot_ref {
            // Containerd sets containerd.io/snapshot.ref during image pull. Returning AlreadyExists
            // after committing the remote layer tells containerd to skip downloading/unpacking it.
            // https://containerd.io/docs/2.1/remote-snapshotter/#snapshotter-apis-for-querying-remote-snapshots
            if self.snapshots.lock().unwrap().contains_key(target_ref) {
                return Err(tonic::Status::already_exists(target_ref));
            }

            // Check if other microVMs on the machine have hit this layer.
            let res = match layer_digest {
                Some(layer_digest) => {
                    self.mount_chain_snapshot(
                        target_ref,
                        layer_digest,
                        &parent,
                        labels.clone(),
                        source,
                    )
                    .await
                }
                None => Err(tonic::Status::not_found(format!(
                    "missing layer digest for {target_ref}"
                ))),
            };

            match res {
                // We acquired a new lease from the host cache.
                Ok(_) => return Err(tonic::Status::already_exists(target_ref)),

                Err(e) if e.code() == tonic::Code::NotFound => {
                    // NotFound means that the host can't cache the image. The guest side
                    // containerd should still start the container, we just won't have the chain in
                    // the host cache.
                    let mount_info = self
                        .create_mount(&key, &parent)
                        .map_err(|e| tonic::Status::internal(e.to_string()))?;

                    let now = SystemTime::now();
                    self.snapshots.lock().unwrap().insert(
                        key.clone(),
                        SnapshotRecord {
                            kind: SnapshotKind::Active,
                            name: key,
                            parent,
                            labels,
                            created_at: now,
                            updated_at: now,
                            snapshot_dir: mount_info.snapshot_dir,
                            lowerdir: mount_info.lowerdir.clone(),
                            mount: Some(mount_info.mount.clone()),
                            lease_id: None,
                            device: None,
                        },
                    );

                    // Local fallback: containerd will pull and unpack the requested image into this mount.
                    return Ok(vec![mount_info.mount]);
                }

                // Propagate other errors down to containerd.
                Err(e) => return Err(e),
            }
        }

        if parent.is_empty() {
            return Err(tonic::Status::invalid_argument("missing parent chain_id"));
        }

        if self.snapshots.lock().unwrap().contains_key(&key) {
            return Err(tonic::Status::already_exists(key));
        }

        let mount_info = self
            .create_mount(&key, &parent)
            .map_err(|_| tonic::Status::internal("cannot create mount"))?;

        let now = SystemTime::now();
        self.snapshots.lock().unwrap().insert(
            key.clone(),
            SnapshotRecord {
                kind: SnapshotKind::Active,
                name: key,
                parent,
                labels,
                created_at: now,
                updated_at: now,
                snapshot_dir: mount_info.snapshot_dir,
                lowerdir: mount_info.lowerdir.clone(),
                mount: Some(mount_info.mount.clone()),
                lease_id: None,
                device: None,
            },
        );

        Ok(vec![mount_info.mount])
    }

    async fn view(
        &self,
        _key: String,
        _parent: String,
        _labels: HashMap<String, String>,
    ) -> Result<Vec<Mount>, Self::Error> {
        Err(tonic::Status::unimplemented("view is not implemented"))
    }

    /// Change an active snapshot into a committed one.
    ///
    /// `key` and `name` represent the same snapshot, but are actually different strings. `key`
    /// (for Active) is a temporary extraction key (`extract-879...`). `name` (for Committed) is
    /// the actual chain ID (`sha256:57ev...`).
    ///
    /// containerd can call this on something like `docker commit`, which translates the
    /// container's active snapshot to a committed one. This can also be called when a local
    /// fallback Prepare() is being committed.
    async fn commit(
        &self,
        name: String,
        key: String,
        labels: HashMap<String, String>,
    ) -> Result<(), Self::Error> {
        let mut snapshots = self.snapshots.lock().unwrap();
        if snapshots.get(&name).is_some() {
            return Err(tonic::Status::already_exists(name));
        }

        let Some(active) = snapshots.get(&key) else {
            return Err(tonic::Status::not_found(key));
        };

        if active.kind != SnapshotKind::Active {
            // The snapshot with the key must be active.
            return Err(tonic::Status::failed_precondition(key));
        }

        let active_snapshot_dir = active
            .snapshot_dir
            .as_ref()
            .expect("active snapshot must have upperdir/workdir");

        // Don't need a workdir anymore - the committed snapshot's lowerdir will be the old
        // active's upperdir. Swallow the deletion because base layers may not have a workdir.
        let _ = fs::remove_dir_all(active_snapshot_dir.join("work"));
        let lowerdir = active_snapshot_dir.join("upper");

        let Some(active) = snapshots.remove(&key) else {
            return Err(tonic::Status::failed_precondition(key));
        };

        let now = SystemTime::now();
        snapshots.insert(
            name.clone(),
            SnapshotRecord {
                kind: SnapshotKind::Committed,
                name,
                parent: active.parent,
                labels,
                created_at: now,
                updated_at: now,
                snapshot_dir: None,
                lowerdir: Some(lowerdir),
                mount: None,
                lease_id: None,
                device: None,
            },
        );

        Ok(())
    }

    async fn remove(&self, key: String) -> Result<(), Self::Error> {
        // Unfortunately, the compiler forces us to put this in a block to ensure that
        // `snapshot`/`snapshots` are not held across the client's await point.
        let lease_id = {
            let mut snapshots = self.snapshots.lock().unwrap();
            for snapshot in snapshots.values() {
                if snapshot.parent == key {
                    return Err(tonic::Status::failed_precondition(
                        "key is parent for existing snapshot",
                    ));
                }
            }

            let Some(snapshot) = snapshots.get_mut(&key) else {
                return Err(tonic::Status::not_found(format!(
                    "snapshot {key} not found"
                )));
            };

            // TODO: we currently hold `snapshots` across all of this blocking I/O. This is to
            // avoid taking the lock again when we remove the key - we only want to remove the key after
            // all deletions have been confirmed. We may want to reacquire the lock after the I/O,
            // depending on perf.
            //
            // This also depends on workload - if microVMs start running multiple containers
            // together, we'll want to fix this, deduplicate dm-linear devices, etc.
            match snapshot.kind {
                SnapshotKind::Active => {
                    // Remove upperdir and workdir.
                    let snapshot_dir = snapshot
                        .snapshot_dir
                        .as_ref()
                        .expect("active snapshot must have upper/workdirs");

                    if let Err(err) = fs::remove_dir_all(snapshot_dir)
                        && err.kind() != std::io::ErrorKind::NotFound
                    {
                        return Err(tonic::Status::internal(err.to_string()));
                    }
                }

                SnapshotKind::Committed => {
                    let lowerdir = snapshot
                        .lowerdir
                        .as_ref()
                        .expect("committed snapshot must have lowerdir");
                    // Local fallback committed snapshots do not have a device.
                    let local_fallback = snapshot.device.is_none();

                    if local_fallback {
                        // Local fallback lowerdirs are in snapshots/<key>/upper after committing,
                        // so we have to remove snapshots/<key> as well.
                        if let Err(e) = fs::remove_dir_all(
                            lowerdir
                                .parent()
                                .expect("lowerdir must be in snapshots root directory"),
                        ) && e.kind() != std::io::ErrorKind::NotFound
                        {
                            return Err(tonic::Status::internal(
                                "cannot remove lowerdir parent for local fallback",
                            ));
                        }
                    } else {
                        // If there's a backing device, we have to unmount that first. If that's
                        // the case, we don't have the whole snapshots/<key>/parent issue to deal
                        // with - the entire rootfs is at snapshots/<key>.
                        #[cfg(target_os = "linux")]
                        {
                            let cstr = CString::new(lowerdir.as_os_str().as_bytes())
                                .map_err(|err| tonic::Status::internal(err.to_string()))?;
                            use std::ffi::CString;
                            use std::os::unix::ffi::OsStrExt;
                            let ret = unsafe { libc::umount2(cstr.as_ptr(), 0) };
                            if ret < 0 {
                                let err = std::io::Error::last_os_error();
                                if !matches!(err.raw_os_error(), Some(libc::EINVAL | libc::ENOENT))
                                {
                                    return Err(tonic::Status::internal(err.to_string()));
                                }
                            }
                        }

                        if let Err(err) = fs::remove_dir(lowerdir)
                            && err.kind() != std::io::ErrorKind::NotFound
                        {
                            return Err(tonic::Status::internal(err.to_string()));
                        }
                    }
                }
            };
            if let Some(device) = snapshot.device.as_ref() {
                device
                    .remove()
                    .map_err(|err| tonic::Status::internal(err.to_string()))?;

                snapshot.device = None;
            }

            snapshot.lease_id.clone()
        };

        if let Some(lease_id) = lease_id {
            self.client
                .release_chain_lease(ReleaseChainLeaseRequest { lease_id })
                .await?;
        }

        // Only remove once the full deletion has completed. containerd's GC cycle retries `remove()`
        // on error.
        self.snapshots
            .lock()
            .unwrap()
            .remove(&key)
            .ok_or_else(|| tonic::Status::not_found(format!("snapshot {key} not found")))?;

        Ok(())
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

struct MountInfo {
    mount: Mount,
    /// Directory for snapshots for this mount. This holds upperdir and workdir.
    snapshot_dir: Option<PathBuf>,
    /// The actual filesystem-based lowerdir of the mount. Base layers may not have one as they'd
    /// be bind mounts.
    lowerdir: Option<PathBuf>,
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
        let server_task = tokio::spawn(async move { server.run().await.unwrap() });

        let snapshotter = RegolithSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap();

        let miss = snapshotter.request_layer("sha256:missing", None).await;
        assert!(miss.is_err());

        let hit = snapshotter
            .request_layer("sha256:base", None)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(hit.layer_digest, "sha256:base");
        assert_eq!(hit.to_dm_table("/dev/pmem0"), "0 8 linear /dev/pmem0 0");

        drop(snapshotter);
        server_task.abort();
    }

    #[tokio::test]
    async fn builds_overlay_mount_with_upper_work_and_lower_dirs() {
        let pool_file = TempPath::new("ovl-pool.img");
        let sock_file = TempPath::new("ovl-vm.sock");
        let root_dir = TempPath::new("ovl-root");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let server = VmControlServer::bind("vm-1", &sock_file.path, daemon).unwrap();
        let server_task = tokio::spawn(async move { server.run().await.unwrap() });

        let snapshotter = RegolithSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap()
            .with_root(&root_dir.path);

        let lowerdir = root_dir.path.join("lower").join("els-vm-1-1");
        let now = SystemTime::now();
        snapshotter.snapshots.lock().unwrap().insert(
            "sha256:parent".into(),
            SnapshotRecord {
                kind: SnapshotKind::Committed,
                name: "sha256:parent".into(),
                parent: String::new(),
                labels: HashMap::new(),
                created_at: now,
                updated_at: now,
                snapshot_dir: None,
                lowerdir: Some(lowerdir.clone()),
                mount: None,
                lease_id: None,
                device: None,
            },
        );

        let mount_info = snapshotter
            .create_mount("els-vm-1-1", "sha256:parent")
            .unwrap();

        let expected_snap_dir = root_dir.path.join("snapshots/els-vm-1-1");
        let expected_upper = expected_snap_dir.join("upper");
        let expected_work = expected_snap_dir.join("work");
        assert!(expected_upper.is_dir());
        assert!(expected_work.is_dir());
        assert_eq!(mount_info.snapshot_dir, Some(expected_snap_dir));
        assert_eq!(mount_info.lowerdir.as_ref(), Some(&lowerdir));
        assert_eq!(mount_info.mount.r#type, "overlay");
        assert_eq!(mount_info.mount.source, "overlay");
        assert_eq!(
            mount_info.mount.options,
            vec![
                format!("workdir={}", expected_work.display()),
                format!("upperdir={}", expected_upper.display()),
                format!("lowerdir={}", lowerdir.display()),
            ]
        );

        let _ = fs::remove_dir_all(&root_dir.path);
        drop(snapshotter);
        server_task.abort();
    }

    #[tokio::test]
    async fn prepare_returns_already_exists_and_stat_returns_committed_on_pull() {
        let pool_file = TempPath::new("prep-pool.img");
        let sock_file = TempPath::new("prep-vm.sock");
        let root_dir = TempPath::new("prep-root");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let server = VmControlServer::bind("vm-1", &sock_file.path, daemon).unwrap();
        let server_task = tokio::spawn(async move { server.run().await.unwrap() });

        let snapshotter = RegolithSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap()
            .with_root(&root_dir.path);

        let not_found = snapshotter.stat("sha256:missing".into()).await.unwrap_err();
        assert_eq!(not_found.code(), tonic::Code::NotFound);

        let now = SystemTime::now();
        snapshotter.snapshots.lock().unwrap().insert(
            "sha256:base".into(),
            SnapshotRecord {
                kind: SnapshotKind::Committed,
                name: "sha256:base".into(),
                parent: String::new(),
                labels: HashMap::new(),
                created_at: now,
                updated_at: now,
                snapshot_dir: None,
                lowerdir: Some(root_dir.path.join("lower/els-vm-1-1")),
                mount: None,
                lease_id: None,
                device: None,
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
        server_task.abort();
    }

    #[tokio::test]
    async fn prepare_creates_active_overlay_snapshot_over_parent_chain() {
        let pool_file = TempPath::new("ct-pool.img");
        let sock_file = TempPath::new("ct-vm.sock");
        let root_dir = TempPath::new("ct-root");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let server = VmControlServer::bind("vm-1", &sock_file.path, daemon).unwrap();
        let server_task = tokio::spawn(async move { server.run().await.unwrap() });

        let snapshotter = RegolithSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap()
            .with_root(&root_dir.path);

        let base_lower = root_dir.path.join("lower/els-base");
        let top_lower = root_dir.path.join("lower/els-top");
        let now = SystemTime::now();
        {
            let mut map = snapshotter.snapshots.lock().unwrap();
            map.insert(
                "sha256:base".into(),
                SnapshotRecord {
                    kind: SnapshotKind::Committed,
                    name: "sha256:base".into(),
                    parent: String::new(),
                    labels: HashMap::new(),
                    created_at: now,
                    updated_at: now,
                    snapshot_dir: None,
                    lowerdir: Some(base_lower.clone()),
                    mount: None,
                    lease_id: None,
                    device: None,
                },
            );
            map.insert(
                "sha256:top".into(),
                SnapshotRecord {
                    kind: SnapshotKind::Committed,
                    name: "sha256:top".into(),
                    parent: "sha256:base".into(),
                    labels: HashMap::new(),
                    created_at: now,
                    updated_at: now,
                    snapshot_dir: None,
                    lowerdir: Some(top_lower.clone()),
                    mount: None,
                    lease_id: None,
                    device: None,
                },
            );
        }

        let mounts = snapshotter
            .prepare("container-1".into(), "sha256:top".into(), HashMap::new())
            .await
            .unwrap();
        assert_eq!(mounts.len(), 1);
        assert_eq!(mounts[0].r#type, "overlay");
        assert!(mounts[0].options.contains(&format!(
            "lowerdir={}:{}",
            top_lower.display(),
            base_lower.display()
        )));

        assert_eq!(
            snapshotter.mounts("container-1".into()).await.unwrap(),
            mounts
        );

        let info = snapshotter.stat("container-1".into()).await.unwrap();
        assert_eq!(info.kind, Kind::Active);
        assert_eq!(info.parent, "sha256:top");

        let dup = snapshotter
            .prepare("container-1".into(), "sha256:top".into(), HashMap::new())
            .await
            .unwrap_err();
        assert_eq!(dup.code(), tonic::Code::AlreadyExists);

        let _ = fs::remove_dir_all(&root_dir.path);
        drop(snapshotter);
        server_task.abort();
    }
}

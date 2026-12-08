pub mod fetcher;
pub mod server;

pub use fetcher::{ChainFetcher, OciFetcher};
pub use server::VmControlServer;

use std::sync::Arc;

use super::pmem::PmemPool;
use crate::snapshotter::{ControlRequest, ControlResponse};

pub struct HostDaemon<F> {
    /// Backing shmem pool which stores the EROFS images.
    pool: Arc<PmemPool>,
    /// Fetches images that aren't already in the shmem pool.
    fetcher: F,
}

impl<F> HostDaemon<F> {
    pub fn new(pool: Arc<PmemPool>, fetcher: F) -> Self {
        Self { pool, fetcher }
    }

    pub fn pool(&self) -> &Arc<PmemPool> {
        &self.pool
    }

    pub fn release_vm(&self, vm_id: &str) -> usize {
        self.pool.release_vm_leases(vm_id)
    }
}

impl<F: ChainFetcher> HostDaemon<F> {
    pub async fn handle(&self, vm_id: &str, request: ControlRequest) -> ControlResponse {
        match request {
            ControlRequest::AcquireChainLease { chain_id, source } => {
                if let Some(lease) = self.pool.acquire_lease(vm_id, &chain_id) {
                    return ControlResponse::Acquired(lease);
                }

                let Some(source) = source else {
                    return ControlResponse::NotFound { chain_id };
                };

                let erofs_path = match self.fetcher.fetch(&source).await {
                    Ok(Some(path)) => path,
                    Ok(None) => return ControlResponse::NotFound { chain_id },
                    Err(err) => {
                        return ControlResponse::Error {
                            message: err.to_string(),
                        };
                    }
                };

                if let Err(err) = self.pool.insert_chain_file(&chain_id, &erofs_path) {
                    return ControlResponse::Error {
                        message: err.to_string(),
                    };
                }

                match self.pool.acquire_lease(vm_id, &chain_id) {
                    Some(lease) => ControlResponse::Acquired(lease),
                    None => ControlResponse::NotFound { chain_id },
                }
            }

            ControlRequest::ReleaseChainLease { lease_id } => {
                match self.pool.release_lease(vm_id, &lease_id) {
                    Ok(()) => ControlResponse::Released,
                    Err(err) => ControlResponse::Error {
                        message: err.to_string(),
                    },
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicUsize, Ordering};
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::super::pmem::SLAB_SIZE_BYTES;
    use super::*;
    use crate::error::Error;
    use crate::snapshotter::{ErofsSnapshotter, OciLayerSource};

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
                "/tmp/els-daemon-{label}-{}-{nanos}",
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

    struct MapFetcher {
        files: HashMap<String, PathBuf>,
        fetch_count: AtomicUsize,
    }

    impl ChainFetcher for MapFetcher {
        async fn fetch(&self, source: &OciLayerSource) -> Result<Option<PathBuf>, Error> {
            self.fetch_count.fetch_add(1, Ordering::SeqCst);

            Ok(self.files.get(&source.layer_digest).cloned())
        }
    }

    #[tokio::test]
    async fn cold_cache_fetches_inserts_and_serves_subsequent_hits_from_pool() {
        let pool_file = TempPath::new("pool.img");
        let sock_file = TempPath::new("vm.sock");
        let erofs_file = TempPath::new("layer.erofs");
        fs::write(&erofs_file.path, vec![0xABu8; 4096]).unwrap();

        let mut files = HashMap::new();
        files.insert("sha256:cold-digest".to_owned(), erofs_file.path.clone());

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = Arc::new(HostDaemon::new(
            Arc::clone(&pool),
            MapFetcher {
                files,
                fetch_count: AtomicUsize::new(0),
            },
        ));

        let server = VmControlServer::bind("vm-1", &sock_file.path, Arc::clone(&daemon)).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let snapshotter = ErofsSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap();

        let source = OciLayerSource {
            image_ref: "docker.io/library/ubuntu:24.04".into(),
            layer_digest: "sha256:cold-digest".into(),
        };

        let first = snapshotter
            .request_chain("sha256:cold-base", Some(source.clone()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.chain_id, "sha256:cold-base");
        assert_eq!(first.to_dm_table("/dev/pmem0"), "0 8 linear /dev/pmem0 0");
        assert_eq!(daemon.fetcher.fetch_count.load(Ordering::SeqCst), 1);

        let second = snapshotter
            .request_chain("sha256:cold-base", Some(source))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.segments, first.segments);
        assert_eq!(daemon.fetcher.fetch_count.load(Ordering::SeqCst), 1);

        let miss = snapshotter
            .request_chain(
                "sha256:unknown",
                Some(OciLayerSource {
                    image_ref: "docker.io/library/ubuntu:24.04".into(),
                    layer_digest: "sha256:missing-digest".into(),
                }),
            )
            .await
            .unwrap();
        assert!(miss.is_none());
        assert_eq!(daemon.fetcher.fetch_count.load(Ordering::SeqCst), 2);

        drop(snapshotter);
        server_task.await.unwrap();
    }
}

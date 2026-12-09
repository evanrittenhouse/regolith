pub mod cache;
pub mod fetcher;
pub mod server;
pub mod settings;

pub use cache::{CachePolicy, LruCache, SecondTouchLru};
pub use fetcher::{ChainFetcher, OciFetcher};
pub use server::VmControlServer;
pub use settings::{DaemonSettings, MkfsErofsImageMethod};

use std::sync::Arc;

use super::pmem::PmemPool;
use crate::error::Error;
use crate::snapshotter::{ControlRequest, ControlResponse};

pub struct HostDaemon<F, C = SecondTouchLru> {
    /// Backing shmem pool which stores the EROFS images.
    pool: Arc<PmemPool>,
    /// Fetches images that aren't already in the shmem pool.
    fetcher: F,
    cache: C,
}

impl<F> HostDaemon<F, SecondTouchLru> {
    pub fn new(pool: Arc<PmemPool>, fetcher: F) -> Self {
        Self::with_cache_policy(pool, fetcher, SecondTouchLru::default())
    }
}

impl<F, C> HostDaemon<F, C> {
    pub fn with_cache_policy(pool: Arc<PmemPool>, fetcher: F, cache: C) -> Self {
        Self {
            pool,
            fetcher,
            cache,
        }
    }

    pub fn pool(&self) -> &Arc<PmemPool> {
        &self.pool
    }

    pub fn release_vm(&self, vm_id: &str) -> usize {
        self.pool.release_vm_leases(vm_id)
    }
}

impl<F: ChainFetcher, C: CachePolicy> HostDaemon<F, C> {
    pub async fn handle(&self, vm_id: &str, request: ControlRequest) -> ControlResponse {
        match request {
            ControlRequest::AcquireChainLease { chain_id, source } => {
                if let Some(lease) = self.pool.acquire_lease(vm_id, &chain_id) {
                    self.cache.record_access(&chain_id);

                    return ControlResponse::Acquired(lease);
                }

                let Some(source) = source else {
                    return ControlResponse::NotFound { chain_id };
                };

                if !self.cache.should_admit(
                    &chain_id,
                    self.pool.free_slab_count(),
                    self.pool.total_slab_count(),
                ) {
                    return ControlResponse::NotFound { chain_id };
                }

                let erofs_path = match self.fetcher.fetch(&source).await {
                    Ok(Some(path)) => path,
                    Ok(None) => return ControlResponse::NotFound { chain_id },
                    Err(err) => {
                        return ControlResponse::Error {
                            message: err.to_string(),
                        };
                    }
                };

                if let Err(err) = self.insert_with_eviction(&chain_id, &erofs_path) {
                    if matches!(err, Error::PoolExhausted { .. }) {
                        return ControlResponse::NotFound { chain_id };
                    }

                    return ControlResponse::Error {
                        message: err.to_string(),
                    };
                }

                self.cache.record_access(&chain_id);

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

    fn insert_with_eviction(
        &self,
        chain_id: &str,
        erofs_path: &std::path::Path,
    ) -> Result<(), Error> {
        match self.pool.insert_chain_file(chain_id, erofs_path) {
            Ok(_) => Ok(()),

            Err(Error::PoolExhausted { needed_slabs, .. }) => {
                let deficit = needed_slabs.saturating_sub(self.pool.free_slab_count());
                let unleased = self.pool.unleased_chains();
                let victims = self.cache.select_evictions(deficit, &unleased);

                if victims.is_empty() {
                    return Err(Error::PoolExhausted {
                        needed_slabs,
                        available_slabs: self.pool.free_slab_count(),
                    });
                }

                for victim in &victims {
                    if self.pool.remove_chain(victim).unwrap_or(false) {
                        self.cache.record_evict(victim);
                    }
                }

                self.pool.insert_chain_file(chain_id, erofs_path)?;

                Ok(())
            }
            Err(err) => Err(err),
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

    #[tokio::test]
    async fn enforces_second_touch_below_watermark_and_evicts_unleased_lru() {
        let pool_file = TempPath::new("lru-pool.img");
        let erofs_a = TempPath::new("a.erofs");
        let erofs_b = TempPath::new("b.erofs");
        let erofs_c = TempPath::new("c.erofs");
        fs::write(&erofs_a.path, vec![1u8; SLAB_SIZE_BYTES as usize]).unwrap();
        fs::write(&erofs_b.path, vec![2u8; SLAB_SIZE_BYTES as usize]).unwrap();
        fs::write(&erofs_c.path, vec![3u8; SLAB_SIZE_BYTES as usize]).unwrap();

        let mut files = HashMap::new();
        files.insert("d-a".to_owned(), erofs_a.path.clone());
        files.insert("d-b".to_owned(), erofs_b.path.clone());
        files.insert("d-c".to_owned(), erofs_c.path.clone());

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = HostDaemon::with_cache_policy(
            Arc::clone(&pool),
            MapFetcher {
                files,
                fetch_count: AtomicUsize::new(0),
            },
            SecondTouchLru::new(0.5),
        );

        let src = |digest: &str| {
            Some(OciLayerSource {
                image_ref: "docker.io/library/ubuntu:24.04".into(),
                layer_digest: digest.into(),
            })
        };

        // Pool is 100% free (>= 50% watermark): both A and B admit on first touch.
        let lease_a = match daemon
            .handle(
                "vm-1",
                ControlRequest::AcquireChainLease {
                    chain_id: "c-a".into(),
                    source: src("d-a"),
                },
            )
            .await
        {
            ControlResponse::Acquired(lease) => lease,
            other => panic!("expected Acquired for c-a, got {other:?}"),
        };

        let _lease_b = match daemon
            .handle(
                "vm-1",
                ControlRequest::AcquireChainLease {
                    chain_id: "c-b".into(),
                    source: src("d-b"),
                },
            )
            .await
        {
            ControlResponse::Acquired(lease) => lease,
            other => panic!("expected Acquired for c-b, got {other:?}"),
        };

        // Release A so A is unleased (and oldest), while B remains leased.
        assert_eq!(
            daemon
                .handle(
                    "vm-1",
                    ControlRequest::ReleaseChainLease {
                        lease_id: lease_a.lease_id,
                    },
                )
                .await,
            ControlResponse::Released
        );

        // Pool is 0% free (< 50% watermark): first request for C is rejected (guest falls back).
        assert_eq!(
            daemon
                .handle(
                    "vm-2",
                    ControlRequest::AcquireChainLease {
                        chain_id: "c-c".into(),
                        source: src("d-c"),
                    },
                )
                .await,
            ControlResponse::NotFound {
                chain_id: "c-c".into()
            }
        );

        // Second request for C admits it by evicting unleased LRU chain A (leaving leased B intact).
        let lease_c = match daemon
            .handle(
                "vm-2",
                ControlRequest::AcquireChainLease {
                    chain_id: "c-c".into(),
                    source: src("d-c"),
                },
            )
            .await
        {
            ControlResponse::Acquired(lease) => lease,
            other => panic!("expected Acquired for c-c on 2nd touch, got {other:?}"),
        };
        assert_eq!(lease_c.chain_id, "c-c");
        assert!(pool.acquire_lease("vm-3", "c-a").is_none());
        assert!(pool.acquire_lease("vm-3", "c-b").is_some());
    }

    #[tokio::test]
    async fn returns_not_found_when_pool_is_full_of_leased_chains() {
        let pool_file = TempPath::new("pinned-pool.img");
        let erofs_a = TempPath::new("pinned-a.erofs");
        let erofs_b = TempPath::new("pinned-b.erofs");
        fs::write(&erofs_a.path, vec![1u8; SLAB_SIZE_BYTES as usize]).unwrap();
        fs::write(&erofs_b.path, vec![2u8; SLAB_SIZE_BYTES as usize]).unwrap();

        let mut files = HashMap::new();
        files.insert("d-a".to_owned(), erofs_a.path.clone());
        files.insert("d-b".to_owned(), erofs_b.path.clone());

        let pool = Arc::new(PmemPool::create(&pool_file.path, SLAB_SIZE_BYTES).unwrap());
        let daemon = HostDaemon::with_cache_policy(
            Arc::clone(&pool),
            MapFetcher {
                files,
                fetch_count: AtomicUsize::new(0),
            },
            SecondTouchLru::new(0.0),
        );

        let src = |digest: &str| {
            Some(OciLayerSource {
                image_ref: "docker.io/library/ubuntu:24.04".into(),
                layer_digest: digest.into(),
            })
        };

        assert!(matches!(
            daemon
                .handle(
                    "vm-1",
                    ControlRequest::AcquireChainLease {
                        chain_id: "c-a".into(),
                        source: src("d-a"),
                    },
                )
                .await,
            ControlResponse::Acquired(_)
        ));

        // Pool is full and c-a is actively leased: c-b must fall back without evicting c-a.
        assert_eq!(
            daemon
                .handle(
                    "vm-2",
                    ControlRequest::AcquireChainLease {
                        chain_id: "c-b".into(),
                        source: src("d-b"),
                    },
                )
                .await,
            ControlResponse::NotFound {
                chain_id: "c-b".into()
            }
        );
        assert!(pool.acquire_lease("vm-3", "c-a").is_some());
    }

    #[tokio::test]
    async fn cache_hit_refreshes_lru_and_multi_slab_insert_evicts_multiple_victims() {
        let pool_file = TempPath::new("multi-evict.img");
        let erofs_a = TempPath::new("multi-a.erofs");
        let erofs_b = TempPath::new("multi-b.erofs");
        let erofs_c = TempPath::new("multi-c.erofs");
        let erofs_big = TempPath::new("multi-big.erofs");
        fs::write(&erofs_a.path, vec![1u8; SLAB_SIZE_BYTES as usize]).unwrap();
        fs::write(&erofs_b.path, vec![2u8; SLAB_SIZE_BYTES as usize]).unwrap();
        fs::write(&erofs_c.path, vec![3u8; SLAB_SIZE_BYTES as usize]).unwrap();
        fs::write(&erofs_big.path, vec![4u8; (2 * SLAB_SIZE_BYTES) as usize]).unwrap();

        let mut files = HashMap::new();
        files.insert("d-a".to_owned(), erofs_a.path.clone());
        files.insert("d-b".to_owned(), erofs_b.path.clone());
        files.insert("d-c".to_owned(), erofs_c.path.clone());
        files.insert("d-big".to_owned(), erofs_big.path.clone());

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = HostDaemon::with_cache_policy(
            Arc::clone(&pool),
            MapFetcher {
                files,
                fetch_count: AtomicUsize::new(0),
            },
            SecondTouchLru::new(0.0),
        );

        let src = |digest: &str| {
            Some(OciLayerSource {
                image_ref: "docker.io/library/ubuntu:24.04".into(),
                layer_digest: digest.into(),
            })
        };

        let lease_a = match daemon
            .handle(
                "vm-1",
                ControlRequest::AcquireChainLease {
                    chain_id: "c-a".into(),
                    source: src("d-a"),
                },
            )
            .await
        {
            ControlResponse::Acquired(l) => l,
            other => panic!("expected Acquired, got {other:?}"),
        };
        let lease_b = match daemon
            .handle(
                "vm-1",
                ControlRequest::AcquireChainLease {
                    chain_id: "c-b".into(),
                    source: src("d-b"),
                },
            )
            .await
        {
            ControlResponse::Acquired(l) => l,
            other => panic!("expected Acquired, got {other:?}"),
        };

        // Hit c-a again so c-b becomes the LRU victim, then release all leases.
        let lease_a2 = match daemon
            .handle(
                "vm-2",
                ControlRequest::AcquireChainLease {
                    chain_id: "c-a".into(),
                    source: src("d-a"),
                },
            )
            .await
        {
            ControlResponse::Acquired(l) => l,
            other => panic!("expected Acquired, got {other:?}"),
        };
        assert_eq!(daemon.release_vm("vm-1"), 2);
        assert_eq!(daemon.release_vm("vm-2"), 1);
        let _ = (lease_a, lease_b, lease_a2);

        // Inserting c-c must evict c-b (LRU) while keeping c-a.
        assert!(matches!(
            daemon
                .handle(
                    "vm-3",
                    ControlRequest::AcquireChainLease {
                        chain_id: "c-c".into(),
                        source: src("d-c"),
                    },
                )
                .await,
            ControlResponse::Acquired(_)
        ));
        assert!(pool.acquire_lease("vm-check", "c-b").is_none());
        assert!(pool.acquire_lease("vm-check", "c-a").is_some());
        assert_eq!(daemon.release_vm("vm-3"), 1);
        assert_eq!(daemon.release_vm("vm-check"), 1);

        // Inserting a 2-slab chain evicts both c-a and c-c.
        assert!(matches!(
            daemon
                .handle(
                    "vm-4",
                    ControlRequest::AcquireChainLease {
                        chain_id: "c-big".into(),
                        source: src("d-big"),
                    },
                )
                .await,
            ControlResponse::Acquired(_)
        ));
        assert_eq!(pool.free_slab_count(), 0);
        assert!(pool.acquire_lease("vm-check", "c-a").is_none());
        assert!(pool.acquire_lease("vm-check", "c-c").is_none());
    }
}

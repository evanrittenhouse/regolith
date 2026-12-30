pub mod admin;
pub mod cache;
pub mod fetcher;
pub mod gossip;
pub mod peer;
pub mod server;
pub mod settings;

pub use admin::{
    Admin, AdminClient, AdminService, AttachVmRequest, AttachVmResponse, ReleaseVmRequest,
    ReleaseVmResponse, VmType,
};
pub use cache::{CachePolicy, LruCache, SecondTouchLru};
pub use fetcher::{ChainFetcher, FetchedLayer, UpstreamFetcher};
pub use gossip::{PeerGossip, PeerNode};
pub use peer::{GrpcPeerServer, GrpcPeerTransport, PeerFetcher, PeerTransport};
pub use server::VmControlServer;
pub use settings::{DaemonSettings, GossipSettings, MkfsErofsImageMethod, PeerTransportMethod};

use std::sync::Arc;

use foundations::telemetry::log;
use foundations::telemetry::metrics::{Counter, metrics};
use tonic::Status;

use super::pmem::PmemPool;
use crate::error::Error;
use crate::snapshotter::{
    AcquireChainLeaseRequest, AcquireChainLeaseResponse, ReleaseChainLeaseRequest,
    ReleaseChainLeaseResponse,
};

#[metrics]
pub mod cache_metrics {
    /// Total number of chain lease requests served directly from the host `pmem` cache.
    pub fn cache_hits_total() -> Counter;

    /// Total number of chain lease requests that missed the host `pmem` cache.
    pub fn cache_misses_total() -> Counter;

    /// Total number of chains evicted from the host `pmem` cache.
    pub fn cache_evictions_total() -> Counter;
}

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
    pub async fn acquire_chain_lease(
        &self,
        vm_id: &str,
        request: AcquireChainLeaseRequest,
    ) -> Result<AcquireChainLeaseResponse, Status> {
        let AcquireChainLeaseRequest {
            layer_digest,
            source,
        } = request;

        if layer_digest.is_empty() {
            return Err(Status::invalid_argument("layer_digest must not be empty"));
        }

        if let Some(lease) = self.pool.acquire_lease(vm_id, &layer_digest) {
            cache_metrics::cache_hits_total().inc();
            self.cache.record_access(&layer_digest);
            log::debug!(
                "acquired layer lease from cache";
                "vm_id" => vm_id,
                "layer_digest" => &layer_digest,
                "lease_id" => &lease.lease_id,
                "size_bytes" => lease.size_bytes,
            );

            return Ok(AcquireChainLeaseResponse {
                lease: Some(lease.into()),
            });
        }

        cache_metrics::cache_misses_total().inc();

        let Some(source) = source else {
            log::debug!(
                "rejected layer lease acquisition: missing source";
                "vm_id" => vm_id,
                "layer_digest" => &layer_digest,
            );

            return Err(Status::invalid_argument(
                "layer digest is not found and no source provided",
            ));
        };

        if !self.cache.should_admit(
            &layer_digest,
            self.pool.free_slab_count(),
            self.pool.total_slab_count(),
        ) {
            log::debug!(
                "rejected layer lease acquisition: not admitted by cache policy";
                "vm_id" => vm_id,
                "layer_digest" => &layer_digest,
            );

            return Err(Status::not_found(layer_digest));
        }

        let fetched = match self.fetcher.fetch(&source).await {
            Ok(Some(fetched)) => fetched,
            Ok(None) => {
                log::debug!(
                    "layer lease acquisition miss: layer not found";
                    "vm_id" => vm_id,
                    "layer_digest" => &layer_digest,
                );

                return Err(Status::not_found(layer_digest));
            }
            Err(Error::PoolExhausted { .. }) => {
                log::debug!(
                    "rejected layer lease acquisition: pool exhausted";
                    "vm_id" => vm_id,
                    "layer_digest" => &layer_digest,
                );

                return Err(Status::not_found(layer_digest));
            }
            Err(err) => return Err(Status::internal(err.to_string())),
        };

        if let FetchedLayer::File(erofs_path) = fetched {
            let insert_result = self.insert_with_eviction(&layer_digest, &erofs_path);
            let _ = std::fs::remove_file(&erofs_path);

            if let Err(err) = insert_result {
                if matches!(err, Error::PoolExhausted { .. }) {
                    log::debug!(
                        "rejected layer lease acquisition: pool exhausted";
                        "vm_id" => vm_id,
                        "layer_digest" => &layer_digest,
                    );

                    return Err(Status::not_found(layer_digest));
                }

                return Err(Status::internal(err.to_string()));
            }
        }

        self.cache.record_access(&layer_digest);

        match self.pool.acquire_lease(vm_id, &layer_digest) {
            Some(lease) => {
                log::debug!(
                    "acquired layer lease after fetch";
                    "vm_id" => vm_id,
                    "layer_digest" => &layer_digest,
                    "lease_id" => &lease.lease_id,
                    "size_bytes" => lease.size_bytes,
                );

                Ok(AcquireChainLeaseResponse {
                    lease: Some(lease.into()),
                })
            }
            None => Err(Status::not_found(layer_digest)),
        }
    }

    pub async fn release_chain_lease(
        &self,
        vm_id: &str,
        request: ReleaseChainLeaseRequest,
    ) -> Result<ReleaseChainLeaseResponse, Status> {
        self.pool
            .release_lease(vm_id, &request.lease_id)
            .map_err(|err| Status::internal(err.to_string()))?;

        log::debug!(
            "released chain lease";
            "vm_id" => vm_id,
            "lease_id" => &request.lease_id,
        );

        Ok(ReleaseChainLeaseResponse {})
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
                        cache_metrics::cache_evictions_total().inc();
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
    use crate::snapshotter::{OciLayerSource, RegolithSnapshotter};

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
        fn latency_hist(&self) -> foundations::telemetry::metrics::TimeHistogram {
            foundations::telemetry::metrics::TimeHistogram::new(std::iter::empty())
        }

        async fn fetch(&self, source: &OciLayerSource) -> Result<Option<FetchedLayer>, Error> {
            self.fetch_count.fetch_add(1, Ordering::SeqCst);

            Ok(self
                .files
                .get(&source.layer_digest)
                .cloned()
                .map(FetchedLayer::File))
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
        let server_task = tokio::spawn(async move { server.run().await.unwrap() });

        let snapshotter = RegolithSnapshotter::connect_unix(&sock_file.path)
            .await
            .unwrap();

        let source = OciLayerSource {
            image_ref: "docker.io/library/ubuntu:24.04".into(),
            layer_digest: "sha256:cold-digest".into(),
        };

        let first = snapshotter
            .request_layer("sha256:cold-digest", Some(source.clone()))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(first.layer_digest, "sha256:cold-digest");
        assert_eq!(first.to_dm_table("/dev/pmem0"), "0 8 linear /dev/pmem0 0");
        assert_eq!(daemon.fetcher.fetch_count.load(Ordering::SeqCst), 1);

        let second = snapshotter
            .request_layer("sha256:cold-digest", Some(source))
            .await
            .unwrap()
            .unwrap();
        assert_eq!(second.segments, first.segments);
        assert_eq!(daemon.fetcher.fetch_count.load(Ordering::SeqCst), 1);

        let miss = snapshotter
            .request_layer(
                "sha256:missing-digest",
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
        server_task.abort();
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
        let lease_a = daemon
            .acquire_chain_lease(
                "vm-1",
                AcquireChainLeaseRequest {
                    layer_digest: "d-a".into(),
                    source: src("d-a"),
                },
            )
            .await
            .unwrap()
            .lease
            .unwrap();

        let _lease_b = daemon
            .acquire_chain_lease(
                "vm-1",
                AcquireChainLeaseRequest {
                    layer_digest: "d-b".into(),
                    source: src("d-b"),
                },
            )
            .await
            .unwrap()
            .lease
            .unwrap();

        // Release A so A is unleased (and oldest), while B remains leased.
        daemon
            .release_chain_lease(
                "vm-1",
                ReleaseChainLeaseRequest {
                    lease_id: lease_a.lease_id,
                },
            )
            .await
            .unwrap();

        // Pool is 0% free (< 50% watermark): first request for C is rejected (guest falls back).
        let rejected = daemon
            .acquire_chain_lease(
                "vm-2",
                AcquireChainLeaseRequest {
                    layer_digest: "d-c".into(),
                    source: src("d-c"),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(rejected.code(), tonic::Code::NotFound);

        // Second request for C admits it by evicting unleased LRU layer A (leaving leased B intact).
        let lease_c = daemon
            .acquire_chain_lease(
                "vm-2",
                AcquireChainLeaseRequest {
                    layer_digest: "d-c".into(),
                    source: src("d-c"),
                },
            )
            .await
            .unwrap()
            .lease
            .unwrap();
        assert_eq!(lease_c.layer_digest, "d-c");
        assert!(pool.acquire_lease("vm-3", "d-a").is_none());
        assert!(pool.acquire_lease("vm-3", "d-b").is_some());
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

        daemon
            .acquire_chain_lease(
                "vm-1",
                AcquireChainLeaseRequest {
                    layer_digest: "d-a".into(),
                    source: src("d-a"),
                },
            )
            .await
            .unwrap();

        // Pool is full and d-a is actively leased: d-b must fall back without evicting d-a.
        let rejected = daemon
            .acquire_chain_lease(
                "vm-2",
                AcquireChainLeaseRequest {
                    layer_digest: "d-b".into(),
                    source: src("d-b"),
                },
            )
            .await
            .unwrap_err();
        assert_eq!(rejected.code(), tonic::Code::NotFound);
        assert!(pool.acquire_lease("vm-3", "d-a").is_some());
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

        let lease_a = daemon
            .acquire_chain_lease(
                "vm-1",
                AcquireChainLeaseRequest {
                    layer_digest: "d-a".into(),
                    source: src("d-a"),
                },
            )
            .await
            .unwrap();
        let lease_b = daemon
            .acquire_chain_lease(
                "vm-1",
                AcquireChainLeaseRequest {
                    layer_digest: "d-b".into(),
                    source: src("d-b"),
                },
            )
            .await
            .unwrap();

        // Hit d-a again so d-b becomes the LRU victim, then release all leases.
        let lease_a2 = daemon
            .acquire_chain_lease(
                "vm-2",
                AcquireChainLeaseRequest {
                    layer_digest: "d-a".into(),
                    source: src("d-a"),
                },
            )
            .await
            .unwrap();
        assert_eq!(daemon.release_vm("vm-1"), 2);
        assert_eq!(daemon.release_vm("vm-2"), 1);
        let _ = (lease_a, lease_b, lease_a2);

        // Inserting d-c must evict d-b (LRU) while keeping d-a.
        daemon
            .acquire_chain_lease(
                "vm-3",
                AcquireChainLeaseRequest {
                    layer_digest: "d-c".into(),
                    source: src("d-c"),
                },
            )
            .await
            .unwrap();
        assert!(pool.acquire_lease("vm-check", "d-b").is_none());
        assert!(pool.acquire_lease("vm-check", "d-a").is_some());
        assert_eq!(daemon.release_vm("vm-3"), 1);
        assert_eq!(daemon.release_vm("vm-check"), 1);

        // Inserting a 2-slab layer evicts both d-a and d-c.
        daemon
            .acquire_chain_lease(
                "vm-4",
                AcquireChainLeaseRequest {
                    layer_digest: "d-big".into(),
                    source: src("d-big"),
                },
            )
            .await
            .unwrap();
        assert_eq!(pool.free_slab_count(), 0);
        assert!(pool.acquire_lease("vm-check", "d-a").is_none());
        assert!(pool.acquire_lease("vm-check", "d-c").is_none());
    }
}

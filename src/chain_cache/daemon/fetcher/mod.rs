pub mod peer;
pub mod upstream;

pub use peer::{GrpcPeerTransport, PeerFetcher, PeerTransport};
pub use upstream::UpstreamFetcher;

use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::future::Future;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use foundations::telemetry::metrics::{Counter, HistogramBuilder, TimeHistogram, metrics};
use tokio::sync::broadcast;

use crate::error::Error;
use crate::snapshotter::proto::OciLayerSource;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum FetchedLayer {
    /// Layer was written to a scratch `.erofs` file that the caller should insert into `PmemPool`
    /// and then delete.
    File(PathBuf),
    /// Layer was streamed directly into `PmemPool` by the fetcher.
    InPool,
}

pub(crate) type CoalescedFetchesMap =
    Mutex<HashMap<String, broadcast::Sender<Option<FetchedLayer>>>>;

#[metrics]
pub mod fetch_metrics {
    /// Layer fetch latency in seconds.
    #[ctor = HistogramBuilder {
        buckets: &[
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
        ],
    }]
    pub fn layer_fetch_duration_seconds(fetcher: &'static str) -> TimeHistogram;

    /// `mkfs.erofs` image conversion latency in seconds.
    #[ctor = HistogramBuilder {
        buckets: &[
            0.001, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1.0, 2.5, 5.0, 10.0, 30.0, 60.0,
        ],
    }]
    pub fn mkfs_erofs_duration_seconds() -> TimeHistogram;

    /// Total bytes pulled from upstream OCI registries.
    pub fn upstream_pull_bytes_total() -> Counter;
}

pub trait ChainFetcher: Send + Sync + 'static {
    fn latency_hist(&self) -> TimeHistogram;

    fn fetch(
        &self,
        source: &OciLayerSource,
    ) -> impl Future<Output = Result<Option<FetchedLayer>, Error>> + Send;
}

impl<F: ChainFetcher> ChainFetcher for Arc<F> {
    fn latency_hist(&self) -> TimeHistogram {
        (**self).latency_hist()
    }

    fn fetch(
        &self,
        source: &OciLayerSource,
    ) -> impl Future<Output = Result<Option<FetchedLayer>, Error>> + Send {
        (**self).fetch(source)
    }
}

pub(crate) async fn coalesce_fetch<F, Fut>(
    fetches: &CoalescedFetchesMap,
    layer_ref: &str,
    fetch_fn: F,
) -> Result<Option<FetchedLayer>, Error>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Option<FetchedLayer>, Error>>,
{
    let role = match fetches.lock().unwrap().entry(layer_ref.to_owned()) {
        Entry::Occupied(entry) => FetchRole::Waiter(entry.get().subscribe()),

        Entry::Vacant(entry) => {
            let (tx, _) = broadcast::channel(1);
            entry.insert(tx.clone());
            let guard = InflightGuard {
                fetches,
                key: layer_ref.to_owned(),
            };

            FetchRole::Leader(tx, guard)
        }
    };

    let (tx, guard) = match role {
        FetchRole::Waiter(mut rx) => {
            let value = rx
                .recv()
                .await
                .map_err(|_| tonic::Status::internal("receiving fetch broadcast message"))?;

            return Ok(value);
        }
        FetchRole::Leader(tx, guard) => (tx, guard),
    };

    let result = fetch_fn().await?;

    // broadcast only sends messages sent after subscribe() is called. We drop the value before
    // sending to guarantee that we can't subscribe() just after the send() is called - the
    // subscribing thread would see Vacant instead.
    drop(guard);
    let _ = tx.send(result.clone());

    Ok(result)
}

enum FetchRole<'a> {
    Waiter(broadcast::Receiver<Option<FetchedLayer>>),
    Leader(broadcast::Sender<Option<FetchedLayer>>, InflightGuard<'a>),
}

struct InflightGuard<'a> {
    fetches: &'a CoalescedFetchesMap,
    key: String,
}

impl Drop for InflightGuard<'_> {
    fn drop(&mut self) {
        self.fetches.lock().unwrap().remove(&self.key);
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::{AtomicUsize, Ordering};

    use tokio::sync::Notify;

    use super::*;

    #[tokio::test]
    async fn coalesces_concurrent_inflight_fetches_into_one() {
        let fetches = Arc::new(CoalescedFetchesMap::default());
        let fetch_count = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let expected = FetchedLayer::File(PathBuf::from("/tmp/layer.erofs"));

        let f1 = Arc::clone(&fetches);
        let c1 = Arc::clone(&fetch_count);
        let s1 = Arc::clone(&started);
        let r1 = Arc::clone(&release);
        let p1 = expected.clone();
        let leader = tokio::spawn(async move {
            coalesce_fetch(&f1, "sha256:shared", || async move {
                c1.fetch_add(1, Ordering::SeqCst);
                s1.notify_one();
                r1.notified().await;
                Ok(Some(p1))
            })
            .await
        });

        started.notified().await;

        let mut waiters = Vec::new();
        for _ in 0..3 {
            let f = Arc::clone(&fetches);
            let c = Arc::clone(&fetch_count);
            waiters.push(tokio::spawn(async move {
                coalesce_fetch(&f, "sha256:shared", || async move {
                    c.fetch_add(1, Ordering::SeqCst);
                    Ok(None)
                })
                .await
            }));
        }

        tokio::task::yield_now().await;
        release.notify_one();

        assert_eq!(leader.await.unwrap().unwrap(), Some(expected.clone()));
        for w in waiters {
            assert_eq!(w.await.unwrap().unwrap(), Some(expected.clone()));
        }
        assert_eq!(fetch_count.load(Ordering::SeqCst), 1);
        assert!(fetches.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cleans_up_coalesced_entry_on_error_and_allows_retry() {
        let fetches = Arc::new(CoalescedFetchesMap::default());
        let fetch_count = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let f1 = Arc::clone(&fetches);
        let c1 = Arc::clone(&fetch_count);
        let s1 = Arc::clone(&started);
        let r1 = Arc::clone(&release);
        let leader = tokio::spawn(async move {
            coalesce_fetch(&f1, "sha256:flaky", || async move {
                c1.fetch_add(1, Ordering::SeqCst);
                s1.notify_one();
                r1.notified().await;
                Err(Error::InvalidChain("upstream failure".into()))
            })
            .await
        });

        started.notified().await;

        let f2 = Arc::clone(&fetches);
        let c2 = Arc::clone(&fetch_count);
        let waiter = tokio::spawn(async move {
            coalesce_fetch(&f2, "sha256:flaky", || async move {
                c2.fetch_add(1, Ordering::SeqCst);
                Ok(None)
            })
            .await
        });

        tokio::task::yield_now().await;
        release.notify_one();

        assert!(leader.await.unwrap().is_err());
        assert!(waiter.await.unwrap().is_err());
        assert_eq!(fetch_count.load(Ordering::SeqCst), 1);
        assert!(fetches.lock().unwrap().is_empty());

        let expected = FetchedLayer::File(PathBuf::from("/tmp/retry.erofs"));
        let retry = coalesce_fetch(&fetches, "sha256:flaky", || async {
            fetch_count.fetch_add(1, Ordering::SeqCst);
            Ok(Some(expected.clone()))
        })
        .await
        .unwrap();
        assert_eq!(retry, Some(expected));
        assert_eq!(fetch_count.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cleans_up_coalesced_entry_when_leader_is_cancelled() {
        let fetches = Arc::new(CoalescedFetchesMap::default());
        let started = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());

        let f1 = Arc::clone(&fetches);
        let s1 = Arc::clone(&started);
        let g1 = Arc::clone(&gate);
        let leader = tokio::spawn(async move {
            coalesce_fetch(&f1, "sha256:cancel", || async move {
                s1.notify_one();
                g1.notified().await;
                Ok(None)
            })
            .await
        });

        started.notified().await;

        let f2 = Arc::clone(&fetches);
        let waiter = tokio::spawn(async move {
            coalesce_fetch(&f2, "sha256:cancel", || async move { Ok(None) }).await
        });

        tokio::task::yield_now().await;
        leader.abort();
        let _ = leader.await;

        assert!(waiter.await.unwrap().is_err());
        assert!(fetches.lock().unwrap().is_empty());

        let expected = FetchedLayer::File(PathBuf::from("/tmp/after-cancel.erofs"));
        let res = coalesce_fetch(&fetches, "sha256:cancel", || async {
            Ok(Some(expected.clone()))
        })
        .await
        .unwrap();
        assert_eq!(res, Some(expected));
    }
}

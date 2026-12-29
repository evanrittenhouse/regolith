use std::collections::HashMap;
use std::collections::hash_map::Entry;
use std::fs::{self, File};
use std::future::Future;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::sync::{Arc, Mutex};

use flate2::read::GzDecoder;
use foundations::telemetry::metrics::{Counter, HistogramBuilder, TimeHistogram, metrics};
use oci_client::secrets::RegistryAuth;
use oci_client::{Client, Reference, RegistryOperation};
use tokio::sync::broadcast;

use super::settings::MkfsErofsImageMethod;
use crate::error::Error;
use crate::snapshotter::proto::OciLayerSource;

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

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
    ) -> impl Future<Output = Result<Option<PathBuf>, Error>> + Send;
}

impl<F: ChainFetcher> ChainFetcher for Arc<F> {
    fn latency_hist(&self) -> TimeHistogram {
        (**self).latency_hist()
    }

    fn fetch(
        &self,
        source: &OciLayerSource,
    ) -> impl Future<Output = Result<Option<PathBuf>, Error>> + Send {
        (**self).fetch(source)
    }
}

pub(crate) type CoalescedFetchesMap = Mutex<HashMap<String, broadcast::Sender<Option<PathBuf>>>>;

pub struct UpstreamFetcher {
    client: Client,
    auth: RegistryAuth,
    work_dir: PathBuf,
    mkfs_erofs_bin: PathBuf,
    image_method: MkfsErofsImageMethod,
    coalesced_fetches: CoalescedFetchesMap,
}

impl UpstreamFetcher {
    pub fn new(work_dir: impl Into<PathBuf>) -> Self {
        Self {
            client: Client::default(),
            auth: RegistryAuth::Anonymous,
            work_dir: work_dir.into(),
            mkfs_erofs_bin: PathBuf::from("mkfs.erofs"),
            image_method: MkfsErofsImageMethod::TarStream,
            coalesced_fetches: Mutex::new(HashMap::default()),
        }
    }

    pub fn with_auth(mut self, auth: RegistryAuth) -> Self {
        self.auth = auth;

        self
    }

    pub fn with_mkfs_erofs_bin(mut self, bin: impl Into<PathBuf>) -> Self {
        self.mkfs_erofs_bin = bin.into();

        self
    }

    pub fn with_image_method(mut self, method: MkfsErofsImageMethod) -> Self {
        self.image_method = method;

        self
    }

    pub(crate) fn work_dir(&self) -> &Path {
        &self.work_dir
    }

    pub(crate) fn erofs_path(&self, layer_digest: &str) -> PathBuf {
        let stem = Self::sanitize_filename(layer_digest);
        self.work_dir.join(format!("{stem}.erofs"))
    }

    /// Returns true if the configured `mkfs.erofs` binary advertises `--oci` support (`erofs-utils >= 1.9`).
    pub fn supports_oci_stream(&self) -> bool {
        let Ok(output) = Command::new(&self.mkfs_erofs_bin)
            .arg("--help")
            .stdin(Stdio::null())
            .output()
        else {
            return false;
        };

        String::from_utf8_lossy(&output.stdout).contains("--oci")
            || String::from_utf8_lossy(&output.stderr).contains("--oci")
    }

    fn oci_blob_to_erofs(
        &self,
        image_ref: &str,
        layer_digest: &str,
        erofs_path: &Path,
    ) -> Result<(), Error> {
        let _timer = fetch_metrics::mkfs_erofs_duration_seconds().start_timer();

        let output = Command::new(&self.mkfs_erofs_bin)
            // Uncompressed + noinline_data keeps blocks 4 KiB-aligned for guest FS-DAX.
            .arg(format!("--oci=f,blob={layer_digest}"))
            .args(["-E", "noinline_data"])
            .arg(erofs_path)
            .arg(image_ref)
            .stdin(Stdio::null())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .output()?;

        if !output.status.success() {
            let _ = fs::remove_file(erofs_path);
            let stderr = String::from_utf8_lossy(&output.stderr);

            return Err(Error::Io(io::Error::other(format!(
                "mkfs.erofs --oci failed: {}",
                stderr.trim()
            ))));
        }

        Ok(())
    }

    fn tar_blob_to_erofs(&self, blob_path: &Path, erofs_path: &Path) -> Result<(), Error> {
        let _timer = fetch_metrics::mkfs_erofs_duration_seconds().start_timer();

        let mut blob = File::open(blob_path)?;
        let mut magic = [0u8; 2];
        let is_gzip = blob.read_exact(&mut magic).is_ok() && magic == GZIP_MAGIC;
        drop(blob);

        let mut child = Command::new(&self.mkfs_erofs_bin)
            // Uncompressed + noinline_data keeps blocks 4 KiB-aligned for guest FS-DAX.
            .args(["--tar=f", "-E", "noinline_data"])
            .arg(erofs_path)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;

        let copy_result = {
            let mut stdin = child.stdin.take().expect("piped stdin");
            let mut reader = File::open(blob_path)?;

            if is_gzip {
                let mut decoder = GzDecoder::new(reader);
                io::copy(&mut decoder, &mut stdin)
            } else {
                io::copy(&mut reader, &mut stdin)
            }
        };

        let output = child.wait_with_output()?;
        if !output.status.success() {
            let stderr = String::from_utf8_lossy(&output.stderr);

            return Err(Error::Io(io::Error::other(format!(
                "mkfs.erofs failed: {}",
                stderr.trim()
            ))));
        }

        copy_result?;

        Ok(())
    }

    fn sanitize_filename(chain_id: &str) -> String {
        chain_id
            .chars()
            .map(|ch| {
                if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                    ch
                } else {
                    '-'
                }
            })
            .collect()
    }

    async fn coalesce<F, Fut>(&self, layer_ref: &str, fetch_fn: F) -> Result<Option<PathBuf>, Error>
    where
        F: FnOnce() -> Fut,
        Fut: Future<Output = Result<Option<PathBuf>, Error>>,
    {
        coalesce_fetch(&self.coalesced_fetches, layer_ref, fetch_fn).await
    }

    async fn pull_tar_to_erofs(
        &self,
        reference: &Reference,
        layer_ref: &str,
        blob_path: &Path,
        erofs_path: &Path,
    ) -> Result<(), Error> {
        self.client
            .auth(reference, &self.auth, RegistryOperation::Pull)
            .await
            .map_err(|err| Error::Io(io::Error::other(format!("OCI auth failed: {err}"))))?;

        {
            let mut out = tokio::fs::File::create(blob_path).await?;

            self.client
                .pull_blob(reference, layer_ref, &mut out)
                .await
                .map_err(|err| {
                    let _ = fs::remove_file(blob_path);
                    Error::Io(io::Error::other(format!("OCI blob pull failed: {err}")))
                })?;
        }

        if let Ok(meta) = fs::metadata(blob_path) {
            fetch_metrics::upstream_pull_bytes_total().inc_by(meta.len());
        }

        let convert_result = self.tar_blob_to_erofs(blob_path, erofs_path);
        let _ = fs::remove_file(blob_path);
        convert_result
    }
}

impl ChainFetcher for UpstreamFetcher {
    fn latency_hist(&self) -> TimeHistogram {
        fetch_metrics::layer_fetch_duration_seconds("upstream")
    }

    async fn fetch(&self, source: &OciLayerSource) -> Result<Option<PathBuf>, Error> {
        let _timer = self.latency_hist().start_timer();
        let reference: Reference = source.image_ref.parse().map_err(|err| {
            Error::InvalidChain(format!("invalid image ref {:?}: {err}", source.image_ref))
        })?;

        fs::create_dir_all(&self.work_dir)?;

        let stem = Self::sanitize_filename(&source.layer_digest);
        let blob_path = self.work_dir.join(format!("{stem}.blob"));
        let erofs_path = self.work_dir.join(format!("{stem}.erofs"));
        let layer_ref = source.layer_digest.as_str();

        if erofs_path.exists() {
            return Ok(Some(erofs_path));
        }

        self.coalesce(layer_ref, || async {
            if erofs_path.exists() {
                return Ok(Some(erofs_path));
            }

            match &self.image_method {
                MkfsErofsImageMethod::OciStream => {
                    self.oci_blob_to_erofs(&source.image_ref, layer_ref, &erofs_path)?;

                    Ok(Some(erofs_path))
                }

                MkfsErofsImageMethod::TarStream | MkfsErofsImageMethod::Lazy(_) => {
                    self.pull_tar_to_erofs(&reference, layer_ref, &blob_path, &erofs_path)
                        .await?;

                    Ok(Some(erofs_path))
                }
            }
        })
        .await
    }
}

pub(crate) async fn coalesce_fetch<F, Fut>(
    fetches: &CoalescedFetchesMap,
    layer_ref: &str,
    fetch_fn: F,
) -> Result<Option<PathBuf>, Error>
where
    F: FnOnce() -> Fut,
    Fut: Future<Output = Result<Option<PathBuf>, Error>>,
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
    Waiter(broadcast::Receiver<Option<PathBuf>>),
    Leader(broadcast::Sender<Option<PathBuf>>, InflightGuard<'a>),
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
    use std::io::Write;
    use std::os::unix::fs::PermissionsExt;
    use std::time::{SystemTime, UNIX_EPOCH};

    use flate2::Compression;
    use flate2::write::GzEncoder;

    use super::*;

    struct TempDir {
        path: PathBuf,
    }

    impl TempDir {
        fn new(label: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = PathBuf::from(format!(
                "/tmp/els-fetch-{label}-{}-{nanos}",
                std::process::id()
            ));
            fs::create_dir_all(&path).unwrap();

            Self { path }
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.path);
        }
    }

    fn write_mock_mkfs(dir: &Path) -> PathBuf {
        let script_path = dir.join("mock-mkfs.sh");
        // Verifies expected flags (--tar=f -E noinline_data <out>) and copies stdin to <out>.
        let script = r#"#!/bin/sh
set -eu
[ "$#" -eq 4 ]
[ "$1" = "--tar=f" ]
[ "$2" = "-E" ]
[ "$3" = "noinline_data" ]
cat > "$4"
"#;
        fs::write(&script_path, script).unwrap();
        let mut perms = fs::metadata(&script_path).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&script_path, perms).unwrap();

        script_path
    }

    #[test]
    fn converts_gzip_and_raw_tar_blobs_via_mkfs_erofs() {
        let dir = TempDir::new("mkfs");
        let mock_mkfs = write_mock_mkfs(&dir.path);
        let fetcher = UpstreamFetcher::new(&dir.path).with_mkfs_erofs_bin(&mock_mkfs);

        let payload = b"fake-uncompressed-tar-stream";

        let gz_blob = dir.path.join("layer.tar.gz");
        let mut encoder = GzEncoder::new(File::create(&gz_blob).unwrap(), Compression::default());
        encoder.write_all(payload).unwrap();
        encoder.finish().unwrap();

        let erofs_from_gz = dir.path.join("from-gz.erofs");
        fetcher.tar_blob_to_erofs(&gz_blob, &erofs_from_gz).unwrap();
        assert_eq!(fs::read(&erofs_from_gz).unwrap(), payload);

        let raw_blob = dir.path.join("layer.tar");
        fs::write(&raw_blob, payload).unwrap();

        let erofs_from_raw = dir.path.join("from-raw.erofs");
        fetcher
            .tar_blob_to_erofs(&raw_blob, &erofs_from_raw)
            .unwrap();
        assert_eq!(fs::read(&erofs_from_raw).unwrap(), payload);
    }

    #[tokio::test]
    async fn coalesces_concurrent_inflight_fetches_into_one() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        let dir = TempDir::new("coalesce");
        let fetcher = Arc::new(UpstreamFetcher::new(&dir.path));
        let fetch_count = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let expected = dir.path.join("layer.erofs");

        let f1 = Arc::clone(&fetcher);
        let c1 = Arc::clone(&fetch_count);
        let s1 = Arc::clone(&started);
        let r1 = Arc::clone(&release);
        let p1 = expected.clone();
        let leader = tokio::spawn(async move {
            f1.coalesce("sha256:shared", || async move {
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
            let f = Arc::clone(&fetcher);
            let c = Arc::clone(&fetch_count);
            waiters.push(tokio::spawn(async move {
                f.coalesce("sha256:shared", || async move {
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
        assert!(fetcher.coalesced_fetches.lock().unwrap().is_empty());
    }

    #[tokio::test]
    async fn cleans_up_coalesced_entry_on_error_and_allows_retry() {
        use std::sync::Arc;
        use std::sync::atomic::{AtomicUsize, Ordering};
        use tokio::sync::Notify;

        let dir = TempDir::new("coalesce-err");
        let fetcher = Arc::new(UpstreamFetcher::new(&dir.path));
        let fetch_count = Arc::new(AtomicUsize::new(0));
        let started = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());

        let f1 = Arc::clone(&fetcher);
        let c1 = Arc::clone(&fetch_count);
        let s1 = Arc::clone(&started);
        let r1 = Arc::clone(&release);
        let leader = tokio::spawn(async move {
            f1.coalesce("sha256:flaky", || async move {
                c1.fetch_add(1, Ordering::SeqCst);
                s1.notify_one();
                r1.notified().await;
                Err(Error::InvalidChain("upstream failure".into()))
            })
            .await
        });

        started.notified().await;

        let f2 = Arc::clone(&fetcher);
        let c2 = Arc::clone(&fetch_count);
        let waiter = tokio::spawn(async move {
            f2.coalesce("sha256:flaky", || async move {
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
        assert!(fetcher.coalesced_fetches.lock().unwrap().is_empty());

        let expected = dir.path.join("retry.erofs");
        let retry = fetcher
            .coalesce("sha256:flaky", || async {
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
        use std::sync::Arc;
        use tokio::sync::Notify;

        let dir = TempDir::new("coalesce-cancel");
        let fetcher = Arc::new(UpstreamFetcher::new(&dir.path));
        let started = Arc::new(Notify::new());
        let gate = Arc::new(Notify::new());

        let f1 = Arc::clone(&fetcher);
        let s1 = Arc::clone(&started);
        let g1 = Arc::clone(&gate);
        let leader = tokio::spawn(async move {
            f1.coalesce("sha256:cancel", || async move {
                s1.notify_one();
                g1.notified().await;
                Ok(None)
            })
            .await
        });

        started.notified().await;

        let f2 = Arc::clone(&fetcher);
        let waiter = tokio::spawn(async move {
            f2.coalesce("sha256:cancel", || async move { Ok(None) })
                .await
        });

        tokio::task::yield_now().await;
        leader.abort();
        let _ = leader.await;

        assert!(waiter.await.unwrap().is_err());
        assert!(fetcher.coalesced_fetches.lock().unwrap().is_empty());

        let expected = dir.path.join("after-cancel.erofs");
        let res = fetcher
            .coalesce("sha256:cancel", || async { Ok(Some(expected.clone())) })
            .await
            .unwrap();
        assert_eq!(res, Some(expected));
    }

    #[tokio::test]
    async fn streams_oci_layer_via_mkfs_erofs_when_oci_stream_enabled() {
        let dir = TempDir::new("oci-stream");
        let mock_mkfs = dir.path.join("mock-mkfs-oci.sh");
        let script = r#"#!/bin/sh
set -eu
if [ "$1" = "--help" ]; then
  echo " --oci[=f|i]  generate image from OCI"
  exit 0
fi
[ "$#" -eq 5 ]
[ "$1" = "--oci=f,blob=sha256:deadbeef" ]
[ "$2" = "-E" ]
[ "$3" = "noinline_data" ]
[ "$5" = "docker.io/library/alpine:latest" ]
printf 'erofs-oci-bytes' > "$4"
"#;
        fs::write(&mock_mkfs, script).unwrap();
        let mut perms = fs::metadata(&mock_mkfs).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&mock_mkfs, perms).unwrap();

        let fetcher = UpstreamFetcher::new(&dir.path)
            .with_mkfs_erofs_bin(&mock_mkfs)
            .with_image_method(MkfsErofsImageMethod::OciStream);

        assert!(fetcher.supports_oci_stream());

        let erofs = fetcher
            .fetch(&OciLayerSource {
                image_ref: "docker.io/library/alpine:latest".into(),
                layer_digest: "sha256:deadbeef".into(),
            })
            .await
            .unwrap()
            .unwrap();
        assert_eq!(fs::read(&erofs).unwrap(), b"erofs-oci-bytes");
    }

    #[test]
    fn detects_when_mkfs_erofs_lacks_oci_support() {
        let dir = TempDir::new("no-oci");
        let mock_mkfs = dir.path.join("mock-mkfs-old.sh");
        fs::write(&mock_mkfs, "#!/bin/sh\necho ' --tar=[fi]'\n").unwrap();
        let mut perms = fs::metadata(&mock_mkfs).unwrap().permissions();
        perms.set_mode(0o755);
        fs::set_permissions(&mock_mkfs, perms).unwrap();

        let fetcher = UpstreamFetcher::new(&dir.path).with_mkfs_erofs_bin(&mock_mkfs);
        assert!(!fetcher.supports_oci_stream());
    }
}

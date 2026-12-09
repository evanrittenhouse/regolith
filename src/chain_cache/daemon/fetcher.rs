use std::fs::{self, File};
use std::future::Future;
use std::io::{self, Read};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};

use flate2::read::GzDecoder;
use oci_client::secrets::RegistryAuth;
use oci_client::{Client, Reference, RegistryOperation};

use crate::error::Error;
use crate::snapshotter::proto::OciLayerSource;

const GZIP_MAGIC: [u8; 2] = [0x1f, 0x8b];

pub trait ChainFetcher: Send + Sync + 'static {
    fn fetch(
        &self,
        source: &OciLayerSource,
    ) -> impl Future<Output = Result<Option<PathBuf>, Error>> + Send;
}

pub struct OciFetcher {
    client: Client,
    auth: RegistryAuth,
    work_dir: PathBuf,
    mkfs_erofs_bin: PathBuf,
}

impl OciFetcher {
    pub fn new(work_dir: impl Into<PathBuf>) -> Self {
        Self {
            client: Client::default(),
            auth: RegistryAuth::Anonymous,
            work_dir: work_dir.into(),
            mkfs_erofs_bin: PathBuf::from("mkfs.erofs"),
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

    fn tar_blob_to_erofs(&self, blob_path: &Path, erofs_path: &Path) -> Result<(), Error> {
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
}

impl ChainFetcher for OciFetcher {
    async fn fetch(&self, source: &OciLayerSource) -> Result<Option<PathBuf>, Error> {
        let reference: Reference = source.image_ref.parse().map_err(|err| {
            Error::InvalidChain(format!("invalid image ref {:?}: {err}", source.image_ref))
        })?;

        fs::create_dir_all(&self.work_dir)?;

        let stem = Self::sanitize_filename(&source.layer_digest);
        let blob_path = self.work_dir.join(format!("{stem}.blob"));
        let erofs_path = self.work_dir.join(format!("{stem}.erofs"));

        self.client
            .auth(&reference, &self.auth, RegistryOperation::Pull)
            .await
            .map_err(|err| Error::Io(io::Error::other(format!("OCI auth failed: {err}"))))?;

        {
            // !!! TODO !!! optimize this - ideally we can just stream to mkfs.erofs
            let mut out = tokio::fs::File::create(&blob_path).await?;
            self.client
                .pull_blob(&reference, source.layer_digest.as_str(), &mut out)
                .await
                .map_err(|err| {
                    let _ = fs::remove_file(&blob_path);
                    Error::Io(io::Error::other(format!("OCI blob pull failed: {err}")))
                })?;
        }

        let convert_result = self.tar_blob_to_erofs(&blob_path, &erofs_path);
        let _ = fs::remove_file(&blob_path);
        convert_result?;

        Ok(Some(erofs_path))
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
        let fetcher = OciFetcher::new(&dir.path).with_mkfs_erofs_bin(&mock_mkfs);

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
}

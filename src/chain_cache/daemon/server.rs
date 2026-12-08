use std::path::Path;
use std::sync::Arc;

use tokio::net::{UnixListener, UnixStream};

use super::HostDaemon;
use crate::chain_cache::ChainFetcher;
use crate::error::Error;
use crate::snapshotter::proto::{
    ControlRequest, ControlResponse, ControlTransport, read_line_frame, write_all,
};

/// Socket wrapper around the core daemon. Each VM has its own host-side UDS, so the struct must be
/// per-VM.
pub struct VmControlServer<F> {
    vm_id: Arc<str>,
    listener: UnixListener,
    daemon: Arc<HostDaemon<F>>,
}

impl<F: ChainFetcher> VmControlServer<F> {
    pub fn bind(
        vm_id: impl Into<String>,
        socket_path: impl AsRef<Path>,
        daemon: Arc<HostDaemon<F>>,
    ) -> Result<Self, Error> {
        let listener = UnixListener::bind(socket_path)?;

        Ok(Self {
            vm_id: Arc::from(vm_id.into()),
            listener,
            daemon,
        })
    }

    pub async fn accept_one(&self) -> Result<(), Error> {
        let (stream, _) = self.listener.accept().await?;

        serve_connection(stream, Arc::clone(&self.vm_id), Arc::clone(&self.daemon)).await
    }

    pub async fn run(&self) -> Result<(), Error> {
        loop {
            let (stream, _) = self.listener.accept().await?;
            let vm_id = Arc::clone(&self.vm_id);
            let daemon = Arc::clone(&self.daemon);

            tokio::spawn(async move {
                let _ = serve_connection(stream, vm_id, daemon).await;
            });
        }
    }
}

async fn serve_connection<F: ChainFetcher>(
    stream: UnixStream,
    vm_id: Arc<str>,
    daemon: Arc<HostDaemon<F>>,
) -> Result<(), Error> {
    let transport = ControlTransport::Unix(stream);
    let mut read_buf = Vec::new();

    while let Some(line) = read_line_frame(&transport, &mut read_buf).await? {
        let response = match serde_json::from_slice::<ControlRequest>(&line) {
            Ok(ControlRequest::AcquireChainLease { ref chain_id, .. }) if chain_id.is_empty() => {
                ControlResponse::Error {
                    message: "chain_id must not be empty".into(),
                }
            }

            Ok(ControlRequest::ReleaseChainLease { ref lease_id }) if lease_id.is_empty() => {
                ControlResponse::Error {
                    message: "lease_id must not be empty".into(),
                }
            }

            Ok(request) => {
                let resp = daemon.handle(&vm_id, request).await;
                if let ControlResponse::Acquired(ref lease) = resp
                    && let Err(err) = lease.validate()
                {
                    ControlResponse::Error {
                        message: err.to_string(),
                    }
                } else {
                    resp
                }
            }

            Err(err) => ControlResponse::Error {
                message: format!("invalid control request: {err}"),
            },
        };

        let mut payload = serde_json::to_vec(&response)?;
        payload.push(b'\n');
        write_all(&transport, &payload).await?;
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Cursor;
    use std::path::PathBuf;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::chain_cache::pmem::{PmemPool, SLAB_SIZE_BYTES};
    use crate::snapshotter::proto::{ControlPlaneClient, LinearSegment, OciLayerSource};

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
                "/tmp/els-ctrl-{label}-{}-{nanos}",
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

    struct NoopFetcher;

    impl ChainFetcher for NoopFetcher {
        async fn fetch(&self, _source: &OciLayerSource) -> Result<Option<PathBuf>, Error> {
            Ok(None)
        }
    }

    #[tokio::test]
    async fn acquire_and_release_chain_round_trip() {
        let pool_file = TempPath::new("pool.img");
        let sock = TempPath::new("roundtrip.sock");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 4 * SLAB_SIZE_BYTES).unwrap());
        let data = vec![0x33u8; (2 * SLAB_SIZE_BYTES) as usize];
        pool.insert_chain_from_reader(
            "sha256:base-layer",
            &mut Cursor::new(&data),
            2 * SLAB_SIZE_BYTES,
        )
        .unwrap();

        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let server = VmControlServer::bind("vm-42", &sock.path, daemon).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let mut client = ControlPlaneClient::connect(&sock.path).await.unwrap();

        let miss = client
            .send(&ControlRequest::AcquireChainLease {
                chain_id: "sha256:missing".into(),
                source: None,
            })
            .await
            .unwrap();
        assert_eq!(
            miss,
            ControlResponse::NotFound {
                chain_id: "sha256:missing".into()
            }
        );

        let acquired = client
            .send(&ControlRequest::AcquireChainLease {
                chain_id: "sha256:base-layer".into(),
                source: None,
            })
            .await
            .unwrap();
        let lease = match acquired {
            ControlResponse::Acquired(lease) => lease,
            other => panic!("expected Acquired, got {other:?}"),
        };
        assert_eq!(lease.lease_id, "vm-42-1");
        assert_eq!(lease.chain_id, "sha256:base-layer");
        assert_eq!(
            lease.segments,
            vec![LinearSegment {
                logical_start_sector: 0,
                sector_count: 8192,
                physical_start_sector: 0,
            }]
        );

        let released = client
            .send(&ControlRequest::ReleaseChainLease {
                lease_id: lease.lease_id,
            })
            .await
            .unwrap();
        assert_eq!(released, ControlResponse::Released);

        drop(client);
        server_task.await.unwrap();
    }
}

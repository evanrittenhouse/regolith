use std::future::Future;
use std::path::Path;
use std::sync::Arc;

use tokio::net::{UnixListener, UnixStream};

use crate::error::Error;
use crate::snapshotter::proto::{
    ControlRequest, ControlResponse, ControlTransport, read_line_frame, write_all,
};

/// `vm_id` is supplied by the host listener bound to that microVM's vsock socket, so guests
/// cannot spoof another microVM's identity.
pub trait ControlHandler: Send + Sync + 'static {
    fn handle(
        &self,
        vm_id: &str,
        request: ControlRequest,
    ) -> impl Future<Output = ControlResponse> + Send;
}

pub struct VmControlServer<H> {
    vm_id: Arc<str>,
    listener: UnixListener,
    handler: Arc<H>,
}

impl<H: ControlHandler> VmControlServer<H> {
    pub fn bind(
        vm_id: impl Into<String>,
        socket_path: impl AsRef<Path>,
        handler: Arc<H>,
    ) -> Result<Self, Error> {
        let listener = UnixListener::bind(socket_path)?;

        Ok(Self {
            vm_id: Arc::from(vm_id.into()),
            listener,
            handler,
        })
    }

    pub async fn accept_one(&self) -> Result<(), Error> {
        let (stream, _) = self.listener.accept().await?;

        serve_connection(stream, Arc::clone(&self.vm_id), Arc::clone(&self.handler)).await
    }

    pub async fn run(&self) -> Result<(), Error> {
        loop {
            let (stream, _) = self.listener.accept().await?;
            let vm_id = Arc::clone(&self.vm_id);
            let handler = Arc::clone(&self.handler);

            tokio::spawn(async move {
                let _ = serve_connection(stream, vm_id, handler).await;
            });
        }
    }
}

async fn serve_connection<H: ControlHandler>(
    stream: UnixStream,
    vm_id: Arc<str>,
    handler: Arc<H>,
) -> Result<(), Error> {
    let transport = ControlTransport::Unix(stream);
    let mut read_buf = Vec::new();

    while let Some(line) = read_line_frame(&transport, &mut read_buf).await? {
        let response = match serde_json::from_slice::<ControlRequest>(&line) {
            Ok(ControlRequest::AcquireChainLease { ref chain_id }) if chain_id.is_empty() => {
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
                let resp = handler.handle(&vm_id, request).await;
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
    use std::collections::HashMap;
    use std::fs;
    use std::path::PathBuf;
    use std::sync::Mutex;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::snapshotter::proto::{ChainLease, ControlPlaneClient, LinearSegment};

    struct TempSocket {
        path: PathBuf,
    }

    impl TempSocket {
        fn new(label: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = PathBuf::from(format!(
                "/tmp/els-ctrl-{label}-{}-{nanos}.sock",
                std::process::id()
            ));
            let _ = fs::remove_file(&path);

            Self { path }
        }
    }

    impl Drop for TempSocket {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.path);
        }
    }

    struct MockHandler {
        chains: HashMap<String, (u64, Vec<LinearSegment>)>,
        leases: Mutex<Vec<(String, String)>>,
    }

    impl ControlHandler for MockHandler {
        async fn handle(&self, vm_id: &str, request: ControlRequest) -> ControlResponse {
            match request {
                ControlRequest::AcquireChainLease { chain_id } => {
                    let Some((size_bytes, segments)) = self.chains.get(&chain_id) else {
                        return ControlResponse::NotFound { chain_id };
                    };

                    let mut leases = self.leases.lock().unwrap();
                    let lease_id = format!("{vm_id}-lease-{}", leases.len() + 1);
                    leases.push((vm_id.to_owned(), lease_id.clone()));

                    ControlResponse::Acquired(ChainLease {
                        lease_id,
                        chain_id,
                        size_bytes: *size_bytes,
                        segments: segments.clone(),
                    })
                }

                ControlRequest::ReleaseChainLease { lease_id } => {
                    let mut leases = self.leases.lock().unwrap();
                    let before = leases.len();
                    leases.retain(|(v, l)| !(v == vm_id && l == &lease_id));

                    if leases.len() == before {
                        ControlResponse::Error {
                            message: format!("unknown lease {lease_id}"),
                        }
                    } else {
                        ControlResponse::Released
                    }
                }
            }
        }
    }

    #[tokio::test]
    async fn acquire_and_release_chain_round_trip() {
        let sock = TempSocket::new("roundtrip");
        let segments = vec![
            LinearSegment {
                logical_start_sector: 0,
                sector_count: 4096,
                physical_start_sector: 8192,
            },
            LinearSegment {
                logical_start_sector: 4096,
                sector_count: 4096,
                physical_start_sector: 24576,
            },
        ];
        let mut chains = HashMap::new();
        chains.insert(
            "sha256:base-layer".to_owned(),
            (4 * 1024 * 1024, segments.clone()),
        );

        let handler = Arc::new(MockHandler {
            chains,
            leases: Mutex::new(Vec::new()),
        });
        let server = VmControlServer::bind("vm-42", &sock.path, Arc::clone(&handler)).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let mut client = ControlPlaneClient::connect(&sock.path).await.unwrap();

        let miss = client
            .send(&ControlRequest::AcquireChainLease {
                chain_id: "sha256:missing".into(),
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
            })
            .await
            .unwrap();
        let lease = match acquired {
            ControlResponse::Acquired(lease) => lease,
            other => panic!("expected Acquired, got {other:?}"),
        };
        assert_eq!(lease.lease_id, "vm-42-lease-1");
        assert_eq!(lease.chain_id, "sha256:base-layer");
        assert_eq!(lease.segments, segments);
        assert_eq!(handler.leases.lock().unwrap().len(), 1);

        let released = client
            .send(&ControlRequest::ReleaseChainLease {
                lease_id: lease.lease_id,
            })
            .await
            .unwrap();
        assert_eq!(released, ControlResponse::Released);
        assert!(handler.leases.lock().unwrap().is_empty());

        drop(client);
        server_task.await.unwrap();
    }
}

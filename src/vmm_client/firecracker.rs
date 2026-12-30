use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header::{ACCEPT, CONNECTION, CONTENT_TYPE, HOST};
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::UnixStream;

use super::vsock::VsockDevice;
use crate::chain_cache::ChainFetcher;
use crate::chain_cache::daemon::{CachePolicy, HostDaemon, VmControlServer};
use crate::chain_cache::pmem::SharedPmem;
use crate::error::Error;

/// Async client that configures shared `virtio-pmem` and control-plane `virtio-vsock` devices
/// on a Firecracker microVM over its API socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FirecrackerClient {
    firecracker_socket: PathBuf,
}

#[derive(Deserialize)]
struct FaultResponse {
    fault_message: String,
}

impl FirecrackerClient {
    /// Creates a client targeting `firecracker_socket`.
    pub fn new(firecracker_socket: impl Into<PathBuf>) -> Self {
        Self {
            firecracker_socket: firecracker_socket.into(),
        }
    }

    /// Sends `PUT /pmem/{id}` to the Firecracker API socket with `pmem` as JSON.
    pub async fn mount_pmem(&self, pmem: &SharedPmem) -> Result<(), Error> {
        let body = serde_json::to_vec(pmem)?;
        self.put_json(&format!("/pmem/{}", pmem.id()), body).await
    }

    /// Sends `PUT /vsock` to the Firecracker API socket with `vsock` as JSON.
    pub async fn attach_vsock(&self, vsock: &VsockDevice) -> Result<(), Error> {
        let body = serde_json::to_vec(vsock)?;

        self.put_json("/vsock", body).await
    }

    /// Sends `PUT /actions` (`InstanceStart`) to boot the Firecracker microVM.
    pub async fn start_instance(&self) -> Result<(), Error> {
        let body = br#"{"action_type":"InstanceStart"}"#.to_vec();

        self.put_json("/actions", body).await
    }

    /// Binds the host-side control-plane listener at `{vsock.uds_path}_{port}` and attaches
    /// `vsock` to the microVM via `PUT /vsock`.
    ///
    /// If `PUT /vsock` fails, the bound listener socket file is removed before returning the error.
    pub async fn attach_control_plane<F: ChainFetcher, C: CachePolicy>(
        &self,
        vm_id: impl Into<String>,
        vsock: &VsockDevice,
        port: u32,
        daemon: Arc<HostDaemon<F, C>>,
    ) -> Result<VmControlServer<F, C>, Error> {
        let control_socket = vsock.host_socket_path(port);
        let server = VmControlServer::bind(vm_id, &control_socket, daemon)?;

        if let Err(err) = self.attach_vsock(vsock).await {
            drop(server);
            let _ = fs::remove_file(&control_socket);

            return Err(err);
        }

        Ok(server)
    }

    async fn put_json(&self, uri: &str, body: Vec<u8>) -> Result<(), Error> {
        let stream = UnixStream::connect(&self.firecracker_socket).await?;
        let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await?;
        let conn_task = tokio::spawn(conn);

        let request = Request::builder()
            .method(Method::PUT)
            .uri(uri)
            .header(HOST, "localhost")
            .header(ACCEPT, "application/json")
            .header(CONTENT_TYPE, "application/json")
            .header(CONNECTION, "close")
            .body(Full::new(Bytes::from(body)))?;

        let response = sender.send_request(request).await?;
        let status = response.status();
        let response_bytes = response.into_body().collect().await?.to_bytes();

        drop(sender);
        if let Ok(Err(err)) = conn_task.await {
            return Err(Error::Http(err));
        }

        if status.is_success() {
            Ok(())
        } else {
            let message = serde_json::from_slice::<FaultResponse>(&response_bytes)
                .map(|fault| fault.fault_message)
                .unwrap_or_else(|_| String::from_utf8_lossy(&response_bytes).into_owned());
            Err(Error::Api {
                status: status.as_u16(),
                message,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use std::time::{SystemTime, UNIX_EPOCH};

    use hyper::Response;
    use hyper::StatusCode;
    use hyper::body::Incoming;
    use hyper::server::conn::http1 as server_http1;
    use hyper::service::service_fn;
    use tokio::net::UnixListener;
    use tokio::sync::oneshot;

    use super::*;
    use std::io::Cursor;

    use crate::chain_cache::pmem::{PmemPool, SLAB_SIZE_BYTES};
    use crate::snapshotter::proto::{AcquireChainLeaseRequest, ControlPlaneClient, OciLayerSource};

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
                "/tmp/els-{label}-{}-{nanos}.sock",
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

    struct CapturedRequest {
        method: Method,
        uri: String,
        content_type: Option<String>,
        body: serde_json::Value,
    }

    fn spawn_mock_firecracker(
        socket_path: &Path,
        status: StatusCode,
        response_body: &'static str,
    ) -> (
        oneshot::Receiver<CapturedRequest>,
        tokio::task::JoinHandle<()>,
    ) {
        let listener = UnixListener::bind(socket_path).unwrap();
        let (tx, rx) = oneshot::channel();
        let tx = Arc::new(tokio::sync::Mutex::new(Some(tx)));

        let handle = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.unwrap();
            let service = service_fn(move |req: Request<Incoming>| {
                let tx = Arc::clone(&tx);
                async move {
                    let method = req.method().clone();
                    let uri = req.uri().to_string();
                    let content_type = req
                        .headers()
                        .get(CONTENT_TYPE)
                        .and_then(|v| v.to_str().ok())
                        .map(str::to_owned);
                    let bytes = req.into_body().collect().await.unwrap().to_bytes();
                    let body: serde_json::Value = serde_json::from_slice(&bytes).unwrap();

                    if let Some(sender) = tx.lock().await.take() {
                        let _ = sender.send(CapturedRequest {
                            method,
                            uri,
                            content_type,
                            body,
                        });
                    }

                    Ok::<_, hyper::Error>(
                        Response::builder()
                            .status(status)
                            .header(CONTENT_TYPE, "application/json")
                            .body(Full::new(Bytes::from_static(response_body.as_bytes())))
                            .unwrap(),
                    )
                }
            });

            server_http1::Builder::new()
                .serve_connection(TokioIo::new(stream), service)
                .await
                .unwrap();
        });

        (rx, handle)
    }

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

    #[tokio::test]
    async fn mount_pmem_puts_shared_pmem_to_firecracker_api() {
        let sock = TempSocket::new("ok");
        let (rx, server) = spawn_mock_firecracker(&sock.path, StatusCode::NO_CONTENT, "");

        let pmem = SharedPmem::try_new("pmem-pool", "/var/cache/erofs/pool.img").unwrap();
        let client = FirecrackerClient::new(&sock.path);

        client.mount_pmem(&pmem).await.unwrap();
        server.await.unwrap();

        let captured = rx.await.unwrap();
        assert_eq!(captured.method, Method::PUT);
        assert_eq!(captured.uri, "/pmem/pmem-pool");
        assert_eq!(captured.content_type.as_deref(), Some("application/json"));
        assert_eq!(
            captured.body,
            serde_json::json!({
                "id": "pmem-pool",
                "path_on_host": "/var/cache/erofs/pool.img",
                "root_device": false,
                "read_only": true,
            })
        );
    }

    #[tokio::test]
    async fn mount_pmem_surfaces_firecracker_fault_message() {
        let sock = TempSocket::new("fault");
        let (_rx, server) = spawn_mock_firecracker(
            &sock.path,
            StatusCode::BAD_REQUEST,
            r#"{"fault_message":"Invalid path_on_host"}"#,
        );

        let pmem = SharedPmem::try_new("pmem0", "/nonexistent.img").unwrap();
        let client = FirecrackerClient::new(&sock.path);

        let err = client.mount_pmem(&pmem).await.unwrap_err();
        match err {
            Error::Api { status, message } => {
                assert_eq!(status, 400);
                assert_eq!(message, "Invalid path_on_host");
            }
            other => panic!("expected Error::Api, got {other:?}"),
        }
        server.await.unwrap();
    }

    #[tokio::test]
    async fn mount_pmem_shares_one_pool_across_multiple_microvms() {
        let sock_a = TempSocket::new("vm-a");
        let sock_b = TempSocket::new("vm-b");
        let (rx_a, server_a) = spawn_mock_firecracker(&sock_a.path, StatusCode::NO_CONTENT, "");
        let (rx_b, server_b) = spawn_mock_firecracker(&sock_b.path, StatusCode::NO_CONTENT, "");

        let shared = SharedPmem::try_new("erofs-pool", "/var/cache/erofs/pool.img").unwrap();
        let client_a = FirecrackerClient::new(&sock_a.path);
        let client_b = FirecrackerClient::new(&sock_b.path);

        tokio::try_join!(client_a.mount_pmem(&shared), client_b.mount_pmem(&shared)).unwrap();
        server_a.await.unwrap();
        server_b.await.unwrap();

        for rx in [rx_a, rx_b] {
            let captured = rx.await.unwrap();
            assert_eq!(captured.method, Method::PUT);
            assert_eq!(captured.uri, "/pmem/erofs-pool");
            assert_eq!(captured.body["read_only"], true);
            assert_eq!(captured.body["path_on_host"], "/var/cache/erofs/pool.img");
        }
    }

    #[tokio::test]
    async fn mount_pmem_errors_when_socket_is_missing() {
        let sock = TempSocket::new("missing");
        let pmem = SharedPmem::try_new("pmem0", "/var/cache/erofs/pool.img").unwrap();
        let client = FirecrackerClient::new(&sock.path);

        let err = client.mount_pmem(&pmem).await.unwrap_err();
        assert!(matches!(err, Error::Io(_)));
    }

    #[tokio::test]
    async fn attach_control_plane_binds_vsock_port_and_puts_vsock() {
        let fc_sock = TempSocket::new("fc-vsock");
        let vsock_base = TempSocket::new("vm-vsock");
        let control_sock = TempSocket {
            path: vsock_base.path.with_extension("sock_9000"),
        };
        let (rx, fc_server) = spawn_mock_firecracker(&fc_sock.path, StatusCode::NO_CONTENT, "");

        let vsock = VsockDevice::new(&vsock_base.path);
        assert_eq!(vsock.host_socket_path(9000), control_sock.path);

        let pool_file = TempSocket::new("fc-pool");
        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let data = vec![0x77u8; SLAB_SIZE_BYTES as usize];
        pool.insert_chain_from_reader("sha256:base", &mut Cursor::new(&data), SLAB_SIZE_BYTES)
            .unwrap();
        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));

        let client = FirecrackerClient::new(&fc_sock.path);
        let ctrl_server = client
            .attach_control_plane("vm-1", &vsock, 9000, daemon)
            .await
            .unwrap();
        fc_server.await.unwrap();

        let captured = rx.await.unwrap();
        assert_eq!(captured.method, Method::PUT);
        assert_eq!(captured.uri, "/vsock");
        assert_eq!(
            captured.body,
            serde_json::json!({
                "guest_cid": 3,
                "uds_path": vsock_base.path.to_str().unwrap(),
            })
        );

        let ctrl_task = tokio::spawn(async move { ctrl_server.run().await.unwrap() });
        let mut guest = ControlPlaneClient::connect(&control_sock.path)
            .await
            .unwrap();
        let lease = guest
            .acquire_chain_lease(AcquireChainLeaseRequest {
                layer_digest: "sha256:base".into(),
                source: None,
            })
            .await
            .unwrap()
            .lease
            .unwrap();
        assert_eq!(lease.lease_id, "vm-1-1");
        assert_eq!(lease.layer_digest, "sha256:base");
        drop(guest);
        ctrl_task.abort();
    }

    #[tokio::test]
    async fn attach_control_plane_cleans_up_socket_if_firecracker_rejects_vsock() {
        let fc_sock = TempSocket::new("fc-vsock-fail");
        let vsock_base = TempSocket::new("vm-vsock-fail");
        let (_rx, fc_server) = spawn_mock_firecracker(
            &fc_sock.path,
            StatusCode::BAD_REQUEST,
            r#"{"fault_message":"vsock already configured"}"#,
        );

        let vsock = VsockDevice::new(&vsock_base.path);
        let expected_ctrl_sock = vsock.host_socket_path(9000);
        let pool_file = TempSocket::new("fc-pool-fail");
        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let daemon = Arc::new(HostDaemon::new(pool, NoopFetcher));
        let client = FirecrackerClient::new(&fc_sock.path);

        let err = client
            .attach_control_plane("vm-1", &vsock, 9000, daemon)
            .await
            .err()
            .unwrap();
        assert!(matches!(err, Error::Api { status: 400, .. }));
        assert!(!expected_ctrl_sock.exists());
        fc_server.await.unwrap();
    }
}

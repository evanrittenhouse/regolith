use std::path::{Path, PathBuf};

use bytes::Bytes;
use http_body_util::{BodyExt, Full};
use hyper::client::conn::http1;
use hyper::header::{ACCEPT, CONNECTION, CONTENT_TYPE, HOST};
use hyper::{Method, Request};
use hyper_util::rt::TokioIo;
use serde::Deserialize;
use tokio::net::UnixStream;

use crate::error::Error;
use crate::pmem::SharedPmem;

/// Async client that attaches a shared read-only `virtio-pmem` device to a Firecracker microVM over its API socket.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct FirecrackerClient {
    firecracker_socket: PathBuf,
    pmem: SharedPmem,
}

#[derive(Deserialize)]
struct FaultResponse {
    fault_message: String,
}

impl FirecrackerClient {
    /// Creates a client targeting `firecracker_socket` for attaching `shared_pmem`.
    pub fn try_new(
        firecracker_socket: impl Into<PathBuf>,
        shared_pmem: SharedPmem,
    ) -> Result<Self, Error> {
        shared_pmem.validate()?;

        Ok(Self {
            firecracker_socket: firecracker_socket.into(),
            pmem: shared_pmem,
        })
    }

    pub fn firecracker_socket(&self) -> &Path {
        &self.firecracker_socket
    }

    pub fn pmem(&self) -> &SharedPmem {
        &self.pmem
    }

    /// Sends `PUT /pmem/{id}` to the Firecracker API socket with `self.pmem` as JSON.
    pub async fn mount_pmem(&self) -> Result<(), Error> {
        let body = serde_json::to_vec(&self.pmem)?;

        let stream = UnixStream::connect(&self.firecracker_socket).await?;
        let (mut sender, conn) = http1::handshake(TokioIo::new(stream)).await?;
        let conn_task = tokio::spawn(conn);

        let request = Request::builder()
            .method(Method::PUT)
            .uri(format!("/pmem/{}", self.pmem.id()))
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
    use std::fs;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use hyper::Response;
    use hyper::StatusCode;
    use hyper::body::Incoming;
    use hyper::server::conn::http1 as server_http1;
    use hyper::service::service_fn;
    use tokio::net::UnixListener;
    use tokio::sync::oneshot;

    use super::*;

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

    #[tokio::test]
    async fn mount_pmem_puts_shared_pmem_to_firecracker_api() {
        let sock = TempSocket::new("ok");
        let (rx, server) = spawn_mock_firecracker(&sock.path, StatusCode::NO_CONTENT, "");

        let pmem = SharedPmem::new("pmem-pool", "/var/cache/erofs/pool.img");
        let client = FirecrackerClient::try_new(&sock.path, pmem).unwrap();

        client.mount_pmem().await.unwrap();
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

        let pmem = SharedPmem::new("pmem0", "/nonexistent.img");
        let client = FirecrackerClient::try_new(&sock.path, pmem).unwrap();

        let err = client.mount_pmem().await.unwrap_err();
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

        let shared = SharedPmem::new("erofs-pool", "/var/cache/erofs/pool.img");
        let client_a = FirecrackerClient::try_new(&sock_a.path, shared.clone()).unwrap();
        let client_b = FirecrackerClient::try_new(&sock_b.path, shared).unwrap();

        tokio::try_join!(client_a.mount_pmem(), client_b.mount_pmem()).unwrap();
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
        let pmem = SharedPmem::new("pmem0", "/var/cache/erofs/pool.img");
        let client = FirecrackerClient::try_new(&sock.path, pmem).unwrap();

        let err = client.mount_pmem().await.unwrap_err();
        assert!(matches!(err, Error::Io(_)));
    }
}

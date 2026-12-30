use std::collections::HashMap;
use std::fs;
use std::path::PathBuf;
use std::sync::{Arc, Mutex};

use foundations::telemetry::log;
use foundations::telemetry::metrics::{Gauge, metrics};
use tokio::net::UnixListener;
use tokio::sync::oneshot;
use tokio::task::JoinHandle;
use tokio_stream::wrappers::UnixListenerStream;
use tonic::transport::Server;
use tonic::{Request, Response, Status};

use super::{CachePolicy, HostDaemon, SecondTouchLru};
use crate::chain_cache::ChainFetcher;
use crate::chain_cache::pmem::SharedPmem;
use crate::error::Error;
use crate::vmm_client::{FirecrackerClient, VsockDevice};

pub mod pb {
    tonic::include_proto!("erofs.admin.v1");
}

pub use pb::{
    AttachVmRequest, AttachVmResponse, ReleaseVmRequest, ReleaseVmResponse, VmType,
    admin_client::AdminClient, admin_server::Admin, admin_server::AdminServer as GrpcAdminServer,
};

#[metrics]
pub mod admin_metrics {
    /// Current number of microVMs attached to the host daemon.
    pub fn attached_vms() -> Gauge;
}

struct AttachedVm {
    shutdown: Option<oneshot::Sender<()>>,
    control_socket: PathBuf,
    task: JoinHandle<()>,
}

/// Host-only gRPC management service for attaching and releasing microVMs.
pub struct AdminService<F, C = SecondTouchLru> {
    daemon: Arc<HostDaemon<F, C>>,
    pmem: SharedPmem,
    vsock_port: u32,
    vms: Mutex<HashMap<String, AttachedVm>>,
}

impl<F: ChainFetcher, C: CachePolicy> AdminService<F, C> {
    pub fn new(daemon: Arc<HostDaemon<F, C>>, pmem: SharedPmem, vsock_port: u32) -> Self {
        Self {
            daemon,
            pmem,
            vsock_port,
            vms: Mutex::new(HashMap::new()),
        }
    }

    pub async fn serve(self, listener: UnixListener) -> Result<(), Error> {
        Server::builder()
            .add_service(GrpcAdminServer::new(self))
            .serve_with_incoming(UnixListenerStream::new(listener))
            .await?;

        Ok(())
    }
}

#[tonic::async_trait]
impl<F: ChainFetcher, C: CachePolicy> Admin for AdminService<F, C> {
    async fn attach_vm(
        &self,
        request: Request<AttachVmRequest>,
    ) -> Result<Response<AttachVmResponse>, Status> {
        let req = request.into_inner();
        if req.vm_id.is_empty() {
            return Err(Status::invalid_argument("vm_id must not be empty"));
        }

        let vm_type = VmType::from_i32(req.vm_type)
            .ok_or_else(|| Status::invalid_argument(format!("unknown vm_type: {}", req.vm_type)))?;
        if vm_type != VmType::Firecracker {
            return Err(Status::invalid_argument("unsupported vm_type"));
        }

        if self.vms.lock().unwrap().contains_key(&req.vm_id) {
            return Err(Status::already_exists(format!(
                "vm {} is already attached",
                req.vm_id
            )));
        }

        let vsock = VsockDevice::new(&req.vsock_uds);
        let control_socket = vsock.host_socket_path(self.vsock_port);
        if let Some(parent) = control_socket.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent).map_err(|err| Status::internal(err.to_string()))?;
        }
        if control_socket.exists() {
            fs::remove_file(&control_socket).map_err(|err| Status::internal(err.to_string()))?;
        }

        let fc = FirecrackerClient::new(&req.api_socket);
        fc.mount_pmem(&self.pmem)
            .await
            .map_err(|err| Status::internal(err.to_string()))?;
        let server = fc
            .attach_control_plane(&req.vm_id, &vsock, self.vsock_port, Arc::clone(&self.daemon))
            .await
            .map_err(|err| Status::internal(err.to_string()))?;

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();
        let vm_id = req.vm_id.clone();
        let task = tokio::spawn(async move {
            if let Err(err) = server
                .run_with_shutdown(async {
                    let _ = shutdown_rx.await;
                })
                .await
            {
                eprintln!("control server for {vm_id} exited with error: {err}");
            }
        });

        if req.start_vm
            && let Err(err) = fc.start_instance().await
        {
            let _ = shutdown_tx.send(());
            let _ = task.await;
            let _ = fs::remove_file(&control_socket);

            return Err(Status::internal(err.to_string()));
        }

        log::debug!(
            "attached VM";
            "vm_id" => &req.vm_id,
            "api_socket" => &req.api_socket,
            "vsock_uds" => &req.vsock_uds,
            "start_vm" => req.start_vm,
        );

        let mut vms = self.vms.lock().unwrap();
        vms.insert(
            req.vm_id,
            AttachedVm {
                shutdown: Some(shutdown_tx),
                control_socket,
                task,
            },
        );
        admin_metrics::attached_vms().set(vms.len() as u64);

        Ok(Response::new(AttachVmResponse {}))
    }

    async fn release_vm(
        &self,
        request: Request<ReleaseVmRequest>,
    ) -> Result<Response<ReleaseVmResponse>, Status> {
        let vm_id = request.into_inner().vm_id;
        if vm_id.is_empty() {
            return Err(Status::invalid_argument("vm_id must not be empty"));
        }

        let attached = {
            let mut vms = self.vms.lock().unwrap();
            let removed = vms.remove(&vm_id);
            admin_metrics::attached_vms().set(vms.len() as u64);
            removed
        };
        if let Some(mut vm) = attached {
            if let Some(tx) = vm.shutdown.take() {
                let _ = tx.send(());
            }
            let _ = vm.task.await;
            let _ = fs::remove_file(&vm.control_socket);
        }

        let released_leases = self.daemon.release_vm(&vm_id) as u64;

        log::debug!(
            "released VM";
            "vm_id" => &vm_id,
            "released_leases" => released_leases,
        );

        Ok(Response::new(ReleaseVmResponse { released_leases }))
    }
}

#[cfg(test)]
mod tests {
    use std::io::Cursor;
    use std::path::Path;
    use std::time::{SystemTime, UNIX_EPOCH};

    use bytes::Bytes;
    use http_body_util::{BodyExt, Full};
    use hyper::body::Incoming;
    use hyper::server::conn::http1;
    use hyper::service::service_fn;
    use hyper::{Response as HttpResponse, StatusCode};
    use hyper_util::rt::TokioIo;
    use tokio::net::UnixStream;
    use tonic::transport::{Endpoint, Uri};

    use super::*;
    use crate::chain_cache::pmem::{PmemPool, SLAB_SIZE_BYTES};
    use crate::snapshotter::proto::{
        AcquireChainLeaseRequest, ControlPlaneClient, OciLayerSource, vsock_host_socket_path,
    };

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
                "/tmp/els-admin-{label}-{}-{nanos}",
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

    fn spawn_mock_firecracker(socket_path: &Path, expected_requests: usize) -> JoinHandle<Vec<String>> {
        let listener = UnixListener::bind(socket_path).unwrap();

        tokio::spawn(async move {
            let paths = Arc::new(Mutex::new(Vec::new()));
            for _ in 0..expected_requests {
                let (stream, _) = listener.accept().await.unwrap();
                let paths = Arc::clone(&paths);
                let svc = service_fn(move |req: hyper::Request<Incoming>| {
                    let paths = Arc::clone(&paths);
                    async move {
                        paths.lock().unwrap().push(req.uri().path().to_owned());
                        let _ = req.into_body().collect().await.unwrap();

                        Ok::<_, hyper::Error>(
                            HttpResponse::builder()
                                .status(StatusCode::NO_CONTENT)
                                .body(Full::new(Bytes::new()))
                                .unwrap(),
                        )
                    }
                });
                http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), svc)
                    .await
                    .unwrap();
            }

            let out = paths.lock().unwrap().clone();
            out
        })
    }

    #[tokio::test]
    async fn attach_and_release_firecracker_vm_via_admin_service() {
        let pool_file = TempPath::new("pool.img");
        let fc_sock = TempPath::new("fc.sock");
        let vsock_base = TempPath::new("vm1.vsock");
        let admin_sock = TempPath::new("admin.sock");
        let control_sock = vsock_host_socket_path(&vsock_base.path, 5252);

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let data = vec![0x55u8; SLAB_SIZE_BYTES as usize];
        pool.insert_chain_from_reader("sha256:base", &mut Cursor::new(&data), SLAB_SIZE_BYTES)
            .unwrap();

        let daemon = Arc::new(HostDaemon::new(Arc::clone(&pool), NoopFetcher));
        let pmem = SharedPmem::try_new("layers", &pool_file.path).unwrap();
        let admin_listener = UnixListener::bind(&admin_sock.path).unwrap();
        let admin_task = tokio::spawn(async move {
            AdminService::new(daemon, pmem, 5252)
                .serve(admin_listener)
                .await
                .unwrap();
        });

        let fc_task = spawn_mock_firecracker(&fc_sock.path, 3);

        let admin_path = admin_sock.path.clone();
        let channel = Endpoint::try_from("http://[::]:50051")
            .unwrap()
            .connect_with_connector(tower::service_fn(move |_: Uri| {
                let p = admin_path.clone();
                async move { UnixStream::connect(p).await }
            }))
            .await
            .unwrap();
        let mut admin = AdminClient::new(channel);

        admin
            .attach_vm(AttachVmRequest {
                vm_id: "vm-1".into(),
                vm_type: VmType::Firecracker as i32,
                api_socket: fc_sock.path.display().to_string(),
                vsock_uds: vsock_base.path.display().to_string(),
                start_vm: true,
            })
            .await
            .unwrap();
        let uris = fc_task.await.unwrap();
        assert_eq!(uris, vec!["/pmem/layers", "/vsock", "/actions"]);
        assert!(control_sock.exists());

        let guest = ControlPlaneClient::connect(&control_sock).await.unwrap();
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
        drop(guest);

        let released = admin
            .release_vm(ReleaseVmRequest {
                vm_id: "vm-1".into(),
            })
            .await
            .unwrap()
            .into_inner();
        assert_eq!(released.released_leases, 1);
        assert!(!control_sock.exists());
        assert!(pool.remove_chain("sha256:base").unwrap());
        assert_eq!(pool.free_slab_count(), 2);

        admin_task.abort();
    }
}

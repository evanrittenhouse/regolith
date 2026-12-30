use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use clap::Parser;
use erofs_layer_share::{
    Admin, AdminService, AttachVmRequest, CachePolicy, ChainFetcher, DaemonSettings,
    GrpcPeerServer, GrpcPeerTransport, HostDaemon, LruCache, MkfsErofsImageMethod, PeerFetcher,
    PeerGossip, PeerTransportMethod, PmemPool, SecondTouchLru, SharedPmem, UpstreamFetcher, VmType,
};
use foundations::service_info;
use foundations::telemetry::{self, TelemetryConfig};
use tokio::net::{TcpListener, UnixListener};
use tonic::Request;

#[derive(Clone)]
struct VmSpec {
    id: String,
    api_socket: PathBuf,
    vsock_uds: PathBuf,
}

impl FromStr for VmSpec {
    type Err = String;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        let mut parts = raw.splitn(3, ':');
        let err = || "expected <id>:<firecracker_api_socket>:<vsock_uds_path>".to_owned();
        let id = parts.next().filter(|s| !s.is_empty()).ok_or_else(err)?;
        let api_socket = parts.next().filter(|s| !s.is_empty()).ok_or_else(err)?;
        let vsock_uds = parts.next().filter(|s| !s.is_empty()).ok_or_else(err)?;

        Ok(Self {
            id: id.to_owned(),
            api_socket: PathBuf::from(api_socket),
            vsock_uds: PathBuf::from(vsock_uds),
        })
    }
}

#[derive(Parser)]
#[command(name = "erofs-host-daemon")]
struct Args {
    #[arg(long)]
    config: Option<PathBuf>,

    #[arg(long, default_value = "/var/lib/erofs-layer-share/pool.img")]
    pool: PathBuf,

    #[arg(long, default_value_t = 1024)]
    pool_size_mib: u64,

    #[arg(long, default_value = "/var/lib/erofs-layer-share/work")]
    work_dir: PathBuf,

    #[arg(long, default_value = "layers")]
    pmem_id: String,

    #[arg(long, default_value_t = 5252)]
    vsock_port: u32,

    #[arg(long, default_value = "/run/erofs-layer-share/admin.sock")]
    admin_socket: PathBuf,

    #[arg(long = "vm", value_name = "ID:API_SOCKET:VSOCK_UDS")]
    vms: Vec<VmSpec>,

    #[arg(long)]
    no_second_touch: bool,
}

async fn run_daemon<F: ChainFetcher, C: CachePolicy>(
    args: Args,
    pmem: SharedPmem,
    daemon: Arc<HostDaemon<F, C>>,
) -> Result<(), Box<dyn Error>> {
    let admin = AdminService::new(daemon, pmem, args.vsock_port);

    for vm in args.vms {
        admin
            .attach_vm(Request::new(AttachVmRequest {
                vm_id: vm.id,
                vm_type: VmType::Firecracker as i32,
                api_socket: vm.api_socket.display().to_string(),
                vsock_uds: vm.vsock_uds.display().to_string(),
                start_vm: false,
            }))
            .await?;
    }

    if let Some(parent) = args
        .admin_socket
        .parent()
        .filter(|p| !p.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)?;
    }
    if args.admin_socket.exists() {
        fs::remove_file(&args.admin_socket)?;
    }
    let admin_listener = UnixListener::bind(&args.admin_socket)?;
    admin.serve(admin_listener).await?;

    Ok(())
}

async fn run_with_cache<C: CachePolicy>(
    args: Args,
    settings: DaemonSettings,
    pool: Arc<PmemPool>,
    pmem: SharedPmem,
    cache: Arc<C>,
) -> Result<(), Box<dyn Error>> {
    match settings.mkfserofs_image_method {
        MkfsErofsImageMethod::OciStream => {
            let fetcher = UpstreamFetcher::new(&args.work_dir)
                .with_image_method(MkfsErofsImageMethod::OciStream);
            if !fetcher.supports_oci_stream() {
                return Err(
                    "mkfserofs-image-method=OciStream requires mkfs.erofs with --oci support (erofs-utils >= 1.9)"
                        .into(),
                );
            }

            let daemon = Arc::new(HostDaemon::with_cache_policy(pool, fetcher, cache));
            run_daemon(args, pmem, daemon).await
        }

        MkfsErofsImageMethod::TarStream => {
            let fetcher = UpstreamFetcher::new(&args.work_dir);
            let daemon = Arc::new(HostDaemon::with_cache_policy(pool, fetcher, cache));
            run_daemon(args, pmem, daemon).await
        }

        MkfsErofsImageMethod::Lazy(gossip_settings) => {
            let gossip = PeerGossip::start(&gossip_settings).await?;
            let upstream = Arc::new(UpstreamFetcher::new(&args.work_dir));

            match gossip_settings.transport {
                PeerTransportMethod::Grpc => {
                    let peer_addr: std::net::SocketAddr = gossip_settings.peer_addr.into();
                    let listener = TcpListener::bind(peer_addr).await?;
                    let peer_server =
                        GrpcPeerServer::new(Arc::clone(&pool), Arc::clone(&upstream));
                    tokio::spawn(async move {
                        if let Err(err) = peer_server.serve(listener).await {
                            eprintln!("peer server exited with error: {err}");
                        }
                    });

                    let fetcher = PeerFetcher::new(
                        Arc::clone(&pool),
                        Arc::clone(&cache),
                        upstream,
                        gossip,
                        GrpcPeerTransport,
                    );
                    let daemon = Arc::new(HostDaemon::with_cache_policy(pool, fetcher, cache));

                    run_daemon(args, pmem, daemon).await
                }
            }
        }
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();

    let settings: DaemonSettings = match &args.config {
        Some(path) => foundations::settings::from_file(path)?,
        None => DaemonSettings::default(),
    };

    let telemetry_driver = telemetry::init(TelemetryConfig {
        service_info: &service_info!(),
        settings: &settings.telemetry,
        custom_server_routes: vec![],
    })?;
    tokio::spawn(telemetry_driver);

    let pool_size_bytes = args
        .pool_size_mib
        .checked_mul(1024 * 1024)
        .ok_or("pool size overflow")?;

    if let Some(parent) = args.pool.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::create_dir_all(&args.work_dir)?;

    let pool = Arc::new(PmemPool::create(&args.pool, pool_size_bytes)?);
    let pmem = SharedPmem::try_new(&args.pmem_id, &args.pool)?;

    if args.no_second_touch {
        run_with_cache(args, settings, pool, pmem, Arc::new(LruCache::default())).await
    } else {
        run_with_cache(
            args,
            settings,
            pool,
            pmem,
            Arc::new(SecondTouchLru::default()),
        )
        .await
    }
}

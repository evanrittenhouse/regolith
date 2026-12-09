use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use clap::Parser;
use erofs_layer_share::{
    CachePolicy, ChainFetcher, DaemonSettings, FirecrackerClient, HostDaemon, LruCache, OciFetcher,
    PmemPool, SecondTouchLru, SharedPmem, VsockDevice,
};
use tokio::io::{self, AsyncBufReadExt, BufReader};
use tokio::task::JoinSet;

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

    #[arg(long = "vm", value_name = "ID:API_SOCKET:VSOCK_UDS")]
    vms: Vec<VmSpec>,

    #[arg(long)]
    stdin_vms: bool,

    #[arg(long)]
    no_second_touch: bool,
}

async fn attach_vm<F: ChainFetcher, C: CachePolicy>(
    vm: VmSpec,
    pmem: &SharedPmem,
    vsock_port: u32,
    daemon: Arc<HostDaemon<F, C>>,
    servers: &mut JoinSet<()>,
) -> Result<(), Box<dyn Error>> {
    let vsock = VsockDevice::new(&vm.vsock_uds);
    let control_socket = vsock.host_socket_path(vsock_port);
    if let Some(parent) = control_socket.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    if control_socket.exists() {
        fs::remove_file(&control_socket)?;
    }

    let fc = FirecrackerClient::new(&vm.api_socket);
    fc.mount_pmem(pmem).await?;
    let server = fc
        .attach_control_plane(&vm.id, &vsock, vsock_port, daemon)
        .await?;

    let vm_id = vm.id;
    servers.spawn(async move {
        if let Err(err) = server.run().await {
            eprintln!("control server for {vm_id} exited with error: {err}");
        }
    });

    Ok(())
}

async fn run_daemon<F: ChainFetcher, C: CachePolicy>(
    args: Args,
    pmem: SharedPmem,
    daemon: Arc<HostDaemon<F, C>>,
) -> Result<(), Box<dyn Error>> {
    let mut servers = JoinSet::new();

    for vm in args.vms {
        attach_vm(vm, &pmem, args.vsock_port, Arc::clone(&daemon), &mut servers).await?;
    }

    if args.stdin_vms {
        let mut lines = BufReader::new(io::stdin()).lines();
        while let Some(line) = lines.next_line().await? {
            let trimmed = line.trim();
            if trimmed.is_empty() {
                continue;
            }

            let vm: VmSpec = trimmed.parse()?;
            let id = vm.id.clone();
            attach_vm(vm, &pmem, args.vsock_port, Arc::clone(&daemon), &mut servers).await?;
            println!("attached {id}");
        }
    }

    while let Some(res) = servers.join_next().await {
        res?;
    }

    Ok(())
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    if args.vms.is_empty() && !args.stdin_vms {
        return Err("provide at least one --vm or pass --stdin-vms".into());
    }

    let _settings: DaemonSettings = match &args.config {
        Some(path) => foundations::settings::from_file(path)?,
        None => DaemonSettings::default(),
    };

    let pool_size_bytes = args
        .pool_size_mib
        .checked_mul(1024 * 1024)
        .ok_or("pool size overflow")?;

    if let Some(parent) = args.pool.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::create_dir_all(&args.work_dir)?;

    let pool = Arc::new(PmemPool::create(&args.pool, pool_size_bytes)?);
    let fetcher = OciFetcher::new(&args.work_dir);
    let pmem = SharedPmem::try_new(&args.pmem_id, &args.pool)?;

    if args.no_second_touch {
        let daemon = Arc::new(HostDaemon::with_cache_policy(
            pool,
            fetcher,
            LruCache::default(),
        ));
        run_daemon(args, pmem, daemon).await
    } else {
        let daemon = Arc::new(HostDaemon::with_cache_policy(
            pool,
            fetcher,
            SecondTouchLru::default(),
        ));
        run_daemon(args, pmem, daemon).await
    }
}

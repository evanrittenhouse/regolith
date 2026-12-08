use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;

use clap::Parser;
use erofs_layer_share::{
    FirecrackerClient, HostDaemon, OciFetcher, PmemPool, SharedPmem, VsockDevice,
};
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

    #[arg(
        long = "vm",
        required = true,
        value_name = "ID:API_SOCKET:VSOCK_UDS"
    )]
    vms: Vec<VmSpec>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();
    let pool_size_bytes = args
        .pool_size_mib
        .checked_mul(1024 * 1024)
        .ok_or("pool size overflow")?;

    if let Some(parent) = args.pool.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }
    fs::create_dir_all(&args.work_dir)?;

    let pool = Arc::new(PmemPool::create(&args.pool, pool_size_bytes)?);
    let daemon = Arc::new(HostDaemon::new(pool, OciFetcher::new(&args.work_dir)));
    let pmem = SharedPmem::try_new(&args.pmem_id, &args.pool)?;

    let mut servers = JoinSet::new();
    for vm in args.vms {
        let vsock = VsockDevice::new(&vm.vsock_uds);
        let control_socket = vsock.host_socket_path(args.vsock_port);
        if let Some(parent) = control_socket.parent().filter(|p| !p.as_os_str().is_empty()) {
            fs::create_dir_all(parent)?;
        }
        if control_socket.exists() {
            fs::remove_file(&control_socket)?;
        }

        let fc = FirecrackerClient::new(&vm.api_socket);
        fc.mount_pmem(&pmem).await?;
        let server = fc
            .attach_control_plane(&vm.id, &vsock, args.vsock_port, Arc::clone(&daemon))
            .await?;

        let vm_id = vm.id;
        servers.spawn(async move {
            if let Err(err) = server.run().await {
                eprintln!("control server for {vm_id} exited with error: {err}");
            }
        });
    }

    while let Some(res) = servers.join_next().await {
        res?;
    }

    Ok(())
}

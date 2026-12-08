use std::env;
use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use containerd_snapshots::tonic::transport::Server;
use erofs_layer_share::ErofsSnapshotter;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;

const DEFAULT_SOCKET_PATH: &str = "/run/erofs-layer-share/snapshotter.sock";
const DEFAULT_VSOCK_PORT: u32 = 5252;

struct Config {
    socket: PathBuf,
    root: Option<PathBuf>,
    pmem_device: Option<PathBuf>,
    vsock_port: u32,
    control_socket: Option<PathBuf>,
}

impl Config {
    fn from_args() -> Result<Self, Box<dyn Error>> {
        let mut config = Self {
            socket: PathBuf::from(DEFAULT_SOCKET_PATH),
            root: None,
            pmem_device: None,
            vsock_port: DEFAULT_VSOCK_PORT,
            control_socket: None,
        };

        let mut args = env::args().skip(1);
        while let Some(arg) = args.next() {
            let value = args
                .next()
                .ok_or_else(|| format!("missing value for {arg}"))?;

            match arg.as_str() {
                "--socket" => config.socket = PathBuf::from(value),
                "--root" => config.root = Some(PathBuf::from(value)),
                "--pmem" => config.pmem_device = Some(PathBuf::from(value)),
                "--vsock-port" => config.vsock_port = value.parse()?,
                "--control-socket" => config.control_socket = Some(PathBuf::from(value)),
                other => return Err(format!("unknown argument: {other}").into()),
            }
        }

        Ok(config)
    }
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let config = Config::from_args()?;

    let mut snapshotter = match config.control_socket {
        Some(path) => ErofsSnapshotter::connect_unix(path).await?,
        None => ErofsSnapshotter::connect(config.vsock_port).await?,
    };

    if let Some(root) = config.root {
        snapshotter = snapshotter.with_root(root);
    }

    if let Some(pmem_device) = config.pmem_device {
        snapshotter = snapshotter.with_pmem_device(pmem_device);
    }

    if let Some(parent) = config.socket.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }

    if config.socket.exists() {
        fs::remove_file(&config.socket)?;
    }

    let listener = UnixListener::bind(&config.socket)?;

    Server::builder()
        .add_service(containerd_snapshots::server(Arc::new(snapshotter)))
        .serve_with_incoming(UnixListenerStream::new(listener))
        .await?;

    Ok(())
}

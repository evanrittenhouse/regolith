use std::error::Error;
use std::fs;
use std::path::PathBuf;
use std::sync::Arc;

use clap::Parser;
use containerd_snapshots::tonic::transport::Server;
use erofs_layer_share::RegolithSnapshotter;
use tokio::net::UnixListener;
use tokio_stream::wrappers::UnixListenerStream;

#[derive(Parser)]
#[command(name = "erofs-snapshotter")]
struct Args {
    #[arg(long, default_value = "/run/erofs-layer-share/snapshotter.sock")]
    socket: PathBuf,

    #[arg(long)]
    root: Option<PathBuf>,

    #[arg(long)]
    pmem: Option<PathBuf>,

    #[arg(long, default_value_t = 5252)]
    vsock_port: u32,

    #[arg(long)]
    control_socket: Option<PathBuf>,
}

#[tokio::main]
async fn main() -> Result<(), Box<dyn Error>> {
    let args = Args::parse();

    let mut snapshotter = match args.control_socket {
        Some(path) => RegolithSnapshotter::connect_unix(path).await?,
        None => RegolithSnapshotter::connect(args.vsock_port).await?,
    };

    if let Some(root) = args.root {
        snapshotter = snapshotter.with_root(root);
    }

    if let Some(pmem) = args.pmem {
        snapshotter = snapshotter.with_pmem_device(pmem);
    }

    if let Some(parent) = args.socket.parent().filter(|p| !p.as_os_str().is_empty()) {
        fs::create_dir_all(parent)?;
    }

    if args.socket.exists() {
        fs::remove_file(&args.socket)?;
    }

    let listener = UnixListener::bind(&args.socket)?;

    Server::builder()
        .add_service(containerd_snapshots::server(Arc::new(snapshotter)))
        .serve_with_incoming(UnixListenerStream::new(listener))
        .await?;

    Ok(())
}

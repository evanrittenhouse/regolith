pub mod proto;

pub use proto::{
    ChainLease, ControlPlaneClient, ControlRequest, ControlResponse, LinearSegment,
    vsock_host_socket_path,
};

use std::collections::HashMap;
use std::vec::IntoIter;

use containerd_snapshots::api::types::Mount;
use containerd_snapshots::tonic;
use containerd_snapshots::{Info, Snapshotter, Usage};
use tokio::sync::Mutex;
use tokio_stream::Iter;

use crate::error::Error;

/// Custom EROFS-based snapshotter that runs in the guest. It uses a [`ControlPlaneClient`] to send messages
/// over AF_VSOCK to the host daemon.
pub struct ErofsSnapshotter {
    _client: Mutex<ControlPlaneClient>,
}

impl ErofsSnapshotter {
    pub async fn connect(vsock_port: u32) -> Result<Self, Error> {
        #[cfg(target_os = "linux")]
        {
            let client = ControlPlaneClient::connect_vsock(vsock_port).await?;

            return Ok(Self {
                _client: Mutex::new(client),
            });
        }

        #[cfg(not(target_os = "linux"))]
        {
            let _ = vsock_port;

            Err(Error::Io(std::io::Error::new(
                std::io::ErrorKind::Unsupported,
                "AF_VSOCK is only supported on Linux",
            )))
        }
    }
}

#[tonic::async_trait]
impl Snapshotter for ErofsSnapshotter {
    type Error = tonic::Status;
    type InfoStream = Iter<IntoIter<Result<Info, Self::Error>>>;

    async fn stat(&self, _key: String) -> Result<Info, Self::Error> {
        todo!()
    }

    async fn update(
        &self,
        _info: Info,
        _fieldpaths: Option<Vec<String>>,
    ) -> Result<Info, Self::Error> {
        todo!()
    }

    async fn usage(&self, _key: String) -> Result<Usage, Self::Error> {
        todo!()
    }

    async fn mounts(&self, _key: String) -> Result<Vec<Mount>, Self::Error> {
        todo!()
    }

    async fn prepare(
        &self,
        _key: String,
        _parent: String,
        _labels: HashMap<String, String>,
    ) -> Result<Vec<Mount>, Self::Error> {
        todo!()
    }

    async fn view(
        &self,
        _key: String,
        _parent: String,
        _labels: HashMap<String, String>,
    ) -> Result<Vec<Mount>, Self::Error> {
        todo!()
    }

    async fn commit(
        &self,
        _name: String,
        _key: String,
        _labels: HashMap<String, String>,
    ) -> Result<(), Self::Error> {
        todo!()
    }

    async fn remove(&self, _key: String) -> Result<(), Self::Error> {
        todo!()
    }

    async fn list(
        &self,
        _snapshotter: String,
        _filters: Vec<String>,
    ) -> Result<Self::InfoStream, Self::Error> {
        todo!()
    }
}

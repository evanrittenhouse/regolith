//! Control-plane logic that the guest-side Snapshotter uses to communicate with the host-side daemon.

use std::ffi::OsString;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use tokio::net::UnixStream;
use tonic::Status;
use tonic::transport::{Channel, Endpoint, Uri};
use tower::service_fn;

use crate::error::Error;

pub mod pb {
    tonic::include_proto!("erofs.control.v1");
}

pub use pb::{
    AcquireChainLeaseRequest, AcquireChainLeaseResponse, OciLayerSource, ReleaseChainLeaseRequest,
    ReleaseChainLeaseResponse,
};

/// Standard Linux block-device sector size used by `dm-linear` tables.
pub const SECTOR_SIZE: u64 = 512;

/// Minimum alignment in bytes required for `dm-linear` FS-DAX mappings (4 KiB page).
pub const DAX_ALIGN_BYTES: u64 = 4096;

/// Minimum alignment in 512-byte sectors required for `dm-linear` FS-DAX mappings.
pub const DAX_ALIGN_SECTORS: u64 = DAX_ALIGN_BYTES / SECTOR_SIZE;

/// A single `dm-linear` segment mapping a logical sector range onto the shared `pmem` pool.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LinearSegment {
    pub logical_start_sector: u64,
    pub sector_count: u64,
    pub physical_start_sector: u64,
}

impl LinearSegment {
    /// Validates that this segment is non-empty, 4 KiB-aligned for FS-DAX, and does not overflow.
    pub fn validate(&self) -> Result<(), Error> {
        if self.sector_count == 0 {
            return Err(Error::InvalidLease(
                "segment sector_count must be > 0".into(),
            ));
        }
        if self.logical_start_sector % DAX_ALIGN_SECTORS != 0
            || self.sector_count % DAX_ALIGN_SECTORS != 0
            || self.physical_start_sector % DAX_ALIGN_SECTORS != 0
        {
            return Err(Error::InvalidLease(format!(
                "segment offsets and lengths must be {DAX_ALIGN_BYTES}-byte ({DAX_ALIGN_SECTORS}-sector) aligned for DAX"
            )));
        }
        if self
            .logical_start_sector
            .checked_add(self.sector_count)
            .is_none()
            || self
                .physical_start_sector
                .checked_add(self.sector_count)
                .is_none()
        {
            return Err(Error::InvalidLease("segment sector range overflow".into()));
        }

        Ok(())
    }

    /// Formats this segment as a `dmsetup` `linear` table line targeting `backing_device`.
    pub fn to_dm_table_line(&self, backing_device: &str) -> String {
        format!(
            "{} {} linear {} {}",
            self.logical_start_sector,
            self.sector_count,
            backing_device,
            self.physical_start_sector
        )
    }
}

impl From<LinearSegment> for pb::LinearSegment {
    fn from(seg: LinearSegment) -> Self {
        Self {
            logical_start_sector: seg.logical_start_sector,
            sector_count: seg.sector_count,
            physical_start_sector: seg.physical_start_sector,
        }
    }
}

impl From<pb::LinearSegment> for LinearSegment {
    fn from(seg: pb::LinearSegment) -> Self {
        Self {
            logical_start_sector: seg.logical_start_sector,
            sector_count: seg.sector_count,
            physical_start_sector: seg.physical_start_sector,
        }
    }
}

/// Host-issued lease granting a microVM read-only access to a layer in the `pmem` pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ChainLease {
    pub lease_id: String,
    pub layer_digest: String,
    pub size_bytes: u64,
    pub segments: Vec<LinearSegment>,
}

impl ChainLease {
    /// Validates lease metadata, segment DAX alignment, logical contiguity, and backing capacity.
    pub fn validate(&self) -> Result<(), Error> {
        if self.lease_id.is_empty() {
            return Err(Error::InvalidLease("lease_id must not be empty".into()));
        }
        if self.layer_digest.is_empty() {
            return Err(Error::InvalidLease(
                "layer_digest must not be empty".into(),
            ));
        }
        if self.size_bytes == 0 {
            return Err(Error::InvalidLease("size_bytes must be > 0".into()));
        }
        if self.segments.is_empty() {
            return Err(Error::InvalidLease("segments must not be empty".into()));
        }

        let mut expected_logical_sector = 0u64;
        for seg in &self.segments {
            seg.validate()?;
            if seg.logical_start_sector != expected_logical_sector {
                return Err(Error::InvalidLease(format!(
                    "non-contiguous logical sector: expected {expected_logical_sector}, got {}",
                    seg.logical_start_sector
                )));
            }
            expected_logical_sector = expected_logical_sector
                .checked_add(seg.sector_count)
                .ok_or_else(|| Error::InvalidLease("logical sector total overflow".into()))?;
        }

        let mapped_bytes = expected_logical_sector
            .checked_mul(SECTOR_SIZE)
            .ok_or_else(|| Error::InvalidLease("mapped byte length overflow".into()))?;
        if mapped_bytes < self.size_bytes {
            return Err(Error::InvalidLease(format!(
                "mapped bytes ({mapped_bytes}) smaller than size_bytes ({})",
                self.size_bytes
            )));
        }

        Ok(())
    }

    /// Formats the complete `dmsetup` `linear` table for `backing_device` (e.g. `"/dev/pmem0"`).
    pub fn to_dm_table(&self, backing_device: &str) -> String {
        self.segments
            .iter()
            .map(|seg| seg.to_dm_table_line(backing_device))
            .collect::<Vec<_>>()
            .join("\n")
    }
}

impl From<ChainLease> for pb::ChainLease {
    fn from(lease: ChainLease) -> Self {
        Self {
            lease_id: lease.lease_id,
            layer_digest: lease.layer_digest,
            size_bytes: lease.size_bytes,
            segments: lease.segments.into_iter().map(Into::into).collect(),
        }
    }
}

impl From<pb::ChainLease> for ChainLease {
    fn from(lease: pb::ChainLease) -> Self {
        Self {
            lease_id: lease.lease_id,
            layer_digest: lease.layer_digest,
            size_bytes: lease.size_bytes,
            segments: lease.segments.into_iter().map(Into::into).collect(),
        }
    }
}

/// Computes the Firecracker host-side Unix socket path (`{vsock_uds}_{port}`) for guest-initiated
/// vsock connections to host CID 2 on `port`.
pub fn vsock_host_socket_path(vsock_uds: impl AsRef<Path>, port: u32) -> PathBuf {
    let mut os = OsString::from(vsock_uds.as_ref().as_os_str());
    os.push(format!("_{port}"));

    PathBuf::from(os)
}

/// Async gRPC client for sending control-plane requests to the host daemon.
///
/// Use [`ControlPlaneClient::connect_vsock`] inside a Linux Firecracker microVM to connect to the
/// host (CID 2) over `AF_VSOCK`, or [`ControlPlaneClient::connect`] for a Unix domain socket.
#[derive(Clone)]
pub struct ControlPlaneClient {
    inner: pb::control_plane_client::ControlPlaneClient<Channel>,
}

impl ControlPlaneClient {
    /// Connects to a host-side control-plane Unix domain socket over gRPC.
    pub async fn connect(socket_path: impl AsRef<Path>) -> Result<Self, Error> {
        let path = socket_path.as_ref().to_path_buf();
        let channel = Endpoint::try_from("http://[::]:50051")?
            .connect_with_connector(service_fn(move |_: Uri| {
                let path = path.clone();
                async move { UnixStream::connect(path).await }
            }))
            .await?;

        Ok(Self {
            inner: pb::control_plane_client::ControlPlaneClient::new(channel),
        })
    }

    /// Connects from inside a Linux Firecracker microVM to the host (`VMADDR_CID_HOST = 2`)
    /// on `port` via `AF_VSOCK` over gRPC.
    #[cfg(target_os = "linux")]
    pub async fn connect_vsock(port: u32) -> Result<Self, Error> {
        Self::connect_vsock_cid(libc::VMADDR_CID_HOST, port).await
    }

    /// Connects to an arbitrary vsock `cid` and `port` on Linux over gRPC.
    #[cfg(target_os = "linux")]
    pub async fn connect_vsock_cid(cid: u32, port: u32) -> Result<Self, Error> {
        let channel = Endpoint::try_from("http://[::]:50051")?
            .connect_with_connector(service_fn(move |_: Uri| async move {
                vsock_transport::VsockStream::connect(cid, port).await
            }))
            .await?;

        Ok(Self {
            inner: pb::control_plane_client::ControlPlaneClient::new(channel),
        })
    }

    pub async fn acquire_chain_lease(
        &self,
        request: AcquireChainLeaseRequest,
    ) -> Result<AcquireChainLeaseResponse, Status> {
        let mut client = self.inner.clone();
        let resp = client.acquire_chain_lease(request).await?;

        Ok(resp.into_inner())
    }

    pub async fn release_chain_lease(
        &self,
        request: ReleaseChainLeaseRequest,
    ) -> Result<ReleaseChainLeaseResponse, Status> {
        let mut client = self.inner.clone();
        let resp = client.release_chain_lease(request).await?;

        Ok(resp.into_inner())
    }
}

#[cfg(target_os = "linux")]
mod vsock_transport {
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};
    use std::pin::Pin;
    use std::task::{Context, Poll, ready};

    use tokio::io::unix::AsyncFd;
    use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

    pub(super) struct VsockStream(AsyncFd<OwnedFd>);

    impl VsockStream {
        pub(super) async fn connect(cid: u32, port: u32) -> io::Result<Self> {
            let raw_fd = unsafe {
                libc::socket(
                    libc::AF_VSOCK,
                    libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                    0,
                )
            };
            if raw_fd < 0 {
                return Err(io::Error::last_os_error());
            }
            let fd = unsafe { OwnedFd::from_raw_fd(raw_fd) };

            let mut addr: libc::sockaddr_vm = unsafe { std::mem::zeroed() };
            addr.svm_family = libc::AF_VSOCK as libc::sa_family_t;
            addr.svm_port = port;
            addr.svm_cid = cid;

            let ret = unsafe {
                libc::connect(
                    fd.as_raw_fd(),
                    (&addr as *const libc::sockaddr_vm).cast::<libc::sockaddr>(),
                    std::mem::size_of::<libc::sockaddr_vm>() as libc::socklen_t,
                )
            };

            if ret == 0 {
                return Ok(Self(AsyncFd::new(fd)?));
            }

            let err = io::Error::last_os_error();
            if err.raw_os_error() != Some(libc::EINPROGRESS) {
                return Err(err);
            }

            let async_fd = AsyncFd::new(fd)?;
            let _guard = async_fd.writable().await?;

            let mut so_err: libc::c_int = 0;
            let mut len = std::mem::size_of::<libc::c_int>() as libc::socklen_t;
            let opt_ret = unsafe {
                libc::getsockopt(
                    async_fd.get_ref().as_raw_fd(),
                    libc::SOL_SOCKET,
                    libc::SO_ERROR,
                    (&mut so_err as *mut libc::c_int).cast::<libc::c_void>(),
                    &mut len,
                )
            };
            if opt_ret < 0 {
                return Err(io::Error::last_os_error());
            }
            if so_err != 0 {
                return Err(io::Error::from_raw_os_error(so_err));
            }

            Ok(Self(async_fd))
        }
    }

    impl AsyncRead for VsockStream {
        fn poll_read(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &mut ReadBuf<'_>,
        ) -> Poll<io::Result<()>> {
            loop {
                let mut guard = ready!(self.0.poll_read_ready(cx))?;
                let unfilled = buf.initialize_unfilled();
                match guard.try_io(|inner| {
                    let n = unsafe {
                        libc::read(
                            inner.get_ref().as_raw_fd(),
                            unfilled.as_mut_ptr().cast::<libc::c_void>(),
                            unfilled.len(),
                        )
                    };
                    if n < 0 {
                        Err(io::Error::last_os_error())
                    } else {
                        Ok(n as usize)
                    }
                }) {
                    Ok(Ok(n)) => {
                        buf.advance(n);
                        return Poll::Ready(Ok(()));
                    }
                    Ok(Err(err)) => return Poll::Ready(Err(err)),
                    Err(_would_block) => continue,
                }
            }
        }
    }

    impl AsyncWrite for VsockStream {
        fn poll_write(
            self: Pin<&mut Self>,
            cx: &mut Context<'_>,
            buf: &[u8],
        ) -> Poll<io::Result<usize>> {
            loop {
                let mut guard = ready!(self.0.poll_write_ready(cx))?;
                match guard.try_io(|inner| {
                    let n = unsafe {
                        libc::send(
                            inner.get_ref().as_raw_fd(),
                            buf.as_ptr().cast::<libc::c_void>(),
                            buf.len(),
                            libc::MSG_NOSIGNAL,
                        )
                    };
                    if n < 0 {
                        Err(io::Error::last_os_error())
                    } else {
                        Ok(n as usize)
                    }
                }) {
                    Ok(result) => return Poll::Ready(result),
                    Err(_would_block) => continue,
                }
            }
        }

        fn poll_flush(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            Poll::Ready(Ok(()))
        }

        fn poll_shutdown(self: Pin<&mut Self>, _cx: &mut Context<'_>) -> Poll<io::Result<()>> {
            let ret = unsafe { libc::shutdown(self.0.get_ref().as_raw_fd(), libc::SHUT_WR) };
            if ret < 0 {
                let err = io::Error::last_os_error();
                if err.raw_os_error() != Some(libc::ENOTCONN) {
                    return Poll::Ready(Err(err));
                }
            }

            Poll::Ready(Ok(()))
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn formats_multi_segment_dm_linear_table() {
        let lease = ChainLease {
            lease_id: "lease-1".into(),
            layer_digest: "sha256:abc".into(),
            size_bytes: 5 * 1024 * 1024,
            segments: vec![
                LinearSegment {
                    logical_start_sector: 0,
                    sector_count: 4096,
                    physical_start_sector: 16384,
                },
                LinearSegment {
                    logical_start_sector: 4096,
                    sector_count: 8192,
                    physical_start_sector: 4096,
                },
            ],
        };

        lease.validate().unwrap();
        assert_eq!(
            lease.to_dm_table("/dev/pmem0"),
            "0 4096 linear /dev/pmem0 16384\n4096 8192 linear /dev/pmem0 4096"
        );
    }

    #[test]
    fn rejects_unaligned_or_non_contiguous_segments() {
        let unaligned = LinearSegment {
            logical_start_sector: 0,
            sector_count: 4, // 2 KiB, not 4 KiB DAX-aligned
            physical_start_sector: 0,
        };
        assert!(matches!(unaligned.validate(), Err(Error::InvalidLease(_))));

        let gap_lease = ChainLease {
            lease_id: "lease-1".into(),
            layer_digest: "sha256:abc".into(),
            size_bytes: 4096,
            segments: vec![
                LinearSegment {
                    logical_start_sector: 0,
                    sector_count: 8,
                    physical_start_sector: 0,
                },
                LinearSegment {
                    logical_start_sector: 16,
                    sector_count: 8,
                    physical_start_sector: 32,
                },
            ],
        };
        assert!(matches!(gap_lease.validate(), Err(Error::InvalidLease(_))));
    }

    #[test]
    fn builds_firecracker_vsock_host_socket_path() {
        assert_eq!(
            vsock_host_socket_path("/run/fc/vm-1.vsock", 9000),
            PathBuf::from("/run/fc/vm-1.vsock_9000")
        );
    }
}

use std::ffi::OsString;
use std::future::Future;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::net::{UnixListener, UnixStream};

use crate::error::Error;

/// Standard Linux block-device sector size used by `dm-linear` tables.
pub const SECTOR_SIZE: u64 = 512;

/// Minimum alignment in bytes required for `dm-linear` FS-DAX mappings (4 KiB page).
pub const DAX_ALIGN_BYTES: u64 = 4096;

/// Minimum alignment in 512-byte sectors required for `dm-linear` FS-DAX mappings.
pub const DAX_ALIGN_SECTORS: u64 = DAX_ALIGN_BYTES / SECTOR_SIZE;

const MAX_FRAME_BYTES: usize = 64 * 1024;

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

/// Host-issued lease granting a microVM read-only access to a `ChainID` slice in the `pmem` pool.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct SliceLease {
    pub lease_id: String,
    pub chain_id: String,
    pub size_bytes: u64,
    pub segments: Vec<LinearSegment>,
}

impl SliceLease {
    /// Validates lease metadata, segment DAX alignment, logical contiguity, and backing capacity.
    pub fn validate(&self) -> Result<(), Error> {
        if self.lease_id.is_empty() {
            return Err(Error::InvalidLease("lease_id must not be empty".into()));
        }
        if self.chain_id.is_empty() {
            return Err(Error::InvalidLease("chain_id must not be empty".into()));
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

/// Guest-to-host control-plane request sent over Firecracker vsock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum ControlRequest {
    /// Requests a read-only `pmem` lease and `dm-linear` table for `chain_id`.
    AcquireSlice { chain_id: String },
    /// Releases a previously acquired lease so the host can reclaim its slabs once unreferenced.
    ReleaseSlice { lease_id: String },
}

/// Host-to-guest control-plane response sent over Firecracker vsock.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "status", rename_all = "snake_case")]
pub enum ControlResponse {
    /// Lease granted; guest can construct the `dm-linear` device and mount EROFS with DAX.
    Acquired(SliceLease),
    /// Lease released.
    Released,
    /// The requested `chain_id` is not available in the host `pmem` pool.
    NotFound { chain_id: String },
    /// The request failed on the host.
    Error { message: String },
}

/// Returns the Firecracker host-side Unix socket path (`{vsock_uds}_{port}`) for guest-initiated
/// vsock connections to `port`.
pub fn vsock_host_socket_path(vsock_uds: impl AsRef<Path>, port: u32) -> PathBuf {
    let mut os: OsString = vsock_uds.as_ref().as_os_str().to_os_string();
    os.push(format!("_{port}"));
    PathBuf::from(os)
}

/// Host-side handler backing control-plane requests from microVMs.
///
/// `vm_id` is supplied by the host listener bound to that microVM's vsock socket, so guests
/// cannot spoof another microVM's identity.
pub trait ControlHandler: Send + Sync + 'static {
    fn acquire_slice(
        &self,
        vm_id: &str,
        chain_id: &str,
    ) -> impl Future<Output = ControlResponse> + Send;

    fn release_slice(
        &self,
        vm_id: &str,
        lease_id: &str,
    ) -> impl Future<Output = ControlResponse> + Send;
}

/// Host-side control-plane listener bound to a single microVM's Firecracker vsock Unix socket.
pub struct VmControlServer<H> {
    vm_id: Arc<str>,
    listener: UnixListener,
    handler: Arc<H>,
}

impl<H: ControlHandler> VmControlServer<H> {
    /// Binds a listener at `socket_path` (typically `vsock_host_socket_path(uds, port)`).
    pub fn bind(
        vm_id: impl Into<String>,
        socket_path: impl AsRef<Path>,
        handler: Arc<H>,
    ) -> Result<Self, Error> {
        let listener = UnixListener::bind(socket_path)?;
        Ok(Self {
            vm_id: Arc::from(vm_id.into()),
            listener,
            handler,
        })
    }

    /// Accepts one connection and serves newline-delimited JSON requests until the peer disconnects.
    pub async fn accept_one(&self) -> Result<(), Error> {
        let (stream, _) = self.listener.accept().await?;
        serve_connection(stream, Arc::clone(&self.vm_id), Arc::clone(&self.handler)).await
    }

    /// Continuously accepts connections from the microVM, spawning a task per connection.
    pub async fn run(&self) -> Result<(), Error> {
        loop {
            let (stream, _) = self.listener.accept().await?;
            let vm_id = Arc::clone(&self.vm_id);
            let handler = Arc::clone(&self.handler);
            tokio::spawn(async move {
                let _ = serve_connection(stream, vm_id, handler).await;
            });
        }
    }
}

async fn serve_connection<H: ControlHandler>(
    stream: UnixStream,
    vm_id: Arc<str>,
    handler: Arc<H>,
) -> Result<(), Error> {
    let transport = ControlTransport::Unix(stream);
    let mut read_buf = Vec::new();
    while let Some(line) = read_line_frame(&transport, &mut read_buf).await? {
        let response = match serde_json::from_slice::<ControlRequest>(&line) {
            Ok(ControlRequest::AcquireSlice { chain_id }) if chain_id.is_empty() => {
                ControlResponse::Error {
                    message: "chain_id must not be empty".into(),
                }
            }

            Ok(ControlRequest::ReleaseSlice { lease_id }) if lease_id.is_empty() => {
                ControlResponse::Error {
                    message: "lease_id must not be empty".into(),
                }
            }

            Ok(ControlRequest::AcquireSlice { chain_id }) => {
                let resp = handler.acquire_slice(&vm_id, &chain_id).await;
                if let ControlResponse::Acquired(ref lease) = resp
                    && let Err(err) = lease.validate()
                {
                    ControlResponse::Error {
                        message: err.to_string(),
                    }
                } else {
                    resp
                }
            }

            Ok(ControlRequest::ReleaseSlice { lease_id }) => {
                handler.release_slice(&vm_id, &lease_id).await
            }

            Err(err) => ControlResponse::Error {
                message: format!("invalid control request: {err}"),
            },
        };

        let mut payload = serde_json::to_vec(&response)?;
        payload.push(b'\n');
        write_all(&transport, &payload).await?;
    }
    Ok(())
}

/// Async client for sending control-plane requests to the host daemon.
///
/// Use [`ControlClient::connect_vsock`] inside a Linux Firecracker microVM to connect to the host
/// over `AF_VSOCK` (CID 2), or [`ControlClient::connect`] to connect directly to a Unix socket.
pub struct ControlClient {
    transport: ControlTransport,
    read_buf: Vec<u8>,
}

enum ControlTransport {
    Unix(UnixStream),
    #[cfg(target_os = "linux")]
    Vsock(vsock_transport::VsockStream),
}

impl ControlTransport {
    async fn read_chunk(&self, buf: &mut [u8]) -> Result<usize, io::Error> {
        match self {
            Self::Unix(stream) => loop {
                stream.readable().await?;
                match stream.try_read(buf) {
                    Ok(n) => return Ok(n),
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(err) => return Err(err),
                }
            },
            #[cfg(target_os = "linux")]
            Self::Vsock(stream) => stream.read_chunk(buf).await,
        }
    }

    async fn write_chunk(&self, buf: &[u8]) -> Result<usize, io::Error> {
        match self {
            Self::Unix(stream) => loop {
                stream.writable().await?;
                match stream.try_write(buf) {
                    Ok(n) => return Ok(n),
                    Err(err) if err.kind() == io::ErrorKind::WouldBlock => continue,
                    Err(err) => return Err(err),
                }
            },
            #[cfg(target_os = "linux")]
            Self::Vsock(stream) => stream.write_chunk(buf).await,
        }
    }
}

impl ControlClient {
    /// Connects to a host-side control-plane Unix domain socket.
    pub async fn connect(socket_path: impl AsRef<Path>) -> Result<Self, Error> {
        let stream = UnixStream::connect(socket_path).await?;
        Ok(Self {
            transport: ControlTransport::Unix(stream),
            read_buf: Vec::new(),
        })
    }

    /// Connects from inside a Linux guest microVM to the host control plane over `AF_VSOCK`
    /// (`VMADDR_CID_HOST = 2`) on `port`.
    #[cfg(target_os = "linux")]
    pub async fn connect_vsock(port: u32) -> Result<Self, Error> {
        Self::connect_vsock_cid(libc::VMADDR_CID_HOST, port).await
    }

    /// Connects over Linux `AF_VSOCK` to an explicit `(cid, port)` pair.
    #[cfg(target_os = "linux")]
    pub async fn connect_vsock_cid(cid: u32, port: u32) -> Result<Self, Error> {
        if port == 0 {
            return Err(Error::InvalidControlPort(port));
        }
        let stream = vsock_transport::VsockStream::connect(cid, port).await?;
        Ok(Self {
            transport: ControlTransport::Vsock(stream),
            read_buf: Vec::new(),
        })
    }

    pub async fn send(&mut self, request: &ControlRequest) -> Result<ControlResponse, Error> {
        let mut payload = serde_json::to_vec(request)?;
        payload.push(b'\n');
        write_all(&self.transport, &payload).await?;

        let line = read_line_frame(&self.transport, &mut self.read_buf)
            .await?
            .ok_or(Error::UnexpectedEof)?;
        let response: ControlResponse = serde_json::from_slice(&line)?;
        if let ControlResponse::Acquired(ref lease) = response {
            lease.validate()?;
        }
        Ok(response)
    }

    pub async fn acquire_slice(
        &mut self,
        chain_id: impl Into<String>,
    ) -> Result<ControlResponse, Error> {
        self.send(&ControlRequest::AcquireSlice {
            chain_id: chain_id.into(),
        })
        .await
    }

    pub async fn release_slice(
        &mut self,
        lease_id: impl Into<String>,
    ) -> Result<ControlResponse, Error> {
        self.send(&ControlRequest::ReleaseSlice {
            lease_id: lease_id.into(),
        })
        .await
    }
}

#[cfg(target_os = "linux")]
mod vsock_transport {
    use std::io;
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd};

    use tokio::io::unix::AsyncFd;

    use crate::error::Error;

    pub(super) struct VsockStream(AsyncFd<OwnedFd>);

    impl VsockStream {
        pub(super) async fn connect(cid: u32, port: u32) -> Result<Self, Error> {
            let raw_fd = unsafe {
                libc::socket(
                    libc::AF_VSOCK,
                    libc::SOCK_STREAM | libc::SOCK_NONBLOCK | libc::SOCK_CLOEXEC,
                    0,
                )
            };
            if raw_fd < 0 {
                return Err(Error::Io(io::Error::last_os_error()));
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
                return Err(Error::Io(err));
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
                return Err(Error::Io(io::Error::last_os_error()));
            }
            if so_err != 0 {
                return Err(Error::Io(io::Error::from_raw_os_error(so_err)));
            }

            Ok(Self(async_fd))
        }

        pub(super) async fn read_chunk(&self, buf: &mut [u8]) -> Result<usize, io::Error> {
            loop {
                let mut guard = self.0.readable().await?;
                match guard.try_io(|inner| {
                    let n = unsafe {
                        libc::read(
                            inner.get_ref().as_raw_fd(),
                            buf.as_mut_ptr().cast::<libc::c_void>(),
                            buf.len(),
                        )
                    };
                    if n < 0 {
                        Err(io::Error::last_os_error())
                    } else {
                        Ok(n as usize)
                    }
                }) {
                    Ok(result) => return result,
                    Err(_would_block) => continue,
                }
            }
        }

        pub(super) async fn write_chunk(&self, buf: &[u8]) -> Result<usize, io::Error> {
            loop {
                let mut guard = self.0.writable().await?;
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
                    Ok(result) => return result,
                    Err(_would_block) => continue,
                }
            }
        }
    }
}

async fn read_line_frame(
    transport: &ControlTransport,
    buf: &mut Vec<u8>,
) -> Result<Option<Vec<u8>>, Error> {
    let mut tmp = [0u8; 4096];
    loop {
        if let Some(pos) = buf.iter().position(|&b| b == b'\n') {
            let line = buf.drain(..=pos).collect::<Vec<u8>>();
            return Ok(Some(line[..line.len() - 1].to_vec()));
        }

        if buf.len() >= MAX_FRAME_BYTES {
            return Err(Error::FrameTooLarge {
                max_bytes: MAX_FRAME_BYTES,
            });
        }

        match transport.read_chunk(&mut tmp).await? {
            0 => {
                if buf.is_empty() {
                    return Ok(None);
                }
                return Err(Error::UnexpectedEof);
            }
            n => {
                if buf.len() + n > MAX_FRAME_BYTES {
                    return Err(Error::FrameTooLarge {
                        max_bytes: MAX_FRAME_BYTES,
                    });
                }
                buf.extend_from_slice(&tmp[..n]);
            }
        }
    }
}

async fn write_all(transport: &ControlTransport, mut data: &[u8]) -> Result<(), Error> {
    while !data.is_empty() {
        match transport.write_chunk(data).await? {
            0 => {
                return Err(Error::Io(io::Error::new(
                    io::ErrorKind::WriteZero,
                    "failed to write control frame",
                )));
            }
            n => data = &data[n..],
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::fs;
    use std::sync::Mutex;
    use std::time::{SystemTime, UNIX_EPOCH};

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
                "/tmp/els-ctrl-{label}-{}-{nanos}.sock",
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

    struct MockHandler {
        slices: HashMap<String, (u64, Vec<LinearSegment>)>,
        leases: Mutex<Vec<(String, String)>>,
    }

    impl ControlHandler for MockHandler {
        async fn acquire_slice(&self, vm_id: &str, chain_id: &str) -> ControlResponse {
            let Some((size_bytes, segments)) = self.slices.get(chain_id) else {
                return ControlResponse::NotFound {
                    chain_id: chain_id.to_owned(),
                };
            };

            let mut leases = self.leases.lock().unwrap();
            let lease_id = format!("{vm_id}-lease-{}", leases.len() + 1);
            leases.push((vm_id.to_owned(), lease_id.clone()));

            ControlResponse::Acquired(SliceLease {
                lease_id,
                chain_id: chain_id.to_owned(),
                size_bytes: *size_bytes,
                segments: segments.clone(),
            })
        }

        async fn release_slice(&self, vm_id: &str, lease_id: &str) -> ControlResponse {
            let mut leases = self.leases.lock().unwrap();
            let before = leases.len();
            leases.retain(|(v, l)| !(v == vm_id && l == lease_id));
            if leases.len() == before {
                ControlResponse::Error {
                    message: format!("unknown lease {lease_id}"),
                }
            } else {
                ControlResponse::Released
            }
        }
    }

    #[test]
    fn formats_multi_segment_dm_linear_table() {
        let lease = SliceLease {
            lease_id: "lease-1".into(),
            chain_id: "sha256:abc".into(),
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

        let gap_lease = SliceLease {
            lease_id: "lease-1".into(),
            chain_id: "sha256:abc".into(),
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

    #[tokio::test]
    async fn acquire_and_release_slice_round_trip() {
        let sock = TempSocket::new("roundtrip");
        let segments = vec![
            LinearSegment {
                logical_start_sector: 0,
                sector_count: 4096,
                physical_start_sector: 8192,
            },
            LinearSegment {
                logical_start_sector: 4096,
                sector_count: 4096,
                physical_start_sector: 24576,
            },
        ];
        let mut slices = HashMap::new();
        slices.insert(
            "sha256:base-layer".to_owned(),
            (4 * 1024 * 1024, segments.clone()),
        );

        let handler = Arc::new(MockHandler {
            slices,
            leases: Mutex::new(Vec::new()),
        });
        let server = VmControlServer::bind("vm-42", &sock.path, Arc::clone(&handler)).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let mut client = ControlClient::connect(&sock.path).await.unwrap();

        let miss = client.acquire_slice("sha256:missing").await.unwrap();
        assert_eq!(
            miss,
            ControlResponse::NotFound {
                chain_id: "sha256:missing".into()
            }
        );

        let acquired = client.acquire_slice("sha256:base-layer").await.unwrap();
        let lease = match acquired {
            ControlResponse::Acquired(lease) => lease,
            other => panic!("expected Acquired, got {other:?}"),
        };
        assert_eq!(lease.lease_id, "vm-42-lease-1");
        assert_eq!(lease.chain_id, "sha256:base-layer");
        assert_eq!(lease.segments, segments);
        assert_eq!(handler.leases.lock().unwrap().len(), 1);

        let released = client.release_slice(&lease.lease_id).await.unwrap();
        assert_eq!(released, ControlResponse::Released);
        assert!(handler.leases.lock().unwrap().is_empty());

        drop(client);
        server_task.await.unwrap();
    }
}

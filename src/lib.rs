//! Node-side shared EROFS `virtio-pmem` and control-plane `virtio-vsock` integration for
//! Firecracker microVMs.

pub mod chain;
pub mod client;
pub mod control;
pub mod error;
pub mod pmem;
pub mod vsock;

pub use client::FirecrackerClient;
pub use control::{
    ChainLease, ControlClient, ControlHandler, ControlRequest, ControlResponse, LinearSegment,
    VmControlServer, vsock_host_socket_path,
};
pub use error::Error;
pub use pmem::{PMEM_ALIGN_BYTES, PmemPool, SLAB_SIZE_BYTES, SharedPmem};
pub use vsock::{MIN_GUEST_CID, VsockDevice};

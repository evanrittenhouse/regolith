//! Node-side shared EROFS `virtio-pmem` and control-plane `virtio-vsock` integration for
//! Firecracker microVMs.

pub mod control;
pub mod error;
pub mod firecracker;
pub mod pmem;
pub mod vsock;

pub use control::{
    ControlClient, ControlHandler, ControlRequest, ControlResponse, LinearSegment, SliceLease,
    VmControlServer, vsock_host_socket_path,
};
pub use error::Error;
pub use firecracker::FirecrackerClient;
pub use pmem::SharedPmem;
pub use vsock::{MIN_GUEST_CID, VsockDevice};

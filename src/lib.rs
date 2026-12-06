//! Node-side shared EROFS `virtio-pmem` attachment for Firecracker microVMs.

pub mod error;
pub mod firecracker;
pub mod pmem;

pub use error::Error;
pub use firecracker::FirecrackerClient;
pub use pmem::SharedPmem;

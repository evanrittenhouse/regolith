use std::io;
use std::path::PathBuf;

use thiserror::Error;

/// Errors returned by Firecracker device configuration and control-plane operations.
#[derive(Debug, Error)]
pub enum Error {
    /// The `pmem` identifier is empty or contains characters invalid in a Firecracker path segment.
    #[error("invalid Firecracker pmem id: {0:?}")]
    InvalidPmemId(String),

    /// The vsock guest CID is reserved (must be `>= 3`).
    #[error("invalid Firecracker vsock guest_cid {0}: must be >= 3")]
    InvalidGuestCid(u32),

    /// The optional `vsock_id` is empty.
    #[error("invalid Firecracker vsock_id: {0:?}")]
    InvalidVsockId(String),

    /// The control-plane vsock port is invalid (must be `> 0`).
    #[error("invalid control-plane vsock port: {0}")]
    InvalidControlPort(u32),

    /// The host path is empty or contains non-UTF-8 bytes.
    #[error("invalid host device path: {}", .0.display())]
    InvalidPath(PathBuf),

    /// Failed to serialize a Firecracker or control-plane payload to JSON.
    #[error("failed to serialize JSON payload: {0}")]
    Serialize(#[from] serde_json::Error),

    /// Failed to construct the HTTP request.
    #[error("failed to build HTTP request: {0}")]
    RequestBuild(#[from] hyper::http::Error),

    /// Failed to connect to or communicate over the Firecracker Unix socket.
    #[error("Firecracker socket I/O error: {0}")]
    Io(#[from] io::Error),

    /// HTTP/1.1 transport error on the Firecracker Unix socket.
    #[error("Firecracker HTTP error: {0}")]
    Http(#[from] hyper::Error),

    /// The Firecracker API rejected the request with a non-2xx HTTP status.
    #[error("Firecracker API returned HTTP {status}: {message}")]
    Api { status: u16, message: String },

    /// A control-plane chain lease or `dm-linear` segment failed validation.
    #[error("invalid chain lease: {0}")]
    InvalidLease(String),

    /// A control-plane frame exceeded the maximum allowed size.
    #[error("control frame exceeded maximum size of {max_bytes} bytes")]
    FrameTooLarge { max_bytes: usize },

    /// The control-plane peer closed the connection before sending a complete response.
    #[error("control peer closed connection unexpectedly")]
    UnexpectedEof,

    /// The `pmem` pool capacity is zero or not aligned to the slab size.
    #[error("invalid pmem pool capacity {0} bytes: must be a non-zero multiple of slab size")]
    InvalidPoolCapacity(u64),

    /// The `pmem` pool does not have enough free slabs to store a chain.
    #[error("pmem pool exhausted: needed {needed_slabs} slabs, only {available_slabs} available")]
    PoolExhausted {
        needed_slabs: usize,
        available_slabs: usize,
    },

    /// A chain insertion or lease operation was given invalid arguments.
    #[error("invalid chain operation: {0}")]
    InvalidChain(String),
}

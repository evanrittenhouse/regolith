use std::io;
use std::path::PathBuf;

use thiserror::Error;

/// Errors returned by Firecracker `pmem` configuration operations.
#[derive(Debug, Error)]
pub enum Error {
    /// The `pmem` identifier is empty or contains characters invalid in a Firecracker path segment.
    #[error("invalid Firecracker pmem id: {0:?}")]
    InvalidPmemId(String),

    /// The host path is empty or contains non-UTF-8 bytes.
    #[error("invalid host pmem path: {}", .0.display())]
    InvalidPath(PathBuf),

    /// Failed to serialize the `pmem` payload to JSON.
    #[error("failed to serialize Firecracker pmem payload: {0}")]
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
}

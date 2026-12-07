use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};

use crate::snapshotter::proto::vsock_host_socket_path;
use crate::error::Error;

/// Minimum valid Firecracker guest CID (0 = hypervisor, 1 = loopback, 2 = host).
pub const MIN_GUEST_CID: u32 = 3;

/// Firecracker `virtio-vsock` device configuration (`PUT /vsock`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct VsockDevice {
    guest_cid: u32,
    uds_path: PathBuf,
    #[serde(skip_serializing_if = "Option::is_none")]
    vsock_id: Option<String>,
}

impl VsockDevice {
    /// Creates a `virtio-vsock` device backed by `uds_path` with `guest_cid = 3`.
    ///
    /// Because each Firecracker microVM uses its own host `uds_path`, multiple microVMs on the
    /// same host can safely reuse `guest_cid = 3`.
    pub fn new(uds_path: impl Into<PathBuf>) -> Self {
        Self {
            guest_cid: MIN_GUEST_CID,
            uds_path: uds_path.into(),
            vsock_id: None,
        }
    }

    /// Sets the guest vsock Context Identifier (must be `>= 3`).
    pub fn with_guest_cid(mut self, guest_cid: u32) -> Self {
        self.guest_cid = guest_cid;
        self
    }

    /// Sets the optional legacy `vsock_id` field for older Firecracker versions.
    pub fn with_vsock_id(mut self, vsock_id: impl Into<String>) -> Self {
        self.vsock_id = Some(vsock_id.into());
        self
    }

    pub fn guest_cid(&self) -> u32 {
        self.guest_cid
    }

    pub fn uds_path(&self) -> &Path {
        &self.uds_path
    }

    pub fn vsock_id(&self) -> Option<&str> {
        self.vsock_id.as_deref()
    }

    /// Returns the host Unix socket path (`{uds_path}_{port}`) that Firecracker connects to
    /// when the guest initiates a vsock connection to host CID 2 on `port`.
    pub fn host_socket_path(&self, port: u32) -> PathBuf {
        vsock_host_socket_path(&self.uds_path, port)
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if self.guest_cid < MIN_GUEST_CID {
            return Err(Error::InvalidGuestCid(self.guest_cid));
        }

        if self.uds_path.to_str().is_none_or(str::is_empty) {
            return Err(Error::InvalidPath(self.uds_path.clone()));
        }

        if let Some(id) = &self.vsock_id
            && id.is_empty()
        {
            return Err(Error::InvalidVsockId(id.clone()));
        }

        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serializes_default_vsock_device() {
        let vsock = VsockDevice::new("/run/fc/vm-1.vsock");
        let value = serde_json::to_value(&vsock).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "guest_cid": 3,
                "uds_path": "/run/fc/vm-1.vsock",
            })
        );
    }

    #[test]
    fn serializes_custom_cid_and_vsock_id() {
        let vsock = VsockDevice::new("/run/fc/vm-1.vsock")
            .with_guest_cid(42)
            .with_vsock_id("ctrl-vsock");
        let value = serde_json::to_value(&vsock).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "guest_cid": 42,
                "uds_path": "/run/fc/vm-1.vsock",
                "vsock_id": "ctrl-vsock",
            })
        );
    }

    #[test]
    fn rejects_reserved_cids_and_empty_paths() {
        for bad_cid in [0, 1, 2] {
            let err = VsockDevice::new("/run/fc/vm-1.vsock")
                .with_guest_cid(bad_cid)
                .validate()
                .unwrap_err();
            assert!(matches!(err, Error::InvalidGuestCid(c) if c == bad_cid));
        }

        let err = VsockDevice::new("").validate().unwrap_err();
        assert!(matches!(err, Error::InvalidPath(_)));

        let err = VsockDevice::new("/run/fc/vm-1.vsock")
            .with_vsock_id("")
            .validate()
            .unwrap_err();
        assert!(matches!(err, Error::InvalidVsockId(_)));
    }
}

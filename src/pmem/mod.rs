pub mod pool;

pub use pool::{PMEM_ALIGN_BYTES, PmemPool, SLAB_SIZE_BYTES};

use std::path::{Path, PathBuf};

use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

use crate::error::Error;

/// Host-side EROFS pool file shared read-only across Firecracker microVMs via `virtio-pmem`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
pub struct SharedPmem {
    id: String,
    path_on_host: PathBuf,
    root_device: bool,
}

impl Serialize for SharedPmem {
    fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
    where
        S: Serializer,
    {
        let mut state = serializer.serialize_struct("SharedPmem", 4)?;
        state.serialize_field("id", &self.id)?;
        state.serialize_field("path_on_host", &self.path_on_host)?;
        state.serialize_field("root_device", &self.root_device)?;
        state.serialize_field("read_only", &true)?;
        state.end()
    }
}

impl SharedPmem {
    /// Creates a read-only shared `virtio-pmem` device definition pointing at a host backing file.
    pub fn new(id: impl Into<String>, path_on_host: impl Into<PathBuf>) -> Self {
        Self {
            id: id.into(),
            path_on_host: path_on_host.into(),
            root_device: false,
        }
    }

    /// Sets whether Firecracker exposes this `pmem` device as the microVM root device.
    pub fn with_root_device(mut self, root_device: bool) -> Self {
        self.root_device = root_device;
        self
    }

    pub fn id(&self) -> &str {
        &self.id
    }

    pub fn path_on_host(&self) -> &Path {
        &self.path_on_host
    }

    pub fn is_root_device(&self) -> bool {
        self.root_device
    }

    pub(crate) fn validate(&self) -> Result<(), Error> {
        if !is_valid_pmem_id(&self.id) {
            return Err(Error::InvalidPmemId(self.id.clone()));
        }

        if self.path_on_host.to_str().is_none_or(str::is_empty) {
            return Err(Error::InvalidPath(self.path_on_host.clone()));
        }

        Ok(())
    }
}

fn is_valid_pmem_id(id: &str) -> bool {
    !id.is_empty()
        && id != "."
        && id != ".."
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn serializes_default_shared_pmem_as_read_only() {
        let pmem = SharedPmem::new("pmem0", "/var/cache/erofs/pool.img");
        let value = serde_json::to_value(&pmem).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "id": "pmem0",
                "path_on_host": "/var/cache/erofs/pool.img",
                "root_device": false,
                "read_only": true,
            })
        );
    }

    #[test]
    fn serializes_root_device_flag() {
        let pmem = SharedPmem::new("base_rootfs.1", "/var/cache/erofs/base.erofs")
            .with_root_device(true);

        let value = serde_json::to_value(&pmem).unwrap();
        assert_eq!(
            value,
            serde_json::json!({
                "id": "base_rootfs.1",
                "path_on_host": "/var/cache/erofs/base.erofs",
                "root_device": true,
                "read_only": true,
            })
        );
    }

    #[test]
    fn rejects_invalid_pmem_ids_and_empty_paths() {
        for bad_id in ["", ".", "..", "a/b", "pmem id", "id?x=1"] {
            let err = SharedPmem::new(bad_id, "/var/cache/erofs/pool.img")
                .validate()
                .unwrap_err();
            assert!(matches!(err, Error::InvalidPmemId(_)));
        }

        let err = SharedPmem::new("pmem0", "").validate().unwrap_err();
        assert!(matches!(err, Error::InvalidPath(_)));
    }
}

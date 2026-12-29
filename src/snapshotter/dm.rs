use std::io;
use std::path::{Path, PathBuf};

use crate::error::Error;
use crate::snapshotter::proto::ChainLease;

// Linux DM_NAME_LEN is 128 including the trailing NUL byte.
const MAX_DM_NAME_LEN: usize = 127;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DmLinearDevice {
    name: String,
    mapper_path: PathBuf,
    table: String,
}

impl DmLinearDevice {
    pub fn plan(lease: &ChainLease, backing_device: &Path) -> Result<Self, Error> {
        lease.validate()?;

        let backing = backing_device
            .to_str()
            .filter(|s| !s.is_empty())
            .ok_or_else(|| Error::InvalidPath(backing_device.to_path_buf()))?;

        let name = Self::device_name(&lease.lease_id);
        let mapper_path = PathBuf::from("/dev/mapper").join(&name);
        let table = lease.to_dm_table(backing);

        Ok(Self {
            name,
            mapper_path,
            table,
        })
    }

    /// Create a `dm-linear` device for `lease`. We map the lease's `segments` into the `dm-linear`
    /// device (dm-linear doesn't require contiguous blocks, thankfully). The `backing_device`
    /// should point to the guest-side device that contains the actual blocks. In our case, this is
    /// the `/dev/pmem0` device which just falls through to the _host_'s page cache.
    pub fn create(lease: &ChainLease, backing_device: &Path) -> Result<Self, Error> {
        let device = Self::plan(lease, backing_device)?;

        #[cfg(target_os = "linux")]
        {
            use std::io::Write;
            use std::process::{Command, Stdio};

            let mut child = Command::new("dmsetup")
                .args(["create", &device.name, "--readonly"])
                .stdin(Stdio::piped())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .spawn()?;

            if let Some(mut stdin) = child.stdin.take() {
                stdin.write_all(device.table.as_bytes())?;
                stdin.write_all(b"\n")?;
            }

            let output = child.wait_with_output()?;
            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);

                return Err(Error::Io(io::Error::other(format!(
                    "dmsetup create {} failed: {}",
                    device.name,
                    stderr.trim()
                ))));
            }

            return Ok(device);
        }

        #[cfg(not(target_os = "linux"))]
        {
            let _ = device;

            Err(Error::Io(io::Error::new(
                io::ErrorKind::Unsupported,
                "dmsetup is only supported on Linux",
            )))
        }
    }

    pub fn remove(&self) -> Result<(), Error> {
        #[cfg(target_os = "linux")]
        {
            use std::process::{Command, Stdio};

            let output = Command::new("dmsetup")
                .args(["remove", &self.name])
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .output()?;

            if !output.status.success() {
                let stderr = String::from_utf8_lossy(&output.stderr);

                return Err(Error::Io(io::Error::other(format!(
                    "dmsetup remove {} failed: {}",
                    self.name,
                    stderr.trim()
                ))));
            }

            return Ok(());
        }

        #[cfg(not(target_os = "linux"))]
        {
            Err(Error::Io(io::Error::new(
                io::ErrorKind::Unsupported,
                "dmsetup is only supported on Linux",
            )))
        }
    }

    pub fn mount_erofs_dax(&self, mountpoint: &Path) -> Result<(), Error> {
        std::fs::create_dir_all(mountpoint)?;

        #[cfg(target_os = "linux")]
        {
            use std::ffi::CString;
            use std::os::unix::ffi::OsStrExt;

            let source = CString::new(self.mapper_path.as_os_str().as_bytes())
                .map_err(|_| Error::InvalidPath(self.mapper_path.clone()))?;
            let target = CString::new(mountpoint.as_os_str().as_bytes())
                .map_err(|_| Error::InvalidPath(mountpoint.to_path_buf()))?;

            let ret = unsafe {
                libc::mount(
                    source.as_ptr(),
                    target.as_ptr(),
                    c"erofs".as_ptr(),
                    libc::MS_RDONLY,
                    c"dax=always".as_ptr().cast::<libc::c_void>(),
                )
            };

            if ret < 0 {
                return Err(Error::Io(io::Error::last_os_error()));
            }

            return Ok(());
        }

        #[cfg(not(target_os = "linux"))]
        {
            let _ = mountpoint;

            Err(Error::Io(io::Error::new(
                io::ErrorKind::Unsupported,
                "EROFS DAX mount is only supported on Linux",
            )))
        }
    }

    pub fn name(&self) -> &str {
        &self.name
    }

    pub fn mapper_path(&self) -> &Path {
        &self.mapper_path
    }

    pub fn table(&self) -> &str {
        &self.table
    }

    fn device_name(lease_id: &str) -> String {
        let mut name = String::from("els-");
        for ch in lease_id.chars() {
            if name.len() >= MAX_DM_NAME_LEN {
                break;
            }

            if ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_') {
                name.push(ch);
            } else {
                name.push('-');
            }
        }

        name
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshotter::proto::LinearSegment;

    #[test]
    fn plans_multi_segment_dm_linear_device() {
        let lease = ChainLease {
            lease_id: "vm-1:lease/7".into(),
            layer_digest: "sha256:base".into(),
            size_bytes: 4 * 1024 * 1024,
            segments: vec![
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
            ],
        };

        let dev = DmLinearDevice::plan(&lease, Path::new("/dev/pmem0")).unwrap();
        assert_eq!(dev.name(), "els-vm-1-lease-7");
        assert_eq!(dev.mapper_path(), Path::new("/dev/mapper/els-vm-1-lease-7"));
        assert_eq!(
            dev.table(),
            "0 4096 linear /dev/pmem0 8192\n4096 4096 linear /dev/pmem0 24576"
        );
    }

    #[test]
    fn truncates_long_device_names_to_dm_limit() {
        let lease = ChainLease {
            lease_id: "a".repeat(200),
            layer_digest: "sha256:base".into(),
            size_bytes: 4096,
            segments: vec![LinearSegment {
                logical_start_sector: 0,
                sector_count: 8,
                physical_start_sector: 0,
            }],
        };

        let dev = DmLinearDevice::plan(&lease, Path::new("/dev/pmem0")).unwrap();
        assert_eq!(dev.name().len(), MAX_DM_NAME_LEN);
    }

    #[test]
    fn rejects_empty_backing_device_path() {
        let lease = ChainLease {
            lease_id: "vm-1-1".into(),
            layer_digest: "sha256:base".into(),
            size_bytes: 4096,
            segments: vec![LinearSegment {
                logical_start_sector: 0,
                sector_count: 8,
                physical_start_sector: 0,
            }],
        };

        let err = DmLinearDevice::plan(&lease, Path::new("")).unwrap_err();
        assert!(matches!(err, Error::InvalidPath(_)));
    }
}

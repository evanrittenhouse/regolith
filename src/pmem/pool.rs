use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
use std::sync::Mutex;

use super::SharedPmem;
use crate::control::{
    ChainLease, ControlHandler, ControlResponse, DAX_ALIGN_BYTES, DAX_ALIGN_SECTORS, LinearSegment,
    SECTOR_SIZE,
};
use crate::error::Error;

/// Firecracker `virtio-pmem` backing file size alignment (2 MiB).
pub const PMEM_ALIGN_BYTES: u64 = 2 * 1024 * 1024;

/// Fixed allocation unit (2 MiB) for chains stored in the shared `pmem` pool.
///
/// Only 4 KiB is strictly required for `dm-linear` + FS-DAX, but 2 MiB aligns segments for
/// KVM/DAX hugepage (PMD) mappings, keeps `dm-linear` tables small, and avoids external
/// fragmentation while leaving unused chain tails as sparse holes. We may want to adjust this
/// later (for example, to a smaller slab size if many tiny layers make virtual pool space tight).
pub const SLAB_SIZE_BYTES: u64 = 2 * 1024 * 1024;

const SLAB_SIZE_SECTORS: u64 = SLAB_SIZE_BYTES / SECTOR_SIZE;

struct ChainEntry {
    size_bytes: u64,
    slabs: Vec<u64>,
    segments: Vec<LinearSegment>,
    active_leases: HashSet<String>,
    evict_on_release: bool,
}

struct LeaseRecord {
    vm_id: String,
    chain_id: String,
}

struct PoolState {
    free_slabs: BTreeSet<u64>,
    chains: HashMap<String, ChainEntry>,
    leases: HashMap<String, LeaseRecord>,
    next_lease_seq: u64,
}

impl PoolState {
    /// Single removal path for `self.chains`: only evicts once marked and completely unleased.
    fn try_evict_chain(&mut self, chain_id: &str) -> Option<Vec<u64>> {
        let should_evict = self
            .chains
            .get(chain_id)
            .is_some_and(|chain| chain.active_leases.is_empty() && chain.evict_on_release);

        if should_evict {
            self.chains.remove(chain_id).map(|entry| entry.slabs)
        } else {
            None
        }
    }

    fn detach_lease_from_chain(&mut self, chain_id: &str, lease_id: &str) -> Option<Vec<u64>> {
        self.chains
            .get_mut(chain_id)?
            .active_leases
            .remove(lease_id);

        self.try_evict_chain(chain_id)
    }

    fn request_chain_removal(&mut self, chain_id: &str) -> Result<Option<Vec<u64>>, Error> {
        let Some(chain) = self.chains.get_mut(chain_id) else {
            return Err(Error::InvalidChain(format!("unknown chain {chain_id:?}")));
        };
        chain.evict_on_release = true;
        Ok(self.try_evict_chain(chain_id))
    }
}

/// Host-side slab allocator over a pre-sized sparse `virtio-pmem` backing file.
///
/// Stores immutable EROFS `ChainID` images across non-contiguous 2 MiB slabs, issues refcounted
/// per-VM [`ChainLease`]s with coalesced `dm-linear` tables, and reclaims slabs only after all
/// leases referencing a chain have been released.
pub struct PmemPool {
    path: PathBuf,
    capacity_bytes: u64,
    file: File,
    state: Mutex<PoolState>,
}

impl PmemPool {
    /// Creates (or truncates) a sparse `pmem` pool backing file at `path` with `capacity_bytes`.
    ///
    /// `capacity_bytes` must be a non-zero multiple of [`SLAB_SIZE_BYTES`] (2 MiB).
    pub fn create(path: impl Into<PathBuf>, capacity_bytes: u64) -> Result<Self, Error> {
        if capacity_bytes == 0 || capacity_bytes % SLAB_SIZE_BYTES != 0 {
            return Err(Error::InvalidPoolCapacity(capacity_bytes));
        }

        let path = path.into();
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create(true)
            .truncate(true)
            .open(&path)?;
        file.set_len(capacity_bytes)?;

        let total_slabs = capacity_bytes / SLAB_SIZE_BYTES;
        let free_slabs = (0..total_slabs).collect();

        Ok(Self {
            path,
            capacity_bytes,
            file,
            state: Mutex::new(PoolState {
                free_slabs,
                chains: HashMap::new(),
                leases: HashMap::new(),
                next_lease_seq: 1,
            }),
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    pub fn capacity_bytes(&self) -> u64 {
        self.capacity_bytes
    }

    pub fn free_slab_count(&self) -> usize {
        self.state.lock().unwrap().free_slabs.len()
    }

    /// Builds a read-only [`SharedPmem`] configuration pointing at this pool's backing file.
    pub fn shared_pmem(&self, id: impl Into<String>) -> SharedPmem {
        SharedPmem::new(id, &self.path)
    }

    /// Inserts an EROFS image file into the pool under `chain_id`.
    pub fn insert_chain_file(
        &self,
        chain_id: impl Into<String>,
        erofs_path: impl AsRef<Path>,
    ) -> Result<Vec<LinearSegment>, Error> {
        let mut src = File::open(erofs_path)?;
        let size_bytes = src.metadata()?.len();
        self.insert_chain_from_reader(chain_id, &mut src, size_bytes)
    }

    /// Inserts `size_bytes` from `reader` into the pool under `chain_id`.
    ///
    /// If `chain_id` is already present in the pool, returns its existing segments without
    /// consuming additional slabs.
    pub fn insert_chain_from_reader<R: Read>(
        &self,
        chain_id: impl Into<String>,
        reader: &mut R,
        size_bytes: u64,
    ) -> Result<Vec<LinearSegment>, Error> {
        let chain_id = chain_id.into();
        if chain_id.is_empty() {
            return Err(Error::InvalidChain("chain_id must not be empty".into()));
        }
        if size_bytes == 0 {
            return Err(Error::InvalidChain("size_bytes must be > 0".into()));
        }

        let needed_slabs = usize::try_from(size_bytes.div_ceil(SLAB_SIZE_BYTES))
            .map_err(|_| Error::InvalidChain("chain size exceeds addressable slab count".into()))?;

        let allocated_slabs = {
            let mut state = self.state.lock().unwrap();
            if let Some(existing) = state.chains.get(&chain_id) {
                return Ok(existing.segments.clone());
            }
            if state.free_slabs.len() < needed_slabs {
                return Err(Error::PoolExhausted {
                    needed_slabs,
                    available_slabs: state.free_slabs.len(),
                });
            }

            let mut slabs = Vec::with_capacity(needed_slabs);
            for _ in 0..needed_slabs {
                let slab = state.free_slabs.pop_first().unwrap();
                slabs.push(slab);
            }
            slabs
        };

        if let Err(err) = self.write_slabs(reader, &allocated_slabs, size_bytes) {
            self.reclaim_slabs(&allocated_slabs);
            let mut state = self.state.lock().unwrap();
            state.free_slabs.extend(allocated_slabs);
            return Err(err);
        }

        let segments = coalesce_segments(&allocated_slabs, size_bytes);

        let mut state = self.state.lock().unwrap();
        if let Some(existing) = state.chains.get(&chain_id) {
            let existing_segments = existing.segments.clone();
            drop(state);
            self.reclaim_slabs(&allocated_slabs);
            self.state
                .lock()
                .unwrap()
                .free_slabs
                .extend(allocated_slabs);
            return Ok(existing_segments);
        }

        state.chains.insert(
            chain_id,
            ChainEntry {
                size_bytes,
                slabs: allocated_slabs,
                segments: segments.clone(),
                active_leases: HashSet::new(),
                evict_on_release: false,
            },
        );
        Ok(segments)
    }

    /// Acquires a read-only lease on `chain_id` for `vm_id`, pinning its slabs against eviction.
    pub fn acquire_lease(&self, vm_id: &str, chain_id: &str) -> Option<ChainLease> {
        let mut state = self.state.lock().unwrap();
        let (size_bytes, segments) = {
            let chain = state.chains.get(chain_id)?;
            if chain.evict_on_release {
                return None;
            }
            (chain.size_bytes, chain.segments.clone())
        };

        let seq = state.next_lease_seq;
        state.next_lease_seq += 1;
        let lease_id = format!("{vm_id}-{seq}");

        state
            .chains
            .get_mut(chain_id)
            .unwrap()
            .active_leases
            .insert(lease_id.clone());
        state.leases.insert(
            lease_id.clone(),
            LeaseRecord {
                vm_id: vm_id.to_owned(),
                chain_id: chain_id.to_owned(),
            },
        );

        Some(ChainLease {
            lease_id,
            chain_id: chain_id.to_owned(),
            size_bytes,
            segments,
        })
    }

    /// Releases a single lease held by `vm_id`.
    pub fn release_lease(&self, vm_id: &str, lease_id: &str) -> Result<(), Error> {
        let reclaimed = {
            let mut state = self.state.lock().unwrap();
            let Some(record) = state.leases.get(lease_id) else {
                return Err(Error::InvalidChain(format!("unknown lease {lease_id:?}")));
            };
            if record.vm_id != vm_id {
                return Err(Error::InvalidChain(format!(
                    "lease {lease_id:?} does not belong to vm {vm_id:?}"
                )));
            }

            let record = state.leases.remove(lease_id).unwrap();
            state.detach_lease_from_chain(&record.chain_id, lease_id)
        };

        if let Some(slabs) = reclaimed {
            self.reclaim_slabs(&slabs);
            self.state.lock().unwrap().free_slabs.extend(slabs);
        }
        Ok(())
    }

    /// Releases all leases held by `vm_id` (for example, when a microVM exits).
    pub fn release_vm_leases(&self, vm_id: &str) -> usize {
        let (released_count, reclaimed_slabs) = {
            let mut state = self.state.lock().unwrap();
            let vm_leases: Vec<(String, String)> = state
                .leases
                .iter()
                .filter(|(_, record)| record.vm_id == vm_id)
                .map(|(lease_id, record)| (lease_id.clone(), record.chain_id.clone()))
                .collect();

            let mut reclaimed = Vec::new();
            for (lease_id, chain_id) in &vm_leases {
                state.leases.remove(lease_id);
                if let Some(slabs) = state.detach_lease_from_chain(chain_id, lease_id) {
                    reclaimed.extend(slabs);
                }
            }
            (vm_leases.len(), reclaimed)
        };

        if !reclaimed_slabs.is_empty() {
            self.reclaim_slabs(&reclaimed_slabs);
            self.state
                .lock()
                .unwrap()
                .free_slabs
                .extend(reclaimed_slabs);
        }
        released_count
    }

    /// Removes `chain_id` from the pool, returning `true` if its slabs were reclaimed immediately
    /// or `false` if eviction is deferred until active leases are released.
    pub fn remove_chain(&self, chain_id: &str) -> Result<bool, Error> {
        let reclaimed = self.state.lock().unwrap().request_chain_removal(chain_id)?;

        if let Some(slabs) = reclaimed {
            self.reclaim_slabs(&slabs);
            self.state.lock().unwrap().free_slabs.extend(slabs);
            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn write_slabs<R: Read>(
        &self,
        reader: &mut R,
        slabs: &[u64],
        size_bytes: u64,
    ) -> Result<(), Error> {
        let mut remaining = size_bytes;
        let mut buf = vec![0u8; 64 * 1024];

        for &slab_idx in slabs {
            let mut slab_offset = slab_idx * SLAB_SIZE_BYTES;
            let mut slab_remaining = remaining.min(SLAB_SIZE_BYTES);

            while slab_remaining > 0 {
                let chunk_len = (slab_remaining as usize).min(buf.len());
                let n = reader.read(&mut buf[..chunk_len])?;
                if n == 0 {
                    return Err(Error::Io(io::Error::new(
                        io::ErrorKind::UnexpectedEof,
                        "chain reader ended before size_bytes were written",
                    )));
                }
                self.file.write_all_at(&buf[..n], slab_offset)?;
                slab_offset += n as u64;
                slab_remaining -= n as u64;
                remaining -= n as u64;
            }
        }

        self.file.sync_data()?;
        Ok(())
    }

    fn reclaim_slabs(&self, slabs: &[u64]) {
        for &slab_idx in slabs {
            let offset = slab_idx * SLAB_SIZE_BYTES;
            let _ = punch_hole(&self.file, offset, SLAB_SIZE_BYTES);
        }
    }
}

impl ControlHandler for PmemPool {
    async fn acquire_chain(&self, vm_id: &str, chain_id: &str) -> ControlResponse {
        match self.acquire_lease(vm_id, chain_id) {
            Some(lease) => ControlResponse::Acquired(lease),
            None => ControlResponse::NotFound {
                chain_id: chain_id.to_owned(),
            },
        }
    }

    async fn release_chain(&self, vm_id: &str, lease_id: &str) -> ControlResponse {
        match self.release_lease(vm_id, lease_id) {
            Ok(()) => ControlResponse::Released,
            Err(err) => ControlResponse::Error {
                message: err.to_string(),
            },
        }
    }
}

/// Converts an ordered list of allocated slab indices into coalesced 4 KiB-aligned `dm-linear`
/// segments covering `size_bytes`.
fn coalesce_segments(slabs: &[u64], size_bytes: u64) -> Vec<LinearSegment> {
    let mut segments: Vec<LinearSegment> = Vec::new();
    let mut logical_sector = 0u64;
    let mut remaining_bytes = size_bytes;

    for &slab_idx in slabs {
        let chunk_bytes = remaining_bytes.min(SLAB_SIZE_BYTES);
        let sector_count = chunk_bytes.div_ceil(DAX_ALIGN_BYTES) * DAX_ALIGN_SECTORS;
        let physical_start_sector = slab_idx * SLAB_SIZE_SECTORS;

        if let Some(last) = segments.last_mut()
            && last.physical_start_sector + last.sector_count == physical_start_sector
        {
            last.sector_count += sector_count;
        } else {
            segments.push(LinearSegment {
                logical_start_sector: logical_sector,
                sector_count,
                physical_start_sector,
            });
        }

        logical_sector += sector_count;
        remaining_bytes -= chunk_bytes;
    }

    segments
}

#[cfg(target_os = "linux")]
fn punch_hole(file: &File, offset: u64, len: u64) -> io::Result<()> {
    use std::os::fd::AsRawFd;

    let ret = unsafe {
        libc::fallocate(
            file.as_raw_fd(),
            libc::FALLOC_FL_PUNCH_HOLE | libc::FALLOC_FL_KEEP_SIZE,
            offset as libc::off_t,
            len as libc::off_t,
        )
    };
    if ret == 0 {
        Ok(())
    } else {
        Err(io::Error::last_os_error())
    }
}

#[cfg(not(target_os = "linux"))]
fn punch_hole(_file: &File, _offset: u64, _len: u64) -> io::Result<()> {
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::io::Cursor;
    use std::sync::Arc;
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;
    use crate::control::{ControlClient, VmControlServer};

    struct TempFile {
        path: PathBuf,
    }

    impl TempFile {
        fn new(label: &str) -> Self {
            let nanos = SystemTime::now()
                .duration_since(UNIX_EPOCH)
                .unwrap()
                .as_nanos();
            let path = PathBuf::from(format!(
                "/tmp/els-pool-{label}-{}-{nanos}.img",
                std::process::id()
            ));
            let _ = fs::remove_file(&path);
            Self { path }
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = fs::remove_file(&self.path);
        }
    }

    #[test]
    fn rejects_unaligned_or_zero_pool_capacity() {
        let tmp = TempFile::new("bad-cap");
        assert!(matches!(
            PmemPool::create(&tmp.path, 0),
            Err(Error::InvalidPoolCapacity(0))
        ));
        assert!(matches!(
            PmemPool::create(&tmp.path, SLAB_SIZE_BYTES + 4096),
            Err(Error::InvalidPoolCapacity(_))
        ));
    }

    #[test]
    fn inserts_reads_back_and_coalesces_adjacent_slabs() {
        let tmp = TempFile::new("coalesce");
        let pool = PmemPool::create(&tmp.path, 4 * SLAB_SIZE_BYTES).unwrap();
        assert_eq!(pool.free_slab_count(), 4);

        // 2.5 MiB spans 2 slabs (slab 0 + slab 1), which should coalesce into 1 segment.
        let size_bytes = SLAB_SIZE_BYTES + 512 * 1024;
        let data: Vec<u8> = (0..size_bytes as usize).map(|i| (i % 251) as u8).collect();
        let segments = pool
            .insert_chain_from_reader("sha256:layer-a", &mut Cursor::new(&data), size_bytes)
            .unwrap();

        assert_eq!(pool.free_slab_count(), 2);
        assert_eq!(
            segments,
            vec![LinearSegment {
                logical_start_sector: 0,
                sector_count: SLAB_SIZE_SECTORS + (512 * 1024 / SECTOR_SIZE),
                physical_start_sector: 0,
            }]
        );

        let lease = pool.acquire_lease("vm-1", "sha256:layer-a").unwrap();
        lease.validate().unwrap();

        // Verify the bytes written to the backing file match what we inserted.
        let mut read_back = vec![0u8; data.len()];
        pool.file.read_exact_at(&mut read_back, 0).unwrap();
        assert_eq!(read_back, data);
    }

    #[test]
    fn allocates_non_contiguous_slabs_when_pool_is_fragmented() {
        let tmp = TempFile::new("frag");
        let pool = PmemPool::create(&tmp.path, 4 * SLAB_SIZE_BYTES).unwrap();

        let one_slab = vec![0xAAu8; SLAB_SIZE_BYTES as usize];
        pool.insert_chain_from_reader("s0", &mut Cursor::new(&one_slab), SLAB_SIZE_BYTES)
            .unwrap();
        pool.insert_chain_from_reader("s1", &mut Cursor::new(&one_slab), SLAB_SIZE_BYTES)
            .unwrap();
        pool.insert_chain_from_reader("s2", &mut Cursor::new(&one_slab), SLAB_SIZE_BYTES)
            .unwrap();

        // Free slab 0, leaving slabs 1 and 2 occupied -> free set is {0, 3}.
        assert!(pool.remove_chain("s0").unwrap());
        assert_eq!(pool.free_slab_count(), 2);

        // Inserting a 2-slab chain must span non-contiguous slabs 0 and 3.
        let two_slabs = vec![0xBBu8; (2 * SLAB_SIZE_BYTES) as usize];
        let segments = pool
            .insert_chain_from_reader("s3", &mut Cursor::new(&two_slabs), 2 * SLAB_SIZE_BYTES)
            .unwrap();

        assert_eq!(
            segments,
            vec![
                LinearSegment {
                    logical_start_sector: 0,
                    sector_count: SLAB_SIZE_SECTORS,
                    physical_start_sector: 0,
                },
                LinearSegment {
                    logical_start_sector: SLAB_SIZE_SECTORS,
                    sector_count: SLAB_SIZE_SECTORS,
                    physical_start_sector: 3 * SLAB_SIZE_SECTORS,
                },
            ]
        );
    }

    #[test]
    fn defers_eviction_until_all_vm_leases_are_released() {
        let tmp = TempFile::new("evict");
        let pool = PmemPool::create(&tmp.path, 2 * SLAB_SIZE_BYTES).unwrap();

        let data = vec![0x11u8; SLAB_SIZE_BYTES as usize];
        pool.insert_chain_from_reader("sha256:base", &mut Cursor::new(&data), SLAB_SIZE_BYTES)
            .unwrap();

        let lease_a = pool.acquire_lease("vm-a", "sha256:base").unwrap();
        let lease_b = pool.acquire_lease("vm-b", "sha256:base").unwrap();

        // Cross-VM release must be rejected.
        assert!(pool.release_lease("vm-a", &lease_b.lease_id).is_err());

        // Removing while leased defers reclamation.
        assert!(!pool.remove_chain("sha256:base").unwrap());
        assert_eq!(pool.free_slab_count(), 1);
        assert!(pool.acquire_lease("vm-c", "sha256:base").is_none());

        // Releasing first VM keeps slabs pinned; releasing second VM reclaims them.
        pool.release_lease("vm-a", &lease_a.lease_id).unwrap();
        assert_eq!(pool.free_slab_count(), 1);

        assert_eq!(pool.release_vm_leases("vm-b"), 1);
        assert_eq!(pool.free_slab_count(), 2);
    }

    #[tokio::test]
    async fn pool_serves_control_plane_requests_end_to_end() {
        let pool_file = TempFile::new("e2e");
        let sock_file = TempFile::new("e2e-sock");

        let pool = Arc::new(PmemPool::create(&pool_file.path, 2 * SLAB_SIZE_BYTES).unwrap());
        let data = vec![0x42u8; 4096];
        pool.insert_chain_from_reader("sha256:shared-base", &mut Cursor::new(&data), 4096)
            .unwrap();

        let server = VmControlServer::bind("vm-9", &sock_file.path, Arc::clone(&pool)).unwrap();
        let server_task = tokio::spawn(async move { server.accept_one().await.unwrap() });

        let mut client = ControlClient::connect(&sock_file.path).await.unwrap();
        let resp = client.acquire_chain("sha256:shared-base").await.unwrap();
        let lease = match resp {
            ControlResponse::Acquired(lease) => lease,
            other => panic!("expected Acquired, got {other:?}"),
        };
        assert_eq!(lease.to_dm_table("/dev/pmem0"), "0 8 linear /dev/pmem0 0");

        let released = client.release_chain(&lease.lease_id).await.unwrap();
        assert_eq!(released, ControlResponse::Released);

        drop(client);
        server_task.await.unwrap();
    }
}

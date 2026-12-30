use std::collections::{BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::{FileExt, MetadataExt};
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};

use foundations::telemetry::metrics::{Gauge, metrics};
use serde::ser::SerializeStruct;
use serde::{Deserialize, Serialize, Serializer};

use crate::error::Error;
use crate::snapshotter::proto::{
    ChainLease, DAX_ALIGN_BYTES, DAX_ALIGN_SECTORS, LinearSegment, SECTOR_SIZE,
};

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

#[metrics]
pub mod pmem_metrics {
    /// Physical bytes allocated on disk for the sparse `pmem` backing file (`st_blocks * 512`).
    pub fn backing_file_physical_bytes() -> Gauge;

    /// Logical bytes reserved by allocated slabs in the `pmem` pool.
    pub fn backing_file_logical_bytes() -> Gauge;

    /// Current number of active chain leases across all VMs.
    pub fn active_leases() -> Gauge;
}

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
    pub fn try_new(id: impl Into<String>, path_on_host: impl Into<PathBuf>) -> Result<Self, Error> {
        let id = id.into();
        if id.is_empty()
            || id == "."
            || id == ".."
            || !id
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'-' | b'_' | b'.'))
        {
            return Err(Error::InvalidPmemId(id));
        }

        let path_on_host = path_on_host.into();
        if path_on_host.to_str().is_none_or(str::is_empty) {
            return Err(Error::InvalidPath(path_on_host));
        }

        Ok(Self {
            id,
            path_on_host,
            root_device: false,
        })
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
}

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

        let pool = Self {
            path,
            capacity_bytes,
            file,
            state: Mutex::new(PoolState {
                free_slabs,
                chains: HashMap::new(),
                leases: HashMap::new(),
                next_lease_seq: 1,
            }),
        };
        pool.record_size_metrics(total_slabs as usize);
        pmem_metrics::active_leases().set(0);

        Ok(pool)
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

    pub fn total_slab_count(&self) -> usize {
        (self.capacity_bytes / SLAB_SIZE_BYTES) as usize
    }

    pub fn unleased_chains(&self) -> Vec<(String, usize)> {
        self.state
            .lock()
            .unwrap()
            .chains
            .iter()
            .filter(|(_, entry)| entry.active_leases.is_empty() && !entry.evict_on_release)
            .map(|(chain_id, entry)| (chain_id.clone(), entry.slabs.len()))
            .collect()
    }

    /// Builds a read-only [`SharedPmem`] configuration pointing at this pool's backing file.
    pub fn shared_pmem(&self, id: impl Into<String>) -> Result<SharedPmem, Error> {
        SharedPmem::try_new(id, &self.path)
    }

    /// Reserves slabs for streaming `size_bytes` of `layer_digest` directly into the pool.
    pub fn reserve_slabs(
        self: &Arc<Self>,
        layer_digest: impl Into<String>,
        size_bytes: u64,
    ) -> Result<InsertReservation, Error> {
        let layer_digest = layer_digest.into();
        if size_bytes == 0 {
            return Err(Error::InvalidChain("size_bytes must be > 0".into()));
        }

        let needed_slabs = size_bytes.div_ceil(SLAB_SIZE_BYTES) as usize;
        let mut state = self.state.lock().unwrap();

        if let Some(existing) = state.chains.get(&layer_digest) {
            return Ok(InsertReservation::AlreadyPresent(existing.segments.clone()));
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

        Ok(InsertReservation::Writer(SlabWriter {
            pool: Arc::clone(self),
            layer_digest,
            size_bytes,
            slabs,
            slab_pos: 0,
            in_slab_offset: 0,
            bytes_written: 0,
            committed: false,
        }))
    }

    /// Inserts an EROFS image file into the pool under `chain_id`.
    pub fn insert_chain_file(
        &self,
        chain_id: impl Into<String>,
        erofs_path: impl AsRef<Path>,
    ) -> Result<Vec<LinearSegment>, Error> {
        let chain_id = chain_id.into();
        if let Some(existing) = self.state.lock().unwrap().chains.get(&chain_id) {
            return Ok(existing.segments.clone());
        }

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
        if size_bytes == 0 {
            return Err(Error::InvalidChain("size_bytes must be > 0".into()));
        }

        let needed_slabs = size_bytes.div_ceil(SLAB_SIZE_BYTES) as usize;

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

        if let Err(err) = self.write_data_to_slabs(reader, &allocated_slabs, size_bytes) {
            self.reclaim_and_release_slabs(allocated_slabs);

            return Err(err);
        }

        let segments = coalesce_segments(&allocated_slabs, size_bytes);

        let mut state = self.state.lock().unwrap();
        if let Some(existing) = state.chains.get(&chain_id) {
            let existing_segments = existing.segments.clone();
            drop(state);
            self.reclaim_and_release_slabs(allocated_slabs);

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
        let free_slabs = state.free_slabs.len();
        drop(state);
        self.record_size_metrics(free_slabs);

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
        pmem_metrics::active_leases().set(state.leases.len() as u64);

        Some(ChainLease {
            lease_id,
            layer_digest: chain_id.to_owned(),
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
            pmem_metrics::active_leases().set(state.leases.len() as u64);
            state.detach_lease_from_chain(&record.chain_id, lease_id)
        };

        if let Some(slabs) = reclaimed {
            self.reclaim_and_release_slabs(slabs);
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
            pmem_metrics::active_leases().set(state.leases.len() as u64);

            (vm_leases.len(), reclaimed)
        };

        if !reclaimed_slabs.is_empty() {
            self.reclaim_and_release_slabs(reclaimed_slabs);
        }

        released_count
    }

    /// Reads up to `buf.len()` bytes from a leased layer at logical byte `offset`.
    ///
    /// Returns `Ok(0)` once `offset >= lease.size_bytes`.
    pub fn read_lease_at(
        &self,
        lease: &ChainLease,
        offset: u64,
        buf: &mut [u8],
    ) -> io::Result<usize> {
        if offset >= lease.size_bytes || buf.is_empty() {
            return Ok(0);
        }

        let max_read = (buf.len() as u64).min(lease.size_bytes - offset) as usize;
        let idx = lease.segments.partition_point(|seg| {
            (seg.logical_start_sector + seg.sector_count) * SECTOR_SIZE <= offset
        });
        let Some(seg) = lease.segments.get(idx) else {
            return Ok(0);
        };

        let seg_start = seg.logical_start_sector * SECTOR_SIZE;
        let seg_len = seg.sector_count * SECTOR_SIZE;
        if offset < seg_start {
            return Ok(0);
        }

        let in_seg = offset - seg_start;
        let phys_offset = seg.physical_start_sector * SECTOR_SIZE + in_seg;
        let to_read = max_read.min((seg_len - in_seg) as usize);

        self.file.read_at(&mut buf[..to_read], phys_offset)
    }

    /// Removes `chain_id` from the pool, returning `true` if its slabs were reclaimed immediately
    /// or `false` if eviction is deferred until active leases are released.
    pub fn remove_chain(&self, chain_id: &str) -> Result<bool, Error> {
        let reclaimed = self.state.lock().unwrap().request_chain_removal(chain_id)?;

        if let Some(slabs) = reclaimed {
            self.reclaim_and_release_slabs(slabs);

            Ok(true)
        } else {
            Ok(false)
        }
    }

    fn write_data_to_slabs<R: Read>(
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

    fn reclaim_and_release_slabs(&self, slabs: Vec<u64>) {
        self.reclaim_slabs(&slabs);
        let free_slabs = {
            let mut state = self.state.lock().unwrap();
            state.free_slabs.extend(slabs);
            state.free_slabs.len()
        };
        self.record_size_metrics(free_slabs);
    }

    fn reclaim_slabs(&self, slabs: &[u64]) {
        for &slab_idx in slabs {
            let offset = slab_idx * SLAB_SIZE_BYTES;
            let _ = punch_hole(&self.file, offset, SLAB_SIZE_BYTES);
        }
    }

    fn record_size_metrics(&self, free_slabs: usize) {
        let used_slabs = self.total_slab_count().saturating_sub(free_slabs) as u64;
        let logical_bytes = used_slabs * SLAB_SIZE_BYTES;
        pmem_metrics::backing_file_logical_bytes().set(logical_bytes);

        if let Ok(meta) = self.file.metadata() {
            let physical_bytes = meta.blocks() * SECTOR_SIZE;
            pmem_metrics::backing_file_physical_bytes().set(physical_bytes);
        }
    }
}

/// Result of [`PmemPool::begin_insert`].
pub enum InsertReservation {
    AlreadyPresent(Vec<LinearSegment>),
    Writer(SlabWriter),
}

/// Streaming writer for reserved slabs in [`PmemPool`]; rolls back and punches holes on drop
/// unless [`SlabWriter::finish`] commits the layer.
pub struct SlabWriter {
    pool: Arc<PmemPool>,
    layer_digest: String,
    size_bytes: u64,
    slabs: Vec<u64>,
    slab_pos: usize,
    in_slab_offset: u64,
    bytes_written: u64,
    committed: bool,
}

impl SlabWriter {
    pub fn write_chunk(&mut self, mut data: &[u8]) -> Result<(), Error> {
        let new_total = self
            .bytes_written
            .checked_add(data.len() as u64)
            .ok_or_else(|| {
                Error::Io(io::Error::new(io::ErrorKind::InvalidData, "size overflow"))
            })?;
        if new_total > self.size_bytes {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::InvalidData,
                format!(
                    "stream exceeded declared size_bytes ({} > {})",
                    new_total, self.size_bytes
                ),
            )));
        }

        while !data.is_empty() {
            let slab_idx = self.slabs[self.slab_pos];
            let avail = (SLAB_SIZE_BYTES - self.in_slab_offset) as usize;
            let to_write = data.len().min(avail);
            let file_offset = slab_idx * SLAB_SIZE_BYTES + self.in_slab_offset;

            self.pool
                .file
                .write_all_at(&data[..to_write], file_offset)?;

            data = &data[to_write..];
            self.in_slab_offset += to_write as u64;
            self.bytes_written += to_write as u64;
            if self.in_slab_offset == SLAB_SIZE_BYTES {
                self.slab_pos += 1;
                self.in_slab_offset = 0;
            }
        }

        Ok(())
    }

    pub fn finish(mut self) -> Result<Vec<LinearSegment>, Error> {
        if self.bytes_written != self.size_bytes {
            return Err(Error::Io(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                format!(
                    "stream ended early: wrote {} of {} bytes",
                    self.bytes_written, self.size_bytes
                ),
            )));
        }

        self.pool.file.sync_data()?;

        let segments = coalesce_segments(&self.slabs, self.size_bytes);
        let mut state = self.pool.state.lock().unwrap();
        if let Some(existing) = state.chains.get(&self.layer_digest) {
            return Ok(existing.segments.clone());
        }

        let slabs = std::mem::take(&mut self.slabs);
        let layer_digest = std::mem::take(&mut self.layer_digest);
        state.chains.insert(
            layer_digest,
            ChainEntry {
                size_bytes: self.size_bytes,
                slabs,
                segments: segments.clone(),
                active_leases: HashSet::new(),
                evict_on_release: false,
            },
        );
        self.committed = true;
        let free_slabs = state.free_slabs.len();
        drop(state);
        self.pool.record_size_metrics(free_slabs);

        Ok(segments)
    }
}

impl Drop for SlabWriter {
    fn drop(&mut self) {
        if !self.committed && !self.slabs.is_empty() {
            let slabs = std::mem::take(&mut self.slabs);
            self.pool.reclaim_and_release_slabs(slabs);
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
    use std::time::{SystemTime, UNIX_EPOCH};

    use super::*;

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
    fn serializes_default_shared_pmem_as_read_only() {
        let pmem = SharedPmem::try_new("pmem0", "/var/cache/erofs/pool.img").unwrap();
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
        let pmem = SharedPmem::try_new("base_rootfs.1", "/var/cache/erofs/base.erofs")
            .unwrap()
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
            let err = SharedPmem::try_new(bad_id, "/var/cache/erofs/pool.img").unwrap_err();
            assert!(matches!(err, Error::InvalidPmemId(_)));
        }

        let err = SharedPmem::try_new("pmem0", "").unwrap_err();
        assert!(matches!(err, Error::InvalidPath(_)));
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
}

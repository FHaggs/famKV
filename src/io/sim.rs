use super::buf::BLOCK_SIZE;
use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

// Simulated deterministic IO for the simulator
use super::completion::Slot;
use super::{Buf, BufferPool, CompletionArena, FileId, Io, Op};
use crate::prng::{Prng, Ratio};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FaultConfig {
    pub read_latency_mean: u64,
    pub write_latency_mean: u64,
    pub fsync_latency_mean: u64,
    pub clog_prob: Ratio,
    pub clog_duration_min: u64,
    pub clog_duration_max: u64,
    pub clog_extra_ticks: u64,
    pub short_read_prob: Ratio,
    pub short_write_prob: Ratio,
    pub read_eio_prob: Ratio,
    pub write_eio_prob: Ratio,
    pub fsync_eio_prob: Ratio,
    pub crash_drop_prob: Ratio,
    pub crash_tear_prob: Ratio,
}

impl FaultConfig {
    /// Deterministic 1-tick completions with no faults or clogs.
    pub const fn none() -> Self {
        Self {
            read_latency_mean: 1,
            write_latency_mean: 1,
            fsync_latency_mean: 1,
            clog_prob: Ratio::ZERO,
            clog_duration_min: 0,
            clog_duration_max: 0,
            clog_extra_ticks: 0,
            short_read_prob: Ratio::ZERO,
            short_write_prob: Ratio::ZERO,
            read_eio_prob: Ratio::ZERO,
            write_eio_prob: Ratio::ZERO,
            fsync_eio_prob: Ratio::ZERO,
            crash_drop_prob: Ratio::ZERO,
            crash_tear_prob: Ratio::ZERO,
        }
    }

    /// Variable latencies that reorder completions without injecting errors.
    pub const fn reordering_only() -> Self {
        Self {
            read_latency_mean: 3,
            write_latency_mean: 4,
            fsync_latency_mean: 8,
            ..Self::none()
        }
    }

    /// Swarm-testing fault profile drawn from `prng`.
    ///
    /// Different seeds turn different fault classes on or off so runs explore
    /// distinct regimes (heavy reordering, clogs, short IO, EIO bursts, crashes).
    pub fn random(prng: &mut Prng) -> Self {
        let maybe_ratio = |prng: &mut Prng, enable_prob: Ratio, max_num: u64, den: u64| {
            if prng.chance(enable_prob) {
                Ratio::new(prng.range_inclusive(1, max_num), den)
            } else {
                Ratio::ZERO
            }
        };

        let clogs_on = prng.chance(Ratio::new(1, 2));
        let (clog_prob, clog_duration_min, clog_duration_max, clog_extra_ticks) = if clogs_on {
            let min = prng.range_inclusive(2, 10);
            let max = prng.range_inclusive(min, min + 20);
            (
                Ratio::new(prng.range_inclusive(1, 10), 100),
                min,
                max,
                prng.range_inclusive(5, 25),
            )
        } else {
            (Ratio::ZERO, 0, 0, 0)
        };

        Self {
            read_latency_mean: prng.range_inclusive(1, 6),
            write_latency_mean: prng.range_inclusive(1, 8),
            fsync_latency_mean: prng.range_inclusive(2, 16),
            clog_prob,
            clog_duration_min,
            clog_duration_max,
            clog_extra_ticks,
            short_read_prob: maybe_ratio(prng, Ratio::new(1, 2), 15, 100),
            short_write_prob: maybe_ratio(prng, Ratio::new(1, 2), 15, 100),
            read_eio_prob: maybe_ratio(prng, Ratio::new(1, 2), 10, 100),
            write_eio_prob: maybe_ratio(prng, Ratio::new(1, 2), 10, 100),
            fsync_eio_prob: maybe_ratio(prng, Ratio::new(1, 2), 10, 100),
            crash_drop_prob: maybe_ratio(prng, Ratio::new(2, 3), 100, 100),
            crash_tear_prob: maybe_ratio(prng, Ratio::new(2, 3), 60, 100),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
struct InFlight {
    ready_at_tick: u64,
    tie_breaker: u64,
    slot_idx: u32,
}

struct SimIoInner {
    pool: BufferPool,
    arena: CompletionArena,
    in_flight_handles: BTreeSet<InFlight>, // idx of handles
    open_fds: BTreeMap<FileId, usize>,     // FileId -> disk file index
    disk: SimDisk,
    tick: u64,
    fault_config: FaultConfig,
    prng: Prng,
    next_fd: i32,
    clog_until: u64,
}

impl SimIoInner {
    fn alloc_fd(&mut self, file_idx: usize) -> FileId {
        let fd = FileId(self.next_fd);
        self.next_fd += 1;
        self.open_fds.insert(fd, file_idx);
        fd
    }

    fn has_in_flight_ops(&self, fd: FileId) -> bool {
        for in_flight in &self.in_flight_handles {
            match self.arena.get_slot(in_flight.slot_idx) {
                Slot::Free { .. } => unreachable!("in-flight handle points to free slot"),
                Slot::Done { .. } => unreachable!("in-flight handle points to done slot"),
                Slot::Pending(op) | Slot::Abandoned(op) => {
                    if op.fd() == fd {
                        return true;
                    }
                }
            }
        }
        false
    }

    fn exec_slot(&mut self, slot_idx: u32) -> i32 {
        todo!()
    }

    fn submit(&mut self, op: Op, mean_latency: u64) -> Result<super::CompletionHandle, Op> {
        let handle = self.arena.alloc(op)?;
        let base = self.prng.geometric(mean_latency).max(1);

        let tie_breaker = self.prng.next_u64();
        self.in_flight_handles.insert(InFlight {
            ready_at_tick: self.tick + base,
            tie_breaker,
            slot_idx: handle.idx(),
        });
        Ok(handle)
    }

    // Take the in-flight operations and advance the simulation by one tick
    // This acts like the kernel
    fn advance(&mut self) {
        self.tick += 1;

        // Checa clog antes do loop (se já estiver em clog, ou sortear um novo)
        if self.tick < self.clog_until {
            return;
        }
        if self.prng.chance(self.fault_config.clog_prob) {
            let dur = self.prng.range_inclusive(
                self.fault_config.clog_duration_min,
                self.fault_config.clog_duration_max,
            );
            self.clog_until = self.tick + dur;
            return;
        }

        while let Some(&entry) = self.in_flight_handles.first() {
            if entry.ready_at_tick > self.tick {
                break;
            }
            self.in_flight_handles.pop_first();

            let result = self.exec_slot(entry.slot_idx);
            if let Some(abandoned_op) = self.arena.complete(entry.slot_idx, result)
                && let Some(buf) = abandoned_op.into_buf()
            {
                self.pool.release(buf);
            }
        }
    }
}

pub struct SimIo {
    inner: RefCell<SimIoInner>,
}

/// The disk. Outlives a crash; everything else does not.
pub struct SimDisk {
    files: Vec<SimFile>,
}

impl SimDisk {
    pub fn new() -> Self {
        Self { files: Vec::new() }
    }

    /// Pre-creates a fixed-size zeroed file on disk.
    pub fn create_file(&mut self, path: &str, n_blocks: usize) {
        assert!(
            self.find_file(path).is_none(),
            "file already exists: {path}"
        );
        self.files.push(SimFile::new(path.to_string(), n_blocks));
    }

    fn find_file(&self, path: &str) -> Option<usize> {
        self.files.iter().position(|f| f.path == path)
    }
}

impl Default for SimDisk {
    fn default() -> Self {
        Self::new()
    }
}

struct SimFile {
    path: String,
    blocks: Vec<DiskBlock>,
}

impl SimFile {
    fn new(path: String, n_blocks: usize) -> Self {
        Self {
            path,
            blocks: vec![DiskBlock::Clean([0; BLOCK_SIZE]); n_blocks],
        }
    }
}

const SECTOR_SIZE: usize = 512;
const SECTORS_PER_BLOCK: usize = BLOCK_SIZE / SECTOR_SIZE;

type BlockBytes = [u8; BLOCK_SIZE];

#[derive(Clone)]
enum DiskBlock {
    // On non-volatile flash. Guaranteed to survive power loss as-is.
    Clean(BlockBytes),
    // Modified since the last `fsync`.
    Dirty {
        /// What was on flash at the last `fsync`.
        media: BlockBytes,
        /// What sits in the drive's volatile RAM cache (`read` sees this).
        volatile: BlockBytes,
    },
}

impl Io for SimIo {
    fn open(&self, path: &str) -> std::io::Result<FileId> {
        let mut inner = self.inner.borrow_mut();
        let file_idx = inner
            .disk
            .find_file(path)
            .ok_or_else(|| std::io::Error::from(std::io::ErrorKind::NotFound))?;
        Ok(inner.alloc_fd(file_idx))
    }

    fn close(&self, fd: FileId) -> std::io::Result<()> {
        let mut inner = self.inner.borrow_mut();
        assert!(
            !inner.has_in_flight_ops(fd),
            "closed {fd:?} while operations are still in flight"
        );
        match inner.open_fds.remove(&fd) {
            Some(_) => Ok(()),
            None => Err(std::io::Error::from_raw_os_error(libc::EBADF)),
        }
    }

    fn acquire(&mut self) -> Option<Buf> {
        self.inner.get_mut().pool.acquire()
    }

    fn release(&mut self, buf: Buf) {
        self.inner.get_mut().pool.release(buf);
    }

    fn read(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<super::CompletionHandle, Buf> {
        let op = Op::Read { fd, offset, buf };
        let inner = self.inner.get_mut();
        let mean = inner.fault_config.read_latency_mean;
        match inner.submit(op, mean) {
            Ok(handle) => Ok(handle),
            Err(Op::Read { buf, .. }) => Err(buf),
            _ => unreachable!("submit returned Err with non-read op"),
        }
    }

    fn write(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<super::CompletionHandle, Buf> {
        let op = Op::Write { fd, offset, buf };
        let inner = self.inner.get_mut();
        let mean = inner.fault_config.write_latency_mean;
        match inner.submit(op, mean) {
            Ok(handle) => Ok(handle),
            Err(Op::Write { buf, .. }) => Err(buf),
            _ => unreachable!("submit returned Err with non-write op"),
        }
    }

    fn fsync(&mut self, fd: FileId) -> Option<super::CompletionHandle> {
        let op = Op::Fsync { fd };
        let inner = self.inner.get_mut();
        let mean = inner.fault_config.fsync_latency_mean;
        match inner.submit(op, mean) {
            Ok(handle) => Some(handle),
            Err(Op::Fsync { .. }) => None,
            _ => unreachable!("submit returned Err with non-fsync op"),
        }
    }

    fn try_take(
        &mut self,
        h: super::CompletionHandle,
    ) -> Result<super::Output, super::CompletionHandle> {
        self.inner.get_mut().arena.try_take(h)
    }

    fn step(&mut self) -> std::io::Result<()> {
        todo!()
    }

    fn abandon(&mut self, h: super::CompletionHandle) {
        todo!()
    }
}

//! Deterministic simulated IO backend (TigerBeetle-style).

use super::{Buf, BufferPool, CompletionArena, CompletionHandle, FileId, Io, Op, Output};
use std::cmp::Ordering;
use std::collections::BinaryHeap;
use std::io;

const SECTOR_SIZE: usize = 512;

/// Exact integer probability `num / den` (`0 <= num <= den`, `den > 0`).
///
/// Avoids floating point so simulations reproduce identically across builds
/// and targets.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Ratio {
    pub num: u64,
    pub den: u64,
}

impl Ratio {
    pub const ZERO: Self = Self { num: 0, den: 1 };
    pub const ONE: Self = Self { num: 1, den: 1 };

    pub const fn new(num: u64, den: u64) -> Self {
        assert!(den > 0 && num <= den, "invalid ratio");
        Self { num, den }
    }
}

/// Deterministic Xoshiro256++ PRNG seeded via SplitMix64.
#[derive(Debug, Clone)]
pub struct Prng {
    s: [u64; 4],
}

impl Prng {
    pub fn from_seed(seed: u64) -> Self {
        let mut z = seed;
        let mut next = || {
            z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
            let mut x = z;
            x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
            x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
            x ^ (x >> 31)
        };
        Self {
            s: [next(), next(), next(), next()],
        }
    }

    pub fn next_u64(&mut self) -> u64 {
        let result = self.s[0]
            .wrapping_add(self.s[3])
            .rotate_left(23)
            .wrapping_add(self.s[0]);
        let t = self.s[1] << 17;
        self.s[2] ^= self.s[0];
        self.s[3] ^= self.s[1];
        self.s[1] ^= self.s[2];
        self.s[0] ^= self.s[3];
        self.s[2] ^= t;
        self.s[3] = self.s[3].rotate_left(45);
        result
    }

    pub fn child(&mut self) -> Self {
        Self::from_seed(self.next_u64())
    }

    pub fn range_inclusive(&mut self, min: u64, max: u64) -> u64 {
        assert!(min <= max, "empty range");
        if min == max {
            return min;
        }
        let span = max.wrapping_sub(min);
        if span == u64::MAX {
            return self.next_u64();
        }
        let bound = span + 1;
        let threshold = bound.wrapping_neg() % bound;
        loop {
            let r = self.next_u64();
            if r >= threshold {
                return min + (r % bound);
            }
        }
    }

    pub fn chance(&mut self, ratio: Ratio) -> bool {
        if ratio.num == 0 {
            false
        } else if ratio.num == ratio.den {
            true
        } else {
            self.range_inclusive(0, ratio.den - 1) < ratio.num
        }
    }

    /// Integer geometric latency sample starting at `1`, capped at `16 * mean`.
    pub fn geometric(&mut self, mean: u64) -> u64 {
        if mean <= 1 {
            return mean;
        }
        let cap = mean.saturating_mul(16);
        let mut ticks = 1u64;
        while ticks < cap && self.range_inclusive(0, mean - 1) != 0 {
            ticks += 1;
        }
        ticks
    }

    pub fn shuffle<T>(&mut self, slice: &mut [T]) {
        for i in (1..slice.len()).rev() {
            let j = self.range_inclusive(0, i as u64) as usize;
            slice.swap(i, j);
        }
    }

    pub fn fill_bytes(&mut self, dst: &mut [u8]) {
        let (chunks, rem) = dst.as_chunks_mut::<8>();
        for chunk in chunks {
            chunk.copy_from_slice(&self.next_u64().to_le_bytes());
        }
        if !rem.is_empty() {
            let bytes = self.next_u64().to_le_bytes();
            rem.copy_from_slice(&bytes[..rem.len()]);
        }
    }
}

/// Latency and fault parameters for [`SimIo`].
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
            crash_drop_prob: maybe_ratio(prng, Ratio::new(2, 3), 60, 100),
            crash_tear_prob: maybe_ratio(prng, Ratio::new(2, 3), 60, 100),
        }
    }
}

#[derive(Debug, Clone)]
struct DirtyWrite {
    offset: u64,
    data: Vec<u8>,
}

#[derive(Debug, Clone)]
struct SimFile {
    path: String,
    durable: Vec<u8>,
    dirty: Vec<DirtyWrite>,
}

impl SimFile {
    fn visible_len(&self) -> u64 {
        let mut len = self.durable.len() as u64;
        for w in &self.dirty {
            let end = w.offset.saturating_add(w.data.len() as u64);
            if end > len {
                len = end;
            }
        }
        len
    }

    fn read_visible(&self, offset: u64, dst: &mut [u8]) {
        dst.fill(0);
        copy_overlapping(&mut *dst, offset, 0, &self.durable);
        for w in &self.dirty {
            copy_overlapping(&mut *dst, offset, w.offset, &w.data);
        }
    }

    fn flush_dirty(&mut self) {
        for w in self.dirty.drain(..) {
            apply_range(&mut self.durable, w.offset, &w.data);
        }
    }
}

fn copy_overlapping(dst: &mut [u8], dst_offset: u64, src_offset: u64, src: &[u8]) {
    let dst_end = dst_offset.saturating_add(dst.len() as u64);
    let src_end = src_offset.saturating_add(src.len() as u64);
    let start = dst_offset.max(src_offset);
    let end = dst_end.min(src_end);
    if start >= end {
        return;
    }
    let len = (end - start) as usize;
    let d_start = (start - dst_offset) as usize;
    let s_start = (start - src_offset) as usize;
    dst[d_start..d_start + len].copy_from_slice(&src[s_start..s_start + len]);
}

fn apply_range(durable: &mut Vec<u8>, offset: u64, data: &[u8]) {
    if data.is_empty() {
        return;
    }
    let start = offset as usize;
    let end = start
        .checked_add(data.len())
        .expect("simulated file offset overflow");
    if end > durable.len() {
        durable.resize(end, 0);
    }
    durable[start..end].copy_from_slice(data);
}

fn apply_torn_write(durable: &mut Vec<u8>, offset: u64, data: &[u8], prng: &mut Prng) {
    if data.len() >= SECTOR_SIZE * 2 {
        let sectors = data.len().div_ceil(SECTOR_SIZE);
        let cut = prng.range_inclusive(1, (sectors - 1) as u64) as usize;
        let split = cut * SECTOR_SIZE;
        if prng.chance(Ratio::new(1, 2)) {
            apply_range(durable, offset, &data[..split]);
        } else {
            apply_range(durable, offset.saturating_add(split as u64), &data[split..]);
        }
    } else if data.len() >= 2 {
        let cut = prng.range_inclusive(1, (data.len() - 1) as u64) as usize;
        apply_range(durable, offset, &data[..cut]);
    }
}

/// The persistent medium. Outlives [`SimIo::crash`]; everything else does not.
#[derive(Debug, Default, Clone)]
pub struct SimDisk {
    files: Vec<SimFile>,
}

impl SimDisk {
    pub fn new() -> Self {
        Self { files: Vec::new() }
    }

    pub fn create_file(&mut self, path: impl Into<String>, initial_data: Vec<u8>) {
        let path = path.into();
        assert!(
            !self.files.iter().any(|f| f.path == path),
            "file already exists: {path}"
        );
        self.files.push(SimFile {
            path,
            durable: initial_data,
            dirty: Vec::new(),
        });
    }

    pub fn create_zeroed_file(&mut self, path: impl Into<String>, size: usize) {
        self.create_file(path, vec![0; size]);
    }

    pub fn durable_bytes(&self, path: &str) -> Option<&[u8]> {
        self.files
            .iter()
            .find(|f| f.path == path)
            .map(|f| f.durable.as_slice())
    }

    pub fn corrupt_byte(&mut self, path: &str, offset: usize, xor_mask: u8) {
        let file = self
            .files
            .iter_mut()
            .find(|f| f.path == path)
            .expect("file exists on disk");
        file.durable[offset] ^= xor_mask;
    }
}

/// Min-heap entry (ordering reversed so `BinaryHeap` pops the earliest ready op).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct InFlight {
    ready_at: u64,
    tie_breaker: u64,
    slot_idx: u32,
}

impl Ord for InFlight {
    fn cmp(&self, other: &Self) -> Ordering {
        other
            .ready_at
            .cmp(&self.ready_at)
            .then_with(|| other.tie_breaker.cmp(&self.tie_breaker))
            .then_with(|| other.slot_idx.cmp(&self.slot_idx))
    }
}

impl PartialOrd for InFlight {
    fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
        Some(self.cmp(other))
    }
}

fn reclaim(pool: &mut BufferPool, op: Op) {
    if let Some(buf) = op.into_buf() {
        pool.release(buf);
    }
}

fn resolve_file<'a>(
    open_fds: &[Option<usize>],
    files: &'a mut [SimFile],
    fd: FileId,
) -> Option<&'a mut SimFile> {
    let slot = usize::try_from(fd.0).ok()?;
    let file_idx = (*open_fds.get(slot)?)?;
    files.get_mut(file_idx)
}

fn pick_short_len(prng: &mut Prng, max_len: usize) -> usize {
    if max_len <= 1 {
        max_len
    } else {
        prng.range_inclusive(1, (max_len - 1) as u64) as usize
    }
}

fn execute_op(
    op: &mut Op,
    open_fds: &[Option<usize>],
    files: &mut [SimFile],
    prng: &mut Prng,
    config: &FaultConfig,
) -> i32 {
    match op {
        Op::Read { fd, offset, buf } => {
            let Some(file) = resolve_file(open_fds, files, *fd) else {
                return -libc::EBADF;
            };
            if prng.chance(config.read_eio_prob) {
                return -libc::EIO;
            }
            let avail = file.visible_len().saturating_sub(*offset);
            let max_len = (buf.len() as u64).min(avail) as usize;
            if max_len == 0 {
                return 0;
            }
            let n = if prng.chance(config.short_read_prob) {
                pick_short_len(prng, max_len)
            } else {
                max_len
            };
            file.read_visible(*offset, &mut buf[..n]);
            n as i32
        }
        Op::Write { fd, offset, buf } => {
            let Some(file) = resolve_file(open_fds, files, *fd) else {
                return -libc::EBADF;
            };
            if prng.chance(config.write_eio_prob) {
                return -libc::EIO;
            }
            let n = if buf.len() > 1 && prng.chance(config.short_write_prob) {
                pick_short_len(prng, buf.len())
            } else {
                buf.len()
            };
            file.dirty.push(DirtyWrite {
                offset: *offset,
                data: buf[..n].to_vec(),
            });
            n as i32
        }
        Op::Fsync { fd } => {
            let Some(file) = resolve_file(open_fds, files, *fd) else {
                return -libc::EBADF;
            };
            if prng.chance(config.fsync_eio_prob) {
                return -libc::EIO;
            }
            file.flush_dirty();
            0
        }
    }
}

/// Simulated deterministic `Io` backed by [`SimDisk`] and an in-process PRNG.
pub struct SimIo {
    pool: BufferPool,
    arena: CompletionArena,
    disk: SimDisk,
    open_fds: Vec<Option<usize>>,
    tick: u64,
    clog_until: u64,
    in_flight: BinaryHeap<InFlight>,
    prng: Prng,
    config: FaultConfig,
}

impl SimIo {
    pub fn new(
        disk: SimDisk,
        n_blocks: usize,
        n_slots: u32,
        seed: u64,
        config: FaultConfig,
    ) -> Self {
        Self {
            pool: BufferPool::new(n_blocks),
            arena: CompletionArena::new(n_slots),
            disk,
            open_fds: Vec::new(),
            tick: 0,
            clog_until: 0,
            in_flight: BinaryHeap::new(),
            prng: Prng::from_seed(seed),
            config,
        }
    }

    pub fn tick(&self) -> u64 {
        self.tick
    }

    pub fn disk(&self) -> &SimDisk {
        &self.disk
    }

    pub fn disk_mut(&mut self) -> &mut SimDisk {
        &mut self.disk
    }

    pub fn into_disk(self) -> SimDisk {
        self.disk
    }

    fn submit(&mut self, op: Op, mean_latency: u64) -> Result<CompletionHandle, Op> {
        let handle = self.arena.alloc(op)?;
        let base = self.prng.geometric(mean_latency).max(1);
        let extra = if self.tick < self.clog_until {
            self.config.clog_extra_ticks
        } else {
            0
        };
        let ready_at = self.tick.saturating_add(base).saturating_add(extra);
        let tie_breaker = self.prng.next_u64();
        self.in_flight.push(InFlight {
            ready_at,
            tie_breaker,
            slot_idx: handle.idx(),
        });
        Ok(handle)
    }

    /// Simulates a sudden power loss.
    ///
    /// Drops all volatile IO state (in-flight handles, open descriptors, clog
    /// state), reclaims every buffer back into the pool, and randomly drops,
    /// tears (at 512 B sector granularity), or persists uncommitted writes.
    pub fn crash(&mut self) {
        let Self {
            pool,
            arena,
            disk,
            open_fds,
            clog_until,
            in_flight,
            prng,
            config,
            ..
        } = self;

        arena.reset(
            |op| {
                if let Op::Write { fd, offset, buf } = op
                    && let Some(file) = resolve_file(open_fds, &mut disk.files, *fd)
                {
                    file.dirty.push(DirtyWrite {
                        offset: *offset,
                        data: buf.to_vec(),
                    });
                }
            },
            |op| reclaim(pool, op),
        );

        in_flight.clear();
        open_fds.clear();
        *clog_until = 0;

        for file in &mut disk.files {
            let mut pending = std::mem::take(&mut file.dirty);
            prng.shuffle(&mut pending);
            for w in pending {
                if prng.chance(config.crash_drop_prob) {
                    continue;
                }
                if prng.chance(config.crash_tear_prob) {
                    apply_torn_write(&mut file.durable, w.offset, &w.data, prng);
                } else {
                    apply_range(&mut file.durable, w.offset, &w.data);
                }
            }
        }
    }
}

impl Io for SimIo {
    fn open(&mut self, path: &str) -> io::Result<FileId> {
        let Some(file_idx) = self.disk.files.iter().position(|f| f.path == path) else {
            return Err(io::Error::from_raw_os_error(libc::ENOENT));
        };
        if let Some((fd, slot)) = self
            .open_fds
            .iter_mut()
            .enumerate()
            .find(|(_, s)| s.is_none())
        {
            *slot = Some(file_idx);
            Ok(FileId(fd as i32))
        } else {
            let fd = self.open_fds.len();
            self.open_fds.push(Some(file_idx));
            Ok(FileId(fd as i32))
        }
    }

    fn close(&mut self, fd: FileId) -> io::Result<()> {
        let Ok(slot_idx) = usize::try_from(fd.0) else {
            return Err(io::Error::from_raw_os_error(libc::EBADF));
        };
        let Some(slot) = self.open_fds.get_mut(slot_idx) else {
            return Err(io::Error::from_raw_os_error(libc::EBADF));
        };
        if slot.is_none() {
            return Err(io::Error::from_raw_os_error(libc::EBADF));
        }
        *slot = None;
        Ok(())
    }

    fn acquire(&mut self) -> Option<Buf> {
        self.pool.acquire()
    }

    fn release(&mut self, buf: Buf) {
        self.pool.release(buf);
    }

    fn read(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<CompletionHandle, Buf> {
        let op = Op::Read { fd, offset, buf };
        let mean = self.config.read_latency_mean;
        match self.submit(op, mean) {
            Ok(handle) => Ok(handle),
            Err(op) => Err(op.into_buf().expect("a read always has a buffer")),
        }
    }

    fn write(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<CompletionHandle, Buf> {
        let op = Op::Write { fd, offset, buf };
        let mean = self.config.write_latency_mean;
        match self.submit(op, mean) {
            Ok(handle) => Ok(handle),
            Err(op) => Err(op.into_buf().expect("a write always has a buffer")),
        }
    }

    fn fsync(&mut self, fd: FileId) -> Option<CompletionHandle> {
        let op = Op::Fsync { fd };
        let mean = self.config.fsync_latency_mean;
        self.submit(op, mean).ok()
    }

    fn try_take(&mut self, h: CompletionHandle) -> Result<Output, CompletionHandle> {
        self.arena.try_take(h)
    }

    fn step(&mut self) -> io::Result<()> {
        self.tick = self.tick.saturating_add(1);
        if self.tick >= self.clog_until && self.prng.chance(self.config.clog_prob) {
            let dur = self
                .prng
                .range_inclusive(self.config.clog_duration_min, self.config.clog_duration_max);
            self.clog_until = self.tick.saturating_add(dur);
        }

        let Self {
            pool,
            arena,
            disk,
            open_fds,
            tick,
            in_flight,
            prng,
            config,
            ..
        } = self;

        while in_flight.peek().is_some_and(|top| top.ready_at <= *tick) {
            let Some(item) = in_flight.pop() else {
                break;
            };
            let op = arena.op_mut(item.slot_idx);
            let res = execute_op(op, open_fds, &mut disk.files, prng, config);
            if let Some(op) = arena.complete(item.slot_idx, res) {
                reclaim(pool, op);
            }
        }
        Ok(())
    }

    fn abandon(&mut self, h: CompletionHandle) {
        if let Some(op) = self.arena.abandon(h) {
            reclaim(&mut self.pool, op);
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::buf::BLOCK_SIZE;
    use crate::io::contract_tests::{FILE_BLOCKS, TIMEOUT, TestIo, offset, run_file_model, wait};
    use hegel::TestCase;
    use hegel::generators as gs;
    use std::time::Instant;

    const TEST_PATH: &str = "test.seg";

    fn sim_with_file(
        n_blocks: usize,
        n_slots: u32,
        seed: u64,
        config: FaultConfig,
    ) -> (SimIo, FileId) {
        let mut disk = SimDisk::new();
        disk.create_zeroed_file(TEST_PATH, FILE_BLOCKS * BLOCK_SIZE);
        let mut engine = SimIo::new(disk, n_blocks, n_slots, seed, config);
        let fd = engine.open(TEST_PATH).expect("file exists");
        (engine, fd)
    }

    fn submit_write(engine: &mut SimIo, fd: FileId, block: usize, value: u8) -> CompletionHandle {
        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(value);
        engine.write(fd, offset(block), buf).expect("a free slot")
    }

    fn finish_write(engine: &mut SimIo, h: CompletionHandle) {
        let out = wait(engine, h);
        assert_eq!(out.result().expect("write succeeds"), BLOCK_SIZE);
        engine.release(out.buf.expect("write hands its buffer back"));
    }

    fn submit_read(engine: &mut SimIo, fd: FileId, block: usize, want: u8) -> CompletionHandle {
        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(!want);
        engine.read(fd, offset(block), buf).expect("a free slot")
    }

    fn finish_read(engine: &mut SimIo, h: CompletionHandle, want: u8) {
        let out = wait(engine, h);
        assert_eq!(out.result().expect("read succeeds"), BLOCK_SIZE);
        let buf = out.buf.expect("read hands its buffer back");
        assert!(
            buf.iter().all(|&b| b == want),
            "want {want}, got {}",
            buf[0]
        );
        engine.release(buf);
    }

    #[hegel::test]
    fn file_matches_model(tc: TestCase) {
        let n_slots = tc.draw(gs::integers::<usize>().min_value(1).max_value(8));
        let seed = tc.draw(gs::integers::<u64>());
        let (engine, fd) = sim_with_file(
            n_slots + 1,
            n_slots as u32,
            seed,
            FaultConfig::reordering_only(),
        );
        run_file_model(tc, TestIo::Sim(engine), fd, n_slots);
    }

    #[test]
    fn completions_reach_their_owner() {
        let (mut engine, fd) = sim_with_file(2, 2, 42, FaultConfig::reordering_only());
        let a = submit_write(&mut engine, fd, 0, 1);
        let b = submit_write(&mut engine, fd, 1, 2);
        finish_write(&mut engine, b);
        finish_write(&mut engine, a);

        let a = submit_read(&mut engine, fd, 0, 1);
        let b = submit_read(&mut engine, fd, 1, 2);
        finish_read(&mut engine, b, 2);
        finish_read(&mut engine, a, 1);

        let a = submit_write(&mut engine, fd, 0, 3);
        let b = engine.fsync(fd).expect("a free slot");
        assert_eq!(wait(&mut engine, b).result().expect("fsync succeeds"), 0);
        finish_write(&mut engine, a);
    }

    #[test]
    fn abandoned_buffer_returns_with_its_completion() {
        let (mut engine, fd) = sim_with_file(1, 1, 7, FaultConfig::reordering_only());
        let h = submit_read(&mut engine, fd, 0, 0);
        engine.abandon(h);
        assert!(
            engine.acquire().is_none(),
            "buffer reused before its completion"
        );

        let start = Instant::now();
        while start.elapsed() < TIMEOUT {
            engine.step().expect("engine is usable");
            if engine.acquire().is_some() {
                return;
            }
        }
        panic!("abandoned buffer never came back");
    }

    #[test]
    fn abandoning_a_finished_op_returns_its_buffer() {
        let (mut engine, fd) = sim_with_file(1, 1, 1, FaultConfig::none());
        let h = submit_read(&mut engine, fd, 0, 0);
        engine.step().expect("engine is usable");
        engine.abandon(h);
        assert!(engine.acquire().is_some(), "buffer leaked");
    }

    #[test]
    fn full_arena_refuses_ops() {
        let (mut engine, fd) = sim_with_file(2, 1, 1, FaultConfig::reordering_only());
        let h = submit_write(&mut engine, fd, 0, 1);

        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(2);
        let buf = engine
            .write(fd, offset(1), buf)
            .expect_err("no free slot");
        let buf = engine.read(fd, offset(1), buf).expect_err("no free slot");
        assert!(engine.fsync(fd).is_none(), "no free slot");
        assert!(buf.iter().all(|&b| b == 2), "refusal changed the buffer");
        engine.release(buf);

        finish_write(&mut engine, h);
        let h = submit_read(&mut engine, fd, 1, 0);
        finish_read(&mut engine, h, 0);
    }

    #[test]
    fn op_error_reaches_its_owner() {
        let (mut engine, fd) = sim_with_file(1, 1, 1, FaultConfig::none());

        let buf = engine.acquire().expect("a free buffer");
        let h = engine.write(FileId(-1), 0, buf).expect("a free slot");
        let out = wait(&mut engine, h);
        assert_eq!(
            out.result().expect_err("bad fd must fail").raw_os_error(),
            Some(libc::EBADF)
        );
        engine.release(out.buf.expect("a failed write hands its buffer back"));

        let h = engine.fsync(FileId(-1)).expect("the slot is free again");
        assert_eq!(
            wait(&mut engine, h)
                .result()
                .expect_err("bad fd must fail")
                .raw_os_error(),
            Some(libc::EBADF)
        );

        engine.close(fd).expect("close succeeds");
        let h = engine.fsync(fd).expect("the slot is free again");
        assert_eq!(
            wait(&mut engine, h)
                .result()
                .expect_err("closed fd must fail")
                .raw_os_error(),
            Some(libc::EBADF)
        );

        let fd = engine.open(TEST_PATH).expect("file still exists");
        let h = engine.fsync(fd).expect("the slot is free again");
        assert_eq!(wait(&mut engine, h).result().expect("fsync succeeds"), 0);
    }

    #[test]
    fn opened_file_is_readable_and_writable() {
        let mut disk = SimDisk::new();
        disk.create_file(TEST_PATH, vec![7; BLOCK_SIZE]);
        let mut engine = SimIo::new(disk, 1, 1, 1, FaultConfig::none());
        let fd = engine.open(TEST_PATH).expect("the file exists");

        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(0);
        let h = engine.read(fd, 0, buf).expect("a free slot");
        finish_read(&mut engine, h, 7);

        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(8);
        let h = engine.write(fd, 0, buf).expect("a free slot");
        finish_write(&mut engine, h);
        let h = engine.fsync(fd).expect("a free slot");
        assert_eq!(wait(&mut engine, h).result().expect("fsync succeeds"), 0);
        engine.close(fd).expect("close succeeds");

        assert_eq!(
            engine.disk().durable_bytes(TEST_PATH),
            Some([8; BLOCK_SIZE].as_slice())
        );
    }

    #[test]
    fn opening_a_missing_file_fails() {
        let mut engine = SimIo::new(SimDisk::new(), 1, 1, 1, FaultConfig::none());
        let err = engine.open("missing.seg").expect_err("no such file");
        assert_eq!(err.kind(), io::ErrorKind::NotFound);
    }

    #[test]
    fn close_reports_errors() {
        let mut engine = SimIo::new(SimDisk::new(), 1, 1, 1, FaultConfig::none());
        let err = engine.close(FileId(-1)).expect_err("bad fd must fail");
        assert_eq!(err.raw_os_error(), Some(libc::EBADF));
        let err = engine.close(FileId(99)).expect_err("unknown fd must fail");
        assert_eq!(err.raw_os_error(), Some(libc::EBADF));
    }

    #[test]
    fn determinism_replays_identical_trace() {
        type Trace = Vec<(u64, Result<usize, Option<i32>>)>;

        fn run(seed: u64) -> (Trace, Vec<u8>) {
            let mut config_prng = Prng::from_seed(seed);
            let config = FaultConfig::random(&mut config_prng);
            let mut disk = SimDisk::new();
            disk.create_zeroed_file(TEST_PATH, FILE_BLOCKS * BLOCK_SIZE);
            let mut engine = SimIo::new(disk, 4, 4, seed.wrapping_add(1), config);
            let mut fd = engine.open(TEST_PATH).unwrap();
            let mut trace = Vec::new();
            let mut workload = Prng::from_seed(seed.wrapping_add(2));

            for step_i in 0..80 {
                if step_i == 40 {
                    engine.crash();
                    fd = engine.open(TEST_PATH).unwrap();
                }
                let block = workload.range_inclusive(0, (FILE_BLOCKS - 1) as u64) as usize;
                let h = match workload.range_inclusive(0, 2) {
                    0 => {
                        let mut buf = engine.acquire().unwrap();
                        buf.fill(step_i as u8);
                        engine.write(fd, offset(block), buf).unwrap()
                    }
                    1 => {
                        let buf = engine.acquire().unwrap();
                        engine.read(fd, offset(block), buf).unwrap()
                    }
                    _ => engine.fsync(fd).unwrap(),
                };
                let out = wait(&mut engine, h);
                let res = out.result().map_err(|e| e.raw_os_error());
                trace.push((engine.tick(), res));
                if let Some(buf) = out.buf {
                    engine.release(buf);
                }
            }
            let durable = engine.disk().durable_bytes(TEST_PATH).unwrap().to_vec();
            (trace, durable)
        }

        let (t1, d1) = run(0xDEAD_BEEF_CAFE_BABE);
        let (t2, d2) = run(0xDEAD_BEEF_CAFE_BABE);
        assert_eq!(t1, t2);
        assert_eq!(d1, d2);
    }

    #[test]
    fn synced_writes_survive_crash_under_drop_and_tear() {
        for config in [
            FaultConfig {
                crash_drop_prob: Ratio::ONE,
                ..FaultConfig::none()
            },
            FaultConfig {
                crash_tear_prob: Ratio::ONE,
                ..FaultConfig::none()
            },
        ] {
            let (mut engine, fd) = sim_with_file(2, 2, 123, config);
            let h = submit_write(&mut engine, fd, 0, 0xAA);
            finish_write(&mut engine, h);
            let h = engine.fsync(fd).unwrap();
            assert_eq!(wait(&mut engine, h).result().unwrap(), 0);

            engine.crash();
            let fd = engine.open(TEST_PATH).unwrap();
            let h = submit_read(&mut engine, fd, 0, 0xAA);
            finish_read(&mut engine, h, 0xAA);
        }
    }

    #[test]
    fn crash_drops_tears_or_persists_unsynced_and_in_flight_writes() {
        // Drop all uncommitted writes (completed dirty + in-flight).
        let (mut engine, fd) = sim_with_file(
            2,
            2,
            1,
            FaultConfig {
                write_latency_mean: 5,
                crash_drop_prob: Ratio::ONE,
                ..FaultConfig::none()
            },
        );
        let h_done = submit_write(&mut engine, fd, 0, 0x11);
        finish_write(&mut engine, h_done);
        let _h_in_flight = submit_write(&mut engine, fd, 1, 0x22);
        engine.crash();
        let bytes = engine.disk().durable_bytes(TEST_PATH).unwrap();
        assert!(bytes[..BLOCK_SIZE].iter().all(|&b| b == 0));
        assert!(bytes[BLOCK_SIZE..2 * BLOCK_SIZE].iter().all(|&b| b == 0));
        assert!(engine.acquire().is_some() && engine.acquire().is_some());

        // Persist all uncommitted writes intact.
        let (mut engine, fd) = sim_with_file(
            2,
            2,
            2,
            FaultConfig {
                write_latency_mean: 5,
                crash_drop_prob: Ratio::ZERO,
                crash_tear_prob: Ratio::ZERO,
                ..FaultConfig::none()
            },
        );
        let h_done = submit_write(&mut engine, fd, 0, 0x33);
        finish_write(&mut engine, h_done);
        let _h_in_flight = submit_write(&mut engine, fd, 1, 0x44);
        engine.crash();
        let bytes = engine.disk().durable_bytes(TEST_PATH).unwrap();
        assert!(bytes[..BLOCK_SIZE].iter().all(|&b| b == 0x33));
        assert!(bytes[BLOCK_SIZE..2 * BLOCK_SIZE].iter().all(|&b| b == 0x44));

        // Tear all uncommitted writes on 512-byte sector boundaries.
        let (mut engine, fd) = sim_with_file(
            2,
            2,
            3,
            FaultConfig {
                write_latency_mean: 5,
                crash_drop_prob: Ratio::ZERO,
                crash_tear_prob: Ratio::ONE,
                ..FaultConfig::none()
            },
        );
        let h_done = submit_write(&mut engine, fd, 0, 0x55);
        finish_write(&mut engine, h_done);
        engine.crash();
        let block0 = &engine.disk().durable_bytes(TEST_PATH).unwrap()[..BLOCK_SIZE];
        let mut new_sectors = 0usize;
        let mut old_sectors = 0usize;
        for sector in block0.as_chunks::<SECTOR_SIZE>().0 {
            if sector.iter().all(|&b| b == 0x55) {
                new_sectors += 1;
            } else if sector.iter().all(|&b| b == 0) {
                old_sectors += 1;
            } else {
                panic!("tear was not sector-aligned");
            }
        }
        assert!(new_sectors > 0 && old_sectors > 0);
    }

    #[test]
    fn failed_fsync_does_not_persist_dirty_writes() {
        let config = FaultConfig {
            fsync_eio_prob: Ratio::ONE,
            crash_drop_prob: Ratio::ONE,
            ..FaultConfig::none()
        };
        let (mut engine, fd) = sim_with_file(1, 1, 1, config);
        let h = submit_write(&mut engine, fd, 0, 0x77);
        finish_write(&mut engine, h);
        let h = engine.fsync(fd).unwrap();
        assert_eq!(
            wait(&mut engine, h)
                .result()
                .expect_err("fsync must fail")
                .raw_os_error(),
            Some(libc::EIO)
        );
        engine.crash();
        let block0 = &engine.disk().durable_bytes(TEST_PATH).unwrap()[..BLOCK_SIZE];
        assert!(block0.iter().all(|&b| b == 0));
    }

    #[test]
    fn short_and_eio_faults_return_buffers_and_slots() {
        // Short read and short write.
        let (mut engine, fd) = sim_with_file(
            1,
            1,
            9,
            FaultConfig {
                short_read_prob: Ratio::ONE,
                short_write_prob: Ratio::ONE,
                ..FaultConfig::none()
            },
        );
        let h = submit_write(&mut engine, fd, 0, 0xAB);
        let out = wait(&mut engine, h);
        let wn = out.result().expect("short write succeeds");
        assert!(wn > 0 && wn < BLOCK_SIZE);
        engine.release(out.buf.unwrap());

        let mut buf = engine.acquire().unwrap();
        buf.fill(0);
        let h = engine.read(fd, 0, buf).unwrap();
        let out = wait(&mut engine, h);
        let rn = out.result().expect("short read succeeds");
        assert!(rn > 0 && rn < wn);
        let buf = out.buf.unwrap();
        assert!(buf[..rn].iter().all(|&b| b == 0xAB));
        engine.release(buf);

        // Read EIO and Write EIO.
        let (mut engine, fd) = sim_with_file(
            1,
            1,
            10,
            FaultConfig {
                read_eio_prob: Ratio::ONE,
                write_eio_prob: Ratio::ONE,
                ..FaultConfig::none()
            },
        );
        let h = submit_write(&mut engine, fd, 0, 0xCD);
        let out = wait(&mut engine, h);
        assert_eq!(out.result().unwrap_err().raw_os_error(), Some(libc::EIO));
        engine.release(out.buf.unwrap());

        let h = submit_read(&mut engine, fd, 0, 0);
        let out = wait(&mut engine, h);
        assert_eq!(out.result().unwrap_err().raw_os_error(), Some(libc::EIO));
        engine.release(out.buf.unwrap());
    }

    #[test]
    fn reordering_only_completes_ops_out_of_order() {
        let mut saw_reorder = false;
        for seed in 0..32u64 {
            let (mut engine, fd) = sim_with_file(4, 4, seed, FaultConfig::reordering_only());
            let mut handles: Vec<(usize, CompletionHandle)> = (0..4)
                .map(|i| (i, submit_write(&mut engine, fd, i, (i + 1) as u8)))
                .collect();
            let mut order = Vec::new();
            while !handles.is_empty() {
                engine.step().unwrap();
                let mut still_pending = Vec::new();
                for (i, h) in handles {
                    match engine.try_take(h) {
                        Ok(out) => {
                            assert_eq!(out.result().unwrap(), BLOCK_SIZE);
                            engine.release(out.buf.unwrap());
                            order.push(i);
                        }
                        Err(h) => still_pending.push((i, h)),
                    }
                }
                handles = still_pending;
            }
            if order != [0, 1, 2, 3] {
                saw_reorder = true;
                break;
            }
        }
        assert!(saw_reorder, "expected at least one out-of-order completion");
    }
}

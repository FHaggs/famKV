use super::{BufferPool, CompletionArena, Io, FileId, Buf, Op};
use io_uring::{opcode, squeue, types, cqueue};

pub struct IoUringEngine{
    ring: io_uring::IoUring,
    pool: BufferPool,
    arena: CompletionArena,
}

/// Builds the SQE for an op. The caller sets `user_data` once the slot is known.
fn prepare(op: &mut Op) -> squeue::Entry {
    match op {
        Op::Read { fd, offset, buf } => {
            opcode::Read::new(types::Fd(fd.0), buf.as_mut_ptr(), buf.len() as u32)
                .offset(*offset)
                .build()
        }
        Op::Write { fd, offset, buf } => {
            opcode::Write::new(types::Fd(fd.0), buf.as_ptr(), buf.len() as u32)
                .offset(*offset)
                .build()
        }
        Op::Fsync { fd } => opcode::Fsync::new(types::Fd(fd.0)).build(),
    }
}

/// Splits a CQE into (slot index, raw result).
fn decode(cqe: &cqueue::Entry) -> (u32, i32){
    (cqe.user_data() as u32, cqe.result())
}

/// Returns an op's buffer to the pool, if it has one. Fsync has none.
///
/// Takes the pool rather than the engine so `step` can call it while the ring
/// is borrowed.
fn reclaim(pool: &mut BufferPool, op: Op) {
    if let Some(buf) = op.into_buf() {
        pool.release(buf);
    }
}



impl IoUringEngine {
    pub fn new(n_blocks: usize, n_slots: u32) -> Self {
        let ring = io_uring::IoUring::new(n_slots).expect("Failed to create io_uring");
        let pool = BufferPool::new(n_blocks);
        let arena = CompletionArena::new(n_slots);
        Self { ring, pool, arena }
    }
    fn submit(&mut self, mut op: Op) -> Result<super::CompletionHandle, Op> {
        let entry = prepare(&mut op);
        let handle = self.arena.alloc(op)?;
        let entry = entry.user_data(handle.idx() as u64);
        unsafe { self.ring.submission().push(&entry).expect("SQ is at least as large as the arena") };
        Ok(handle)
    }

}

impl Io for IoUringEngine {
    fn open(&self, path: &str) -> std::io::Result<FileId> {
        todo!()
    }

    fn close(&self, fd: FileId) -> std::io::Result<()> {
        todo!()
    }

    fn acquire(&mut self) -> Option<Buf> {
        self.pool.acquire()
    }

    fn release(&mut self, buf: Buf) {
        self.pool.release(buf);
    }

    fn read(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<super::CompletionHandle, Buf> {
        let op = Op::Read { fd, offset, buf };
        match self.submit(op) {
            Ok(handle) => Ok(handle),
            Err(op) => Err(op.into_buf().expect("A read should always have a buffer")),
        }
    }

    fn write(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<super::CompletionHandle, Buf> {
        let op = Op::Write { fd, offset, buf };
        match self.submit(op) {
            Ok(handle) => Ok(handle),
            Err(op) => Err(op.into_buf().expect("A write should always have a buffer")),
        }
    }

    fn fsync(&mut self, fd: FileId) -> Option<super::CompletionHandle> {
        let op = Op::Fsync { fd };
        match self.submit(op) {
            Ok(handle) => Some(handle),
            Err(_) => None,
        }
    }

    fn try_take(&mut self, h: super::CompletionHandle) -> Result<super::Output, super::CompletionHandle> {
        self.arena.try_take(h)

    }

    fn step(&mut self) -> std::io::Result<()> {
        let Self { ring, arena, pool } = self;

        loop {
            match ring.submit() {
                Ok(_) => break,
                // A signal interrupted the syscall; nothing was lost.
                Err(e) if e.kind() == std::io::ErrorKind::Interrupted => continue,
                // The ring itself failed: the engine is unusable.
                Err(e) => return Err(e),
            }
        }

        for cqe in ring.completion() {
            let (idx, res) = decode(&cqe);
            // `Some` means the owner abandoned the op while it was in flight.
            // The kernel is done with the buffer now, so it goes back here.
            if let Some(op) = arena.complete(idx, res) {
                reclaim(pool, op);
            }
        }
        Ok(())
    }
    
    fn abandon(&mut self, h: super::CompletionHandle) {
        // `Some` means the op had already completed, so its buffer is free now.
        // Otherwise `step` reclaims it when the completion arrives.
        if let Some(op) = self.arena.abandon(h) {
            reclaim(&mut self.pool, op);
        }
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::buf::BLOCK_SIZE;
    use crate::io::{CompletionHandle, Output};
    use hegel::TestCase;
    use hegel::generators as gs;
    use hegel::stateful::{self, Pool};
    use std::collections::HashSet;
    use std::fs::File;
    use std::os::fd::AsRawFd;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};

    /// Size of the test file, in blocks.
    const FILE_BLOCKS: usize = 4;
    const BS: u64 = BLOCK_SIZE as u64;
    /// Upper bound on how long a test waits for the kernel: a hang must fail.
    const MAX_SPINS: u32 = 1_000_000;

    /// A file in the temp dir, deleted on drop. Opened with `std` because
    /// `Io::open` is not implemented yet; the tests build the `FileId` from it.
    struct TempFile {
        path: PathBuf,
        file: File,
    }

    impl TempFile {
        fn new(len: u64) -> Self {
            static NEXT: AtomicU64 = AtomicU64::new(0);
            let n = NEXT.fetch_add(1, Ordering::Relaxed);
            let path = std::env::temp_dir().join(format!("famkv-uring-{}-{n}", std::process::id()));
            let file = std::fs::OpenOptions::new()
                .read(true)
                .write(true)
                .create(true)
                .truncate(true)
                .open(&path)
                .expect("create temp file");
            file.set_len(len).expect("size temp file");
            Self { path, file }
        }

        fn id(&self) -> FileId {
            FileId(self.file.as_raw_fd())
        }
    }

    impl Drop for TempFile {
        fn drop(&mut self) {
            let _ = std::fs::remove_file(&self.path);
        }
    }

    fn ptr(buf: &Buf) -> usize {
        buf.as_ptr() as usize
    }

    /// Contents of `block` after write number `version`. Version 0 is the
    /// zeroed file. The header names block and version, so a mismatch says
    /// which write's data showed up.
    fn fill(buf: &mut [u8], block: usize, version: u32) {
        if version == 0 {
            buf.fill(0);
            return;
        }
        buf[..8].copy_from_slice(&(block as u64).to_le_bytes());
        buf[8..12].copy_from_slice(&version.to_le_bytes());
        for (i, b) in buf[12..].iter_mut().enumerate() {
            *b = (i as u32).wrapping_mul(31).wrapping_add(version) as u8;
        }
    }

    fn check(buf: &[u8], block: usize, version: u32) {
        let mut want = [0u8; BLOCK_SIZE];
        fill(&mut want, block, version);
        if buf != want {
            let got_block = u64::from_le_bytes(buf[..8].try_into().expect("8 bytes"));
            let got_version = u32::from_le_bytes(buf[8..12].try_into().expect("4 bytes"));
            panic!(
                "block {block}: expected version {version}, found header block={got_block} version={got_version}"
            );
        }
    }

    /// Steps until `h` completes, for a bounded number of spins.
    fn wait(engine: &mut IoUringEngine, mut h: CompletionHandle) -> Output {
        for _ in 0..MAX_SPINS {
            engine.step().expect("ring is usable");
            match engine.try_take(h) {
                Ok(out) => return out,
                Err(back) => h = back,
            }
        }
        panic!("no completion after {MAX_SPINS} steps");
    }

    // ---------------------------------------------------------------------
    // Deterministic tests: one path each.
    // ---------------------------------------------------------------------

    /// The first fam-style rule: a buffer the kernel may still use is not
    /// handed out again. Abandoning does not free it; the completion does.
    #[test]
    fn abandoned_buffer_returns_only_after_completion() {
        let file = TempFile::new(BS);
        let mut engine = IoUringEngine::new(1, 1);
        let buf = engine.acquire().expect("pool has one block");
        let p = ptr(&buf);
        let h = engine.read(file.id(), 0, buf).expect("arena has a slot");
        engine.abandon(h);

        // Not even submitted yet: the buffer must stay out of the pool.
        assert!(engine.acquire().is_none(), "abandoned buffer reused before its completion");
        assert!(engine.fsync(file.id()).is_none(), "abandoned slot reused before its completion");

        for _ in 0..MAX_SPINS {
            engine.step().expect("ring is usable");
            if let Some(buf) = engine.acquire() {
                assert_eq!(ptr(&buf), p, "pool returned a block it never had");
                assert!(engine.arena.is_free(0), "buffer reclaimed while slot still occupied");
                engine.release(buf);
                return;
            }
        }
        panic!("abandoned buffer never came back");
    }

    /// Reading past EOF is a short read of 0 bytes, not an error.
    #[test]
    fn read_past_eof_is_a_short_read() {
        let file = TempFile::new(0);
        let mut engine = IoUringEngine::new(1, 1);
        let buf = engine.acquire().expect("pool has one block");
        let p = ptr(&buf);
        let h = engine.read(file.id(), 0, buf).expect("arena has a slot");
        let out = wait(&mut engine, h);
        assert_eq!(out.result().expect("EOF is not an error"), 0);
        let buf = out.buf.expect("read hands its buffer back");
        assert_eq!(ptr(&buf), p);
        engine.release(buf);
        assert_eq!(engine.pool.free_len(), 1, "pool is full again");
    }

    /// A failed op is reported to its owner; the backend keeps working.
    #[test]
    fn op_error_reaches_owner_and_step_stays_ok() {
        let mut engine = IoUringEngine::new(1, 1);
        let buf = engine.acquire().expect("pool has one block");
        let h = engine.write(FileId(-1), 0, buf).expect("arena has a slot");
        let out = wait(&mut engine, h);
        assert_eq!(out.result().expect_err("bad fd must fail").raw_os_error(), Some(9 /* EBADF */));
        engine.release(out.buf.expect("failed write still hands its buffer back"));

        // The ring is still usable after the failure.
        let file = TempFile::new(BS);
        let h = engine.fsync(file.id()).expect("arena slot is free again");
        assert_eq!(wait(&mut engine, h).result().expect("fsync succeeds"), 0);
    }

    // ---------------------------------------------------------------------
    // State machine against the real kernel.
    //
    // The kernel picks completion order and timing, so `try_take` may say
    // "not yet" on one run and "done" on the next. Every assertion below
    // holds for any timing; Hegel confirms flaky failures by replay.
    // ---------------------------------------------------------------------

    /// A buffer the test holds. Prints its address, not its 4096 bytes.
    struct Held(Buf);

    impl std::fmt::Debug for Held {
        fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
            write!(f, "Buf@{:#x}", ptr(&self.0))
        }
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Kind {
        Read { block: usize },
        Write { block: usize, version: u32 },
        Fsync,
    }

    /// What the model knows about one submitted op.
    #[derive(Debug, Clone, Copy)]
    struct InFlight {
        idx: u32,
        kind: Kind,
        /// Address of the buffer the op carries, if any.
        buf: Option<usize>,
    }

    struct EngineMachine {
        // Declared first so the ring drops before the file closes.
        engine: IoUringEngine,
        file: TempFile,
        n_blocks: usize,
        n_slots: u32,
        /// Buffers the test holds.
        held: Pool<Held>,
        /// Ops the test owns a handle for.
        handles: Pool<(CompletionHandle, InFlight)>,
        /// Ops the test abandoned whose completion has not been reaped.
        abandoned: Vec<InFlight>,
        /// Model of the engine's free buffers, by address.
        pool_ptrs: HashSet<usize>,
        /// Buffers inside ops, owned or abandoned.
        bufs_in_ops: usize,
        /// A block with an op in flight is not touched again until it ends,
        /// so the expected contents are always exact.
        busy: [bool; FILE_BLOCKS],
        /// Last write that landed on each block.
        versions: [u32; FILE_BLOCKS],
        next_version: u32,
    }

    impl EngineMachine {
        fn occupied(&self) -> usize {
            self.handles.len() + self.abandoned.len()
        }

        fn arena_has_room(&self) -> bool {
            self.occupied() < self.n_slots as usize
        }

        /// Draws a block with nothing in flight. Must run before any draw
        /// that consumes from a pool, so a rejection loses nothing.
        fn idle_block(&self, tc: &TestCase) -> usize {
            let block = tc.draw(gs::integers::<usize>().max_value(FILE_BLOCKS - 1));
            tc.assume(!self.busy[block]);
            block
        }

        fn submitted(&mut self, h: CompletionHandle, kind: Kind, buf: Option<usize>) {
            if let Kind::Read { block } | Kind::Write { block, .. } = kind {
                self.busy[block] = true;
            }
            if buf.is_some() {
                self.bufs_in_ops += 1;
            }
            let op = InFlight { idx: h.idx(), kind, buf };
            self.handles.add((h, op));
        }

        /// The op is over: its block is free, a write has landed.
        fn settle(&mut self, op: InFlight) {
            match op.kind {
                Kind::Read { block } => self.busy[block] = false,
                Kind::Write { block, version } => {
                    self.busy[block] = false;
                    self.versions[block] = version;
                }
                Kind::Fsync => {}
            }
            if op.buf.is_some() {
                self.bufs_in_ops -= 1;
            }
        }

        /// An abandoned op left the arena: the engine put its buffer back.
        fn retire(&mut self, op: InFlight) {
            if let Some(p) = op.buf {
                assert!(self.pool_ptrs.insert(p), "buffer {p:#x} returned to the pool twice");
            }
            self.settle(op);
        }

        /// Abandoned ops whose completion `step` just reaped.
        fn reap_abandoned(&mut self) {
            let mut i = 0;
            while i < self.abandoned.len() {
                if self.engine.arena.is_free(self.abandoned[i].idx) {
                    let op = self.abandoned.swap_remove(i);
                    self.retire(op);
                } else {
                    i += 1;
                }
            }
        }

        fn step_engine(&mut self) {
            self.engine.step().expect("ring is usable");
            self.reap_abandoned();
        }

        /// The owner took a finished op: check what came back.
        fn on_output(&mut self, op: InFlight, out: Output) {
            // A 4 KiB transfer inside a regular file is never short.
            let n = out.result().expect("io on a temp file succeeds");
            match (op.kind, out.buf) {
                (Kind::Read { block }, Some(buf)) => {
                    assert_eq!(n, BLOCK_SIZE, "short read of block {block}");
                    assert_eq!(Some(ptr(&buf)), op.buf, "read returned another buffer");
                    check(&buf, block, self.versions[block]);
                    self.held.add(Held(buf));
                }
                (Kind::Write { block, .. }, Some(buf)) => {
                    assert_eq!(n, BLOCK_SIZE, "short write of block {block}");
                    assert_eq!(Some(ptr(&buf)), op.buf, "write returned another buffer");
                    self.held.add(Held(buf));
                }
                (Kind::Fsync, None) => assert_eq!(n, 0),
                (kind, buf) => panic!("{kind:?} came back with {:?}", buf.map(Held)),
            }
            self.settle(op);
        }
    }

    #[hegel::state_machine]
    impl EngineMachine {
        #[rule]
        fn acquire(&mut self, _: TestCase) {
            match self.engine.acquire() {
                Some(buf) => {
                    let p = ptr(&buf);
                    assert!(self.pool_ptrs.remove(&p), "acquire handed out {p:#x}, which the pool should not hold");
                    self.held.add(Held(buf));
                }
                None => assert!(
                    self.pool_ptrs.is_empty(),
                    "acquire refused with {} free buffers",
                    self.pool_ptrs.len()
                ),
            }
        }

        #[rule]
        fn release(&mut self, tc: TestCase) {
            let Held(buf) = tc.draw(self.held.values_consumed());
            assert!(self.pool_ptrs.insert(ptr(&buf)));
            self.engine.release(buf);
        }

        #[rule(weight = 2.0)]
        fn write(&mut self, tc: TestCase) {
            let block = self.idle_block(&tc);
            let Held(mut buf) = tc.draw(self.held.values_consumed());
            self.next_version += 1;
            let version = self.next_version;
            fill(&mut buf, block, version);
            let p = ptr(&buf);
            let room = self.arena_has_room();
            match self.engine.write(self.file.id(), block as u64 * BS, buf) {
                Ok(h) => {
                    assert!(room, "write accepted on a full arena");
                    self.submitted(h, Kind::Write { block, version }, Some(p));
                }
                Err(buf) => {
                    assert!(!room, "write refused with a free slot");
                    assert_eq!(ptr(&buf), p, "refusal must hand back the caller's buffer");
                    self.held.add(Held(buf));
                }
            }
        }

        #[rule(weight = 2.0)]
        fn read(&mut self, tc: TestCase) {
            let block = self.idle_block(&tc);
            let Held(buf) = tc.draw(self.held.values_consumed());
            let p = ptr(&buf);
            let room = self.arena_has_room();
            match self.engine.read(self.file.id(), block as u64 * BS, buf) {
                Ok(h) => {
                    assert!(room, "read accepted on a full arena");
                    self.submitted(h, Kind::Read { block }, Some(p));
                }
                Err(buf) => {
                    assert!(!room, "read refused with a free slot");
                    assert_eq!(ptr(&buf), p, "refusal must hand back the caller's buffer");
                    self.held.add(Held(buf));
                }
            }
        }

        #[rule]
        fn fsync(&mut self, _: TestCase) {
            let room = self.arena_has_room();
            match self.engine.fsync(self.file.id()) {
                Some(h) => {
                    assert!(room, "fsync accepted on a full arena");
                    self.submitted(h, Kind::Fsync, None);
                }
                None => assert!(!room, "fsync refused with a free slot"),
            }
        }

        #[rule(weight = 3.0)]
        fn step(&mut self, _: TestCase) {
            self.step_engine();
        }

        #[rule(weight = 2.0)]
        fn try_take(&mut self, tc: TestCase) {
            let (h, op) = tc.draw(self.handles.values_consumed());
            match self.engine.try_take(h) {
                Ok(out) => self.on_output(op, out),
                // Not done yet. Whether it is done depends on the kernel.
                Err(h) => {
                    assert_eq!(h.idx(), op.idx, "not-ready must hand back the same handle");
                    self.handles.add((h, op));
                }
            }
        }

        #[rule]
        fn abandon(&mut self, tc: TestCase) {
            let (h, op) = tc.draw(self.handles.values_consumed());
            self.engine.abandon(h);
            if self.engine.arena.is_free(op.idx) {
                // It had already completed: the buffer is back now.
                self.retire(op);
            } else {
                self.abandoned.push(op);
            }
        }

        /// Wait for everything, then the engine must hold no ops and every
        /// buffer must be accounted for.
        #[rule(weight = 0.2)]
        fn drain(&mut self, tc: TestCase) {
            while !self.handles.is_empty() {
                let (mut h, op) = tc.draw(self.handles.values_consumed());
                let mut spins = 0;
                let out = loop {
                    self.step_engine();
                    match self.engine.try_take(h) {
                        Ok(out) => break out,
                        Err(back) => h = back,
                    }
                    spins += 1;
                    assert!(spins < MAX_SPINS, "op {op:?} never completed");
                };
                self.on_output(op, out);
            }
            let mut spins = 0;
            while !self.abandoned.is_empty() {
                self.step_engine();
                spins += 1;
                assert!(spins < MAX_SPINS, "abandoned ops never completed: {:?}", self.abandoned);
            }
            assert_eq!(self.bufs_in_ops, 0);
            assert_eq!(self.pool_ptrs.len() + self.held.len(), self.n_blocks, "buffers leaked");
            assert!((0..self.n_slots).all(|i| self.engine.arena.is_free(i)), "slots leaked");
        }

        #[invariant(always_run)]
        fn accounting(&self, _: TestCase) {
            assert_eq!(
                self.engine.pool.free_len(),
                self.pool_ptrs.len(),
                "engine pool size differs from the model"
            );
            assert_eq!(
                self.pool_ptrs.len() + self.held.len() + self.bufs_in_ops,
                self.n_blocks,
                "every buffer is in the pool, held, or inside an op"
            );
            let occupied = (0..self.n_slots).filter(|&i| !self.engine.arena.is_free(i)).count();
            assert_eq!(occupied, self.occupied(), "arena occupancy differs from the model");
        }
    }

    // Fewer cases than the arena test: each one creates a ring and a file, and
    // `BufferPool::new` leaks its blocks by design.
    #[hegel::test(test_cases = 300)]
    fn uring_engine_state_machine(tc: TestCase) {
        let n_blocks = tc.draw(gs::integers::<usize>().min_value(1).max_value(6));
        let n_slots = tc.draw(gs::integers::<u32>().min_value(1).max_value(6));
        let mut engine = IoUringEngine::new(n_blocks, n_slots);

        // Learn which blocks the pool owns, then give them back.
        let mut pool_ptrs = HashSet::new();
        let mut bufs = Vec::new();
        while let Some(buf) = engine.acquire() {
            pool_ptrs.insert(ptr(&buf));
            bufs.push(buf);
        }
        assert_eq!(bufs.len(), n_blocks, "a fresh pool holds every block");
        for buf in bufs {
            engine.release(buf);
        }

        let m = EngineMachine {
            engine,
            file: TempFile::new(FILE_BLOCKS as u64 * BS),
            n_blocks,
            n_slots,
            held: stateful::pool(&tc),
            handles: stateful::pool(&tc),
            abandoned: Vec::new(),
            pool_ptrs,
            bufs_in_ops: 0,
            busy: [false; FILE_BLOCKS],
            versions: [0; FILE_BLOCKS],
            next_version: 0,
        };
        stateful::machine(m).steps(100).run(tc);
    }
}

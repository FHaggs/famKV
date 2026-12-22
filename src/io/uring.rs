use super::{Buf, BufferPool, CompletionArena, FileId, Io, Op};
use io_uring::{cqueue, opcode, squeue, types};
use std::os::fd::IntoRawFd;

pub struct IoUringEngine {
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
fn decode(cqe: &cqueue::Entry) -> (u32, i32) {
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
        unsafe {
            self.ring
                .submission()
                .push(&entry)
                .expect("SQ is at least as large as the arena")
        };
        Ok(handle)
    }
}

impl Io for IoUringEngine {
    /// Blocks: opening is a setup step, not part of the hot path.
    fn open(&mut self, path: &str) -> std::io::Result<FileId> {
        let file = std::fs::File::options().read(true).write(true).open(path)?;
        Ok(FileId(file.into_raw_fd()))
    }

    /// Blocks, like `open`. Do not retry on error: Linux frees the descriptor
    /// even when `close` fails, so a retry could close someone else's file.
    fn close(&mut self, fd: FileId) -> std::io::Result<()> {
        // `libc` rather than dropping a `File`, which would hide the error.
        // SAFETY: the fd came from `into_raw_fd` in `open`, so nothing else
        // closes it. The caller promises not to use `fd` again.
        if unsafe { libc::close(fd.0) } == 0 {
            Ok(())
        } else {
            Err(std::io::Error::last_os_error())
        }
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

    fn try_take(
        &mut self,
        h: super::CompletionHandle,
    ) -> Result<super::Output, super::CompletionHandle> {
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

/// Is the engine wired correctly to the kernel, the arena and the pool?
/// The simulator replaces this engine with a deterministic `Io`, so nothing
/// else tests this code. The arena's own logic is tested in `completion`;
/// system-level interleavings, faults and crashes belong to the simulator.
#[cfg(test)]
mod tests {
    use super::*;
    use crate::io::buf::BLOCK_SIZE;
    use crate::io::contract_tests::{FILE_BLOCKS, TIMEOUT, TestIo, offset, run_file_model, wait};
    use crate::io::CompletionHandle;
    use hegel::TestCase;
    use hegel::generators as gs;
    use std::fs::File;
    use std::os::fd::AsRawFd;
    use std::path::PathBuf;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Instant;

    /// A path no other test uses. Nothing exists there yet.
    fn temp_path() -> PathBuf {
        static NEXT: AtomicU64 = AtomicU64::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        std::env::temp_dir().join(format!("famlog-{}-{n}", std::process::id()))
    }

    /// A zeroed file with no name, so it disappears when closed. Opened with
    /// `std` because `Io::open` only opens files that exist.
    fn temp_file() -> File {
        let path = temp_path();
        let file = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .expect("create temp file");
        std::fs::remove_file(&path).expect("unlink temp file");
        file.set_len((FILE_BLOCKS * BLOCK_SIZE) as u64)
            .expect("size temp file");
        file
    }

    fn id(file: &File) -> FileId {
        FileId(file.as_raw_fd())
    }

    fn submit_write(
        engine: &mut IoUringEngine,
        file: &File,
        block: usize,
        value: u8,
    ) -> CompletionHandle {
        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(value);
        engine
            .write(id(file), offset(block), buf)
            .expect("a free slot")
    }

    fn finish_write(engine: &mut IoUringEngine, h: CompletionHandle) {
        let out = wait(engine, h);
        assert_eq!(out.result().expect("write succeeds"), BLOCK_SIZE);
        engine.release(out.buf.expect("write hands its buffer back"));
    }

    fn submit_read(
        engine: &mut IoUringEngine,
        file: &File,
        block: usize,
        want: u8,
    ) -> CompletionHandle {
        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(!want); // stale bytes must not look like a correct read
        engine
            .read(id(file), offset(block), buf)
            .expect("a free slot")
    }

    fn finish_read(engine: &mut IoUringEngine, h: CompletionHandle, want: u8) {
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
        let file = temp_file();
        let fd = id(&file);
        let engine = TestIo::Uring(IoUringEngine::new(n_slots + 1, n_slots as u32));
        run_file_model(tc, engine, fd, n_slots);
    }

    /// Several ops in flight: each owner gets its own result.
    #[test]
    fn completions_reach_their_owner() {
        let file = temp_file();
        let mut engine = IoUringEngine::new(2, 2);
        let a = submit_write(&mut engine, &file, 0, 1);
        let b = submit_write(&mut engine, &file, 1, 2);
        finish_write(&mut engine, b);
        finish_write(&mut engine, a);

        let a = submit_read(&mut engine, &file, 0, 1);
        let b = submit_read(&mut engine, &file, 1, 2);
        finish_read(&mut engine, b, 2);
        finish_read(&mut engine, a, 1);

        // Different results, so a swap cannot go unnoticed.
        let a = submit_write(&mut engine, &file, 0, 3);
        let b = engine.fsync(id(&file)).expect("a free slot");
        assert_eq!(wait(&mut engine, b).result().expect("fsync succeeds"), 0);
        finish_write(&mut engine, a);
    }

    /// The kernel may still write to an abandoned buffer, so it returns to
    /// the pool with the completion, not before.
    #[test]
    fn abandoned_buffer_returns_with_its_completion() {
        let file = temp_file();
        let mut engine = IoUringEngine::new(1, 1);
        let h = submit_read(&mut engine, &file, 0, 0);
        engine.abandon(h);
        assert!(
            engine.acquire().is_none(),
            "buffer reused before its completion"
        );

        let start = Instant::now();
        while start.elapsed() < TIMEOUT {
            engine.step().expect("ring is usable");
            if engine.acquire().is_some() {
                return;
            }
        }
        panic!("abandoned buffer never came back");
    }

    /// Abandoning a finished op frees its buffer at once: no completion is
    /// left to do it.
    #[test]
    fn abandoning_a_finished_op_returns_its_buffer() {
        let file = temp_file();
        let mut engine = IoUringEngine::new(1, 1);
        let h = submit_read(&mut engine, &file, 0, 0);
        engine.ring.submit_and_wait(1).expect("ring is usable");
        engine.step().expect("ring is usable");
        engine.abandon(h);
        assert!(engine.acquire().is_some(), "buffer leaked");
    }

    /// A refused op hands its buffer back and never reaches the kernel.
    #[test]
    fn full_arena_refuses_ops() {
        let file = temp_file();
        let mut engine = IoUringEngine::new(2, 1);
        let h = submit_write(&mut engine, &file, 0, 1);
        // Empties the submission queue, so only the arena can refuse. The slot
        // stays taken until `h` is.
        engine.step().expect("ring is usable");

        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(2);
        let buf = engine
            .write(id(&file), offset(1), buf)
            .expect_err("no free slot");
        let buf = engine
            .read(id(&file), offset(1), buf)
            .expect_err("no free slot");
        assert!(engine.fsync(id(&file)).is_none(), "no free slot");
        assert!(buf.iter().all(|&b| b == 2), "refusal changed the buffer");
        engine.release(buf);

        finish_write(&mut engine, h);
        let h = submit_read(&mut engine, &file, 1, 0);
        finish_read(&mut engine, h, 0);
    }

    /// A failed op is its owner's problem; the engine keeps working.
    #[test]
    fn op_error_reaches_its_owner() {
        const EBADF: i32 = 9;
        let mut engine = IoUringEngine::new(1, 1);
        let buf = engine.acquire().expect("a free buffer");
        let h = engine.write(FileId(-1), 0, buf).expect("a free slot");
        let out = wait(&mut engine, h);
        assert_eq!(
            out.result().expect_err("bad fd must fail").raw_os_error(),
            Some(EBADF)
        );
        assert!(
            out.buf.is_some(),
            "a failed write still hands its buffer back"
        );

        let h = engine.fsync(FileId(-1)).expect("the slot is free again");
        assert_eq!(
            wait(&mut engine, h)
                .result()
                .expect_err("bad fd must fail")
                .raw_os_error(),
            Some(EBADF)
        );

        let file = temp_file();
        let h = engine.fsync(id(&file)).expect("the slot is free again");
        assert_eq!(wait(&mut engine, h).result().expect("fsync succeeds"), 0);
    }

    /// `open` gives a file that ops can read and write, with its contents kept.
    #[test]
    fn opened_file_is_readable_and_writable() {
        let path = temp_path();
        std::fs::write(&path, [7; BLOCK_SIZE]).expect("create temp file");
        let mut engine = IoUringEngine::new(1, 1);
        let fd = engine
            .open(path.to_str().expect("utf-8 path"))
            .expect("the file exists");

        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(0);
        let h = engine.read(fd, 0, buf).expect("a free slot");
        finish_read(&mut engine, h, 7);

        let mut buf = engine.acquire().expect("a free buffer");
        buf.fill(8);
        let h = engine.write(fd, 0, buf).expect("a free slot");
        finish_write(&mut engine, h);
        engine.close(fd).expect("close succeeds");

        let contents = std::fs::read(&path).expect("read temp file");
        std::fs::remove_file(&path).expect("remove temp file");
        assert_eq!(contents, [8; BLOCK_SIZE]);
    }

    /// `open` does not create files.
    #[test]
    fn opening_a_missing_file_fails() {
        let path = temp_path();
        let mut engine = IoUringEngine::new(1, 1);
        let err = engine
            .open(path.to_str().expect("utf-8 path"))
            .expect_err("no such file");
        assert_eq!(err.kind(), std::io::ErrorKind::NotFound);
        assert!(!path.exists(), "open created the file");
    }

    /// Closing releases the file. A lock shows it: the kernel drops the lock
    /// when the file closes. Using the old fd would be racy, since another
    /// test may have been given the same number.
    #[test]
    fn close_releases_the_file() {
        let path = temp_path();
        let other = File::options()
            .read(true)
            .write(true)
            .create_new(true)
            .open(&path)
            .expect("create temp file");
        let mut engine = IoUringEngine::new(1, 1);
        let fd = engine
            .open(path.to_str().expect("utf-8 path"))
            .expect("the file exists");
        std::fs::remove_file(&path).expect("unlink temp file");

        // SAFETY: plain syscall on an open fd.
        assert_eq!(
            unsafe { libc::flock(fd.0, libc::LOCK_EX | libc::LOCK_NB) },
            0
        );
        other
            .try_lock()
            .expect_err("the engine's file holds the lock");
        engine.close(fd).expect("close succeeds");
        other.try_lock().expect("close released the lock");
    }

    #[test]
    fn close_reports_errors() {
        let err = IoUringEngine::new(1, 1)
            .close(FileId(-1))
            .expect_err("bad fd must fail");
        assert_eq!(err.raw_os_error(), Some(libc::EBADF));
    }
}

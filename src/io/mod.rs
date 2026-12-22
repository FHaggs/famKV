pub mod buf;
pub mod completion;
pub mod uring;
pub mod sim;
use std::io;
use std::os::fd::RawFd;
pub use buf::{Buf, BufferPool};
pub use completion::{CompletionHandle, Output};
pub(crate) use completion::{CompletionArena, Op};

/// Identifies an open file.
///
/// Comes from [`Io::open`] and stays valid until [`Io::close`]. Code outside
/// the `io` module cannot build one, so every file goes through the `Io`
/// implementation. Nothing closes the file on drop.
///
/// `Copy` on purpose: several operations may target the same file at once.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FileId(RawFd);

pub trait Io {
    /// Opens an existing file. It stays open until [`Io::close`].
    fn open(&mut self, path: &str) -> io::Result<FileId>;
    /// Closes a file. Every copy of `fd` is invalid afterwards.
    ///
    /// The caller must not close a file that still has operations in flight:
    /// take or abandon them and wait for their completions first. The types do
    /// not check this.
    fn close(&mut self, fd: FileId) -> io::Result<()>;

    /// `None` when the pool is empty: backpressure.
    fn acquire(&mut self) -> Option<Buf>;
    fn release(&mut self, buf: Buf);

    /// On a full arena the buffer is handed back in `Err`.
    fn read(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<CompletionHandle, Buf>;
    /// On a full arena the buffer is handed back in `Err`.
    fn write(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<CompletionHandle, Buf>;
    /// `None` when the arena is full.
    fn fsync(&mut self, fd: FileId) -> Option<CompletionHandle>;
    /// Consumes the handle when the operation is done; hands it back otherwise.
    fn try_take(&mut self, h: CompletionHandle) -> Result<Output, CompletionHandle>;
    /// Submits queued operations and reaps completions.
    ///
    /// An operation that failed is not an error here: its result reaches the
    /// owner through [`Io::try_take`]. `Err` means the backend itself is
    /// unusable, and the caller should stop.
    fn step(&mut self) -> io::Result<()>;
    fn abandon(&mut self, h: CompletionHandle);
}

#[cfg(test)]
pub(crate) mod contract_tests {
    use super::buf::BLOCK_SIZE;
    use super::sim::SimIo;
    use super::uring::IoUringEngine;
    use super::{Buf, CompletionHandle, FileId, Io, Output};
    use hegel::TestCase;
    use hegel::generators as gs;
    use std::io;
    use std::time::{Duration, Instant};

    /// Size of the test file, in blocks.
    pub(crate) const FILE_BLOCKS: usize = 8;
    /// A lost completion must fail, not hang. Time, not loop turns: an fsync
    /// on a busy disk can take hundreds of milliseconds.
    pub(crate) const TIMEOUT: Duration = Duration::from_secs(10);

    pub(crate) fn offset(block: usize) -> u64 {
        (block * BLOCK_SIZE) as u64
    }

    /// Steps until `h` completes.
    pub(crate) fn wait<I: Io>(engine: &mut I, mut h: CompletionHandle) -> Output {
        let start = Instant::now();
        while start.elapsed() < TIMEOUT {
            engine.step().expect("engine is usable");
            match engine.try_take(h) {
                Ok(out) => return out,
                Err(back) => h = back,
            }
        }
        panic!("no completion after {TIMEOUT:?}");
    }

    pub(crate) enum TestIo {
        Uring(IoUringEngine),
        Sim(SimIo),
    }

    impl Io for TestIo {
        fn open(&mut self, path: &str) -> io::Result<FileId> {
            match self {
                TestIo::Uring(e) => e.open(path),
                TestIo::Sim(e) => e.open(path),
            }
        }

        fn close(&mut self, fd: FileId) -> io::Result<()> {
            match self {
                TestIo::Uring(e) => e.close(fd),
                TestIo::Sim(e) => e.close(fd),
            }
        }

        fn acquire(&mut self) -> Option<Buf> {
            match self {
                TestIo::Uring(e) => e.acquire(),
                TestIo::Sim(e) => e.acquire(),
            }
        }

        fn release(&mut self, buf: Buf) {
            match self {
                TestIo::Uring(e) => e.release(buf),
                TestIo::Sim(e) => e.release(buf),
            }
        }

        fn read(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<CompletionHandle, Buf> {
            match self {
                TestIo::Uring(e) => e.read(fd, offset, buf),
                TestIo::Sim(e) => e.read(fd, offset, buf),
            }
        }

        fn write(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<CompletionHandle, Buf> {
            match self {
                TestIo::Uring(e) => e.write(fd, offset, buf),
                TestIo::Sim(e) => e.write(fd, offset, buf),
            }
        }

        fn fsync(&mut self, fd: FileId) -> Option<CompletionHandle> {
            match self {
                TestIo::Uring(e) => e.fsync(fd),
                TestIo::Sim(e) => e.fsync(fd),
            }
        }

        fn try_take(&mut self, h: CompletionHandle) -> Result<Output, CompletionHandle> {
            match self {
                TestIo::Uring(e) => e.try_take(h),
                TestIo::Sim(e) => e.try_take(h),
            }
        }

        fn step(&mut self) -> io::Result<()> {
            match self {
                TestIo::Uring(e) => e.step(),
                TestIo::Sim(e) => e.step(),
            }
        }

        fn abandon(&mut self, h: CompletionHandle) {
            match self {
                TestIo::Uring(e) => e.abandon(h),
                TestIo::Sim(e) => e.abandon(h),
            }
        }
    }

    enum Kind {
        Read { want: u8 },
        Write,
        Fsync,
    }

    struct InFlight {
        h: CompletionHandle,
        kind: Kind,
        block: Option<usize>,
    }

    /// The engine is a file you can write to and read back, with several ops
    /// in flight. The kernel/simulator picks when each one completes, so every
    /// assertion holds for any timing.
    struct FileModel {
        engine: TestIo,
        fd: FileId,
        n_slots: usize,
        /// The model: the byte each block is filled with.
        blocks: [u8; FILE_BLOCKS],
        /// Ops on one block may run in any order, so a block takes one at a time.
        busy: [bool; FILE_BLOCKS],
        /// Ops whose handle the test holds.
        owned: Vec<InFlight>,
        /// Ops abandoned since the last drain. Some may still be in flight.
        abandoned: usize,
    }

    impl FileModel {
        fn idle_block(&self, tc: &TestCase) -> usize {
            let block = tc.draw(gs::integers::<usize>().max_value(FILE_BLOCKS - 1));
            tc.assume(!self.busy[block]);
            block
        }

        fn draw_owned(&mut self, tc: &TestCase) -> InFlight {
            tc.assume(!self.owned.is_empty());
            let i = tc.draw(gs::integers::<usize>().max_value(self.owned.len() - 1));
            self.owned.swap_remove(i)
        }

        /// Every buffer outside the pool is in a slot, and there is one more
        /// buffer than slots.
        fn buffer(&mut self, value: u8) -> Buf {
            let mut buf = self.engine.acquire().expect("the spare buffer");
            buf.fill(value);
            buf
        }

        fn accepted(&mut self, h: CompletionHandle, kind: Kind, block: Option<usize>) {
            assert!(self.owned.len() < self.n_slots, "accepted on a full arena");
            if let Some(block) = block {
                self.busy[block] = true;
            }
            self.owned.push(InFlight { h, kind, block });
        }

        fn refused(&mut self, buf: Option<Buf>) {
            assert!(
                self.owned.len() + self.abandoned >= self.n_slots,
                "refused with a free slot"
            );
            if let Some(buf) = buf {
                self.engine.release(buf);
            }
        }

        fn finished(&mut self, kind: Kind, block: Option<usize>, out: Output) {
            let n = out.result().expect("op succeeds");
            if let Some(block) = block {
                self.busy[block] = false;
            }
            if let Kind::Fsync = kind {
                assert_eq!(n, 0);
                assert!(out.buf.is_none(), "fsync has no buffer");
                return;
            }
            assert_eq!(n, BLOCK_SIZE);
            let buf = out.buf.expect("the op hands its buffer back");
            if let Kind::Read { want } = kind {
                assert!(
                    buf.iter().all(|&b| b == want),
                    "want {want}, got {}",
                    buf[0]
                );
            }
            self.engine.release(buf);
        }
    }

    #[hegel::state_machine]
    impl FileModel {
        #[rule]
        fn write(&mut self, tc: TestCase) {
            let block = self.idle_block(&tc);
            let value = tc.draw(gs::integers::<u8>());
            let buf = self.buffer(value);
            match self.engine.write(self.fd, offset(block), buf) {
                Ok(h) => {
                    self.blocks[block] = value;
                    self.accepted(h, Kind::Write, Some(block));
                }
                Err(buf) => self.refused(Some(buf)),
            }
        }

        #[rule]
        fn read(&mut self, tc: TestCase) {
            let block = self.idle_block(&tc);
            let want = self.blocks[block];
            let buf = self.buffer(!want); // stale bytes must not look like a correct read
            match self.engine.read(self.fd, offset(block), buf) {
                Ok(h) => self.accepted(h, Kind::Read { want }, Some(block)),
                Err(buf) => self.refused(Some(buf)),
            }
        }

        #[rule]
        fn fsync(&mut self, _: TestCase) {
            match self.engine.fsync(self.fd) {
                Some(h) => self.accepted(h, Kind::Fsync, None),
                None => self.refused(None),
            }
        }

        #[rule]
        fn step(&mut self, _: TestCase) {
            self.engine.step().expect("engine is usable");
        }

        #[rule]
        fn try_take(&mut self, tc: TestCase) {
            let InFlight { h, kind, block } = self.draw_owned(&tc);
            match self.engine.try_take(h) {
                Ok(out) => self.finished(kind, block, out),
                Err(h) => self.owned.push(InFlight { h, kind, block }),
            }
        }

        /// The block stays busy until the next drain: an abandoned write may
        /// still land.
        #[rule]
        fn abandon(&mut self, tc: TestCase) {
            let op = self.draw_owned(&tc);
            self.engine.abandon(op.h);
            self.abandoned += 1;
        }

        /// Every op finishes, then every slot and buffer is free again. Hegel
        /// runs this at the end of each case, and now and then in between.
        #[invariant]
        fn drains(&mut self, _: TestCase) {
            for InFlight { h, kind, block } in std::mem::take(&mut self.owned) {
                let out = wait(&mut self.engine, h);
                self.finished(kind, block, out);
            }

            // Filling the arena proves that no abandoned op is left in it.
            let start = Instant::now();
            let mut fsyncs = Vec::new();
            while fsyncs.len() < self.n_slots {
                assert!(start.elapsed() < TIMEOUT, "lost a slot");
                self.engine.step().expect("engine is usable");
                fsyncs.extend(self.engine.fsync(self.fd));
            }
            for h in fsyncs {
                assert_eq!(
                    wait(&mut self.engine, h).result().expect("fsync succeeds"),
                    0
                );
            }
            self.abandoned = 0;
            self.busy = [false; FILE_BLOCKS];

            let bufs: Vec<Buf> = (0..self.n_slots + 1)
                .map_while(|_| self.engine.acquire())
                .collect();
            assert_eq!(bufs.len(), self.n_slots + 1, "lost a buffer");
            for buf in bufs {
                self.engine.release(buf);
            }
        }
    }

    pub(crate) fn run_file_model(tc: TestCase, engine: TestIo, fd: FileId, n_slots: usize) {
        let model = FileModel {
            engine,
            fd,
            n_slots,
            blocks: [0; FILE_BLOCKS],
            busy: [false; FILE_BLOCKS],
            owned: Vec::new(),
            abandoned: 0,
        };
        hegel::stateful::machine(model).run(tc);
    }
}

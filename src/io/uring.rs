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
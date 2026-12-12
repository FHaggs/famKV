use super::{BufferPool, CompletionArena, Io, FileId, Buf, Op};
use io_uring::{opcode, squeue, types, cqueue};

struct IoUringEngine{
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
    todo!()
}



impl IoUringEngine {
    pub fn new(n_blocks: usize, n_slots: u32) -> Self {
        let ring = io_uring::IoUring::new(n_slots).unwrap();
        let pool = BufferPool::new(n_blocks);
        let arena = CompletionArena::new(n_slots);
        Self { ring, pool, arena }
    }
    fn submit(&mut self, mut op: Op) -> Result<super::CompletionHandle, Op> {
        let entry = prepare(&mut op);
        let handle = self.arena.alloc(op)?;
        let entry = entry.user_data(handle.idx as u64);
        unsafe { self.ring.submission().push(&entry).unwrap() };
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
        todo!()
    }

    fn release(&mut self, buf: Buf) {
        todo!()
    }

    fn read(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<super::CompletionHandle, Buf> {
        let op = Op::Read { fd, offset, buf };
        match self.submit(op) {
            Ok(handle) => Ok(handle),
            Err(op) => Err(op.into_buf().expect("A read should always have a buffer")),
        }
    }

    fn write(&mut self, fd: FileId, offset: u64, buf: Buf) -> Result<super::CompletionHandle, Buf> {
        todo!()
    }

    fn fsync(&mut self, fd: FileId) -> Option<super::CompletionHandle> {
        todo!()
    }

    fn try_take(&mut self, h: super::CompletionHandle) -> Result<super::Output, super::CompletionHandle> {
        todo!()
    }

    fn step(&mut self) -> std::io::Result<()> {
        Ok(())
    }
    
    fn abandon(&mut self, h: super::CompletionHandle) {
        todo!()
    }
}
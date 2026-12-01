use io_uring::{cqueue, squeue};

use super::{BufferPool, CompletionArena, Io, FileId, Buf, Op};

struct IoUringEngine{
    ring: io_uring::IoUring,
    pool: BufferPool,
    arena: CompletionArena,
}

fn prepare(op: &mut Op) -> squeue::Entry{
    todo!()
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
        todo!()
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
}
// Simulated deterministic IO for the simulator
use super::{BufferPool, CompletionArena, Io, FileId, Buf, Op};

pub struct SimIo{
    pool: BufferPool,
    arena: CompletionArena,
}

enum Faults {
    None,
}

/// The disk. Outlives a crash; everything else does not.
pub struct SimDisk { files: Vec<SimFile> }      // FileId = index into files

struct SimFile {
    path: String,
    data: Vec<u8>,          // what reads see
    durable: Vec<u8>,       // what survives a crash
    open: bool,
}


impl Io for SimIo {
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
        todo!()
    }

    fn abandon(&mut self, h: super::CompletionHandle) {
        todo!()
    }
}
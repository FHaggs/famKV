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
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct FileId(RawFd);

pub trait Io {
    /// Opens an existing file. It stays open until [`Io::close`].
    fn open(&self, path: &str) -> io::Result<FileId>;
    /// Closes a file. Every copy of `fd` is invalid afterwards.
    ///
    /// The caller must not close a file that still has operations in flight:
    /// take or abandon them and wait for their completions first. The types do
    /// not check this.
    fn close(&self, fd: FileId) -> io::Result<()>;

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

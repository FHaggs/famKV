use std::ops::{Deref, DerefMut};

pub const BLOCK_SIZE: usize = 4096;

#[derive(Clone, Debug)]
#[repr(C, align(4096))]
struct Block([u8; BLOCK_SIZE]);

/// Owned handle to one block of the pool.
///
/// # Leaks
///
/// A `Buf` goes back to the pool only through [`BufferPool::release`].
/// Dropping one without releasing it is safe, but the block is lost for the
/// rest of the program: the pool never gets it back. Nothing checks this,
/// neither the compiler nor a runtime assertion, so returning every `Buf` is
/// the caller's responsibility.
#[derive(Debug)]
pub struct Buf(&'static mut Block);

impl Deref for Buf {
    type Target = [u8];
    fn deref(&self) -> &[u8] { &self.0.0 }
}
impl DerefMut for Buf {
    fn deref_mut(&mut self) -> &mut [u8] { &mut self.0.0 }
}

pub struct BufferPool {
    free: Vec<Buf>,
}

impl BufferPool {
    pub fn new(n_blocks: usize) -> Self {
        let blocks = vec![Block([0; BLOCK_SIZE]); n_blocks].into_boxed_slice();
        let blocks: &'static mut [Block] = Box::leak(blocks);
        Self { free: blocks.iter_mut().map(Buf).collect() }
    }

    pub fn acquire(&mut self) -> Option<Buf> { self.free.pop() }

    pub fn release(&mut self, buf: Buf) { self.free.push(buf); }

    /// Blocks currently in the pool. Tests use it to check accounting.
    #[cfg(test)]
    pub(crate) fn free_len(&self) -> usize { self.free.len() }
}

mod tests {
    use super::*;

    #[test]
    fn test_alignment() {
        let mut pool = BufferPool::new(1);
        let buf = pool.acquire().expect("Should have a buffer");
        assert_eq!(buf.as_ptr() as usize % BLOCK_SIZE, 0);
    }
    #[test]
    fn test_exact_limit() {
        let mut pool = BufferPool::new(32);
        let buffers = (0..32).map(|_| pool.acquire().expect("Should have enough buffers")).collect::<Vec<_>>();
        let none_buf = pool.acquire();
        assert!(none_buf.is_none(), "Should not have any more buffers");
        for buf in buffers {
            pool.release(buf);
        }
        let _ = pool.acquire().expect("Should have a buffer again");
    }
    #[test]
    fn test_distinct_blocks() {
        let mut pool = BufferPool::new(2);
        let buf1 = pool.acquire().expect("Should have a buffer");
        let buf2 = pool.acquire().expect("Should have a second buffer");
        assert_ne!(buf1.as_ptr(), buf2.as_ptr(), "Buffers should be distinct");
    }
        
}
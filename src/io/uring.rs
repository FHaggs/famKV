use super::{BufferPool, CompletionArena};

struct IoUringEngine{
    ring: io_uring::IoUring,
    pool: BufferPool,
    arena: CompletionArena,
}

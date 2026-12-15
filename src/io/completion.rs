use super::{Buf, FileId};
use std::io;

/// Fixed set of completion slots, allocated once at startup. Its capacity is
/// the limit on operations in flight.
#[derive(Debug)]
pub(crate) struct CompletionArena {
    slots: Vec<Slot>,
    /// First free slot. `None` means the arena is full.
    free_head: Option<u32>,
}

/// Owned handle to one in-flight operation.
///
/// No `Clone` or `Copy`: the calls that finish an operation take it by value,
/// so a slot cannot be used after it has been released.
#[derive(Debug)]
#[must_use]
pub struct CompletionHandle {
    idx: u32,
}

impl CompletionHandle {
    pub(crate) fn idx(&self) -> u32 {
        self.idx
    }
}
/// What the kernel was asked to do. Holds everything that must stay alive
/// until the completion arrives.
///
/// Internal to the IO layer: owners only see [`Output`].
#[derive(Debug)]
pub(crate) enum Op {
    Read { fd: FileId, offset: u64, buf: Buf },
    Write { fd: FileId, offset: u64, buf: Buf },
    Fsync { fd: FileId },
}

impl Op {
    /// The buffer an op carries, if any. `Fsync` has none.
    pub(crate) fn into_buf(self) -> Option<Buf> {
        match self {
            Op::Read { buf, .. } => Some(buf),
            Op::Write { buf, .. } => Some(buf),
            Op::Fsync { .. } => None,
        }
    }
}

/// What the owner gets back from a finished operation.
#[derive(Debug)]
pub struct Output {
    /// The buffer handed in with the read or write. `None` for fsync.
    pub buf: Option<Buf>,
    /// Raw result from the kernel: bytes transferred, or `-errno`.
    /// Read it through [`Output::result`].
    result: i32,
}

impl Output {
    /// Bytes transferred, or the OS error the kernel reported.
    pub fn result(&self) -> io::Result<usize> {
        if self.result < 0 {
            Err(io::Error::from_raw_os_error(-self.result))
        } else {
            Ok(self.result as usize)
        }
    }
}

#[derive(Debug)]
enum Slot {
    /// Unused. `next` links the free slots into an intrusive list.
    Free { next: Option<u32> },
    /// Has owner; the kernel may be using the buffer.
    Pending(Op),
    /// Completed; waiting for the owner to take the result.
    Done { op: Op, result: i32 },
    /// The owner gave up, but the kernel has not answered yet. Keeps the
    /// buffer alive until the completion arrives.
    Abandoned(Op),
}

impl CompletionArena {
    pub(crate) fn new(capacity: u32) -> Self {
        assert!(capacity > 0);
        let slots: Vec<Slot> = (0..capacity)
            .map(|i| Slot::Free {
                next: (i + 1 < capacity).then_some(i + 1),
            })
            .collect();
        Self {
            slots,
            free_head: Some(0),
        }
    }
    pub(crate) fn alloc(&mut self, op: Op) -> Result<CompletionHandle, Op> {
        let Some(idx) = self.free_head else {
            return Err(op);
        };

        let slot = &mut self.slots[idx as usize];
        let Slot::Free { next } = *slot else {
            unreachable!("free_head points to a slot in use")
        };
        self.free_head = next;
        *slot = Slot::Pending(op);

        Ok(CompletionHandle { idx })
    }
    // Called by the IoEngine when the kernel has completed an operation
    pub(crate) fn complete(&mut self, idx: u32, result: i32) -> Option<Op> {
        let slot = &mut self.slots[idx as usize];

        match std::mem::replace(
            slot,
            Slot::Free {
                next: self.free_head,
            },
        ) {
            Slot::Pending(op) => {
                *slot = Slot::Done { op, result };
                None
            }
            Slot::Abandoned(op) => {
                self.free_head = Some(idx);
                Some(op)
            }
            other => unreachable!(
                "kernel completed a slot that was not in flight. Slot state: {:?}",
                other
            ),
        }
    }

    pub(crate) fn try_take(
        &mut self,
        handle: CompletionHandle,
    ) -> Result<Output, CompletionHandle> {
        let slot = &mut self.slots[handle.idx as usize];

        match std::mem::replace(
            slot,
            Slot::Free {
                next: self.free_head,
            },
        ) {
            Slot::Done { op, result } => {
                self.free_head = Some(handle.idx);
                Ok(Output {
                    buf: op.into_buf(),
                    result,
                })
            }
            pending @ Slot::Pending(_) => {
                *slot = pending;
                Err(handle)
            }
            other => unreachable!(
                "try_take on a slot that has no owner. Slot state: {:?}",
                other
            ),
        }
    }

    pub(crate) fn abandon(&mut self, handle: CompletionHandle) -> Option<Op> {
        let slot = &mut self.slots[handle.idx as usize];

        match std::mem::replace(
            slot,
            Slot::Free {
                next: self.free_head,
            },
        ) {
            Slot::Pending(op) => {
                *slot = Slot::Abandoned(op);
                None
            }
            Slot::Done { op, .. } => {
                self.free_head = Some(handle.idx);
                Some(op)
            }
            other => unreachable!(
                "abandon on a slot that has no owner. Slot state: {:?}",
                other
            ),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn alloc_and_complete() {
        let mut arena = CompletionArena::new(1);
        let op = Op::Fsync { fd: FileId(42) };
        let handle = arena.alloc(op).unwrap();
        assert!(arena.alloc(Op::Fsync { fd: FileId(43) }).is_err());
        assert!(arena.complete(handle.idx, 0).is_none());
        let output = arena.try_take(handle).unwrap();
        assert!(output.buf.is_none(), "fsync carries no buffer");
        assert_eq!(output.result().unwrap(), 0);
    }
    #[test]
    fn try_take_lifetime() {
        let mut arena = CompletionArena::new(2);
        let op1 = Op::Fsync { fd: FileId(42) };
        let handle1 = arena.alloc(op1).unwrap();

        let handle1 = match arena.try_take(handle1) {
            Ok(_) => panic!("It should fail to get uncompleted result"),
            Err(handle) => handle,
        };
        arena.complete(handle1.idx, 1);
        let completed = arena.try_take(handle1).unwrap();
        assert!(completed.result == 1);
    }

    #[test]
    fn output_result_decodes_errno() {
        let ok = Output {
            buf: None,
            result: 4096,
        };
        assert_eq!(ok.result().unwrap(), 4096);

        const EIO: i32 = 5;
        let failed = Output {
            buf: None,
            result: -EIO,
        };
        assert_eq!(failed.result().unwrap_err().raw_os_error(), Some(EIO));
    }
}

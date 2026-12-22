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

    pub(crate) fn op_mut(&mut self, idx: u32) -> &mut Op {
        match &mut self.slots[idx as usize] {
            Slot::Pending(op) | Slot::Abandoned(op) => op,
            other => unreachable!(
                "op_mut on a slot that is not in flight. Slot state: {:?}",
                other
            ),
        }
    }

    pub(crate) fn reset(
        &mut self,
        mut on_in_flight: impl FnMut(&Op),
        mut on_reclaim: impl FnMut(Op),
    ) {
        let len = self.slots.len();
        for (idx, slot) in self.slots.iter_mut().enumerate() {
            let next = (idx + 1 < len).then_some((idx + 1) as u32);
            match std::mem::replace(slot, Slot::Free { next }) {
                Slot::Pending(op) | Slot::Abandoned(op) => {
                    on_in_flight(&op);
                    on_reclaim(op);
                }
                Slot::Done { op, .. } => {
                    on_reclaim(op);
                }
                Slot::Free { .. } => {}
            }
        }
        self.free_head = Some(0);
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
    fn into_buf_returns_the_buffer_of_reads_and_writes() {
        let mut pool = crate::io::BufferPool::new(2);
        let fd = FileId(1);
        let buf = pool.acquire().unwrap();
        assert!(Op::Read { fd, offset: 0, buf }.into_buf().is_some());
        let buf = pool.acquire().unwrap();
        assert!(Op::Write { fd, offset: 0, buf }.into_buf().is_some());
        assert!(Op::Fsync { fd }.into_buf().is_none());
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

    #[test]
    #[should_panic(expected = "not in flight")]
    fn completing_a_free_slot_is_a_bug() {
        let mut arena = CompletionArena::new(1);
        arena.complete(0, 0);
    }

    #[test]
    #[should_panic(expected = "not in flight")]
    fn completing_twice_is_a_bug() {
        let mut arena = CompletionArena::new(1);
        let h = arena
            .alloc(Op::Fsync { fd: FileId(1) })
            .expect("arena has a free slot");
        arena.complete(h.idx(), 0);
        arena.complete(h.idx(), 0);
    }

    #[test]
    fn op_mut_exposes_pending_and_abandoned_ops() {
        let mut pool = crate::io::BufferPool::new(2);
        let mut arena = CompletionArena::new(2);

        let mut buf_a = pool.acquire().unwrap();
        buf_a[0] = 1;
        let h_a = arena
            .alloc(Op::Read {
                fd: FileId(10),
                offset: 0,
                buf: buf_a,
            })
            .unwrap();
        if let Op::Read { buf, .. } = arena.op_mut(h_a.idx()) {
            buf[0] = 42;
        } else {
            panic!("expected read op");
        }
        assert!(arena.complete(h_a.idx(), 4096).is_none());
        let out = arena.try_take(h_a).unwrap();
        let buf_a = out.buf.unwrap();
        assert_eq!(buf_a[0], 42);
        pool.release(buf_a);

        let mut buf_b = pool.acquire().unwrap();
        buf_b[0] = 2;
        let h_b = arena
            .alloc(Op::Read {
                fd: FileId(11),
                offset: 0,
                buf: buf_b,
            })
            .unwrap();
        let idx_b = h_b.idx();
        assert!(arena.abandon(h_b).is_none());
        if let Op::Read { buf, .. } = arena.op_mut(idx_b) {
            buf[0] = 99;
        } else {
            panic!("expected read op");
        }
        let op = arena.complete(idx_b, 4096).unwrap();
        let buf_b = op.into_buf().unwrap();
        assert_eq!(buf_b[0], 99);
        pool.release(buf_b);
    }

    #[test]
    fn reset_distinguishes_in_flight_from_done_and_reuses_slots() {
        let mut pool = crate::io::BufferPool::new(4);
        let mut arena = CompletionArena::new(4);

        let h_pending = arena
            .alloc(Op::Write {
                fd: FileId(1),
                offset: 0,
                buf: pool.acquire().unwrap(),
            })
            .unwrap();
        let h_abandoned = arena
            .alloc(Op::Write {
                fd: FileId(2),
                offset: 4096,
                buf: pool.acquire().unwrap(),
            })
            .unwrap();
        let h_done = arena
            .alloc(Op::Write {
                fd: FileId(3),
                offset: 8192,
                buf: pool.acquire().unwrap(),
            })
            .unwrap();
        let _ = h_pending.idx();
        assert!(arena.abandon(h_abandoned).is_none());
        assert!(arena.complete(h_done.idx(), 4096).is_none());
        let _ = h_done;

        let mut in_flight_fds = Vec::new();
        let mut reclaimed_fds = Vec::new();
        arena.reset(
            |op| match op {
                Op::Write { fd, .. } | Op::Read { fd, .. } | Op::Fsync { fd } => {
                    in_flight_fds.push(fd.0);
                }
            },
            |op| {
                match &op {
                    Op::Write { fd, .. } | Op::Read { fd, .. } | Op::Fsync { fd } => {
                        reclaimed_fds.push(fd.0);
                    }
                }
                if let Some(buf) = op.into_buf() {
                    pool.release(buf);
                }
            },
        );

        assert_eq!(in_flight_fds, vec![1, 2]);
        assert_eq!(reclaimed_fds, vec![1, 2, 3]);

        // All 4 slots and 4 buffers are reusable after reset.
        let mut handles = Vec::new();
        for i in 0..4 {
            let buf = pool.acquire().expect("buffer reclaimed");
            let h = arena
                .alloc(Op::Write {
                    fd: FileId(i),
                    offset: 0,
                    buf,
                })
                .expect("slot freed");
            handles.push(h);
        }
        assert!(arena.alloc(Op::Fsync { fd: FileId(99) }).is_err());
        for h in handles {
            let idx = h.idx();
            assert!(arena.complete(idx, 0).is_none());
            let out = arena.try_take(h).unwrap();
            pool.release(out.buf.unwrap());
        }
    }
}

/// Model-based test of the arena, through its API only. The test plays both
/// the owner and the kernel: it decides when completions arrive, so every
/// interleaving of alloc / complete / try_take / abandon is reachable.
#[cfg(test)]
mod state_machine {
    use super::*;
    use crate::io::BufferPool;
    use hegel::TestCase;
    use hegel::generators as gs;
    use hegel::stateful::{self, Pool};
    use std::collections::{HashMap, HashSet};

    /// A write whose buffer is stamped with the op's id.
    fn create_op(id: i32, mut buf: Buf) -> Op {
        buf[..4].copy_from_slice(&id.to_le_bytes());
        Op::Write {
            fd: FileId(id),
            offset: 0,
            buf,
        }
    }

    struct ArenaModel {
        arena: CompletionArena,
        buffers: BufferPool,
        capacity: u32,
        used_slots: u32,
        next_id: i32,
        /// Completions the kernel still owes.
        in_flight: Pool<(u32, i32)>,
        /// Handles the owner still holds.
        handles: Pool<(CompletionHandle, i32)>,
        /// Op ids abandoned before their completion.
        abandoned: HashSet<i32>,
        /// Op id -> kernel result, completed and not yet collected.
        results: HashMap<i32, i32>,
    }

    impl ArenaModel {
        /// Checks that op `id` came back with its own buffer, then returns
        /// the buffer to the pool.
        fn reclaim(&mut self, id: i32, buf: Option<Buf>) {
            let buf = buf.expect("the arena lost the buffer");
            assert_eq!(buf[..4], id.to_le_bytes(), "got another op's buffer");
            self.buffers.release(buf);
        }
    }

    #[hegel::state_machine]
    impl ArenaModel {
        #[rule(weight = 2.0)]
        fn alloc(&mut self, _: TestCase) {
            let id = self.next_id;
            self.next_id += 1;
            let buf = self.buffers.acquire().expect("one more buffer than slots");
            match self.arena.alloc(create_op(id, buf)) {
                Ok(h) => {
                    assert!(
                        self.used_slots < self.capacity,
                        "alloc succeeded on a full arena"
                    );
                    self.used_slots += 1;
                    self.in_flight.add((h.idx(), id));
                    self.handles.add((h, id));
                }
                Err(op) => {
                    assert_eq!(
                        self.used_slots, self.capacity,
                        "alloc refused with free slots"
                    );
                    self.reclaim(id, op.into_buf());
                }
            }
        }

        #[rule]
        fn complete(&mut self, tc: TestCase) {
            // A byte count, or -errno with errno <= 4095.
            let result = tc.draw(gs::integers::<i32>().min_value(-4095));
            let (idx, id) = tc.draw(self.in_flight.values_consumed());
            match self.arena.complete(idx, result) {
                Some(op) => {
                    assert!(
                        self.abandoned.remove(&id),
                        "complete released an op that still has an owner"
                    );
                    self.used_slots -= 1;
                    self.reclaim(id, op.into_buf());
                }
                None => {
                    assert!(
                        !self.abandoned.contains(&id),
                        "complete kept an abandoned op"
                    );
                    self.results.insert(id, result);
                }
            }
        }

        #[rule]
        fn try_take(&mut self, tc: TestCase) {
            let (h, id) = tc.draw(self.handles.values_consumed());
            match self.arena.try_take(h) {
                Ok(out) => {
                    assert_eq!(
                        Some(out.result),
                        self.results.remove(&id),
                        "wrong result, or taken before completion"
                    );
                    self.used_slots -= 1;
                    self.reclaim(id, out.buf);
                }
                Err(h) => {
                    assert!(
                        !self.results.contains_key(&id),
                        "try_take refused a finished op"
                    );
                    self.handles.add((h, id));
                }
            }
        }

        #[rule]
        fn abandon(&mut self, tc: TestCase) {
            let (h, id) = tc.draw(self.handles.values_consumed());
            match self.arena.abandon(h) {
                Some(op) => {
                    assert!(
                        self.results.remove(&id).is_some(),
                        "op released while the kernel holds it"
                    );
                    self.used_slots -= 1;
                    self.reclaim(id, op.into_buf());
                }
                None => {
                    assert!(
                        !self.results.contains_key(&id),
                        "abandon kept a finished op"
                    );
                    self.abandoned.insert(id);
                }
            }
        }
    }

    #[hegel::test(test_cases = 2000)]
    fn arena_state_machine(tc: TestCase) {
        // Small capacities so the runner hits full and empty often.
        let capacity = tc.draw(gs::integers::<u32>().min_value(1).max_value(8));
        let model = ArenaModel {
            arena: CompletionArena::new(capacity),
            // One spare, so a refused alloc can carry a buffer too.
            buffers: BufferPool::new(capacity as usize + 1),
            capacity,
            used_slots: 0,
            next_id: 0,
            in_flight: stateful::pool(&tc),
            handles: stateful::pool(&tc),
            abandoned: HashSet::new(),
            results: HashMap::new(),
        };
        stateful::machine(model).steps(100).run(tc);
    }
}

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

    /// Whether slot `idx` is free. Tests use it to see when the kernel has
    /// answered an abandoned op, which is when its buffer may be reused.
    #[cfg(test)]
    pub(crate) fn is_free(&self, idx: u32) -> bool {
        matches!(self.slots[idx as usize], Slot::Free { .. })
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

/// Model-based test of the arena. The test plays both the owner and the
/// kernel: it decides when completions arrive, so every interleaving of
/// alloc / complete / try_take / abandon is reachable.
#[cfg(test)]
mod state_machine {
    use super::*;
    use hegel::TestCase;
    use hegel::generators as gs;
    use hegel::stateful::{self, Pool};
    use std::collections::{HashMap, HashSet};

    /// What the model expects an occupied slot to be.
    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum Expect {
        Pending,
        Done { result: i32 },
        Abandoned,
    }

    /// The arena test only submits fsync ops; the fd doubles as a unique op id.
    fn op_id(op: &Op) -> i32 {
        match op {
            Op::Fsync { fd } => fd.0,
            other => unreachable!("arena test only submits fsync ops: {other:?}"),
        }
    }

    struct ArenaMachine {
        arena: CompletionArena,
        cap: u32,
        next_id: i32,
        /// Mirror of every occupied slot: idx -> (op id, expected state).
        /// A slot missing here must be `Free` in the arena.
        model: HashMap<u32, (i32, Expect)>,
        /// Handles the test (as owner) holds.
        handles: Pool<(CompletionHandle, i32)>,
        /// Completions the kernel still owes: (slot idx, op id).
        kernel: Pool<(u32, i32)>,
        /// Ops that already left the arena. Each may leave exactly once.
        returned: HashSet<i32>,
    }

    impl ArenaMachine {
        fn expect(&self, idx: u32) -> (i32, Expect) {
            *self
                .model
                .get(&idx)
                .unwrap_or_else(|| panic!("slot {idx} is free in the model"))
        }

        /// An op left the arena. The model must agree on which op and on the
        /// state it left from, and it must be the first time it leaves.
        fn give_back(&mut self, idx: u32, op: Op, from: Expect) {
            let (id, state) = self.expect(idx);
            assert_eq!(state, from, "slot {idx} released from the wrong state");
            assert_eq!(op_id(&op), id, "slot {idx} returned another op");
            assert!(self.returned.insert(id), "op {id} returned twice");
            self.model.remove(&idx);
        }

        /// Kernel side: deliver one owed completion.
        fn deliver(&mut self, idx: u32, result: i32) {
            match self.arena.complete(idx, result) {
                None => {
                    assert_eq!(self.expect(idx).1, Expect::Pending);
                    if let Some(entry) = self.model.get_mut(&idx) {
                        entry.1 = Expect::Done { result };
                    }
                }
                // The owner left earlier; the buffer is only free now.
                Some(op) => self.give_back(idx, op, Expect::Abandoned),
            }
        }

        /// Owner side: give up on one handle.
        fn give_up(&mut self, h: CompletionHandle) {
            let idx = h.idx();
            match self.arena.abandon(h) {
                // Still in flight: the slot must stay occupied until the CQE.
                None => {
                    assert_eq!(self.expect(idx).1, Expect::Pending);
                    if let Some(entry) = self.model.get_mut(&idx) {
                        entry.1 = Expect::Abandoned;
                    }
                }
                Some(op) => {
                    let (_, state) = self.expect(idx);
                    assert!(matches!(state, Expect::Done { .. }), "abandon freed slot {idx} in state {state:?}");
                    self.give_back(idx, op, state);
                }
            }
        }
    }

    #[hegel::state_machine]
    impl ArenaMachine {
        #[rule(weight = 2.0)]
        fn alloc(&mut self, _: TestCase) {
            let id = self.next_id;
            self.next_id += 1;
            match self.arena.alloc(Op::Fsync { fd: FileId(id) }) {
                Ok(h) => {
                    assert!(self.model.len() < self.cap as usize, "alloc succeeded on a full arena");
                    let idx = h.idx();
                    let prev = self.model.insert(idx, (id, Expect::Pending));
                    assert!(prev.is_none(), "alloc reused occupied slot {idx}: {prev:?}");
                    self.kernel.add((idx, id));
                    self.handles.add((h, id));
                }
                Err(op) => {
                    assert_eq!(self.model.len(), self.cap as usize, "alloc refused with free slots");
                    assert_eq!(op_id(&op), id, "refusal must hand back the caller's op");
                }
            }
        }

        #[rule]
        fn complete(&mut self, tc: TestCase) {
            // Kernel results are a byte count or -errno, errno <= 4095.
            let result = tc.draw(gs::integers::<i32>().min_value(-4095));
            let (idx, _) = tc.draw(self.kernel.values_consumed());
            self.deliver(idx, result);
        }

        #[rule]
        fn try_take(&mut self, tc: TestCase) {
            let (h, id) = tc.draw(self.handles.values_consumed());
            let idx = h.idx();
            match self.arena.try_take(h) {
                Ok(out) => {
                    let Expect::Done { result } = self.expect(idx).1 else {
                        panic!("try_take succeeded on slot {idx} before its completion");
                    };
                    assert_eq!(out.result, result, "raw result must pass through unchanged");
                    assert!(out.buf.is_none(), "fsync carries no buffer");
                    assert!(self.returned.insert(id), "op {id} returned twice");
                    self.model.remove(&idx);
                }
                Err(h) => {
                    assert_eq!(self.expect(idx).1, Expect::Pending, "try_take refused a finished op");
                    assert_eq!(h.idx(), idx, "not-ready must hand back the same handle");
                    self.handles.add((h, id));
                }
            }
        }

        #[rule]
        fn abandon(&mut self, tc: TestCase) {
            let (h, _) = tc.draw(self.handles.values_consumed());
            self.give_up(h);
        }

        /// Quiesce: deliver every owed completion and abandon every handle.
        /// Afterwards nothing may still be occupied.
        #[rule(weight = 0.2)]
        fn drain(&mut self, tc: TestCase) {
            while !self.kernel.is_empty() {
                let (idx, _) = tc.draw(self.kernel.values_consumed());
                self.deliver(idx, 0);
            }
            while !self.handles.is_empty() {
                let (h, _) = tc.draw(self.handles.values_consumed());
                self.give_up(h);
            }
            assert!(self.model.is_empty(), "slots leaked after drain: {:?}", self.model);
        }

        /// The arena agrees with the model on every slot, and the free list
        /// is exactly the set of free slots.
        #[invariant(always_run)]
        fn arena_matches_model(&self, _: TestCase) {
            let mut on_free_list = HashSet::new();
            let mut cursor = self.arena.free_head;
            while let Some(idx) = cursor {
                assert!(on_free_list.insert(idx), "free list has a cycle at slot {idx}");
                let Slot::Free { next } = self.arena.slots[idx as usize] else {
                    panic!("free list reaches slot {idx} that is in use: {:?}", self.arena.slots[idx as usize]);
                };
                cursor = next;
            }

            assert_eq!(self.arena.slots.len(), self.cap as usize);
            for (idx, slot) in self.arena.slots.iter().enumerate() {
                let idx = idx as u32;
                match (slot, self.model.get(&idx)) {
                    (Slot::Free { .. }, None) => {
                        assert!(on_free_list.contains(&idx), "free slot {idx} is not on the free list");
                    }
                    (Slot::Pending(op), Some(&(id, Expect::Pending)))
                    | (Slot::Abandoned(op), Some(&(id, Expect::Abandoned))) => {
                        assert_eq!(op_id(op), id, "slot {idx} holds another op");
                    }
                    (Slot::Done { op, result }, Some(&(id, Expect::Done { result: want }))) => {
                        assert_eq!(op_id(op), id, "slot {idx} holds another op");
                        assert_eq!(*result, want, "slot {idx} result changed");
                    }
                    (slot, want) => panic!("slot {idx} is {slot:?}, model expects {want:?}"),
                }
            }
        }
    }

    #[hegel::test(test_cases = 2000)]
    fn arena_state_machine(tc: TestCase) {
        // Small capacities so the runner hits full and empty often.
        let cap = tc.draw(gs::integers::<u32>().min_value(1).max_value(8));
        let m = ArenaMachine {
            arena: CompletionArena::new(cap),
            cap,
            next_id: 0,
            model: HashMap::new(),
            handles: stateful::pool(&tc),
            kernel: stateful::pool(&tc),
            returned: HashSet::new(),
        };
        stateful::machine(m).steps(100).run(tc);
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
        let h = arena.alloc(Op::Fsync { fd: FileId(1) }).expect("arena has a free slot");
        arena.complete(h.idx(), 0);
        arena.complete(h.idx(), 0);
    }
}

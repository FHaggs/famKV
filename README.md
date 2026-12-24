# famlog

An embedded, single-threaded, circular write-ahead log (`Wal<I: Io>`) written in
Rust. It is meant to sit inside a storage engine or deterministic state machine
— such as a future key-value store (`famKV`) — and give it fast, predictable
crash durability on local NVMe with `io_uring`.

This is a learning project. It is not finished, not fast yet, and not something
you should put data in. The goal is to understand the ideas by implementing
them. It started as a key-value store (`famKV`); the WAL turned out to be the
piece worth getting right first, so this crate builds it standalone.

## What it is, and what it is not

- **An embedded library, not a server.** No sockets, wire protocol, or threads
  of its own. The host engine drives `Wal<I: Io>` directly in its own event
  loop alongside `Io::step()`.
- **Circular and checkpoint-driven.** Disk use is fixed at format time. As the
  host engine snapshots or flushes its state elsewhere, it advances a
  `checkpoint` watermark so old ring space can be reused — like TigerBeetle's
  WAL or FASTER's `FasterLog`.
- **Low, predictable latency first.** Nothing is allocated, queued without
  bound, or blocked on the hot path. Two contiguous batch buffers sit hot in L2
  cache, and flushes use `O_DIRECT` + `fdatasync` over pre-written blocks so
  the filesystem journal stays out of the way.
- **Single node.** No consensus, replication, or object-storage tiering.
  Durability means `fdatasync` on one machine's disk.

## The interface

Records are addressed by a monotonic 64-bit **`Lsn`** (log sequence number):
the logical byte offset where the record ends in the infinite stream
(`block_num * 4096 + offset_in_block`).

Using a logical byte offset instead of a record counter does two jobs at once:
`wal.durable_lsn() >= lsn` is a plain `u64` comparison, and `lsn >> 12` maps any
`Lsn` directly to its `4 KiB` logical `block_num` in `O(1)` with no lookup
table or sparse index.

```text
format(io, path, ring_blocks)                 // pre-allocate and zero-fill wal.ring once
recover(io, fd, db_checkpoint, on_record)     // verify ring, replay records > checkpoint, settle tip

wal.append(payload) -> Result<Lsn, AppendErr> // stage into memory; assign Lsn
wal.step(&mut io)   -> Result<Progress, Err>  // seal, submit write -> fdatasync, reap completions
wal.durable_lsn()   -> Lsn                    // highest Lsn guaranteed durable on disk
wal.checkpoint(lsn)                           // allow ring blocks before lsn to be reclaimed
```

| `append` error | Meaning |
| --- | --- |
| `TooLarge` | Record cannot fit in an empty batch of `MAX_BATCH_BLOCKS`. |
| `StageFull` | Current `staging` buffer cannot fit the record while `flushing` is still in flight. Caller retries after `step()` advances `durable_lsn`. |
| `RingFull` | Uncheckpointed data fills `wal.ring`. Caller must advance `checkpoint(lsn)` before appending more. |
| `Halted` | A prior `write` or `fdatasync` failed (`EIO`). The WAL refuses further writes until re-opened through recovery. |

**Watermarks.** At every point in time:

```text
durable_checkpoint <= requested_checkpoint <= durable <= flushing <= staged
```

- `staged`: records copied into the in-memory `staging` buffer.
- `flushing`: sealed batch currently in `O_DIRECT` `write` or `fdatasync`.
- `durable`: `fdatasync` completed; host DB may acknowledge operations with
  `lsn <= durable`.
- `requested_checkpoint`: latest `Lsn` the host DB confirmed durable in its own
  snapshot/table files.
- `durable_checkpoint`: checkpoint value persisted inside the most recent
  `fdatasync`ed WAL batch on disk.

## Design rules

The code follows a TigerBeetle-inspired style:

- **No allocation after startup.** Completion slots and aligned IO buffers are
  allocated once when the engine starts. No allocator jitter on the write path.
- **A limit on everything, surfaced explicitly.** Overload never hides in an
  unbounded queue: `append` returns `StageFull` or `RingFull` immediately so the
  host engine can apply backpressure at its edge.
- **One thread, explicit steps.** No `async` runtime or background threads.
  State machines advance through `step(&mut io)`. Every read, write, and
  `fdatasync` is submitted to `io_uring` and collected later as a completion.
- **The compiler enforces DMA safety.** Completion handles and IO buffers
  implement neither `Clone` nor `Copy`. Owned, 4 KiB-aligned `AlignedBuf`
  buffers (sized to `n_blocks * 4096` at startup) move by value into `Io::read`
  and `Io::write` and return in `Output` only after the kernel completes the
  operation, so mutating or reusing an in-flight DMA buffer is a compile error.
- **IO behind a trait.** `Wal` talks only to `Io`, never to the filesystem
  directly. The exact same state machine runs against `IoUringEngine` and
  `SimIo`.

## Memory and IO budget

In an embedded database, steady-state reads hit the database's own in-memory
index or page cache — never the WAL. The WAL is read only once, at startup
recovery. That eliminates any hot-tail read cache or per-block refcounting:

- **Two batch buffers (`staging` and `flushing`).** Each is a contiguous
  `AlignedBuf` of `MAX_BATCH_BLOCKS * 4 KiB` (for example, `2 × 64 KiB = 128 KiB`,
  fitting in L2 cache). While `flushing` is owned by `Io`, `append` packs new
  records into `staging`; sealing swaps the two handles with zero copies and no
  in-memory wrap-around logic.
- **Three completion slots.** At most one batch flushes at a time: `1` `write`
  SQE (`2` only when a multi-block batch straddles the end of `wal.ring`),
  followed serially by `1` `fdatasync` SQE.

## Writing to disk

### Work-conserving group commit aligned to 4 KiB blocks

Artificial group-commit timers add latency when traffic is light. `famlog` uses
**work-conserving group commit** instead (no clock required):

1. If no flush is in flight when `step()` runs and `staging` is non-empty,
   `staging` seals and flushes **immediately** — zero added delay.
2. While that batch is writing and syncing on NVMe, incoming `append` calls
   naturally coalesce into `staging` (up to `MAX_BATCH_BLOCKS`) and flush
   together on the exact `step()` when `fdatasync` completes.

When a batch seals, the remainder of its final 4 KiB block is zero-padded,
headers and CRCs are stamped on every block in the batch, and the blocks are
written with `O_DIRECT` and committed with one `fdatasync`
(`IORING_FSYNC_DATASYNC`) submitted **only after** the write completion(s)
arrive.

Because every flush writes whole, disjoint 4 KiB blocks, normal operation
**never** partially rewrites an already-durable block — a power cut during batch
`B + 1` cannot tear durable records in batch `B`.

### One pre-allocated circular ring file

`fallocate` reserves unwritten extents on ext4 and XFS; the first write to each
extent converts it and forces `fdatasync` to commit the filesystem metadata
journal (and plain `fsync` commits `mtime` regardless).

The fix is one fixed file (`wal.ring`) of `RING_BLOCKS` 4 KiB blocks, zero-filled
and synced once by `format` (along with its parent directory), then opened with
`O_DIRECT`:

- Every logical block `block_num: u64` (`0, 1, 2, ...`) maps to
  `disk_offset = (block_num % RING_BLOCKS) * 4096`, with
  `lap = block_num / RING_BLOCKS`.
- Every append after lap 0 overwrites allocated, already-written blocks, so
  `fdatasync` flushes data only.
- No segment files, rotation state machine, `SegmentHeader`, `Seal` frames, or
  background zero-filler exist at runtime.

### Checkpoint-driven reclamation without a superblock

A separate superblock file would either cost a second serial `fdatasync` or lag
behind the log. Instead, every batch piggybacks `checkpoint_block: u64` in its
header:

1. Calling `wal.checkpoint(lsn)` updates `requested_checkpoint` in memory.
2. Each sealed batch stamps `requested_checkpoint >> 12` into its Batch Header;
   when that batch's `fdatasync` finishes, `durable_checkpoint` advances to match.
3. Ring space is reclaimed only below `durable_checkpoint`, keeping
   `2 * MAX_BATCH_BLOCKS` of slack in `RING_BLOCKS`:
   - One `MAX_BATCH_BLOCKS` window guarantees that even if `checkpoint(lsn)` was
     taken mid-batch, block `0` of that batch is never overwritten while later
     records in the same batch remain live.
   - One `MAX_BATCH_BLOCKS` window guarantees that even when `append` reports
     `RingFull`, there is still room to flush one batch (or checkpoint marker)
     that persists a newly advanced `durable_checkpoint` before overwriting any
     live slot.

Why gate overwrites on `durable_checkpoint` rather than `requested_checkpoint`?
If power cuts mid-write while overwriting an old slot `b`, recovery reads the
previous tip batch `W`. Having `W.checkpoint_block > b` already durable ensures
recovery never mistakes the half-overwritten slot `b` for live data.

## Framing

Hardware tears and corrupts at sector / 4 KiB block granularity, while the WAL
flushes multi-block batches (`1..=MAX_BATCH_BLOCKS`) containing variable-length
records. Framing matches those two boundaries:

```text
Block 0 of a batch (4096 bytes):
┌──────────────────────────┬────────────────────────┬───────────────────────┬─────────┐
│ Physical Block Hdr (16B) │   Batch Header (24B)   │ Packed Records ...    │ 0-pad   │
└──────────────────────────┴────────────────────────┴───────────────────────┴─────────┘
 bytes 0..16                bytes 16..40             bytes 40..              ..4096

Blocks 1..K of the same multi-block batch (4096 bytes):
┌──────────────────────────┬────────────────────────────────────────────────┬─────────┐
│ Physical Block Hdr (16B) │ Continuation of Packed Records (no Batch Hdr)  │ 0-pad   │
└──────────────────────────┴────────────────────────────────────────────────┴─────────┘
 bytes 0..16                bytes 16..                                       ..4096
```

- **Physical Block Header (`16 bytes`, at `0..16` of every 4 KiB block):**
  - `crc32c: u32` (`0..4`): checksum over bytes `4..4096`. Catches torn writes
    and silent bit-rot.
  - `block_num: u64` (`4..12`): monotonic logical block index. Identifies the
    lap (`block_num / RING_BLOCKS`) so stale blocks from the previous lap —
    whose CRCs are still valid — are detected on dropped writes, and guarded
    against misdirected writes (`block_num % RING_BLOCKS == slot`).
  - `batch_idx: u16` (`12..14`): index of this block within its batch
    (`0..batch_blocks`). Lets binary search or recovery step back directly to
    block `0` of the batch.
  - `batch_blocks: u16` (`14..16`): total blocks in this batch
    (`1..=MAX_BATCH_BLOCKS`), or `0` on an untouched zero-filled block from
    `format`.
- **Batch Header (`24 bytes`, at `16..40` of block `0` only):**
  - `checkpoint_block: u64` (`16..24`): piggybacked live-floor block.
  - `prev_batch_hash: u64` (`24..32`): hash of the previous batch, chaining all
    live batches end to end.
  - `record_count: u32` (`32..36`): number of records in this batch.
  - `payload_bytes: u32` (`36..40`): exact byte length of packed records across
    the batch before trailing zero-padding.
- **Records:** packed `[len: u32, payload: [u8; len]]` entries across the batch's
  usable payload area, allowing a single record to span multiple 4 KiB blocks up
  to one full batch.

## Crash recovery and fault handling

### Runtime IO errors

On `EIO` from `write` or `fdatasync`, the WAL **never retries `fdatasync`** and
never advances `durable_lsn`. A failed sync leaves covered writes in an unknown
state (possibly readable from volatile cache while lost on power cut, and a
second `fdatasync` can report `0` without persisting them). The writer enters
`Halted`, and the host process must stop and recover.

### Recovery

Startup recovery takes an optional `db_checkpoint: Option<Lsn>` from the host
database's own durable snapshot metadata and runs in four steps:

1. **Find the tip in `O(log RING_BLOCKS)` reads.** Read slot `0`. Every block
   written in the current lap satisfies `slot[s].block_num == slot[0].block_num + s`;
   beyond the wrap boundary, slots are either `Empty` (`batch_blocks == 0` on
   lap 0) or exactly `RING_BLOCKS` lower (previous lap). Binary search locates
   the boundary in ~20 reads even on a multi-gigabyte ring.
2. **Separate a torn tail from mid-WAL corruption.** Because at most one batch
   flushes at a time, at most **one** incomplete, corrupt, or unlinked batch
   `W + 1` may appear at the tip (up to `MAX_BATCH_BLOCKS` blocks torn by power
   loss), which is truncated.
3. **Verify and replay the live window.** Let `W` be the last complete batch. If
   `db_checkpoint` exceeds `W`'s end `Lsn`, recovery halts with `DataLoss`.
   Otherwise, starting from `floor = max(db_checkpoint_block, W.checkpoint_block)`
   (stepping back by `batch_idx` to the enclosing batch's block `0`), recovery
   walks forward to `W`, verifying every block's `crc32c`, `block_num`,
   `(batch_idx, batch_blocks)`, and `prev_batch_hash`, and replays every record
   with `lsn > checkpoint_lsn`. Any bad CRC, stale lap, or broken hash link
   inside `[floor ..= W]` is durable corruption: recovery halts and refuses to
   start.
4. **Settle the tip.** Before returning a live `Wal`, recovery **rewrites batch
   `W` with the exact same bytes and calls `fdatasync`**. If the previous
   process died (`kill`) after a failed `fdatasync`, `W` could still sit in
   volatile cache — readable during step 3, yet lost on a later power cut if
   recovery merely called `fdatasync` without rewriting. *(This startup settle
   is the one deliberate exception to never rewriting a durable block.)*

## Testing: deterministic simulation

The `Io` trait has two backends: `IoUringEngine` and `SimIo`, a deterministic
simulated disk driven by one PRNG seed. Re-running a failing seed reproduces the
exact completion order, latencies, short transfers, errors, and crashes.

`SimIo` models the traps that hide WAL bugs on real hardware:

- **`visible` vs. `durable` disk images + numbered `dirty` writes.** Reads see
  `visible` (volatile drive cache); only `fdatasync` commits to `durable`.
- **Submission-bounded `fdatasync` coverage.** An `fdatasync` only guarantees
  writes that **completed before `fdatasync` was submitted** — writes still in
  flight at submission time stay dirty even if they finish before `fdatasync`
  returns.
- **Harsh `fdatasync` failure.** An injected `EIO` randomly drops, sector-tears,
  or persists the writes covered by that `fdatasync` and forgets them from
  `dirty`, while `visible` still serves them — so a buggy WAL that retries
  `fdatasync` sees `0` and loses data on the next power cut.
- **`crash()` (power loss) vs. `kill()` (process death).** `crash()` randomly
  drops, tears (at 512 B sectors), or persists unsettled writes and resets
  `visible = durable`. `kill()` drops volatile process handles while keeping
  `visible`, `durable`, and `dirty` divergence alive across recovery.
- **`O_DIRECT` alignment checks.** Unaligned offsets and lengths fail with
  `EINVAL` in simulation just as they do on `io_uring`.

Property-based tests use Hegel (`hegeltest`) to check two properties across
random seeds:

- **Faults the WAL must survive** (reordered completions, clogs, short reads and
  writes, `EIO` followed by restart, `kill()` and `crash()` at any step): every
  record with `lsn <= acked_durable_lsn` is recovered intact and in order, and
  no corrupt tail record is exposed.
- **Faults the WAL cannot survive** (bit-rot or lost blocks inside the live
  uncheckpointed range, or tip below `db_checkpoint`): recovery must detect the
  damage and halt rather than silently truncating or serving bad data.

## Roadmap

1. Finish `SimIo` (`visible` / `durable` / `dirty` model, `kill()`, `O_DIRECT`
   alignment checks) and switch `Io` to `fdatasync` (`IORING_FSYNC_DATASYNC`) +
   multi-block owned `AlignedBuf`, verified by the shared model test on both
   backends.
2. Framing: 16-byte block headers, 24-byte batch headers, CRC32C, hash chaining,
   and `format` for `wal.ring`.
3. `WalWriter`: ping-pong `staging` / `flushing` buffers, work-conserving group
   commit, `Lsn` assignment, `checkpoint` reclamation, and `Halted` handling.
4. `WalRecovery`: `O(log N)` tip binary search, torn-tail truncation vs.
   mid-ring corruption detection, record replay, and tip rewrite + `fdatasync`.
5. End-to-end deterministic simulation harness running random append / flush /
   checkpoint / `kill` / `crash` / bit-rot schedules under Hegel.

## Status

- [x] Completion arena and handles
- [x] `io_uring` backend (`O_DIRECT`, read, write, fsync, open, close)
- [ ] `SimIo` (`visible`/`durable` split, `kill()`, `O_DIRECT` checks)
- [ ] Multi-block `AlignedBuf` and `fdatasync` (`IORING_FSYNC_DATASYNC`)
- [ ] Block/batch framing and `format`
- [ ] `WalWriter` (group commit and checkpoint reclamation)
- [ ] `WalRecovery` (`O(log N)` tip search, verification, tip settle)
- [ ] Full crash/fault simulation suite

## Layout

```text
src/
  lib.rs
  prng.rs           deterministic PRNG and ratios for simulation
  io/
    mod.rs          the Io trait and FileId
    buf.rs          4 KiB-aligned owned DMA buffers
    completion.rs   completion arena, slots, and operations
    uring.rs        io_uring backend
    sim.rs          deterministic simulated IO backend
  wal/
    mod.rs          WalWriter, WalRecovery, Lsn, and framing
```

## Requirements

- Linux with `io_uring` support and a filesystem supporting `O_DIRECT`
- A recent Rust toolchain (edition 2024)

```sh
cargo build
cargo test
```

## Background reading

- TigerBeetle. [*Tiger Style*](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md),
  for static allocation and putting a limit on everything, and TigerBeetle's
  circular `wal.zig`.
- Phil Eaton. [*A Database Without Dynamic Memory Allocation*](https://tigerbeetle.com/blog/2022-10-12-a-database-without-dynamic-memory/),
  TigerBeetle blog, 2022.
- Badrish Chandramouli et al. [*FASTER: A Concurrent Key-Value Store with In-Place Updates*](https://www.microsoft.com/en-us/research/uploads/prod/2018/03/faster-sigmod18.pdf),
  SIGMOD 2018 (`FasterLog` logical address and checkpoint model).
- C. Mohan et al. *ARIES: A Transaction Recovery Method Supporting Fine-Granularity Locking and Partial Rollbacks Using Write-Ahead Logging*,
  ACM TODS, 1992 (LSNs and checkpoint-bounded recovery).
- Jens Axboe. *Efficient IO with io_uring*.

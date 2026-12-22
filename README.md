# famlog

A single-node, append-only log written in Rust. It is meant to sit behind a
sequencer, or any other component that decides the order of events, and to be
the durable journal of record for a low-latency system such as a trading
platform.

This is a learning project. It is not finished, not fast yet, and not something
you should put data in. The goal is to understand the ideas by implementing
them. It started as a key-value store (famKV); the log turned out to be the
interesting part, so the scope narrowed to that.

## What it is, and what it is not

- **Single node.** No consensus and no replication. Durability means an
  `fdatasync` on one machine's disk.
- **Order comes from the front.** The log does not pick an order between
  producers. Whatever sits in front assigns sequence numbers; the log checks
  them and makes them durable.
- **Low latency first.** Predictable tail latency matters more than throughput.
  That is why nothing is allocated, queued or blocked on the hot path — neither
  in user space nor in kernel socket buffers.
- **Not Kafka.** No partitions, consumer groups, server-side consumer cursors,
  brokers or cluster membership.

## The interface

A thin binary protocol over TCP (`TCP_NODELAY` on every socket). The front
speaks it, and so do consumers.

**Handshake.** On connect, the front sends `hello(last_acked)`: the highest
sequence number it ever saw acknowledged. If the log recovered below
`last_acked`, it halts and reports data loss instead of accepting new writes.
`HelloAck` returns the current watermarks (`next`, `durable`, `archived`) and
the front's in-flight batch window (`2` batches: one syncing to disk, one
staging in memory).

**Append.** Each append carries the sequence number the sender expects:
`append(seq = N, records)`.

| Case | Answer |
| --- | --- |
| `N == next` | Accepted into the staging batch. Acknowledged once `durable` covers it. |
| `dedup_floor <= N < next` | Checked against a fixed in-memory ring of recent checksums (never a disk read). If it matches and is already `<= durable`, re-acknowledged at once; if still syncing (`> durable`), acknowledged when its `fdatasync` completes; if bytes or batch boundaries differ, refused (`Conflict`). |
| `N < dedup_floor` | Too old to verify in memory. Refused (`TooOldToVerify`) with `next` and `durable`. |
| `N > next` | A gap. Refused (`Gap`) with `next` and `durable`. |

This keeps the front generic: a sequencer, a single producer or a test harness
all speak the same contract, and retries within the dedup window are safe
without pulling disk reads onto the write path.

**Watermarks.** `received` is the last record sealed into a batch in memory;
`durable` is the last record `fdatasync`ed to disk. Appends are acknowledged at
`durable`. A third, `archived`, governs rotation; see
[Rotation and archiving](#rotation-and-archiving).

**Fetch (stateless pull).** Consumers pull bounded slices of raw 4 KiB frames:
`fetch(from = seq, max_blocks, up_to, wait_ticks, hint)`.

- **No consumer state in the log.** The server holds no cursors, subscriptions
  or per-consumer queues between requests. Only `archived` is tracked, as a
  single monotonic watermark.
- **`durable` or `received`.** A consumer chooses whether to read up to
  `durable` (safe) or up to `received` (faster, even while the disk write is
  still in flight, though those records may be lost in a crash).
- **Tail wakeup without polling (`wait_ticks`).** If `from` is at the tip, the
  connection slot can wait up to `wait_ticks` and wake on the exact `step()`
  when `received` or `durable` advances, giving push-like latency with pull
  semantics.
- **`O(1)` sequential lookup (`hint`).** Each `fetch` response returns a
  stateless `(epoch, block_idx)` hint. Passing it back on the next sequential
  fetch addresses the exact 4 KiB block in one check; cold fetches without a
  hint binary-search the hot ring or use a tiny static sparse index in memory.

## Design rules

The code follows a TigerBeetle-inspired style:

- **No allocation after startup.** Completion slots, the 4 KiB buffer pool,
  dedup metadata, connections, segments and sparse indexes are all sized when
  the process starts. No allocator jitter, so latency is predictable, not just
  low.
- **A limit on everything, refused explicitly at the edge.** Overload never
  hides in a user-space queue or a kernel TCP buffer: the front gets an
  immediate rejection frame with watermarks, and pull consumers bound their own
  responses per `fetch`.
- **One thread, explicit steps.** No async runtime. Components are state
  machines that advance through a `step()` call. Every read, write,
  `fdatasync`, accept, recv and send is submitted to io_uring and collected
  later as a completion.
- **The compiler enforces correct use.** Completion handles and buffers implement
  neither `Clone` nor `Copy`. Mutable `Buf` handles are exclusively owned (for
  staging, `read`, `recv` and zero-fill); sealing a batch freezes `Buf` into an
  immutable `FrozenBuf` tracked by a non-atomic refcount inside `BufferPool`
  (for `write`, `send` and the hot tail cache). Every share and release goes
  through `Io`, so mutating an in-flight buffer or overwriting a cached page is
  a compile error.
- **IO behind a trait.** The engine talks to an `Io` trait, never to the file
  system, sockets or the clock directly. The same code runs against a
  simulated disk and network.

## Limits, zero-copy sharing and backpressure

`BufferPool` is the only 4 KiB block memory in the process. Both the completion
arena and the buffer pool are sized at startup as the sum of fixed component
budgets, so no component can starve another:

```text
slots  = CONNECTIONS_MAX * (RECV + SEND_MAX)
       + WAL_WRITES + FSYNC
       + SEGMENT_PREP
       + CATCHUP_READS

blocks = HOT_BLOCKS                           // recent FrozenBufs kept by the WAL
       + WAL_WRITES * 2                       // 1 flushing batch + 1 staging batch
       + SEGMENT_PREP                         // background zero-fill
       + CATCHUP_READS                        // cold disk reads for lagging fetches
       + CONNECTIONS_MAX * (RECV + SEND_MAX)  // worst-case recv + evicted sends still in flight
```

### Zero-copy tail out of `BufferPool`

When the WAL seals a staging batch, its 4 KiB `Buf`s are frozen into
`FrozenBuf`s. One share goes to `io.write`, and one stays in the WAL's fixed
`HOT_BLOCKS` ring. A `fetch` hitting `HOT_BLOCKS` — whether for `received`
(while `io.write` is still in flight), for `durable`, or from the archiver —
shares that same `FrozenBuf` straight into `io.send`. NVMe and NIC DMA read the
exact same physical 4 KiB page with zero copies. Even if a slow `send` keeps an
evicted `FrozenBuf` alive after `HOT_BLOCKS` wraps, at most
`CONNECTIONS_MAX * SEND_MAX` blocks can be pinned that way, which is already in
the pool budget.

### Backpressure that stays out of kernel space

Stopping `recv` on overload looks simple, but it silently moves the queue into
kernel `SO_RCVBUF` and the sender's `SO_SNDBUF`, turning overload into
megabytes of hidden latency and head-of-line blocking. `famlog` keeps kernel
socket buffers empty in both directions:

- **Front (ingress): 2-batch window + always-drain `Reject`.** With one
  `fdatasync` pipeline, queuing more than two batches (one syncing, one
  staging) adds zero throughput and pure latency. `HelloAck` grants a 2-batch
  window, and sockets clamp `SO_RCVBUF`. If the segment ring is full or a peer
  exceeds its window, the log *keeps* draining `recv` into the connection's
  static buffer, drops the payload in user space, and immediately sends a small
  `Reject` (`RingFull`, `StageFull`, `Gap`, `Conflict`, `TooOldToVerify`) with
  current watermarks. Only a wedged peer that stops reading its responses is
  closed.
- **Consumers (egress): pull `fetch` is its own credit grant.** Each connection
  allows one `fetch` in flight, returning at most `FETCH_MAX_BLOCKS` 4 KiB
  blocks. The log never pushes unasked, so `SO_SNDBUF` cannot flood. A slow
  consumer costs nothing between fetches: if it slips past `HOT_BLOCKS`, its
  fetches use the bounded `CATCHUP_READS` budget from disk; if it slips past
  the disk ring, `fetch` returns `TooOld`. Only a consumer whose in-flight
  `send` stalls past `SEND_TIMEOUT_TICKS` is closed — and because consumers are
  stateless, reconnecting is free.
- **Internal IO is never dropped.** A WAL write or zero-fill step that cannot
  get a slot stays in its current state and retries on the next `step()`.
- **Connections and batch size are capped at startup.** Oversized frames are
  rejected from their header before payload bytes are staged.

## Writing to disk

### Group commit aligned to 4 KiB blocks

Records from the front accumulate directly into `1..=WAL_WRITES` mutable 4 KiB
`Buf`s. A batch is sealed and flushed when it fills `WAL_WRITES` blocks or when
a tick deadline expires (as soon as any previous flush finishes). The remainder
of the last 4 KiB block is zero-padded, block headers and checksums are stamped,
and the frozen blocks are written with `O_DIRECT` and committed with one
`fdatasync` (`IORING_FSYNC_DATASYNC`).

Acknowledgements go out only after `fdatasync` completes, and `fdatasync` is
submitted only after all block writes in the batch complete. Because every
flush writes whole, disjoint 4 KiB blocks, an already-durable block is **never**
partially rewritten — a power cut during batch `B + 1` can physically never tear
durable records in batch `B`.

### Recycled segments, never fresh extents

`fallocate` reserves blocks as *unwritten* extents on ext4 and XFS. The first
write to each extent converts it, which is a metadata change, so `fdatasync`
must also commit the file system journal (and plain `fsync` commits `mtime`
metadata regardless). That means extra writes and latency spikes at segment
boundaries.

The fix is `O_DIRECT` + `fdatasync` over blocks that are already written:

1. **A fixed set of segment files, reused in a ring.** When retention frees the
   oldest segment, it becomes the next one to write. After the first lap,
   every append overwrites allocated, written blocks, so `fdatasync` only
   flushes data. Disk use has a hard limit too: `SEGMENTS_MAX * SEGMENT_SIZE`.
2. **The first lap is zero-filled ahead of time.** A background state machine
   writes zeros into uninitialized segments, a few blocks per `step()`, within
   its own `SEGMENT_PREP` budget. At least one segment is always ready before
   the writer needs it.

### Self-describing 4 KiB blocks and hash-chained frames

A recycled segment still holds the previous lap's bytes, and there is **no
separate superblock file** (which would either require a second serial
`fdatasync` on every commit or lag behind `durable`). Instead, the segment
files describe themselves:

- **Monotonic `epoch`.** Every segment lifetime gets a strictly increasing
  `epoch: u64` (`0, 1, 2, ...`), stored in `slot = epoch % SEGMENTS_MAX`.
- **16-byte physical header on every 4 KiB block:**
  `[epoch: u64 | kind: u8 | block_idx: u8 | frame_blocks: u16 | block_crc32: u32]`.
  Every 4 KiB block on disk independently identifies which lap wrote it, where
  it sits in its frame, and whether its bytes arrived intact.
- **Logical frames:**
  - `SegmentHeader` (block `0` of a slot): `epoch`, `first_seq`,
    `prev_frame_hash`, plus piggybacked `archived` and `oldest_live_epoch`.
  - `Batch` (`1..=WAL_WRITES` blocks): `first_seq`, `record_count`,
    `payload_bytes`, `prev_frame_hash`, piggybacked `archived` and
    `oldest_live_epoch`, and packed `[len, timestamp, payload]` records.
  - `Seal` (1 block): closes a slot with its `last_seq` and final frame hash
    before advancing to `epoch + 1`.

### Recovery without a superblock: torn tail vs. corruption

Without replicas, corrupt durable data cannot be repaired from elsewhere, so
recovery must separate an uncommitted torn tail from corruption inside the
durable range — while keeping normal commits to a single `fdatasync`:

1. **Locate the active epoch.** Read block `0` (`SegmentHeader`) of all
   `SEGMENTS_MAX` slots (a few dozen 4 KiB reads). The highest valid `epoch`
   identifies the tip (if that slot already ends in a valid `Seal` frame from a
   crash mid-rotation, recovery finishes writing `SegmentHeader(epoch + 1)` into
   the next slot, even if block `0` of that next slot tore during the crash).
2. **Verify all sealed live segments (`oldest_live_epoch <= e < active_epoch`).**
   Every block and hash link across sealed live segments must verify into the
   next segment's `SegmentHeader`. Any error here is durable data loss:
   recovery stops and refuses to start.
3. **Scan the entire active segment to its last block.** Recovery does *not*
   stop at the first bad byte; it classifies every 4 KiB block using its
   16-byte header (`Valid(active_epoch)`, `Stale(< active_epoch)` / `Zero`, or
   `Corrupt`). Valid `active_epoch` frames must form a contiguous prefix
   `1..W`, followed only by `Stale` or `Zero` blocks — with at most **one**
   incomplete or corrupt frame at `W + 1` (an in-flight batch torn by power
   loss, which is truncated). If *any* valid `active_epoch` block appears
   *after* a corrupt or stale gap beyond `W + 1`, a previously written block
   was damaged: recovery stops and reports corruption.
4. **Verify the final batch against the front (`hello(last_acked)`).** The one
   case indistinguishable on a single disk with one `fdatasync` — silent
   bit-rot in the very last durable batch `W` when no batch `W + 1` was ever
   written — is caught as soon as the front reconnects and announces
   `last_acked > durable`.

## Rotation and archiving

The ring holds `SEGMENTS_MAX * SEGMENT_SIZE` bytes. That is the hot disk
retention, not the history: each lap overwrites the oldest segment. History
survives only if it is copied out before that happens.

### Rotation

At first start, `famlog` creates `SEGMENTS_MAX` segment files and zero-fills
them. After that, no file is ever created, resized or deleted.

```text
 slot:   0        1        2        3        4
       [sealed] [sealed] [active] [ready ] [ready ]
        oldest            ^ appends   zero-filled or released
```

1. **Append.** 4 KiB-aligned `Batch` frames go into the active slot (`epoch`),
   keeping 1 block reserved at the end for `Seal`.
2. **Seal.** When the next batch does not fit, write a single 4 KiB `Seal`
   frame (leaving any remaining trailing blocks untouched) and `fdatasync`.
   The slot now holds a closed, self-verifying range `[first, last]`.
3. **Advance.** Write `SegmentHeader(epoch + 1)` into block `0` of the next
   slot — which must be `ready` — and `fdatasync`. That slot is now active.
4. **Release.** The oldest sealed slot (`oldest_live_epoch`) becomes `ready`
   once the archive gate below allows it. Its old bytes stay on disk until the
   new lap overwrites them; `epoch` stamps and the hash chain make them
   harmless. Both `archived` and `oldest_live_epoch` piggyback on subsequent
   frames.

**When no slot is `ready`, the ring is full**, and incoming appends receive an
immediate `Reject::RingFull` at the edge.

**A consumer fetching older than `oldest_live_epoch`** gets `TooOld` with the
ring's oldest live sequence number so it can switch to the archive. Slow
consumers never hold a slot.

### Archiving

A third watermark joins `received` and `durable`:

- **`archived`**: the last sequence number copied out of the ring. In required
  mode, a slot is released only when its `last <= archived`.

The archiver pulls raw 4 KiB frames with the **same stateless `fetch`** as any
other consumer — served zero-copy out of `HOT_BLOCKS` in `BufferPool` while it
keeps up, so archiving stays off the disk read path and outside the WAL's IO
budget. Its only special call is `advance_archived(up_to = X)`, updating the
log's `archived` watermark (`archived < X <= durable`). If `famlog` crashes
while idle before a later frame piggybacks the latest `archived` value to disk,
recovery restores a slightly older (conservative) watermark, and the archiver
re-sends `advance_archived(X)` on reconnect.

**The archive format is the raw frames themselves**, byte for byte from block
`0` (`SegmentHeader`) through the `Seal` block (omitting unused trailing blocks
in the slot), named by sequence range, e.g.
`000000001000000-000000001999999.seg`. Because every block carries its header
and CRC and every frame links the hash chain, an archived file verifies on its
own years later with no separate export format to trust.

What happens when the archiver falls behind is chosen at startup:

| Mode | When the archiver lags | Good for |
| --- | --- | --- |
| **Required** (default) | The ring fills and appends get `Reject::RingFull`. History is never lost. | Audit, regulated journals, trading |
| **Best effort** | Oldest slots are released anyway (`oldest_live_epoch` advances). The archive records the gap. | Telemetry, where history is nice to have |

**No reflink copies** (`FICLONE`, `cp --reflink` on XFS or btrfs). They are
instant, but the ring file then shares extents with the archive. The next lap's
overwrite triggers copy-on-write: new allocations, and journal commits on
`fdatasync`. That brings back the exact latency spike recycled segments exist
to avoid. Archives are real copies.

### Replay

Archived segments are datasets:

- **Replay server.** `famlog` started read-only on an archive directory serves
  `fetch(from = seq, ...)` over the same stateless pull protocol. A consumer
  cannot tell live from replay. File names give the range, so seeking means
  opening the right file and using a sparse block index.
- **Replay at the original pace.** Each record carries a timestamp supplied by
  the front, such as the sequencer's. The log stores it as an opaque `u64` and
  never interprets it; the log itself never reads the wall clock.
- **Production traffic in the simulator.** A recorded stream can drive the
  simulator's producers: real workloads, simulated faults.
- **Analytics.** Converting to Parquet or a dataframe is a separate tool that
  reads archived segments.

### Format and engine decisions this fixes now

- `Buf` (exclusive mutable) -> `FrozenBuf` (refcounted immutable) in
  `BufferPool`, backing `io.write`, `io.send` and `HOT_BLOCKS` with zero copies.
- `O_DIRECT` + `fdatasync` (`IORING_FSYNC_DATASYNC`) on whole 4 KiB-padded
  batches, never rewriting a partially filled durable block.
- 16-byte physical header on every 4 KiB block (`epoch`, kind, block index/count,
  CRC), plus hash-chained `SegmentHeader`, `Batch` (with front's timestamp and
  piggybacked `archived` / `oldest_live_epoch`) and 1-block `Seal` frames — no
  superblock.
- Fixed in-memory checksum ring for `N < next` duplicate checks, and
  `hello(last_acked)` from the front to guard the tail across crashes.

## Testing: deterministic simulation

The `Io` trait has two backends: io_uring, and `SimIo`, a simulated disk and
network driven by one seed. The seed decides completion order, latency, faults
and logical ticks, so a failing run is reproduced exactly by rerunning its seed.

`SimIo` reuses the real `BufferPool` and `CompletionArena`; only the kernel is
fake. A shared model-based test runs against both backends, to check that the
simulator behaves like the real thing.

The simulator injects two classes of faults, and checks a different property
for each:

- **Faults the log must survive**: lost unsynced writes, out-of-order block
  landings before `fdatasync`, torn tail writes, short reads and writes, `EIO`,
  dropped connections, crashes at any tick (including mid-rotation). After
  recovery, every acknowledged record is there, at its sequence number, and
  nothing else is.
- **Faults it cannot survive**: a corrupted block inside a sealed live segment
  or before a later valid block in the active segment (or tail loss detected by
  `hello(last_acked)`). Recovery must notice, and refuse to start. It must
  never serve wrong data.

Rotation adds two properties: in required mode, the archive is a contiguous,
verifiable hash chain with no gaps, and no slot is ever overwritten before its
`last <= archived`.

Property-based tests use Hegel (the `hegeltest` crate).

## Roadmap

1. `SimIo` for files, `Buf` -> `FrozenBuf` in `BufferPool`, and `O_DIRECT` +
   `fdatasync`, with the model-based test running on both backends.
2. Segments: the fixed ring, zero-fill ahead of the writer, 16-byte block
   headers, `SegmentHeader` / `Batch` / `Seal` frames, and superblock-free
   recovery in both backends and the simulator's crash model.
3. Ticks: a logical clock in the `Io` trait, needed for the group-commit
   deadline, pull `wait_ticks`, and stalled-`send` timeouts.
4. The log: 4 KiB-aligned group commit, `HOT_BLOCKS` zero-copy tail ring,
   in-memory dedup ring, tested with in-process front and pull consumers.
5. Network ops in the trait and the simulator, then the wire protocol (`hello`,
   2-batch front window + explicit `Reject`, stateless pull `fetch`).
6. The archiver (`fetch` + `advance_archived`) and read-only replay.

The network comes last because the log's correctness does not depend on it,
and the hardest bugs, the durability ones, live in steps 2 and 4.

## Status

- [x] Buffer pool
- [x] Completion arena and handles
- [x] io_uring backend: read, write, fsync, open, close
- [ ] Simulated IO backend (DST)
- [ ] Frozen buffers (`Buf` -> `FrozenBuf`), `O_DIRECT` and `fdatasync`
- [ ] Segment ring, zero-fill, self-describing 4 KiB frames
- [ ] Ticks
- [ ] Log with group commit, hot tail ring, dedup and recovery
- [ ] Network ops and pull/window protocol
- [ ] Archiver and replay

## Layout

```text
src/
  lib.rs
  main.rs
  io/
    mod.rs          the Io trait and FileId
    buf.rs          buffer pool, Buf and FrozenBuf handles
    completion.rs   completion arena, slots and operations
    uring.rs        io_uring backend
    sim.rs          deterministic simulated IO backend
  wal/
    mod.rs          the log writer
```

This will grow as the pieces above land.

## Requirements

- Linux with io_uring support
- A recent Rust toolchain (the crate uses the 2024 edition)

```sh
cargo build
cargo test
```

## Background reading

- TigerBeetle. [*Tiger Style*](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md),
  for static allocation and putting a limit on everything.
- Phil Eaton. [*A Database Without Dynamic Memory Allocation*](https://tigerbeetle.com/blog/2022-10-12-a-database-without-dynamic-memory/),
  TigerBeetle blog, 2022.
- Peter Mbanugo. [*Why queues don't fix overload, and what to do instead*](https://pmbanugo.me/blog/why-queues-dont-fix-overload-and-what-to-do-instead).
- Jens Axboe. *Efficient IO with io_uring*.

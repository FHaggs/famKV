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

- **Single node.** No consensus and no replication. Durability means an fsync
  on one machine's disk.
- **Order comes from the front.** The log does not pick an order between
  producers. Whatever sits in front assigns sequence numbers; the log checks
  them and makes them durable.
- **Low latency first.** Predictable tail latency matters more than throughput.
  That is why nothing is allocated, queued or blocked on the hot path.
- **Not Kafka.** No partitions, consumer groups, brokers or cluster
  membership.

## The interface

A thin binary protocol over TCP. The front speaks it, and so do consumers.

**Append.** Each append carries the sequence number the sender expects:
`append(seq = N, records)`.

| Case | Answer |
| --- | --- |
| `N == next` | Accepted. Acknowledged once it is durable. |
| `N < next` | A duplicate. Re-acknowledged if the bytes match, refused otherwise. Retries are safe. |
| `N > next` | A gap. Refused, with the log's `next`. |

This keeps the front generic: a sequencer, a single producer or a test harness
all speak the same contract.

**Two watermarks.** `received` is the last record in memory; `durable` is the
last record fsynced. Appends are acknowledged at `durable`.

**Subscribe.** A consumer reads from a sequence number onwards, up to
`durable` (safe) or up to `received` (faster, but those records may be lost in
a crash). The consumer chooses.

## Design rules

The code follows a TigerBeetle-inspired style:

- **No allocation after startup.** Completion slots, IO buffers, connections,
  segments and queues are all sized when the process starts. No allocator
  jitter, so latency is predictable, not just low.
- **A limit on everything, refused at the edge.** When the log is full, the
  front gets an immediate "full, retry at N", not a hidden queue that turns
  overload into latency.
- **One thread, explicit steps.** No async runtime. Components are state
  machines that advance through a `step()` call. Every read, write, fsync,
  accept, recv and send is submitted to io_uring and collected later as a
  completion.
- **The compiler enforces correct use.** Completion handles and buffers cannot
  be copied, and the calls that finish an operation take them by value. Using
  a handle twice is a compile error.
- **IO behind a trait.** The engine talks to an `Io` trait, never to the file
  system, sockets or the clock directly. The same code runs against a
  simulated disk and network.

## Limits and backpressure

Each component has a fixed budget, and the completion arena is sized as the
sum of the budgets, so one component cannot starve another:

```text
slots = CONNECTIONS_MAX * (RECV + SEND_MAX)
      + WAL_WRITES + FSYNC
      + SEGMENT_PREP
      + CATCHUP_READS
```

What happens at a limit depends on who hit it:

- **The front is refused at the edge.** If the log has no room, it stops
  posting the next `recv` on that connection, and TCP pushes back on the
  sender. Nothing is queued.
- **Slow consumers are paused, then cut off.** Each connection has a bounded
  send queue. A consumer that falls behind it is disconnected with
  `shutdown()`; it never grows a queue.
- **Internal IO is never dropped.** A WAL write that cannot get a slot stays in
  its current state and tries again on the next `step()`.
- **Connections and message size are capped at startup.** Larger messages are
  rejected before they are read into a buffer.

## Writing to disk

### Group commit with a deadline

Records from the front are batched into one write and one fsync. A batch is
flushed when it is full or when a deadline, counted in ticks, expires,
whichever comes first. Acknowledgements go out only after the fsync completes,
and the fsync is submitted only after the write completes.

### Recycled segments, never fresh extents

`fallocate` reserves blocks as *unwritten* extents on ext4 and XFS. The first
write to each extent converts it, which is a metadata change, so that
`fdatasync` must also commit the file system journal. That means extra writes,
and latency spikes exactly at segment boundaries.

The fix is to never write to a fresh extent on the hot path:

1. **A fixed set of segment files, reused in a ring.** When retention frees the
   oldest segment, it becomes the next one to write. After the first lap,
   every append overwrites blocks that are already written, so `fdatasync` only
   flushes data. Disk use has a hard limit too: `SEGMENTS_MAX * SEGMENT_SIZE`.
2. **The first lap is zero-filled ahead of time.** A background state machine
   writes zeros into the next segment, a few blocks per `step()`, within its own
   IO budget. At least one segment is always ready before the writer needs it.

### Records that cannot lie

A recycled segment still holds the previous lap's records. Each record header
has a fixed size and carries its sequence number, a checksum of the record, and
the checksum of the record before it (a hash chain). Recovery stops at the
first record that does not continue the chain, so a stale record can never pass
for a new one.

### Recovery: a torn tail is not corruption

Without replicas, a corrupt record cannot be repaired from somewhere else. So
recovery must tell two cases apart:

- **A torn or missing tail**, after the last fsync, is normal: it is truncated.
- **A bad checksum inside the durable range** is data loss: the log stops and
  reports it. It never silently truncates acknowledged records.

To tell them apart, the log persists where `durable` was, in a small
superblock written alternately to two copies.

## Testing: deterministic simulation

The `Io` trait has two backends: io_uring, and `SimIo`, a simulated disk and
network driven by one seed. The seed decides completion order, latency, faults
and time, so a failing run is reproduced exactly by rerunning its seed.

`SimIo` reuses the real buffer pool and completion arena; only the kernel is
fake. A shared model-based test runs against both backends, to check that the
simulator behaves like the real thing.

The simulator injects two classes of faults, and checks a different property
for each:

- **Faults the log must survive**: lost unsynced writes, torn writes, short
  reads and writes, `EIO`, dropped connections, crashes at any tick. After
  recovery, every acknowledged record is there, at its sequence number, and
  nothing else is.
- **Faults it cannot survive**: a corrupted sector inside the durable range.
  Recovery must notice, and refuse to start. It must never serve wrong data.

Property-based tests use Hegel (the `hegeltest` crate).

## Roadmap

1. `SimIo` for files, with the model-based test running on both backends.
2. Segments: the fixed ring, zero-fill ahead of the writer, the superblock.
   In both backends and in the simulator's crash model.
3. Ticks: a logical clock in the `Io` trait, needed for the group-commit
   deadline and, later, network timeouts.
4. The log with group commit, tested with in-process producers and consumers.
5. Network ops in the trait and the simulator, then the protocol on top.

The network comes last because the log's correctness does not depend on it,
and the hardest bugs, the durability ones, live in steps 2 and 4.

## Status

- [x] Buffer pool
- [x] Completion arena and handles
- [x] io_uring backend: read, write, fsync, open, close
- [ ] Simulated IO backend (DST)
- [ ] Segment ring, zero-fill, superblock
- [ ] Ticks
- [ ] Log with group commit and recovery
- [ ] Network ops and protocol

## Layout

```text
src/
  lib.rs
  main.rs
  io/
    mod.rs          the Io trait and FileId
    buf.rs          buffer pool and buffer handles
    completion.rs   completion arena, slots and operations
    uring.rs        io_uring backend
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

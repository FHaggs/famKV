# famlog

A single-node, append-only message log written in Rust. Built for fun, for
learning Linux IO (`io_uring`, `O_DIRECT`, `fdatasync`) and deterministic
simulation, and as a practical building block for message broking behind a
sequencer.

It is a learning project in progress — not finished and not ready for real data.

## The idea

A sequencer sits in front, decides the order of messages, and hands them to
`famlog` with a monotonic sequence number (`seq`). Consumers pull messages by
`seq`.

To keep the code small, fast, and easy to reason about, responsibilities are
split cleanly between the hot path and everything else:

- **Consumers read only from the in-memory ring buffer.** `famlog` never reads
  from disk after startup recovery, so a lagging consumer cannot cause disk
  reads or hurt write latency. If a consumer falls behind the in-memory ring, it
  is told the data is too old and either skips ahead or catches up from the
  archive (or a separate disk-reading replica in the future).
- **Disk is sequential and write-only.** Incoming messages batch into 4 KiB
  blocks and flush to the active segment file with `O_DIRECT` and `fdatasync`.
- **Immutable segment rotation.** Once the active file reaches its size limit
  (e.g. a few GiB), `famlog` closes and seals it as an immutable file and moves
  on to a fresh segment.
- **Pre-zeroed next segment.** Extending a file on every write — or writing into
  unwritten `fallocate` extents — forces filesystem metadata commits during
  `fdatasync`. To keep flushes data-only, `famlog` pre-creates and zero-fills
  the next segment file in the background, a few blocks per step, before
  rotation needs it.
- **Archiving is external.** A separate background process picks up sealed,
  immutable segment files, ships them to S3 (or other cheap storage), and
  deletes them locally so the log can run forever. `famlog` itself knows nothing
  about S3; it only enforces a local cap on sealed files so an extended upload
  outage rejects new writes cleanly instead of running out of disk mid-flush.

## Design principles

- **Bounded resources, explicit backpressure.** Buffers and completion slots are
  allocated up front (TigerBeetle style). When a limit is hit, requests are
  refused explicitly instead of piling up in hidden queues.
- **Single-threaded state machines.** No `async` runtime or background threads
  inside the engine. Components advance through explicit `step()` calls driving
  an `Io` trait.
- **Simple on-disk format.** Segment files are written once and never recycled
  in place. Blocks align to 4 KiB for `O_DIRECT` with checksums and compact
  headers, already-durable blocks are never rewritten, and crash recovery only
  has to inspect the single active segment file and warm the in-memory ring.
- **In-process core first, network second.** The log and in-memory ring are
  built and tested directly against the `Io` trait first, with a thin TCP layer
  added on top once the core is solid.

## Testing

The `Io` trait has two implementations: `io_uring` for Linux, and `SimIo`, a
deterministic simulated disk driven by a single seed. Property-based tests
(using `hegeltest`) run against the simulator with reordered completions, short
reads and writes, `EIO` faults, process restarts, and sudden power-loss crashes
to verify that acknowledged messages survive and corruption is caught.

## Roadmap

1. `Io` layer: aligned buffers, completion arena, `io_uring` (`O_DIRECT` +
   `fdatasync`), and deterministic `SimIo` with crash/fault modeling.
2. Core log: 4 KiB batch framing, recovery of the active segment, background
   zero-fill of the next segment, and immutable rotation.
3. In-memory ring buffer for zero-disk-read consumer pulls.
4. Network ops in `Io` and a thin TCP protocol for the sequencer and consumers.
5. Standalone uploader tool for shipping sealed segments to object storage.

## Requirements

- Linux with `io_uring` support and a filesystem supporting `O_DIRECT`
- A recent Rust toolchain (edition 2024)

```sh
cargo build
cargo test
```

## Background reading

- TigerBeetle. [*Tiger Style*](https://github.com/tigerbeetle/tigerbeetle/blob/main/docs/TIGER_STYLE.md)
- Phil Eaton. [*A Database Without Dynamic Memory Allocation*](https://tigerbeetle.com/blog/2022-10-12-a-database-without-dynamic-memory/)
- Jens Axboe. *Efficient IO with io_uring*

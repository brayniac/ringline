# cachebench

A RESP cache server written once and run on five runtimes, as the main
server comparison for ringline. Every arm runs the same cache engine, RESP
parser and command handling (`cachebench-core`), takes the same command line
(`cachebench_core::args::Args`), and terminates TLS with the same settings.
An arm differs from another only in the binary.

| Binary | Runtime | Workspace |
| --- | --- | --- |
| `cachebench-ringline` | ringline: thread per core, io_uring | ringline (`cachebench/servers`) |
| `cachebench-tokio` | tokio's default multi-thread runtime, epoll | ringline |
| `cachebench-tokio-pc` | one tokio `current_thread` runtime per core, `SO_REUSEPORT` | ringline |
| `cachebench-tokio-uring` | one tokio-uring runtime per core, `SO_REUSEPORT` (Linux only) | ringline |
| `cachebench-multiring` | tokio-multiring: tokio's multi-thread scheduler, one io_uring per worker | `bench-multiring` (excluded) |

`cachebench-check` (in `cachebench/servers`) verifies a running server: it
writes values over several connections, reads each back on another
connection, and compares them byte for byte. `cachebench-check cert` writes
the throwaway certificate the servers' `--tls-cert`/`--tls-key` take.

The rack specs are in `experiments/cachebench/` (`build.toml` builds every
arm; `arm.toml` runs one arm: server in an hv02 guest, check and cachecannon
in an hv01 guest).

## The engine

`cachebench-core::store` is crucible's `MultiChoiceHashtable` (vendored as
`vendor/crucible-cache-core`, see `vendor/README.md`) over a FIFO of
fixed-size segments, shared by all workers. It has a memory tier and a disk
tier (`--disk`, `O_DIRECT`); the servers perform the disk I/O themselves.
The supported commands are GET, SET, DEL, PING, CONFIG (empty reply) and
FLUSHDB/FLUSHALL (no-op).

## TLS

TLS 1.3 only, `TLS13_AES_128_GCM_SHA256`, X25519, the `ring` provider, on
rustls 0.23.46 everywhere: the tokio, tokio-uring and multiring arms use
rustls 0.23.46 (pinned with `=` in `cachebench/core`, `cachebench/servers`
and `bench-multiring`), and ringline uses ringline-tls 0.1.2, which is
rustls 0.23.46 renamed with record-layer changes. The record layers differ:

- ringline: its own unbuffered engine (ringline-tls's unbuffered API, which
  seals TLS 1.3 records in the send slot);
- tokio and tokio-pc: tokio-rustls (buffered `ServerConnection`);
- tokio-uring and multiring: `cachebench_core::tls::Session`, the buffered
  `ServerConnection` driven over owned-buffer receives and sends.

## Differences between the arms

These are known and deliberate unless marked; a comparison has to state them.

- Worker placement. ringline, tokio-pc, tokio-uring and multiring pin worker
  `i` to the `i`-th CPU of the process's affinity mask (`--pin`, default
  on). tokio's multi-thread runtime is not pinned and runs anywhere in the
  mask. `server.sh` gives every arm a mask of one hardware thread per core,
  `--workers + 2` of them.
- Connection placement. ringline's acceptor thread hands connections to
  workers round robin; tokio-pc and tokio-uring take them from per-worker
  `SO_REUSEPORT` queues (kernel hash) on the workers themselves; tokio and
  multiring accept on the `block_on` thread, which is not a worker, and
  spawn onto the work-stealing scheduler (multiring submits each accept
  from that thread to a worker's ring). So ringline, tokio and multiring
  each have one thread beyond the workers, and tokio-pc and tokio-uring
  have none.
- Receive path. ringline receives into the connection's accumulator,
  32 KiB at a time (the default `recv_direct_region`), plaintext or
  ciphertext; tokio and tokio-pc `read_buf` into a growable `Vec` with at
  least 16 KiB free; tokio-uring reads into the input `Vec`'s spare
  capacity; multiring receives into a 64 KiB buffer from a pool shared by
  all workers (a mutex and a semaphore per receive) and copies into the
  input `Vec`, one copy more. Values above 32 KiB take more receives on
  ringline.
- multiring's pool has 2048 receive buffers, and a connection holds one
  while its receive is parked: past 2048 connections the rest wait for a
  buffer. echo-multiring holds one per connection for its lifetime
  (`--buffers`, default 4096).
- Send path. On the memory tier, the replies to all commands parsed from
  one receive are coalesced into one buffer and sent once on every arm. A
  disk-tier GET splits that: tokio writes the pending replies with the
  header, then the value; ringline stops parsing at the GET and sends what
  follows separately; multiring makes three sends with `--zero-copy`.
  ringline sends with `send_backpressured` through its send pool (2048
  slots of 16448 bytes, set explicitly; a single reply larger than the
  whole pool fails and closes the connection, logged); tokio arms
  `write_all` and then `flush`; tokio-uring `write_all` with the owned
  `Vec`; multiring `send_bytes` with the `Vec` turned into `Bytes`, which
  gives the buffer away, so each reply and each TLS ciphertext is a new
  allocation where the other arms reuse theirs.
- TLS record layer: above.
- Disk tier. tokio and tokio-pc use `spawn_blocking` with `pread`/`pwrite`;
  ringline uses `direct_io` on the worker's ring and a registered region;
  multiring uses registered pool buffers and fixed reads/writes (or polled
  rings with `--polled`). tokio-uring refuses `--disk`: not implemented.
  `--zero-copy` applies to disk-tier GETs only and only on ringline and
  multiring.
- Segment memory is the same on every arm: one anonymous mapping on
  ordinary pages, written once at start (`store::map_memory`); multiring's
  is its registered `BufferPool`, also on ordinary pages.
- Release profile. Both workspaces build with the default release profile
  (neither sets `[profile.release]`).

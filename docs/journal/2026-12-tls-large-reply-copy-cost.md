# TLS large replies: why ringline's copies cost more per byte than tokio-rustls'

- **Status:** open. Hypotheses 1 and 2 as stated are refuted or unsupported. A narrower
  mechanism (H1') is supported by single runs pending repeats; no runtime change
  has been made beyond an experiment-only knob.
- **Span:** Dec 2026 · RINGLINE-55 · experiment commit 89c000c9 (not for merging)
  · SystemsLab context `01a23e97-0c6d-7088-8562-f507969fc5ec`

## Goal

A cache server built on one storage engine under three runtimes spent 12-18%
fewer cycles per request on tokio + tokio-rustls than on ringline at TLS reply
sizes of 64 KiB and above. At 1 MiB the figures were 4970 against 6093 kcyc/req,
with about equal instructions per request (3881k against 3782k). The setup: 4
workers, 128 connections, 90/10 GET/SET, closed loop, TLS 1.3 AES-128-GCM with
the `ring` provider, server in a 12-core guest on a Threadripper 1950X (8 MiB L3
shared by the 4 workers), SMT off. Profiles put the difference in copies. The
kernel's `tcp_sendmsg` copy cost about 3x tokio's per AES-sealed byte, with
ringline copying no more bytes. Two hypotheses were given:

1. Records are sealed into send-pool slots long before the kernel copies them,
   so they have left the cache by the copy.
2. The send pool's slots are cold when first written.

The metric throughout is server kcyc/req at TLS 1 MiB, with the A-vs-A floor
of that cell from the earlier study: 1.1% kcyc/req, 1.2% req/s, over 4 reps.

## What happened

### Read from the code first

- `SendCopyPool`'s free list is a `Vec` used with `push`/`pop`
  (`ringline/src/buffer/send_copy.rs`), so slots are already reused
  most-recently-freed first. The suggested "LIFO slot reuse" experiment is the
  current behaviour. With LIFO reuse the slots that are written are the ones
  most recently released, so hypothesis 2 reduces to the number of slots in
  use at once.
- `encrypt_to_sends` (`ringline/src/tls/backend_uring.rs`) seals a whole
  message into slots before any SQE is built. A coalesced run is at most
  `MAX_IOVECS` = 32 slots (about 512 KiB) per `sendmsg`. A 1 MiB reply goes out
  as three runs in sequence, the later ones pushed from the completion of the
  earlier ones.
- The task's poll only pushes SQEs. The ring is submitted once per task pass,
  after every ready task has run (`poll_ready_tasks`, then `ring.flush()` in
  `AsyncEventLoop::run`).
- The kernel copy runs inline in `io_uring_enter` on the worker thread
  (profile stacks: `io_submit_sqes` → `io_issue_sqe` → `io_sendmsg` →
  `tcp_sendmsg` → `_copy_from_iter`), not on an io-wq thread. It is not a
  cross-core copy.

### Experiment 1: bound how far sealing runs ahead, per connection

A `--send-chunk N` option in the cache server sends a reply as consecutive
`send_backpressured` calls of at most N bytes, each awaited before the next is
sealed. At 64 KiB this bounds each connection's sealed-but-uncopied bytes to
about what tokio-rustls allows: rustls' `sendable_tls` limit defaults to 64 KiB.
All arms come from one build, bins-rl55a (ringline a57aa470), and run 4-way
interleaved.

Prediction (written first): H1 predicts kcyc/req falls as N shrinks, by
5-12% at 64 KiB. It is refuted if 64 KiB is within the floor or higher.

| send_chunk | req/s | kcyc/req | kins/req | runs |
|---|---|---|---|---|
| 0 (one send) | RESULT | RESULT | RESULT | |
| 256 KiB | RESULT | RESULT | RESULT | |
| 64 KiB | RESULT | RESULT | RESULT | |
| 16 KiB | RESULT | RESULT | RESULT | |

Every chunk size cost more, and more as the chunk shrank. Instructions per
request rose with the number of chunks: each awaited chunk is one more
admission, wake, poll, SQE and `sendmsg`.

Profiles of chunk 0 and chunk 64K, 10 s of cpu-clock at 199 Hz on the server
process (experiments `01a24c39-a686-71c3-7892-097cb706e575` and
`01a24c39-a714-7135-749f-6b1f85a14680`), counted per AES-seal sample. AES
sealing is the same work per byte in both:

| per AES-seal sample | chunk 0 | chunk 64K | tokio (earlier study) |
|---|---|---|---|
| kernel `tcp_sendmsg` copy | 0.74 | 0.64 | 0.22 |
| plaintext copy into slot | 0.76 | 0.93 | 0.51 (2 copies) |
| other kernel | 0.58 | 1.02 | |
| page zeroing in sendmsg | 0.53 | 0.49 | 0.42 |

Bounding the per-connection gap to tokio's size cut the kernel copy's cost by
14% and left it at about 3x tokio's. **Hypothesis 1 as stated is refuted** as
the main cause: the gap between sealing a connection's records and the kernel
copying them is not what makes the copy expensive. The plaintext copy into the
slot became more expensive per byte with chunking, when the slots it wrote
were the ones just released by the same connection. That is the opposite of
what hypothesis 2 predicts, and **hypothesis 2 is not supported**. It was not
tested in isolation.

### Experiment 2: submit sealed records within the task pass (H1')

The profile result left a different gap. With chunking, a task's SQE still
waits for every other ready task in the pass to run and seal before the one
`ring.flush()` submits them all. With 32 connections a worker, a pass can seal
megabytes before any kernel copy. tokio-rustls calls `writev` from inside each
task's poll. H1': the per-pass batch, not the per-connection gap, evicts the
sealed records from the 512 KiB L2 before the kernel copies them.

Experiment commit 89c000c9 adds `RINGLINE_EXP_FLUSH_SLOTS=N`. `poll_ready_tasks`
calls `ring.flush()` before polling the next task once tasks have taken N slots
from `alloc_raw_reserved` (TLS sealing) since the last such flush. It is unset
by default and not for merging. The arms come from bins-rl55b (ringline
89c000c9) and run 4-way interleaved.

Prediction (written first): chunk 64K with N = 4 below chunk 64K with N = 0 by
more than the floor; a smaller effect at chunk 0, where one task seals a whole
1 MiB, more than L2, before any copy.

| send_chunk | flush every | req/s | kcyc/req | kins/req | runs |
|---|---|---|---|---|---|
| 0 | off | RESULT | RESULT | RESULT | |
| 0 | 4 slots | RESULT | RESULT | RESULT | |
| 64 KiB | off | RESULT | RESULT | RESULT | |
| 64 KiB | 4 slots | RESULT | RESULT | RESULT | |

## Outcome

PENDING

## Lessons / open questions

PENDING

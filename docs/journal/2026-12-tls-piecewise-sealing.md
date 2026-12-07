# TLS large replies: sealing one send in pieces

- **Status:** open. Prototype built and verified on io_uring; measurement queued.
- **Span:** Dec 2026 · RINGLINE-56 · prototype 96742917 on edf6de24 (RINGLINE-55) ·
  SystemsLab contexts `01a24ef9-ce2f-701b-bc64-5aa913a211a9` (io_uring gate) and
  `01a23e97-0c6d-7088-8562-f507969fc5ec` (cachebench arms)

## Goal

RINGLINE-55 (`2026-12-tls-large-reply-copy-cost.md`) found that at large TLS
replies the kernel's send copy costs about 3x tokio-rustls' per byte, because
the records have left the cache by the time `tcp_sendmsg` copies them. Its
change, edf6de24, submits the ring inside a task pass once 64 KiB of records
are sealed. That caps sealing across tasks. One `send` of a 1 MiB reply still
seals all of its ~65 records (`encrypt_to_sends`) before any reaches the
kernel, and 1 MiB is twice the 512 KiB L2.

On the tokio side (bakeoff RESULTS.md, "The TLS gap: tokio's buffer limit"),
raising tokio-rustls' buffer limit from 64 KiB to 1 MiB so that tokio also
seals a whole reply before writing it raised tokio's cycles per request at
TLS 1 MiB by 7.5% (5001 to 5378 kcyc/req) and its kernel copy per AES sample
from 0.19 to 0.47. So the per-reply batch is worth about that much.

RINGLINE-55 already ruled out splitting the reply in the application
(`--send-chunk`): every awaited piece added instructions (+5.3% kins/req at
64 KiB pieces), and cycles rose. A fix must not add an await or a wake per
piece.

## Which design

Two candidates were given.

1. Seal a piece, push its SQE, `ring.flush()`, seal the next, all in the same
   call. This does not work as stated. A connection has at most one send in
   the kernel (`ConnSendState`, Domain Invariant 2), so piece 2 cannot be
   pushed until piece 1's CQE has been processed, and that happens in the
   next `drain_completions`, not inside the task's poll. Pieces 2..N would be
   sealed and queued behind piece 1 exactly as today: only the first 64 KiB
   would be copied while cached. Pushing piece 2 as its own SQE while piece 1
   is in flight breaks invariant 2 (a short send of piece 1 would put piece
   2's records ahead of piece 1's rest). Linking the SQEs does not help: a
   link chain cannot span two submits, and the flush between pieces is the
   point.
2. Seal the next piece when the previous piece's send completes. This keeps
   one send in flight, keeps record order equal to queue order, and adds no
   task wake: the completion handler seals. It needs the remaining plaintext
   held after the call returns. `send` and `send_backpressured` borrow the
   caller's bytes only for the call (and `mem::forget` of a
   `BackpressuredSend` ends the borrow without a drop), so the prototype
   copies the rest into a buffer it owns. That is one extra memcpy of the
   reply minus its first piece; whether the cache saving beats it is what
   the measurement answers.

The prototype implements 2.

## The prototype (96742917)

- A TLS send longer than two pieces (`tls_send_piece`, 64 KiB rounded down
  to whole records) seals its first piece in `DriverCtx::encrypt_tls_send`
  and keeps the rest as the connection's `UnsealedTail`
  (`ringline/src/handler.rs`): the copied plaintext, the send's slot
  reservation that no piece has used, and the awaited send's id.
- `Driver::submit_next_queued_inner` seals the next piece (`Driver::seal_tail`)
  when the queue is empty, which is when everything ahead of the tail has
  completed. The last piece takes up to two pieces' worth, carries the id
  and returns the unused slots.
- `drain_completions` submits the ring once the completions it has
  dispatched sealed `SUBMIT_AFTER_SEALED` (64 KiB) of records
  (`submit_sealed_mid_drain`), so each piece is copied by the kernel right
  after it is sealed, not after the next task pass.
- Ordering: anything else sealed on the connection is ordered against the
  tail. A later send (`DriverCtx::send_tls`) and the close_notify
  (`DriverCtx::close`, `Driver::queue_tls_close_notify`) seal the whole tail
  first. Receive-path output (a key_update, an alert) is sealed before the
  tail's next piece and queued ahead of it, which is its sealing order.
  Sealed output waiting for slots (`ConnSendState::sealed`) was sealed
  before the tail's next piece, so no piece is sealed while it waits;
  `try_finalize_close` places it and then resumes the tail.
- Slots: the whole send's ciphertext bound is reserved when it is made, as
  before, and held by the tail until its last piece, so no piece can run out
  of slots after rustls has spent sequence numbers. Pieces of whole records
  keep the record count within the bound.
- Teardown (`release_queued_sends`, all four call sites) returns the tail's
  slots and fails its send.
- Tail buffers are reused per worker thread (up to 64).
- Not covered: the `tls-buffered` engine (sealed whole, as before); the mio
  backend; a send made while sealed output waits for slots behind a tail
  (dropped with an error and the connection closed; admission is expected
  to make this unreachable).
- `RINGLINE_EXP_TLS_PIECE` (bytes; 0 seals whole) overrides the piece size.
  It is an experiment knob, not for merging.

Counters: `ringline/ring` `op=tls_piece_sealed` (pieces sealed from the
completion path) and `op=submit_mid_drain`.

## Prediction (written before any measurement)

Arms: cachebench, same method as RINGLINE-55 (4 workers, 128 connections,
90/10 GET/SET, TLS 1.3 AES-128-GCM on ring, memory tier). Control
bins built from edf6de24, treatment from the prototype, both with bakeoff
be41bca and otherwise identical binaries; 4 interleaved reps a side. Floors
from `cachebench/results/cells-seed4.tsv` (RINGLINE-55 quotes 1.1% kcyc/req
and 1.2% req/s at TLS 1 MiB).

- TLS 1 MiB: kcyc/req lower than the control by more than the floor,
  about 5-12%. Instructions per request up 1-4% (the extra memcpy, and about
  16 `sendmsg` and CQEs per reply instead of about 3). Refuted if kcyc/req is
  within the floor or higher.
- TLS 64 KiB: a 64 KiB reply is under two pieces and is sealed whole, so no
  change beyond the floor. This is the control cell for the mechanism; a
  move here means the change costs something outside piecewise sealing.
- TLS 4 KiB and 256 B: within the floor.

## What happened

### Verification

The io_uring gate (`experiments/tls-piecewise-seal-verify.toml`) passed at
b21b6a93, run `01a24f04-c567-717c-d314-a0b5498baa74`: fmt, clippy with
`-D warnings` on io_uring, `force-mio`, `tls-buffered` and the stub engine,
rustdoc, `cargo test -p ringline` on io_uring (Linux 6.12), and the lib TLS
tests with `tls-buffered`.

The unit tests are in `event_loop.rs` under "Piecewise TLS sealing". Each of
five mutations, applied in the same run, turned its test red:

| mutation | test that failed |
|---|---|
| seal the whole tail at the first completion | `piecewise_tls_send_seals_the_next_piece_on_completion` ("one completion seals one piece") |
| never seal from the completion path | same test, same assertion |
| a later send does not seal the tail first | `tls_send_behind_a_tail_follows_all_of_it` |
| the send id rides on the first piece | `piecewise_tls_send_seals_the_next_piece_on_completion` ("settles after its last piece") |
| teardown leaves the tail | `abort_releases_a_tls_tail` |

The first gate run (`01a24ef9-dfcf-71c1-a2d1-29a512464bcc`) failed one existing
integration test, `tests/tls_send_pool_held.rs`. It asserted that straight
after a 147,556-byte send the connection holds the 10 slots its ciphertext
fills. With piecewise sealing the tail keeps the rest of the 11-slot bound
reserved until its last piece, so it holds 11. That is the intended
behaviour, and the test now says so (72faa12b).

### Measurement

32 arms submitted on the pilot context (IDs in
`experiments/tls-piecewise-arms/submitted-rl56.txt`). They were queued
behind about 100 other arms when this entry was written.

## Outcome

(pending)

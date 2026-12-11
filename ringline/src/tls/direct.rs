//! Sealing TLS 1.3 records straight into memory the backend lends: the free
//! space of the TCP socket's send buffer, from Ringkern's ring2
//! (`sys_ring2_send_reserve`, `sys_ring2_send_commit`). The record layer and
//! the keys stay here; the backend lends at most two pieces of memory and
//! takes back a byte count.
//!
//! A send whose bytes do not fit the free space waits as a [`TlsPlain`]
//! entry at the head of its connection's send queue: its plaintext (guards
//! kept, copies owned) is sealed reservation by reservation as the buffer
//! drains, each reservation waiting for at least [`need`] free bytes.
//! Records are sealed only at the head of the queue, since rustls assigns
//! sequence numbers in seal order. TLS 1.3 only ([`eligible`]).

use std::io;

use super::TlsConn;
use super::unbuffered::{LentSeal, PlainCursor, QUEUED_RECORD_ROOM, seal_into_lent};

/// Memory the backend lent: up to two pieces, `ptr0` first, and the token
/// its commit names.
#[derive(Debug)]
pub(crate) struct Lent {
    pub(crate) ptr0: *mut u8,
    pub(crate) len0: usize,
    pub(crate) ptr1: *mut u8,
    pub(crate) len1: usize,
    pub(crate) token: u64,
}

/// A backend that lends a socket's send buffer.
pub(crate) trait Lender {
    /// Lend the free space if at least `min` bytes are free; `WouldBlock`
    /// otherwise, or while another operation holds the send side.
    fn reserve(&mut self, min: usize) -> io::Result<Lent>;
    /// Queue the first `n` bytes of reservation `token` and end it.
    fn commit(&mut self, token: u64, n: usize) -> io::Result<usize>;
}

/// One part of a [`TlsPlain`] send.
pub(crate) enum PlainPart {
    /// A guard part, kept until its bytes are sealed.
    Guard(crate::guard::GuardBox),
    /// Bytes copied from the caller.
    Owned(Vec<u8>),
}

impl PlainPart {
    pub(crate) fn as_bytes(&self) -> &[u8] {
        match self {
            PlainPart::Guard(g) => g.as_bytes(),
            PlainPart::Owned(v) => v,
        }
    }
}

/// A queued TLS send whose plaintext is not yet all sealed.
pub(crate) enum TlsPlain {
    /// Plaintext parts, and how far into them sealing has got.
    Data {
        parts: Vec<PlainPart>,
        part: usize,
        off: usize,
    },
    /// The close_notify, encoded when it reaches the head of the queue so
    /// that it follows every record sealed before it.
    CloseNotify,
}

impl TlsPlain {
    pub(crate) fn data(parts: Vec<PlainPart>) -> Self {
        TlsPlain::Data {
            parts,
            part: 0,
            off: 0,
        }
    }
}

/// What sealing a queued entry reached.
pub(crate) enum Step {
    /// Every byte is sealed and committed.
    Done,
    /// The buffer has less than this many bytes free: wait for that much.
    NeedRoom(usize),
    /// A record sealed after the committed bytes that did not fit them: it
    /// goes out next, ahead of the rest of the entry.
    Spill(Vec<u8>),
}

/// Whether `tls_conn` takes the direct path: the unbuffered engine, TLS 1.3,
/// handshake done, no close_notify sent. TLS 1.2 keeps the `Vec` path: a
/// renegotiation request makes rustls queue a warning alert on receive,
/// which would go out ahead of a partly sealed entry.
pub(crate) fn eligible(tls_conn: &TlsConn) -> bool {
    tls_conn.handshake_complete
        && !tls_conn.close_notify_sent
        && matches!(tls_conn.conn, super::TlsConnKind::Unbuffered(_))
        && tls_conn.conn.protocol_version() == Some(ringline_tls::ProtocolVersion::TLSv1_3)
}

/// The ciphertext of `len` plaintext bytes in records of the connection's
/// size.
pub(crate) fn ciphertext_len(tls_conn: &TlsConn, len: usize) -> usize {
    let frag = tls_conn.max_plaintext_per_record.max(1);
    let overhead = super::negotiated_record_overhead(&tls_conn.conn);
    len + len.div_ceil(frag) * overhead
}

/// The free bytes a queued entry with `rest` plaintext bytes left waits for:
/// half the send buffer (`capacity`), at least one full record and
/// [`QUEUED_RECORD_ROOM`], at most the ciphertext of the rest and
/// [`QUEUED_RECORD_ROOM`]. With `tls-direct-record-need`, one full record.
pub(crate) fn need(tls_conn: &TlsConn, rest: usize, capacity: usize) -> usize {
    let frag = tls_conn.max_plaintext_per_record.max(1);
    let one = ciphertext_len(tls_conn, frag) + QUEUED_RECORD_ROOM;
    let all = ciphertext_len(tls_conn, rest) + QUEUED_RECORD_ROOM;
    let want = if cfg!(feature = "tls-direct-record-need") {
        one
    } else {
        one.max(capacity / 2)
    };
    want.min(all)
}

/// Ends a reservation with a commit of 0 if sealing unwinds (a panic under
/// `TaskPanicPolicy::Contain`), so the socket is not left without room. The
/// records sealed before the panic are lost, and the connection's stream
/// with them.
struct Unwind<'l, L: Lender> {
    lender: &'l mut L,
    token: u64,
    armed: bool,
}

impl<L: Lender> Drop for Unwind<'_, L> {
    fn drop(&mut self) {
        if self.armed {
            let _ = self.lender.commit(self.token, 0);
        }
    }
}

/// Why sealing into the send buffer stopped with an error.
#[derive(Debug)]
pub(crate) enum SealError {
    /// The reserve failed (the socket can no longer send, or the ring could
    /// not open a reservation), so nothing was sealed in it, and every
    /// record sealed before was committed.
    Reserve(io::Error),
    /// The seal or the commit failed after the reserve: a record sealed in
    /// it may have spent its sequence number without being queued, so the
    /// connection must close.
    Sealed(io::Error),
}

/// One reservation of at least `min` bytes, sealed from `src` and committed
/// before returning. `None` when the buffer lacks `min` bytes. A sealed
/// record has spent a sequence number, so sealed bytes are always
/// committed.
fn seal_once<L: Lender>(
    tls_conn: &mut TlsConn,
    src: &mut PlainCursor<'_>,
    lender: &mut L,
    min: usize,
) -> Result<Option<LentSeal>, SealError> {
    let lent = match lender.reserve(min) {
        Ok(lent) => lent,
        Err(e) if e.kind() == io::ErrorKind::WouldBlock => return Ok(None),
        Err(e) => return Err(SealError::Reserve(e)),
    };
    let mut guard = Unwind {
        lender,
        token: lent.token,
        armed: true,
    };
    // SAFETY: the backend lent the two pieces for writing until the commit,
    // and nothing else writes or reads them meanwhile (ring2 refuses every
    // other enqueue on the socket while the reservation is open).
    let (p0, p1) = unsafe {
        (
            lend_slice(lent.ptr0, lent.len0),
            lend_slice(lent.ptr1, lent.len1),
        )
    };
    let (sealed, result) = seal_into_lent(tls_conn, src, p0, p1);
    guard.armed = false;
    let committed = guard.lender.commit(lent.token, sealed.committed);
    result.map_err(SealError::Sealed)?;
    committed.map_err(SealError::Sealed)?;
    Ok(Some(sealed))
}

/// # Safety
///
/// `ptr` is valid for writes of `len` bytes for the returned lifetime, and
/// nothing else accesses them meanwhile.
unsafe fn lend_slice<'a>(ptr: *mut u8, len: usize) -> &'a mut [u8] {
    if len == 0 {
        return &mut [];
    }
    unsafe { std::slice::from_raw_parts_mut(ptr, len) }
}

/// Seal a queued [`TlsPlain::Data`] entry, reservation by reservation, until
/// it is done, the buffer lacks [`need`] bytes, or a record spills.
/// `capacity` is the socket's send buffer size, 0 if unknown.
pub(crate) fn seal_queued<L: Lender>(
    tls_conn: &mut TlsConn,
    plain: &mut TlsPlain,
    lender: &mut L,
    capacity: usize,
) -> Result<Step, SealError> {
    let TlsPlain::Data { parts, part, off } = plain else {
        return Ok(Step::Done);
    };
    let views: Vec<&[u8]> = parts.iter().map(PlainPart::as_bytes).collect();
    let mut src = PlainCursor::new(&views, *part, *off);
    let step = loop {
        if src.done() {
            break Ok(Step::Done);
        }
        let need = need(tls_conn, src.remaining(), capacity);
        match seal_once(tls_conn, &mut src, lender, need) {
            Ok(None) => break Ok(Step::NeedRoom(need)),
            Ok(Some(LentSeal {
                spill: Some(spill), ..
            })) => break Ok(Step::Spill(spill)),
            // Room for `need` and nothing sealed cannot happen. If it does,
            // the `Writable` for `need` completes at once and the entry is
            // sealed again after one round trip.
            Ok(Some(LentSeal { committed: 0, .. })) => break Ok(Step::NeedRoom(need)),
            Ok(Some(_)) => {}
            Err(e) => break Err(e),
        }
    };
    *part = src.part;
    *off = src.off;
    step
}

/// The eager path of a `send(&[u8])` with nothing queued: one reservation of
/// at least one record's worth (or all of `data`'s), sealed as far as it
/// goes. Returns the plaintext bytes consumed, 0 when the buffer lacked the
/// minimum, and a spilled record that goes out before anything sealed after
/// it.
pub(crate) fn seal_eager<L: Lender>(
    tls_conn: &mut TlsConn,
    data: &[u8],
    lender: &mut L,
) -> Result<(usize, Option<Vec<u8>>), SealError> {
    if data.is_empty() {
        return Ok((0, None));
    }
    let frag = tls_conn.max_plaintext_per_record.max(1);
    let min = ciphertext_len(tls_conn, data.len().min(frag)) + QUEUED_RECORD_ROOM;
    let views = [data];
    let mut src = PlainCursor::new(&views, 0, 0);
    match seal_once(tls_conn, &mut src, lender, min)? {
        None => Ok((0, None)),
        Some(sealed) => {
            let consumed = if src.done() { data.len() } else { src.off };
            Ok((consumed, sealed.spill))
        }
    }
}

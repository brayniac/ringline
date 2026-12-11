//! The send-buffer lender `MioBackend` offers the direct TLS path in the
//! library's unit tests (`tls_direct_host`: `tls-direct-seal` where the
//! portable driver runs on mio). On Hermit, `RingkernBackend` lends the
//! socket's send buffer through ring2; here a test chooses what each reserve
//! returns ([`Reserve`]), every commit is recorded ([`Commit`]) and its bytes
//! are written to the socket, so the peer reads the records in the order the
//! driver committed them. A test can also hold every `Writable` the driver
//! submits until it calls `MioBackend::release_writables`, as a ring2 POLL
//! completes only when the room is there, and read the timeout of each
//! backend wait.

use std::collections::VecDeque;
use std::io;
use std::os::fd::RawFd;
use std::time::{Duration, Instant};

/// What one reserve returns.
#[derive(Clone, Copy, Debug)]
pub(crate) enum Reserve {
    /// Lend two pieces of these lengths (the second may be 0), if together
    /// they meet the reserve's minimum; `WouldBlock` otherwise, as ring2
    /// refuses a reserve with less free.
    Lend(usize, usize),
    /// Fail with this errno, as a socket that can no longer send does.
    Fail(i32),
}

/// One commit: the pieces its reservation lent and the bytes it queued.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Commit {
    pub(crate) len0: usize,
    pub(crate) len1: usize,
    pub(crate) n: usize,
}

/// The open reservation: its token, socket and the memory it lent.
struct Open {
    token: u64,
    raw: RawFd,
    piece0: Box<[u8]>,
    piece1: Box<[u8]>,
}

/// The lender. It does not model a full send buffer: a reserve lends what
/// the script or `default_room` says, whatever the socket has free, and a
/// commit waits up to 5 s for the socket to take its bytes. A test whose
/// TLS send is larger than the loopback buffers must read the client
/// before the send, or script the room.
pub(crate) struct TestLender {
    /// What the next reserves return, in order.
    pub(crate) script: VecDeque<Reserve>,
    /// With `script` empty, a reserve lends one piece of this many bytes, or
    /// of its minimum if that is larger.
    pub(crate) default_room: usize,
    /// What `send_capacity` reports (0: unknown, as when `SO_SNDBUF` cannot
    /// be read).
    pub(crate) capacity: usize,
    /// The minimum of every reserve, in order, whatever it returned.
    pub(crate) reserves: Vec<usize>,
    /// Every commit, in order.
    pub(crate) commits: Vec<Commit>,
    /// Keep each `Writable` submitted on a stream in `held` instead of
    /// running it.
    pub(crate) hold_writables: bool,
    /// Held `Writable`s: user data, minimum and the descriptor's slot.
    pub(crate) held: Vec<(u64, u32, u32)>,
    /// The timeout of every `wait`, in order. Mio's readiness events can
    /// end a wait early, so a test reads the timeout the driver asked for.
    pub(crate) waits: Vec<Option<Duration>>,
    open: Option<Open>,
    next_token: u64,
}

impl Default for TestLender {
    fn default() -> Self {
        Self {
            script: VecDeque::new(),
            default_room: 256 * 1024,
            capacity: 0,
            reserves: Vec::new(),
            commits: Vec::new(),
            hold_writables: false,
            held: Vec::new(),
            waits: Vec::new(),
            open: None,
            next_token: 1,
        }
    }
}

impl TestLender {
    /// Lend room on socket `raw` for a reserve of at least `min` bytes.
    pub(crate) fn reserve(
        &mut self,
        raw: RawFd,
        min: usize,
    ) -> io::Result<crate::tls::direct::Lent> {
        assert!(
            self.open.is_none(),
            "a reserve while a reservation is open (the driver holds the send side)"
        );
        self.reserves.push(min);
        let (len0, len1) = match self.script.pop_front() {
            Some(Reserve::Fail(errno)) => return Err(io::Error::from_raw_os_error(errno)),
            Some(Reserve::Lend(len0, len1)) => (len0, len1),
            None => (self.default_room.max(min), 0),
        };
        if len0 + len1 < min {
            return Err(io::Error::from(io::ErrorKind::WouldBlock));
        }
        let token = self.next_token;
        self.next_token += 1;
        let mut open = Open {
            token,
            raw,
            piece0: vec![0xAA; len0].into_boxed_slice(),
            piece1: vec![0xBB; len1].into_boxed_slice(),
        };
        let lent = crate::tls::direct::Lent {
            ptr0: open.piece0.as_mut_ptr(),
            len0,
            ptr1: open.piece1.as_mut_ptr(),
            len1,
            token,
        };
        self.open = Some(open);
        Ok(lent)
    }

    /// Queue the first `n` bytes of reservation `token`: record the commit
    /// and write the bytes to the socket, piece 0 first.
    pub(crate) fn commit(&mut self, token: u64, n: usize) -> io::Result<usize> {
        let open = self.open.take().expect("a commit with no reservation open");
        assert_eq!(open.token, token, "a commit names another reservation");
        let (len0, len1) = (open.piece0.len(), open.piece1.len());
        assert!(
            n <= len0 + len1,
            "a commit of {n} past the {} lent",
            len0 + len1
        );
        self.commits.push(Commit { len0, len1, n });
        let first = n.min(len0);
        write_all(open.raw, &open.piece0[..first])?;
        write_all(open.raw, &open.piece1[..n - first])?;
        Ok(n)
    }
}

/// Write all of `bytes` to the non-blocking socket `raw`, waiting for room
/// for up to 5 s: the peer must be reading. A socket error (the peer reset
/// the connection) fails the commit.
fn write_all(raw: RawFd, mut bytes: &[u8]) -> io::Result<()> {
    let deadline = Instant::now() + Duration::from_secs(5);
    while !bytes.is_empty() {
        // SAFETY: `bytes` is valid for reads of its length for the call.
        let n = unsafe { libc::write(raw, bytes.as_ptr().cast(), bytes.len()) };
        if n > 0 {
            bytes = &bytes[n as usize..];
            continue;
        }
        let e = io::Error::last_os_error();
        if n == 0
            || !matches!(
                e.kind(),
                io::ErrorKind::WouldBlock | io::ErrorKind::Interrupted
            )
        {
            return Err(e);
        }
        assert!(
            Instant::now() < deadline,
            "the socket took no committed bytes for 5 s"
        );
        std::thread::sleep(Duration::from_millis(1));
    }
    Ok(())
}

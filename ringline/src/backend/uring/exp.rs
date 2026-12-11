//! RINGLINE-76 experiment switches, read once from the environment. Not for
//! merging: with none of the variables set, nothing here changes behaviour.
//!
//! - `RINGLINE_EXP_SEND_ASYNC=1`: a send SQE carrying at least
//!   `RINGLINE_EXP_SEND_ASYNC_MIN` bytes (default 65536) gets `IOSQE_ASYNC`.
//!   A thread prints the send SQEs and bytes seen and flagged once a second.
//! - `RINGLINE_EXP_IOWQ_CPUS=a,b,..`: register that io-wq affinity on every
//!   ring (`IORING_REGISTER_IOWQ_AFF`).
//! - `RINGLINE_EXP_SQPOLL=1`, `RINGLINE_EXP_SQPOLL_CPUS=a,b,..`: read by
//!   `worker.rs` at launch ([`sqpoll`]).
#![allow(dead_code)]

use std::sync::OnceLock;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};

pub(crate) struct Exp {
    /// Smallest send that gets `IOSQE_ASYNC`; `None` when off.
    pub(crate) send_async_min: Option<u64>,
    pub(crate) iowq_cpus: Option<Vec<usize>>,
}

fn cpus(var: &str) -> Option<Vec<usize>> {
    let v = std::env::var(var).ok()?;
    let v = v.trim();
    if v.is_empty() {
        return None;
    }
    Some(
        v.split(',')
            .map(|c| {
                c.trim()
                    .parse()
                    .unwrap_or_else(|_| panic!("{var}: bad CPU {c:?}"))
            })
            .collect(),
    )
}

pub(crate) fn get() -> &'static Exp {
    static EXP: OnceLock<Exp> = OnceLock::new();
    EXP.get_or_init(|| {
        let on = std::env::var("RINGLINE_EXP_SEND_ASYNC").is_ok_and(|v| v == "1");
        let min = std::env::var("RINGLINE_EXP_SEND_ASYNC_MIN")
            .ok()
            .and_then(|v| v.parse().ok())
            .unwrap_or(65536);
        let exp = Exp {
            send_async_min: on.then_some(min),
            iowq_cpus: cpus("RINGLINE_EXP_IOWQ_CPUS"),
        };
        eprintln!(
            "exp_config send_async_min={} iowq_cpus={:?}",
            exp.send_async_min
                .map_or("off".to_string(), |m| m.to_string()),
            exp.iowq_cpus
        );
        if exp.send_async_min.is_some() {
            std::thread::Builder::new()
                .name("exp-report".into())
                .spawn(report)
                .expect("spawn exp-report");
        }
        exp
    })
}

/// `(sqpoll, cpus)` from `RINGLINE_EXP_SQPOLL` and `RINGLINE_EXP_SQPOLL_CPUS`.
pub(crate) fn sqpoll() -> (bool, Option<Vec<u32>>) {
    let on = std::env::var("RINGLINE_EXP_SQPOLL").is_ok_and(|v| v == "1");
    let list = cpus("RINGLINE_EXP_SQPOLL_CPUS").map(|v| v.into_iter().map(|c| c as u32).collect());
    (on, list)
}

pub(crate) static SEND_SQES: AtomicU64 = AtomicU64::new(0);
pub(crate) static SEND_BYTES: AtomicU64 = AtomicU64::new(0);
pub(crate) static FLAGGED_SQES: AtomicU64 = AtomicU64::new(0);
pub(crate) static FLAGGED_BYTES: AtomicU64 = AtomicU64::new(0);

/// Whether a send of `bytes` gets `IOSQE_ASYNC`, counting it when the switch
/// is on.
#[inline]
pub(crate) fn flag_send(min: u64, bytes: u64) -> bool {
    SEND_SQES.fetch_add(1, Relaxed);
    SEND_BYTES.fetch_add(bytes, Relaxed);
    if bytes >= min {
        FLAGGED_SQES.fetch_add(1, Relaxed);
        FLAGGED_BYTES.fetch_add(bytes, Relaxed);
        true
    } else {
        false
    }
}

fn report() {
    loop {
        std::thread::sleep(std::time::Duration::from_secs(1));
        let ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_millis());
        eprintln!(
            "exp_send_async ms={ms} send_sqes={} send_bytes={} flagged_sqes={} flagged_bytes={}",
            SEND_SQES.load(Relaxed),
            SEND_BYTES.load(Relaxed),
            FLAGGED_SQES.load(Relaxed),
            FLAGGED_BYTES.load(Relaxed)
        );
    }
}

/// The bytes a send SQE's `msghdr` names.
///
/// # Safety
/// `msg` must point to a valid `msghdr` whose iovec array is valid, which
/// Domain Invariant 1 already requires of every pushed send.
pub(crate) unsafe fn msg_bytes(msg: *const libc::msghdr) -> u64 {
    // SAFETY: the caller's contract.
    unsafe {
        let m = &*msg;
        if m.msg_iov.is_null() {
            return 0;
        }
        #[allow(clippy::unnecessary_cast)]
        let len = m.msg_iovlen as usize;
        std::slice::from_raw_parts(m.msg_iov, len)
            .iter()
            .map(|v| v.iov_len as u64)
            .sum()
    }
}

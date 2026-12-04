//! cachebench on tokio-multiring: tokio's multi-thread scheduler with one
//! io_uring per worker in place of epoll, workers pinned through a `Plan`.
//!
//! - Accepts, receives and sends are the crate's own operations on the
//!   worker's ring, with owned buffers.
//! - One registered `BufferPool` of `--chunk`-sized buffers serves the disk:
//!   each RAM segment is a run of contiguous pool buffers, flushed buffer by
//!   buffer with `write_fixed_at`, or `write_polled_at` on the polled disk
//!   rings with `--polled`. A disk GET reads into as many pool buffers as the
//!   item spans, all at once, and with `--zero-copy` sends the value from
//!   them with `send_zc_vectored`, between copied sends of the RESP header
//!   and trailer (three sends where ringline makes one); nothing is written
//!   into the read buffers.
//! - TLS is `cachebench_core::tls::Session` (rustls's buffered
//!   `ServerConnection`, shared with the tokio-uring arm) over those
//!   operations: ciphertext is received into a pool buffer and decrypted
//!   into the input; replies are encrypted into a vector that is sent.

use std::io;
use std::net::TcpListener as StdListener;
use std::os::fd::OwnedFd;
use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use cachebench_core::args::Args;
use cachebench_core::resp::{Step, step};
use cachebench_core::store::{Finish, bulk_header};
use cachebench_core::tls::Session;
use cachebench_core::{DiskRead, Store};
use clap::Parser;
use futures_util::future::join_all;
use parking_lot::Mutex;
use tokio_multiring::{BufferPool, Config, DiskConfig, Domain, FixedBuf, MultiRing, Plan, Segment};

/// Bytes a receive asks for.
const RECV: usize = 64 * 1024;

struct Shared {
    store: Store,
    ring: MultiRing,
    disk: Option<Arc<OwnedFd>>,
    /// Receive buffers. Not registered: a receive does not need it.
    net: BufferPool,
    /// The registered pool: segment buffers (taken for good at start) and
    /// disk read buffers.
    pool: BufferPool,
    /// The pool buffers of each RAM segment, by store buffer index, in
    /// address order. Out of the vector while its flush runs.
    segments: Vec<Mutex<Vec<FixedBuf>>>,
    chunk: usize,
    polled: bool,
    tls: Option<Arc<rustls::ServerConfig>>,
    zero_copy: bool,
}

fn main() -> io::Result<()> {
    let args = Args::parse();
    let cfg = args.store_config();
    assert!(
        cfg.segment_size % args.chunk == 0,
        "--segment-size must be a multiple of --chunk"
    );
    let disk = args.open_disk()?.map(|f| Arc::new(OwnedFd::from(f)));
    let tls = args
        .tls()
        .map(|(c, k)| cachebench_core::tls::server_config(c, k))
        .transpose()?;

    // Segments and read buffers from one registered pool on ordinary pages,
    // so zero-copy sends can name the registration.
    let per_segment = cfg.segment_size / args.chunk;
    let pool = BufferPool::without_huge_pages(
        args.chunk,
        cfg.buffers * per_segment + (args.read_ram / args.chunk).max(1),
    )?;
    let mut taken = pool
        .try_acquire_many(cfg.buffers * per_segment)
        .expect("the pool was sized for the segments");
    taken.sort_by_key(|b| b[..].as_ptr() as usize);
    let mut pointers = Vec::with_capacity(cfg.buffers);
    let mut segments = Vec::with_capacity(cfg.buffers);
    let mut taken = taken.into_iter();
    for _ in 0..cfg.buffers {
        let run: Vec<FixedBuf> = taken.by_ref().take(per_segment).collect();
        let base = run[0][..].as_ptr() as usize;
        for (i, buf) in run.iter().enumerate() {
            assert_eq!(
                buf[..].as_ptr() as usize,
                base + i * args.chunk,
                "pool buffers are not contiguous"
            );
        }
        pointers.push(base as *mut u8);
        segments.push(Mutex::new(run));
    }
    let store = Store::new(cfg.clone(), pointers);

    // Pin the workers. With polled rings, the plan sets one CPU per cache
    // domain aside for the kernel thread that drives them.
    // Workers on the first --workers CPUs this process may use; with polled
    // rings the next CPU goes to the kernel thread that drives them, which
    // spins and so costs a core of its own.
    let cpus = allowed_cpus()?;
    assert!(
        cpus.len() > args.workers || !args.polled,
        "--polled needs a CPU beyond the workers"
    );
    let plan = Plan::new(vec![Domain {
        workers: cpus[..args.workers].to_vec(),
        sq_thread: args.polled.then(|| cpus[args.workers]),
    }])?;
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_time();
    let ring = MultiRing::install(
        &mut builder,
        Config {
            sq_entries: 1024,
            buffers: Some(pool.clone()),
            disk: args.polled.then(|| DiskConfig {
                sq_entries: 1024,
                sq_thread_idle: Duration::from_millis(100),
                plan: plan.clone(),
            }),
        },
    );
    let runtime = if args.pin || args.polled {
        plan.build(&mut builder)?
    } else {
        builder.worker_threads(args.workers).build()?
    };
    let shared = Arc::new(Shared {
        store,
        ring,
        disk,
        net: BufferPool::without_huge_pages(RECV, 2048)?,
        pool,
        segments,
        chunk: args.chunk,
        polled: args.polled,
        tls,
        zero_copy: args.zero_copy,
    });
    eprintln!(
        "{} plan_workers={}",
        args.describe("multiring"),
        plan.worker_count()
    );

    runtime.block_on(async move {
        if shared.disk.is_some() {
            tokio::spawn(flusher(shared.clone()));
        }
        let listener = Arc::new(OwnedFd::from(StdListener::bind(args.listen)?));
        loop {
            let fd = Arc::new(shared.ring.accept(listener.clone()).await?);
            socket2::SockRef::from(&*fd).set_tcp_nodelay(true)?;
            let shared = shared.clone();
            tokio::spawn(async move {
                if let Err(e) = serve(fd, shared).await
                    && e.kind() != io::ErrorKind::UnexpectedEof
                    && e.kind() != io::ErrorKind::ConnectionReset
                    && e.kind() != io::ErrorKind::BrokenPipe
                {
                    eprintln!("connection: {e}");
                }
            });
        }
    })
}

/// The CPUs this process may run on.
fn allowed_cpus() -> io::Result<Vec<u32>> {
    // SAFETY: a zeroed cpu_set_t is valid, and the call fills it.
    let mut set: libc::cpu_set_t = unsafe { std::mem::zeroed() };
    if unsafe { libc::sched_getaffinity(0, std::mem::size_of_val(&set), &mut set) } != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok((0..libc::CPU_SETSIZE as u32)
        // SAFETY: in range for the set.
        .filter(|&cpu| unsafe { libc::CPU_ISSET(cpu as usize, &set) })
        .collect())
}

/// One connection's socket, with or without TLS on it.
struct Conn {
    fd: Arc<OwnedFd>,
    shared: Arc<Shared>,
    tls: Option<Session>,
}

impl Conn {
    /// Receives more and appends the plaintext to `input`. `Ok(false)` at
    /// the end of the stream.
    async fn fill(&mut self, input: &mut Vec<u8>) -> io::Result<bool> {
        loop {
            let buf = self.shared.net.acquire().await;
            let (result, buf) = self.shared.ring.recv(self.fd.clone(), buf, RECV).await;
            let n = result?;
            if n == 0 {
                return Ok(false);
            }
            let Some(tls) = &mut self.tls else {
                input.extend_from_slice(&buf[..n]);
                return Ok(true);
            };
            let before = input.len();
            let received = tls.receive(&buf[..n], input);
            drop(buf);
            // Handshake replies, alerts.
            let mut ciphertext = Vec::new();
            tls.outgoing(&mut ciphertext)?;
            self.send_raw(ciphertext).await?;
            received?;
            if input.len() > before {
                return Ok(true);
            }
        }
    }

    /// Sends `data`, encrypting it first on a TLS connection.
    async fn send(&mut self, data: Vec<u8>) -> io::Result<()> {
        match &mut self.tls {
            None => self.send_raw(data).await,
            Some(tls) => {
                let mut ciphertext = Vec::with_capacity(data.len() + 64);
                tls.encrypt(&data, &mut ciphertext)?;
                self.send_raw(ciphertext).await
            }
        }
    }

    async fn send_raw(&self, data: Vec<u8>) -> io::Result<()> {
        if data.is_empty() {
            return Ok(());
        }
        self.shared
            .ring
            .send_bytes(self.fd.clone(), Bytes::from(data))
            .await?;
        Ok(())
    }
}

async fn serve(fd: Arc<OwnedFd>, shared: Arc<Shared>) -> io::Result<()> {
    let tls = shared.tls.clone().map(Session::new).transpose()?;
    let mut conn = Conn {
        fd,
        shared: shared.clone(),
        tls,
    };
    let mut input: Vec<u8> = Vec::with_capacity(RECV);
    let mut start = 0;
    let mut out: Vec<u8> = Vec::new();
    loop {
        loop {
            match step(&shared.store, &input[start..], &mut out) {
                Step::NeedMore => break,
                Step::Done(used) => start += used,
                Step::Busy(_) => tokio::time::sleep(Duration::from_micros(100)).await,
                Step::Close => {
                    conn.send(std::mem::take(&mut out)).await?;
                    return Ok(());
                }
                Step::Disk(used, read) => {
                    start += used;
                    disk_get(&mut conn, &shared, read, &mut out).await?;
                }
            }
        }
        if !out.is_empty() {
            conn.send(std::mem::take(&mut out)).await?;
        }
        if start > 0 {
            input.drain(..start);
            start = 0;
        }
        if !conn.fill(&mut input).await? {
            return Ok(());
        }
    }
}

/// Reads `len` bytes at `offset` into pool buffers, one per chunk, all
/// submitted at once. Returns the buffers and the bytes read.
async fn read_chunks(
    shared: &Shared,
    fd: &Arc<OwnedFd>,
    offset: u64,
    len: usize,
) -> (Vec<FixedBuf>, usize) {
    let count = len.div_ceil(shared.chunk);
    let bufs = shared.pool.acquire_many(count).await;
    let reads = bufs.into_iter().enumerate().map(|(i, mut buf)| {
        buf.clear();
        let at = offset + (i * shared.chunk) as u64;
        let limit = shared.chunk.min(len - i * shared.chunk);
        if shared.polled {
            futures_util::future::Either::Left(shared.ring.read_polled_at(
                fd.clone(),
                buf,
                at,
                limit,
            ))
        } else {
            futures_util::future::Either::Right(shared.ring.read_fixed_at(
                fd.clone(),
                buf,
                at,
                limit,
            ))
        }
    });
    let mut filled = 0;
    let mut short = false;
    let mut bufs = Vec::with_capacity(count);
    for (result, buf) in join_all(reads).await {
        if let Err(e) = &result {
            static LOGGED: std::sync::Once = std::sync::Once::new();
            LOGGED.call_once(|| eprintln!("disk read: {e}"));
        }
        match result {
            // Bytes after a short read are not contiguous with what precedes.
            Ok(n) if !short => {
                filled += n;
                short = n < shared.chunk;
            }
            _ => short = true,
        }
        bufs.push(buf);
    }
    (bufs, filled)
}

/// The pieces of `range` (in the concatenation of `bufs`) as segments.
fn segments_of(chunk: usize, range: std::ops::Range<usize>) -> Vec<Segment> {
    let mut segments = Vec::new();
    let mut at = range.start;
    while at < range.end {
        let buf = at / chunk;
        let start = at % chunk;
        let len = (chunk - start).min(range.end - at);
        segments.push(Segment { buf, start, len });
        at += len;
    }
    segments
}

async fn disk_get(
    conn: &mut Conn,
    shared: &Shared,
    mut read: DiskRead,
    out: &mut Vec<u8>,
) -> io::Result<()> {
    let fd = shared.disk.clone().expect("disk tier");
    loop {
        let (bufs, filled) = read_chunks(shared, &fd, read.offset, read.len).await;
        match shared.store.finish_disk_parts(&read, &bufs[0], filled) {
            Finish::Value(range) if shared.zero_copy && conn.tls.is_none() => {
                // Three sends: earlier replies and the header, copied; the
                // value from the read buffers as they are; the trailer, with
                // any replies that follow, when the serve loop next sends.
                // send_zc_vectored takes only owned pool buffers, so it
                // cannot carry the header or trailer bytes itself.
                bulk_header(range.len(), out);
                conn.send(std::mem::take(out)).await?;
                let segments = segments_of(shared.chunk, range);
                let (sent, _reclaim) = shared
                    .ring
                    .send_zc_vectored(conn.fd.clone(), bufs, &segments)
                    .await;
                sent?;
                out.extend_from_slice(b"\r\n");
                return Ok(());
            }
            Finish::Value(range) => {
                bulk_header(range.len(), out);
                for segment in segments_of(shared.chunk, range) {
                    out.extend_from_slice(
                        &bufs[segment.buf][segment.start..segment.start + segment.len],
                    );
                }
                out.extend_from_slice(b"\r\n");
                return Ok(());
            }
            Finish::Miss => {
                out.extend_from_slice(b"$-1\r\n");
                return Ok(());
            }
            Finish::Retry(next) => read = next,
        }
    }
}

/// Writes sealed segments to the device as they become available, one
/// write per pool buffer, all submitted at once.
async fn flusher(shared: Arc<Shared>) {
    let fd = shared.disk.clone().expect("disk tier");
    loop {
        let Some(flush) = shared.store.take_flush() else {
            tokio::time::sleep(Duration::from_millis(1)).await;
            continue;
        };
        let bufs = std::mem::take(&mut *shared.segments[flush.buffer()].lock());
        let count = flush.len.div_ceil(shared.chunk);
        let writes = bufs.into_iter().enumerate().map(|(i, mut buf)| {
            let len = shared.chunk.min(flush.len.saturating_sub(i * shared.chunk));
            buf.clear();
            buf.grow(len);
            let at = flush.offset + (i * shared.chunk) as u64;
            let write = i < count;
            let fd = fd.clone();
            let shared = &shared;
            async move {
                if !write {
                    return (Ok(0), buf);
                }
                if shared.polled {
                    shared.ring.write_polled_at(fd, buf, at).await
                } else {
                    shared.ring.write_fixed_at(fd, buf, at).await
                }
            }
        });
        let mut back = Vec::new();
        for (result, buf) in join_all(writes).await {
            if let Err(e) = result {
                eprintln!("flush: {e}");
            }
            back.push(buf);
        }
        *shared.segments[flush.buffer()].lock() = back;
        shared.store.flush_done(flush);
    }
}

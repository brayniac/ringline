//! cachebench on stock tokio: one task per connection, sockets through
//! epoll, disk reads and segment writes through `spawn_blocking` with
//! `O_DIRECT`, TLS through tokio-rustls.
//!
//! Two scheduler shapes share the connection loop:
//!
//! - [`run_multi_thread`] (`cachebench-tokio`): tokio's default
//!   work-stealing runtime with `--workers` threads and one listener, the
//!   way a default tokio service is written. Its threads are not pinned.
//! - [`run_per_core`] (`cachebench-tokio-pc`): one `current_thread` runtime
//!   per worker, each pinned and with its own `SO_REUSEPORT` listener, the
//!   closest tokio gets to ringline's thread-per-core shape.

use std::fs::File;
use std::io;
use std::os::unix::fs::FileExt;
use std::sync::Arc;
use std::time::Duration;

use cachebench_core::args::Args;
use cachebench_core::buf::{AlignedBuf, BufPool};
use cachebench_core::resp::{Step, step};
use cachebench_core::store::{Finish, alloc_segments, bulk_header};
use cachebench_core::{DiskRead, Store};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio_rustls::TlsAcceptor;

pub struct Shared {
    store: Store,
    disk: Option<Arc<File>>,
    bufs: BufPool,
}

/// The store, the disk tier and the TLS acceptor for `args`.
fn setup(args: &Args) -> io::Result<(Arc<Shared>, Option<TlsAcceptor>)> {
    let cfg = args.store_config();
    let disk = args.open_disk()?.map(Arc::new);
    let store = Store::new(cfg.clone(), alloc_segments(cfg.segment_size, cfg.buffers));
    let shared = Arc::new(Shared {
        store,
        disk,
        bufs: BufPool::default(),
    });
    let tls = args
        .tls()
        .map(|(cert, key)| cachebench_core::tls::server_config(cert, key))
        .transpose()?
        .map(TlsAcceptor::from);
    Ok((shared, tls))
}

/// `cachebench-tokio`: tokio's multi-thread runtime.
pub fn run_multi_thread(args: Args) -> io::Result<()> {
    let (shared, tls) = setup(&args)?;
    eprintln!("{}", args.describe("tokio"));
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(args.workers)
        .enable_all()
        .build()?
        .block_on(async move {
            if shared.disk.is_some() {
                tokio::spawn(flusher(shared.clone()));
            }
            let listener = TcpListener::bind(args.listen).await?;
            accept_loop(listener, shared, tls).await
        })
}

/// `cachebench-tokio-pc`: a `current_thread` runtime per worker.
pub fn run_per_core(args: Args) -> io::Result<()> {
    let (shared, tls) = setup(&args)?;
    eprintln!("{}", args.describe("tokio-pc"));
    let cpus = crate::cpu::allowed_cpus();
    // Bound before the threads start, so a bind failure ends the process
    // and the port is listening on every worker once this returns.
    let listeners = (0..args.workers)
        .map(|_| crate::cpu::reuseport_listener(args.listen))
        .collect::<io::Result<Vec<_>>>()?;
    let mut threads = Vec::with_capacity(args.workers);
    for (worker, listener) in listeners.into_iter().enumerate() {
        let shared = shared.clone();
        let tls = tls.clone();
        let cpu = args
            .pin
            .then(|| crate::cpu::worker_cpu(&cpus, worker))
            .flatten();
        threads.push(
            std::thread::Builder::new()
                .name(format!("worker-{worker}"))
                .spawn(move || -> io::Result<()> {
                    if let Some(cpu) = cpu {
                        crate::cpu::pin_current_thread(cpu)?;
                    }
                    tokio::runtime::Builder::new_current_thread()
                        .enable_all()
                        .build()?
                        .block_on(async move {
                            if worker == 0 && shared.disk.is_some() {
                                tokio::spawn(flusher(shared.clone()));
                            }
                            listener.set_nonblocking(true)?;
                            let listener = TcpListener::from_std(listener)?;
                            accept_loop(listener, shared, tls).await
                        })
                })?,
        );
    }
    for thread in threads {
        thread.join().expect("worker panicked")?;
    }
    Ok(())
}

async fn accept_loop(
    listener: TcpListener,
    shared: Arc<Shared>,
    tls: Option<TlsAcceptor>,
) -> io::Result<()> {
    loop {
        let (socket, _) = listener.accept().await?;
        socket.set_nodelay(true)?;
        tokio::spawn(connection(socket, shared.clone(), tls.clone()));
    }
}

async fn connection(socket: TcpStream, shared: Arc<Shared>, tls: Option<TlsAcceptor>) {
    let result = match tls {
        Some(acceptor) => match acceptor.accept(socket).await {
            Ok(stream) => serve(stream, shared).await,
            Err(e) => Err(e),
        },
        None => serve(socket, shared).await,
    };
    if let Err(e) = result
        && e.kind() != io::ErrorKind::UnexpectedEof
        && e.kind() != io::ErrorKind::ConnectionReset
        && e.kind() != io::ErrorKind::BrokenPipe
    {
        eprintln!("connection: {e}");
    }
}

async fn serve<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    shared: Arc<Shared>,
) -> io::Result<()> {
    let mut input: Vec<u8> = Vec::with_capacity(64 * 1024);
    let mut start = 0;
    let mut out: Vec<u8> = Vec::with_capacity(64 * 1024);
    loop {
        // Handle every complete command received.
        loop {
            match step(&shared.store, &input[start..], &mut out) {
                Step::NeedMore => break,
                Step::Done(used) => start += used,
                Step::Busy(_) => tokio::time::sleep(Duration::from_micros(100)).await,
                Step::Close => {
                    stream.write_all(&out).await?;
                    stream.flush().await?;
                    return Ok(());
                }
                Step::Disk(used, read) => {
                    start += used;
                    disk_get(&shared, read, &mut stream, &mut out).await?;
                }
            }
        }
        if !out.is_empty() {
            stream.write_all(&out).await?;
            out.clear();
        }
        // tokio-rustls's `poll_write` can accept plaintext and leave its
        // ciphertext in the session when the socket is full; without a flush
        // the rest of the reply waits for the next receive, which the client
        // will not send until it has the reply. A no-op on a plain socket.
        stream.flush().await?;
        // Keep what is left of a partial command at the front.
        if start > 0 {
            input.drain(..start);
            start = 0;
        }
        if input.capacity() - input.len() < 16 * 1024 {
            input.reserve(input.capacity().max(64 * 1024));
        }
        if stream.read_buf(&mut input).await? == 0 {
            return Ok(());
        }
    }
}

/// Reads the item, then writes the reply: the pending output and the bulk
/// header, then the value straight from the read buffer.
async fn disk_get<S: AsyncWrite + Unpin>(
    shared: &Arc<Shared>,
    mut read: DiskRead,
    stream: &mut S,
    out: &mut Vec<u8>,
) -> io::Result<()> {
    let file = shared.disk.clone().expect("disk tier");
    loop {
        let mut buf = shared.bufs.take(read.len);
        let (offset, len) = (read.offset, read.len);
        let file = file.clone();
        let (result, buf) = tokio::task::spawn_blocking(move || {
            let result = pread(&file, &mut buf, offset, len);
            (result, buf)
        })
        .await
        .expect("blocking read");
        let filled = match result {
            Ok(n) => &buf[..n.min(buf.len())],
            Err(_) => &buf[..0],
        };
        match shared.store.finish_disk(&read, filled) {
            Finish::Value(range) => {
                bulk_header(range.len(), out);
                stream.write_all(out).await?;
                out.clear();
                stream.write_all(&buf[range]).await?;
                out.extend_from_slice(b"\r\n");
                shared.bufs.give(buf);
                return Ok(());
            }
            Finish::Miss => {
                out.extend_from_slice(b"$-1\r\n");
                shared.bufs.give(buf);
                return Ok(());
            }
            Finish::Retry(next) => {
                shared.bufs.give(buf);
                read = next;
            }
        }
    }
}

fn pread(file: &File, buf: &mut AlignedBuf, offset: u64, len: usize) -> io::Result<usize> {
    let n = file.read_at(&mut buf.spare()[..len], offset)?;
    // SAFETY: the read wrote `n` bytes.
    unsafe { buf.set_len(n) };
    Ok(n)
}

/// Writes sealed segments to the device as they become available.
async fn flusher(shared: Arc<Shared>) {
    let file = shared.disk.clone().expect("disk tier");
    loop {
        match shared.store.take_flush() {
            Some(flush) => {
                let file = file.clone();
                let ptr = flush.ptr as usize;
                let (len, offset) = (flush.len, flush.offset);
                let result = tokio::task::spawn_blocking(move || {
                    // SAFETY: the store keeps the segment valid and unwritten
                    // until flush_done.
                    let bytes = unsafe { std::slice::from_raw_parts(ptr as *const u8, len) };
                    file.write_all_at(bytes, offset)
                })
                .await
                .expect("blocking write");
                if let Err(e) = result {
                    eprintln!("flush: {e}");
                }
                shared.store.flush_done(flush);
            }
            None => tokio::time::sleep(Duration::from_millis(1)).await,
        }
    }
}

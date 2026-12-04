//! cachebench on tokio-uring: one single-threaded tokio-uring runtime per
//! worker, pinned, each with its own `SO_REUSEPORT` listener. The same shape
//! as `cachebench-tokio-pc`, with receives and sends through io_uring
//! instead of readiness through epoll, so the pair differs in the I/O
//! interface alone.
//!
//! - A plaintext receive goes straight into the spare capacity of the
//!   connection's input buffer (tokio-uring reads into a `Vec`'s spare
//!   capacity), and replies are written from the output buffer with
//!   `write_all`; both buffers move into each operation and back.
//! - TLS is `cachebench_core::tls::Session` (rustls's buffered
//!   `ServerConnection`): ciphertext is received into a buffer of its own
//!   and decrypted into the input; replies are encrypted into a buffer that
//!   is written.
//! - Memory tier only: `--disk` is refused.
//!
//! Linux only; elsewhere the binary exits with a message.

#[cfg(target_os = "linux")]
fn main() -> std::io::Result<()> {
    use clap::Parser;
    imp::run(cachebench_core::args::Args::parse())
}

#[cfg(not(target_os = "linux"))]
fn main() {
    eprintln!("cachebench-tokio-uring: tokio-uring runs on Linux only");
    std::process::exit(2);
}

#[cfg(target_os = "linux")]
mod imp {
    use std::io;
    use std::os::fd::AsRawFd;
    use std::sync::Arc;
    use std::time::Duration;

    use cachebench_core::Store;
    use cachebench_core::args::Args;
    use cachebench_core::resp::{Step, step};
    use cachebench_core::store::alloc_segments;
    use cachebench_core::tls::Session;
    use tokio_uring::buf::BoundedBuf;
    use tokio_uring::net::{TcpListener, TcpStream};

    /// Bytes a receive asks for, at least.
    const RECV: usize = 64 * 1024;

    struct Shared {
        store: Store,
        tls: Option<Arc<rustls::ServerConfig>>,
    }

    pub fn run(args: Args) -> io::Result<()> {
        if args.disk.is_some() {
            eprintln!("cachebench-tokio-uring: the disk tier is not implemented on this arm");
            std::process::exit(2);
        }
        let cfg = args.store_config();
        let store = Store::new(cfg.clone(), alloc_segments(cfg.segment_size, cfg.buffers));
        let tls = args
            .tls()
            .map(|(cert, key)| cachebench_core::tls::server_config(cert, key))
            .transpose()?;
        let shared = Arc::new(Shared { store, tls });
        eprintln!("{}", args.describe("tokio-uring"));

        let cpus = cachebench::cpu::allowed_cpus();
        let listeners = (0..args.workers)
            .map(|_| cachebench::cpu::reuseport_listener(args.listen))
            .collect::<io::Result<Vec<_>>>()?;
        let mut threads = Vec::with_capacity(args.workers);
        for (worker, listener) in listeners.into_iter().enumerate() {
            let shared = shared.clone();
            let cpu = args
                .pin
                .then(|| cachebench::cpu::worker_cpu(&cpus, worker))
                .flatten();
            threads.push(
                std::thread::Builder::new()
                    .name(format!("worker-{worker}"))
                    .spawn(move || -> io::Result<()> {
                        if let Some(cpu) = cpu {
                            cachebench::cpu::pin_current_thread(cpu)?;
                        }
                        tokio_uring::start(async move {
                            let listener = TcpListener::from_std(listener);
                            loop {
                                let (stream, _) = listener.accept().await?;
                                set_nodelay(&stream);
                                let shared = shared.clone();
                                tokio_uring::spawn(async move {
                                    if let Err(e) = serve(stream, shared).await
                                        && e.kind() != io::ErrorKind::UnexpectedEof
                                        && e.kind() != io::ErrorKind::ConnectionReset
                                        && e.kind() != io::ErrorKind::BrokenPipe
                                    {
                                        eprintln!("connection: {e}");
                                    }
                                });
                            }
                        })
                    })?,
            );
        }
        for thread in threads {
            thread.join().expect("worker panicked")?;
        }
        Ok(())
    }

    /// `TCP_NODELAY` by raw fd: tokio-uring's `TcpStream` has no setter.
    fn set_nodelay(stream: &TcpStream) {
        let on: libc::c_int = 1;
        // SAFETY: a valid socket and a c_int option value of the size given.
        unsafe {
            libc::setsockopt(
                stream.as_raw_fd(),
                libc::IPPROTO_TCP,
                libc::TCP_NODELAY,
                &on as *const _ as *const libc::c_void,
                std::mem::size_of::<libc::c_int>() as libc::socklen_t,
            );
        }
    }

    /// Writes `buf` in full and hands it back cleared.
    async fn write(stream: &TcpStream, buf: Vec<u8>) -> io::Result<Vec<u8>> {
        let (result, mut buf) = stream.write_all(buf).await;
        result?;
        buf.clear();
        Ok(buf)
    }

    async fn serve(stream: TcpStream, shared: Arc<Shared>) -> io::Result<()> {
        let mut session = shared.tls.clone().map(Session::new).transpose()?;
        let mut input: Vec<u8> = Vec::with_capacity(RECV);
        let mut start = 0;
        let mut out: Vec<u8> = Vec::with_capacity(RECV);
        // TLS only: received ciphertext, and ciphertext to send.
        let mut cipher_in: Vec<u8> = Vec::new();
        let mut cipher_out: Vec<u8> = Vec::new();
        if session.is_some() {
            cipher_in.reserve(RECV);
        }
        loop {
            loop {
                match step(&shared.store, &input[start..], &mut out) {
                    Step::NeedMore => break,
                    Step::Done(used) => start += used,
                    Step::Busy(_) => tokio::time::sleep(Duration::from_micros(100)).await,
                    Step::Close => {
                        if let Some(session) = &mut session {
                            session.encrypt(&out, &mut cipher_out)?;
                            write(&stream, cipher_out).await?;
                        } else {
                            write(&stream, out).await?;
                        }
                        return Ok(());
                    }
                    Step::Disk(..) => unreachable!("memory tier only"),
                }
            }
            if !out.is_empty() {
                match &mut session {
                    Some(session) => {
                        session.encrypt(&out, &mut cipher_out)?;
                        out.clear();
                        cipher_out = write(&stream, cipher_out).await?;
                    }
                    None => out = write(&stream, out).await?,
                }
            }
            // Keep what is left of a partial command at the front.
            if start > 0 {
                input.drain(..start);
                start = 0;
            }
            if input.capacity() - input.len() < 16 * 1024 {
                input.reserve(input.capacity().max(RECV));
            }
            match &mut session {
                None => {
                    // A read into a `Vec` starts at its first byte; a slice
                    // from the length on appends instead, extending the
                    // length by what was read.
                    let len = input.len();
                    let (result, buf) = stream.read(input.slice(len..)).await;
                    input = buf.into_inner();
                    if result? == 0 {
                        return Ok(());
                    }
                }
                Some(session) => {
                    // Until some plaintext arrives (a handshake takes
                    // several receives).
                    loop {
                        cipher_in.clear();
                        let (result, buf) = stream.read(cipher_in).await;
                        cipher_in = buf;
                        let n = result?;
                        if n == 0 {
                            return Ok(());
                        }
                        let before = input.len();
                        let received = session.receive(&cipher_in[..n], &mut input);
                        session.outgoing(&mut cipher_out)?;
                        if !cipher_out.is_empty() {
                            cipher_out = write(&stream, cipher_out).await?;
                        }
                        received?;
                        if input.len() > before {
                            break;
                        }
                    }
                }
            }
        }
    }
}

//! The echo microbenchmark's tokio-multiring arm, for `bench-client`: the
//! multiring counterpart of `bench-server --runtime tokio --tokio-echo copy`.
//!
//! tokio's multi-thread scheduler with one io_uring per worker, workers
//! pinned through a `Plan` to the first `--workers` CPUs of the affinity
//! mask. Each connection is one task that receives into a pool buffer and
//! sends the same buffer back (`MultiRing::recv`, then `MultiRing::send`,
//! which the kernel copies from). tokio-multiring has no splice, so there is
//! no counterpart of `--tokio-echo splice`.
//!
//! `--tls` terminates TLS with the pinned settings of
//! `cachebench_core::tls` (TLS 1.3, TLS13_AES_128_GCM_SHA256, X25519) and a
//! self-signed certificate generated at startup, or the one given with
//! `--tls-cert`/`--tls-key`. Ciphertext is received into the pool buffer,
//! decrypted, re-encrypted and sent from a vector (`send_bytes`).

use std::io;
use std::net::{SocketAddr, TcpListener as StdListener};
use std::os::fd::OwnedFd;
use std::path::PathBuf;
use std::sync::Arc;

use bytes::Bytes;
use cachebench_core::tls::Session;
use clap::Parser;
use tokio_multiring::{BufferPool, Config, Domain, MultiRing, Plan};

#[derive(Parser)]
#[command(name = "echo-multiring")]
struct Args {
    #[arg(long, default_value = "0.0.0.0:7878")]
    addr: SocketAddr,
    /// Worker threads.
    #[arg(long, default_value_t = 4)]
    workers: usize,
    /// Message size hint: a receive asks for this, rounded up to a power of
    /// two and at least 4 KiB, as `bench-server`'s tokio-uring arm does.
    #[arg(long, default_value_t = 4096)]
    msg_size: usize,
    /// Receive buffers in the pool, shared by all connections.
    #[arg(long, default_value_t = 4096)]
    buffers: usize,
    /// Terminate TLS.
    #[arg(long)]
    tls: bool,
    /// PEM certificate chain for `--tls`; generated when omitted.
    #[arg(long, requires = "tls_key")]
    tls_cert: Option<PathBuf>,
    #[arg(long, requires = "tls_cert")]
    tls_key: Option<PathBuf>,
    /// Pin the workers through a `Plan`.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pin: bool,
}

struct Shared {
    ring: MultiRing,
    pool: BufferPool,
    recv: usize,
    tls: Option<Arc<rustls::ServerConfig>>,
}

fn main() -> io::Result<()> {
    let args = Args::parse();
    let tls = if args.tls {
        Some(match (&args.tls_cert, &args.tls_key) {
            (Some(cert), Some(key)) => cachebench_core::tls::server_config(cert, key)?,
            _ => self_signed()?,
        })
    } else {
        None
    };
    let recv = args.msg_size.next_power_of_two().max(4096);
    let pool = BufferPool::without_huge_pages(recv, args.buffers)?;

    let cpus = allowed_cpus()?;
    let mut builder = tokio::runtime::Builder::new_multi_thread();
    builder.enable_time();
    let ring = MultiRing::install(
        &mut builder,
        Config {
            sq_entries: 1024,
            buffers: None,
            disk: None,
        },
    );
    let runtime = if args.pin {
        assert!(
            cpus.len() >= args.workers,
            "--workers exceeds the CPUs this process may use"
        );
        Plan::new(vec![Domain {
            workers: cpus[..args.workers].to_vec(),
            sq_thread: None,
        }])?
        .build(&mut builder)?
    } else {
        builder.worker_threads(args.workers).build()?
    };
    let shared = Arc::new(Shared {
        ring,
        pool,
        recv,
        tls,
    });
    eprintln!(
        "echo-multiring: {} workers, listening on {}, recv={} tls={} pin={}",
        args.workers,
        args.addr,
        recv,
        args.tls,
        args.pin
    );

    runtime.block_on(async move {
        let listener = Arc::new(OwnedFd::from(StdListener::bind(args.addr)?));
        eprintln!("bench-server: ready (multiring x{})", args.workers);
        loop {
            let fd = Arc::new(shared.ring.accept(listener.clone()).await?);
            socket2::SockRef::from(&*fd).set_tcp_nodelay(true)?;
            let shared = shared.clone();
            tokio::spawn(async move {
                let result = match shared.tls.clone() {
                    None => echo(fd, &shared).await,
                    Some(config) => echo_tls(fd, &shared, config).await,
                };
                if let Err(e) = result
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

/// Plaintext: the buffer received into is the buffer sent from.
async fn echo(fd: Arc<OwnedFd>, shared: &Shared) -> io::Result<()> {
    let mut buf = shared.pool.acquire().await;
    loop {
        buf.clear();
        let (result, back) = shared.ring.recv(fd.clone(), buf, shared.recv).await;
        buf = back;
        if result? == 0 {
            return Ok(());
        }
        let (result, back) = shared.ring.send(fd.clone(), buf, 0).await;
        buf = back;
        result?;
    }
}

async fn echo_tls(
    fd: Arc<OwnedFd>,
    shared: &Shared,
    config: Arc<rustls::ServerConfig>,
) -> io::Result<()> {
    let mut session = Session::new(config)?;
    let mut buf = shared.pool.acquire().await;
    let mut plain = Vec::with_capacity(shared.recv);
    loop {
        buf.clear();
        let (result, back) = shared.ring.recv(fd.clone(), buf, shared.recv).await;
        buf = back;
        let n = result?;
        if n == 0 {
            return Ok(());
        }
        plain.clear();
        let received = session.receive(&buf[..n], &mut plain);
        let mut ciphertext = Vec::with_capacity(plain.len() + 64);
        // Handshake messages and alerts first, then the echoed records.
        session.outgoing(&mut ciphertext)?;
        if received.is_ok() && !plain.is_empty() {
            session.encrypt(&plain, &mut ciphertext)?;
        }
        if !ciphertext.is_empty() {
            shared
                .ring
                .send_bytes(fd.clone(), Bytes::from(ciphertext))
                .await?;
        }
        received?;
    }
}

fn self_signed() -> io::Result<Arc<rustls::ServerConfig>> {
    let cert = rcgen::generate_simple_self_signed(vec!["localhost".to_string()])
        .map_err(io::Error::other)?;
    let dir = std::env::temp_dir().join(format!("echo-multiring-{}", std::process::id()));
    std::fs::create_dir_all(&dir)?;
    let (cert_path, key_path) = (dir.join("cert.pem"), dir.join("key.pem"));
    std::fs::write(&cert_path, cert.cert.pem())?;
    std::fs::write(&key_path, cert.key_pair.serialize_pem())?;
    let config = cachebench_core::tls::server_config(&cert_path, &key_path);
    let _ = std::fs::remove_dir_all(&dir);
    config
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

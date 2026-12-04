//! Correctness check for a cachebench server, and the throwaway TLS
//! certificate the servers use.
//!
//! `cachebench-check verify --server ADDR [--tls]` opens `--conns`
//! connections. Each SETs `--keys` keys at every size in `--sizes`, in
//! pipelined batches of `--pipeline`, with a value derived from the key.
//! Then each connection GETs the keys another connection wrote (a different
//! worker, usually), in the same batches, and compares every value byte for
//! byte. It also checks that a key never written and a deleted key read
//! back as nil. It prints `CHECK OK ...` and exits 0, or `CHECK FAILED ...`
//! and exits 1. Its RESP reader is its own, not `resp-proto`, so a bug in
//! the servers' parsing is not repeated here.
//!
//! `cachebench-check cert --out DIR` writes `cert.pem` and `key.pem`: a
//! self-signed ECDSA P-256 certificate for the name `cachebench`. The check
//! and cachecannon do not verify it (cachecannon's `tls_verify = false`);
//! certificate verification is not what is being measured.

use std::io;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use clap::{Parser, Subcommand};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;

#[derive(Parser)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Write a self-signed certificate and key for the servers' --tls-cert
    /// and --tls-key.
    Cert {
        #[arg(long)]
        out: PathBuf,
    },
    /// Check that a server stores and returns values correctly.
    Verify(Verify),
}

#[derive(Parser, Clone)]
struct Verify {
    #[arg(long)]
    server: SocketAddr,
    /// Connect with TLS (the pinned TLS 1.3 settings), without verifying
    /// the certificate.
    #[arg(long)]
    tls: bool,
    #[arg(long, default_value_t = 8)]
    conns: usize,
    /// Keys per connection per size.
    #[arg(long, default_value_t = 200)]
    keys: usize,
    /// Value sizes in bytes, comma separated.
    #[arg(
        long,
        default_value = "1,64,512,4096,16384,100000",
        value_delimiter = ','
    )]
    sizes: Vec<usize>,
    /// Commands per write.
    #[arg(long, default_value_t = 16)]
    pipeline: usize,
}

fn main() {
    let cli = Cli::parse();
    match cli.command {
        Command::Cert { out } => {
            if let Err(e) = write_cert(&out) {
                eprintln!("cert: {e}");
                std::process::exit(1);
            }
        }
        Command::Verify(args) => {
            let runtime = tokio::runtime::Builder::new_multi_thread()
                .enable_all()
                .build()
                .expect("runtime");
            match runtime.block_on(verify(args)) {
                Ok(summary) => println!("CHECK OK {summary}"),
                Err(e) => {
                    println!("CHECK FAILED {e}");
                    std::process::exit(1);
                }
            }
        }
    }
}

fn write_cert(out: &std::path::Path) -> io::Result<()> {
    let cert = rcgen::generate_simple_self_signed(vec!["cachebench".to_string()])
        .map_err(io::Error::other)?;
    std::fs::create_dir_all(out)?;
    std::fs::write(out.join("cert.pem"), cert.cert.pem())?;
    std::fs::write(out.join("key.pem"), cert.key_pair.serialize_pem())?;
    Ok(())
}

trait Stream: AsyncRead + AsyncWrite + Unpin + Send {}
impl<T: AsyncRead + AsyncWrite + Unpin + Send> Stream for T {}

async fn connect(args: &Verify) -> io::Result<Box<dyn Stream>> {
    let socket = TcpStream::connect(args.server).await?;
    socket.set_nodelay(true)?;
    if !args.tls {
        return Ok(Box::new(socket));
    }
    let provider = Arc::new(cachebench_core::tls::provider());
    let config = rustls::ClientConfig::builder_with_provider(provider.clone())
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .dangerous()
        .with_custom_certificate_verifier(Arc::new(NoVerify(provider)))
        .with_no_client_auth();
    let connector = tokio_rustls::TlsConnector::from(Arc::new(config));
    let name = rustls::pki_types::ServerName::try_from("cachebench").expect("valid name");
    Ok(Box::new(connector.connect(name, socket).await?))
}

/// Writes `bytes` and flushes: tokio-rustls can keep ciphertext in the
/// session after `write_all` returns, and the reply this waits for next
/// would never come.
async fn send(stream: &mut Box<dyn Stream>, bytes: &[u8]) -> io::Result<()> {
    stream.write_all(bytes).await?;
    stream.flush().await
}

/// The key of connection `conn`'s `i`-th item at `size`.
fn key(conn: usize, size: usize, i: usize) -> Vec<u8> {
    format!("check:{conn}:{size}:{i}").into_bytes()
}

/// The value stored under `key`: `size` bytes from an xorshift generator
/// seeded by the key, so a value returned for the wrong key, or a value cut
/// or shifted, does not match.
fn value(key: &[u8], size: usize) -> Vec<u8> {
    let mut x: u64 = 0x9E37_79B9_7F4A_7C15;
    for &b in key {
        x = (x ^ u64::from(b)).wrapping_mul(0x100_0000_01B3);
    }
    let mut out = Vec::with_capacity(size);
    while out.len() < size {
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        let bytes = x.to_le_bytes();
        out.extend_from_slice(&bytes[..(size - out.len()).min(8)]);
    }
    out
}

fn command(out: &mut Vec<u8>, parts: &[&[u8]]) {
    out.extend_from_slice(format!("*{}\r\n", parts.len()).as_bytes());
    for part in parts {
        out.extend_from_slice(format!("${}\r\n", part.len()).as_bytes());
        out.extend_from_slice(part);
        out.extend_from_slice(b"\r\n");
    }
}

#[derive(Debug, PartialEq)]
enum Reply {
    Simple(Vec<u8>),
    Error(Vec<u8>),
    Integer(i64),
    Bulk(Vec<u8>),
    Nil,
}

/// Reads RESP replies off a stream.
struct Reader {
    buf: Vec<u8>,
    start: usize,
}

impl Reader {
    fn new() -> Reader {
        Reader {
            buf: Vec::with_capacity(256 * 1024),
            start: 0,
        }
    }

    async fn next(&mut self, stream: &mut (impl AsyncRead + Unpin + ?Sized)) -> io::Result<Reply> {
        loop {
            if let Some((reply, used)) = parse(&self.buf[self.start..])? {
                self.start += used;
                return Ok(reply);
            }
            if self.start > 0 {
                self.buf.drain(..self.start);
                self.start = 0;
            }
            self.buf.reserve(64 * 1024);
            if stream.read_buf(&mut self.buf).await? == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "server closed the connection",
                ));
            }
        }
    }
}

fn bad(what: String) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, what)
}

/// One reply and its length, or `None` when `input` holds no whole reply.
fn parse(input: &[u8]) -> io::Result<Option<(Reply, usize)>> {
    let Some(eol) = input.windows(2).position(|w| w == b"\r\n") else {
        return Ok(None);
    };
    let Some(&kind) = input.first() else {
        return Ok(None);
    };
    let line = &input[1..eol];
    let after = eol + 2;
    let number = || -> io::Result<i64> {
        std::str::from_utf8(line)
            .ok()
            .and_then(|s| s.parse().ok())
            .ok_or_else(|| bad(format!("bad number {:?}", String::from_utf8_lossy(line))))
    };
    Ok(Some(match kind {
        b'+' => (Reply::Simple(line.to_vec()), after),
        b'-' => (Reply::Error(line.to_vec()), after),
        b':' => (Reply::Integer(number()?), after),
        b'$' => {
            let len = number()?;
            if len < 0 {
                return Ok(Some((Reply::Nil, after)));
            }
            let len = len as usize;
            if input.len() < after + len + 2 {
                return Ok(None);
            }
            if &input[after + len..after + len + 2] != b"\r\n" {
                return Err(bad(format!("bulk of {len} bytes not followed by CRLF")));
            }
            (
                Reply::Bulk(input[after..after + len].to_vec()),
                after + len + 2,
            )
        }
        other => return Err(bad(format!("unexpected reply type {:?}", other as char))),
    }))
}

#[derive(Default)]
struct Counts {
    sets: usize,
    gets: usize,
    bytes: usize,
}

async fn verify(args: Verify) -> io::Result<String> {
    if args.conns == 0 || args.pipeline == 0 {
        return Err(bad("--conns and --pipeline must be at least 1".into()));
    }
    let mut streams = Vec::with_capacity(args.conns);
    for _ in 0..args.conns {
        streams.push(connect(&args).await?);
    }
    // Phase 1: every connection writes its keys, concurrently.
    let mut tasks = Vec::new();
    for (conn, mut stream) in streams.into_iter().enumerate() {
        let args = args.clone();
        tasks.push(tokio::spawn(async move {
            let mut reader = Reader::new();
            let mut counts = Counts::default();
            set_all(&args, conn, &mut stream, &mut reader, &mut counts).await?;
            io::Result::Ok((stream, reader, counts))
        }));
    }
    let mut conns = Vec::new();
    for task in tasks {
        conns.push(task.await.expect("set task")?);
    }
    // Phase 2: each connection reads the keys the next one wrote.
    let n = args.conns;
    let mut tasks = Vec::new();
    for (conn, (mut stream, mut reader, mut counts)) in conns.into_iter().enumerate() {
        let args = args.clone();
        tasks.push(tokio::spawn(async move {
            let owner = (conn + 1) % n;
            get_all(&args, owner, &mut stream, &mut reader, &mut counts).await?;
            if conn == 0 {
                nil_checks(&mut stream, &mut reader, &mut counts).await?;
            }
            io::Result::Ok(counts)
        }));
    }
    let mut total = Counts::default();
    for task in tasks {
        let counts = task.await.expect("get task")?;
        total.sets += counts.sets;
        total.gets += counts.gets;
        total.bytes += counts.bytes;
    }
    Ok(format!(
        "server={} tls={} conns={} sizes={:?} sets={} gets_verified={} value_bytes_verified={}",
        args.server, args.tls, args.conns, args.sizes, total.sets, total.gets, total.bytes
    ))
}

async fn set_all(
    args: &Verify,
    conn: usize,
    stream: &mut Box<dyn Stream>,
    reader: &mut Reader,
    counts: &mut Counts,
) -> io::Result<()> {
    let mut out = Vec::new();
    for &size in &args.sizes {
        for batch in (0..args.keys).collect::<Vec<_>>().chunks(args.pipeline) {
            out.clear();
            for &i in batch {
                let key = key(conn, size, i);
                command(&mut out, &[b"SET", &key, &value(&key, size)]);
            }
            send(stream, &out).await?;
            for &i in batch {
                match reader.next(stream).await? {
                    Reply::Simple(s) if s == b"OK" => counts.sets += 1,
                    other => {
                        return Err(bad(format!(
                            "SET {} ({size} bytes): {other:?}",
                            String::from_utf8_lossy(&key(conn, size, i))
                        )));
                    }
                }
            }
        }
    }
    Ok(())
}

async fn get_all(
    args: &Verify,
    owner: usize,
    stream: &mut Box<dyn Stream>,
    reader: &mut Reader,
    counts: &mut Counts,
) -> io::Result<()> {
    let mut out = Vec::new();
    for &size in &args.sizes {
        for batch in (0..args.keys).collect::<Vec<_>>().chunks(args.pipeline) {
            out.clear();
            for &i in batch {
                command(&mut out, &[b"GET", &key(owner, size, i)]);
            }
            send(stream, &out).await?;
            for &i in batch {
                let key = key(owner, size, i);
                match reader.next(stream).await? {
                    Reply::Bulk(got) if got == value(&key, size) => {
                        counts.gets += 1;
                        counts.bytes += got.len();
                    }
                    Reply::Bulk(got) => {
                        let at = got
                            .iter()
                            .zip(value(&key, size).iter())
                            .position(|(a, b)| a != b);
                        return Err(bad(format!(
                            "GET {}: wrong value, {} bytes (want {size}), first difference at {at:?}",
                            String::from_utf8_lossy(&key),
                            got.len()
                        )));
                    }
                    other => {
                        return Err(bad(format!(
                            "GET {} ({size} bytes): {other:?}",
                            String::from_utf8_lossy(&key)
                        )));
                    }
                }
            }
        }
    }
    Ok(())
}

/// A key never written and a deleted key read back as nil.
async fn nil_checks(
    stream: &mut Box<dyn Stream>,
    reader: &mut Reader,
    counts: &mut Counts,
) -> io::Result<()> {
    let mut out = Vec::new();
    command(&mut out, &[b"GET", b"check:never-written"]);
    command(&mut out, &[b"SET", b"check:deleted", b"x"]);
    command(&mut out, &[b"DEL", b"check:deleted"]);
    command(&mut out, &[b"GET", b"check:deleted"]);
    send(stream, &out).await?;
    let want = [
        Reply::Nil,
        Reply::Simple(b"OK".to_vec()),
        Reply::Integer(1),
        Reply::Nil,
    ];
    for (n, want) in want.into_iter().enumerate() {
        let got = reader.next(stream).await?;
        if got != want {
            return Err(bad(format!("nil check {n}: got {got:?}, want {want:?}")));
        }
    }
    counts.gets += 2;
    Ok(())
}

/// Accepts any certificate, with the provider's signature checks.
#[derive(Debug)]
struct NoVerify(Arc<rustls::crypto::CryptoProvider>);

impl rustls::client::danger::ServerCertVerifier for NoVerify {
    fn verify_server_cert(
        &self,
        _end_entity: &rustls::pki_types::CertificateDer<'_>,
        _intermediates: &[rustls::pki_types::CertificateDer<'_>],
        _server_name: &rustls::pki_types::ServerName<'_>,
        _ocsp_response: &[u8],
        _now: rustls::pki_types::UnixTime,
    ) -> Result<rustls::client::danger::ServerCertVerified, rustls::Error> {
        Ok(rustls::client::danger::ServerCertVerified::assertion())
    }

    fn verify_tls12_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls12_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn verify_tls13_signature(
        &self,
        message: &[u8],
        cert: &rustls::pki_types::CertificateDer<'_>,
        dss: &rustls::DigitallySignedStruct,
    ) -> Result<rustls::client::danger::HandshakeSignatureValid, rustls::Error> {
        rustls::crypto::verify_tls13_signature(
            message,
            cert,
            dss,
            &self.0.signature_verification_algorithms,
        )
    }

    fn supported_verify_schemes(&self) -> Vec<rustls::SignatureScheme> {
        self.0.signature_verification_algorithms.supported_schemes()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_replies() {
        assert_eq!(
            parse(b"+OK\r\n").unwrap(),
            Some((Reply::Simple(b"OK".to_vec()), 5))
        );
        assert_eq!(parse(b"$-1\r\n").unwrap(), Some((Reply::Nil, 5)));
        assert_eq!(
            parse(b"$3\r\nabc\r\n+").unwrap(),
            Some((Reply::Bulk(b"abc".to_vec()), 9))
        );
        assert_eq!(parse(b"$3\r\nab").unwrap(), None);
        assert_eq!(parse(b":1\r\n").unwrap(), Some((Reply::Integer(1), 4)));
        assert!(parse(b"$3\r\nabcde").is_err());
    }

    #[test]
    fn values_differ_by_key_and_have_the_size() {
        let a = value(b"check:0:64:0", 64);
        let b = value(b"check:0:64:1", 64);
        assert_eq!(a.len(), 64);
        assert_ne!(a, b);
        assert_eq!(value(b"k", 13).len(), 13);
    }
}

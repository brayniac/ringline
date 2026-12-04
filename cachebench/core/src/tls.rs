//! The TLS settings every server uses, so the arms do the same cryptographic
//! work: TLS 1.3 only, one cipher suite, one key exchange, the `ring`
//! provider. ringline builds the same settings from its fork of rustls
//! (`server-ringline`), whose types differ from these.

use std::io;
use std::path::Path;
use std::sync::Arc;

use rustls::pki_types::pem::PemObject;
use rustls::pki_types::{CertificateDer, PrivateKeyDer};

/// Name of the pinned suite, for the run log.
pub const SUITE: &str = "TLS13_AES_128_GCM_SHA256";
/// Name of the pinned key exchange group.
pub const KX: &str = "X25519";

/// The `ring` provider cut down to the pinned suite and group. Its lack of
/// post-quantum groups, which rustls deprecates it for, does not matter here.
#[allow(deprecated)]
pub fn provider() -> rustls::crypto::CryptoProvider {
    use rustls::crypto::ring as provider;
    rustls::crypto::CryptoProvider {
        cipher_suites: vec![provider::cipher_suite::TLS13_AES_128_GCM_SHA256],
        kx_groups: vec![provider::kx_group::X25519],
        ..provider::default_provider()
    }
}

/// A server configuration with the pinned settings.
pub fn server_config(cert: &Path, key: &Path) -> io::Result<Arc<rustls::ServerConfig>> {
    let certs = CertificateDer::pem_file_iter(cert)
        .map_err(io::Error::other)?
        .collect::<Result<Vec<_>, _>>()
        .map_err(io::Error::other)?;
    let key = PrivateKeyDer::from_pem_file(key).map_err(io::Error::other)?;
    let config = rustls::ServerConfig::builder_with_provider(Arc::new(provider()))
        .with_protocol_versions(&[&rustls::version::TLS13])
        .map_err(io::Error::other)?
        .with_no_client_auth()
        .with_single_cert(certs, key)
        .map_err(io::Error::other)?;
    Ok(Arc::new(config))
}

/// A server TLS session for the arms whose runtimes have owned-buffer
/// receives and sends and no `AsyncRead`/`AsyncWrite` (tokio-uring and
/// tokio-multiring): the server receives ciphertext and hands it to
/// [`receive`](Session::receive), and sends what [`encrypt`](Session::encrypt)
/// and [`outgoing`](Session::outgoing) produce. rustls's buffered
/// `ServerConnection` underneath; the tokio arms reach the same through
/// tokio-rustls.
pub struct Session {
    conn: rustls::ServerConnection,
}

impl Session {
    pub fn new(config: Arc<rustls::ServerConfig>) -> io::Result<Session> {
        let mut conn = rustls::ServerConnection::new(config).map_err(io::Error::other)?;
        // Unbounded: `encrypt` drains everything it writes before returning,
        // so nothing accumulates.
        conn.set_buffer_limit(None);
        Ok(Session { conn })
    }

    pub fn is_handshaking(&self) -> bool {
        self.conn.is_handshaking()
    }

    /// Processes received ciphertext and appends the plaintext it carries to
    /// `plain`. Handshake messages and alerts to send in reply are left for
    /// [`outgoing`](Session::outgoing); on an error, call it to get the
    /// alert before closing.
    pub fn receive(&mut self, mut ciphertext: &[u8], plain: &mut Vec<u8>) -> io::Result<()> {
        while !ciphertext.is_empty() {
            // 0 once close_notify has been received: rustls reads nothing
            // more, and the rest of `ciphertext` would never be consumed.
            if self.conn.read_tls(&mut ciphertext)? == 0 {
                break;
            }
            self.conn.process_new_packets().map_err(io::Error::other)?;
            // Drain as we go: rustls holds a bounded amount of plaintext.
            self.read_plaintext(plain)?;
        }
        Ok(())
    }

    fn read_plaintext(&mut self, plain: &mut Vec<u8>) -> io::Result<()> {
        use std::io::Read;
        loop {
            let len = plain.len();
            plain.resize(len + 16 * 1024, 0);
            match self.conn.reader().read(&mut plain[len..]) {
                Ok(0) => {
                    plain.truncate(len);
                    return Ok(());
                }
                Ok(read) => plain.truncate(len + read),
                Err(e) if e.kind() == io::ErrorKind::WouldBlock => {
                    plain.truncate(len);
                    return Ok(());
                }
                Err(e) => {
                    plain.truncate(len);
                    return Err(e);
                }
            }
        }
    }

    /// Encrypts `plaintext` and appends the records, and anything else
    /// waiting to be sent, to `ciphertext`.
    pub fn encrypt(&mut self, plaintext: &[u8], ciphertext: &mut Vec<u8>) -> io::Result<()> {
        use std::io::Write;
        self.conn.writer().write_all(plaintext)?;
        self.outgoing(ciphertext)
    }

    /// Appends whatever rustls has waiting to be sent (handshake messages,
    /// alerts, records) to `ciphertext`.
    pub fn outgoing(&mut self, ciphertext: &mut Vec<u8>) -> io::Result<()> {
        while self.conn.wants_write() {
            self.conn.write_tls(ciphertext)?;
        }
        Ok(())
    }
}

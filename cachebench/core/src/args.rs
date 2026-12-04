//! The command line every server takes, so an arm differs only in the binary.

use std::net::SocketAddr;
use std::path::PathBuf;

use clap::Parser;

use crate::store::{BLOCK, Config};

#[derive(Parser, Debug, Clone)]
pub struct Args {
    #[arg(long, default_value = "0.0.0.0:6379")]
    pub listen: SocketAddr,
    /// Worker threads.
    #[arg(long, default_value_t = 4)]
    pub workers: usize,
    /// Bytes per segment (K, M, G suffixes).
    #[arg(long, default_value = "64M", value_parser = size)]
    pub segment_size: usize,
    /// RAM for segment buffers: the whole cache in memory mode, the write
    /// buffers in disk mode.
    #[arg(long, default_value = "4G", value_parser = size)]
    pub ram: usize,
    /// File or block device for the disk tier. Without it, memory mode.
    #[arg(long)]
    pub disk: Option<PathBuf>,
    /// Bytes of the disk tier to use.
    #[arg(long, default_value = "64G", value_parser = size)]
    pub disk_size: usize,
    /// Index buckets = 2^N, 8 entries each.
    #[arg(long, default_value_t = 20)]
    pub hash_power: u8,
    /// Value bytes the first read of a disk item asks for. Set it to the
    /// value size of the run so a GET takes one read.
    #[arg(long, default_value = "4K", value_parser = size)]
    pub read_hint: usize,
    /// PEM certificate chain. With --tls-key, serve TLS.
    #[arg(long, requires = "tls_key")]
    pub tls_cert: Option<PathBuf>,
    #[arg(long, requires = "tls_cert")]
    pub tls_key: Option<PathBuf>,
    /// Send disk-tier GET values zero-copy where the runtime can (plaintext
    /// only; TLS always copies to encrypt).
    #[arg(long)]
    pub zero_copy: bool,
    /// tokio-multiring: run disk I/O on the polled (IOPOLL | SQPOLL) disk
    /// rings, one kernel submission thread per cache domain. Needs NVMe poll
    /// queues (`nvme.poll_queues`). Ignored by the other servers.
    #[arg(long)]
    pub polled: bool,
    /// tokio-multiring: size of one registered buffer. Segments are runs of
    /// them, and a disk read takes as many as it spans.
    #[arg(long, default_value = "1M", value_parser = size)]
    pub chunk: usize,
    /// RAM for disk read buffers, the same on every server that has a fixed
    /// set: tokio-multiring's in `--chunk`-sized registered buffers,
    /// ringline's in read-sized slots of its registered region. Stock tokio
    /// allocates per read and keeps what is returned (`buf::BufPool`).
    #[arg(long, default_value = "256M", value_parser = size)]
    pub read_ram: usize,
    /// Pin worker threads (ringline: one per core; tokio-multiring: through
    /// its Plan). Stock tokio has no pinning and ignores it.
    #[arg(long, default_value_t = true, action = clap::ArgAction::Set)]
    pub pin: bool,
}

impl Args {
    pub fn store_config(&self) -> Config {
        let buffers = (self.ram / self.segment_size).max(1);
        let disk_segments = if self.disk.is_some() {
            self.disk_size / self.segment_size
        } else {
            0
        };
        Config {
            segment_size: self.segment_size,
            buffers,
            disk_segments,
            hash_power: self.hash_power,
            shards: self.workers,
            read_hint: self.read_hint,
        }
    }

    pub fn tls(&self) -> Option<(&PathBuf, &PathBuf)> {
        Some((self.tls_cert.as_ref()?, self.tls_key.as_ref()?))
    }

    /// Opens the disk tier with `O_DIRECT`, extending a regular file to the
    /// size used.
    pub fn open_disk(&self) -> std::io::Result<Option<std::fs::File>> {
        let Some(path) = &self.disk else {
            return Ok(None);
        };
        let mut options = std::fs::OpenOptions::new();
        options.read(true).write(true).create(true).truncate(false);
        #[cfg(target_os = "linux")]
        {
            use std::os::unix::fs::OpenOptionsExt;
            options.custom_flags(libc::O_DIRECT);
        }
        let file = options.open(path)?;
        let meta = file.metadata()?;
        let need = (self.store_config().disk_segments * self.segment_size) as u64;
        if meta.is_file() && meta.len() < need {
            file.set_len(need)?;
        }
        Ok(Some(file))
    }

    /// One line naming what this process is serving, for the run log.
    pub fn describe(&self, runtime: &str) -> String {
        let cfg = self.store_config();
        format!(
            "cachebench runtime={runtime} workers={} tier={} segment={} buffers={} disk_segments={} tls={} zero_copy={} read_hint={} polled={} pin={} tls_suite={} tls_kx={}",
            self.workers,
            if cfg.is_disk() { "disk" } else { "memory" },
            self.segment_size,
            cfg.buffers,
            cfg.disk_segments,
            self.tls().is_some(),
            self.zero_copy,
            self.read_hint,
            self.polled,
            self.pin,
            crate::tls::SUITE,
            crate::tls::KX,
        )
    }
}

fn size(s: &str) -> Result<usize, String> {
    let s = s.trim();
    let (digits, mult) = match s.as_bytes().last() {
        Some(b'K' | b'k') => (&s[..s.len() - 1], 1usize << 10),
        Some(b'M' | b'm') => (&s[..s.len() - 1], 1 << 20),
        Some(b'G' | b'g') => (&s[..s.len() - 1], 1 << 30),
        Some(b'T' | b't') => (&s[..s.len() - 1], 1 << 40),
        _ => (s, 1),
    };
    let n: usize = digits.parse().map_err(|e| format!("{s}: {e}"))?;
    Ok(n * mult)
}

const _: () = assert!(BLOCK == 4096);

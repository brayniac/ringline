//! cachebench on ringline: one task per connection on its worker, no
//! stealing; receives straight into the connection's accumulator; disk reads
//! and segment writes through `ringline::direct_io` on the worker's ring;
//! TLS through ringline's own record layer.
//!
//! Replies are sent with `send_backpressured`, which waits for send-pool
//! room rather than failing.
//!
//! The segments, a set of disk read slots, a header cell per slot and one
//! `\r\n` are one mapping on ordinary pages, registered with every worker's
//! ring after launch, so segment writes and disk reads name the registered
//! buffer. With `--zero-copy` on a plaintext listener, a disk-tier GET writes
//! the RESP header into its slot's header cell and sends header, value (in
//! place in the slot) and trailer as three guards in one send. Guards all in
//! one region and nothing copied is what ringline sends from the registered
//! buffer (`SENDMSG_ZC` with a fixed buffer, Linux 6.15 and later) when its
//! probe finds the kernel takes it. A read that does not fit a slot, or finds
//! none free, uses an unregistered heap buffer, and its reply copies the
//! header and trailer.

use std::cell::Cell;
use std::io;
use std::ops::Range;
use std::path::PathBuf;
use std::sync::{Arc, LazyLock, OnceLock};

use parking_lot::Mutex;
use std::time::Duration;

use cachebench_core::args::Args;
use cachebench_core::buf::{AlignedBuf, BufPool};
use cachebench_core::resp::{Step, step};
use cachebench_core::store::{BLOCK, Finish, align_up, bulk_header};
use cachebench_core::{DiskRead, Store};
use clap::Parser;
use ringline::buf::{IoBuf, IoBufAligned, IoBufMut};
use ringline::direct_io::{self, DirectIoConfig, DirectIoFile};
use ringline::{
    AsyncEventHandler, Connection, GuardBox, MemoryRegion, ParseResult, RegionId, RinglineBuilder,
    SendGuard,
};
use rustls_pki_types::pem::PemObject;
use rustls_pki_types::{CertificateDer, PrivateKeyDer};

struct Shared {
    store: Store,
    disk: Option<PathBuf>,
    zero_copy: bool,
    tls: bool,
    /// Start of the read slots, after the segments, in the region.
    slots: usize,
    slot_size: usize,
    /// Start of the header cells, `HEADER_CELL` bytes per slot.
    headers: usize,
    /// Address of a `\r\n` in the region, never written after start.
    trailer: usize,
    free: Mutex<Vec<u32>>,
}

static SHARED: OnceLock<Arc<Shared>> = OnceLock::new();
static BUFS: LazyLock<BufPool> = LazyLock::new(BufPool::default);
/// The region's id once it is registered. Memory used before then is
/// submitted as unregistered.
static REGION: OnceLock<RegionId> = OnceLock::new();

fn region() -> RegionId {
    REGION.get().copied().unwrap_or(RegionId::UNREGISTERED)
}

thread_local! {
    /// This worker's handle on the disk tier, opened on first use.
    static DISK: Cell<Option<DirectIoFile>> = const { Cell::new(None) };
}

async fn disk_file(path: &PathBuf) -> io::Result<DirectIoFile> {
    if let Some(file) = DISK.with(Cell::get) {
        return Ok(file);
    }
    let file = direct_io::open(path)?.await?;
    // Two tasks may race to open; keep the first and close the other.
    if let Some(first) = DISK.with(Cell::get) {
        let _ = direct_io::close(file);
        return Ok(first);
    }
    DISK.with(|d| d.set(Some(file)));
    Ok(file)
}

/// Where a read lands: a slot of the registered region, or a heap buffer.
enum Mem {
    Slot(u32),
    /// `None` once given back.
    Heap(Option<AlignedBuf>),
}

impl Drop for Mem {
    fn drop(&mut self) {
        match self {
            Mem::Slot(slot) => SHARED.get().expect("set").free.lock().push(*slot),
            Mem::Heap(buf) => {
                if let Some(buf) = buf.take() {
                    BUFS.give(buf);
                }
            }
        }
    }
}

/// A read destination: `want` bytes of a slot or a heap buffer, `len` of
/// them filled.
struct ReadBuf {
    mem: Mem,
    ptr: *mut u8,
    want: usize,
    len: usize,
    region: RegionId,
}

impl ReadBuf {
    /// A slot if `want` fits one and one is free, else a heap buffer.
    fn take(shared: &Shared, want: usize) -> ReadBuf {
        if want <= shared.slot_size
            && let Some(slot) = shared.free.lock().pop()
        {
            return ReadBuf {
                mem: Mem::Slot(slot),
                ptr: (shared.slots + slot as usize * shared.slot_size) as *mut u8,
                want,
                len: 0,
                region: region(),
            };
        }
        let mut buf = BUFS.take(want);
        let ptr = buf.as_mut_ptr();
        ReadBuf {
            mem: Mem::Heap(Some(buf)),
            ptr,
            want,
            len: 0,
            region: RegionId::UNREGISTERED,
        }
    }

    fn bytes(&self) -> &[u8] {
        // SAFETY: `len` bytes from `ptr` are in this buffer's memory.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len) }
    }
}

// SAFETY: the memory the pointer names belongs to this value alone (see
// `IoBuf` below), and the heap buffer it may own is `Send`.
unsafe impl Send for ReadBuf {}

// SAFETY: the pointer names memory of at least `want` bytes that this
// value has to itself (a slot taken off the free list, or a heap buffer it
// owns) and that does not move while ringline holds it.
unsafe impl IoBuf for ReadBuf {
    fn stable_ptr(&self) -> *const u8 {
        self.ptr
    }
    fn bytes_init(&self) -> usize {
        self.len
    }
    fn region(&self) -> RegionId {
        self.region
    }
}
unsafe impl IoBufMut for ReadBuf {
    fn stable_mut_ptr(&mut self) -> *mut u8 {
        self.ptr
    }
    fn bytes_total(&self) -> usize {
        self.want
    }
    unsafe fn set_init(&mut self, len: usize) {
        self.len = len;
    }
}
// SAFETY: slots and heap buffers start at multiples of 4096.
unsafe impl IoBufAligned for ReadBuf {}

/// A write source: a sealed segment, valid until `flush_done`.
struct SegBuf {
    ptr: *const u8,
    len: usize,
    region: RegionId,
}
// SAFETY: the store keeps the segment valid and unwritten until flush_done,
// which runs after the write completes.
unsafe impl IoBuf for SegBuf {
    fn stable_ptr(&self) -> *const u8 {
        self.ptr
    }
    fn bytes_init(&self) -> usize {
        self.len
    }
    fn region(&self) -> RegionId {
        self.region
    }
}
// SAFETY: segments are allocated aligned to 4096.
unsafe impl IoBufAligned for SegBuf {}

/// Bytes sent in place from a read buffer, which goes back when the kernel
/// is done with it.
/// Bytes of a slot's header cell: room for `$<len>\r\n` of any value.
const HEADER_CELL: usize = 32;

/// Bytes in the region that the guard does not own: a header cell, whose
/// slot the value guard of the same send holds, or the shared trailer.
struct RegionBytes {
    ptr: *const u8,
    len: u32,
    region: RegionId,
}
// SAFETY: the bytes are not written while a send holds them.
unsafe impl Send for RegionBytes {}
impl SendGuard for RegionBytes {
    fn as_bytes(&self) -> &[u8] {
        // SAFETY: in the region, which is never unmapped.
        unsafe { std::slice::from_raw_parts(self.ptr, self.len as usize) }
    }
    fn region(&self) -> RegionId {
        self.region
    }
}

const _: () = assert!(std::mem::size_of::<ValueGuard>() <= 64);

/// Kept small: ringline stores a guard inline in 64 bytes.
struct ValueGuard {
    _mem: Mem,
    ptr: *const u8,
    len: u32,
    region: RegionId,
}
// SAFETY: as for ReadBuf, whose memory this holds.
unsafe impl Send for ValueGuard {}
impl ValueGuard {
    fn new(buf: ReadBuf, range: Range<usize>) -> ValueGuard {
        ValueGuard {
            // SAFETY: `range` is within the buffer.
            ptr: unsafe { buf.ptr.add(range.start) },
            len: u32::try_from(range.len()).expect("values are under 4 GiB"),
            region: buf.region,
            _mem: buf.mem,
        }
    }
}
impl SendGuard for ValueGuard {
    fn as_bytes(&self) -> &[u8] {
        // SAFETY: the bytes are in memory this guard owns, initialized (read,
        // or written by this program).
        unsafe { std::slice::from_raw_parts(self.ptr, self.len as usize) }
    }
    fn region(&self) -> RegionId {
        self.region
    }
}

struct Handler {
    shared: Arc<Shared>,
    worker: usize,
}

impl AsyncEventHandler for Handler {
    fn on_accept(&self, conn: Connection) -> impl std::future::Future<Output = ()> + 'static {
        let shared = self.shared.clone();
        async move {
            let _ = serve(conn, shared).await;
        }
    }

    fn on_start(
        &self,
    ) -> Option<std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'static>>> {
        if self.worker == 0 && self.shared.disk.is_some() {
            let shared = self.shared.clone();
            Some(Box::pin(async move {
                if let Err(e) = flusher(shared).await {
                    eprintln!("flusher: {e}");
                }
            }))
        } else {
            None
        }
    }

    fn create_for_worker(worker: usize) -> Self {
        Handler {
            shared: SHARED.get().expect("set before launch").clone(),
            worker,
        }
    }
}

enum After {
    Nothing,
    Disk(DiskRead),
    /// A SET to retry once a flush has made room.
    Busy(Vec<u8>),
    Close,
}

async fn serve(mut conn: Connection, shared: Arc<Shared>) -> io::Result<()> {
    let mut out: Vec<u8> = Vec::with_capacity(64 * 1024);
    let tls = shared.tls;
    loop {
        let mut after = After::Nothing;
        let consumed = conn
            .with_data(|data| {
                let mut used = 0;
                loop {
                    match step(&shared.store, &data[used..], &mut out) {
                        Step::NeedMore => break,
                        Step::Done(n) => used += n,
                        Step::Disk(n, read) => {
                            used += n;
                            after = After::Disk(read);
                            break;
                        }
                        Step::Busy(n) => {
                            after = After::Busy(data[used..used + n].to_vec());
                            used += n;
                            break;
                        }
                        Step::Close => {
                            used = data.len();
                            after = After::Close;
                            break;
                        }
                    }
                }
                ParseResult::Consumed(used)
            })
            .await;
        if consumed == 0 {
            return Ok(());
        }
        match after {
            After::Nothing => {}
            After::Close => {
                send(&mut conn, &mut out).await?;
                return Ok(());
            }
            After::Busy(command) => loop {
                ringline::sleep(Duration::from_micros(100)).await;
                match step(&shared.store, &command, &mut out) {
                    Step::Busy(_) => continue,
                    _ => break,
                }
            },
            After::Disk(read) => disk_get(&mut conn, &shared, read, &mut out, tls).await?,
        }
        send(&mut conn, &mut out).await?;
    }
}

async fn send(conn: &mut Connection, out: &mut Vec<u8>) -> io::Result<()> {
    if !out.is_empty() {
        conn.send_backpressured(out).await?;
        out.clear();
    }
    Ok(())
}

async fn disk_get(
    conn: &mut Connection,
    shared: &Shared,
    mut read: DiskRead,
    out: &mut Vec<u8>,
    tls: bool,
) -> io::Result<()> {
    let file = disk_file(shared.disk.as_ref().expect("disk tier")).await?;
    loop {
        let (result, mut buf) =
            direct_io::read_into(file, read.offset, ReadBuf::take(shared, read.len)).await;
        if result.is_err() {
            buf.len = 0;
        }
        match shared.store.finish_disk(&read, buf.bytes()) {
            Finish::Value(range) if shared.zero_copy && !tls => {
                // Earlier replies first, then the bulk reply as one send.
                send(conn, out).await?;
                let mut header = Vec::with_capacity(HEADER_CELL);
                bulk_header(range.len(), &mut header);
                let region = buf.region;
                let slot = match buf.mem {
                    Mem::Slot(slot) if region != RegionId::UNREGISTERED => Some(slot),
                    _ => None,
                };
                let value = GuardBox::new(ValueGuard::new(buf, range));
                match slot {
                    Some(slot) => {
                        // The cell is this slot's alone until the value guard
                        // gives the slot back, after the kernel is done.
                        let cell = (shared.headers + slot as usize * HEADER_CELL) as *mut u8;
                        // SAFETY: the cell is in the region and not in use.
                        unsafe {
                            std::ptr::copy_nonoverlapping(header.as_ptr(), cell, header.len())
                        };
                        let head = GuardBox::new(RegionBytes {
                            ptr: cell,
                            len: header.len() as u32,
                            region,
                        });
                        let tail = GuardBox::new(RegionBytes {
                            ptr: shared.trailer as *const u8,
                            len: 2,
                            region,
                        });
                        conn.send_parts()
                            .build(|b| b.guard(head).guard(value).guard(tail).submit())?
                            .await?;
                    }
                    None => {
                        conn.send_parts()
                            .build(|b| b.copy(&header).guard(value).copy(b"\r\n").submit())?
                            .await?;
                    }
                }
                return Ok(());
            }
            Finish::Value(range) => {
                bulk_header(range.len(), out);
                out.extend_from_slice(&buf.bytes()[range]);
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

async fn flusher(shared: Arc<Shared>) -> io::Result<()> {
    let file = disk_file(shared.disk.as_ref().expect("disk tier")).await?;
    loop {
        match shared.store.take_flush() {
            Some(flush) => {
                let seg = SegBuf {
                    ptr: flush.ptr,
                    len: flush.len,
                    region: region(),
                };
                let (result, _) = direct_io::write_from(file, flush.offset, seg).await;
                if let Err(e) = result {
                    eprintln!("flush: {e}");
                }
                shared.store.flush_done(flush);
            }
            None => ringline::sleep(Duration::from_millis(1)).await,
        }
    }
}

/// `len` bytes of anonymous memory on ordinary pages: a registered region
/// on huge pages is charged wrongly to sockets by Linux before the fix to
/// that, which tokio-multiring avoids the same way.
fn map(len: usize) -> io::Result<*mut u8> {
    // SAFETY: a fresh private anonymous mapping, checked below.
    let ptr = unsafe {
        libc::mmap(
            std::ptr::null_mut(),
            len,
            libc::PROT_READ | libc::PROT_WRITE,
            libc::MAP_PRIVATE | libc::MAP_ANONYMOUS,
            -1,
            0,
        )
    };
    if ptr == libc::MAP_FAILED {
        return Err(io::Error::last_os_error());
    }
    // SAFETY: the mapping just made.
    unsafe {
        #[cfg(target_os = "linux")]
        libc::madvise(ptr, len, libc::MADV_NOHUGEPAGE);
        // Touch it now, so registration does not fault it in.
        std::ptr::write_bytes(ptr.cast::<u8>(), 0, len);
    }
    Ok(ptr.cast())
}

/// The pinned TLS settings of `cachebench_core::tls`, in ringline's fork of
/// rustls.
fn tls_config(
    cert: &std::path::Path,
    key: &std::path::Path,
) -> Result<ringline::tls_config::TlsConfig, Box<dyn std::error::Error>> {
    use ringline_tls::crypto::ring as provider;
    let chain = CertificateDer::pem_file_iter(cert)?.collect::<Result<Vec<_>, _>>()?;
    let key = PrivateKeyDer::from_pem_file(key)?;
    let provider = ringline_tls::crypto::CryptoProvider {
        cipher_suites: vec![provider::cipher_suite::TLS13_AES_128_GCM_SHA256],
        kx_groups: vec![provider::kx_group::X25519],
        ..provider::default_provider()
    };
    let config = ringline_tls::ServerConfig::builder_with_provider(Arc::new(provider))
        .with_protocol_versions(&[&ringline_tls::version::TLS13])?
        .with_no_client_auth()
        .with_single_cert(chain, key)?;
    Ok(ringline::tls_config::TlsConfig::from_rustls(Arc::new(
        config,
    )))
}

fn main() -> Result<(), Box<dyn std::error::Error>> {
    let args = Args::parse();
    let cfg = args.store_config();
    // Segments, read slots, header cells and the trailer, in one mapping. A
    // slot holds the longest first read: the item header, a key of up to 496
    // bytes and `--read-hint` value bytes, starting anywhere in a block.
    let slot_size = align_up(args.read_hint + 512) + BLOCK;
    let slot_count = (args.read_ram / slot_size).max(args.workers);
    let segments = cfg.buffers * cfg.segment_size;
    let headers = segments + slot_count * slot_size;
    let trailer = headers + slot_count * HEADER_CELL;
    let total = trailer + BLOCK;
    let base = map(total)?;
    let pointers = (0..cfg.buffers)
        // SAFETY: inside the mapping.
        .map(|i| unsafe { base.add(i * cfg.segment_size) })
        .collect();
    // SAFETY: inside the mapping.
    unsafe { base.add(trailer).cast::<[u8; 2]>().write(*b"\r\n") };
    let store = Store::new(cfg.clone(), pointers);
    // Created and sized here, so the workers only open it.
    drop(args.open_disk()?);
    SHARED
        .set(Arc::new(Shared {
            store,
            disk: args.disk.clone(),
            zero_copy: args.zero_copy,
            tls: args.tls().is_some(),
            slots: base as usize + segments,
            slot_size,
            headers: base as usize + headers,
            trailer: base as usize + trailer,
            free: Mutex::new((0..slot_count as u32).collect()),
        }))
        .ok()
        .expect("set once");
    eprintln!(
        "{} read_slots={slot_count}x{slot_size}",
        args.describe("ringline")
    );

    let config = ringline::ConfigBuilder::new()
        .workers(args.workers)
        .direct_io(DirectIoConfig::default())
        // A 16 MiB reply, or its ciphertext, in 16 KiB slots.
        .send_pool(2048, 16448)
        .pin_to_core(args.pin)
        .build()?;
    let mut builder = RinglineBuilder::new(config);
    builder = match args.tls() {
        Some((cert, key)) => builder.bind_tls(args.listen, tls_config(cert, key)?),
        None => builder.bind(args.listen),
    };
    let (runtime, handles) = builder.launch::<Handler>()?;
    // SAFETY: the mapping is never unmapped.
    match runtime.register_region(unsafe { MemoryRegion::new(base, total) }) {
        Ok(id) => {
            REGION.set(id).ok();
            eprintln!(
                "region registered: {total} bytes, fixed sends {:?}",
                runtime.region_fixed_buffer_sends(id)
            );
        }
        Err(e) => eprintln!("region not registered, unregistered I/O: {e}"),
    }
    for handle in handles {
        handle.join().expect("worker panicked")?;
    }
    Ok(())
}

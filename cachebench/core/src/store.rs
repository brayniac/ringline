//! The cache engine: crucible's `MultiChoiceHashtable` over a FIFO of
//! fixed-size segments.
//!
//! Items are appended to segment buffers in RAM. In memory mode every segment
//! is a RAM buffer, and the oldest is reused when none is free. In disk mode a
//! RAM buffer fills, is sealed, and is written to its slot on the device by
//! the server (see [`Store::take_flush`]); reads of a slot no longer in RAM are
//! planned here and performed by the server with `O_DIRECT`
//! ([`Store::get`], [`Store::finish_disk`]).
//!
//! Eviction is lazy. Reusing a slot bumps its generation, and an index entry
//! whose item header carries an older generation is a miss. Entries are not
//! removed at eviction; a SET of the same key replaces its entry, so the
//! index holds at most one entry per key ever written.
//!
//! Reads from RAM use a seqlock on the buffer's owner stamp: read the stamp,
//! copy, re-read it, and discard the copy if it changed. The copy itself races
//! with a writer reusing the buffer, as every seqlock does, and is discarded
//! when it did.

use std::cell::Cell;
use std::collections::VecDeque;
use std::ops::Range;
use std::sync::atomic::{AtomicU32, AtomicU64, AtomicUsize, Ordering, fence};

use cache_core::{Hashtable, KeyVerifier, Location, MultiChoiceHashtable};
use parking_lot::Mutex;

/// Bytes of item header: stamp (u64), value length (u32), key length (u16),
/// padding (u16).
pub const HEADER: usize = 16;
/// Alignment of a direct read or write, and of a segment.
pub const BLOCK: usize = 4096;

const NONE: u64 = u64::MAX;
const SLOT_BITS: u32 = 16;
const OFF_BITS: u32 = 28;

#[derive(Clone, Debug)]
pub struct Config {
    /// Bytes per segment. A multiple of [`BLOCK`], at most 2 GiB.
    pub segment_size: usize,
    /// RAM segment buffers. In memory mode, the whole cache.
    pub buffers: usize,
    /// Segments on the device; 0 for memory mode. More than twice `buffers`.
    pub disk_segments: usize,
    /// Index buckets = 2^hash_power, 8 entries each.
    pub hash_power: u8,
    /// Independent append points, to keep concurrent SETs off one lock.
    pub shards: usize,
    /// Value bytes a disk read asks for beyond the header and key. A value
    /// longer than this takes a second read.
    pub read_hint: usize,
}

impl Config {
    pub fn is_disk(&self) -> bool {
        self.disk_segments > 0
    }

    fn slots(&self) -> usize {
        if self.is_disk() {
            self.disk_segments
        } else {
            self.buffers
        }
    }
}

struct Buffer {
    ptr: *mut u8,
    /// Stamp of the slot this buffer holds, or `NONE`.
    owner: AtomicU64,
    /// SETs that have reserved space here and not yet published it.
    writers: AtomicU32,
}

#[derive(Clone, Copy)]
struct Active {
    buf: u32,
    slot: u32,
    stamp: u64,
    off: usize,
}

#[derive(Default)]
struct Pool {
    free: VecDeque<u32>,
    /// Memory mode: buffers in fill order, oldest first, for reuse.
    /// Disk mode: sealed buffers awaiting a flush, with their fill.
    filled: VecDeque<(u32, usize)>,
    next_slot: usize,
}

/// A sealed segment for the server to write at `offset` on the device, from
/// `len` bytes at `ptr`. The memory stays valid and unwritten until
/// [`Store::flush_done`].
pub struct Flush {
    pub ptr: *const u8,
    pub len: usize,
    pub offset: u64,
    buf: u32,
    slot: u32,
}

// SAFETY: the pointer names a segment buffer the store keeps alive and does
// not write until `flush_done`.
unsafe impl Send for Flush {}

impl Flush {
    /// Index of the segment buffer, in the order given to [`Store::new`].
    pub fn buffer(&self) -> usize {
        self.buf as usize
    }
}

/// A direct read for the server to perform: `len` bytes at `offset`, into a
/// buffer aligned to [`BLOCK`].
#[derive(Clone, Debug)]
pub struct DiskRead {
    pub offset: u64,
    pub len: usize,
    item: usize,
    slot: u32,
    generation: u32,
    key: Vec<u8>,
}

pub enum Get {
    Miss,
    /// The bulk reply was appended to the output.
    Hit,
    Disk(DiskRead),
}

pub enum Finish {
    /// The value is at this range of the read buffer.
    Value(Range<usize>),
    Miss,
    /// The item is longer than the read: read this instead.
    Retry(DiskRead),
}

pub enum SetResult {
    Stored,
    TooLarge,
    /// No free buffer: every one is sealed and waiting for its flush.
    Busy,
    IndexFull,
}

pub struct Store {
    cfg: Config,
    index: MultiChoiceHashtable,
    bufs: Box<[Buffer]>,
    slot_gen: Box<[AtomicU32]>,
    /// Buffer index + 1 of the buffer holding the slot, or 0.
    slot_buf: Box<[AtomicU32]>,
    shards: Box<[Mutex<Option<Active>>]>,
    pool: Mutex<Pool>,
}

// SAFETY: the raw buffer pointers are owned by the store for its lifetime and
// accessed under the protocol described in the module docs.
unsafe impl Send for Store {}
unsafe impl Sync for Store {}

static NEXT_SHARD: AtomicUsize = AtomicUsize::new(0);
thread_local! {
    static SHARD: Cell<usize> = const { Cell::new(usize::MAX) };
}

fn align8(n: usize) -> usize {
    (n + 7) & !7
}

pub fn align_up(n: usize) -> usize {
    n.div_ceil(BLOCK) * BLOCK
}

fn stamp(slot: u32, generation: u32) -> u64 {
    u64::from(slot) << 32 | u64::from(generation)
}

fn location(slot: u32, off: usize) -> Location {
    Location::new(u64::from(slot) << OFF_BITS | (off as u64 >> 3))
}

fn split(loc: Location) -> (u32, usize) {
    let raw = loc.as_raw();
    (
        (raw >> OFF_BITS) as u32,
        ((raw & ((1 << OFF_BITS) - 1)) << 3) as usize,
    )
}

struct Header {
    stamp: u64,
    vlen: usize,
    klen: usize,
}

fn header(bytes: &[u8]) -> Header {
    Header {
        stamp: u64::from_le_bytes(bytes[0..8].try_into().unwrap()),
        vlen: u32::from_le_bytes(bytes[8..12].try_into().unwrap()) as usize,
        klen: u16::from_le_bytes(bytes[12..14].try_into().unwrap()) as usize,
    }
}

/// `count` segment buffers of `segment_size` bytes, from [`map_memory`].
/// Never freed. Every server uses this or [`map_memory`] itself, so the
/// segments are on the same kind of pages, already faulted in, on every arm.
pub fn alloc_segments(segment_size: usize, count: usize) -> Vec<*mut u8> {
    let base = map_memory(segment_size * count).expect("out of memory for segments");
    (0..count)
        // SAFETY: inside the mapping.
        .map(|i| unsafe { base.add(i * segment_size) })
        .collect()
}

/// `len` bytes of private anonymous memory on ordinary pages
/// (`MADV_NOHUGEPAGE` on Linux), written once so that no page is faulted in
/// during a run. Aligned to the page size, so to [`BLOCK`]. Never unmapped.
///
/// Ordinary pages because a registered region on huge pages is charged
/// wrongly to sockets by Linux before the fix to that (ringline and
/// tokio-multiring register theirs); the arms that register nothing use the
/// same pages so the memory does not differ between arms.
pub fn map_memory(len: usize) -> std::io::Result<*mut u8> {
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
        return Err(std::io::Error::last_os_error());
    }
    // SAFETY: the mapping just made.
    unsafe {
        #[cfg(target_os = "linux")]
        libc::madvise(ptr, len, libc::MADV_NOHUGEPAGE);
        std::ptr::write_bytes(ptr.cast::<u8>(), 0, len);
    }
    Ok(ptr.cast())
}

impl Store {
    /// `buffers` are `cfg.buffers` pointers to `cfg.segment_size` bytes each,
    /// aligned to [`BLOCK`], that outlive the store.
    pub fn new(cfg: Config, buffers: Vec<*mut u8>) -> Store {
        assert_eq!(buffers.len(), cfg.buffers);
        assert!(cfg.segment_size.is_multiple_of(BLOCK) && cfg.segment_size <= 1 << (OFF_BITS + 3));
        assert!(cfg.slots() < 1 << SLOT_BITS, "too many segments");
        if cfg.is_disk() {
            assert!(
                cfg.disk_segments > 2 * cfg.buffers,
                "disk_segments must exceed 2 * buffers"
            );
        }
        let slots = cfg.slots();
        let bufs: Box<[Buffer]> = buffers
            .into_iter()
            .map(|ptr| Buffer {
                ptr,
                owner: AtomicU64::new(NONE),
                writers: AtomicU32::new(0),
            })
            .collect();
        let pool = Pool {
            free: (0..cfg.buffers as u32).collect(),
            ..Pool::default()
        };
        Store {
            index: MultiChoiceHashtable::with_choices(cfg.hash_power, 3),
            bufs,
            slot_gen: (0..slots).map(|_| AtomicU32::new(0)).collect(),
            slot_buf: (0..slots).map(|_| AtomicU32::new(0)).collect(),
            shards: (0..cfg.shards.max(1)).map(|_| Mutex::new(None)).collect(),
            pool: Mutex::new(pool),
            cfg,
        }
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    fn shard(&self) -> &Mutex<Option<Active>> {
        let index = SHARD.with(|shard| {
            if shard.get() == usize::MAX {
                shard.set(NEXT_SHARD.fetch_add(1, Ordering::Relaxed));
            }
            shard.get()
        });
        &self.shards[index % self.shards.len()]
    }

    fn activate(&self, pool: &mut Pool) -> Option<Active> {
        let buf = match pool.free.pop_front() {
            Some(buf) => buf,
            None if !self.cfg.is_disk() => {
                let at = pool.filled.iter().position(|&(b, _)| {
                    self.bufs[b as usize].writers.load(Ordering::Acquire) == 0
                })?;
                pool.filled.remove(at).unwrap().0
            }
            None => return None,
        };
        let slot = if self.cfg.is_disk() {
            let slot = pool.next_slot % self.cfg.disk_segments;
            pool.next_slot += 1;
            slot as u32
        } else {
            buf
        };
        let generation = self.slot_gen[slot as usize].fetch_add(1, Ordering::AcqRel) + 1;
        let stamp = stamp(slot, generation);
        self.bufs[buf as usize]
            .owner
            .store(stamp, Ordering::Relaxed);
        // The new owner is visible before anything written into the buffer.
        fence(Ordering::Release);
        self.slot_buf[slot as usize].store(buf + 1, Ordering::Release);
        Some(Active {
            buf,
            slot,
            stamp,
            off: 0,
        })
    }

    pub fn set(&self, key: &[u8], value: &[u8]) -> SetResult {
        let len = HEADER + key.len() + value.len();
        if len > self.cfg.segment_size || key.len() > u16::MAX as usize {
            return SetResult::TooLarge;
        }
        let active = {
            let mut shard = self.shard().lock();
            let mut active = match *shard {
                Some(active) if active.off + len <= self.cfg.segment_size => active,
                _ => {
                    let mut pool = self.pool.lock();
                    if let Some(old) = shard.take() {
                        pool.filled.push_back((old.buf, old.off));
                    }
                    match self.activate(&mut pool) {
                        Some(active) => active,
                        None => return SetResult::Busy,
                    }
                }
            };
            self.bufs[active.buf as usize]
                .writers
                .fetch_add(1, Ordering::Relaxed);
            let reserved = active;
            active.off += align8(len);
            *shard = Some(active);
            reserved
        };
        let buf = &self.bufs[active.buf as usize];
        // SAFETY: [off, off + len) was reserved for this SET alone, inside the
        // segment, and the buffer is not reused while `writers` is nonzero.
        unsafe {
            let at = buf.ptr.add(active.off);
            let mut head = [0u8; HEADER];
            head[0..8].copy_from_slice(&active.stamp.to_le_bytes());
            head[8..12].copy_from_slice(&(value.len() as u32).to_le_bytes());
            head[12..14].copy_from_slice(&(key.len() as u16).to_le_bytes());
            std::ptr::copy_nonoverlapping(head.as_ptr(), at, HEADER);
            std::ptr::copy_nonoverlapping(key.as_ptr(), at.add(HEADER), key.len());
            std::ptr::copy_nonoverlapping(value.as_ptr(), at.add(HEADER + key.len()), value.len());
        }
        let result = self
            .index
            .insert(key, location(active.slot, active.off), &Verifier(self));
        buf.writers.fetch_sub(1, Ordering::Release);
        match result {
            Ok(_) => SetResult::Stored,
            Err(_) => SetResult::IndexFull,
        }
    }

    pub fn delete(&self, key: &[u8]) -> bool {
        match self.index.lookup(key, &Verifier(self)) {
            Some((loc, _)) => self.index.remove(key, loc),
            None => false,
        }
    }

    /// Looks `key` up. A hit in RAM appends the bulk reply to `out`.
    pub fn get(&self, key: &[u8], out: &mut Vec<u8>) -> Get {
        let Some((loc, _)) = self.index.lookup(key, &Verifier(self)) else {
            return Get::Miss;
        };
        let (slot, off) = split(loc);
        let resident = self.slot_buf[slot as usize].load(Ordering::Acquire);
        if resident != 0 {
            match self.read_ram(resident - 1, slot, off, key, out) {
                Some(true) => return Get::Hit,
                Some(false) => return Get::Miss,
                None => {}
            }
        }
        if !self.cfg.is_disk() {
            return Get::Miss;
        }
        let generation = self.slot_gen[slot as usize].load(Ordering::Acquire);
        let at = slot as u64 * self.cfg.segment_size as u64 + off as u64;
        let offset = at / BLOCK as u64 * BLOCK as u64;
        let item = (at - offset) as usize;
        let want = item + HEADER + key.len() + self.cfg.read_hint;
        Get::Disk(DiskRead {
            offset,
            len: self.clamp(offset, align_up(want)),
            item,
            slot,
            generation,
            key: key.to_vec(),
        })
    }

    /// A read of `len` bytes at `offset` cut at the end of its segment.
    fn clamp(&self, offset: u64, len: usize) -> usize {
        let seg = self.cfg.segment_size as u64;
        let end = (offset / seg + 1) * seg;
        len.min((end - offset) as usize)
    }

    /// `Some(hit)` if the slot was in this buffer, `None` if it has left RAM.
    fn read_ram(
        &self,
        buf: u32,
        slot: u32,
        off: usize,
        key: &[u8],
        out: &mut Vec<u8>,
    ) -> Option<bool> {
        let buffer = &self.bufs[buf as usize];
        let owner = buffer.owner.load(Ordering::Acquire);
        if owner == NONE || (owner >> 32) as u32 != slot {
            return None;
        }
        let seg = self.cfg.segment_size;
        if off + HEADER > seg {
            return Some(false);
        }
        // SAFETY: inside the segment. A concurrent reuse is detected below.
        let bytes = unsafe { std::slice::from_raw_parts(buffer.ptr.add(off), seg - off) };
        let head = header(bytes);
        if head.stamp != owner
            || head.klen != key.len()
            || HEADER + head.klen + head.vlen > bytes.len()
        {
            return Some(false);
        }
        if &bytes[HEADER..HEADER + head.klen] != key {
            return Some(false);
        }
        let start = out.len();
        bulk(
            &bytes[HEADER + head.klen..HEADER + head.klen + head.vlen],
            out,
        );
        fence(Ordering::Acquire);
        if buffer.owner.load(Ordering::Relaxed) != owner {
            out.truncate(start);
            return Some(false);
        }
        Some(true)
    }

    /// Checks a completed direct read. `buf` holds the bytes read.
    pub fn finish_disk(&self, read: &DiskRead, buf: &[u8]) -> Finish {
        self.finish_disk_parts(read, buf, buf.len())
    }

    /// Checks a completed direct read that landed in several buffers.
    /// `first` is the start of what was read, holding at least the item's
    /// header and key, and `filled` the total bytes read. The value range
    /// returned is in the concatenation of the buffers.
    pub fn finish_disk_parts(&self, read: &DiskRead, first: &[u8], filled: usize) -> Finish {
        if first.len() < read.item + HEADER {
            return Finish::Miss;
        }
        let head = header(&first[read.item..]);
        if head.stamp != stamp(read.slot, read.generation) || head.klen != read.key.len() {
            return Finish::Miss;
        }
        let end = read.item + HEADER + head.klen + head.vlen;
        if end > filled {
            let len = self.clamp(read.offset, align_up(end));
            if len <= filled {
                return Finish::Miss;
            }
            return Finish::Retry(DiskRead {
                len,
                ..read.clone()
            });
        }
        let key_at = read.item + HEADER;
        if first.len() < key_at + head.klen || first[key_at..key_at + head.klen] != read.key[..] {
            return Finish::Miss;
        }
        fence(Ordering::Acquire);
        if self.slot_gen[read.slot as usize].load(Ordering::Acquire) != read.generation {
            return Finish::Miss;
        }
        Finish::Value(key_at + head.klen..end)
    }

    /// A sealed buffer with no SET still writing into it, if any.
    pub fn take_flush(&self) -> Option<Flush> {
        if !self.cfg.is_disk() {
            return None;
        }
        let mut pool = self.pool.lock();
        let &(buf, fill) = pool.filled.front()?;
        let buffer = &self.bufs[buf as usize];
        if buffer.writers.load(Ordering::Acquire) != 0 {
            return None;
        }
        pool.filled.pop_front();
        let slot = (buffer.owner.load(Ordering::Relaxed) >> 32) as u32;
        Some(Flush {
            ptr: buffer.ptr,
            len: align_up(fill.max(1)),
            offset: slot as u64 * self.cfg.segment_size as u64,
            buf,
            slot,
        })
    }

    /// The flush has reached the device: reads of its slot go there now, and
    /// the buffer is free.
    pub fn flush_done(&self, flush: Flush) {
        self.slot_buf[flush.slot as usize].store(0, Ordering::Release);
        self.bufs[flush.buf as usize]
            .owner
            .store(NONE, Ordering::Release);
        self.pool.lock().free.push_back(flush.buf);
    }
}

struct Verifier<'a>(&'a Store);

impl KeyVerifier for Verifier<'_> {
    fn verify(&self, key: &[u8], loc: Location, _allow_deleted: bool) -> bool {
        let store = self.0;
        let (slot, off) = split(loc);
        let Some(resident) = store.slot_buf.get(slot as usize) else {
            return false;
        };
        let resident = resident.load(Ordering::Acquire);
        if resident != 0 {
            let buffer = &store.bufs[resident as usize - 1];
            let owner = buffer.owner.load(Ordering::Acquire);
            if owner != NONE && (owner >> 32) as u32 == slot {
                let seg = store.cfg.segment_size;
                if off + HEADER + key.len() > seg {
                    return false;
                }
                // SAFETY: inside the segment; a stale read only gives a wrong
                // answer about a location that is being reused.
                let bytes =
                    unsafe { std::slice::from_raw_parts(buffer.ptr.add(off), HEADER + key.len()) };
                let head = header(bytes);
                return head.stamp == owner && head.klen == key.len() && &bytes[HEADER..] == key;
            }
        }
        // On the device: the 12-bit tag match is all there is without a read.
        // A false match is caught by the key check after the read.
        store.cfg.is_disk()
    }
}

/// Appends `$<len>\r\n<value>\r\n`.
pub fn bulk(value: &[u8], out: &mut Vec<u8>) {
    bulk_header(value.len(), out);
    out.extend_from_slice(value);
    out.extend_from_slice(b"\r\n");
}

/// Appends `$<len>\r\n`.
pub fn bulk_header(len: usize, out: &mut Vec<u8>) {
    out.push(b'$');
    let mut digits = [0u8; 20];
    let mut n = len;
    let mut i = digits.len();
    loop {
        i -= 1;
        digits[i] = b'0' + (n % 10) as u8;
        n /= 10;
        if n == 0 {
            break;
        }
    }
    out.extend_from_slice(&digits[i..]);
    out.extend_from_slice(b"\r\n");
}

#[cfg(test)]
mod tests {
    use super::*;

    fn store(disk_segments: usize, buffers: usize) -> Store {
        let cfg = Config {
            segment_size: 64 * 1024,
            buffers,
            disk_segments,
            hash_power: 10,
            shards: 1,
            read_hint: 256,
        };
        let bufs = alloc_segments(cfg.segment_size, cfg.buffers);
        Store::new(cfg, bufs)
    }

    fn get(store: &Store, key: &[u8]) -> Option<Vec<u8>> {
        let mut out = Vec::new();
        match store.get(key, &mut out) {
            Get::Hit => Some(out),
            Get::Miss => None,
            Get::Disk(_) => panic!("disk read in memory mode"),
        }
    }

    #[test]
    fn memory_round_trip_and_fifo_eviction() {
        let s = store(0, 4);
        assert!(matches!(s.set(b"a", b"hello"), SetResult::Stored));
        assert_eq!(get(&s, b"a").unwrap(), b"$5\r\nhello\r\n");
        assert!(get(&s, b"b").is_none());
        // 4 segments of 64 KiB; 8 KiB values: ~7 per segment. Write enough to
        // wrap the FIFO and lose the first key.
        let value = vec![7u8; 8192];
        for i in 0..64u32 {
            assert!(matches!(s.set(&i.to_le_bytes(), &value), SetResult::Stored));
        }
        assert!(get(&s, b"a").is_none(), "evicted by reuse");
        assert!(get(&s, &63u32.to_le_bytes()).is_some());
        assert!(s.delete(&63u32.to_le_bytes()));
        assert!(get(&s, &63u32.to_le_bytes()).is_none());
    }

    #[test]
    fn disk_flush_and_read_plan() {
        let s = store(16, 2);
        let mut device = vec![0u8; 16 * 64 * 1024];
        let value = vec![9u8; 20000];
        let mut flushed = 0;
        for i in 0..20u32 {
            loop {
                match s.set(&i.to_le_bytes(), &value) {
                    SetResult::Stored => break,
                    SetResult::Busy => {
                        let f = s.take_flush().expect("a sealed buffer");
                        // SAFETY: valid until flush_done.
                        let bytes = unsafe { std::slice::from_raw_parts(f.ptr, f.len) };
                        device[f.offset as usize..f.offset as usize + f.len].copy_from_slice(bytes);
                        s.flush_done(f);
                        flushed += 1;
                    }
                    _ => panic!(),
                }
            }
        }
        assert!(flushed > 0);
        // Key 0 was flushed: its read is planned, and a short hint retries.
        let mut out = Vec::new();
        let Get::Disk(read) = s.get(&0u32.to_le_bytes(), &mut out) else {
            panic!("expected a disk read")
        };
        let mut read = read;
        let range = loop {
            let at = read.offset as usize;
            match s.finish_disk(&read, &device[at..at + read.len]) {
                Finish::Value(range) => break range,
                Finish::Retry(next) => read = next,
                Finish::Miss => panic!("miss"),
            }
        };
        let at = read.offset as usize;
        assert_eq!(&device[at..at + read.len][range], &value[..]);
        // The last key is still in RAM.
        assert!(matches!(s.get(&19u32.to_le_bytes(), &mut out), Get::Hit));
    }
}

//! Buffers aligned to [`BLOCK`] for direct reads, recycled through a pool so
//! a large GET does not map and fault fresh memory each time.

use std::ptr::NonNull;

use parking_lot::Mutex;

use crate::store::{BLOCK, align_up};

/// `cap` bytes aligned to [`BLOCK`], of which the first `len` are filled.
pub struct AlignedBuf {
    ptr: NonNull<u8>,
    cap: usize,
    len: usize,
}

// SAFETY: owns its allocation.
unsafe impl Send for AlignedBuf {}
unsafe impl Sync for AlignedBuf {}

impl AlignedBuf {
    pub fn new(cap: usize) -> AlignedBuf {
        let cap = align_up(cap.max(BLOCK));
        let layout = std::alloc::Layout::from_size_align(cap, BLOCK).unwrap();
        // SAFETY: nonzero size.
        let ptr = unsafe { std::alloc::alloc(layout) };
        AlignedBuf {
            ptr: NonNull::new(ptr).expect("out of memory"),
            cap,
            len: 0,
        }
    }

    pub fn capacity(&self) -> usize {
        self.cap
    }

    pub fn len(&self) -> usize {
        self.len
    }

    pub fn is_empty(&self) -> bool {
        self.len == 0
    }

    /// # Safety
    /// The first `len` bytes must have been written.
    pub unsafe fn set_len(&mut self, len: usize) {
        assert!(len <= self.cap);
        self.len = len;
    }

    pub fn as_ptr(&self) -> *const u8 {
        self.ptr.as_ptr()
    }

    pub fn as_mut_ptr(&mut self) -> *mut u8 {
        self.ptr.as_ptr()
    }

    /// The whole capacity, for a read to fill.
    pub fn spare(&mut self) -> &mut [u8] {
        // SAFETY: the allocation is `cap` bytes. Its contents are whatever a
        // previous user left, which a read overwrites; u8 has no invalid
        // values.
        unsafe { std::slice::from_raw_parts_mut(self.ptr.as_ptr(), self.cap) }
    }
}

impl std::ops::Deref for AlignedBuf {
    type Target = [u8];
    fn deref(&self) -> &[u8] {
        // SAFETY: the first `len` bytes are initialized.
        unsafe { std::slice::from_raw_parts(self.ptr.as_ptr(), self.len) }
    }
}

impl Drop for AlignedBuf {
    fn drop(&mut self) {
        let layout = std::alloc::Layout::from_size_align(self.cap, BLOCK).unwrap();
        // SAFETY: allocated with this layout.
        unsafe { std::alloc::dealloc(self.ptr.as_ptr(), layout) };
    }
}

/// Free buffers, reused when large enough.
#[derive(Default)]
pub struct BufPool {
    free: Mutex<Vec<AlignedBuf>>,
}

impl BufPool {
    pub fn take(&self, len: usize) -> AlignedBuf {
        let mut free = self.free.lock();
        if let Some(at) = free.iter().position(|b| b.cap >= len) {
            let mut buf = free.swap_remove(at);
            buf.len = 0;
            return buf;
        }
        drop(free);
        AlignedBuf::new(len)
    }

    pub fn give(&self, buf: AlignedBuf) {
        let mut free = self.free.lock();
        if free.len() < 1024 {
            free.push(buf);
        }
    }
}

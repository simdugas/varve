//! Storage backend trait and its O_DIRECT-file and in-memory
//! implementations (ADR 0007, ADR 0008, ADR 0014).
//!
//! A backend is one topic directory of segment and index files. Everything
//! the log does to a disk goes through it, so the crash-injection harness
//! can substitute a simulated disk (ADR 0014).
//!
//! Buffers are passed by ownership, as io_uring requires, using monoio's
//! buffer traits. Every backend enforces the O_DIRECT rule (ADR 0007): the
//! position, the length and the buffer's memory address of every read and
//! write are multiples of [`Backend::block_size`], or the call fails with
//! [`io::ErrorKind::InvalidInput`]. [`AlignedBuf`](super::AlignedBuf)
//! provides such memory.

use std::cell::RefCell;
use std::collections::BTreeMap;
use std::io;
use std::rc::Rc;

use monoio::BufResult;
use monoio::buf::{IoBuf, IoBufMut};

/// One topic directory.
///
/// Futures are not `Send`: each topic belongs to one thread-per-core
/// runtime (ADR 0003).
#[allow(async_fn_in_trait)]
pub trait Backend {
    type File: BackendFile;

    /// I/O alignment unit in bytes: a power of two.
    fn block_size(&self) -> usize;

    async fn list(&self) -> io::Result<Vec<String>>;

    /// Creates a new file pre-allocated to `len` zero bytes (`fallocate`).
    /// Fails with [`io::ErrorKind::AlreadyExists`] if the name is taken. The
    /// new name is durable only after [`Backend::sync_dir`].
    async fn create(&self, name: &str, len: u64) -> io::Result<Self::File>;

    async fn open(&self, name: &str) -> io::Result<Self::File>;

    /// Removes a file. Durable only after [`Backend::sync_dir`].
    async fn remove(&self, name: &str) -> io::Result<()>;

    /// Makes creations and removals durable (`fsync` of the directory).
    async fn sync_dir(&self) -> io::Result<()>;
}

#[allow(async_fn_in_trait)]
#[allow(clippy::len_without_is_empty)]
pub trait BackendFile {
    async fn len(&self) -> io::Result<u64>;

    /// Fills all of `buf` (up to its capacity) from `pos`. Reading past the
    /// end of the file is an [`io::ErrorKind::UnexpectedEof`] error.
    async fn read_exact_at<T: IoBufMut>(&self, buf: T, pos: u64) -> BufResult<(), T>;

    /// Writes all of `buf` at `pos`, extending the file if needed.
    async fn write_all_at<T: IoBuf>(&self, buf: T, pos: u64) -> BufResult<(), T>;

    /// Makes previous writes and length changes durable (`fdatasync`).
    async fn sync_data(&self) -> io::Result<()>;

    /// Truncates or extends the file. Durable after [`BackendFile::sync_data`].
    async fn set_len(&self, len: u64) -> io::Result<()>;
}

pub(crate) fn check_aligned(block: usize, pos: u64, len: usize, mem: *const u8) -> io::Result<()> {
    let b = block as u64;
    if !pos.is_multiple_of(b)
        || !(len as u64).is_multiple_of(b)
        || !(mem as usize).is_multiple_of(block)
    {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("unaligned I/O: position {pos}, length {len}, memory {mem:p}, block {block}"),
        ));
    }
    Ok(())
}

pub fn io_buf_bytes<T: IoBuf>(buf: &T) -> &[u8] {
    // SAFETY: `IoBuf` guarantees `read_ptr` points to `bytes_init`
    // initialized bytes that stay valid while `buf` is borrowed.
    unsafe { std::slice::from_raw_parts(buf.read_ptr(), buf.bytes_init()) }
}

/// Fills an owned I/O buffer to its full capacity from `src` and marks the
/// bytes initialized.
///
/// # Panics
/// If `src` is shorter than the buffer's capacity.
pub fn io_buf_fill<T: IoBufMut>(buf: &mut T, src: &[u8]) {
    let total = buf.bytes_total();
    assert!(src.len() >= total, "source shorter than the buffer");
    // SAFETY: `IoBufMut` guarantees `write_ptr` is valid for `bytes_total`
    // bytes, and `src` holds at least that many. The regions can't overlap:
    // `buf` is owned and `src` is a shared borrow of something else.
    unsafe {
        std::ptr::copy_nonoverlapping(src.as_ptr(), buf.write_ptr(), total);
        buf.set_init(total);
    }
}

pub fn io_buf_zeroed<T: IoBufMut>(buf: &mut T) -> &mut [u8] {
    let total = buf.bytes_total();
    // SAFETY: `IoBufMut` guarantees `write_ptr` is valid for `bytes_total`
    // bytes. They are initialized (zeroed) before the slice is made, and
    // the slice borrows `buf` mutably, so nothing else can touch them.
    unsafe {
        std::ptr::write_bytes(buf.write_ptr(), 0, total);
        buf.set_init(total);
        std::slice::from_raw_parts_mut(buf.write_ptr(), total)
    }
}

#[derive(Debug, Clone)]
pub struct MemoryBackend {
    block_size: usize,
    files: Rc<RefCell<BTreeMap<String, Rc<RefCell<MemFileData>>>>>,
}

#[derive(Debug, Default)]
struct MemFileData {
    len: u64,
    data: Vec<u8>,
}

#[derive(Debug, Clone)]
pub struct MemoryFile {
    block: usize,
    data: Rc<RefCell<MemFileData>>,
}

impl MemoryBackend {
    /// An empty directory with the given block size (a power of two).
    ///
    /// # Panics
    /// If `block_size` is not a power of two.
    pub fn new(block_size: usize) -> Self {
        assert!(
            block_size.is_power_of_two(),
            "block size must be a power of two"
        );
        MemoryBackend {
            block_size,
            files: Rc::default(),
        }
    }
}

impl Backend for MemoryBackend {
    type File = MemoryFile;

    fn block_size(&self) -> usize {
        self.block_size
    }

    async fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.files.borrow().keys().cloned().collect())
    }

    async fn create(&self, name: &str, len: u64) -> io::Result<MemoryFile> {
        let mut files = self.files.borrow_mut();
        if files.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let data = Rc::new(RefCell::new(MemFileData {
            len,
            data: Vec::new(),
        }));
        files.insert(name.to_owned(), Rc::clone(&data));
        Ok(MemoryFile {
            block: self.block_size,
            data,
        })
    }

    async fn open(&self, name: &str) -> io::Result<MemoryFile> {
        let files = self.files.borrow();
        let data = files.get(name).ok_or(io::ErrorKind::NotFound)?;
        Ok(MemoryFile {
            block: self.block_size,
            data: Rc::clone(data),
        })
    }

    async fn remove(&self, name: &str) -> io::Result<()> {
        match self.files.borrow_mut().remove(name) {
            Some(_) => Ok(()),
            None => Err(io::ErrorKind::NotFound.into()),
        }
    }

    async fn sync_dir(&self) -> io::Result<()> {
        Ok(())
    }
}

impl MemoryFile {
    pub(crate) fn take_data(&self) -> Vec<u8> {
        let mut f = self.data.borrow_mut();
        f.len = 0;
        std::mem::take(&mut f.data)
    }
}

impl BackendFile for MemoryFile {
    async fn len(&self) -> io::Result<u64> {
        Ok(self.data.borrow().len)
    }

    async fn read_exact_at<T: IoBufMut>(&self, mut buf: T, pos: u64) -> BufResult<(), T> {
        let want = buf.bytes_total();
        if let Err(e) = check_aligned(self.block, pos, want, buf.write_ptr().cast_const()) {
            return (Err(e), buf);
        }
        let f = self.data.borrow();
        let Some(end) = pos.checked_add(want as u64).filter(|&e| e <= f.len) else {
            return (Err(io::ErrorKind::UnexpectedEof.into()), buf);
        };
        let have = f.data.len() as u64;
        let dst = io_buf_zeroed(&mut buf);
        if pos < have {
            let stop = end.min(have);
            dst[..(stop - pos) as usize].copy_from_slice(&f.data[pos as usize..stop as usize]);
        }
        (Ok(()), buf)
    }

    async fn write_all_at<T: IoBuf>(&self, buf: T, pos: u64) -> BufResult<(), T> {
        if let Err(e) = check_aligned(self.block, pos, buf.bytes_init(), buf.read_ptr()) {
            return (Err(e), buf);
        }
        let mut f = self.data.borrow_mut();
        let src = io_buf_bytes(&buf);
        let start = pos as usize;
        let end = start + src.len();
        let have = f.data.len().clamp(start, end);
        if have > start {
            f.data[start..have].copy_from_slice(&src[..have - start]);
        }
        if end > have {
            let want = end.max(f.len as usize);
            if f.data.capacity() < want {
                let more = want - f.data.len();
                f.data.reserve_exact(more);
            }
            let gap_end = start.max(f.data.len());
            f.data.resize(gap_end, 0);
            f.data.extend_from_slice(&src[have - start..]);
        }
        f.len = f.len.max(end as u64);
        (Ok(()), buf)
    }

    async fn sync_data(&self) -> io::Result<()> {
        Ok(())
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        let mut f = self.data.borrow_mut();
        f.len = len;
        let keep = f.data.len().min(len as usize);
        f.data.truncate(keep);
        Ok(())
    }
}

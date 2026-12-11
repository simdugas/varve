use std::ffi::CStr;
use std::fmt;
use std::io;
use std::os::fd::{AsRawFd, BorrowedFd, OwnedFd};
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

use monoio::BufResult;
use monoio::buf::{IoBuf, IoBufMut};
use monoio::fs::{File, OpenOptions};

use super::backend::{Backend, BackendFile, check_aligned};
use super::segment::{index_name, log_name, parse_log_name};

const PROBE: &str = ".odirect-probe";

const MIN_BLOCK: usize = 4096;

pub struct FileBackend {
    dir: PathBuf,
    dir_file: File,
    block: usize,
}

pub struct FsFile {
    file: File,
    block: usize,
}

impl fmt::Debug for FileBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FileBackend")
            .field("dir", &self.dir)
            .field("block", &self.block)
            .finish()
    }
}

impl fmt::Debug for FsFile {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("FsFile")
            .field("fd", &self.file.as_raw_fd())
            .finish()
    }
}

impl FileBackend {
    /// Opens a topic directory, creating it if needed. Probes the
    /// filesystem: fails with [`io::ErrorKind::Unsupported`] if it can't
    /// do O_DIRECT (tmpfs on older kernels, some network filesystems), and
    /// takes the block size from `statx` (ADR 0007).
    pub async fn open(dir: impl AsRef<Path>) -> io::Result<FileBackend> {
        let dir = dir.as_ref().to_path_buf();
        std::fs::create_dir_all(&dir)?;
        let block = probe_block_size(&dir)?;
        let dir_file = File::from_std(std::fs::File::open(&dir)?)?;
        Ok(FileBackend {
            dir,
            dir_file,
            block,
        })
    }

    pub(crate) fn dir(&self) -> &Path {
        &self.dir
    }

    async fn open_file(&self, name: &str, create_new: bool) -> io::Result<FsFile> {
        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .create_new(create_new)
            .custom_flags(libc::O_DIRECT)
            .open(self.dir.join(name))
            .await?;
        Ok(FsFile {
            file,
            block: self.block,
        })
    }
}

/// Creates a probe file with `O_DIRECT` and derives the block size from
/// its `statx`: the direct-I/O alignment where the kernel reports it
/// (`STATX_DIOALIGN`, Linux 6.1+), the preferred I/O size otherwise, and
/// never under 4 KiB.
fn probe_block_size(dir: &Path) -> io::Result<usize> {
    let path = dir.join(PROBE);
    let unsupported = |why: &str| {
        io::Error::new(
            io::ErrorKind::Unsupported,
            format!("{}: no O_DIRECT support ({why})", dir.display()),
        )
    };
    let file = std::fs::OpenOptions::new()
        .read(true)
        .write(true)
        .create(true)
        .truncate(true)
        .custom_flags(libc::O_DIRECT)
        .open(&path)
        .map_err(|e| match e.raw_os_error() {
            Some(libc::EINVAL) => unsupported("open with O_DIRECT failed"),
            _ => e,
        })?;
    let stx = statx(&file);
    drop(file);
    std::fs::remove_file(&path)?;
    let stx = stx?;
    let block = if stx.stx_mask & libc::STATX_DIOALIGN != 0 {
        if stx.stx_dio_offset_align == 0 {
            return Err(unsupported("statx reports no direct I/O alignment"));
        }
        MIN_BLOCK
            .max(stx.stx_dio_offset_align as usize)
            .max(stx.stx_dio_mem_align as usize)
    } else {
        MIN_BLOCK.max(stx.stx_blksize as usize)
    };
    Ok(block.next_power_of_two())
}

fn statx(file: &std::fs::File) -> io::Result<libc::statx> {
    // SAFETY: `statx` is plain old data; all zeros is a valid value.
    let mut stx: libc::statx = unsafe { std::mem::zeroed() };
    let empty: &CStr = c"";
    // SAFETY: the fd is open for the duration of the call, the path is a
    // valid C string, and `stx` is a valid, writable `statx`.
    let rc = unsafe {
        libc::statx(
            file.as_raw_fd(),
            empty.as_ptr(),
            libc::AT_EMPTY_PATH,
            libc::STATX_BASIC_STATS | libc::STATX_DIOALIGN,
            &mut stx,
        )
    };
    if rc != 0 {
        return Err(io::Error::last_os_error());
    }
    Ok(stx)
}

impl Backend for FileBackend {
    type File = FsFile;

    fn block_size(&self) -> usize {
        self.block
    }

    async fn list(&self) -> io::Result<Vec<String>> {
        let mut names = Vec::new();
        for entry in std::fs::read_dir(&self.dir)? {
            let entry = entry?;
            if let Ok(name) = entry.file_name().into_string()
                && name != PROBE
                && entry.file_type()?.is_file()
            {
                names.push(name);
            }
        }
        Ok(names)
    }

    async fn create(&self, name: &str, len: u64) -> io::Result<FsFile> {
        let f = self.open_file(name, true).await?;
        if len > 0 {
            let len = libc::off_t::try_from(len).map_err(|_| io::ErrorKind::InvalidInput)?;
            // SAFETY: the fd is open; `fallocate` only reads its arguments.
            let rc = unsafe { libc::fallocate(f.file.as_raw_fd(), 0, 0, len) };
            if rc != 0 {
                let e = io::Error::last_os_error();
                drop(f);
                let _ = std::fs::remove_file(self.dir.join(name));
                return Err(e);
            }
        }
        Ok(f)
    }

    async fn open(&self, name: &str) -> io::Result<FsFile> {
        self.open_file(name, false).await
    }

    async fn remove(&self, name: &str) -> io::Result<()> {
        std::fs::remove_file(self.dir.join(name))
    }

    async fn sync_dir(&self) -> io::Result<()> {
        self.dir_file.sync_all().await
    }
}

impl FsFile {
    pub(crate) fn dup_fd(&self) -> io::Result<OwnedFd> {
        // SAFETY: the descriptor is open for as long as `self` lives, which
        // covers the borrow.
        unsafe { BorrowedFd::borrow_raw(self.file.as_raw_fd()) }.try_clone_to_owned()
    }
}

impl BackendFile for FsFile {
    async fn len(&self) -> io::Result<u64> {
        Ok(self.file.metadata().await?.len())
    }

    async fn read_exact_at<T: IoBufMut>(&self, mut buf: T, pos: u64) -> BufResult<(), T> {
        let (len, mem) = (buf.bytes_total(), buf.write_ptr().cast_const());
        if let Err(e) = check_aligned(self.block, pos, len, mem) {
            return (Err(e), buf);
        }
        self.file.read_exact_at(buf, pos).await
    }

    async fn write_all_at<T: IoBuf>(&self, buf: T, pos: u64) -> BufResult<(), T> {
        if let Err(e) = check_aligned(self.block, pos, buf.bytes_init(), buf.read_ptr()) {
            return (Err(e), buf);
        }
        self.file.write_all_at(buf, pos).await
    }

    async fn sync_data(&self) -> io::Result<()> {
        self.file.sync_data().await
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        let len = libc::off_t::try_from(len).map_err(|_| io::ErrorKind::InvalidInput)?;
        // SAFETY: the fd is open; `ftruncate` only reads its arguments.
        let rc = unsafe { libc::ftruncate(self.file.as_raw_fd(), len) };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

fn segment_bases(dir: &Path) -> io::Result<Vec<u64>> {
    let mut bases = Vec::new();
    for entry in std::fs::read_dir(dir)? {
        if let Some(base) = entry?.file_name().to_str().and_then(parse_log_name) {
            bases.push(base);
        }
    }
    bases.sort_unstable();
    Ok(bases)
}

pub(crate) fn has_segments(dir: &Path) -> io::Result<bool> {
    Ok(!segment_bases(dir)?.is_empty())
}

pub(crate) fn remove_log_dir(dir: &Path) -> io::Result<()> {
    let sync_dir = || std::fs::File::open(dir).and_then(|d| d.sync_all());
    for base in segment_bases(dir)? {
        match std::fs::remove_file(dir.join(index_name(base))) {
            Err(e) if e.kind() != io::ErrorKind::NotFound => return Err(e),
            _ => {}
        }
        std::fs::remove_file(dir.join(log_name(base)))?;
        sync_dir()?;
    }
    for entry in std::fs::read_dir(dir)? {
        std::fs::remove_file(entry?.path())?;
    }
    std::fs::remove_dir(dir)
}

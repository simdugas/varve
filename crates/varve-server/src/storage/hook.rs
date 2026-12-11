use std::fmt;
use std::io;
use std::path::Path;
use std::sync::Arc;

/// One topic directory of hooked storage. See [`Backend`](super::Backend)
/// for what each call means.
pub trait HookDir: fmt::Debug + Send + Sync {
    fn block_size(&self) -> usize;
    fn list(&self) -> io::Result<Vec<String>>;
    /// Creates a new file pre-allocated to `len` zero bytes.
    fn create(&self, name: &str, len: u64) -> io::Result<Box<dyn HookFile>>;
    fn open(&self, name: &str) -> io::Result<Box<dyn HookFile>>;
    fn remove(&self, name: &str) -> io::Result<()>;
    fn sync_dir(&self) -> io::Result<()>;
}

/// An open file of a [`HookDir`]. See
/// [`BackendFile`](super::BackendFile) for what each call means.
#[allow(clippy::len_without_is_empty)]
pub trait HookFile: fmt::Debug + Send {
    fn len(&self) -> io::Result<u64>;
    fn read_exact_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()>;
    fn write_all_at(&self, buf: &[u8], pos: u64) -> io::Result<()>;
    fn sync_data(&self) -> io::Result<()>;
    fn set_len(&self, len: u64) -> io::Result<()>;
}

type OpenDir = dyn Fn(&Path) -> io::Result<Arc<dyn HookDir>> + Send + Sync;

/// Hooked storage for a whole server: a function from directory paths to
/// [`HookDir`]s, called once per log at startup. It replaces only the
/// durable modes' files; `memory` mode keeps its in-memory segments.
/// The `__offsets` logs of removed cores (ADR 0011) aren't looked for.
#[derive(Clone)]
pub struct StorageHook(Arc<OpenDir>);

impl StorageHook {
    pub fn new(
        open: impl Fn(&Path) -> io::Result<Arc<dyn HookDir>> + Send + Sync + 'static,
    ) -> Self {
        StorageHook(Arc::new(open))
    }

    pub(crate) fn open(&self, dir: &Path) -> io::Result<Arc<dyn HookDir>> {
        (self.0)(dir)
    }
}

impl fmt::Debug for StorageHook {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("StorageHook")
    }
}

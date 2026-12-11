use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::io;
use std::path::Path;
use std::sync::{Arc, Mutex, MutexGuard};

use monoio::BufResult;
use monoio::buf::{IoBuf, IoBufMut};
use varve_server::storage::backend::{Backend, BackendFile, io_buf_bytes, io_buf_zeroed};
use varve_server::storage::{HookDir, HookFile, StorageHook};

use super::Rng;

#[derive(Debug, Clone)]
pub struct SimDisk {
    st: Arc<Mutex<State>>,
    dir: String,
}

pub type Judge = Arc<dyn Fn(&str, &[(&str, &[u8])]) -> Option<String> + Send + Sync>;

#[derive(Debug, Clone)]
pub struct Removal {
    pub name: String,
    pub listing: Vec<String>,
}

#[derive(Default)]
struct Judges(BTreeMap<String, Judge>);

impl std::fmt::Debug for Judges {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_set().entries(self.0.keys()).finish()
    }
}

#[derive(Debug)]
struct State {
    block: usize,
    next_id: u64,
    dirs: BTreeMap<String, Dir>,
    files: HashMap<u64, FileState>,
    violations: Vec<String>,
    events: u64,
    cut_at: Option<u64>,
    fail_at: Option<u64>,
    reads: u64,
    judges: Judges,
    removals: BTreeMap<String, Vec<Removal>>,
    yielding: bool,
}

#[derive(Debug, Default, Clone)]
struct Dir {
    names: BTreeMap<String, u64>,
    durable: BTreeMap<String, u64>,
}

#[derive(Debug, Default)]
struct FileState {
    data: Vec<u8>,
    durable: Vec<u8>,
    synced: BTreeSet<usize>,
    pending: BTreeSet<usize>,
    len_dirty: bool,
}

#[derive(Debug, Clone)]
pub struct SimFile {
    st: Arc<Mutex<State>>,
    id: u64,
}

fn lock(st: &Mutex<State>) -> MutexGuard<'_, State> {
    st.lock().unwrap_or_else(|e| e.into_inner())
}

impl SimDisk {
    pub fn new(block: usize) -> Self {
        let mut dirs = BTreeMap::new();
        dirs.insert(String::new(), Dir::default());
        SimDisk {
            st: Arc::new(Mutex::new(State {
                block,
                next_id: 0,
                dirs,
                files: HashMap::new(),
                violations: Vec::new(),
                events: 0,
                cut_at: None,
                fail_at: None,
                reads: 0,
                judges: Judges::default(),
                removals: BTreeMap::new(),
                yielding: false,
            })),
            dir: String::new(),
        }
    }

    pub fn subdir(&self, path: &str) -> SimDisk {
        lock(&self.st).dirs.entry(path.to_owned()).or_default();
        SimDisk {
            st: Arc::clone(&self.st),
            dir: path.to_owned(),
        }
    }

    pub fn durable_contains(&self, needle: &[u8]) -> bool {
        let st = self.state();
        let holds = |f: &FileState| {
            let Some((&first, _)) = needle.split_first() else {
                return true;
            };
            let d = &f.durable;
            (0..d.len().saturating_sub(needle.len() - 1))
                .any(|i| d[i] == first && d[i..].starts_with(needle))
        };
        st.dirs[&self.dir]
            .names
            .values()
            .any(|id| holds(&st.files[id]))
            || st.files.values().any(holds)
    }

    pub fn judge_removals(
        &self,
        judge: impl Fn(&str, &[(&str, &[u8])]) -> Option<String> + Send + Sync + 'static,
    ) {
        self.state()
            .judges
            .0
            .insert(self.dir.clone(), Arc::new(judge));
    }

    pub fn removals(&self) -> Vec<Removal> {
        self.state()
            .removals
            .get(&self.dir)
            .cloned()
            .unwrap_or_default()
    }

    pub fn hook(&self) -> StorageHook {
        let disk = self.clone();
        StorageHook::new(move |p: &Path| {
            Ok(Arc::new(disk.subdir(&p.display().to_string())) as Arc<dyn HookDir>)
        })
    }

    fn state(&self) -> MutexGuard<'_, State> {
        lock(&self.st)
    }

    pub fn violations(&self) -> Vec<String> {
        self.state().violations.clone()
    }

    #[track_caller]
    pub fn assert_no_violations(&self) {
        let v = self.violations();
        assert!(v.is_empty(), "simulated disk invariant violations: {v:#?}");
    }

    pub fn cut_power_after(&self, events: u64) {
        let mut st = self.state();
        st.cut_at = Some(st.events + events);
    }

    pub fn fail_once_after(&self, events: u64) {
        let mut st = self.state();
        st.fail_at = Some(st.events + events);
    }

    pub fn cut_power(&self) {
        let mut st = self.state();
        let now = st.events;
        st.cut_at = Some(st.cut_at.map_or(now, |at| at.min(now)));
    }

    pub fn set_yielding(&self, on: bool) {
        self.state().yielding = on;
    }

    pub fn events(&self) -> u64 {
        self.state().events
    }

    pub fn reads(&self) -> u64 {
        self.state().reads
    }

    pub fn names(&self) -> Vec<String> {
        self.state().dirs[&self.dir].names.keys().cloned().collect()
    }

    pub fn pending_blocks(&self) -> Vec<(String, usize)> {
        let st = self.state();
        let mut out = Vec::new();
        for (name, id) in &st.dirs[&self.dir].names {
            for &b in &st.files[id].pending {
                out.push((name.clone(), b));
            }
        }
        out
    }

    pub fn crash_with(&self, mut keep: impl FnMut(&str, usize) -> bool) {
        let mut st = self.state();
        let block = st.block;
        let durable: Vec<(String, u64)> = st
            .dirs
            .values()
            .flat_map(|d| d.durable.iter().map(|(n, id)| (n.clone(), *id)))
            .collect();
        for (name, id) in &durable {
            let f = st.files.get_mut(id).expect("durable file exists");
            for b in std::mem::take(&mut f.pending) {
                if !keep(name, b) {
                    continue;
                }
                let start = b * block;
                let end = (start + block).min(f.data.len());
                if start >= end {
                    continue;
                }
                if f.durable.len() < end {
                    f.durable.resize(end, 0);
                }
                f.durable[start..end].copy_from_slice(&f.data[start..end]);
                f.synced.remove(&b);
            }
            f.data = f.durable.clone();
            f.len_dirty = false;
        }
        st.files
            .retain(|id, _| durable.iter().any(|(_, d)| d == id));
        for d in st.dirs.values_mut() {
            d.names = d.durable.clone();
        }
        let State { dirs, removals, .. } = &mut *st;
        for (dir, list) in removals.iter_mut() {
            list.retain(|r| !dirs[dir].names.contains_key(&r.name));
        }
        st.cut_at = None;
    }

    pub fn crash(&self) {
        self.crash_with(|_, _| false);
    }

    pub fn crash_random(&self, rng: &mut Rng) {
        self.crash_with(|_, _| rng.chance(1, 2));
    }

    fn file_id(st: &State, dir: &str, name: &str) -> u64 {
        st.dirs[dir].names[name]
    }

    pub fn flip_bit(&self, name: &str, pos: usize, bit: u8) {
        let mut st = self.state();
        let id = Self::file_id(&st, &self.dir, name);
        let f = st.files.get_mut(&id).expect("file exists");
        f.data[pos] ^= 1 << bit;
        if pos < f.durable.len() {
            f.durable[pos] ^= 1 << bit;
        }
    }

    pub fn poke(&self, name: &str, pos: usize, bytes: &[u8]) {
        let mut st = self.state();
        let id = Self::file_id(&st, &self.dir, name);
        let f = st.files.get_mut(&id).expect("file exists");
        for v in [&mut f.data, &mut f.durable] {
            if v.len() < pos + bytes.len() {
                v.resize(pos + bytes.len(), 0);
            }
            v[pos..pos + bytes.len()].copy_from_slice(bytes);
        }
    }

    pub fn delete(&self, name: &str) {
        let mut st = self.state();
        let d = st.dirs.get_mut(&self.dir).expect("dir exists");
        d.names.remove(name);
        d.durable.remove(name);
    }

    pub fn contents(&self, name: &str) -> Vec<u8> {
        let st = self.state();
        st.files[&Self::file_id(&st, &self.dir, name)].data.clone()
    }

    fn file(&self, id: u64) -> SimFile {
        SimFile {
            st: Arc::clone(&self.st),
            id,
        }
    }

    fn do_create(&self, name: &str, len: u64) -> io::Result<SimFile> {
        let mut st = self.state();
        if st.dirs[&self.dir].names.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        st.tick()?;
        let id = st.next_id;
        st.next_id += 1;
        st.files.insert(
            id,
            FileState {
                data: vec![0; len as usize],
                len_dirty: true,
                ..FileState::default()
            },
        );
        let d = st.dirs.get_mut(&self.dir).expect("dir exists");
        d.names.insert(name.to_owned(), id);
        drop(st);
        Ok(self.file(id))
    }

    fn do_open(&self, name: &str) -> io::Result<SimFile> {
        let id = *self.state().dirs[&self.dir]
            .names
            .get(name)
            .ok_or(io::ErrorKind::NotFound)?;
        Ok(self.file(id))
    }

    fn do_remove(&self, name: &str) -> io::Result<()> {
        let mut st = self.state();
        st.tick()?;
        let names = &st.dirs[&self.dir].names;
        if !names.contains_key(name) {
            return Err(io::ErrorKind::NotFound.into());
        }
        let verdict = st.judges.0.get(&self.dir).and_then(|judge| {
            let files: Vec<(&str, &[u8])> = names
                .iter()
                .map(|(n, id)| (n.as_str(), st.files[id].data.as_slice()))
                .collect();
            judge(name, &files)
        });
        let removal = Removal {
            name: name.to_owned(),
            listing: names.keys().cloned().collect(),
        };
        if let Some(v) = verdict {
            st.violation(format!("removal of {}/{name}: {v}", self.dir));
        }
        st.removals
            .entry(self.dir.clone())
            .or_default()
            .push(removal);
        st.dirs
            .get_mut(&self.dir)
            .expect("dir exists")
            .names
            .remove(name);
        Ok(())
    }

    fn do_sync_dir(&self) -> io::Result<()> {
        let mut st = self.state();
        st.tick()?;
        let d = st.dirs.get_mut(&self.dir).expect("dir exists");
        d.durable = d.names.clone();
        Ok(())
    }
}

impl State {
    fn violation(&mut self, msg: String) {
        self.violations.push(msg);
    }

    fn locate(&self, id: u64) -> Option<(&str, &str)> {
        self.dirs.iter().find_map(|(d, dir)| {
            dir.names
                .iter()
                .find(|(_, v)| **v == id)
                .map(|(n, _)| (d.as_str(), n.as_str()))
        })
    }

    fn name_of(&self, id: u64) -> String {
        match self.locate(id) {
            Some(("", n)) => n.to_owned(),
            Some((d, n)) => format!("{d}/{n}"),
            None => format!("<unlinked #{id}>"),
        }
    }

    fn tick(&mut self) -> io::Result<()> {
        if self.cut_at.is_some_and(|at| self.events >= at) {
            return Err(io::Error::other("simulated power cut"));
        }
        if self.fail_at == Some(self.events) {
            self.fail_at = None;
            return Err(io::Error::other("simulated I/O error"));
        }
        self.events += 1;
        Ok(())
    }

    fn check_aligned(
        &mut self,
        what: &str,
        id: u64,
        pos: u64,
        len: usize,
        mem: *const u8,
    ) -> io::Result<()> {
        let b = self.block as u64;
        if !pos.is_multiple_of(b)
            || !(len as u64).is_multiple_of(b)
            || !(mem as u64).is_multiple_of(b)
        {
            let name = self.name_of(id);
            self.violation(format!(
                "unaligned {what} on {name}: pos {pos}, len {len}, memory {mem:p}"
            ));
            return Err(io::ErrorKind::InvalidInput.into());
        }
        Ok(())
    }

    fn check_roll_order(&mut self, id: u64) {
        let Some((dir, name)) = self.locate(id).map(|(d, n)| (d.to_owned(), n.to_owned())) else {
            return;
        };
        if !name.ends_with(".log") {
            return;
        }
        let d = &self.dirs[&dir];
        let mut found = Vec::new();
        if !d.durable.contains_key(&name) {
            found.push(format!(
                "write to {} before its directory entry is durable",
                self.name_of(id)
            ));
        }
        for (older, oid) in d
            .names
            .iter()
            .filter(|(n, _)| n.ends_with(".log") && **n < name)
        {
            let f = &self.files[oid];
            if !f.pending.is_empty() || f.len_dirty {
                found.push(format!(
                    "write to {} while older segment {older} is not fully synced",
                    self.name_of(id)
                ));
            }
        }
        for v in found {
            self.violation(v);
        }
    }
}

impl SimFile {
    fn with<R>(&self, f: impl FnOnce(&mut State) -> io::Result<R>) -> io::Result<R> {
        let mut st = lock(&self.st);
        if !st.files.contains_key(&self.id) {
            return Err(io::ErrorKind::NotFound.into());
        }
        f(&mut st)
    }

    fn do_len(&self) -> io::Result<u64> {
        self.with(|st| Ok(st.files[&self.id].data.len() as u64))
    }

    fn do_read(&self, dst: &mut [u8], pos: u64) -> io::Result<()> {
        self.with(|st| {
            st.check_aligned("read", self.id, pos, dst.len(), dst.as_ptr())?;
            st.reads += 1;
            let data = &st.files[&self.id].data;
            let end = pos as usize + dst.len();
            if end > data.len() {
                return Err(io::ErrorKind::UnexpectedEof.into());
            }
            dst.copy_from_slice(&data[pos as usize..end]);
            Ok(())
        })
    }

    fn do_write(&self, src: &[u8], pos: u64) -> io::Result<()> {
        self.with(|st| {
            st.check_aligned("write", self.id, pos, src.len(), src.as_ptr())?;
            st.tick()?;
            let block = st.block;
            st.check_roll_order(self.id);
            let first = pos as usize / block;
            let blocks = src.len() / block;
            let mut rewrites = Vec::new();
            {
                let f = &st.files[&self.id];
                for b in first..first + blocks {
                    let start = b * block;
                    let on_media = f.durable.get(start..start + block);
                    if f.synced.contains(&b) && on_media.is_some_and(|m| m.iter().any(|&x| x != 0))
                    {
                        rewrites.push(b);
                    }
                }
            }
            for b in rewrites {
                let name = st.name_of(self.id);
                st.violation(format!("rewrite of durable block {b} of {name}"));
            }
            let f = st.files.get_mut(&self.id).expect("checked above");
            let end = pos as usize + src.len();
            if f.data.len() < end {
                f.data.resize(end, 0);
                f.len_dirty = true;
            }
            f.data[pos as usize..end].copy_from_slice(src);
            f.pending.extend(first..first + blocks);
            Ok(())
        })
    }

    fn do_sync(&self) -> io::Result<()> {
        self.with(|st| {
            st.tick()?;
            let block = st.block;
            let f = st.files.get_mut(&self.id).expect("checked");
            f.durable = f.data.clone();
            let pending = std::mem::take(&mut f.pending);
            f.synced.extend(pending);
            let blocks = f.durable.len().div_ceil(block);
            f.synced.retain(|&b| b < blocks);
            f.len_dirty = false;
            Ok(())
        })
    }

    fn do_set_len(&self, len: u64) -> io::Result<()> {
        self.with(|st| {
            st.tick()?;
            let f = st.files.get_mut(&self.id).expect("checked");
            f.data.resize(len as usize, 0);
            f.len_dirty = true;
            Ok(())
        })
    }
}

impl Backend for SimDisk {
    type File = SimFile;

    fn block_size(&self) -> usize {
        self.state().block
    }

    async fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.names())
    }

    async fn create(&self, name: &str, len: u64) -> io::Result<SimFile> {
        self.do_create(name, len)
    }

    async fn open(&self, name: &str) -> io::Result<SimFile> {
        self.do_open(name)
    }

    async fn remove(&self, name: &str) -> io::Result<()> {
        self.do_remove(name)
    }

    async fn sync_dir(&self) -> io::Result<()> {
        self.do_sync_dir()
    }
}

impl SimFile {
    async fn maybe_yield(&self) {
        if lock(&self.st).yielding {
            super::yield_once().await;
        }
    }
}

impl BackendFile for SimFile {
    async fn len(&self) -> io::Result<u64> {
        self.maybe_yield().await;
        self.do_len()
    }

    async fn read_exact_at<T: IoBufMut>(&self, mut buf: T, pos: u64) -> BufResult<(), T> {
        self.maybe_yield().await;
        let res = self.do_read(io_buf_zeroed(&mut buf), pos);
        (res, buf)
    }

    async fn write_all_at<T: IoBuf>(&self, buf: T, pos: u64) -> BufResult<(), T> {
        self.maybe_yield().await;
        let res = self.do_write(io_buf_bytes(&buf), pos);
        (res, buf)
    }

    async fn sync_data(&self) -> io::Result<()> {
        self.maybe_yield().await;
        self.do_sync()
    }

    async fn set_len(&self, len: u64) -> io::Result<()> {
        self.maybe_yield().await;
        self.do_set_len(len)
    }
}

impl HookDir for SimDisk {
    fn block_size(&self) -> usize {
        self.state().block
    }

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.names())
    }

    fn create(&self, name: &str, len: u64) -> io::Result<Box<dyn HookFile>> {
        Ok(Box::new(self.do_create(name, len)?))
    }

    fn open(&self, name: &str) -> io::Result<Box<dyn HookFile>> {
        Ok(Box::new(self.do_open(name)?))
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        self.do_remove(name)
    }

    fn sync_dir(&self) -> io::Result<()> {
        self.do_sync_dir()
    }
}

impl HookFile for SimFile {
    fn len(&self) -> io::Result<u64> {
        self.do_len()
    }

    fn read_exact_at(&self, buf: &mut [u8], pos: u64) -> io::Result<()> {
        self.do_read(buf, pos)
    }

    fn write_all_at(&self, buf: &[u8], pos: u64) -> io::Result<()> {
        self.do_write(buf, pos)
    }

    fn sync_data(&self) -> io::Result<()> {
        self.do_sync()
    }

    fn set_len(&self, len: u64) -> io::Result<()> {
        self.do_set_len(len)
    }
}

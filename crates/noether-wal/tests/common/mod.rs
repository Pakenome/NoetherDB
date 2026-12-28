//! In-memory disk that loses what was not synced and fails on demand.

use std::collections::{BTreeMap, BTreeSet};
use std::io;
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

use noether_wal::{Dir, LogFile};

const SECTOR: usize = 512;

/// Small deterministic generator (SplitMix64).
pub struct Rng(pub u64);

impl Rng {
    pub fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    pub fn coin(&mut self) -> bool {
        self.next() & 1 == 1
    }

    pub fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

#[derive(Clone, Default)]
struct Contents {
    current: Vec<u8>,
    durable: Vec<u8>,
    dirty: BTreeSet<usize>,
}

type Shared = Arc<Mutex<Contents>>;

#[derive(Default)]
struct State {
    files: BTreeMap<String, Shared>,
    durable_files: BTreeMap<String, Shared>,
    /// Successful file syncs left before one fails.
    syncs_before_failure: Option<usize>,
    /// Writes left before one stops halfway.
    writes_before_failure: Option<usize>,
    /// Reads left before they fail.
    reads_before_failure: Option<usize>,
    /// Operations that failed on purpose since the last [`Disk::heal`].
    failures: usize,
    panic_on_write: bool,
    /// Bytes files can hold in total. Without it, the disk never fills up.
    capacity: Option<u64>,
    /// Times the free space was asked for.
    questions: usize,
    syncs: usize,
    writes: usize,
    hold_syncs: bool,
    held: usize,
}

#[derive(Clone, Default)]
pub struct Disk(Arc<(Mutex<State>, Condvar)>);

pub struct SimFile {
    disk: Disk,
    contents: Shared,
}

fn injected() -> io::Error {
    io::Error::other("injected failure")
}

fn count_down(left: &mut Option<usize>) -> bool {
    match left {
        Some(0) => true,
        Some(n) => {
            *n -= 1;
            false
        }
        None => false,
    }
}

impl State {
    fn free_space(&self) -> u64 {
        let used = |f: &Shared| f.lock().unwrap().current.len() as u64;
        self.capacity.map_or(u64::MAX, |capacity| {
            capacity.saturating_sub(self.files.values().map(used).sum())
        })
    }

    fn snapshot(&self) -> Disk {
        let copy = Disk::default();
        // Under one lock, or a file could be deleted halfway through.
        for (name, file) in &self.files {
            copy.set_contents(name, file.lock().unwrap().current.clone());
        }
        copy
    }

    fn crash(&self, rng: &mut Rng) -> Disk {
        let mut files = self.durable_files.clone();
        for (name, file) in &self.files {
            if !files.contains_key(name) && rng.coin() {
                files.insert(name.clone(), Arc::clone(file));
            }
        }
        files.retain(|name, _| self.files.contains_key(name) || rng.coin());
        let after = Disk::default();
        for (name, file) in files {
            let file = file.lock().unwrap();
            let mut bytes = file.durable.clone();
            if file.current.len() < bytes.len() && rng.coin() {
                bytes.truncate(file.current.len());
            }
            for &sector in &file.dirty {
                if rng.coin() {
                    copy_sector(&file.current, &mut bytes, sector);
                }
            }
            if bytes.len() < file.current.len() && rng.coin() {
                let len = bytes.len() + rng.below(file.current.len() - bytes.len() + 1);
                bytes.resize(len, 0);
            }
            after.set_contents(&name, bytes);
        }
        after
    }
}

#[allow(dead_code)]
impl Disk {
    /// Leaves only this many bytes free, as if other programs used the rest.
    pub fn set_free_space(&self, free: Option<u64>) {
        let mut state = self.state();
        let used = |f: &Shared| f.lock().unwrap().current.len() as u64;
        let used: u64 = state.files.values().map(used).sum();
        state.capacity = free.map(|free| used + free);
    }

    fn state(&self) -> std::sync::MutexGuard<'_, State> {
        self.0.0.lock().unwrap()
    }

    /// Waits until the database knows how much space there is now. It asks from time
    /// to time, or before a write if the last answer is 500 ms old.
    pub fn wait_for_question(&self) {
        // Each time, it asks about the data and the log. The fourth question from now
        // on comes only after an answer that is entirely new.
        let enough = self.state().questions + 4;
        let start = Instant::now();
        while self.state().questions < enough && start.elapsed() < Duration::from_millis(600) {
            std::thread::sleep(Duration::from_millis(2));
        }
    }

    /// Every read fails after this many, until [`Disk::heal`].
    pub fn fail_read_after(&self, reads: usize) {
        self.state().reads_before_failure = Some(reads);
    }

    /// Operations that failed on purpose since the last [`Disk::heal`], also for lack
    /// of space.
    pub fn failures(&self) -> usize {
        self.state().failures
    }

    pub fn fail_sync_after(&self, syncs: usize) {
        self.state().syncs_before_failure = Some(syncs);
    }

    pub fn fail_write_after(&self, writes: usize) {
        self.state().writes_before_failure = Some(writes);
    }

    pub fn panic_on_write(&self) {
        self.state().panic_on_write = true;
    }

    pub fn heal(&self) {
        let mut state = self.state();
        state.syncs_before_failure = None;
        state.writes_before_failure = None;
        state.reads_before_failure = None;
        state.failures = 0;
    }

    pub fn syncs(&self) -> usize {
        self.state().syncs
    }

    pub fn writes(&self) -> usize {
        self.state().writes
    }

    /// Makes file syncs wait until [`Disk::release_syncs`].
    pub fn hold_syncs(&self) {
        self.state().hold_syncs = true;
    }

    pub fn wait_for_held_sync(&self) {
        let mut state = self.state();
        while state.held == 0 {
            state = self.0.1.wait(state).unwrap();
        }
    }

    pub fn release_syncs(&self) {
        self.state().hold_syncs = false;
        self.0.1.notify_all();
    }

    pub fn names(&self) -> Vec<String> {
        self.state().files.keys().cloned().collect()
    }

    pub fn contents(&self, name: &str) -> Vec<u8> {
        self.state().files[name].lock().unwrap().current.clone()
    }

    /// Replaces a file, as damage that is already on the disk.
    pub fn set_contents(&self, name: &str, bytes: Vec<u8>) {
        let file = Arc::new(Mutex::new(Contents {
            current: bytes.clone(),
            durable: bytes,
            dirty: BTreeSet::new(),
        }));
        let mut state = self.state();
        state.files.insert(name.into(), Arc::clone(&file));
        state.durable_files.insert(name.into(), file);
    }

    pub fn delete(&self, name: &str) {
        let mut state = self.state();
        state.files.remove(name);
        state.durable_files.remove(name);
    }

    /// Full copy of the disk as the system sees it now.
    pub fn snapshot(&self) -> Disk {
        self.state().snapshot()
    }

    /// Copies two disks at the same moment, as [`Disk::crash_both`] does.
    pub fn snapshot_both(&self, other: &Disk) -> (Disk, Disk) {
        let (state, others) = (self.state(), other.state());
        (state.snapshot(), others.snapshot())
    }

    /// Disk after a power cut: each unsynced change may have survived or not.
    pub fn crash(&self, rng: &mut Rng) -> Disk {
        self.state().crash(rng)
    }

    /// The same power cut for two disks. One after the other would not be the same: what
    /// a thread does in between would reach only the second one.
    pub fn crash_both(&self, other: &Disk, rng: &mut Rng) -> (Disk, Disk) {
        // While both are held, nothing becomes durable and no file is removed.
        let (state, others) = (self.state(), other.state());
        (state.crash(rng), others.crash(rng))
    }
}

fn copy_sector(from: &[u8], to: &mut Vec<u8>, sector: usize) {
    let start = sector * SECTOR;
    let end = (start + SECTOR).min(from.len());
    if start < end {
        if to.len() < end {
            to.resize(end, 0);
        }
        to[start..end].copy_from_slice(&from[start..end]);
    }
}

impl Dir for Disk {
    type File = SimFile;

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(self.names())
    }

    fn create(&self, name: &str) -> io::Result<SimFile> {
        let mut state = self.state();
        if state.files.contains_key(name) {
            return Err(io::ErrorKind::AlreadyExists.into());
        }
        let contents = Shared::default();
        state.files.insert(name.into(), Arc::clone(&contents));
        Ok(SimFile {
            disk: self.clone(),
            contents,
        })
    }

    fn open(&self, name: &str) -> io::Result<SimFile> {
        let state = self.state();
        let contents = state.files.get(name).ok_or(io::ErrorKind::NotFound)?;
        Ok(SimFile {
            disk: self.clone(),
            contents: Arc::clone(contents),
        })
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let removed = self.state().files.remove(name);
        removed.map(drop).ok_or(io::ErrorKind::NotFound.into())
    }

    fn sync(&self) -> io::Result<()> {
        let mut state = self.state();
        state.durable_files = state.files.clone();
        Ok(())
    }

    fn free_space(&self) -> io::Result<u64> {
        let mut state = self.state();
        state.questions += 1;
        Ok(state.free_space())
    }
}

impl LogFile for SimFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        {
            let mut state = self.disk.state();
            if count_down(&mut state.reads_before_failure) {
                state.failures += 1;
                return Err(injected());
            }
        }
        let contents = self.contents.lock().unwrap();
        let start = offset as usize;
        let bytes = contents.current.get(start..start + buf.len());
        buf.copy_from_slice(bytes.ok_or(io::ErrorKind::UnexpectedEof)?);
        Ok(())
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let fails = {
            let mut state = self.disk.state();
            state.writes += 1;
            let size = self.contents.lock().unwrap().current.len() as u64;
            let growth = (offset + buf.len() as u64).saturating_sub(size);
            if state.capacity.is_some() && growth > state.free_space() {
                state.failures += 1;
                return Err(io::ErrorKind::StorageFull.into());
            }
            if state.panic_on_write {
                drop(state);
                panic!("injected panic");
            }
            let fails = count_down(&mut state.writes_before_failure);
            state.failures += usize::from(fails);
            fails
        };
        let written = if fails { &buf[..buf.len() / 2] } else { buf };
        let start = offset as usize;
        let end = start + written.len();
        let mut contents = self.contents.lock().unwrap();
        if contents.current.len() < end {
            contents.current.resize(end, 0);
        }
        contents.current[start..end].copy_from_slice(written);
        if start < end {
            contents.dirty.extend(start / SECTOR..=(end - 1) / SECTOR);
        }
        if fails { Err(injected()) } else { Ok(()) }
    }

    fn size(&self) -> io::Result<u64> {
        Ok(self.contents.lock().unwrap().current.len() as u64)
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        self.contents
            .lock()
            .unwrap()
            .current
            .resize(size as usize, 0);
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let mut state = self.disk.state();
        state.held += 1;
        self.disk.0.1.notify_all();
        while state.hold_syncs {
            state = self.disk.0.1.wait(state).unwrap();
        }
        state.held -= 1;
        let mut contents = self.contents.lock().unwrap();
        let dirty = std::mem::take(&mut contents.dirty);
        if count_down(&mut state.syncs_before_failure) {
            state.failures += 1;
            // Like Linux: the changes are forgotten and the next sync succeeds.
            return Err(injected());
        }
        state.syncs += 1;
        let Contents {
            current, durable, ..
        } = &mut *contents;
        durable.resize(current.len(), 0);
        for sector in dirty {
            copy_sector(current, durable, sector);
        }
        Ok(())
    }
}

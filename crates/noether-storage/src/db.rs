use std::collections::{HashMap, HashSet};
use std::ops::Bound;
use std::path::Path;
use std::sync::atomic::AtomicU64;
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError, RwLock};
use std::thread::{self, JoinHandle};
use std::time::Duration;
use std::{fmt, io};

use noether_wal::{Dir, LogFile, Lsn, StdDir, Wal, is_segment};

use crate::alloc::{self, Allocator};
use crate::brake::{self, Brake, Hold};
use crate::catalog::{CATALOG, Entry, Quota, first_special, quota_key, removed_key, root_from};
use crate::control::{self, State};
use crate::env::Env;
use crate::error::{Error, Result, corrupt, from_log};
use crate::page::{PAGE_SIZE, Page, PageId};
use crate::pager::{DATA, Pager, lock};
use crate::record::{self, Change};
use crate::space::{self, Expected};
use crate::tree::{Identities, Limited, Scan, Tree};
use crate::{MAX_KEY, MAX_NAME, MAX_SCAN, MAX_VALUE};

const CONTROL: &str = "control";
/// Root of the tree with the namespaces. Page 0 is the first bitmap.
/// An operation can need dozens of pages in the cache at once.
const MIN_CACHE_PAGES: usize = 256;
const MIN_LOG_SIZE: u64 = 1 << 20;
const MAX_WRITE_DELAY: Duration = Duration::from_secs(60 * 60);
/// A quarter of it has to fit the batches of the log already on their way.
const MIN_RESERVE: u64 = 64 << 20;
/// Most bytes that a write adds to the log, give or take.
const WRITE_COST: u64 = 128 << 10;
/// Pages that a checkpoint writes between pauses, so that it does not take the
/// whole disk.
const CHECKPOINT_BURST: usize = 32;
/// Leaves of a removed namespace that are freed between waits for the log.
const PURGE_BURST: usize = 32;
/// Pause before trying again to free pages, after an error that can pass.
const PURGE_PAUSE: Duration = Duration::from_millis(100);

/// Settings of the database.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct Options {
    /// Pages of 4 KiB kept in memory.
    pub cache_pages: usize,
    /// Size of the log at which writes wait for a checkpoint. A checkpoint starts
    /// at half of it. The log can pass it, more so with many writes at the same time.
    pub max_log_size: u64,
    /// Longest time that the confirmation of a write is held back, when the log is at
    /// its largest size. It is zero until three quarters of that size, and grows
    /// slowly from there. A checkpoint that finishes can end it earlier. Up to one hour.
    pub max_write_delay: Duration,
    /// Free space to keep on the disks of the data and the log. Below it, the data
    /// file stops growing. Writes that need no new page go on until half of it, and
    /// removals until a quarter.
    pub reserve: u64,
}

impl Options {
    /// Changes [`Options::cache_pages`].
    #[must_use]
    pub fn with_cache_pages(mut self, pages: usize) -> Self {
        self.cache_pages = pages;
        self
    }

    /// Changes [`Options::max_log_size`].
    #[must_use]
    pub fn with_max_log_size(mut self, bytes: u64) -> Self {
        self.max_log_size = bytes;
        self
    }

    /// Changes [`Options::max_write_delay`].
    #[must_use]
    pub fn with_max_write_delay(mut self, delay: Duration) -> Self {
        self.max_write_delay = delay;
        self
    }

    /// Changes [`Options::reserve`].
    #[must_use]
    pub fn with_reserve(mut self, bytes: u64) -> Self {
        self.reserve = bytes;
        self
    }
}

impl Default for Options {
    fn default() -> Self {
        Options {
            cache_pages: 64 << 10,
            max_log_size: 1 << 30,
            max_write_delay: Duration::from_millis(100),
            reserve: 256 << 20,
        }
    }
}

/// Incomplete end of the log that was cut when the database was opened.
///
/// This is normal after a crash in the middle of a write. It can also be damage to the
/// last acknowledged write, which looks the same.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Discarded {
    /// Bytes removed.
    pub bytes: u64,
}

/// Result of [`Db::verify`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Report {
    /// Keys in all namespaces.
    pub keys: u64,
    /// Pages in use. The ones of a removed namespace count until they are free.
    pub pages: u64,
    /// Pages marked as in use that nothing refers to. They only waste space.
    pub leaked: u64,
    /// Quotas without a namespace. A version that does not know quotas leaves them when
    /// it removes one. They limit nobody, and creating a namespace on the same page
    /// removes them. Together with leaked pages, they can also mean that damage lost the
    /// name of a namespace.
    pub orphan_quotas: u64,
}

/// An open database.
///
/// Can be shared between threads. Operations block until their result is durable,
/// except the ones that return a [`Pending`].
/// Dropping it is safe, but [`Db::close`] makes the next opening faster.
///
/// The type parameter is only for the tests of this project, and can change in any
/// version. Write just `Db`, and the same for [`Namespace`] and [`Pending`].
pub struct Db<D: Dir = StdDir> {
    core: Arc<Core<D>>,
    threads: Vec<JoinHandle<()>>,
}

/// Without anything from the database.
impl<D: Dir> fmt::Debug for Db<D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Db").finish_non_exhaustive()
    }
}

struct Core<D: Dir> {
    pager: Pager<D>,
    allocator: Allocator,
    identities: Identities,
    control: Mutex<(D::File, State)>,
    /// Held while a namespace is created or removed, or added to `names`.
    creation: Mutex<()>,
    /// Namespaces already used, by name. Only the ones that are in the catalog and
    /// durable are added.
    names: RwLock<HashMap<Vec<u8>, Arc<Live>>>,
    /// Held while pages of a removed namespace are freed.
    purging: Mutex<()>,
    signal: Mutex<Signal>,
    changed: Condvar,
    /// Apart, so that a write on its way does not keep the rest.
    brake: Arc<Brake>,
    max_log_size: u64,
    reserve: u64,
    /// Held while [`Core::run_background`] runs, which can lead to itself.
    in_background: Mutex<()>,
    env: Env,
}

#[derive(Default)]
struct Signal {
    requested: bool,
    closing: bool,
    /// Checkpoints made so far.
    finished: u64,
    /// Roots of the removed trees whose pages were not freed yet.
    removed: Vec<PageId>,
}

/// What can give room back to a write, or tell that nothing will.
struct Progress {
    has_old_segments: bool,
    oldest_segment: u64,
    finished: u64,
    closing: bool,
}

/// What everyone who uses a namespace shares.
struct Live {
    root: PageId,
    /// Position of its removal in the log, once removed. Held for reading during each
    /// operation on the tree, so that its pages are freed only after all of them.
    removed: RwLock<Option<u64>>,
    /// Whether it has a quota, which each write has to count then. Held for reading
    /// during each write, and taken before `removed`.
    limited: RwLock<bool>,
}

/// Keys and values of one application, apart from all others.
///
/// After the namespace is removed, every operation fails with
/// [`Error::NamespaceRemoved`], even if there is a new one with the same name.
pub struct Namespace<'a, D: Dir = StdDir> {
    core: &'a Core<D>,
    live: Arc<Live>,
}

/// Without the name, which is user data.
impl<D: Dir> fmt::Debug for Namespace<'_, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Namespace").finish_non_exhaustive()
    }
}

/// Result of [`Db::list_namespaces`].
#[derive(Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Names {
    /// In byte order.
    pub names: Vec<Vec<u8>>,
    /// There are more. To continue, start after the last name.
    pub more: bool,
}

/// Shows only how many there are, because the names are user data.
impl fmt::Debug for Names {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Names")
            .field("names", &self.names.len())
            .field("more", &self.more)
            .finish()
    }
}

/// Result of an operation that may depend on changes that are not durable yet.
///
/// A crash can still undo them, so the result is only available once they are. For a
/// write, dropping this does not undo it: its outcome is just not known.
#[must_use = "the operation is not confirmed yet"]
pub struct Pending<'a, T, D: Dir = StdDir> {
    core: &'a Core<D>,
    /// The error is also something that a crash can undo.
    value: Result<T>,
    lsn: u64,
    /// Only for writes, while the log is close to its limit.
    hold: Option<Hold>,
}

/// Without the result, which can be user data and is not confirmed yet.
impl<T, D: Dir> fmt::Debug for Pending<'_, T, D> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Pending").finish_non_exhaustive()
    }
}

impl<'a, T, D: Dir> Pending<'a, T, D> {
    /// Whether a crash can no longer undo what the result depends on.
    pub fn is_durable(&self) -> bool {
        self.core.pager.wal.is_durable(Lsn(self.lsn))
    }

    /// Whether [`Pending::wait`] would return at once. A write that is already durable
    /// can still be held back: see [`Options::max_write_delay`].
    pub fn is_ready(&self) -> bool {
        self.is_durable() && self.hold.is_none_or(|hold| self.core.brake.is_over(hold))
    }

    /// Blocks until the result is durable and not held back.
    pub fn wait(self) -> Result<T> {
        let Core { pager, brake, .. } = self.core;
        let durable = pager.wal.wait_durable(Lsn(self.lsn));
        durable.map_err(|e| pager.health.note(from_log(e)))?;
        if let Some(hold) = self.hold {
            brake.wait(hold);
        }
        self.value
    }

    /// Calls `done` once the result is durable and not held back, or with the error if
    /// that fails, without blocking.
    ///
    /// `done` is always called exactly once, even if the database is closed or dropped
    /// meanwhile. It runs here if the answer is already known, and otherwise on a thread
    /// of the database. So it must be quick, because every write waits for it, and must
    /// not use the database or drop it.
    pub fn then(self, done: impl FnOnce(Result<T>) + Send + 'static)
    where
        T: Send + 'static,
    {
        let Pager { wal, health, .. } = &self.core.pager;
        let (health, brake) = (Arc::clone(health), Arc::clone(&self.core.brake));
        let (value, hold) = (self.value, self.hold);
        wal.on_durable(Lsn(self.lsn), move |durable| match (durable, hold) {
            (Ok(()), Some(hold)) => brake.then(hold, move || done(value)),
            (Ok(()), None) => done(value),
            // Before anyone hears of the failure, the database is already stopped.
            (Err(e), _) => done(Err(health.note(from_log(e)))),
        });
    }

    /// Changes the result that will be available.
    pub fn map<U>(self, change: impl FnOnce(T) -> U) -> Pending<'a, U, D> {
        Pending {
            core: self.core,
            value: self.value.map(change),
            lsn: self.lsn,
            hold: self.hold,
        }
    }
}

impl Db {
    /// Opens the database in a directory, or creates it. The log goes in `wal`,
    /// inside it.
    ///
    /// Only one [`Db`] can have it open at a time, and the others fail with
    /// [`Error::InUse`]. Refuses to open if acknowledged data is known to be lost.
    pub fn open(path: impl AsRef<Path>, options: Options) -> Result<Self> {
        let lock = |path: &Path| {
            StdDir::open(path).map_err(|e| match e.kind() {
                std::io::ErrorKind::WouldBlock => Error::InUse,
                _ => Error::Io(e),
            })
        };
        let path = path.as_ref();
        let (data, log) = (lock(path)?, lock(&path.join("wal"))?);
        Db::open_in(data, log, options)
    }
}

impl<D: Dir> Db<D> {
    /// Opens the database, or creates it, with the data and the log in the given
    /// directories, which must be different.
    ///
    /// Only for the tests: **this is not a stable interface**. See [`Db::open`].
    #[doc(hidden)]
    pub fn open_in(data: D, log: D, options: Options) -> Result<Self> {
        Self::open_with(data, log, options, Env::default())
    }

    /// Like [`Db::open_in`], but the time and the random bytes come from `seed`, and the
    /// database has no threads. What they would do happens now and then at the start of
    /// an operation, also chosen by the seed, or when something waits for it.
    ///
    /// Only for tests. The database must not be used by several threads.
    #[cfg(feature = "simulation")]
    pub fn open_simulated(data: D, log: D, options: Options, seed: u64) -> Result<Self> {
        Self::open_with(data, log, options, Env::simulated(seed))
    }

    fn open_with(data: D, log: D, options: Options, env: Env) -> Result<Self> {
        if options.cache_pages < MIN_CACHE_PAGES {
            return Err(Error::InvalidOption("cache_pages is too small"));
        }
        if options.max_log_size < MIN_LOG_SIZE {
            return Err(Error::InvalidOption("max_log_size is too small"));
        }
        if options.max_write_delay.is_zero() || options.max_write_delay > MAX_WRITE_DELAY {
            return Err(Error::InvalidOption("max_write_delay is zero or too long"));
        }
        if options.reserve < MIN_RESERVE {
            return Err(Error::InvalidOption("reserve is too small"));
        }
        let mut log_options = noether_wal::Options::default();
        // The segment in use cannot be removed, so it has to be small next to the
        // reserve, or it alone could use up the space.
        log_options.segment_size = (options.max_log_size / 16)
            .min(options.reserve / 16)
            .min(log_options.segment_size);

        // Before a new database creates its files.
        noether_wal::check_names(&log).map_err(from_log)?;
        let (file, control_file, mut state, wal) = match find(&data)? {
            Some((control_file, state)) => {
                if !has_segments(&log)? {
                    return Err(lost("the log is missing"));
                }
                let file = data.open(DATA).map_err(|e| match e.kind() {
                    io::ErrorKind::NotFound => lost("no data file"),
                    _ => e.into(),
                })?;
                let wal = open_log(log, &state, log_options, &env)?;
                (file, control_file, state, wal)
            }
            None => create(&data, log, log_options, &env)?,
        };
        let end = wal.next_lsn();
        if state.clean && end.0 != state.redo {
            return Err(lost("the log does not end where it was closed"));
        }
        check_tag(&file, &state)?;
        let was_clean = state.clean;
        if !was_clean {
            check_versions(&wal, Lsn(state.redo))?;
            check_log_covers(&file, end)?;
        }
        state.start(&control_file)?;
        let pager = Pager::new(
            data,
            file,
            wal,
            Lsn(state.redo),
            options.cache_pages,
            env.clone(),
        )?;
        if !was_clean {
            recover(&pager, Lsn(state.redo))?;
        }
        pager.set_reserve(options.reserve);

        let brake = Arc::new(Brake::new(
            options.max_log_size,
            options.max_write_delay,
            env.clone(),
        ));
        // The first time, so it is always set.
        let _ = pager.health.brake.set(Arc::clone(&brake));
        let core = Arc::new(Core {
            pager,
            allocator: Allocator::default(),
            identities: Identities {
                opening: u64::from_le_bytes(env.random()?),
                next: AtomicU64::new(0),
            },
            control: Mutex::new((control_file, state)),
            creation: Mutex::new(()),
            names: RwLock::default(),
            purging: Mutex::new(()),
            signal: Mutex::new(Signal::default()),
            changed: Condvar::new(),
            brake,
            max_log_size: options.max_log_size,
            reserve: options.reserve,
            in_background: Mutex::new(()),
            env,
        });
        // From here on, an error drops it, which stops the threads.
        let mut db = Db {
            core,
            threads: Vec::new(),
        };
        match db.core.find_removed() {
            // Whoever reads the damaged page is told. Meanwhile no page is freed, as
            // a namespace that still exists could be using it.
            Ok(()) | Err(Error::Corrupt { .. }) => {}
            Err(e) => return Err(e),
        }
        if db.core.env.is_simulated() {
            return Ok(db);
        }
        db.spawn("noether-checkpoint", Core::run_checkpoints)?;
        db.spawn("noether-space", Core::watch_space)?;
        db.spawn("noether-brake", |core| core.brake.run())?;
        db.spawn("noether-purge", Core::purge)?;
        Ok(db)
    }

    fn spawn(&mut self, name: &str, run: fn(&Core<D>)) -> Result<()> {
        let core = Arc::clone(&self.core);
        let thread = thread::Builder::new().name(name.into());
        self.threads.push(thread.spawn(move || run(&core))?);
        Ok(())
    }

    /// Incomplete end of the log that was cut when it was opened, if any. It is
    /// normal after a crash, but should be reported to the operator.
    pub fn discarded(&self) -> Option<Discarded> {
        let cut = self.core.pager.wal.discarded()?;
        Some(Discarded { bytes: cut.bytes })
    }

    /// Finds a namespace.
    pub fn namespace(&self, name: &[u8]) -> Result<Option<Namespace<'_, D>>> {
        check_name(name)?;
        let core = &*self.core;
        core.pager.check_health()?;
        if let Some(live) = core.known(name) {
            return Ok(Some(Namespace { core, live }));
        }
        // Names that do not exist do not need the lock.
        if core.finish(core.tree(CATALOG).get(name))?.is_none() {
            return Ok(None);
        }
        let live = core.find(name, &lock(&core.creation))?;
        Ok(live.map(|live| Namespace { core, live }))
    }

    /// Names of the namespaces, in byte order, up to `limit` and [`MAX_SCAN`].
    ///
    /// These are **all** the names, also the ones that a program keeps for its own use.
    /// Hiding them, or the ones that a user has no permission for, is up to the caller.
    ///
    /// A removed namespace is not listed, even if its pages are not free yet. As with
    /// [`Namespace::range_scan`], everything in the answer is durable, but it is not a
    /// snapshot: a namespace created or removed meanwhile can be there or not.
    pub fn list_namespaces(&self, start: Bound<&[u8]>, limit: usize) -> Result<Names> {
        if limit == 0 || limit > MAX_SCAN {
            return Err(Error::InvalidLimit);
        }
        if let Bound::Included(name) | Bound::Excluded(name) = start
            && name.len() > MAX_NAME
        {
            return Err(Error::InvalidName);
        }
        let core = &*self.core;
        core.pager.check_health()?;
        let mut names = Vec::new();
        let mut from = start.map(<[u8]>::to_vec);
        let mut latest = 0;
        loop {
            let start = from.as_ref().map(|name| &name[..]);
            // One more, to know whether there are more.
            let missing = limit + 1 - names.len();
            let tree = core.tree(CATALOG);
            let (scan, lsn) = tree.scan(start, Bound::Unbounded, missing, usize::MAX)?;
            latest = latest.max(lsn);
            let last = scan.items.last().map(|(name, _)| name.clone());
            // Entries of removed trees can be between the names.
            let found = scan.items.into_iter().map(|(name, _)| name);
            names.extend(found.filter(|name| name.len() <= MAX_NAME));
            match last {
                Some(last) if scan.more && names.len() <= limit => from = Bound::Excluded(last),
                _ => break,
            }
        }
        let more = names.len() > limit;
        names.truncate(limit);
        core.finish(Ok((Names { names, more }, latest)))
    }

    /// Creates an empty namespace.
    pub fn create_namespace(&self, name: &[u8]) -> Result<Namespace<'_, D>> {
        check_name(name)?;
        let core = &*self.core;
        let creation = lock(&core.creation);
        if core.find(name, &creation)?.is_some() {
            return Err(Error::NamespaceExists);
        }
        let _expected = core.make_room(core.reserve / 2)?;
        let lsn = core.tree(CATALOG).put_new_tree(name)?;
        core.finish(Ok(((), lsn)))?;
        let live = core.find(name, &creation)?;
        let live = live.ok_or(corrupt(CATALOG, "a new namespace is missing"))?;
        Ok(Namespace { core, live })
    }

    /// Removes a namespace with everything in it. Returns whether it existed.
    ///
    /// Waits for the operations in progress on it. From then on, the ones that use a
    /// [`Namespace`] obtained before fail with [`Error::NamespaceRemoved`]. A
    /// [`Pending`] from before still tells what happened to its own operation. The
    /// name can be used again at once, for an empty namespace.
    ///
    /// The pages are freed later, in the background, also after reopening.
    pub fn remove_namespace(&self, name: &[u8]) -> Result<bool> {
        check_name(name)?;
        let core = &*self.core;
        let expected = core.make_room(core.reserve / 4)?;
        let creation = lock(&core.creation);
        let Some(live) = core.find(name, &creation)? else {
            return Ok(false);
        };
        let lsn = {
            let removed = live.removed.write();
            let mut removed = removed.unwrap_or_else(PoisonError::into_inner);
            let lsn = core.detach(name, live.root)?;
            *removed = Some(lsn);
            lsn
        };
        let names = core.names.write();
        names.unwrap_or_else(PoisonError::into_inner).remove(name);
        drop((creation, expected));
        lock(&core.signal).removed.push(live.root);
        core.changed.notify_all();
        core.finish(Ok((true, lsn)))
    }

    /// Writes to the data file every change so far, so that the log before them
    /// can be removed. Also happens on its own as the log grows.
    pub fn checkpoint(&self) -> Result<()> {
        self.core.checkpoint(false)
    }

    /// Checks every page in use. It needs the database only for itself, because a write
    /// meanwhile would look like damage.
    pub fn verify(&mut self) -> Result<Report> {
        self.verify_shared()
    }

    /// Only for the tests, which know that nobody is writing. Not a stable interface.
    #[doc(hidden)]
    pub fn verify_shared(&self) -> Result<Report> {
        let core = &*self.core;
        let _purging = lock(&core.purging);
        let mut used = Vec::new();
        let (mut roots, mut removed) = (HashMap::new(), Vec::new());
        let mut quotas = Vec::new();
        core.tree(CATALOG).verify(&mut used)?;
        let mut keys = 0;
        let mut from = Bound::Unbounded;
        loop {
            let from_ref = from.as_ref().map(|key: &Vec<u8>| &key[..]);
            let tree = core.tree(CATALOG);
            let (scan, _) = tree.scan(from_ref, Bound::Unbounded, MAX_SCAN, usize::MAX)?;
            for (key, value) in &scan.items {
                match Entry::decode(key, value)? {
                    Entry::Name(root) => {
                        let before = used.len();
                        keys += core.tree(root).verify(&mut used)?;
                        roots.insert(root, (used.len() - before) as u64);
                    }
                    Entry::Removed(root) => removed.push(root),
                    Entry::Quota(root) => quotas.push((root, Quota::decode(value))),
                    // It could refer to pages, or limit something.
                    Entry::Unknown => return Err(corrupt(CATALOG, "unknown entry")),
                }
            }
            match scan.items.into_iter().next_back() {
                Some((last, _)) if scan.more => from = Bound::Excluded(last),
                _ => break,
            }
        }
        // A removal that failed halfway can leave both, and the namespace counts.
        for &root in removed.iter().filter(|root| !roots.contains_key(root)) {
            core.tree(root).verify(&mut used)?;
        }
        let mut orphan_quotas = 0;
        for (root, quota) in quotas {
            match roots.get(&root) {
                Some(&pages) if quota?.used != pages => {
                    return Err(corrupt(root, "the quota has a wrong count"));
                }
                Some(_) => {}
                // Nobody uses these, so what they say does not matter. The ones of
                // removed trees go away with their pages.
                None => orphan_quotas += u64::from(!removed.contains(&root)),
            }
        }
        used.sort_unstable();
        let leaked = alloc::compare(&core.pager, &used)?;
        Ok(Report {
            keys,
            pages: used.len() as u64,
            leaked,
            orphan_quotas,
        })
    }

    /// Makes a last checkpoint and closes the database.
    pub fn close(mut self) -> Result<()> {
        self.stop();
        self.core.checkpoint(true)
    }

    fn stop(&mut self) {
        lock(&self.core.signal).closing = true;
        self.core.changed.notify_all();
        self.core.brake.close();
        for thread in self.threads.drain(..) {
            thread.thread().unpark();
            // A panic in a checkpoint was already recorded as a failure. Without the
            // other thread, writes ask for the free space themselves.
            let _ = thread.join();
        }
        if self.core.env.is_simulated() {
            self.core.brake.run_once();
        }
    }
}

impl<D: Dir> Drop for Db<D> {
    fn drop(&mut self) {
        self.stop();
    }
}

impl<'a, D: Dir> Namespace<'a, D> {
    /// Runs an operation on the tree, unless the namespace was removed.
    fn run<T>(
        &self,
        operation: impl FnOnce(Tree<'a, D>) -> Result<(T, u64)>,
    ) -> Result<Pending<'a, T, D>> {
        let core = self.core;
        let removed = self.live.removed.read();
        let removed = removed.unwrap_or_else(PoisonError::into_inner);
        if let Some(lsn) = *removed {
            return Ok(Pending {
                core,
                value: Err(Error::NamespaceRemoved),
                lsn,
                hold: None,
            });
        }
        core.pending(operation(core.tree(self.live.root)))
    }

    /// Like [`Namespace::run`], for writes, which are held back if the log is close to
    /// its limit.
    ///
    /// Needs `floor` bytes free on the disk.
    fn write(
        &self,
        floor: u64,
        operation: impl FnOnce(&Tree<'a, D>) -> Result<u64>,
    ) -> Result<Pending<'a, (), D>> {
        let limited = self.live.limited.read();
        let limited = limited.unwrap_or_else(PoisonError::into_inner);
        let _expected = self.core.make_room(floor)?;
        let pending = self.run(|mut tree| {
            tree.quota = limited.then(Limited::default);
            match (operation(&tree), &tree.quota) {
                // A crash could undo what used up the quota.
                (Err(Error::QuotaExceeded), Some(limited)) => {
                    Ok((Err(Error::QuotaExceeded), limited.refused_by.get()))
                }
                (result, _) => Ok((Ok(()), result?)),
            }
        })?;
        let mut pending = Pending {
            core: pending.core,
            value: pending.value.and_then(|result| result),
            lsn: pending.lsn,
            hold: None,
        };
        if pending.value.is_ok() {
            pending.hold = self.core.hold();
        }
        Ok(pending)
    }

    /// Value of a key, or `None`.
    pub fn get(&self, key: &[u8]) -> Result<Option<Vec<u8>>> {
        self.start_get(key)?.wait()
    }

    /// Like [`Namespace::get`], but does not wait for what it read to be durable.
    pub fn start_get(&self, key: &[u8]) -> Result<Pending<'a, Option<Vec<u8>>, D>> {
        check_key(key)?;
        self.core.run_background();
        self.run(|tree| tree.get(key))
    }

    /// Inserts or replaces a value.
    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<()> {
        self.start_put(key, value)?.wait()
    }

    /// Like [`Namespace::put`], but returns once the change is in the log, without
    /// waiting for it to be durable. It can still wait for room in the log.
    pub fn start_put(&self, key: &[u8], value: &[u8]) -> Result<Pending<'a, (), D>> {
        check_key(key)?;
        if value.len() > MAX_VALUE {
            return Err(Error::ValueTooLarge);
        }
        self.write(self.core.reserve / 2, |tree| tree.put(key, value))
    }

    /// Removes a key. Does not tell whether it existed, because that would be reading: an
    /// application can let someone write and not read.
    pub fn delete(&self, key: &[u8]) -> Result<()> {
        self.start_delete(key)?.wait()
    }

    /// Like [`Namespace::delete`], but returns as [`Namespace::start_put`] does.
    pub fn start_delete(&self, key: &[u8]) -> Result<Pending<'a, (), D>> {
        check_key(key)?;
        self.write(self.core.reserve / 4, |tree| tree.delete(key))
    }

    /// Limit of the namespace and how much of it is in use, or `None` without a limit.
    pub fn quota(&self) -> Result<Option<Quota>> {
        let key = quota_key(self.live.root);
        let found = self.run(|_| self.core.tree(CATALOG).get(&key))?;
        let found = found.wait()?;
        found.map(|value| Quota::decode(&value)).transpose()
    }

    /// Sets how many pages of [`crate::PAGE_SIZE`] bytes the namespace can use, or takes
    /// the limit away. A write that needs more fails with [`Error::QuotaExceeded`].
    ///
    /// With a limit below what is already in use, only writes that need no more pages
    /// work, and deletes. An empty namespace uses one page.
    ///
    /// The first limit counts the pages of the namespace, which reads most of its tree.
    /// **Writes to this namespace wait meanwhile**, each one with its thread. Changing
    /// the limit counts nothing.
    pub fn set_quota(&self, limit: Option<u64>) -> Result<()> {
        let Namespace { core, live } = self;
        let limited = live.limited.write();
        let mut limited = limited.unwrap_or_else(PoisonError::into_inner);
        // Also after a removal, which waits for no more than one page of the count.
        let check = || {
            let removed = live.removed.read();
            let removed = removed.unwrap_or_else(PoisonError::into_inner);
            match *removed {
                Some(_) => Err(Error::NamespaceRemoved),
                None => Ok(removed),
            }
        };
        let pages = match limit {
            Some(_) if !*limited => core.tree(live.root).count_pages(check),
            _ => Ok(0),
        };
        let changed = pages.and_then(|pages| {
            let _expected = core.make_room(core.reserve / 4)?;
            // The entry can only change while the namespace exists.
            let _removed = check()?;
            let (catalog, key) = (core.tree(CATALOG), quota_key(live.root));
            let Some(limit) = limit else {
                return catalog.delete(&key);
            };
            let used = match *limited {
                false => pages,
                true => {
                    let (value, _) = catalog.get(&key)?;
                    let value = value.ok_or(corrupt(CATALOG, "the quota is missing"))?;
                    Quota::decode(&value)?.used
                }
            };
            catalog.put(&key, &Quota { limit, used }.encode())
        });
        if changed.is_ok() {
            *limited = limit.is_some();
        }
        drop(limited);
        match changed {
            // Tells it only when the removal is durable.
            Err(Error::NamespaceRemoved) => self.run(|_| Ok(((), 0)))?.wait(),
            changed => core.finish(changed.map(|lsn| ((), lsn))),
        }
    }

    /// Keys and values in a range, in byte order.
    ///
    /// Returns up to `limit` items, and stops before going over `max_bytes` of
    /// keys and values, but always returns at least one item if there is any. It
    /// is not a snapshot: see D5 in the design.
    pub fn range_scan(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Scan> {
        self.start_range_scan(start, end, limit, max_bytes)?.wait()
    }

    /// Like [`Namespace::range_scan`], but does not wait for what it read to be
    /// durable.
    pub fn start_range_scan(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<Pending<'a, Scan, D>> {
        if limit == 0 || limit > MAX_SCAN {
            return Err(Error::InvalidLimit);
        }
        for bound in [start, end] {
            if let Bound::Included(key) | Bound::Excluded(key) = bound
                && key.len() > MAX_KEY
            {
                return Err(Error::InvalidKey);
            }
        }
        self.core.run_background();
        self.run(|tree| tree.scan(start, end, limit, max_bytes))
    }
}

impl<D: Dir> Core<D> {
    fn tree(&self, root: PageId) -> Tree<'_, D> {
        Tree {
            pager: &self.pager,
            allocator: &self.allocator,
            identities: &self.identities,
            root,
            quota: None,
        }
    }

    /// Answers only when everything the result depends on is durable.
    fn finish<T>(&self, result: Result<(T, u64)>) -> Result<T> {
        self.pending(result)?.wait()
    }

    fn pending<T>(&self, result: Result<(T, u64)>) -> Result<Pending<'_, T, D>> {
        let (value, lsn) = result?;
        Ok(Pending {
            core: self,
            value: Ok(value),
            lsn,
            hold: None,
        })
    }

    /// For a write that was just added to the log.
    fn hold(&self) -> Option<Hold> {
        self.brake.hold(|| self.pager.wal.disk_size())
    }

    fn known(&self, name: &[u8]) -> Option<Arc<Live>> {
        let names = self.names.read().unwrap_or_else(PoisonError::into_inner);
        names.get(name).cloned()
    }

    /// Finds a namespace and remembers it. With the lock, it cannot be removed nor its
    /// root used by another one meanwhile.
    fn find(&self, name: &[u8], _creation: &MutexGuard<'_, ()>) -> Result<Option<Arc<Live>>> {
        if let Some(live) = self.known(name) {
            return Ok(Some(live));
        }
        let Some(value) = self.finish(self.tree(CATALOG).get(name))? else {
            return Ok(None);
        };
        let root = root_from(&value)?;
        // Until it is known here, nobody can write to it nor change its quota.
        let (quota, _) = self.tree(CATALOG).get(&quota_key(root))?;
        let live = Arc::new(Live {
            root,
            removed: RwLock::new(None),
            limited: RwLock::new(quota.is_some()),
        });
        let names = self.names.write();
        let mut names = names.unwrap_or_else(PoisonError::into_inner);
        names.insert(name.to_vec(), Arc::clone(&live));
        Ok(Some(live))
    }

    /// Moves a tree from its name to the list of removed ones.
    ///
    /// The list comes first in the log, so no crash loses the tree. After one between
    /// the two, [`Core::find_removed`] finds both, and the namespace stays whole.
    fn detach(&self, name: &[u8], root: PageId) -> Result<u64> {
        let catalog = self.tree(CATALOG);
        let key = removed_key(root);
        while let Err(e) = catalog.put(&key, &root.to_le_bytes()) {
            let Error::DiskFull = e else {
                return Err(e);
            };
            // The catalog has to grow. This is worth a part of the reserve, as it is
            // what frees all the other pages.
            self.pager.grow_down_to(self.reserve / 4)?;
        }
        catalog.delete(name).inspect_err(|_| {
            // If this fails too, the next opening does it.
            let _ = catalog.delete(&key);
        })
    }

    /// Finds the trees that a previous opening did not finish freeing.
    fn find_removed(&self) -> Result<()> {
        let mut removed = Vec::new();
        self.visit_catalog(Bound::Included(&first_special()), |_, entry| {
            // One that is not known stays as it is.
            if let Entry::Removed(root) = entry {
                removed.push(root);
            }
        })?;
        if removed.is_empty() {
            return Ok(());
        }
        let mut used = HashSet::new();
        self.visit_catalog(Bound::Unbounded, |_, entry| {
            if let Entry::Name(root) = entry {
                used.insert(root);
            }
        })?;
        for &root in removed.iter().filter(|root| used.contains(root)) {
            self.tree(CATALOG).delete(&removed_key(root))?;
        }
        removed.retain(|root| !used.contains(root));
        lock(&self.signal).removed = removed;
        Ok(())
    }

    fn visit_catalog(
        &self,
        start: Bound<&[u8]>,
        mut visit: impl FnMut(&[u8], Entry),
    ) -> Result<()> {
        let mut from = start.map(<[u8]>::to_vec);
        loop {
            let start = from.as_ref().map(|key| &key[..]);
            let tree = self.tree(CATALOG);
            let (scan, _) = tree.scan(start, Bound::Unbounded, MAX_SCAN, usize::MAX)?;
            for (key, value) in &scan.items {
                visit(key, Entry::decode(key, value)?);
            }
            match scan.items.into_iter().next_back() {
                Some((last, _)) if scan.more => from = Bound::Excluded(last),
                _ => return Ok(()),
            }
        }
    }

    /// Frees the pages of the removed trees, a few at a time.
    fn purge(&self) {
        let _guard = FailOnPanic(&self.pager);
        loop {
            let root = {
                let mut signal = lock(&self.signal);
                while signal.removed.is_empty() && !signal.closing {
                    let wait = self.changed.wait(signal);
                    signal = wait.unwrap_or_else(PoisonError::into_inner);
                }
                if signal.closing {
                    return;
                }
                signal.removed[0]
            };
            match self.purge_part(root) {
                Ok(true) => {}
                Ok(false) => continue,
                Err(Error::Failed(_)) => return,
                Err(Error::DiskFull | Error::Io(_)) => {
                    let signal = lock(&self.signal);
                    let is_open = |signal: &mut Signal| !signal.closing;
                    let wait = self
                        .changed
                        .wait_timeout_while(signal, PURGE_PAUSE, is_open);
                    drop(wait.unwrap_or_else(PoisonError::into_inner));
                    continue;
                }
                // Damaged. The next opening tries again, and `verify` tells where.
                Err(_) => {}
            }
            // Only this thread takes any out.
            lock(&self.signal).removed.remove(0);
        }
    }

    /// Frees a few pages of a removed tree. Returns whether there is nothing else to do,
    /// also because the database is closing.
    fn purge_part(&self, root: PageId) -> Result<bool> {
        let mut last = 0;
        for _ in 0..PURGE_BURST {
            let _expected = self.make_room(self.reserve / 4)?;
            // After the wait, which ends early in this case.
            if lock(&self.signal).closing {
                return Ok(true);
            }
            let _purging = lock(&self.purging);
            let Some(lsn) = self.tree(root).drop_part()? else {
                let catalog = self.tree(CATALOG);
                // Before the root can belong to another namespace.
                catalog.delete(&quota_key(root))?;
                // Together, or a crash could lose the root or free it twice.
                catalog.delete_and_free(&removed_key(root), Some(root))?;
                return Ok(true);
            };
            last = lsn;
        }
        // Also slows down with the other writes when the log is close to its limit.
        let mut pending = self.pending(Ok(((), last)))?;
        pending.hold = self.hold();
        pending.wait()?;
        Ok(false)
    }

    /// In a simulation, does a part of what the threads would do.
    fn run_background(&self) {
        if !self.env.is_simulated() {
            return;
        }
        let Ok(_running) = self.in_background.try_lock() else {
            return;
        };
        if self.env.happens(4) {
            self.pager.space.refresh(&self.pager.wal);
        }
        if self.env.happens(2) {
            self.run_requested_checkpoint();
        }
        self.brake.run_once();
        if !self.env.happens(2) {
            return;
        }
        let Some(root) = lock(&self.signal).removed.first().copied() else {
            return;
        };
        match self.purge_part(root) {
            // The same as in `purge`, but the next time is the pause.
            Ok(false) | Err(Error::Failed(_) | Error::DiskFull | Error::Io(_)) => {}
            Ok(true) | Err(_) => _ = lock(&self.signal).removed.remove(0),
        }
    }

    /// Waits a little for the background to finish a checkpoint. In a simulation, makes
    /// the one that was requested.
    fn wait_for_checkpoint<'a>(&'a self, signal: MutexGuard<'a, Signal>) -> MutexGuard<'a, Signal> {
        if self.env.is_simulated() {
            drop(signal);
            self.run_requested_checkpoint();
            return lock(&self.signal);
        }
        let wait = self.changed.wait_timeout(signal, Duration::from_millis(50));
        wait.unwrap_or_else(PoisonError::into_inner).0
    }

    fn run_requested_checkpoint(&self) {
        if std::mem::take(&mut lock(&self.signal).requested) {
            self.background_checkpoint();
        }
    }

    /// Waits until the log can take one more write, leaving `floor` bytes free on
    /// the disk. The result must live until the write is in the log.
    fn make_room(&self, floor: u64) -> Result<Expected<'_>> {
        self.run_background();
        self.wait_for_log_space()?;
        let Pager { space, wal, .. } = &self.pager;
        let expected = space.expect(WRITE_COST);
        let mut last_checkpoint = None;
        loop {
            self.pager.check_health()?;
            let (left, before) = match space.known(floor) {
                Some(left) => (left, None),
                None => {
                    // Before the question. A refusal is only right if the answer came
                    // after everything that could give room back.
                    let before = self.progress(&lock(&self.signal));
                    (space.left(floor, wal)?, Some(before))
                }
            };
            let refused = before.filter(|_| left < floor);
            // Early enough that writes rarely have to wait, but not all the time.
            let early = left < self.reserve && wal.disk_size() >= self.reserve / 8;
            if refused.is_none() && !early {
                return Ok(expected);
            }
            let mut signal = lock(&self.signal);
            let now = self.progress(&signal);
            if now.has_old_segments && !signal.requested {
                signal.requested = true;
                self.changed.notify_all();
            }
            let Some(before) = refused else {
                return Ok(expected);
            };
            // The one in progress may have started too early to help. More than two are not
            // worth the wait, even if another one gave room back during the question.
            if before.finished >= *last_checkpoint.get_or_insert(before.finished + 2) {
                return Err(Error::DiskFull);
            }
            if before.oldest_segment != now.oldest_segment || before.closing != now.closing {
                // Asks again. This ends, since after the second checkpoint it decides.
                continue;
            }
            // Nothing to remove, or no other checkpoint will come.
            if !now.has_old_segments || now.closing {
                return Err(Error::DiskFull);
            }
            drop(self.wait_for_checkpoint(signal));
        }
    }

    fn progress(&self, signal: &Signal) -> Progress {
        let (has_old_segments, oldest_segment) = self.pager.wal.old_segments();
        Progress {
            has_old_segments,
            oldest_segment,
            finished: signal.finished,
            closing: signal.closing,
        }
    }

    fn wait_for_log_space(&self) -> Result<()> {
        let size = self.pager.wal.disk_size();
        if size < self.max_log_size / 2 {
            return Ok(());
        }
        let mut signal = lock(&self.signal);
        if !signal.requested {
            signal.requested = true;
            self.changed.notify_all();
        }
        // When closing, no checkpoint will come, and only `purge` can be here. The segment
        // in use cannot be removed. If it alone is this large, after a large batch or with
        // a smaller limit than before, only another write makes the log leave it.
        let wal = &self.pager.wal;
        while wal.disk_size() >= self.max_log_size && wal.has_old_segments() && !signal.closing {
            self.pager.check_health()?;
            signal.requested = true;
            signal = self.wait_for_checkpoint(signal);
        }
        Ok(())
    }

    /// Keeps the free space up to date, so that writes do not have to ask.
    fn watch_space(&self) {
        while !lock(&self.signal).closing {
            self.pager.space.refresh(&self.pager.wal);
            thread::park_timeout(space::INTERVAL);
        }
    }

    fn run_checkpoints(&self) {
        let _guard = FailOnPanic(&self.pager);
        loop {
            {
                let mut signal = lock(&self.signal);
                while !signal.requested && !signal.closing {
                    let wait = self.changed.wait(signal);
                    signal = wait.unwrap_or_else(PoisonError::into_inner);
                }
                if signal.closing {
                    return;
                }
                signal.requested = false;
            }
            if !self.background_checkpoint() {
                return;
            }
        }
    }

    /// Returns false if it stopped the database.
    fn background_checkpoint(&self) -> bool {
        if let Err(e) = self.checkpoint(false) {
            // Without checkpoints the log would grow until writes stop anyway.
            self.pager.fail(match e {
                Error::Io(e) => e.kind(),
                Error::Failed(kind) => kind,
                _ => std::io::ErrorKind::InvalidData,
            });
            return false;
        }
        true
    }

    fn checkpoint(&self, closing: bool) -> Result<()> {
        let result = self.make_checkpoint(closing);
        match result {
            Ok(()) => {
                self.brake.check(self.pager.wal.disk_size());
                lock(&self.signal).finished += 1;
                self.changed.notify_all();
            }
            // Holding writes back would not help anymore.
            Err(_) => self.brake.release(),
        }
        result
    }

    fn make_checkpoint(&self, closing: bool) -> Result<()> {
        let mut control = lock(&self.control);
        self.pager.check_health()?;
        let (redo, pages) = self.pager.start_checkpoint();
        for burst in pages.chunks(CHECKPOINT_BURST) {
            for &(index, id) in burst {
                self.pager.flush(index, id)?;
            }
            let in_hurry = self.pager.wal.disk_size() > brake::start(self.max_log_size);
            if !closing && !in_hurry && !lock(&self.signal).closing {
                self.env.sleep(Duration::from_millis(1));
            }
        }
        self.pager.sync()?;
        if let Some(last) = redo.0.checked_sub(1) {
            self.pager.wal.wait_durable(Lsn(last)).map_err(from_log)?;
        }
        let (file, state) = &mut *control;
        let saved = state.save(file, redo.0, closing);
        saved.map_err(|e| self.pager.fail(e.kind()))?;
        self.pager.wal.remove_before(redo).map_err(from_log)?;
        Ok(())
    }
}

struct FailOnPanic<'a, D: Dir>(&'a Pager<D>);

impl<D: Dir> Drop for FailOnPanic<'_, D> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.fail(std::io::ErrorKind::Other);
        }
    }
}

fn lost(reason: &'static str) -> Error {
    Error::Corrupt {
        page: None,
        reason,
        cause: None,
    }
}

fn open_log<D: Dir>(
    log: D,
    state: &State,
    options: noether_wal::Options,
    env: &Env,
) -> Result<Wal<D>> {
    let redo = Lsn(state.redo);
    #[cfg(feature = "simulation")]
    if env.is_simulated() {
        return Wal::open_inline(log, state.database, redo, options).map_err(from_log);
    }
    #[cfg(not(feature = "simulation"))]
    let _ = env;
    Wal::open(log, state.database, redo, options).map_err(from_log)
}

fn check_key(key: &[u8]) -> Result<()> {
    if key.is_empty() || key.len() > MAX_KEY {
        return Err(Error::InvalidKey);
    }
    Ok(())
}

fn check_name(name: &[u8]) -> Result<()> {
    if name.is_empty() || name.len() > MAX_NAME {
        return Err(Error::InvalidName);
    }
    Ok(())
}

fn has_segments<D: Dir>(log: &D) -> Result<bool> {
    let names = log.list()?;
    Ok(names.iter().any(|name| is_segment(name).is_ok_and(|is| is)))
}

/// Control file of an existing database, or `None` if it was never created.
fn find<D: Dir>(data: &D) -> Result<Option<(D::File, State)>> {
    if !data.list()?.iter().any(|name| name == CONTROL) {
        return Ok(None);
    }
    let file = data.open(CONTROL)?;
    Ok(control::load(&file)?.map(|state| (file, state)))
}

/// Data file, control file, its state, and the log.
type Files<D> = (<D as Dir>::File, <D as Dir>::File, State, Wal<D>);

/// Creates the files. The control file is the last, and only a valid one makes
/// the database exist, so an interrupted creation simply starts over.
fn create<D: Dir>(
    data: &D,
    log: D,
    log_options: noether_wal::Options,
    env: &Env,
) -> Result<Files<D>> {
    let mut state = State::new(env.random()?);
    let pages = alloc::initial_pages(CATALOG, state.tag());
    let initial_size = (pages.len() * PAGE_SIZE) as u64;
    let open = |name: &str| match data.create(name) {
        Err(e) if e.kind() == io::ErrorKind::AlreadyExists => data.open(name),
        result => result,
    };
    let file = open(DATA)?;
    let mut has_data = file.size()? > initial_size;
    for name in log.list()? {
        has_data |= is_segment(&name).map_err(from_log)? && log.open(&name)?.size()? > 0;
    }
    if has_data {
        return Err(lost("the control file is missing or damaged"));
    }
    for mut page in pages {
        page.seal();
        file.write_all_at(page.bytes(), page.id() * PAGE_SIZE as u64)?;
    }
    file.sync()?;
    let wal = open_log(log, &state, log_options, env)?;
    let control_file = open(CONTROL)?;
    data.sync()?;
    state.save(&control_file, Lsn::FIRST.0, false)?;
    Ok((file, control_file, state, wal))
}

/// Refuses the data file of another database.
fn check_tag(file: &impl LogFile, state: &State) -> Result<()> {
    let mut page = Page::zeroed();
    file.read_exact_at(page.bytes_mut(), 0)
        .map_err(|e| match e.kind() {
            io::ErrorKind::UnexpectedEof => lost("the data file is incomplete"),
            // The disk failed, which tells nothing about the data.
            _ => e.into(),
        })?;
    // If it is torn, the log has it whole.
    if page.is_intact() && page.tag() != state.tag() {
        return Err(lost("the data file belongs to another database"));
    }
    Ok(())
}

/// Refuses a data file with changes after the end of the log: that end was
/// acknowledged and then lost.
fn check_log_covers(file: &impl LogFile, end: Lsn) -> Result<()> {
    const CHUNK: u64 = 256;
    let count = file.size()? / PAGE_SIZE as u64;
    let mut page = Page::zeroed();
    let mut buffer = vec![0; CHUNK as usize * PAGE_SIZE];
    for first in (0..count).step_by(CHUNK as usize) {
        let len = CHUNK.min(count - first) as usize * PAGE_SIZE;
        file.read_exact_at(&mut buffer[..len], first * PAGE_SIZE as u64)?;
        for bytes in buffer[..len].as_chunks().0 {
            *page.bytes_mut() = *bytes;
            // Torn pages are normal here, and the log has them whole.
            if page.lsn() >= end.0 && page.is_intact() {
                return Err(corrupt(page.id(), "changed after the end of the log"));
            }
        }
    }
    Ok(())
}

/// Refuses records of a later version before anything is changed because of the ones
/// that come before them.
fn check_versions<D: Dir>(wal: &Wal<D>, redo: Lsn) -> Result<()> {
    let checked = wal.replay(redo, |_, bytes| match record::is_known(bytes) {
        true => Ok(()),
        false => Err(noether_wal::Error::UnsupportedVersion),
    });
    checked.map_err(from_log)
}

/// Applies the log from `redo` on.
fn recover<D: Dir>(pager: &Pager<D>, redo: Lsn) -> Result<()> {
    let mut failure = None;
    let result = pager.wal.replay(redo, |lsn, bytes| {
        let applied = record::read(bytes, |id, change| {
            pager.run(|| match change {
                Change::Image(image) => {
                    // What is in the file may be torn, so it is not read.
                    let slot = pager.fresh(id)?;
                    let mut page = Page::zeroed();
                    page.bytes_mut().copy_from_slice(image);
                    if page.id() != id {
                        return Err(corrupt(id, "log record for another page").into());
                    }
                    page.check_structure().map_err(|why| corrupt(id, why))?;
                    pager.install(slot, page, lsn.0);
                    Ok(())
                }
                Change::Delta { before, ranges } => {
                    let slot = pager.write(id)?;
                    if slot.page.lsn() != before {
                        return Err(corrupt(id, "does not match the log").into());
                    }
                    let mut page = slot.page.clone();
                    record::apply(&mut page, ranges);
                    page.check_structure().map_err(|why| corrupt(id, why))?;
                    pager.install(slot, page, lsn.0);
                    Ok(())
                }
            })
        });
        match applied {
            Some(Ok(())) => return Ok(()),
            Some(Err(e)) => failure = Some(e),
            None => failure = Some(lost("malformed log record")),
        }
        // Only stops the reading. The real error is in `failure`.
        Err(noether_wal::Error::InvalidRecordSize(bytes.len()))
    });
    match failure {
        Some(e) => Err(e),
        None => result.map_err(from_log),
    }
}

#[cfg(test)]
#[path = "room_tests.rs"]
mod room_tests;

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::atomic::{AtomicBool, Ordering};

    use std::collections::BTreeMap;

    use super::*;
    use crate::common::{Disk, Rng};
    use crate::page::{BITMAP_PAGES, Kind, Reference, Value};

    fn new() -> Db<Disk> {
        let options = Options {
            cache_pages: MIN_CACHE_PAGES,
            ..Options::default()
        };
        Db::open_in(Disk::default(), Disk::default(), options).unwrap()
    }

    fn reference(tree: &Tree<'_, Disk>, key: &[u8]) -> Reference {
        let leaf = tree.pager.read(tree.root).unwrap();
        match leaf.page.value(leaf.page.find(key).unwrap()) {
            Value::Overflow(reference) => reference,
            Value::Inline(_) => panic!("the value is in the leaf"),
        }
    }

    /// A reader can have the reference while the value is replaced.
    #[test]
    fn an_old_reference_never_reads_another_value() {
        let db = new();
        let space = db.create_namespace(b"a").unwrap();
        let tree = db.core.tree(space.live.root);
        space.put(b"k", &[1; 9000]).unwrap();
        let old = reference(&tree, b"k");
        space.delete(b"k").unwrap();
        space.put(b"other", &[2; 9000]).unwrap();
        let new = reference(&tree, b"other");
        assert_eq!(old.page, new.page, "the pages were not reused");
        assert_eq!(tree.overflow(old).unwrap(), None);
        assert_eq!(tree.overflow(new).unwrap(), Some(vec![2; 9000]));
    }

    /// The power goes out after each record of a removal. What was not finished is
    /// undone or goes on, and no page is lost or used twice.
    #[test]
    fn a_removal_can_stop_after_any_record() {
        let (data, log) = <(Disk, Disk)>::default();
        let options = Options {
            cache_pages: MIN_CACHE_PAGES,
            ..Options::default()
        };
        let open = |data: Disk, log: Disk| Db::open_in(data, log, options.clone()).unwrap();
        let db = open(data.clone(), log.clone());
        db.create_namespace(b"kept").unwrap();
        let kept = db.verify_shared().unwrap();
        let space = db.create_namespace(b"gone").unwrap();
        for i in 0..150u16 {
            let len = if i % 4 == 0 { 9000 } else { 500 };
            space
                .put(&i.to_be_bytes().repeat(100), &vec![1; len])
                .unwrap();
        }
        let whole = db.verify_shared().unwrap();
        let check = |lsn: u64, is_there: bool| {
            db.core.pager.wal.wait_durable(Lsn(lsn)).unwrap();
            let (data, log) = data.snapshot_both(&log);
            let after = open(data, log);
            assert_eq!(after.verify_shared().unwrap().leaked, 0);
            assert_eq!(after.namespace(b"gone").unwrap().is_some(), is_there);
            if is_there {
                assert_eq!(after.verify_shared().unwrap(), whole);
                assert!(after.remove_namespace(b"gone").unwrap());
            }
            while after.verify_shared().unwrap() != kept {
                assert_eq!(after.verify_shared().unwrap().leaked, 0);
                thread::yield_now();
            }
        };
        let root = space.live.root;
        let (catalog, tree) = (db.core.tree(CATALOG), db.core.tree(root));
        let key = removed_key(root);
        check(catalog.put(&key, &root.to_le_bytes()).unwrap(), true);
        check(catalog.delete(b"gone").unwrap(), false);
        let mut parts = 0;
        while let Some(lsn) = tree.drop_part().unwrap() {
            check(lsn, false);
            parts += 1;
        }
        assert!(parts > 10, "{parts}");
        check(catalog.delete_and_free(&key, Some(root)).unwrap(), false);
        assert_eq!(db.verify_shared().unwrap(), kept);
    }

    /// The limit and the keys of each namespace.
    type Contents = BTreeMap<Vec<u8>, (Option<u64>, BTreeMap<Vec<u8>, Vec<u8>>)>;

    fn contents(db: &Db<Disk>) -> Contents {
        let mut names = Vec::new();
        let visit = |name: &[u8], _: Entry| names.push(name.to_vec());
        db.core.visit_catalog(Bound::Unbounded, visit).unwrap();
        names.retain(|name| name.len() <= MAX_NAME);
        let all = |name: Vec<u8>| {
            let space = db.namespace(&name).unwrap().unwrap();
            let all = space.range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX);
            let limit = space.quota().unwrap().map(|quota| quota.limit);
            (name, (limit, all.unwrap().items.into_iter().collect()))
        };
        names.into_iter().map(all).collect()
    }

    enum Step {
        Create(Vec<u8>),
        Remove(Vec<u8>),
        Quota(Vec<u8>, Option<u64>),
        Put(Vec<u8>, Vec<u8>, usize),
        Delete(Vec<u8>, Vec<u8>),
    }

    /// Runs the steps, and then opens the database as if the power had gone out after
    /// each record that they added to the log. Each step must be there whole or not at
    /// all, and no page can be lost.
    fn stop_after_every_record(data: &Disk, log: &Disk, steps: Vec<Step>) -> usize {
        let options = Options {
            cache_pages: MIN_CACHE_PAGES,
            ..Options::default()
        };
        let open = |data: Disk, log: Disk| Db::open_in(data, log, options.clone()).unwrap();
        let db = open(data.clone(), log.clone());
        let (data, log) = data.snapshot_both(log);
        let leaked = db.verify_shared().unwrap().leaked;
        let wal = &db.core.pager.wal;
        let start = wal.next_lsn();
        // What there is after each step, and where the log was by then.
        let mut states = vec![(start, contents(&db))];
        for step in steps {
            let mut now = states[states.len() - 1].1.clone();
            match step {
                Step::Create(name) => {
                    db.create_namespace(&name).unwrap();
                    now.insert(name, Default::default());
                }
                Step::Remove(name) => {
                    assert!(db.remove_namespace(&name).unwrap());
                    now.remove(&name);
                }
                Step::Quota(name, limit) => {
                    let space = db.namespace(&name).unwrap().unwrap();
                    space.set_quota(limit).unwrap();
                    now.get_mut(&name).unwrap().0 = limit;
                }
                Step::Put(name, key, len) => {
                    let value = vec![states.len() as u8; len];
                    let space = db.namespace(&name).unwrap().unwrap();
                    match space.put(&key, &value) {
                        // Changes nothing.
                        Err(Error::QuotaExceeded) => {}
                        result => {
                            result.unwrap();
                            now.get_mut(&name).unwrap().1.insert(key, value);
                        }
                    }
                }
                Step::Delete(name, key) => {
                    let space = db.namespace(&name).unwrap().unwrap();
                    space.delete(&key).unwrap();
                    now.get_mut(&name).unwrap().1.remove(&key);
                }
            }
            states.push((wal.next_lsn(), now));
        }
        let mut records = Vec::new();
        let keep = |_, record: &[u8]| {
            records.push(record.to_vec());
            Ok(())
        };
        wal.replay(start, keep).unwrap();
        let (database, redo) = {
            let control = lock(&db.core.control);
            (control.1.database, Lsn(control.1.redo))
        };
        let check = |count: usize| {
            let (data, log) = data.snapshot_both(&log);
            let log_options = noether_wal::Options::default();
            let cut = Wal::open(log.clone(), database, redo, log_options).unwrap();
            assert_eq!(cut.next_lsn(), start);
            for record in &records[..count] {
                cut.append(record).unwrap();
            }
            cut.close().unwrap();
            let db = open(data, log);
            let context = format!("after {count} of {} records", records.len());
            assert_eq!(db.verify_shared().unwrap().leaked, leaked, "{context}");
            let end = start.0 + count as u64;
            // The last step that is whole, and the next one if it has just a part.
            let last = states.partition_point(|(after, _)| after.0 <= end) - 1;
            let next = states.get(last + 1).filter(|_| states[last].0.0 < end);
            let found = contents(&db);
            let matches = found == states[last].1 || next.is_some_and(|next| found == next.1);
            assert!(matches, "{context}, step {last}");
        };
        thread::scope(|scope| {
            for first in 0..4 {
                let (check, count) = (&check, records.len());
                scope.spawn(move || (first..=count).step_by(4).for_each(check));
            }
        });
        records.len()
    }

    #[test]
    fn a_crash_during_a_creation_loses_no_page() {
        let (data, log) = <(Disk, Disk)>::default();
        // The catalog splits, and gets one more level.
        let steps = (0..40u16).map(|i| Step::Create(vec![(i * 7 % 40) as u8; 250]));
        stop_after_every_record(&data, &log, steps.collect());
    }

    #[test]
    fn a_crash_during_any_change_loses_no_page() {
        let records = check_any_change([None, None]);
        assert!(records >= 260, "{records}");
    }

    /// After each record, `verify` compares the count of each quota with the pages.
    #[test]
    fn a_crash_never_leaves_a_quota_with_a_wrong_count() {
        let records = check_any_change([Some(1000), Some(60)]);
        // The second limit refuses some.
        assert!(records >= 230, "{records}");
    }

    /// Splits, new roots, large values, and pages that are left empty.
    fn check_any_change(limits: [Option<u64>; 2]) -> usize {
        let (data, log) = <(Disk, Disk)>::default();
        let name = |i: usize| vec![b'a' + i as u8; 200];
        let key = |i: usize| vec![(i * 37 % 150) as u8; 400];
        let mut steps: Vec<_> = (0..2).map(|i| Step::Create(name(i))).collect();
        for i in 0..150 {
            // The first one counts what is there already.
            if i == 10 && limits[0].is_some() {
                steps.extend((0..2).map(|i| Step::Quota(name(i), limits[i])));
            }
            let len = [100, 1000, 9000, 1][i % 4];
            steps.push(Step::Put(name(i % 2), key(i), len));
        }
        // Other sizes, so that values move into the leaf and out of it.
        for i in 0..40 {
            let len = [60_000, 10, 1500][i % 3];
            steps.push(Step::Put(name(i % 2), key(i), len));
        }
        steps.push(Step::Remove(name(1)));
        steps.push(Step::Create(name(1)));
        if limits[0].is_some() {
            steps.push(Step::Quota(name(0), Some(2000)));
            steps.push(Step::Quota(name(1), Some(2)));
            steps.push(Step::Quota(name(1), None));
        }
        steps.extend((0..150).step_by(2).map(|i| Step::Delete(name(0), key(i))));
        stop_after_every_record(&data, &log, steps)
    }

    /// The first pages after a bitmap that is full need another one.
    #[test]
    fn a_crash_while_a_bitmap_is_added_loses_no_page() {
        for free in 0..3 {
            let (data, log) = <(Disk, Disk)>::default();
            let db = Db::open_in(data.clone(), log.clone(), Options::default()).unwrap();
            db.create_namespace(b"a").unwrap();
            // Nothing refers to these.
            let mut left = BITMAP_PAGES - 3 - free;
            while left > 0 {
                let count = left.min(64);
                let taken = db.core.pager.run(|| {
                    let mut allocation = db.core.allocator.begin(&db.core.pager);
                    for _ in 0..count {
                        drop(allocation.take()?);
                    }
                    allocation.commit(Vec::new())
                });
                taken.unwrap();
                left -= count;
            }
            db.close().unwrap();
            let steps = vec![
                Step::Create(b"b".to_vec()),
                Step::Put(b"b".to_vec(), b"k".to_vec(), 9000),
                Step::Create(b"c".to_vec()),
                Step::Delete(b"b".to_vec(), b"k".to_vec()),
            ];
            stop_after_every_record(&data, &log, steps);
        }
    }

    /// They are in the middle of the names, and can be more than what is asked for.
    #[test]
    fn removed_trees_are_never_listed() {
        let db = new();
        let names = [vec![1], vec![255; 248], vec![255; 255]];
        for name in &names {
            db.create_namespace(name).unwrap();
        }
        for root in 1000..1050u64 {
            let value = root.to_le_bytes();
            db.core
                .tree(CATALOG)
                .put(&removed_key(root), &value)
                .unwrap();
        }
        for limit in 1..=4 {
            let list = db.list_namespaces(Bound::Unbounded, limit).unwrap();
            assert_eq!(list.names, names[..limit.min(3)]);
            assert_eq!(list.more, limit < 3);
        }
        let last = db.list_namespaces(Bound::Excluded(&names[1]), 1).unwrap();
        assert_eq!((&last.names[..], last.more), (&names[2..], false));
    }

    fn put_in_catalog(db: &Db<Disk>, key: &[u8], value: &[u8]) {
        let lsn = db.core.tree(CATALOG).put(key, value).unwrap();
        db.core.finish(Ok(((), lsn))).unwrap();
    }

    fn why(result: Result<Report>) -> &'static str {
        match result {
            Err(Error::Corrupt { reason, .. }) => reason,
            other => panic!("{other:?}"),
        }
    }

    /// An entry from a version that knows more is never removed, nor taken for a removed
    /// tree, and `verify` does not hide it.
    #[test]
    fn unknown_entries_are_kept_and_told() {
        let (data, log) = <(Disk, Disk)>::default();
        let open = || Db::open_in(data.clone(), log.clone(), Options::default()).unwrap();
        let db = open();
        let a = db.create_namespace(b"a").unwrap();
        a.put(b"k", b"v").unwrap();
        let root = a.live.root.to_le_bytes();
        // Removed, but not freed when the database closes.
        db.create_namespace(b"b").unwrap();
        let removed = db.namespace(b"b").unwrap().unwrap().live.root;
        db.core.detach(b"b", removed).unwrap();
        // Almost the key of a removed tree.
        let mut near = removed_key(a.live.root);
        near[0] = 254;
        let keys = [near, vec![255; 300], vec![7; 256]];
        for key in &keys {
            put_in_catalog(&db, key, &root);
        }
        assert_eq!(why(db.verify_shared()), "unknown entry");
        db.close().unwrap();
        let db = open();
        // The one that is known is freed anyway.
        let catalog = db.core.tree(CATALOG);
        while catalog.get(&removed_key(removed)).unwrap().0.is_some() {
            thread::yield_now();
        }
        assert_eq!(why(db.verify_shared()), "unknown entry");
        assert_eq!(
            db.namespace(b"a").unwrap().unwrap().get(b"k").unwrap(),
            Some(b"v".into())
        );
        let list = db.list_namespaces(Bound::Unbounded, 10).unwrap();
        assert_eq!(list.names, [b"a"]);
        for key in &keys {
            assert_eq!(catalog.get(key).unwrap().0.as_deref(), Some(&root[..]));
            catalog.delete(key).unwrap();
        }
        assert_eq!(db.verify_shared().unwrap().pages, 2);
    }

    #[test]
    fn verify_tells_a_wrong_quota() {
        let db = new();
        let a = db.create_namespace(b"a").unwrap();
        a.set_quota(Some(10)).unwrap();
        let key = quota_key(a.live.root);
        for used in [0, 2] {
            put_in_catalog(&db, &key, &Quota { limit: 10, used }.encode());
            assert_eq!(why(db.verify_shared()), "the quota has a wrong count");
        }
        // As after a version that does not count. Removing keys works, and the first
        // limit counts again.
        a.put(b"k", &[1; 9000]).unwrap();
        put_in_catalog(&db, &key, &Quota { limit: 10, used: 1 }.encode());
        a.delete(b"k").unwrap();
        a.set_quota(None).unwrap();
        a.set_quota(Some(10)).unwrap();
        db.verify_shared().unwrap();
        put_in_catalog(&db, &quota_key(999), &Quota { limit: 1, used: 1 }.encode());
        assert_eq!(db.verify_shared().unwrap().orphan_quotas, 1);
        // What an orphan says does not matter, but what the others say does.
        put_in_catalog(&db, &quota_key(999), b"short");
        assert_eq!(db.verify_shared().unwrap().orphan_quotas, 1);
        put_in_catalog(&db, &key, b"short");
        assert_eq!(why(db.verify_shared()), "bad quota");
    }

    /// The orphans do not hide what comes after them.
    #[test]
    fn verify_goes_on_after_an_orphan_quota() {
        let db = new();
        let a = db.create_namespace(b"a").unwrap();
        a.put(b"k", b"v").unwrap();
        let root = a.live.root;
        for root in 50..60 {
            leave_quota(&db, root);
        }
        let report = db.verify_shared().unwrap();
        let found = (
            report.keys,
            report.pages,
            report.leaked,
            report.orphan_quotas,
        );
        assert_eq!(
            found,
            (
                1,
                db.core.tree(CATALOG).count_pages(|| Ok(())).unwrap() + 1,
                0,
                10
            )
        );
        // Loses the tree of `a`, without freeing it.
        db.core.tree(CATALOG).delete(b"a").unwrap();
        let report = db.verify_shared().unwrap();
        assert_eq!(
            (report.keys, report.leaked, report.orphan_quotas),
            (0, 1, 10)
        );
        // With a tree still to be freed, it is not an orphan.
        put_in_catalog(&db, &removed_key(root), &root.to_le_bytes());
        leave_quota(&db, root);
        assert_eq!(db.verify_shared().unwrap().orphan_quotas, 10);
        // One page is free but still in use.
        put_in_catalog(&db, b"b", &999_u64.to_le_bytes());
        db.verify_shared().unwrap_err();
    }

    /// Not even if it refers to pages that make no sense.
    #[test]
    fn a_damaged_orphan_quota_does_not_stop_a_creation() {
        let db = new();
        // The value takes pages 2 and 3, so the next root is 4.
        put_in_catalog(&db, &quota_key(4), &[1; LARGE_QUOTA]);
        let (pager, catalog) = (&db.core.pager, db.core.tree(CATALOG));
        let break_value = || {
            let slot = pager.write(2)?;
            let page = Page::new(Kind::Leaf, 2, 0);
            pager.commit(vec![crate::pager::Change { slot, page }])
        };
        pager.run(break_value).unwrap();
        catalog.get(&quota_key(4)).unwrap_err();
        let a = db.create_namespace(b"a").unwrap();
        assert_eq!((a.live.root, a.quota().unwrap()), (4, None));
        a.put(b"k", &[1; 9000]).unwrap();
        let report = db.verify_shared().unwrap();
        assert_eq!((report.leaked, report.orphan_quotas), (2, 0));
    }

    /// Bytes of a damaged quota that take two pages of their own.
    const LARGE_QUOTA: usize = 5000;

    /// Puts the page of an entry of the catalog with other bytes, as damage would.
    fn change_page(db: &Db<Disk>, id: PageId, change: impl Fn(&mut Page)) {
        let pager = &db.core.pager;
        let run = || {
            let slot = pager.write(id)?;
            let mut page = slot.page.clone();
            change(&mut page);
            pager.commit(vec![crate::pager::Change { slot, page }])
        };
        let lsn = pager.run(run).unwrap();
        db.core.finish(Ok(((), lsn))).unwrap();
    }

    fn outcome(db: &Db<Disk>) -> std::result::Result<Report, &'static str> {
        db.verify_shared().map_err(|e| match e {
            Error::Corrupt { reason, .. } => reason,
            e => panic!("{e}"),
        })
    }

    /// Every other damage is told in the same way with orphans of any kind around it.
    #[test]
    fn orphan_quotas_hide_no_other_damage() {
        type Damage = fn(&Db<Disk>, PageId, PageId);
        let quota = |limit, used| Quota { limit, used }.encode();
        let damages: [(&str, std::result::Result<u64, &str>, Damage); 13] = [
            ("nothing", Ok(0), |_, _, _| {}),
            ("a lost tree", Ok(4), |db, _, _| {
                db.core.tree(CATALOG).delete(b"b").map(drop).unwrap();
            }),
            ("a tree used twice", Err("page used twice"), |db, a, _| {
                put_in_catalog(db, b"c", &a.to_le_bytes());
            }),
            (
                "a removed tree in the free pages",
                Err("not a tree page"),
                |db, a, _| {
                    // The first page of a value of `a`.
                    let page = reference(&db.core.tree(a), b"k").page;
                    put_in_catalog(db, &removed_key(page), &page.to_le_bytes());
                },
            ),
            (
                "a root marked as free",
                Err("page in use is marked as free"),
                |db, a, _| {
                    change_page(db, 0, |page| page.flip_bit(a as usize));
                },
            ),
            ("a page marked as used", Ok(1), |db, _, _| {
                change_page(db, 0, |page| page.flip_bit(5000));
            }),
            ("a lost value", Err("not the expected value"), |db, _, b| {
                let id = reference(&db.core.tree(b), b"k").page;
                change_page(db, id, |page| *page = Page::new(Kind::Leaf, page.id(), 0));
            }),
            (
                "a quota with less",
                Err("the quota has a wrong count"),
                |_, _, _| {},
            ),
            (
                "a quota with more",
                Err("the quota has a wrong count"),
                |_, _, _| {},
            ),
            ("a short quota", Err("bad quota"), |db, a, _| {
                put_in_catalog(db, &quota_key(a), &[1; 15]);
            }),
            (
                "a quota where there was none",
                Err("the quota has a wrong count"),
                |db, _, b| {
                    leave_quota(db, b);
                },
            ),
            ("an unknown entry", Err("unknown entry"), |db, a, _| {
                put_in_catalog(db, &[255; 300], &a.to_le_bytes());
            }),
            ("a bad removed tree", Err("bad removed tree"), |db, a, _| {
                put_in_catalog(db, &removed_key(77), &a.to_le_bytes());
            }),
        ];
        for (name, expected, damage) in damages {
            for orphans in 0..5 {
                let context = format!("{name}, with orphans {orphans}");
                let db = new();
                for name in [b"a", b"b"] {
                    let space = db.create_namespace(name).unwrap();
                    space.put(b"k", &[name[0]; 9000]).unwrap();
                }
                let root = |name| db.namespace(name).unwrap().unwrap().live.root;
                let (a, b) = (root(b"a"), root(b"b"));
                let space = db.namespace(b"a").unwrap().unwrap();
                space.set_quota(Some(50)).unwrap();
                let used = space.quota().unwrap().unwrap().used;
                // Before and after the quota of `a`, and some with pages of their own.
                let count = match orphans {
                    0 => 0,
                    1..4 => {
                        for root in [0, 1, 6000] {
                            let bytes = [&quota(1, 1)[..], b"short", &[1; LARGE_QUOTA]];
                            put_in_catalog(&db, &quota_key(root), bytes[orphans - 1]);
                        }
                        3
                    }
                    // More than one leaf of them.
                    _ => {
                        (6000..6100).for_each(|root| leave_quota(&db, root));
                        100
                    }
                };
                damage(&db, a, b);
                match name {
                    "a quota with less" => put_in_catalog(&db, &quota_key(a), &quota(50, used - 1)),
                    "a quota with more" => put_in_catalog(&db, &quota_key(a), &quota(50, used + 1)),
                    _ => {}
                }
                let found = outcome(&db);
                let leaked = found.as_ref().map(|report| report.leaked);
                assert_eq!(leaked.map_err(|why| *why), expected, "{context}");
                if let Ok(report) = found {
                    assert_eq!(report.orphan_quotas, count, "{context}");
                }
            }
        }
    }

    /// The damaged orphan says that its value is in pages of something else. Whatever
    /// moment the power goes out at, only the orphan goes away, and the other data stays,
    /// also after the new namespace is filled and removed.
    #[test]
    fn creating_over_a_damaged_orphan_never_touches_other_pages() {
        let options = Options {
            cache_pages: MIN_CACHE_PAGES,
            ..Options::default()
        };
        let open = |data: &Disk, log: &Disk| {
            Db::open_in(data.snapshot(), log.snapshot(), options.clone()).unwrap()
        };
        let mut rng = Rng(5);
        let (mut before, mut after) = (0, 0);
        for names in [1, 60_u8] {
            for kind in 0..6 {
                let (data, log) = <(Disk, Disk)>::default();
                let db = Db::open_in(data.clone(), log.clone(), options.clone()).unwrap();
                for i in 0..names {
                    db.create_namespace(&[&[i; 200][..], &[i]].concat())
                        .unwrap();
                }
                let kept = db.create_namespace(b"kept").unwrap();
                kept.put(b"k", &[7; 9000]).unwrap();
                let theirs = reference(&db.core.tree(kept.live.root), b"k");
                let next_root = {
                    let copy = open(&data, &log);
                    copy.create_namespace(b"new").unwrap().live.root
                };
                let key = quota_key(next_root);
                leave_quota(&db, next_root);
                // The catalog could have taken that page for itself.
                let copy = open(&data, &log);
                assert_eq!(copy.create_namespace(b"new").unwrap().live.root, next_root);
                drop(copy);
                let at = |page, identity| Reference {
                    len: 9000,
                    page,
                    identity,
                };
                let forged = match kind {
                    0 => theirs,
                    1 => at(theirs.page, theirs.identity.wrapping_add(1)),
                    2 => at(kept.live.root, 0),
                    3 => at(next_root, 0),
                    4 => at(0, 0),
                    _ => at(1 << 40, 9),
                };
                let mut leaf = CATALOG;
                let pager = &db.core.pager;
                loop {
                    let page = pager.run(|| Ok(pager.read(leaf)?.page.clone())).unwrap();
                    if page.is_leaf() {
                        break;
                    }
                    leaf = page.child(page.child_index(&key));
                }
                change_page(&db, leaf, |page| {
                    let i = page.find(&key).unwrap();
                    page.remove_cell(i);
                    let cell = crate::page::leaf_cell(&key, &Value::Overflow(forged));
                    assert!(page.insert_cell(i, &cell));
                });
                db.verify_shared().unwrap_err();
                let (data, log) = (data.snapshot(), log.snapshot());
                drop(db);
                for n in 0.. {
                    let context = format!("{names} names, kind {kind}, write {n}");
                    let (data, log) = (data.snapshot(), log.snapshot());
                    let db = Db::open_in(data.clone(), log.clone(), options.clone()).unwrap();
                    log.fail_write_after(n);
                    let created = db.create_namespace(b"new").map(drop).is_ok();
                    for disk in [&log, &data] {
                        disk.fail_write_after(0);
                        disk.fail_sync_after(0);
                    }
                    let (data, log) = data.crash_both(&log, &mut rng);
                    drop(db);
                    let db = open(&data, &log);
                    let is_there = db.namespace(b"new").unwrap().is_some();
                    assert!(is_there || !created, "{context}");
                    let new = match is_there {
                        true => db.namespace(b"new").unwrap().unwrap(),
                        false => db.create_namespace(b"new").unwrap(),
                    };
                    before += u32::from(!is_there);
                    after += u32::from(is_there);
                    assert_eq!(new.live.root, next_root, "{context}");
                    assert_eq!(new.quota().unwrap(), None, "{context}");
                    let check = |orphans| {
                        let report = db.verify_shared().unwrap();
                        let found = (report.leaked, report.orphan_quotas);
                        assert_eq!(found, (0, orphans), "{context}");
                        let kept = db.namespace(b"kept").unwrap().unwrap();
                        let value = kept.get(b"k").unwrap();
                        assert!(value.as_deref() == Some(&[7; 9000][..]), "{context}");
                        report.pages
                    };
                    let empty = check(0);
                    // It takes the next free pages, which must not be of `kept`.
                    for i in 0..8 {
                        new.put(&[i], &[8; 9000]).unwrap();
                    }
                    assert!(check(0) > empty + 16, "{context}");
                    assert!(db.remove_namespace(b"new").unwrap());
                    while check(0) >= empty {
                        thread::yield_now();
                    }
                    if created {
                        break;
                    }
                }
            }
        }
        assert!(before > 0 && after > 0, "{before} {after}");
    }

    /// What a version that does not know quotas leaves when it frees a root.
    fn leave_quota(db: &Db<Disk>, root: PageId) {
        let quota = Quota { limit: 1, used: 1 };
        put_in_catalog(db, &quota_key(root), &quota.encode());
    }

    #[test]
    fn a_new_namespace_does_not_get_the_quota_of_an_old_tree() {
        let (data, log) = <(Disk, Disk)>::default();
        let open = || Db::open_in(data.clone(), log.clone(), Options::default()).unwrap();
        let db = open();
        let old = db.create_namespace(b"old").unwrap();
        old.set_quota(Some(1)).unwrap();
        let root = old.live.root;
        // As that version does it.
        let catalog = db.core.tree(CATALOG);
        catalog.delete(b"old").unwrap();
        catalog.put(b"x", &[0; 8]).unwrap();
        catalog.delete_and_free(b"x", Some(root)).unwrap();
        assert_eq!(db.verify_shared().unwrap().orphan_quotas, 1);
        drop(old);
        db.close().unwrap();
        let db = open();
        let new = db.create_namespace(b"new").unwrap();
        assert_eq!(new.live.root, root);
        assert_eq!(new.quota().unwrap(), None);
        new.put(b"k", &[1; 60_000]).unwrap();
        db.verify_shared().unwrap();
        new.set_quota(Some(100)).unwrap();
        assert_eq!(new.quota().unwrap().unwrap().used, 1 + 15);
        db.close().unwrap();
        open().verify_shared().unwrap();
    }

    /// The old quota goes in the record of the creation, whatever that does to the
    /// catalog: splits, more levels, and leaves left with nothing.
    #[test]
    fn a_crash_never_leaves_a_namespace_with_an_old_quota() {
        for names in [1, 40, 250] {
            for quotas in [
                &[2..3, 3..4][..],
                &[2..20, 20..40],
                &[2..5, 30..90, 500..530],
            ] {
                check_old_quotas(names, quotas, false);
                check_old_quotas(names, quotas, true);
            }
        }
    }

    fn check_old_quotas(len: usize, quotas: &[std::ops::Range<PageId>], damaged: bool) {
        let (data, log) = <(Disk, Disk)>::default();
        let options = Options {
            cache_pages: MIN_CACHE_PAGES,
            ..Options::default()
        };
        let open = |data: Disk, log: Disk| Db::open_in(data, log, options.clone()).unwrap();
        let db = open(data.clone(), log.clone());
        for root in quotas.iter().cloned().flatten() {
            let used = db.core.tree(CATALOG).count_pages(|| Ok(())).unwrap();
            // The catalog has the first pages, and they are not free.
            if root > used + 1 {
                match root % 4 {
                    0 if damaged => put_in_catalog(&db, &quota_key(root), b""),
                    1 if damaged => put_in_catalog(&db, &quota_key(root), &[1; 15]),
                    2 if damaged => put_in_catalog(&db, &quota_key(root), &[1; LARGE_QUOTA]),
                    _ => leave_quota(&db, root),
                }
            }
        }
        let (data, log) = data.snapshot_both(&log);
        let wal = &db.core.pager.wal;
        let start = wal.next_lsn();
        // Before and after the names that are not names, which begin with 0xff too.
        let name = |i: u8| {
            let first = if i.is_multiple_of(2) { i } else { 255 };
            [vec![first; len], vec![i]].concat()
        };
        for i in 0..60 {
            db.create_namespace(&name(i)).unwrap();
        }
        // One record each, with the quota or without.
        assert_eq!(wal.next_lsn().0 - start.0, 60);
        let mut records = Vec::new();
        let keep = |_, record: &[u8]| {
            records.push(record.to_vec());
            Ok(())
        };
        wal.replay(start, keep).unwrap();
        let (database, redo) = {
            let control = lock(&db.core.control);
            (control.1.database, Lsn(control.1.redo))
        };
        let quotas_of = |db: &Db<Disk>| {
            let (mut roots, mut quotas) = (HashSet::new(), HashSet::new());
            let visit = |_: &[u8], entry| match entry {
                Entry::Name(root) => _ = roots.insert(root),
                Entry::Quota(root) => _ = quotas.insert(root),
                other => panic!("{other:?}"),
            };
            db.core.visit_catalog(Bound::Unbounded, visit).unwrap();
            (roots, quotas)
        };
        let before = {
            let (data, log) = data.snapshot_both(&log);
            quotas_of(&open(data, log)).1
        };
        for count in 0..=records.len() {
            let (data, log) = data.snapshot_both(&log);
            let log_options = noether_wal::Options::default();
            let cut = Wal::open(log.clone(), database, redo, log_options).unwrap();
            assert_eq!(cut.next_lsn(), start);
            for record in &records[..count] {
                cut.append(record).unwrap();
            }
            cut.close().unwrap();
            let db = open(data, log);
            let context = format!("{len}, {quotas:?}, {damaged}, after {count}");
            let (roots, found) = quotas_of(&db);
            assert_eq!(roots.len(), count, "{context}");
            // Exactly the ones of the new roots went away.
            let expected: HashSet<_> = before.difference(&roots).copied().collect();
            assert_eq!(found, expected, "{context}");
            // `verify` checks everything, and no page is used twice.
            let report = db.verify_shared().unwrap();
            assert_eq!(report.orphan_quotas, found.len() as u64, "{context}");
            let large = |root: &&PageId| damaged && *root % 4 == 2 && before.contains(root);
            let leaked = 2 * roots.iter().filter(large).count() as u64;
            assert_eq!(report.leaked, leaked, "{context}");
        }
        let (roots, _) = quotas_of(&db);
        assert!(roots.iter().any(|root| before.contains(root)));
    }

    /// `held`: the thread that frees removed trees waits until the quota was read.
    fn read_after_an_old_removal(held: bool) -> Result<Option<Vec<u8>>> {
        let (data, log) = <(Disk, Disk)>::default();
        let db = Db::open_in(data.clone(), log.clone(), Options::default()).unwrap();
        let a = db.create_namespace(b"a").unwrap();
        a.set_quota(Some(50)).unwrap();
        let root = a.live.root;
        // More than one burst of the purge, which waits for the log only after each.
        let b = db.create_namespace(b"b").unwrap();
        for i in 0..300u16 {
            b.put(&i.to_be_bytes(), &[1; 9000]).unwrap();
        }
        let catalog = db.core.tree(CATALOG);
        let purging = lock(&db.core.purging);
        assert!(db.remove_namespace(b"b").unwrap());

        // The removal of `a` takes one write. The next one fails.
        log.fail_write_after(1);
        let lsn = catalog.delete_and_free(b"a", Some(root)).unwrap();
        db.core.finish(Ok(((), lsn))).unwrap();
        assert!(db.core.pager.check_health().is_ok());
        let mut purging = Some(purging);
        if !held {
            purging = None;
            let start = std::time::Instant::now();
            while db.core.pager.check_health().is_ok() {
                assert!(start.elapsed().as_secs() < 20, "nobody else wrote");
                thread::yield_now();
            }
        }
        let read = catalog.get(&quota_key(root)).map(|(value, _)| value);
        // What `finish` said is true: the removal is there after a crash.
        let copy = data.crash_both(&log, &mut Rng(1));
        drop(purging);
        drop(db);
        let db = Db::open_in(copy.0, copy.1, Options::default()).unwrap();
        assert!(db.namespace(b"a").unwrap().is_none());
        let (quota, _) = db.core.tree(CATALOG).get(&quota_key(root)).unwrap();
        assert!(quota.is_some());
        read
    }

    #[test]
    fn a_failure_of_the_background_can_come_after_a_durable_removal() {
        for _ in 0..3 {
            assert!(matches!(read_after_an_old_removal(true), Ok(Some(_))));
            let read = read_after_an_old_removal(false);
            assert!(
                matches!(read, Err(Error::Failed(std::io::ErrorKind::Other))),
                "{read:?}"
            );
        }
    }

    /// Asks nothing else, since a read waits for the log, and notes its failure too.
    fn is_stopped(db: &Db<Disk>) -> bool {
        db.core.pager.check_health().is_err()
    }

    /// Fails if the database goes on long after the log failed.
    fn wait_until_stopped(db: &Db<Disk>, log: &Disk) {
        let start = std::time::Instant::now();
        while !is_stopped(db) {
            let failures = log.failures();
            assert!(start.elapsed().as_secs() < 20, "log failures: {failures}");
            thread::sleep(Duration::from_millis(1));
        }
        assert_eq!(log.failures(), 1);
        // Reads too, even of what is durable.
        let read = db.namespace(b"a").map(drop);
        let kind = std::io::ErrorKind::Other;
        assert!(
            matches!(read, Err(Error::Failed(k)) if k == kind),
            "{read:?}"
        );
    }

    fn open_with_a_key() -> (Db<Disk>, Disk, Disk) {
        let (data, log) = <(Disk, Disk)>::default();
        let db = Db::open_in(data.clone(), log.clone(), Options::default()).unwrap();
        let a = db.create_namespace(b"a").unwrap();
        a.put(b"k", b"v").unwrap();
        (db, data, log)
    }

    /// The last records of a removed tree, with fewer parts than a burst of the purge.
    #[test]
    fn a_failure_at_the_end_of_a_purge_stops_the_database() {
        let (db, data, log) = open_with_a_key();
        let b = db.create_namespace(b"b").unwrap();
        b.put(b"k", &[1; 9000]).unwrap();
        let purging = lock(&db.core.purging);
        assert!(db.remove_namespace(b"b").unwrap());
        log.hold_syncs();
        drop(purging);
        // It adds every record without waiting for the log, so it does not see the failure.
        let start = std::time::Instant::now();
        while !lock(&db.core.signal).removed.is_empty() {
            assert!(start.elapsed().as_secs() < 20, "the purge waits");
            thread::sleep(Duration::from_millis(1));
        }
        log.wait_for_held_sync();
        assert!(!is_stopped(&db));
        log.fail_sync_after(0);
        log.release_syncs();
        wait_until_stopped(&db, &log);
        // What was confirmed is there after a crash.
        let copy = data.crash_both(&log, &mut Rng(1));
        drop(db);
        let db = Db::open_in(copy.0, copy.1, Options::default()).unwrap();
        assert!(db.namespace(b"b").unwrap().is_none());
        let a = db.namespace(b"a").unwrap().unwrap();
        assert_eq!(a.get(b"k").unwrap().as_deref(), Some(&b"v"[..]));
    }

    #[test]
    fn a_failure_of_a_write_that_nobody_waits_for_stops_the_database() {
        let (db, _, log) = open_with_a_key();
        log.fail_write_after(0);
        let a = db.namespace(b"a").unwrap().unwrap();
        drop(a.start_put(b"l", b"v").unwrap());
        wait_until_stopped(&db, &log);
    }

    /// Whoever has the signal can be waiting for a lock of the log, so the log must not
    /// need the signal to stop the database.
    #[test]
    fn a_failure_of_the_log_does_not_wait_for_the_signal() {
        let (db, _, log) = open_with_a_key();
        let a = db.namespace(b"a").unwrap().unwrap();
        log.hold_syncs();
        drop(a.start_put(b"l", b"v").unwrap());
        log.wait_for_held_sync();
        let signal = lock(&db.core.signal);
        log.fail_sync_after(0);
        log.release_syncs();
        let start = std::time::Instant::now();
        while !is_stopped(&db) && start.elapsed().as_secs() < 20 {
            thread::sleep(Duration::from_millis(1));
        }
        let is_stopped = is_stopped(&db);
        drop(signal);
        assert!(is_stopped, "it waits for the signal");
    }

    /// Whoever asked for the checkpoint hears of the failure, and the others do too.
    #[test]
    fn a_failure_during_a_checkpoint_asked_for_stops_the_database() {
        let (db, _, log) = open_with_a_key();
        log.hold_syncs();
        let a = db.namespace(b"a").unwrap().unwrap();
        drop(a.start_put(b"l", b"v").unwrap());
        log.wait_for_held_sync();
        thread::scope(|scope| {
            let checkpoint = scope.spawn(|| db.checkpoint());
            thread::sleep(Duration::from_millis(100));
            assert!(!checkpoint.is_finished());
            assert!(!is_stopped(&db));
            log.fail_sync_after(0);
            log.release_syncs();
            let result = checkpoint.join().unwrap();
            let kind = std::io::ErrorKind::Other;
            assert!(
                matches!(result, Err(Error::Failed(k)) if k == kind),
                "{result:?}"
            );
            // Without a wait: it stopped before anyone could hear of the failure.
            assert!(is_stopped(&db));
        });
    }

    /// Namespaces that this version and an older one create, fill and remove in turns,
    /// with crashes. The older one ignores the quotas: it counts nothing, and leaves them
    /// behind for whoever gets the root.
    #[test]
    fn old_quotas_never_reach_a_namespace_created_now() {
        let options = Options {
            cache_pages: 256,
            ..Options::default()
        };
        let (mut inherited, mut cut) = (0, 0);
        for seed in 0..60 {
            let mut rng = Rng(seed);
            let (mut data, mut log) = <(Disk, Disk)>::default();
            // Limit of each one, all created by this version.
            let mut model: BTreeMap<u8, Option<u64>> = BTreeMap::new();
            for step in 0..60 {
                let context = format!("seed {seed}, step {step}");
                let db = Db::open_in(data.clone(), log.clone(), options.clone()).unwrap();
                let catalog = db.core.tree(CATALOG);
                if rng.below(3) == 0 {
                    log.fail_write_after(rng.below(6));
                }
                let id = rng.below(4) as u8;
                let mut next = model.clone();
                // Root that an old removal gave back, and whether it left a quota.
                let mut left = None;
                let result = (|| {
                    let Some(limit) = model.get(&id) else {
                        next.insert(id, None);
                        let new = db.create_namespace(&[id])?;
                        assert_eq!(new.quota()?, None, "{context}");
                        return new.put(b"k", &[1; 9000]);
                    };
                    let space = db.namespace(&[id])?.unwrap();
                    match rng.below(5) {
                        0 | 1 => {
                            let limit = [None, Some(3), Some(50)][rng.below(3)];
                            next.insert(id, limit);
                            space.set_quota(limit)
                        }
                        2 => {
                            next.remove(&id);
                            db.remove_namespace(&[id]).map(drop)
                        }
                        // As the older version ends a removal.
                        3 => {
                            space.delete(b"k")?;
                            space.delete(b"l")?;
                            next.remove(&id);
                            let root = space.live.root;
                            let lsn = catalog.delete_and_free(&[id], Some(root))?;
                            db.core.finish(Ok(((), lsn)))?;
                            left = Some((root, limit.is_some()));
                            match catalog.get(&quota_key(root)) {
                                Ok((quota, _)) => assert_eq!(quota.is_some(), limit.is_some()),
                                // Meanwhile the thread that frees removed trees can write
                                // too, and meet the failure.
                                Err(Error::Failed(_)) => assert!(log.failures() > 0, "{context}"),
                                Err(e) => panic!("{context}: {e}"),
                            }
                            Ok(())
                        }
                        _ => match space.put(b"l", &[2; 9000]) {
                            Err(Error::QuotaExceeded) => {
                                assert_eq!(*limit, Some(3), "{context}");
                                Ok(())
                            }
                            result => result,
                        },
                    }
                })();
                for disk in [&log, &data] {
                    disk.fail_write_after(0);
                    disk.fail_sync_after(0);
                }
                let crashed = data.crash_both(&log, &mut rng);
                drop(db);
                (data, log) = crashed;
                cut += u32::from(result.is_err());

                let (copy, log_copy) = data.snapshot_both(&log);
                let db = Db::open_in(copy, log_copy, options.clone()).unwrap();
                let mut found = BTreeMap::new();
                let (mut roots, mut quotas) = (HashSet::new(), HashSet::new());
                let mut names = Vec::new();
                let visit = |name: &[u8], entry| match entry {
                    Entry::Name(root) => names.push((name[0], root)),
                    Entry::Quota(root) => _ = quotas.insert(root),
                    _ => {}
                };
                db.core.visit_catalog(Bound::Unbounded, visit).unwrap();
                for (name, root) in names {
                    let quota = db.namespace(&[name]).unwrap().unwrap().quota().unwrap();
                    if let Some(quota) = quota {
                        let pages = db.core.tree(root).count_pages(|| Ok(())).unwrap();
                        assert_eq!(quota.used, pages, "{context}");
                    }
                    found.insert(name, quota.map(|quota| quota.limit));
                    roots.insert(root);
                }
                let matches = found == next || (result.is_err() && found == model);
                assert!(matches, "{context}: {found:?}, not {next:?}");
                if let Some((root, has_quota)) = left {
                    assert_eq!(quotas.contains(&root), has_quota, "{context}");
                }
                inherited += u32::from(quotas.difference(&roots).next().is_some());
                model = found;
            }
        }
        assert!(inherited > 100 && cut > 100, "{inherited} {cut}");
    }

    #[test]
    fn a_page_that_was_not_checked_is_never_used_as_a_root() {
        let db = new();
        leave_quota(&db, 2);
        let catalog = db.core.tree(CATALOG);
        catalog.put_new_tree_after(b"a", 512..1024).unwrap();
        let a = db.namespace(b"a").unwrap().unwrap();
        assert_eq!((a.live.root, a.quota().unwrap()), (2, None));
        db.verify_shared().unwrap();
    }

    /// Others take and free pages, so the root can change between the attempts.
    #[test]
    fn old_quotas_go_away_while_others_write() {
        let db = new();
        let other = db.create_namespace(b"other").unwrap();
        for root in (100..700).step_by(2) {
            leave_quota(&db, root);
        }
        let done = std::sync::atomic::AtomicBool::new(false);
        let mut reused = 0;
        thread::scope(|scope| {
            for t in 0..3u8 {
                let (other, done) = (&other, &done);
                scope.spawn(move || {
                    while !done.load(Ordering::SeqCst) {
                        other.put(&[t], &[t; 9000]).unwrap();
                        other.delete(&[t]).unwrap();
                    }
                });
            }
            for i in 0..300u16 {
                let new = db.create_namespace(&i.to_be_bytes()).unwrap();
                assert_eq!(new.quota().unwrap(), None);
                let root = new.live.root;
                reused += u32::from((100..700).contains(&root) && root.is_multiple_of(2));
            }
            done.store(true, Ordering::SeqCst);
        });
        assert!(reused > 50, "{reused}");
    }

    /// Every write that changes the count fails, `delete` included, until the quota is
    /// taken away and set again.
    #[test]
    fn a_quota_of_the_wrong_size_can_be_set_again() {
        let db = new();
        let a = db.create_namespace(b"a").unwrap();
        a.put(b"k", &[1; 9000]).unwrap();
        a.set_quota(Some(10)).unwrap();
        put_in_catalog(&db, &quota_key(a.live.root), &[1; 15]);
        assert!(matches!(
            a.put(b"l", &[1; 9000]),
            Err(Error::Corrupt { .. })
        ));
        assert!(matches!(a.delete(b"k"), Err(Error::Corrupt { .. })));
        assert!(matches!(a.set_quota(Some(20)), Err(Error::Corrupt { .. })));
        // It changes no pages, so the count is not read.
        a.put(b"small", b"value").unwrap();
        assert_eq!(why(db.verify_shared()), "bad quota");
        a.set_quota(None).unwrap();
        a.set_quota(Some(10)).unwrap();
        a.delete(b"k").unwrap();
        assert_eq!(a.quota().unwrap().unwrap().used, 1);
        db.verify_shared().unwrap();
    }

    #[test]
    fn without_a_quota_writes_leave_the_catalog_alone() {
        let db = new();
        let space = db.create_namespace(b"a").unwrap();
        let lsn = || {
            db.core
                .pager
                .run(|| Ok(db.core.pager.read(CATALOG)?.page.lsn()))
        };
        let before = lsn().unwrap();
        for i in 0..100u8 {
            space.put(&[i; 300], &[1; 3000]).unwrap();
        }
        assert_eq!(lsn().unwrap(), before);
    }

    /// The thread that frees pages can be waiting for a checkpoint when the database
    /// closes, and none will come.
    #[test]
    fn closing_ends_the_waits_for_a_checkpoint() {
        let (data, log) = <(Disk, Disk)>::default();
        let options = Options {
            max_log_size: MIN_LOG_SIZE,
            ..Options::default()
        };
        let db = Db::open_in(data.clone(), log.clone(), options).unwrap();
        let space = db.create_namespace(b"a").unwrap();
        let tree = db.core.tree(space.live.root);
        lock(&db.core.signal).closing = true;
        db.core.changed.notify_all();
        let wal = &db.core.pager.wal;
        while wal.disk_size() < 2 * MIN_LOG_SIZE {
            let lsn = tree.put(b"k", &[1; 60_000]).unwrap();
            wal.wait_durable(Lsn(lsn)).unwrap();
        }
        let (tell, told) = std::sync::mpsc::channel();
        let core = Arc::clone(&db.core);
        thread::spawn(move || {
            tell.send(core.make_room(0).map(drop)).unwrap();
            for disk in [&data, &log] {
                disk.set_free_space(Some(0));
            }
            data.wait_for_question();
            tell.send(core.make_room(core.reserve).map(drop)).unwrap();
        });
        let patience = Duration::from_secs(60);
        assert!(told.recv_timeout(patience).unwrap().is_ok());
        let refused = told.recv_timeout(patience).unwrap();
        assert!(matches!(refused, Err(Error::DiskFull)), "{refused:?}");
    }

    /// Wherever a checkpoint starts, the log from there on has each page whole
    /// before any partial change to it.
    #[test]
    fn the_first_change_after_a_redo_point_is_always_a_whole_page() {
        let db = new();
        db.create_namespace(b"a").unwrap();
        let stop = AtomicBool::new(false);
        let mut points = Vec::new();
        thread::scope(|scope| {
            for t in 0..4u8 {
                let (db, stop) = (&db, &stop);
                scope.spawn(move || {
                    let space = db.namespace(b"a").unwrap().unwrap();
                    let tree = db.core.tree(space.live.root);
                    for i in 0..4000u16 {
                        tree.put(&[t, i as u8 % 8], &i.to_le_bytes()).unwrap();
                    }
                    stop.store(true, Ordering::Relaxed);
                });
            }
            while !stop.load(Ordering::Relaxed) {
                points.push(db.core.pager.start_checkpoint().0.0);
            }
        });
        let wal = &db.core.pager.wal;
        wal.wait_durable(Lsn(wal.next_lsn().0 - 1)).unwrap();
        let mut changes: HashMap<PageId, Vec<(u64, bool)>> = HashMap::new();
        wal.replay(Lsn::FIRST, |lsn, bytes| {
            let read = record::read(bytes, |page, change| {
                let whole = matches!(change, Change::Image(_));
                changes.entry(page).or_default().push((lsn.0, whole));
                Ok::<_, ()>(())
            });
            read.unwrap().unwrap();
            Ok(())
        })
        .unwrap();
        for changes in changes.values() {
            for point in &points {
                let first = changes.partition_point(|(lsn, _)| lsn < point);
                assert!(changes.get(first).is_none_or(|&(_, whole)| whole));
            }
        }
    }
}

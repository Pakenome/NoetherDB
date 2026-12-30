use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};

use crate::format::{self, HEADER, Header, MAX_PAYLOAD, MAX_RECORD, RECORD_PREFIX};
use crate::recovery::{self, Discarded, Segment};
use crate::{Dir, Error, LogFile, Lsn, Result};

/// Settings of the log.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Options {
    /// Size at which a new segment is started. A single batch can exceed it.
    pub segment_size: u64,
}

impl Default for Options {
    fn default() -> Self {
        Options {
            segment_size: 64 << 20,
        }
    }
}

/// Write-ahead log of one database.
///
/// Can be shared between threads. Dropping it writes what is still pending.
pub struct Wal<D: Dir> {
    shared: Arc<Shared<D>>,
    writer: Option<JoinHandle<()>>,
    /// In place of the thread.
    #[cfg(feature = "simulation")]
    inline: Option<Mutex<Writer<D>>>,
    discarded: Option<Discarded>,
}

/// Told once whether a record became durable.
type Waiter = Box<dyn FnOnce(Result<()>) + Send>;

/// Told once if the log fails.
type Watcher = Box<dyn FnOnce(io::ErrorKind) + Send>;

struct Shared<D> {
    dir: D,
    database: [u8; 16],
    queue: Mutex<Queue>,
    failure: Mutex<Failure>,
    /// The writer waits here for records.
    work: Condvar,
    /// Callers wait here for durability or for room in the queue.
    progress: Condvar,
    /// Every LSN below this one is durable.
    durable_end: AtomicU64,
    /// Bytes written since the log was opened, counted before they are durable to
    /// the callers.
    written: AtomicU64,
    segments: Mutex<Vec<Segment>>,
    /// Held while segments are removed, so that `segments` is not locked during I/O.
    /// True while a removal was not made durable yet.
    removal: Mutex<bool>,
}

/// Known to the watcher before the queue, so before anyone who uses the log.
#[derive(Default)]
struct Failure {
    kind: Option<io::ErrorKind>,
    watcher: Option<Watcher>,
}

struct Queue {
    /// Next batch: room for the header, then the payload.
    buf: Vec<u8>,
    records: u32,
    next_lsn: u64,
    /// Size on disk of the batch being written, or zero.
    writing: u64,
    /// Who to tell about each position that is not durable yet, in no order.
    waiters: Vec<(u64, Waiter)>,
    closing: bool,
    failed: Option<io::ErrorKind>,
}

impl Queue {
    fn has_room(&self, needed: usize) -> bool {
        self.buf.len() - HEADER + needed <= MAX_PAYLOAD
    }
}

/// Room a record takes in a batch.
fn needed(len: usize) -> Result<usize> {
    if len == 0 || len > MAX_RECORD {
        return Err(Error::InvalidRecordSize(len));
    }
    Ok(RECORD_PREFIX + len)
}

impl<D: Dir> Wal<D> {
    /// Opens the log, or creates it if the directory has none.
    ///
    /// `database` is the random identifier of the database. It must stay secret:
    /// recovery uses it to tell log batches from user data. `redo` is the position
    /// recorded by the last completed checkpoint, or [`Lsn::FIRST`].
    ///
    /// Refuses to open, without changing anything, if acknowledged data is
    /// damaged or missing. Damage to the very last batch cannot be told apart
    /// from an interrupted write: it is cut and reported by [`Wal::discarded`].
    /// A name that seems to be of a renamed segment is refused too: see [`crate::is_segment`].
    /// If the log lost whole batches or segments at its end and `redo` still fits,
    /// nothing in it shows the loss.
    pub fn open(dir: D, database: [u8; 16], redo: Lsn, options: Options) -> Result<Self> {
        let (mut wal, writer) = Self::prepare(dir, database, redo, options)?;
        let thread = thread::Builder::new().name("noether-wal".into());
        wal.writer = Some(thread.spawn(move || writer.run())?);
        Ok(wal)
    }

    /// Like [`Wal::open`], but without a thread. Whoever waits for a record, or for
    /// room, writes what was added so far, and so does [`Wal::write_pending`].
    #[cfg(feature = "simulation")]
    pub fn open_inline(dir: D, database: [u8; 16], redo: Lsn, options: Options) -> Result<Self> {
        let (mut wal, writer) = Self::prepare(dir, database, redo, options)?;
        wal.inline = Some(Mutex::new(writer));
        Ok(wal)
    }

    fn prepare(
        dir: D,
        database: [u8; 16],
        redo: Lsn,
        options: Options,
    ) -> Result<(Self, Writer<D>)> {
        if options.segment_size < format::ALIGNMENT {
            return Err(Error::InvalidOption("segment_size is too small"));
        }
        if redo < Lsn::FIRST {
            return Err(Error::UnknownLsn(redo));
        }
        let recovered = recovery::recover(&dir, &database, redo)?;
        let shared = Arc::new(Shared {
            dir,
            database,
            queue: Mutex::new(Queue {
                buf: vec![0; HEADER],
                records: 0,
                next_lsn: recovered.next_lsn,
                writing: 0,
                waiters: Vec::new(),
                closing: false,
                failed: None,
            }),
            failure: Mutex::default(),
            work: Condvar::new(),
            progress: Condvar::new(),
            durable_end: AtomicU64::new(recovered.next_lsn),
            written: AtomicU64::new(0),
            segments: Mutex::new(recovered.segments),
            removal: Mutex::new(false),
        });
        let writer = Writer {
            shared: Arc::clone(&shared),
            file: recovered.active,
            sequence: recovered.next_sequence,
            segment_size: options.segment_size,
        };
        let wal = Wal {
            shared,
            writer: None,
            #[cfg(feature = "simulation")]
            inline: None,
            discarded: recovered.discarded,
        };
        Ok((wal, writer))
    }

    /// Writes what was added so far, if the log has no thread for that.
    #[cfg(feature = "simulation")]
    pub fn write_pending(&self) {
        if let Some(writer) = &self.inline {
            let mut writer = lock(writer);
            let mut buf = Vec::new();
            loop {
                {
                    let queue = lock(&self.shared.queue);
                    if queue.records == 0 || queue.failed.is_some() {
                        return;
                    }
                }
                writer.write_next(&mut buf);
            }
        }
    }

    #[cfg(not(feature = "simulation"))]
    fn write_pending(&self) {}

    /// Incomplete end of the log that was cut when it was opened, if any.
    ///
    /// Positions from [`Wal::next_lsn`] on will be assigned again. If a data page
    /// already has one of them, the cut batch was acknowledged and the data file
    /// must not be used.
    pub fn discarded(&self) -> Option<Discarded> {
        self.discarded
    }

    /// Adds a record and returns its position. It is **not** durable yet.
    ///
    /// Waits for the current batch to finish if the next one is already full.
    /// After an error, the record may still show up when the log is reopened.
    pub fn append(&self, record: &[u8]) -> Result<Lsn> {
        loop {
            if let Some(lsn) = self.try_append(record)? {
                return Ok(lsn);
            }
            self.wait_for_room(record.len())?;
        }
    }

    /// Like [`Wal::append`], but returns `None` instead of waiting for room.
    pub fn try_append(&self, record: &[u8]) -> Result<Option<Lsn>> {
        let needed = needed(record.len())?;
        let mut queue = lock(&self.shared.queue);
        if let Some(kind) = queue.failed {
            return Err(Error::Failed(kind));
        }
        if !queue.has_room(needed) {
            return Ok(None);
        }
        let lsn = queue.next_lsn;
        // Otherwise the next opening would refuse the batch with this record. Those
        // before it are not affected.
        let next_lsn = lsn.checked_add(1);
        let next_lsn = next_lsn.ok_or(Error::Failed(io::ErrorKind::InvalidData))?;
        queue
            .buf
            .extend_from_slice(&(record.len() as u32).to_le_bytes());
        queue.buf.extend_from_slice(record);
        queue.records += 1;
        queue.next_lsn = next_lsn;
        drop(queue);
        self.shared.work.notify_one();
        Ok(Some(Lsn(lsn)))
    }

    /// Waits until a record of `len` bytes fits. Another thread may take the room.
    pub fn wait_for_room(&self, len: usize) -> Result<()> {
        let needed = needed(len)?;
        self.write_pending();
        let mut queue = lock(&self.shared.queue);
        loop {
            if let Some(kind) = queue.failed {
                return Err(Error::Failed(kind));
            }
            if queue.has_room(needed) {
                return Ok(());
            }
            queue = wait(&self.shared.progress, queue);
        }
    }

    /// Waits until the record at `lsn`, and all before it, are durable.
    pub fn wait_durable(&self, lsn: Lsn) -> Result<()> {
        if self.is_durable(lsn) {
            return Ok(());
        }
        self.write_pending();
        let mut queue = lock(&self.shared.queue);
        if lsn.0 >= queue.next_lsn {
            return Err(Error::UnknownLsn(lsn));
        }
        loop {
            if self.is_durable(lsn) {
                return Ok(());
            }
            if let Some(kind) = queue.failed {
                return Err(Error::Failed(kind));
            }
            queue = wait(&self.shared.progress, queue);
        }
    }

    /// Calls `done` once the record at `lsn`, and all before it, are durable, or with
    /// the error if that fails. Never waits.
    ///
    /// `done` is always called exactly once, even if the log is closed meanwhile. It
    /// runs here if the answer is already known, and otherwise on the thread that
    /// writes the log. So it must be quick, because the next batch waits for it, and
    /// must not wait for the log or drop it.
    pub fn on_durable(&self, lsn: Lsn, done: impl FnOnce(Result<()>) + Send + 'static) {
        let result = {
            let mut queue = lock(&self.shared.queue);
            if self.is_durable(lsn) {
                Ok(())
            } else if lsn.0 >= queue.next_lsn {
                Err(Error::UnknownLsn(lsn))
            } else if let Some(kind) = queue.failed {
                Err(Error::Failed(kind))
            } else {
                queue.waiters.push((lsn.0, Box::new(done)));
                return;
            }
        };
        done(result);
    }

    /// Calls `watcher` if the log fails, even if nobody waits for a record. Only the last
    /// one given is called, and at most once.
    ///
    /// It runs before anyone can get the error from the log, on the thread that writes
    /// it, or here if the log already failed. It must not use the log.
    pub fn on_failure(&self, watcher: impl FnOnce(io::ErrorKind) + Send + 'static) {
        let kind = {
            let mut failure = lock(&self.shared.failure);
            match failure.kind {
                Some(kind) => kind,
                None => {
                    failure.watcher = Some(Box::new(watcher));
                    return;
                }
            }
        };
        watcher(kind);
    }

    /// Whether the record at `lsn` is durable. Never waits.
    pub fn is_durable(&self, lsn: Lsn) -> bool {
        lsn < self.durable_end()
    }

    /// Position right after the last durable record.
    pub fn durable_end(&self) -> Lsn {
        Lsn(self.shared.durable_end.load(Ordering::Acquire))
    }

    /// Position the next record will get.
    pub fn next_lsn(&self) -> Lsn {
        Lsn(lock(&self.shared.queue).next_lsn)
    }

    /// Calls `visit` with each durable record from `from` on, in order.
    pub fn replay(&self, from: Lsn, visit: impl FnMut(Lsn, &[u8]) -> Result<()>) -> Result<()> {
        // Read before the list, so that the list covers everything up to it.
        let end = self.durable_end().0;
        let segments = lock(&self.shared.segments).clone();
        let first = segments.iter().find_map(|s| s.first_lsn);
        if from.0 > end || from.0 < first.unwrap_or(Lsn::FIRST.0) {
            return Err(Error::UnknownLsn(from));
        }
        let Shared { dir, database, .. } = &*self.shared;
        recovery::replay(dir, database, &segments, from.0, end, visit)
    }

    /// Removes the segments that only hold records before `redo`.
    ///
    /// Call it only after `redo` was durably recorded as the point where recovery
    /// starts. Returns how many segments were removed.
    pub fn remove_before(&self, redo: Lsn) -> Result<usize> {
        if redo > self.durable_end() {
            return Err(Error::UnknownLsn(redo));
        }
        let mut unsynced = lock(&self.shared.removal);
        if *unsynced {
            // A sync failed last time. Removing more now could leave a gap.
            self.shared.dir.sync()?;
            *unsynced = false;
        }
        let mut removed = 0;
        // Oldest first, each made durable, so a crash here never leaves a gap.
        while let Some(oldest) = self.oldest_before(redo) {
            self.shared.dir.remove(&format::segment_name(oldest))?;
            *unsynced = true;
            lock(&self.shared.segments).remove(0);
            removed += 1;
            self.shared.dir.sync()?;
            *unsynced = false;
        }
        Ok(removed)
    }

    /// Oldest segment, if it only has records before `redo`.
    fn oldest_before(&self, redo: Lsn) -> Option<u64> {
        match lock(&self.shared.segments)[..] {
            [oldest, next, ..] if next.first_lsn.is_some_and(|lsn| lsn <= redo.0) => {
                Some(oldest.number)
            }
            _ => None,
        }
    }

    /// Whether [`Wal::remove_before`] would remove something if `redo` were now and
    /// every record so far were durable.
    pub fn has_old_segments(&self) -> bool {
        self.old_segments().0
    }

    /// Like [`Wal::has_old_segments`], with the number of the oldest segment, which only
    /// changes when one is removed.
    pub fn old_segments(&self) -> (bool, u64) {
        // Read before the list, which gets the first batch of a new segment earlier.
        let pending = self.durable_end() < self.next_lsn();
        match lock(&self.shared.segments)[..] {
            [oldest, next, ..] => (pending || next.first_lsn.is_some(), oldest.number),
            [only] => (false, only.number),
            [] => unreachable!("the log always has a segment"),
        }
    }

    /// Bytes the segments take on disk.
    pub fn disk_size(&self) -> u64 {
        lock(&self.shared.segments).iter().map(|s| s.size).sum()
    }

    /// Bytes written since the log was opened. A durable record is always counted.
    pub fn written(&self) -> u64 {
        self.shared.written.load(Ordering::Acquire)
    }

    /// Bytes that the records already added will take on disk, but that
    /// [`Wal::written`] may not count yet.
    pub fn unwritten(&self) -> u64 {
        let queue = lock(&self.shared.queue);
        let next = match queue.records {
            0 => 0,
            _ => size_on_disk(&queue.buf),
        };
        queue.writing + next
    }

    /// Bytes that can still be written on the disk of the log.
    pub fn free_space(&self) -> Result<u64> {
        Ok(self.shared.dir.free_space()?)
    }

    /// Writes what is pending and closes the log.
    pub fn close(mut self) -> Result<()> {
        self.shut_down();
        match lock(&self.shared.queue).failed {
            Some(kind) => Err(Error::Failed(kind)),
            None => Ok(()),
        }
    }

    fn shut_down(&mut self) {
        lock(&self.shared.queue).closing = true;
        self.shared.work.notify_one();
        if let Some(writer) = self.writer.take() {
            // A panic there was already recorded as a failure.
            let _ = writer.join();
        }
        self.write_pending();
    }
}

impl<D: Dir> Drop for Wal<D> {
    fn drop(&mut self) {
        self.shut_down();
    }
}

struct Writer<D: Dir> {
    shared: Arc<Shared<D>>,
    file: D::File,
    sequence: u64,
    segment_size: u64,
}

impl<D: Dir> Writer<D> {
    fn run(mut self) {
        // If the disk code panics, callers must get an error, not wait forever.
        let shared = Arc::clone(&self.shared);
        let _guard = FailOnPanic(&shared);
        let mut buf = vec![0; HEADER];
        while self.write_next(&mut buf) {}
    }

    /// Writes one batch and tells who waits for it. Returns whether there can be more.
    fn write_next(&mut self, buf: &mut Vec<u8>) -> bool {
        let Some((first_lsn, records)) = self.next_batch(buf) else {
            return false;
        };
        if let Err(e) = self.commit(buf, first_lsn, records) {
            // Never retried: after a failed sync the system may have dropped the data
            // and report success the next time.
            self.shared.fail(e.kind());
            return false;
        }
        let end = first_lsn + u64::from(records);
        let ready: Vec<_> = {
            let mut queue = lock(&self.shared.queue);
            self.shared.durable_end.store(end, Ordering::Release);
            queue.writing = 0;
            let is_ready = |(lsn, _): &mut (u64, Waiter)| *lsn < end;
            queue.waiters.extract_if(.., is_ready).collect()
        };
        self.shared.progress.notify_all();
        for (_, waiter) in ready {
            tell(waiter, Ok(()));
        }
        true
    }

    /// Takes everything queued. Returns `None` when closing with nothing left.
    fn next_batch(&self, buf: &mut Vec<u8>) -> Option<(u64, u32)> {
        buf.clear();
        buf.resize(HEADER, 0);
        let mut queue = lock(&self.shared.queue);
        while queue.records == 0 {
            if queue.closing {
                return None;
            }
            queue = wait(&self.shared.work, queue);
        }
        std::mem::swap(&mut queue.buf, buf);
        let records = std::mem::take(&mut queue.records);
        let first_lsn = queue.next_lsn - u64::from(records);
        queue.writing = size_on_disk(buf);
        drop(queue);
        // There is room again.
        self.shared.progress.notify_all();
        Some((first_lsn, records))
    }

    fn commit(&mut self, buf: &mut Vec<u8>, first_lsn: u64, records: u32) -> io::Result<()> {
        // Before anything is written, because the next opening would refuse this batch.
        let next_sequence = self.sequence.checked_add(1);
        let next_sequence = next_sequence.ok_or(io::ErrorKind::InvalidData)?;
        let mut segment = self.active();
        let len = size_on_disk(buf);
        if segment.size > 0 && segment.size + len > self.segment_size {
            // Before the file is created.
            let number = segment.number.checked_add(1);
            segment = Segment {
                number: number.ok_or(io::ErrorKind::InvalidData)?,
                first_lsn: None,
                size: 0,
            };
            self.file = self
                .shared
                .dir
                .create(&format::segment_name(segment.number))?;
            self.shared.dir.sync()?;
            lock(&self.shared.segments).push(segment);
        }
        let header = Header {
            segment: segment.number,
            sequence: self.sequence,
            first_lsn,
            records,
        };
        format::seal(buf, &self.shared.database, header);
        self.file.write_all_at(buf, segment.size)?;
        self.file.sync()?;
        self.sequence = next_sequence;
        let len = buf.len() as u64;
        self.shared.written.fetch_add(len, Ordering::Release);
        if let Some(active) = lock(&self.shared.segments).last_mut() {
            active.first_lsn.get_or_insert(first_lsn);
            active.size += len;
        }
        Ok(())
    }

    fn active(&self) -> Segment {
        let segments = lock(&self.shared.segments);
        *segments.last().expect("the log always has a segment")
    }
}

impl<D> Shared<D> {
    fn fail(&self, kind: io::ErrorKind) {
        let (kind, watcher) = {
            let mut failure = lock(&self.failure);
            (*failure.kind.get_or_insert(kind), failure.watcher.take())
        };
        if let Some(watcher) = watcher {
            // A panic there must not keep anyone waiting.
            let _ = catch_unwind(AssertUnwindSafe(|| watcher(kind)));
        }
        let waiters = {
            let mut queue = lock(&self.queue);
            queue.failed = Some(kind);
            std::mem::take(&mut queue.waiters)
        };
        self.progress.notify_all();
        for (_, waiter) in waiters {
            tell(waiter, Err(Error::Failed(kind)));
        }
    }
}

/// A panic in one of them must not stop the log nor keep the others waiting.
fn tell(waiter: Waiter, result: Result<()>) {
    let _ = catch_unwind(AssertUnwindSafe(|| waiter(result)));
}

/// Bytes of a batch, with its header, after it is padded.
fn size_on_disk(batch: &[u8]) -> u64 {
    (batch.len() as u64).next_multiple_of(format::ALIGNMENT)
}

struct FailOnPanic<'a, D>(&'a Shared<D>);

impl<D> Drop for FailOnPanic<'_, D> {
    fn drop(&mut self) {
        if thread::panicking() {
            self.0.fail(io::ErrorKind::Other);
        }
    }
}

/// The data under these locks is consistent at every point where a panic can
/// happen, so a poisoned lock is still usable.
fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

fn wait<'a, T>(condvar: &Condvar, guard: MutexGuard<'a, T>) -> MutexGuard<'a, T> {
    condvar.wait(guard).unwrap_or_else(PoisonError::into_inner)
}

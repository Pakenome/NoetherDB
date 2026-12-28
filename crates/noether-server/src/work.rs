//! Threads that use the storage, so that waiting for the disk never delays the network.
//!
//! A request that depends on a change still on its way to the disk leaves its thread, and
//! is answered by another one when the log tells that the change is durable. The same
//! happens to a write that the storage holds back. Each still holds its place in its
//! connection and its memory, which limits how many there are.

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{Receiver, Sender, SyncSender, channel, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use noether_storage::{Db, Dir, Error, Pending, Scan, StdDir};

use crate::connection::Reply;
use crate::protocol::{ErrorCode, MAX_SCAN_BYTES, Request, Response};

/// Failures are reported at most this often, because all requests can start to fail
/// at once.
const REPORT_INTERVAL: Duration = Duration::from_secs(1);

/// A request that was already checked, and where to answer it.
pub(crate) struct Job {
    pub(crate) frame: Vec<u8>,
    pub(crate) reply: Reply,
}

/// A result that had to wait.
type Finished = (Reply, Result<Outcome, Failure>);

pub(crate) struct Workers<D: Dir = StdDir> {
    db: Arc<Db<D>>,
    jobs: SyncSender<Job>,
    /// The ones that use the storage, and last the one that answers what waited.
    threads: Vec<JoinHandle<()>>,
}

impl<D: Dir> Workers<D> {
    pub(crate) fn start(db: Db<D>, threads: usize, queue: usize) -> io::Result<Self> {
        let (jobs, received) = sync_channel(queue);
        let received = Arc::new(Mutex::new(received));
        let (finished, to_answer) = channel();
        let last_report = Arc::new(Mutex::new(None));
        let mut workers = Workers {
            db: Arc::new(db),
            jobs,
            threads: Vec::new(),
        };
        for _ in 0..threads {
            let db = Arc::clone(&workers.db);
            let (received, last_report) = (Arc::clone(&received), Arc::clone(&last_report));
            let thread = thread::Builder::new().name("noether-storage".into());
            let finished = finished.clone();
            let run = move || work(&db, &received, &finished, &last_report);
            workers.threads.push(thread.spawn(run)?);
        }
        // Not on the thread of the log, which has to go on with the next batch.
        let thread = thread::Builder::new().name("noether-answers".into());
        let run = move || {
            for (reply, result) in to_answer {
                answer(reply, result, &last_report);
            }
        };
        workers.threads.push(thread.spawn(run)?);
        Ok(workers)
    }

    /// Whoever takes it has to let it go before [`Workers::finish`].
    pub(crate) fn db(&self) -> Arc<Db<D>> {
        Arc::clone(&self.db)
    }

    pub(crate) fn queue(&self) -> SyncSender<Job> {
        self.jobs.clone()
    }

    /// Waits for the requests already in the queue, and for the log to tell what
    /// happened to each change. Every other sender must be gone.
    pub(crate) fn finish(self) -> Db<D> {
        drop(self.jobs);
        // The last one ends when nothing waits for the log anymore.
        for thread in self.threads {
            thread.join().expect("panics are caught");
        }
        Arc::into_inner(self.db).expect("only the threads shared it")
    }
}

fn work<D: Dir>(
    db: &Db<D>,
    jobs: &Mutex<Receiver<Job>>,
    finished: &Sender<Finished>,
    last_report: &Mutex<Option<Instant>>,
) {
    loop {
        let received = lock(jobs).recv();
        let Ok(Job { frame, reply }) = received else {
            return;
        };
        if reply.is_abandoned() {
            continue;
        }
        // A panic must not leave the client without an answer, nor stop the thread.
        // The storage takes care of its own state.
        let result = catch_unwind(AssertUnwindSafe(|| run(db, &frame)));
        drop(frame);
        match result.unwrap_or(Err(Failure::Panic)) {
            Ok(pending) if !pending.is_ready() => {
                let finished = finished.clone();
                pending.then(move |result| {
                    // The other side ends only after every sender is gone.
                    let _ = finished.send((reply, result.map_err(Failure::from)));
                });
            }
            Ok(pending) => answer(reply, pending.wait().map_err(Failure::from), last_report),
            Err(failure) => answer(reply, Err(failure), last_report),
        }
    }
}

fn answer(reply: Reply, result: Result<Outcome, Failure>, last_report: &Mutex<Option<Instant>>) {
    reply.send(&match &result {
        Ok(Outcome::Done) => Response::Done,
        Ok(Outcome::Value(value)) => Response::Value(value),
        Ok(Outcome::NotFound) => Response::NotFound,
        Ok(Outcome::Items(scan)) => Response::Items {
            items: scan.items.iter().map(|(k, v)| (&k[..], &v[..])).collect(),
            more: scan.more,
        },
        Err(failure) => Response::Error(failure.code()),
    });
    if let Err(failure) = result {
        failure.report(last_report);
    }
}

enum Outcome {
    Done,
    Value(Vec<u8>),
    NotFound,
    Items(Scan),
}

enum Failure {
    Refused(ErrorCode),
    Storage(Error),
    Panic,
}

impl From<Error> for Failure {
    fn from(e: Error) -> Self {
        Failure::Storage(e)
    }
}

impl Failure {
    fn code(&self) -> ErrorCode {
        match self {
            Failure::Refused(code) => *code,
            Failure::Storage(Error::DiskFull) => ErrorCode::DiskFull,
            Failure::Storage(Error::QuotaExceeded) => ErrorCode::QuotaExceeded,
            Failure::Storage(Error::InvalidKey) => ErrorCode::InvalidKey,
            Failure::Storage(Error::ValueTooLarge) => ErrorCode::ValueTooLarge,
            Failure::Storage(Error::InvalidLimit) => ErrorCode::InvalidLimit,
            Failure::Storage(_) | Failure::Panic => ErrorCode::Internal,
        }
    }

    /// Tells the operator, because the client only learns that something failed.
    /// The errors of the storage never have user data.
    fn report(&self, last: &Mutex<Option<Instant>>) {
        if self.code() != ErrorCode::Internal {
            return;
        }
        let mut last = lock(last);
        if last.is_some_and(|last| last.elapsed() < REPORT_INTERVAL) {
            return;
        }
        *last = Some(Instant::now());
        // The panic already printed its own message.
        if let Failure::Storage(e) = self {
            eprintln!("error: {e}");
        }
    }
}

fn run<'a, D: Dir>(db: &'a Db<D>, frame: &[u8]) -> Result<Pending<'a, Outcome, D>, Failure> {
    let (_, request) = Request::decode(frame).map_err(|e| Failure::Refused(e.code))?;
    let find = |name| {
        let found = db.namespace(name)?;
        found.ok_or(Failure::Refused(ErrorCode::NoAccess))
    };
    Ok(match request {
        Request::Login { .. } => return Err(Failure::Refused(ErrorCode::LoginFailed)),
        Request::Get { namespace, key } => {
            let found = find(namespace)?.start_get(key)?;
            found.map(|value| value.map_or(Outcome::NotFound, Outcome::Value))
        }
        Request::Put {
            namespace,
            key,
            value,
        } => {
            let put = find(namespace)?.start_put(key, value)?;
            put.map(|()| Outcome::Done)
        }
        Request::Delete { namespace, key } => {
            let delete = find(namespace)?.start_delete(key)?;
            delete.map(|()| Outcome::Done)
        }
        Request::Scan {
            namespace,
            start,
            end,
            limit,
        } => {
            let namespace = find(namespace)?;
            let scan = namespace.start_range_scan(start, end, limit as usize, MAX_SCAN_BYTES)?;
            scan.map(Outcome::Items)
        }
    })
}

#[cfg(test)]
mod tests;

/// Nothing here can be left half changed by a panic.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

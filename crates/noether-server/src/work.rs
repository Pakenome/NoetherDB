//! Threads that use the storage, so that waiting for the disk never delays the network.

use std::io;
use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use noether_storage::{Db, Error, Scan};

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

pub(crate) struct Workers {
    db: Arc<Db>,
    jobs: SyncSender<Job>,
    threads: Vec<JoinHandle<()>>,
}

impl Workers {
    pub(crate) fn start(db: Db, threads: usize, queue: usize) -> io::Result<Self> {
        let (jobs, received) = sync_channel(queue);
        let received = Arc::new(Mutex::new(received));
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
            let run = move || work(&db, &received, &last_report);
            workers.threads.push(thread.spawn(run)?);
        }
        Ok(workers)
    }

    pub(crate) fn queue(&self) -> SyncSender<Job> {
        self.jobs.clone()
    }

    /// Waits for the requests already in the queue. Every other sender must be gone.
    pub(crate) fn finish(self) -> Db {
        drop(self.jobs);
        for thread in self.threads {
            thread.join().expect("panics are caught");
        }
        Arc::into_inner(self.db).expect("only the threads shared it")
    }
}

fn work(db: &Db, jobs: &Mutex<Receiver<Job>>, last_report: &Mutex<Option<Instant>>) {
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
        let result = result.unwrap_or(Err(Failure::Panic));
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

fn run(db: &Db, frame: &[u8]) -> Result<Outcome, Failure> {
    let (_, request) = Request::decode(frame).map_err(|e| Failure::Refused(e.code))?;
    let find = |name| {
        let found = db.namespace(name)?;
        found.ok_or(Failure::Refused(ErrorCode::NoAccess))
    };
    Ok(match request {
        Request::Login { .. } => return Err(Failure::Refused(ErrorCode::LoginFailed)),
        Request::Get { namespace, key } => match find(namespace)?.get(key)? {
            Some(value) => Outcome::Value(value),
            None => Outcome::NotFound,
        },
        Request::Put {
            namespace,
            key,
            value,
        } => {
            find(namespace)?.put(key, value)?;
            Outcome::Done
        }
        Request::Delete { namespace, key } => {
            find(namespace)?.delete(key)?;
            Outcome::Done
        }
        Request::Scan {
            namespace,
            start,
            end,
            limit,
        } => {
            let namespace = find(namespace)?;
            Outcome::Items(namespace.range_scan(start, end, limit as usize, MAX_SCAN_BYTES)?)
        }
    })
}

/// Nothing here can be left half changed by a panic.
pub(crate) fn lock<T>(mutex: &Mutex<T>) -> MutexGuard<'_, T> {
    mutex.lock().unwrap_or_else(PoisonError::into_inner)
}

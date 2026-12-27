//! Requests over real connections, with a log whose syncs wait for the test.

use std::cell::Cell;
use std::collections::BTreeMap;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::sync::Condvar;

use noether_storage::{LogFile, Options};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tokio::sync::{Semaphore, watch};
use tokio::task::JoinSet;

use super::*;
use crate::Settings;
use crate::connection::{Shared, serve};
use crate::protocol::{LEN, MAX_FRAME, MAX_VALUE_ANSWER, frame_len};

/// Enough for a slow machine, but a test that hangs still fails.
const PATIENCE: Duration = Duration::from_secs(20);
/// Fewer than the requests that wait in every test.
const THREADS: usize = 2;
const WRITES: u64 = 20;

/// Directory in memory whose file syncs can be held, and then fail.
#[derive(Clone, Default)]
struct Memory(Arc<Inner>);

#[derive(Default)]
struct Inner {
    files: Mutex<BTreeMap<String, MemoryFile>>,
    gate: Arc<Gate>,
}

#[derive(Default)]
struct Gate {
    /// Whether syncs wait, and whether they fail.
    state: Mutex<(bool, bool)>,
    changed: Condvar,
}

#[derive(Clone)]
struct MemoryFile {
    bytes: Arc<Mutex<Vec<u8>>>,
    gate: Arc<Gate>,
}

impl Gate {
    fn set(&self, held: bool, fails: bool) {
        *lock(&self.state) = (held, fails);
        self.changed.notify_all();
    }
}

impl Dir for Memory {
    type File = MemoryFile;

    fn list(&self) -> io::Result<Vec<String>> {
        Ok(lock(&self.0.files).keys().cloned().collect())
    }

    fn create(&self, name: &str) -> io::Result<MemoryFile> {
        let mut files = lock(&self.0.files);
        if files.contains_key(name) {
            return Err(ErrorKind::AlreadyExists.into());
        }
        let file = MemoryFile {
            bytes: Arc::default(),
            gate: Arc::clone(&self.0.gate),
        };
        files.insert(name.into(), file.clone());
        Ok(file)
    }

    fn open(&self, name: &str) -> io::Result<MemoryFile> {
        let file = lock(&self.0.files).get(name).cloned();
        file.ok_or(ErrorKind::NotFound.into())
    }

    fn remove(&self, name: &str) -> io::Result<()> {
        let file = lock(&self.0.files).remove(name);
        file.map(drop).ok_or(ErrorKind::NotFound.into())
    }

    fn sync(&self) -> io::Result<()> {
        Ok(())
    }

    fn free_space(&self) -> io::Result<u64> {
        Ok(u64::MAX)
    }
}

impl LogFile for MemoryFile {
    fn read_exact_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let bytes = lock(&self.bytes);
        let start = offset as usize;
        let found = bytes.get(start..start + buf.len());
        buf.copy_from_slice(found.ok_or(ErrorKind::UnexpectedEof)?);
        Ok(())
    }

    fn write_all_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let mut bytes = lock(&self.bytes);
        let start = offset as usize;
        let len = bytes.len().max(start + buf.len());
        bytes.resize(len, 0);
        bytes[start..start + buf.len()].copy_from_slice(buf);
        Ok(())
    }

    fn size(&self) -> io::Result<u64> {
        Ok(lock(&self.bytes).len() as u64)
    }

    fn set_size(&self, size: u64) -> io::Result<()> {
        lock(&self.bytes).resize(size as usize, 0);
        Ok(())
    }

    fn sync(&self) -> io::Result<()> {
        let mut state = lock(&self.gate.state);
        while state.0 {
            let changed = self.gate.changed.wait(state);
            state = changed.unwrap_or_else(PoisonError::into_inner);
        }
        match state.1 {
            true => Err(io::Error::other("injected failure")),
            false => Ok(()),
        }
    }
}

/// The part of the server after a connection is accepted.
struct Running {
    data: Memory,
    log: Memory,
    db: Option<Arc<Db<Memory>>>,
    workers: Option<Workers<Memory>>,
    stopping: watch::Sender<bool>,
    address: SocketAddr,
    connections: Arc<tokio::sync::Mutex<JoinSet<()>>>,
    runtime: Runtime,
}

fn open(data: &Memory, log: &Memory) -> Db<Memory> {
    let mut options = Options::default();
    options.cache_pages = 256;
    Db::open_in(data.clone(), log.clone(), options).unwrap()
}

/// Each namespace has its own tree, so a change in `app` does not hold back `other`.
fn start(settings: Settings) -> Running {
    let (data, log) = <(Memory, Memory)>::default();
    let db = open(&data, &log);
    for name in [&b"app"[..], b"other"] {
        let space = db.create_namespace(name).unwrap();
        space.put(b"old", b"1").unwrap();
    }
    let workers = Workers::start(db, THREADS, settings.queue).unwrap();
    let (stopping, stopped) = watch::channel(false);
    let shared = Arc::new(Shared {
        jobs: workers.queue(),
        memory: Arc::new(Semaphore::new(settings.memory)),
        settings,
        stopped,
    });
    let runtime = Runtime::new().unwrap();
    let listener = runtime
        .block_on(TcpListener::bind(("127.0.0.1", 0)))
        .unwrap();
    let address = listener.local_addr().unwrap();
    let connections = Arc::new(tokio::sync::Mutex::new(JoinSet::new()));
    let accepted = Arc::clone(&connections);
    let mut stopped = stopping.subscribe();
    runtime.spawn(async move {
        loop {
            let stream = tokio::select! {
                _ = stopped.wait_for(|stopped| *stopped) => return,
                stream = listener.accept() => stream.unwrap().0,
            };
            let shared = Arc::clone(&shared);
            let serve = async move { serve(stream, &shared).await };
            accepted.lock().await.spawn(serve);
        }
    });
    Running {
        data,
        log,
        db: Some(Arc::clone(&workers.db)),
        workers: Some(workers),
        stopping,
        address,
        connections,
        runtime,
    }
}

impl Running {
    fn connect(&self) -> Client {
        let stream = TcpStream::connect(self.address).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        Client(stream)
    }

    fn hold(&self) {
        self.log.0.gate.set(true, false);
    }

    fn release(&self, fails: bool) {
        self.log.0.gate.set(false, fails);
    }

    /// Whether the change to a key is in the tree, durable or not.
    fn is_applied(&self, key: u64) -> bool {
        let app = self.db.as_ref().unwrap().namespace(b"app");
        let app = app.unwrap().unwrap();
        let found = Cell::new(false);
        let pending = app.start_get(&key.to_be_bytes()).unwrap();
        let _ = pending.map(|value| found.set(value.is_some()));
        found.get()
    }

    fn wait_until_applied(&self, keys: std::ops::RangeInclusive<u64>) {
        let start = Instant::now();
        for key in keys {
            while !self.is_applied(key) {
                assert!(start.elapsed() < PATIENCE, "the write {key} got no thread");
                thread::sleep(Duration::from_millis(1));
            }
        }
    }

    /// Does what [`crate::Server::run`] does at the end. `patient` is whether the
    /// connections have time to finish.
    fn stop(&mut self, patient: bool) -> JoinHandle<Db<Memory>> {
        drop(self.db.take());
        self.stopping.send(true).unwrap();
        let workers = self.workers.take().unwrap();
        let connections = Arc::clone(&self.connections);
        let handle = self.runtime.handle().clone();
        thread::spawn(move || {
            handle.block_on(async {
                let mut connections = connections.lock().await;
                while patient && connections.join_next().await.is_some() {}
                connections.shutdown().await;
            });
            workers.finish()
        })
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        // So that a test that fails does not hang.
        if thread::panicking() {
            self.release(false);
        }
    }
}

struct Client(TcpStream);

impl Client {
    fn send(&mut self, id: u64, request: Request<'_>) {
        let mut out = Vec::new();
        request.encode(id, &mut out).unwrap();
        self.0.write_all(&out).unwrap();
    }

    /// Writes with the identifiers as keys.
    fn send_puts(&mut self, ids: std::ops::RangeInclusive<u64>) {
        for id in ids {
            let (namespace, key, value) = (&b"app"[..], &id.to_be_bytes()[..], &b"new"[..]);
            let put = Request::Put {
                namespace,
                key,
                value,
            };
            self.send(id, put);
        }
    }

    fn send_get(&mut self, id: u64, namespace: &[u8], key: &[u8]) {
        self.send(id, Request::Get { namespace, key });
    }

    fn receive(&mut self) -> Vec<u8> {
        let mut field = [0; LEN];
        self.0.read_exact(&mut field).unwrap();
        let mut frame = vec![0; frame_len(field, MAX_FRAME).unwrap()];
        self.0.read_exact(&mut frame).unwrap();
        frame
    }

    /// Each request gets this answer once, in any order.
    fn expect_all(&mut self, ids: std::ops::RangeInclusive<u64>, expected: &Response<'_>) {
        let mut missing: Vec<_> = ids.collect();
        while !missing.is_empty() {
            let frame = self.receive();
            let (id, response) = Response::decode(&frame).unwrap();
            assert_eq!(&response, expected, "request {id}");
            let position = missing.iter().position(|other| *other == id);
            missing.swap_remove(position.expect("answered twice"));
        }
    }

    fn expect_silence(&mut self) {
        let short = Duration::from_millis(100);
        self.0.set_read_timeout(Some(short)).unwrap();
        let error = self.0.read(&mut [0]).expect_err("answered too early");
        let kind = error.kind();
        assert!(matches!(kind, ErrorKind::WouldBlock | ErrorKind::TimedOut));
        self.0.set_read_timeout(Some(PATIENCE)).unwrap();
    }

    fn expect_end(&mut self) {
        // Closing with requests still to read can also reset the connection.
        assert!(matches!(self.0.read(&mut [0]), Ok(0) | Err(_)));
    }
}

const INTERNAL: Response<'_> = Response::Error(ErrorCode::Internal);

#[test]
fn waiting_requests_leave_the_threads_free() {
    let mut server = start(Settings::default());
    let (mut writer, mut reader) = (server.connect(), server.connect());
    server.hold();
    writer.send_puts(1..=WRITES);
    // Every write is applied, with far fewer threads.
    server.wait_until_applied(1..=WRITES);
    // Reads that depend on them wait too, without a thread.
    for id in 1..=WRITES {
        reader.send_get(id, b"app", &id.to_be_bytes());
    }
    let mut other = server.connect();
    other.send_get(1, b"other", b"old");
    other.expect_all(1..=1, &Response::Value(b"1"));
    writer.expect_silence();
    reader.expect_silence();
    server.release(false);
    writer.expect_all(1..=WRITES, &Response::Done);
    reader.expect_all(1..=WRITES, &Response::Value(b"new"));
    drop((writer, reader, other));
    server.stop(true).join().unwrap().close().unwrap();
}

#[test]
fn a_failed_sync_is_never_a_success() {
    let mut server = start(Settings::default());
    let (mut writer, mut reader) = (server.connect(), server.connect());
    server.hold();
    writer.send_puts(1..=WRITES);
    server.wait_until_applied(1..=WRITES);
    for id in 1..=WRITES {
        reader.send_get(id, b"app", &id.to_be_bytes());
    }
    reader.expect_silence();
    server.release(true);
    writer.expect_all(1..=WRITES, &INTERNAL);
    reader.expect_all(1..=WRITES, &INTERNAL);
    // The database stopped, so nothing else works.
    reader.send_get(1, b"other", b"old");
    reader.expect_all(1..=1, &INTERNAL);
    drop((writer, reader));
    assert!(server.stop(true).join().unwrap().close().is_err());
}

#[test]
fn stopping_waits_for_the_log_and_tells_the_truth() {
    for fails in [false, true] {
        let mut server = start(Settings::default());
        let mut writer = server.connect();
        server.hold();
        writer.send_puts(1..=WRITES);
        server.wait_until_applied(1..=WRITES);
        let stopping = server.stop(true);
        writer.expect_silence();
        assert!(!stopping.is_finished());
        server.release(fails);
        let expected = if fails { &INTERNAL } else { &Response::Done };
        writer.expect_all(1..=WRITES, expected);
        writer.expect_end();
        drop(writer);
        let closed = stopping.join().unwrap().close();
        assert_eq!(closed.is_err(), fails);
        if !fails {
            check_writes(&server);
        }
    }
}

/// The deadline to stop can end before the disk answers. Nobody hears of a success
/// then, but the writes are not lost.
#[test]
fn connections_closed_while_stopping_get_no_answer() {
    let mut server = start(Settings::default());
    let mut writer = server.connect();
    server.hold();
    writer.send_puts(1..=WRITES);
    server.wait_until_applied(1..=WRITES);
    let stopping = server.stop(false);
    writer.expect_end();
    assert!(!stopping.is_finished());
    server.release(false);
    stopping.join().unwrap().close().unwrap();
    check_writes(&server);
}

fn check_writes(server: &Running) {
    let db = open(&server.data, &server.log);
    let app = db.namespace(b"app").unwrap().unwrap();
    for id in 1..=WRITES {
        let value = app.get(&id.to_be_bytes()).unwrap();
        assert_eq!(value.as_deref(), Some(&b"new"[..]));
    }
}

#[test]
fn waiting_writes_count_in_the_limit_of_their_connection() {
    let mut server = start(Settings {
        requests_per_connection: 5,
        ..Settings::default()
    });
    let mut writer = server.connect();
    server.hold();
    writer.send_puts(1..=WRITES);
    server.wait_until_applied(1..=5);
    writer.expect_silence();
    assert!((6..=WRITES).all(|key| !server.is_applied(key)));
    server.release(false);
    writer.expect_all(1..=WRITES, &Response::Done);
    drop(writer);
    server.stop(true).join().unwrap().close().unwrap();
}

#[test]
fn waiting_reads_keep_their_memory() {
    let mut server = start(Settings {
        // Room for three reads, and for the write.
        memory: 3 * MAX_VALUE_ANSWER + 1000,
        ..Settings::default()
    });
    let mut client = server.connect();
    server.hold();
    client.send_puts(1..=1);
    server.wait_until_applied(1..=1);
    for id in 2..=6 {
        client.send_get(id, b"app", b"old");
    }
    client.expect_all(5..=6, &Response::Error(ErrorCode::Busy));
    client.expect_silence();
    server.release(false);
    client.expect_all(1..=1, &Response::Done);
    client.expect_all(2..=4, &Response::Value(b"1"));
    drop(client);
    server.stop(true).join().unwrap().close().unwrap();
}

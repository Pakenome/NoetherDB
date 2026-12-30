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
use crate::access::{Access, Rights};
use crate::connection::MAX_VALUE_ANSWER;
use crate::connection::{Shared, serve};
use crate::login::Logins;
use crate::protocol::{LEN, MAX_FRAME, MAX_VALUE, frame_len};
use crate::users::Users;

mod share;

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
    logins: Arc<Logins>,
    stopping: watch::Sender<bool>,
    memory: Arc<Semaphore>,
    address: SocketAddr,
    connections: Arc<tokio::sync::Mutex<JoinSet<()>>>,
    runtime: Runtime,
}

fn open(data: &Memory, log: &Memory) -> Db<Memory> {
    let mut options = Options::default();
    options.cache_pages = 256;
    Db::open_in(data.clone(), log.clone(), options).unwrap()
}

fn start(settings: Settings) -> Running {
    start_as(settings, Users::one("ana", "x"))
}

fn start_as(settings: Settings, users: Users) -> Running {
    let (data, log) = <(Memory, Memory)>::default();
    let db = open(&data, &log);
    start_with(settings, users, data, log, db)
}

/// Each namespace has its own tree, so a change in `app` does not hold back `other`.
fn start_with(
    settings: Settings,
    users: Users,
    data: Memory,
    log: Memory,
    db: Db<Memory>,
) -> Running {
    for name in [&b"app"[..], b"other"] {
        let space = match db.namespace(name).unwrap() {
            Some(space) => space,
            None => db.create_namespace(name).unwrap(),
        };
        space.put(b"old", b"1").unwrap();
    }
    let workers = Workers::start(db, THREADS, settings.queue).unwrap();
    let (stopping, stopped) = watch::channel(false);
    let logins = Arc::new(Logins::new(users, &settings));
    let memory = Arc::new(Semaphore::new(settings.memory));
    let shared = Arc::new(Shared {
        jobs: workers.queue(),
        memory: Arc::clone(&memory),
        settings,
        logins: Some(Arc::clone(&logins)),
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
            let serve = async move { serve(stream, [127, 0, 0, 1].into(), &shared).await };
            accepted.lock().await.spawn(serve);
        }
    });
    Running {
        data,
        log,
        db: Some(Arc::clone(&workers.db)),
        workers: Some(workers),
        logins,
        stopping,
        memory,
        address,
        connections,
        runtime,
    }
}

impl Running {
    /// With a login, as the server does.
    fn connect(&self) -> Client {
        let stream = TcpStream::connect(self.address).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        let mut client = Client(stream);
        let (user, password) = ("ana", "x");
        client.send(1, Request::Login { user, password });
        client.expect_all(1..=1, &Response::Done);
        client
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
            self.data.0.gate.set(false, false);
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
        match self.0.read(&mut [0]) {
            Ok(n) => assert_eq!(n, 0),
            Err(e) => {
                let is_open = matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut);
                assert!(!is_open, "it is still open");
            }
        }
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

/// Close to the limit of the log, and with a checkpoint that does not end, writes get
/// no answer, although they are durable. They hold no thread, so reads go on.
#[test]
fn writes_held_back_near_the_log_limit_leave_the_threads_free() {
    const LOG: usize = 4 << 20;
    let (data, log) = <(Memory, Memory)>::default();
    let mut options = Options::default();
    options.cache_pages = 4096;
    options.max_log_size = LOG as u64;
    // Longer than any test, so only the checkpoint ends it.
    options.max_write_delay = Duration::from_secs(60 * 60);
    let db = Db::open_in(data.clone(), log.clone(), options).unwrap();
    let log_size = {
        let log = log.clone();
        move || {
            let files = lock(&log.0.files);
            let segments = files.iter().filter(|(name, _)| name.ends_with(".wal"));
            segments
                .map(|(_, file)| lock(&file.bytes).len())
                .sum::<usize>()
        }
    };
    let mut server = start_with(Settings::default(), Users::one("ana", "x"), data, log, db);
    server.data.0.gate.set(true, false);
    {
        let db = Arc::clone(server.db.as_ref().unwrap());
        let app = db.namespace(b"app").unwrap().unwrap();
        // The answers to these do not matter.
        while log_size() < LOG / 100 * 85 {
            app.start_put(b"large", &[1; 40_000]).unwrap().then(drop);
            app.get(b"large").unwrap();
        }
    }
    let mut idle = server.connect();
    for id in 1..=WRITES {
        // Changes nothing, so it is already durable when a thread gets to it.
        let (namespace, key) = (&b"other"[..], &b"missing"[..]);
        idle.send(id, Request::Delete { namespace, key });
    }
    idle.expect_silence();
    let (mut writer, mut reader) = (server.connect(), server.connect());
    writer.send_puts(1..=WRITES);
    server.wait_until_applied(1..=WRITES);
    for id in 1..=WRITES {
        // Depends on a write that is durable, but not answered.
        reader.send_get(id, b"app", &id.to_be_bytes());
    }
    reader.expect_all(1..=WRITES, &Response::Value(b"new"));
    writer.expect_silence();
    idle.expect_silence();
    server.data.0.gate.set(false, false);
    writer.expect_all(1..=WRITES, &Response::Done);
    idle.expect_all(1..=WRITES, &Response::Done);
    drop((idle, writer, reader));
    server.stop(true).join().unwrap().close().unwrap();
    check_writes(&server);
}

/// Many clients, a disk that starts to fail at any moment, and a stop. Each request
/// has one answer, and each success is in the database afterwards.
#[test]
fn every_request_has_one_answer_whenever_the_disk_fails() {
    const CLIENTS: u64 = 4;
    const REQUESTS: u64 = 120;
    let mut failed_in_total = 0;
    for round in 0..12u64 {
        let mut server = start(Settings::default());
        let mut threads = Vec::new();
        for c in 0..CLIENTS {
            let mut client = server.connect();
            threads.push(thread::spawn(move || {
                let mut confirmed = Vec::new();
                let ids = c * 1000 + 1..=c * 1000 + REQUESTS;
                let mut failed = 0;
                for first in ids.step_by(10) {
                    client.send_puts(first..=first + 9);
                    let mut missing: Vec<_> = (first..=first + 9).collect();
                    while !missing.is_empty() {
                        let frame = client.receive();
                        let (id, response) = Response::decode(&frame).unwrap();
                        let position = missing.iter().position(|other| *other == id);
                        missing.swap_remove(position.expect("answered twice"));
                        match response {
                            Response::Done => confirmed.push(id),
                            other => {
                                assert_eq!(other, INTERNAL);
                                failed += 1;
                            }
                        }
                    }
                }
                (confirmed, failed)
            }));
        }
        thread::sleep(Duration::from_millis(round * 2));
        server.log.0.gate.set(false, round % 3 != 0);
        let (mut confirmed, mut failed) = (Vec::new(), 0);
        for thread in threads {
            let (ids, errors) = thread.join().unwrap();
            confirmed.extend(ids);
            failed += errors;
        }
        assert_eq!(confirmed.len() + failed, (CLIENTS * REQUESTS) as usize);
        failed_in_total += failed;
        let closed = server.stop(true).join().unwrap().close();
        // The failure can also come only while closing.
        assert!(
            closed.is_err() || failed == 0,
            "round {round}: hidden failure"
        );
        server.release(false);
        let db = open(&server.data, &server.log);
        let app = db.namespace(b"app").unwrap().unwrap();
        for id in confirmed {
            assert!(app.get(&id.to_be_bytes()).unwrap().is_some(), "lost {id}");
        }
    }
    assert!(failed_in_total > 0);
}

/// A client that leaves with writes on their way gives back all it held.
#[test]
fn clients_that_leave_take_nothing_with_them() {
    let mut server = start(Settings {
        memory: 3 * MAX_VALUE_ANSWER + 4000,
        ..Settings::default()
    });
    server.hold();
    for client in 0..5 {
        let mut writer = server.connect();
        let first = client * 4 + 1;
        writer.send_puts(first..=first + 3);
        server.wait_until_applied(first..=first + 3);
        drop(writer);
    }
    server.release(false);
    let mut client = server.connect();
    client.send_puts(21..=21);
    client.expect_all(21..=21, &Response::Done);
    let start = Instant::now();
    loop {
        for id in 1..=3 {
            client.send_get(id, b"other", b"old");
        }
        let answers: Vec<_> = (1..=3).map(|_| client.receive()).collect();
        let is_value =
            |frame: &Vec<u8>| matches!(Response::decode(frame), Ok((_, Response::Value(_))));
        if answers.iter().all(is_value) {
            break;
        }
        assert!(start.elapsed() < PATIENCE, "the memory never came back");
    }
    drop(client);
    server.stop(true).join().unwrap().close().unwrap();
    check_writes(&server);
}

/// What is refused is told at once, even with the disk stopped, and leaves nothing
/// behind. What is allowed still waits for it.
#[test]
fn refusals_do_not_wait_for_the_disk() {
    let write = Rights {
        read: false,
        write: true,
    };
    let access = Access::Only(Arc::new([(b"app".to_vec(), write)].into()));
    let users = Users::one("ana", "x").with_access("ana", access);
    let mut server = start_as(Settings::default(), users);
    let mut client = server.connect();
    server.hold();
    client.send_puts(1..=WRITES);
    server.wait_until_applied(1..=WRITES);
    let denied = Response::Error(ErrorCode::NoAccess);
    for id in 100..200 {
        // One at a time, as the writes hold most places of the connection.
        let (namespace, key, value) = (&b"other"[..], &b"old"[..], &b"stolen"[..]);
        match id % 4 {
            0 => client.send_get(id, b"app", &1u64.to_be_bytes()),
            1 => client.send_get(id, namespace, key),
            2 => client.send(id, Request::Delete { namespace, key }),
            _ => client.send(
                id,
                Request::Put {
                    namespace,
                    key,
                    value,
                },
            ),
        }
        client.expect_all(id..=id, &denied);
    }
    client.expect_silence();
    server.release(false);
    client.expect_all(1..=WRITES, &Response::Done);
    // When the disk fails, a refusal is still a refusal.
    server.release(true);
    client.send_puts(300..=300);
    client.expect_all(300..=300, &INTERNAL);
    client.send_get(301, b"other", b"old");
    client.expect_all(301..=301, &denied);
    drop(client);
    let _ = server.stop(true).join().unwrap().close();
    server.release(false);
    let db = open(&server.data, &server.log);
    let other = db.namespace(b"other").unwrap().unwrap();
    assert_eq!(other.get(b"old").unwrap().as_deref(), Some(&b"1"[..]));
}

/// Writes held back are only answers that are late: a client that leaves gives its
/// places back once they end, and a stop that cannot wait does not lose the writes.
#[test]
fn leaving_or_stopping_with_writes_held_back() {
    let (data, log) = <(Memory, Memory)>::default();
    let mut options = Options::default();
    options.cache_pages = 4096;
    options.max_log_size = 4 << 20;
    options.max_write_delay = Duration::from_secs(60 * 60);
    let db = Db::open_in(data.clone(), log.clone(), options).unwrap();
    let settings = Settings {
        memory: 3 * MAX_VALUE_ANSWER + 4000,
        ..Settings::default()
    };
    let mut server = start_with(settings, Users::one("ana", "x"), data, log, db);
    server.data.0.gate.set(true, false);
    {
        let db = Arc::clone(server.db.as_ref().unwrap());
        let app = db.namespace(b"app").unwrap().unwrap();
        // Until a durable write is held back.
        loop {
            app.start_put(b"large", &[1; 40_000]).unwrap().then(drop);
            app.get(b"large").unwrap();
            let probe = app.start_delete(b"nothing").unwrap();
            if probe.is_durable() && !probe.is_ready() {
                break;
            }
        }
        // The delay is still short there. Further on, it is longer than any test.
        for _ in 0..5 {
            app.start_put(b"large", &[1; 40_000]).unwrap().then(drop);
            app.get(b"large").unwrap();
        }
    }
    for client in 0..5 {
        let first = client * 4 + 1;
        let mut writer = server.connect();
        writer.send_puts(first..=first + 3);
        server.wait_until_applied(first..=first + 3);
    }
    // They were not answered, but all others still work.
    let mut reader = server.connect();
    reader.send_get(1, b"app", &1u64.to_be_bytes());
    reader.expect_all(1..=1, &Response::Value(b"new"));
    let mut writer = server.connect();
    writer.send_puts(21..=24);
    server.wait_until_applied(21..=24);
    writer.expect_silence();
    let stopping = server.stop(false);
    writer.expect_end();
    server.data.0.gate.set(false, false);
    stopping.join().unwrap().close().unwrap();
    let db = open(&server.data, &server.log);
    let app = db.namespace(b"app").unwrap().unwrap();
    for id in 1..=24u64 {
        assert!(app.get(&id.to_be_bytes()).unwrap().is_some(), "lost {id}");
    }
}

/// Requests accepted before an access is taken away still end and are answered, and the
/// next one is refused without waiting for them.
#[test]
fn an_access_taken_away_does_not_stop_what_was_accepted() {
    let mut server = start(Settings::default());
    let mut client = server.connect();
    server.hold();
    client.send_puts(1..=WRITES);
    server.wait_until_applied(1..=WRITES);
    let none = Access::Only(Arc::default());
    server.logins.users.set_access("ana", none);
    client.send_get(100, b"app", b"old");
    client.expect_all(100..=100, &Response::Error(ErrorCode::NoAccess));
    client.expect_silence();
    server.release(false);
    client.expect_all(1..=WRITES, &Response::Done);
    drop(client);
    server.stop(true).join().unwrap().close().unwrap();
}

/// The connections of a user who is gone do not wait for the disk to be closed. What
/// they had started still ends, and gives everything back.
#[test]
fn a_user_who_is_gone_is_closed_without_waiting() {
    let mut server = start(Settings::default());
    let mut clients = [server.connect(), server.connect()];
    server.hold();
    clients[0].send_puts(1..=WRITES);
    server.wait_until_applied(1..=WRITES);
    server.logins.users.forget("ana");
    for client in &mut clients {
        client.expect_end();
    }
    server.release(false);
    server.stop(true).join().unwrap().close().unwrap();
    let db = open(&server.data, &server.log);
    let app = db.namespace(b"app").unwrap().unwrap();
    for id in 1..=WRITES {
        assert!(app.get(&id.to_be_bytes()).unwrap().is_some(), "lost {id}");
    }
}

#[test]
fn the_largest_answer_with_a_value_has_the_expected_size() {
    let mut frame = Vec::new();
    let value = vec![0; MAX_VALUE];
    Response::Value(&value).encode(1, &mut frame).unwrap();
    assert_eq!(frame.len(), MAX_VALUE_ANSWER);
}

/// A client asks for large values and reads nothing, until its answers take all the
/// memory. However its connection ends, everything comes back.
///
/// It looks only at the memory: a connection left open after its answers were given up
/// would not be noticed here.
#[test]
fn a_connection_that_ends_with_answers_ready_gives_back_their_memory() {
    #[derive(Clone, Copy, Debug)]
    enum End {
        ClientLeaves,
        UserIsGone,
        Deadline,
        Stop,
    }
    for end in [End::ClientLeaves, End::UserIsGone, End::Deadline, End::Stop] {
        let total = 3 * MAX_VALUE_ANSWER + 4000;
        let mut server = start(Settings {
            memory: total,
            // Otherwise it would end the connection in place of what is tested. Even the
            // short one leaves a slow machine time to take the memory first.
            answer_deadline: match end {
                End::Deadline => Duration::from_secs(5),
                _ => 10 * PATIENCE,
            },
            ..Settings::default()
        });
        {
            let app = server.db.as_ref().unwrap().namespace(b"app");
            app.unwrap()
                .unwrap()
                .put(b"large", &vec![7; MAX_VALUE])
                .unwrap();
        }
        let mut client = server.connect();
        let begin = Instant::now();
        let mut id = 1;
        // What the system holds for the connection is not known, so it goes on until the
        // memory stays taken with nothing being sent.
        let mut since = Instant::now();
        while since.elapsed() < Duration::from_millis(300) {
            assert!(
                begin.elapsed() < PATIENCE,
                "{end:?}: the answers never stopped"
            );
            if server.memory.available_permits() >= MAX_VALUE_ANSWER {
                id += 1;
                client.send_get(id, b"app", b"large");
                since = Instant::now();
            }
            thread::sleep(Duration::from_millis(1));
        }
        let mut stopping = None;
        match end {
            End::ClientLeaves => drop(client),
            End::UserIsGone => server.logins.users.forget("ana"),
            End::Deadline => {}
            // As when the time to stop is over.
            End::Stop => stopping = Some(server.stop(false)),
        }
        let begin = Instant::now();
        while server.memory.available_permits() < total {
            assert!(
                begin.elapsed() < PATIENCE,
                "{end:?}: the memory never came back"
            );
            thread::sleep(Duration::from_millis(1));
        }
        let stopping = stopping.unwrap_or_else(|| server.stop(true));
        stopping.join().unwrap().close().unwrap();
    }
}

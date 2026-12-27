//! Clients that behave and clients that do not, over real connections.

use std::collections::HashSet;
use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
use std::ops::Bound;
use std::path::PathBuf;
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use std::{env, fs, process};

use noether_server::protocol::{ErrorCode, LEN, MAX_FRAME, Request, Response, VERSION, frame_len};
use noether_server::{Server, Settings};
use noether_storage::{Db, MAX_VALUE, Options};
use tokio::sync::oneshot;

/// Enough for a slow machine, but a test that hangs still fails.
const PATIENCE: Duration = Duration::from_secs(20);

struct Running {
    address: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<Db>>,
    dir: PathBuf,
}

/// A server with an empty namespace, `app`.
fn start(settings: Settings) -> Running {
    start_with(settings, Options::default())
}

fn start_with(settings: Settings, options: Options) -> Running {
    static NEXT: AtomicU32 = AtomicU32::new(0);
    let n = NEXT.fetch_add(1, Ordering::Relaxed);
    let dir = env::temp_dir().join(format!("noether-server-{}-{n}", process::id()));
    let db = Db::open(&dir, Options::default()).unwrap();
    db.create_namespace(b"app").unwrap();
    db.close().unwrap();
    let db = Db::open(&dir, options).unwrap();
    let (stop, stopped) = oneshot::channel();
    let (ready, address) = std::sync::mpsc::channel();
    let thread = thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let server = Server::bind_without_login(db, 0, settings).await.unwrap();
            ready.send(server.local_addr().unwrap()).unwrap();
            let stop = async { drop(stopped.await) };
            server.run(stop).await
        })
    });
    Running {
        address: address.recv().unwrap(),
        stop: Some(stop),
        thread: Some(thread),
        dir,
    }
}

impl Running {
    fn connect(&self) -> Client {
        let stream = TcpStream::connect(self.address).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        stream.set_write_timeout(Some(PATIENCE)).unwrap();
        stream.set_nodelay(true).unwrap();
        Client(stream)
    }

    fn stop(&mut self) -> Db {
        drop(self.stop.take());
        self.thread.take().unwrap().join().unwrap()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.thread.is_some() && !thread::panicking() {
            self.stop().close().unwrap();
        }
        let _ = fs::remove_dir_all(&self.dir);
    }
}

struct Client(TcpStream);

impl Client {
    fn send(&mut self, id: u64, request: Request<'_>) {
        let mut out = Vec::new();
        request.encode(id, &mut out).unwrap();
        self.0.write_all(&out).unwrap();
    }

    fn frame(&mut self) -> Vec<u8> {
        let mut field = [0; LEN];
        self.0.read_exact(&mut field).unwrap();
        let mut frame = vec![0; frame_len(field, MAX_FRAME).unwrap()];
        self.0.read_exact(&mut frame).unwrap();
        frame
    }

    /// Checks one answer.
    fn expect(&mut self, id: u64, response: Response<'_>) {
        assert_eq!(Response::decode(&self.frame()), Ok((id, response)));
    }

    fn ask(&mut self, request: Request<'_>, response: Response<'_>) {
        self.send(1, request);
        self.expect(1, response);
    }

    /// The server closed the connection, and sent nothing else.
    fn expect_end(&mut self) {
        match self.0.read(&mut [0]) {
            Ok(n) => assert_eq!(n, 0),
            Err(e) => assert!(is_closed(&e), "{e}"),
        }
    }
}

fn is_closed(e: &std::io::Error) -> bool {
    use ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset};
    matches!(e.kind(), BrokenPipe | ConnectionAborted | ConnectionReset)
}

fn get(key: &[u8]) -> Request<'_> {
    let namespace = b"app";
    Request::Get { namespace, key }
}

fn put<'a>(key: &'a [u8], value: &'a [u8]) -> Request<'a> {
    Request::Put {
        namespace: b"app",
        key,
        value,
    }
}

fn delete(key: &[u8]) -> Request<'_> {
    let namespace = b"app";
    Request::Delete { namespace, key }
}

fn scan<'a>(start: Bound<&'a [u8]>, end: Bound<&'a [u8]>, limit: u32) -> Request<'a> {
    Request::Scan {
        namespace: b"app",
        start,
        end,
        limit,
    }
}

fn error<'a>(code: ErrorCode) -> Response<'a> {
    Response::Error(code)
}

#[test]
fn every_operation_works_and_the_data_stays() {
    let mut server = start(Settings::default());
    assert!(server.address.ip().is_loopback());
    let mut client = server.connect();
    client.ask(get(b"a"), Response::NotFound);
    client.ask(put(b"a", b"one"), Response::Done);
    client.ask(put(b"b", b""), Response::Done);
    client.ask(put(b"c", b"three"), Response::Done);
    client.ask(get(b"a"), Response::Value(b"one"));
    client.ask(get(b"b"), Response::Value(b""));
    client.ask(delete(b"c"), Response::Done);
    client.ask(delete(b"c"), Response::Done);
    client.ask(get(b"c"), Response::NotFound);
    let all = Response::Items {
        items: vec![(b"a", b"one"), (b"b", b"")],
        more: false,
    };
    client.ask(scan(Bound::Unbounded, Bound::Unbounded, 10), all);
    let first = Response::Items {
        items: vec![(b"a", b"one")],
        more: true,
    };
    client.ask(scan(Bound::Unbounded, Bound::Unbounded, 1), first);
    let after = Response::Items {
        items: vec![(b"b", b"")],
        more: false,
    };
    client.ask(scan(Bound::Excluded(b"a"), Bound::Unbounded, 1), after);

    server.stop().close().unwrap();
    let db = Db::open(&server.dir, Options::default()).unwrap();
    let app = db.namespace(b"app").unwrap().unwrap();
    assert_eq!(app.get(b"a").unwrap().as_deref(), Some(&b"one"[..]));
    assert_eq!(app.get(b"c").unwrap(), None);
}

#[test]
fn the_largest_value_and_scan_answer_go_through() {
    let server = start(Settings::default());
    let mut client = server.connect();
    let value = vec![7; MAX_VALUE];
    for key in [b"a", b"b", b"c"] {
        client.ask(put(key, &value), Response::Done);
    }
    client.ask(get(b"b"), Response::Value(&value));
    // Only one fits in a frame. The client goes on from it.
    let mut from = Bound::Unbounded;
    for key in [b"a", b"b", b"c"] {
        let items = vec![(&key[..], &value[..])];
        let more = key != b"c";
        client.ask(
            scan(from, Bound::Unbounded, 10),
            Response::Items { items, more },
        );
        from = Bound::Excluded(key);
    }
}

#[test]
fn a_refused_request_does_not_end_the_connection() {
    let server = start(Settings::default());
    let mut client = server.connect();
    let (namespace, key, value) = (b"other", b"a", b"x");
    let (start, end, limit) = (Bound::Unbounded, Bound::Unbounded, 1);
    for request in [
        Request::Get { namespace, key },
        Request::Put {
            namespace,
            key,
            value,
        },
        Request::Delete { namespace, key },
        Request::Scan {
            namespace,
            start,
            end,
            limit,
        },
    ] {
        client.ask(request, error(ErrorCode::NoAccess));
    }
    // There are no users yet, so no login is right.
    let (user, password) = ("root", "root");
    client.ask(
        Request::Login { user, password },
        error(ErrorCode::LoginFailed),
    );
    // A kind that does not exist, and an empty key.
    let mut frame = vec![10, 0, 0, 0, VERSION, 99, 5, 0, 0, 0, 0, 0, 0, 0];
    client.0.write_all(&frame).unwrap();
    client.expect(5, error(ErrorCode::UnknownRequest));
    frame[5] = 2;
    frame[0] = 16;
    frame.extend(b"\x03app\0\0");
    client.0.write_all(&frame).unwrap();
    client.expect(5, error(ErrorCode::InvalidKey));
    client.ask(get(b"a"), Response::NotFound);
}

/// The client must still receive the reason, even with a lot of its data not read.
#[test]
fn bytes_that_make_no_sense_get_an_answer_and_end_the_connection() {
    let server = start(Settings::default());
    let huge = u32::MAX.to_le_bytes();
    let too_large = (MAX_FRAME as u32 - LEN as u32 + 1).to_le_bytes();
    let cases: [(&[u8], ErrorCode); 5] = [
        (
            b"GET / HTTP/1.1\r\nHost: localhost\r\n\r\n",
            ErrorCode::FrameTooLarge,
        ),
        (&huge, ErrorCode::FrameTooLarge),
        (&too_large, ErrorCode::FrameTooLarge),
        (&[0; 4], ErrorCode::Malformed),
        (&[1, 0, 0, 0, VERSION + 1], ErrorCode::UnsupportedVersion),
    ];
    for (bytes, code) in cases {
        for rest in [0, 100 << 10] {
            let mut client = server.connect();
            client
                .0
                .write_all(&[bytes, &vec![b'x'; rest]].concat())
                .unwrap();
            // If the server closed too early, the answer would be lost by now.
            thread::sleep(Duration::from_millis(100));
            client.expect(0, error(code));
            client.expect_end();
        }
    }
    server.connect().ask(get(b"a"), Response::NotFound);
}

#[test]
fn many_requests_at_once_get_one_answer_each() {
    let server = start(Settings::default());
    let clients: Vec<_> = (0..8)
        .map(|n: u64| {
            let mut client = server.connect();
            thread::spawn(move || {
                // More than the server accepts at once, so it has to make us wait.
                let ids = 1..=200;
                let key = move |id: u64| [n.to_le_bytes(), id.to_le_bytes()].concat();
                let mut writer = Client(client.0.try_clone().unwrap());
                let sending = thread::spawn(move || {
                    for id in ids {
                        writer.send(id, put(&key(id), &id.to_le_bytes()));
                    }
                });
                let mut answered = HashSet::new();
                for _ in 0..200 {
                    let frame = client.frame();
                    let (id, response) = Response::decode(&frame).unwrap();
                    assert_eq!(response, Response::Done);
                    assert!(answered.insert(id));
                }
                sending.join().unwrap();
                for id in 1..=200 {
                    client.send(id, get(&key(id)));
                    client.expect(id, Response::Value(&id.to_le_bytes()));
                }
            })
        })
        .collect();
    for client in clients {
        client.join().unwrap();
    }
}

#[test]
fn without_free_space_writes_are_refused_and_reads_work() {
    let mut options = Options::default();
    options.reserve = 1 << 60;
    let server = start_with(Settings::default(), options);
    let mut client = server.connect();
    client.ask(put(b"a", b"x"), error(ErrorCode::DiskFull));
    client.ask(delete(b"a"), error(ErrorCode::DiskFull));
    client.ask(get(b"a"), Response::NotFound);
}

#[test]
fn a_repeated_identifier_ends_the_connection() {
    let server = start(Settings::default());
    let mut client = server.connect();
    // In a single piece, so that the second arrives while the first still waits for
    // the disk.
    let mut out = Vec::new();
    for value in [b"1", b"2"] {
        put(b"a", value).encode(9, &mut out).unwrap();
    }
    client.0.write_all(&out).unwrap();
    let (mut done, mut refused) = (0, 0);
    for _ in 0..2 {
        match Response::decode(&client.frame()).unwrap() {
            (9, Response::Done) => done += 1,
            (0, Response::Error(ErrorCode::Malformed)) => refused += 1,
            other => panic!("{other:?}"),
        }
    }
    assert_eq!((done, refused), (1, 1));
    client.expect_end();
    // Once answered, it can be used again.
    let mut client = server.connect();
    client.ask(get(b"a"), Response::Value(b"1"));
    client.ask(get(b"a"), Response::Value(b"1"));
}

#[test]
fn a_client_that_sends_and_stops_writing_still_gets_its_answers() {
    let server = start(Settings::default());
    let mut client = server.connect();
    for id in 1..=20 {
        client.send(id, put(&id.to_le_bytes(), b"x"));
    }
    client.0.shutdown(Shutdown::Write).unwrap();
    let ids: HashSet<_> = (0..20)
        .map(|_| Response::decode(&client.frame()).unwrap().0)
        .collect();
    assert_eq!(ids, (1..=20).collect());
    client.expect_end();
}

#[test]
fn connections_above_the_limits_are_closed() {
    for by_ip in [false, true] {
        let mut settings = Settings::default();
        match by_ip {
            true => settings.connections_per_ip = 2,
            false => settings.connections = 2,
        }
        let server = start(settings);
        let mut first = server.connect();
        let mut second = server.connect();
        first.ask(get(b"a"), Response::NotFound);
        second.ask(get(b"a"), Response::NotFound);
        server.connect().expect_end();
        first.ask(get(b"a"), Response::NotFound);
        // One that leaves makes room for another.
        drop(second);
        let start = Instant::now();
        loop {
            let mut client = server.connect();
            let mut out = Vec::new();
            get(b"a").encode(1, &mut out).unwrap();
            // It fails if the server closed it.
            if client.0.write_all(&out).is_ok() && client.0.read(&mut [0]).is_ok_and(|n| n > 0) {
                break;
            }
            assert!(start.elapsed() < PATIENCE);
            thread::sleep(Duration::from_millis(10));
        }
    }
}

/// A program can use any of them, so they cannot be a way around the limit.
#[test]
fn all_addresses_of_this_computer_count_as_one() {
    let mut settings = Settings::default();
    settings.connections_per_ip = 1;
    let server = start(settings);
    let mut first = server.connect();
    first.ask(get(b"a"), Response::NotFound);
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let from_another = runtime.block_on(async {
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        // macOS only has the first one.
        socket.bind(([127, 0, 0, 2], 0).into()).ok()?;
        let stream = socket.connect(server.address).await.unwrap();
        Some(stream.into_std().unwrap())
    });
    if let Some(stream) = from_another {
        stream.set_nonblocking(false).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        Client(stream).expect_end();
    }
    first.ask(get(b"a"), Response::NotFound);
}

#[test]
fn slow_and_idle_clients_are_closed() {
    let short = Duration::from_millis(300);
    let long = PATIENCE * 10;
    let mut frame = Vec::new();
    get(b"a").encode(1, &mut frame).unwrap();

    let mut settings = Settings::default();
    (settings.idle, settings.frame_deadline) = (short, long);
    let server = start(settings);
    let begin = Instant::now();
    server.connect().expect_end();
    assert!(begin.elapsed() >= short);

    (settings.idle, settings.frame_deadline) = (long, short);
    let server = start(settings);
    for cut in [1, LEN, LEN + 1, frame.len() - 1] {
        let begin = Instant::now();
        let mut client = server.connect();
        client.0.write_all(&frame[..cut]).unwrap();
        client.expect_end();
        assert!(begin.elapsed() >= short);
    }
    // One byte at a time does not renew the deadline.
    let mut client = server.connect();
    let begin = Instant::now();
    client.0.write_all(&[100, 0, 0, 0]).unwrap();
    while client.0.write_all(&[VERSION]).is_ok() {
        assert!(begin.elapsed() < PATIENCE);
        thread::sleep(Duration::from_millis(50));
    }
}

/// It asks for a lot and reads nothing.
#[test]
fn a_client_that_does_not_read_is_closed_and_delays_nobody() {
    let mut settings = Settings::default();
    settings.answer_deadline = Duration::from_millis(500);
    let server = start(settings);
    let mut other = server.connect();
    other.ask(put(b"a", &vec![7; MAX_VALUE]), Response::Done);

    let mut client = server.connect();
    let mut request = Vec::new();
    get(b"a").encode(1, &mut request).unwrap();
    let begin = Instant::now();
    let mut id = 0_u64;
    loop {
        id += 1;
        request[LEN + 2..LEN + 10].copy_from_slice(&id.to_le_bytes());
        if let Err(e) = client.0.write_all(&request) {
            // Closed by the server, and not just stuck.
            assert!(is_closed(&e), "{e}");
            break;
        }
        if id.is_multiple_of(100) {
            other.ask(delete(b"b"), Response::Done);
        }
        assert!(begin.elapsed() < PATIENCE);
    }
    other.ask(delete(b"b"), Response::Done);
}

#[test]
fn without_memory_requests_are_refused_as_busy() {
    let mut settings = Settings::default();
    settings.memory = 2 * MAX_FRAME;
    settings.requests_per_connection = 500;
    let server = start(settings);
    let mut client = server.connect();
    client.ask(put(b"a", &vec![7; MAX_VALUE]), Response::Done);
    let mut out = Vec::new();
    for id in 1..=400 {
        get(b"a").encode(id, &mut out).unwrap();
    }
    client.0.write_all(&out).unwrap();
    // Time for the answers to fill what the system holds.
    thread::sleep(Duration::from_millis(500));
    let (mut values, mut busy) = (0, 0);
    for _ in 1..=400 {
        match Response::decode(&client.frame()).unwrap().1 {
            Response::Value(value) => {
                assert_eq!(value.len(), MAX_VALUE);
                values += 1;
            }
            Response::Error(ErrorCode::Busy) => busy += 1,
            other => panic!("{other:?}"),
        }
    }
    assert!(values > 0 && busy > 0, "{values} {busy}");
    // Everything was given back, or this scan would not fit.
    for _ in 0..10 {
        client.send(1, scan(Bound::Unbounded, Bound::Unbounded, 1));
        let frame = client.frame();
        assert!(matches!(
            Response::decode(&frame),
            Ok((1, Response::Items { .. }))
        ));
    }
}

#[test]
fn a_full_queue_refuses_requests_as_busy() {
    let mut settings = Settings::default();
    (settings.threads, settings.queue) = (1, 1);
    settings.requests_per_connection = 200;
    let server = start(settings);
    let mut client = server.connect();
    let mut out = Vec::new();
    for id in 1..=200_u64 {
        put(&id.to_le_bytes(), b"x").encode(id, &mut out).unwrap();
    }
    client.0.write_all(&out).unwrap();
    let (mut done, mut busy) = (Vec::new(), Vec::new());
    for _ in 1..=200 {
        match Response::decode(&client.frame()).unwrap() {
            (id, Response::Done) => done.push(id),
            (id, Response::Error(ErrorCode::Busy)) => busy.push(id),
            other => panic!("{other:?}"),
        }
    }
    assert!(!done.is_empty() && !busy.is_empty());
    // The ones refused had no effect.
    for id in done {
        client.ask(get(&id.to_le_bytes()), Response::Value(b"x"));
    }
    for id in busy {
        client.ask(get(&id.to_le_bytes()), Response::NotFound);
    }
}

#[test]
fn stopping_answers_what_was_received_and_closes_the_rest() {
    let mut server = start(Settings::default());
    let mut idle = server.connect();
    idle.ask(get(b"a"), Response::NotFound);
    let mut client = server.connect();
    for id in 1..=20 {
        client.send(id, put(&id.to_le_bytes(), b"x"));
    }
    // With the first answer, the server certainly has some of the others.
    let mut answered = vec![Response::decode(&client.frame()).unwrap().0];
    let begin = Instant::now();
    let reading = thread::spawn(move || {
        let mut field = [0; LEN];
        while client.0.read_exact(&mut field).is_ok() {
            let mut frame = vec![0; frame_len(field, MAX_FRAME).unwrap()];
            client.0.read_exact(&mut frame).unwrap();
            let (id, response) = Response::decode(&frame).unwrap();
            assert_eq!(response, Response::Done);
            answered.push(id);
        }
        answered
    });
    let db = server.stop();
    assert!(begin.elapsed() < Settings::default().stop_deadline);
    idle.expect_end();
    let answered = reading.join().unwrap();
    let app = db.namespace(b"app").unwrap().unwrap();
    for id in answered {
        assert!(app.get(&id.to_le_bytes()).unwrap().is_some());
    }
    assert!(TcpStream::connect(server.address).is_err());
    drop(db);
}

#[test]
fn no_limit_can_be_turned_off() {
    type Change = fn(&mut Settings);
    let changes: [Change; 12] = [
        |s| s.connections = 0,
        |s| s.connections_per_ip = 0,
        |s| s.requests_per_connection = 0,
        |s| s.threads = 0,
        |s| s.queue = 0,
        |s| s.requests_per_user = 0,
        |s| s.memory = MAX_FRAME,
        |s| s.memory = usize::MAX,
        |s| s.frame_deadline = Duration::ZERO,
        |s| s.answer_deadline = Duration::ZERO,
        |s| s.idle = Duration::ZERO,
        |s| s.stop_deadline = Duration::ZERO,
    ];
    assert_eq!(Settings::default().check(), Ok(()));
    for change in changes {
        let mut settings = Settings::default();
        change(&mut settings);
        assert!(settings.check().is_err(), "{settings:?}");
    }
}

/// Without login nobody knows whose a request is, so there is no part of each user.
#[test]
fn without_login_the_limit_of_each_user_does_not_apply() {
    let mut settings = Settings::default();
    settings.requests_per_user = 1;
    let server = start(settings);
    let mut client = server.connect();
    for id in 1..=300_u64 {
        client.send(id, put(b"k", b"v"));
    }
    for _ in 1..=300 {
        let frame = client.frame();
        let (_, response) = Response::decode(&frame).unwrap();
        assert_eq!(response, Response::Done);
    }
}

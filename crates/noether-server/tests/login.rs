//! Users, logins and what happens before them, over real connections.

use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::process::{self, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};
use std::{env, fs};

use noether_server::protocol::{
    ErrorCode, LEN, MAX_FRAME, MAX_FRAME_BEFORE_LOGIN, MAX_PASSWORD, MAX_USER, Request, Response,
    VERSION, frame_len,
};
use noether_server::{Server, Settings, UserError, create_first_user};
use noether_storage::{Db, Options};
use tokio::sync::oneshot;

const PATIENCE: Duration = Duration::from_secs(20);
const USER: &str = "ana";
const PASSWORD: &str = "correct horse battery";
const WRONG: &str = "wrong horse battery";
/// Where the server keeps the users.
const INTERNAL: &[u8] = b"\0users";

/// A directory that is removed at the end.
struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        Folder(env::temp_dir().join(format!("noether-login-{}-{n}", process::id())))
    }

    fn open(&self) -> Db {
        Db::open(&self.0, Options::default()).unwrap()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Running {
    address: SocketAddr,
    stop: Option<oneshot::Sender<()>>,
    thread: Option<JoinHandle<Db>>,
    _folder: Folder,
}

/// A server with the namespace `app` and one user.
fn start(settings: Settings) -> Running {
    start_with(settings, true)
}

fn start_with(settings: Settings, login: bool) -> Running {
    let folder = Folder::new();
    let db = folder.open();
    db.create_namespace(b"app").unwrap();
    create_first_user(&db, USER, PASSWORD).unwrap();
    let (stop, stopped) = oneshot::channel();
    let (ready, address) = std::sync::mpsc::channel();
    let thread = thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let server = match login {
                true => Server::bind(db, 0, settings).await,
                false => Server::bind_without_login(db, 0, settings).await,
            };
            let server = server.unwrap();
            ready.send(server.local_addr().unwrap()).unwrap();
            server.run(async { drop(stopped.await) }).await
        })
    });
    Running {
        address: address.recv().unwrap(),
        stop: Some(stop),
        thread: Some(thread),
        _folder: folder,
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
}

impl Drop for Running {
    fn drop(&mut self) {
        drop(self.stop.take());
        let ended = self.thread.take().unwrap().join();
        if !thread::panicking() {
            ended.unwrap().close().unwrap();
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

    fn frame(&mut self) -> Vec<u8> {
        let mut field = [0; LEN];
        self.0.read_exact(&mut field).unwrap();
        let mut frame = vec![0; frame_len(field, MAX_FRAME).unwrap()];
        self.0.read_exact(&mut frame).unwrap();
        frame
    }

    fn expect(&mut self, id: u64, response: Response<'_>) {
        assert_eq!(Response::decode(&self.frame()), Ok((id, response)));
    }

    fn ask(&mut self, request: Request<'_>, response: Response<'_>) {
        self.send(1, request);
        self.expect(1, response);
    }

    fn log_in(&mut self) {
        self.ask(login(USER, PASSWORD), Response::Done);
    }

    fn expect_end(&mut self) {
        use ErrorKind::{BrokenPipe, ConnectionAborted, ConnectionReset};
        match self.0.read(&mut [0]) {
            Ok(n) => assert_eq!(n, 0),
            Err(e) => assert!(
                matches!(e.kind(), BrokenPipe | ConnectionAborted | ConnectionReset),
                "{e}"
            ),
        }
    }
}

fn login<'a>(user: &'a str, password: &'a str) -> Request<'a> {
    Request::Login { user, password }
}

fn error<'a>(code: ErrorCode) -> Response<'a> {
    Response::Error(code)
}

/// One request of each kind.
fn requests(namespace: &[u8]) -> [Request<'_>; 4] {
    let (key, value) = (b"ana", b"x");
    [
        Request::Get { namespace, key },
        Request::Put {
            namespace,
            key,
            value,
        },
        Request::Delete { namespace, key },
        Request::Scan {
            namespace,
            start: Bound::Unbounded,
            end: Bound::Unbounded,
            limit: 10,
        },
    ]
}

fn get() -> Request<'static> {
    requests(b"app")[0]
}

#[test]
fn only_the_right_user_and_password_are_accepted() {
    let server = start(Settings::default());
    let mut client = server.connect();
    // A user that does not exist gets the same answer as a wrong password.
    for (user, password) in [(USER, WRONG), ("bia", PASSWORD), ("Ana", PASSWORD)] {
        client.ask(login(user, password), error(ErrorCode::LoginFailed));
        client.ask(get(), error(ErrorCode::LoginRequired));
    }
    client.log_in();
    client.ask(get(), Response::NotFound);
    // Only one login in each connection, even with the right password.
    client.ask(login(USER, PASSWORD), error(ErrorCode::LoginFailed));
    client.ask(get(), Response::NotFound);
    // The others still have to log in.
    server.connect().ask(get(), error(ErrorCode::LoginRequired));
}

#[test]
fn nothing_works_before_the_login() {
    let server = start(Settings::default());
    let mut client = server.connect();
    for namespace in [&b"app"[..], b"other", INTERNAL] {
        for request in requests(namespace) {
            client.ask(request, error(ErrorCode::LoginRequired));
        }
    }
    // Not even what is wrong with the request: an unknown kind, and an empty key.
    client
        .0
        .write_all(&[10, 0, 0, 0, VERSION, 99, 5, 0, 0, 0, 0, 0, 0, 0])
        .unwrap();
    client.expect(5, error(ErrorCode::LoginRequired));
    client
        .0
        .write_all(b"\x10\0\0\0\x01\x02\x05\0\0\0\0\0\0\0\x03app\0\0")
        .unwrap();
    client.expect(5, error(ErrorCode::LoginRequired));
    client.log_in();
    // The writes had no effect.
    client.ask(get(), Response::NotFound);
}

#[test]
fn frames_are_small_until_the_login() {
    let server = start(Settings::default());
    let value = vec![7; MAX_FRAME_BEFORE_LOGIN];
    let put = Request::Put {
        namespace: b"app",
        key: b"a",
        value: &value,
    };
    let mut client = server.connect();
    client.send(1, put);
    client.expect(0, error(ErrorCode::FrameTooLarge));
    client.expect_end();

    // Refused by its length alone, before the rest arrives.
    let mut client = server.connect();
    let len = (MAX_FRAME_BEFORE_LOGIN - LEN + 1) as u32;
    client.0.write_all(&len.to_le_bytes()).unwrap();
    client.expect(0, error(ErrorCode::FrameTooLarge));
    client.expect_end();

    // The largest one is accepted.
    let mut client = server.connect();
    let mut frame = Vec::new();
    let value = &value[..MAX_FRAME_BEFORE_LOGIN - LEN - 10 - 4 - 3 - 4];
    let largest = Request::Put {
        namespace: b"app",
        key: b"a",
        value,
    };
    largest.encode(1, &mut frame).unwrap();
    assert_eq!(frame.len(), MAX_FRAME_BEFORE_LOGIN);
    client.0.write_all(&frame).unwrap();
    client.expect(1, error(ErrorCode::LoginRequired));
    client.log_in();
    client.ask(put, Response::Done);
}

#[test]
fn bytes_that_make_no_sense_end_the_connection() {
    let server = start(Settings::default());
    for (bytes, code) in [
        (&[0; 4][..], ErrorCode::Malformed),
        (&[1, 0, 0, 0, VERSION + 1], ErrorCode::UnsupportedVersion),
        (b"GET / HTTP/1.1\r\n\r\n", ErrorCode::FrameTooLarge),
    ] {
        let mut client = server.connect();
        client.0.write_all(bytes).unwrap();
        client.expect(0, error(code));
        client.expect_end();
    }
}

#[test]
fn after_five_failures_attempts_wait() {
    let server = start(Settings::default());
    // Names that do not exist wait too, or the wait would tell which ones do.
    for user in [USER, "bia"] {
        // Changing connection does not help.
        for _ in 0..5 {
            let mut client = server.connect();
            client.ask(login(user, WRONG), error(ErrorCode::LoginFailed));
        }
        let begin = Instant::now();
        let mut client = server.connect();
        client.ask(login(user, WRONG), error(ErrorCode::LoginFailed));
        assert!(begin.elapsed() >= Duration::from_millis(900));
    }
    // It is a wait and not a lock: the right password still works, and ends it.
    let begin = Instant::now();
    server.connect().log_in();
    assert!(begin.elapsed() >= Duration::from_millis(500));
    let mut client = server.connect();
    client.ask(login(USER, WRONG), error(ErrorCode::LoginFailed));
    client.log_in();
}

#[test]
fn logins_above_the_queue_are_refused_as_busy() {
    let mut settings = Settings::default();
    (settings.logins, settings.login_queue) = (1, 1);
    let server = start(settings);
    let mut clients: Vec<_> = (0..20).map(|_| server.connect()).collect();
    for client in &mut clients {
        client.send(1, login(USER, PASSWORD));
    }
    let (mut done, mut busy) = (0, 0);
    for client in &mut clients {
        match Response::decode(&client.frame()).unwrap() {
            (1, Response::Done) => done += 1,
            (1, Response::Error(ErrorCode::Busy)) => busy += 1,
            other => panic!("{other:?}"),
        }
    }
    assert!(done > 0 && busy > 0, "{done} {busy}");
    server.connect().log_in();
}

#[test]
fn many_right_logins_at_once_all_work() {
    let server = start(Settings::default());
    let mut clients: Vec<_> = (0..40).map(|_| server.connect()).collect();
    for client in &mut clients {
        client.send(1, login(USER, PASSWORD));
    }
    for client in &mut clients {
        client.expect(1, Response::Done);
        client.ask(get(), Response::NotFound);
    }
}

#[test]
fn a_client_that_does_not_log_in_is_closed() {
    let mut settings = Settings::default();
    settings.login_deadline = Duration::from_millis(500);
    let server = start(settings);
    let begin = Instant::now();
    server.connect().expect_end();
    assert!(begin.elapsed() >= settings.login_deadline);

    // Other requests, or part of a login, do not give it more time.
    let mut request = Vec::new();
    get().encode(1, &mut request).unwrap();
    let mut part = Vec::new();
    login(USER, PASSWORD).encode(1, &mut part).unwrap();
    for bytes in [&request[..], &part[..1]] {
        let mut client = server.connect();
        let begin = Instant::now();
        let mut sent = 0;
        while client.0.write_all(bytes).is_ok() {
            sent += 1;
            assert!(begin.elapsed() < PATIENCE);
            thread::sleep(Duration::from_millis(50));
            if bytes.len() == 1 && sent == 3 {
                client.expect_end();
                break;
            }
        }
        assert!(begin.elapsed() >= settings.login_deadline);
    }

    // After the login, that deadline is gone.
    let mut client = server.connect();
    client.log_in();
    thread::sleep(settings.login_deadline * 2);
    client.ask(get(), Response::NotFound);
}

#[test]
fn requests_never_reach_the_users() {
    for login in [true, false] {
        let server = start_with(Settings::default(), login);
        let mut client = server.connect();
        if login {
            client.log_in();
        }
        // The same answer as for a namespace that does not exist.
        for namespace in [INTERNAL, b"\0", b"\0other", b"other"] {
            for request in requests(namespace) {
                client.ask(request, error(ErrorCode::NoAccess));
            }
        }
        if login {
            server.connect().log_in();
        }
    }
}

#[test]
fn only_the_first_user_can_be_created() {
    let folder = Folder::new();
    let db = folder.open();
    let long = "x".repeat(MAX_USER + 1);
    for user in ["", "a\nb", &long] {
        let refused = create_first_user(&db, user, PASSWORD);
        assert!(matches!(refused, Err(UserError::InvalidName)));
    }
    for password in ["", &"x".repeat(MAX_PASSWORD + 1)] {
        let refused = create_first_user(&db, USER, password);
        assert!(matches!(refused, Err(UserError::InvalidPassword)));
    }
    create_first_user(&db, USER, PASSWORD).unwrap();
    for user in [USER, "bia"] {
        let refused = create_first_user(&db, user, WRONG);
        assert!(matches!(refused, Err(UserError::AlreadyExists)));
    }
    db.close().unwrap();
}

#[test]
fn a_damaged_user_stops_the_start_and_is_not_shown() {
    let folder = Folder::new();
    let db = folder.open();
    create_first_user(&db, USER, PASSWORD).unwrap();
    let users = db.namespace(INTERNAL).unwrap().unwrap();
    users.put(USER.as_bytes(), b"\x01secret").unwrap();
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let bound = runtime.block_on(Server::bind(db, 0, Settings::default()));
    let e = bound.err().expect("it started");
    let shown = format!("{e} {e:?}");
    assert!(
        !shown.contains("secret") && !shown.contains(USER),
        "{shown}"
    );
}

#[test]
fn login_limits_cannot_be_turned_off() {
    type Change = fn(&mut Settings);
    let changes: [Change; 5] = [
        |s| s.logins = 0,
        |s| s.logins = usize::MAX,
        |s| s.logins_per_ip = 0,
        |s| s.login_queue = 0,
        |s| s.login_deadline = Duration::ZERO,
    ];
    for change in changes {
        let mut settings = Settings::default();
        change(&mut settings);
        assert!(settings.check().is_err(), "{settings:?}");
    }
}

fn program(args: &[&str], folder: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_noether-server"));
    command.args(args).arg("--dir").arg(folder);
    command.stdin(Stdio::null());
    command
}

/// Everything that the program wrote, which can never have the password.
fn text(output: &Output) -> String {
    let text = [&output.stdout[..], &output.stderr[..]].concat();
    let text = String::from_utf8(text).unwrap();
    assert!(!text.contains("horse"), "{text}");
    text
}

#[test]
fn the_program_needs_a_user_and_never_shows_the_password() {
    let folder = Folder::new();
    let dir = &folder.0;
    let output = program(&["--port", "0"], dir).output().unwrap();
    assert!(!output.status.success());
    assert!(text(&output).contains("create-user"));

    let files = Folder::new();
    fs::create_dir(&files.0).unwrap();
    let file = files.0.join("password");
    let create = |contents: &[u8]| {
        fs::write(&file, contents).unwrap();
        let args = ["create-user", "--user", USER, "--password-file"];
        let args = [&args[..], &[file.to_str().unwrap()]].concat();
        program(&args, dir).output().unwrap()
    };
    let too_long = "horse".repeat(MAX_PASSWORD);
    for wrong in [
        &b""[..],
        b"\n",
        b"horse\nhorse\n",
        b"\xef\xbb\xbfhorse",
        b"\xffhorse",
        too_long.as_bytes(),
    ] {
        let output = create(wrong);
        assert!(!output.status.success());
        text(&output);
    }
    // The line break at the end is not part of the password.
    let output = create(format!("{PASSWORD}\r\n").as_bytes());
    assert!(output.status.success(), "{}", text(&output));
    text(&output);
    let output = create(b"horse");
    assert!(!output.status.success());
    assert!(text(&output).contains("already a user"));

    // Nothing in the files has the password either.
    for dir in [dir.clone(), dir.join("wal")] {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            if path.is_file() {
                let bytes = fs::read(&path).unwrap();
                let mut windows = bytes.windows(PASSWORD.len());
                assert!(!windows.any(|part| part == PASSWORD.as_bytes()));
            }
        }
    }

    // It starts now, and what it writes during logins has no secret.
    let mut command = program(&["--port", "0", "--namespace", "app"], dir);
    let mut child = command
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .unwrap();
    let mut line = Vec::new();
    let mut stdout = child.stdout.take().unwrap();
    let mut byte = [0];
    while stdout.read(&mut byte).unwrap() > 0 && byte != *b"\n" {
        line.push(byte[0]);
    }
    let line = String::from_utf8(line).unwrap();
    let address = line.strip_prefix("listening on ").map(str::trim_end);
    let logins = address.map(|address| {
        let stream = TcpStream::connect(address).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        let mut client = Client(stream);
        client.send(1, login(USER, WRONG));
        let refused = client.frame();
        client.send(2, login(USER, PASSWORD));
        (refused, client.frame())
    });
    child.kill().unwrap();
    let mut output = child.wait_with_output().unwrap();
    stdout.read_to_end(&mut output.stdout).unwrap();
    let text = text(&output);
    let (refused, accepted) = logins.unwrap_or_else(|| panic!("{line} {text}"));
    let failed = error(ErrorCode::LoginFailed);
    assert_eq!(Response::decode(&refused), Ok((1, failed)));
    assert_eq!(Response::decode(&accepted), Ok((2, Response::Done)));
}

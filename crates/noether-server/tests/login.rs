//! Users, logins and what happens before them, over real connections.

use std::io::{ErrorKind, Read, Write};
use std::net::{Shutdown, SocketAddr, TcpStream};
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
use noether_storage::{Db, MAX_VALUE, Options};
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
    let mut sixth = Instant::now();
    // Names that do not exist wait too, or the wait would tell which ones do.
    for user in [USER, "bia"] {
        // Changing connection does not help. The wait starts after the last one begins.
        let mut begin = Instant::now();
        for _ in 0..5 {
            begin = Instant::now();
            let mut client = server.connect();
            client.ask(login(user, WRONG), error(ErrorCode::LoginFailed));
        }
        let mut client = server.connect();
        client.ask(login(user, WRONG), error(ErrorCode::LoginFailed));
        assert!(begin.elapsed() >= Duration::from_secs(1));
        if user == USER {
            sixth = begin + Duration::from_secs(1);
        }
    }
    // It is a wait and not a lock: the right password still works, and ends it.
    server.connect().log_in();
    assert!(sixth.elapsed() >= Duration::from_secs(2));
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

/// Writes a password file that only its owner can read, or the program refuses it.
fn write_private(file: &Path, contents: &[u8]) {
    fs::write(file, contents).unwrap();
    #[cfg(unix)]
    set_mode(file, 0o600);
}

#[cfg(unix)]
fn set_mode(file: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(file, fs::Permissions::from_mode(mode)).unwrap();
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
        write_private(&file, contents);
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

/// Reads one answer to a login: whether it was accepted, or the error.
fn outcome(client: &mut Client) -> Result<(), ErrorCode> {
    match Response::decode(&client.frame()).unwrap() {
        (1, Response::Done) => Ok(()),
        (1, Response::Error(code)) => Err(code),
        other => panic!("{other:?}"),
    }
}

/// What comes together with a login waits for its result. Only an accepted one lets
/// it through, and attempts in the same connection go one at a time.
#[test]
fn requests_sent_together_with_a_login_wait_for_it() {
    let server = start(Settings::default());
    let (key, value) = (&b"k"[..], &b"v"[..]);
    let namespace = &b"app"[..];
    let put = Request::Put {
        namespace,
        key,
        value,
    };
    let mut together = Vec::new();
    for (id, request) in [
        (1, put),
        (2, login(USER, WRONG)),
        (3, put),
        (4, login("bia", PASSWORD)),
        (5, Request::Get { namespace, key }),
        (6, login(USER, PASSWORD)),
        (7, Request::Get { namespace, key }),
    ] {
        request.encode(id, &mut together).unwrap();
    }
    let mut client = server.connect();
    client.0.write_all(&together).unwrap();
    client.expect(1, error(ErrorCode::LoginRequired));
    client.expect(2, error(ErrorCode::LoginFailed));
    client.expect(3, error(ErrorCode::LoginRequired));
    client.expect(4, error(ErrorCode::LoginFailed));
    client.expect(5, error(ErrorCode::LoginRequired));
    client.expect(6, Response::Done);
    // Neither write had an effect.
    client.expect(7, Response::NotFound);

    // The login of one connection says nothing about another, even at the same time.
    let mut others: Vec<_> = (0..10).map(|_| server.connect()).collect();
    let mut right = server.connect();
    right.send(1, login(USER, PASSWORD));
    for other in &mut others {
        other.ask(put, error(ErrorCode::LoginRequired));
    }
    right.expect(1, Response::Done);
    for other in &mut others {
        other.ask(put, error(ErrorCode::LoginRequired));
    }
}

/// Opening many connections gives no more attempts than one.
#[test]
fn many_connections_at_once_get_few_attempts() {
    let server = start(Settings::default());
    let begin = Instant::now();
    let mut clients: Vec<_> = (0..50).map(|_| server.connect()).collect();
    for client in &mut clients {
        client.send(1, login(USER, WRONG));
    }
    let results: Vec<_> = clients.iter_mut().map(outcome).collect();
    let checked = |code| results.iter().filter(|r| **r == Err(code)).count();
    let failed = checked(ErrorCode::LoginFailed);
    assert_eq!(failed + checked(ErrorCode::Busy), 50, "{results:?}");
    // Two can start before the fifth failure, and a slow machine allows more later.
    let later = begin.elapsed().as_secs() as usize;
    assert!((5..=6 + later).contains(&failed), "{failed} checked");
    // The others were not blocked by it.
    server
        .connect()
        .ask(login("bia", WRONG), error(ErrorCode::LoginFailed));
    server.connect().log_in();
}

/// Clients that leave during a login give back their places in every limit.
#[test]
fn clients_that_leave_during_a_login_free_their_places() {
    let mut settings = Settings::default();
    settings.connections_per_ip = 12;
    settings.login_queue = 12;
    let server = start(settings);
    for _ in 0..4 {
        for _ in 0..settings.connections_per_ip {
            // Closed by the server at once if there is still no place for it.
            let mut client = server.connect();
            let mut out = Vec::new();
            login(USER, PASSWORD).encode(1, &mut out).unwrap();
            let _ = client.0.write_all(&out);
        }
    }
    let begin = Instant::now();
    loop {
        let mut clients: Vec<_> = (0..12).map(|_| server.connect()).collect();
        let mut accepted = 0;
        for client in &mut clients {
            let mut out = Vec::new();
            login(USER, PASSWORD).encode(1, &mut out).unwrap();
            let sent = client.0.write_all(&out);
            let mut field = [0; LEN];
            accepted += usize::from(sent.is_ok() && client.0.read_exact(&mut field).is_ok());
        }
        if accepted == clients.len() {
            break;
        }
        drop(clients);
        assert!(begin.elapsed() < PATIENCE, "only {accepted} places");
        thread::sleep(Duration::from_millis(50));
    }
}

/// Stopping does not wait for the line of logins, and loses nothing.
#[test]
fn stopping_with_logins_in_line_is_quick() {
    let mut server = start(Settings::default());
    for _ in 0..5 {
        let mut client = server.connect();
        client.ask(login("bia", WRONG), error(ErrorCode::LoginFailed));
    }
    let mut clients: Vec<_> = (0..50).map(|_| server.connect()).collect();
    for (i, client) in clients.iter_mut().enumerate() {
        // Some of them wait because of the failures.
        client.send(1, login(if i % 2 == 0 { USER } else { "bia" }, PASSWORD));
    }
    thread::sleep(Duration::from_millis(50));
    let begin = Instant::now();
    drop(server.stop.take());
    let db = server.thread.take().unwrap().join().unwrap();
    assert!(begin.elapsed() < Duration::from_secs(5));
    for client in &mut clients {
        // An answer or the end, but never silence.
        let mut rest = Vec::new();
        if let Err(e) = client.0.read_to_end(&mut rest) {
            assert!(!matches!(
                e.kind(),
                ErrorKind::WouldBlock | ErrorKind::TimedOut
            ));
        }
    }
    let refused = create_first_user(&db, "bia", PASSWORD);
    assert!(matches!(refused, Err(UserError::AlreadyExists)));
    // `Running` would do this.
    server.thread = Some(thread::spawn(move || db));
}

/// Starts the program and returns where it listens, or what it wrote before ending.
fn run_program(args: &[&str], dir: &Path) -> Result<(process::Child, String), String> {
    let mut command = program(args, dir);
    command.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = command.spawn().unwrap();
    let mut line = Vec::new();
    let stdout = child.stdout.as_mut().unwrap();
    let mut byte = [0];
    while stdout.read(&mut byte).unwrap() > 0 && byte != *b"\n" {
        line.push(byte[0]);
    }
    let line = String::from_utf8(line).unwrap();
    match line.strip_prefix("listening on ") {
        Some(address) => Ok((child, address.trim_end().into())),
        None => Err(text(&child.wait_with_output().unwrap())),
    }
}

fn connect_to(address: &str) -> Client {
    let stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    Client(stream)
}

/// The program ends at any moment while it creates the user. Afterwards, either the
/// user works or it can be created, and nothing else.
#[test]
fn a_user_is_created_completely_or_not_at_all() {
    let files = Folder::new();
    fs::create_dir(&files.0).unwrap();
    let file = files.0.join("password");
    write_private(&file, PASSWORD.as_bytes());
    let file = file.to_str().unwrap();
    let create = ["create-user", "--user", USER, "--password-file", file];
    let (mut before, mut after) = (0, 0);
    let begin = Instant::now();
    let first = Folder::new();
    let output = program(&create, &first.0).output().unwrap();
    assert!(output.status.success(), "{}", text(&output));
    let whole = begin.elapsed();
    for step in 0..12 {
        let folder = Folder::new();
        let mut command = program(&create, &folder.0);
        command.stdout(Stdio::null()).stderr(Stdio::null());
        let mut child = command.spawn().unwrap();
        thread::sleep(whole * step / 9);
        let _ = child.kill();
        child.wait().unwrap();
        let (mut child, address) = match run_program(&["--port", "0"], &folder.0) {
            Ok(running) => {
                after += 1;
                running
            }
            Err(shown) => {
                assert!(shown.contains("there is no user yet"), "{shown}");
                before += 1;
                let output = program(&create, &folder.0).output().unwrap();
                assert!(output.status.success(), "{}", text(&output));
                run_program(&["--port", "0"], &folder.0).unwrap()
            }
        };
        let mut client = connect_to(&address);
        client.send(1, login(USER, PASSWORD));
        let answer = client.frame();
        child.kill().unwrap();
        child.wait().unwrap();
        assert_eq!(Response::decode(&answer), Ok((1, Response::Done)));
    }
    println!("{before} before, {after} after");
    assert!(before > 0 && after > 0);
}

#[test]
fn the_password_file_can_have_the_largest_password_and_must_exist() {
    let (folder, files) = (Folder::new(), Folder::new());
    fs::create_dir(&files.0).unwrap();
    let file = files.0.join("password");
    let args = ["create-user", "--user", USER, "--password-file"];
    let args = [&args[..], &[file.to_str().unwrap()]].concat();
    let output = program(&args, &folder.0).output().unwrap();
    assert!(!output.status.success());
    // The database is not even created.
    assert!(!folder.0.exists());

    let largest = "h".repeat(MAX_PASSWORD);
    write_private(&file, format!("{largest}h").as_bytes());
    assert!(!program(&args, &folder.0).output().unwrap().status.success());
    write_private(&file, format!("{largest}\r\n").as_bytes());
    let output = program(&args, &folder.0).output().unwrap();
    assert!(output.status.success(), "{}", text(&output));

    let (mut child, address) = run_program(&["--port", "0"], &folder.0).unwrap();
    // The database is in use.
    let output = program(&args, &folder.0).output().unwrap();
    let mut client = connect_to(&address);
    client.send(1, login(USER, &largest));
    let answer = client.frame();
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(text(&output).contains("another program"));
    assert_eq!(Response::decode(&answer), Ok((1, Response::Done)));
}

/// Not even one that exists and does not hold the users.
#[test]
fn no_internal_namespace_is_reachable() {
    let name = b"\0other";
    let folder = Folder::new();
    let db = folder.open();
    db.create_namespace(name)
        .unwrap()
        .put(b"ana", b"x")
        .unwrap();
    db.close().unwrap();
    let (mut child, address) = run_program(&["--port", "0", "--no-login"], &folder.0).unwrap();
    let mut client = connect_to(&address);
    let answers = requests(name).map(|request| {
        client.send(1, request);
        client.frame()
    });
    child.kill().unwrap();
    child.wait().unwrap();
    for answer in answers {
        assert_eq!(
            Response::decode(&answer),
            Ok((1, error(ErrorCode::NoAccess)))
        );
    }
}

/// The answer cannot tell which users exist, and neither can its time.
#[test]
fn a_user_that_does_not_exist_takes_as_long() {
    let server = start(Settings::default());
    let fastest = |users: [&str; 4]| {
        let times = users.map(|user| {
            let mut client = server.connect();
            let begin = Instant::now();
            client.ask(login(user, WRONG), error(ErrorCode::LoginFailed));
            begin.elapsed()
        });
        times.into_iter().min().unwrap()
    };
    let (known, unknown) = (fastest([USER; 4]), fastest(["b", "c", "d", "e"]));
    // Without a verification, it would take a small part of it.
    assert!(unknown > known / 3, "{unknown:?} and {known:?}");
}

#[test]
fn a_wrong_password_gives_time_for_another() {
    let mut settings = Settings::default();
    settings.login_deadline = Duration::from_secs(5);
    let server = start(settings);
    let mut client = server.connect();
    for _ in 0..2 {
        thread::sleep(Duration::from_secs(3));
        client.ask(login(USER, WRONG), error(ErrorCode::LoginFailed));
    }
}

/// The time that the server took does not count, also when it did not check the
/// password: whoever hears that it is busy can try again.
#[test]
fn a_busy_answer_after_a_wait_leaves_time_to_try_again() {
    let mut settings = Settings::default();
    // Shorter than the wait after seven failures, but enough for a slow machine.
    settings.login_deadline = Duration::from_secs(3);
    let server = start(settings);
    for _ in 0..7 {
        let mut client = server.connect();
        client.ask(login(USER, WRONG), error(ErrorCode::LoginFailed));
    }
    let mut clients: Vec<_> = (0..4).map(|_| server.connect()).collect();
    for client in &mut clients {
        client.send(1, login(USER, WRONG));
    }
    let mut busy = 0;
    for client in &mut clients {
        if outcome(client) == Err(ErrorCode::Busy) {
            busy += 1;
            client.ask(get(), error(ErrorCode::LoginRequired));
        }
    }
    assert!(busy > 0);
}

/// Leaving gives back the place of the connection at once, but not another attempt.
#[test]
fn leaving_during_the_wait_frees_the_place_but_keeps_the_wait() {
    let mut settings = Settings::default();
    settings.connections_per_ip = 4;
    let server = start(settings);
    let mut client = server.connect();
    let mut last = Instant::now();
    for _ in 0..8 {
        last = Instant::now();
        client.ask(login(USER, WRONG), error(ErrorCode::LoginFailed));
    }
    let wait = Duration::from_secs(8);
    // Together with the first one, they take every place.
    let mut leaving: Vec<_> = (0..3).map(|_| server.connect()).collect();
    for other in &mut leaving {
        other.ask(get(), error(ErrorCode::LoginRequired));
        other.send(1, login(USER, WRONG));
    }
    server.connect().expect_end();
    client.send(1, login(USER, WRONG));
    drop(leaving);

    let mut request = Vec::new();
    get().encode(1, &mut request).unwrap();
    let mut back = loop {
        let mut back = server.connect();
        // It fails if there was no place yet.
        if back.0.write_all(&request).is_ok() && back.0.read_exact(&mut [0; LEN]).is_ok() {
            break back;
        }
        assert!(last.elapsed() < PATIENCE);
        thread::sleep(Duration::from_millis(20));
    };
    // Long before the end of the wait, which would free the places anyway.
    assert!(last.elapsed() < wait, "{:?}", last.elapsed());

    // What is left of the answer read above.
    back.0.read_exact(&mut [0; 11]).unwrap();
    back.send(1, login(USER, WRONG));
    let results = [outcome(&mut back), outcome(&mut client)];
    assert!(last.elapsed() >= wait);
    // Only one of them was checked.
    let failed = results
        .iter()
        .filter(|r| **r == Err(ErrorCode::LoginFailed));
    assert_eq!(failed.count(), 1, "{results:?}");
}

#[cfg(unix)]
#[test]
fn a_password_file_that_others_can_read_is_refused() {
    let (folder, files) = (Folder::new(), Folder::new());
    fs::create_dir(&files.0).unwrap();
    let file = files.0.join("password");
    write_private(&file, PASSWORD.as_bytes());
    let args = ["create-user", "--user", USER, "--password-file"];
    let args = [&args[..], &[file.to_str().unwrap()]].concat();
    for mode in [0o640, 0o604, 0o644] {
        set_mode(&file, mode);
        let output = program(&args, &folder.0).output().unwrap();
        assert!(!output.status.success(), "{mode:o}");
        assert!(text(&output).contains("chmod 600"), "{mode:o}");
        // The database is not even created.
        assert!(!folder.0.exists());
    }
    for mode in [0o600, 0o400] {
        let folder = Folder::new();
        set_mode(&file, mode);
        let output = program(&args, &folder.0).output().unwrap();
        assert!(output.status.success(), "{mode:o}: {}", text(&output));
    }
}

/// The login and what comes after it are cut in two at each byte.
#[test]
fn frames_can_be_cut_anywhere() {
    let server = start(Settings::default());
    let (namespace, key) = (&b"app"[..], &b"k"[..]);
    let mut together = Vec::new();
    for (id, request) in [
        (1, login(USER, PASSWORD)),
        (2, get()),
        (3, Request::Delete { namespace, key }),
        (4, login(USER, PASSWORD)),
        (5, get()),
    ] {
        request.encode(id, &mut together).unwrap();
    }
    for cut in 1..=together.len() {
        let mut client = server.connect();
        client.0.write_all(&together[..cut]).unwrap();
        thread::sleep(Duration::from_millis(3));
        client.0.write_all(&together[cut..]).unwrap();
        // More frames are on their way, so this does not look like leaving.
        client.0.shutdown(Shutdown::Write).unwrap();
        let mut answers: Vec<_> = (0..5).map(|_| client.frame()).collect();
        assert_eq!(Response::decode(&answers[0]), Ok((1, Response::Done)));
        answers.sort_by_key(|frame| Response::decode(frame).unwrap().0);
        for (frame, (id, response)) in answers[1..].iter().zip([
            (2, Response::NotFound),
            (3, Response::Done),
            (4, error(ErrorCode::LoginFailed)),
            (5, Response::NotFound),
        ]) {
            assert_eq!(Response::decode(frame), Ok((id, response)), "cut at {cut}");
        }
        client.expect_end();
    }
}

/// Small and largest frames, together with the login, in pieces of any size.
#[test]
fn every_byte_after_the_login_arrives_once() {
    let server = start(Settings::default());
    let value = |n: usize| -> Vec<u8> {
        let len = [MAX_VALUE, 0, 1, 5000, 8191, MAX_VALUE][n % 6];
        (0..len).map(|i| ((i * 7 + n) % 251) as u8).collect()
    };
    for size in [1460, 8191, 8192, 8193, 100_000, usize::MAX] {
        let mut together = Vec::new();
        login(USER, PASSWORD).encode(100, &mut together).unwrap();
        for n in 0..20 {
            let (key, value) = ([n as u8], value(n));
            let put = Request::Put {
                namespace: b"app",
                key: &key,
                value: &value,
            };
            put.encode(n as u64 + 1, &mut together).unwrap();
        }
        let mut client = server.connect();
        for piece in together.chunks(size) {
            client.0.write_all(piece).unwrap();
        }
        client.expect(100, Response::Done);
        for _ in 0..20 {
            let frame = client.frame();
            let (id, response) = Response::decode(&frame).unwrap();
            assert_eq!(response, Response::Done, "request {id}");
        }
        for n in 0..20 {
            let key = [n as u8];
            let namespace = b"app";
            client.ask(
                Request::Get {
                    namespace,
                    key: &key,
                },
                Response::Value(&value(n)),
            );
            let key = &key;
            client.ask(Request::Delete { namespace, key }, Response::Done);
        }
    }
}

/// Only the time of the server is given back: hearing that it is busy does not start
/// the deadline again.
#[test]
fn a_busy_answer_does_not_start_the_deadline_again() {
    let mut settings = Settings::default();
    settings.login_deadline = Duration::from_secs(5);
    let server = start(settings);
    for _ in 0..5 {
        let mut client = server.connect();
        client.ask(login(USER, WRONG), error(ErrorCode::LoginFailed));
    }
    let mut clients: Vec<_> = (0..4).map(|_| server.connect()).collect();
    thread::sleep(Duration::from_millis(3500));
    // The wait is already over, so it has to start again for them.
    let mut client = server.connect();
    client.ask(login(USER, WRONG), error(ErrorCode::LoginFailed));
    for client in &mut clients {
        client.send(1, login(USER, WRONG));
    }
    let mut busy = 0;
    for client in &mut clients {
        let result = outcome(client);
        let begin = Instant::now();
        if result == Err(ErrorCode::Busy) {
            busy += 1;
            client.expect_end();
            // Much less than the whole deadline.
            assert!(begin.elapsed() < Duration::from_secs(4));
        }
    }
    assert!(busy > 0);
}

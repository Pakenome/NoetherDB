//! A server with users, and clients that use it.

// Not every test file uses everything.
#![allow(dead_code)]

use std::fs;
use std::io::{ErrorKind, Read, Write};
use std::net::{SocketAddr, TcpStream};
use std::ops::{Bound, Deref, DerefMut};
use std::path::{Path, PathBuf};
use std::process::{self, Command, Output, Stdio};
use std::sync::atomic::{AtomicU32, Ordering};
use std::thread::{self, JoinHandle};
use std::time::Duration;

use noether_server::protocol::{ErrorCode, LEN, MAX_FRAME, Request, Response, frame_len};
use noether_server::{Rights, Server, Settings, UserChanges, create_user, grant};
use noether_storage::{Db, Options};
use tokio::sync::oneshot;

pub const PATIENCE: Duration = Duration::from_secs(20);
pub const USER: &str = "ana";
pub const PASSWORD: &str = "correct horse battery";
pub const BOTH: Rights = Rights {
    read: true,
    write: true,
};
pub const WRONG: &str = "wrong horse battery";
/// Where the server keeps the users.
pub const INTERNAL: &[u8] = b"\0users";

/// A directory that is removed at the end.
///
/// It is inside the build directory, because nothing can remove it when the whole test
/// process is killed.
pub struct Folder(pub PathBuf);

impl Folder {
    pub fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let path = path.join(format!("server-{}-{n}", process::id()));
        // From an older process with the same number, which was killed.
        let _ = fs::remove_dir_all(&path);
        Folder(path)
    }

    pub fn open(&self) -> Db {
        Db::open(&self.0, Options::default()).unwrap()
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

pub struct Running {
    pub address: SocketAddr,
    pub stop: Option<oneshot::Sender<()>>,
    pub thread: Option<JoinHandle<Db>>,
    pub folder: Option<Folder>,
    /// Only with login.
    pub changes: Option<UserChanges>,
}

/// A server with the namespace `app` and one user, who can use it.
pub fn start(settings: Settings) -> Running {
    start_with(settings, true)
}

pub fn start_with(settings: Settings, login: bool) -> Running {
    let folder = Folder::new();
    let db = folder.open();
    db.create_namespace(b"app").unwrap();
    create_user(&db, USER, PASSWORD).unwrap();
    assert!(grant(&db, USER, b"app", BOTH).unwrap());
    serve(db, folder, settings, login)
}

/// A server for a database that is already open in this directory.
pub fn serve(db: Db, folder: Folder, settings: Settings, login: bool) -> Running {
    let (stop, stopped) = oneshot::channel();
    let (ready, started) = std::sync::mpsc::channel();
    let thread = thread::spawn(move || {
        let runtime = tokio::runtime::Runtime::new().unwrap();
        runtime.block_on(async {
            let server = match login {
                true => Server::bind(db, 0, settings).await,
                false => Server::bind_without_login(db, 0, settings).await,
            };
            let server = server.unwrap();
            let changes = server.user_changes();
            ready.send((server.local_addr().unwrap(), changes)).unwrap();
            server.run(async { drop(stopped.await) }).await
        })
    });
    let (address, changes) = started.recv().unwrap();
    Running {
        address,
        stop: Some(stop),
        thread: Some(thread),
        folder: Some(folder),
        changes,
    }
}

impl Running {
    pub fn connect(&self) -> Client {
        let stream = TcpStream::connect(self.address).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        stream.set_write_timeout(Some(PATIENCE)).unwrap();
        stream.set_nodelay(true).unwrap();
        Client(stream)
    }
}

impl Running {
    /// Stops the server, and returns its directory with the database closed.
    pub fn stop(mut self) -> Folder {
        drop(self.stop.take());
        let db = self.thread.take().unwrap().join().unwrap();
        db.close().unwrap();
        self.folder.take().unwrap()
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        if self.thread.is_none() {
            return;
        }
        drop(self.stop.take());
        let ended = self.thread.take().unwrap().join();
        if !thread::panicking() {
            ended.unwrap().close().unwrap();
        }
    }
}

pub struct Client(pub TcpStream);

impl Client {
    pub fn send(&mut self, id: u64, request: Request<'_>) {
        let mut out = Vec::new();
        request.encode(id, &mut out).unwrap();
        self.0.write_all(&out).unwrap();
    }

    pub fn frame(&mut self) -> Vec<u8> {
        let mut field = [0; LEN];
        self.0.read_exact(&mut field).unwrap();
        let mut frame = vec![0; frame_len(field, MAX_FRAME).unwrap()];
        self.0.read_exact(&mut frame).unwrap();
        frame
    }

    pub fn expect(&mut self, id: u64, response: Response<'_>) {
        assert_eq!(Response::decode(&self.frame()), Ok((id, response)));
    }

    pub fn ask(&mut self, request: Request<'_>, response: Response<'_>) {
        self.send(1, request);
        self.expect(1, response);
    }

    pub fn log_in(&mut self) {
        self.ask(login(USER, PASSWORD), Response::Done);
    }

    pub fn expect_end(&mut self) {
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

pub fn login<'a>(user: &'a str, password: &'a str) -> Request<'a> {
    Request::Login { user, password }
}

pub fn error<'a>(code: ErrorCode) -> Response<'a> {
    Response::Error(code)
}

/// One request of each kind.
pub fn requests(namespace: &[u8]) -> [Request<'_>; 4] {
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

pub fn get() -> Request<'static> {
    requests(b"app")[0]
}

pub fn program(args: &[&str], folder: &Path) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_noether-server"));
    command.args(args).arg("--dir").arg(folder);
    command.stdin(Stdio::null());
    command
}

/// Writes a password file that only its owner can read, or the program refuses it.
pub fn write_private(file: &Path, contents: &[u8]) {
    fs::write(file, contents).unwrap();
    #[cfg(unix)]
    set_mode(file, 0o600);
}

#[cfg(unix)]
pub fn set_mode(file: &Path, mode: u32) {
    use std::os::unix::fs::PermissionsExt;
    fs::set_permissions(file, fs::Permissions::from_mode(mode)).unwrap();
}

/// Everything that the program wrote, which can never have the password.
pub fn text(output: &Output) -> String {
    let text = [&output.stdout[..], &output.stderr[..]].concat();
    let text = String::from_utf8(text).unwrap();
    assert!(!text.contains("horse"), "{text}");
    text
}

/// A server that never outlives the test, not even one that fails. While it runs, its
/// directory cannot be removed.
pub struct Program(process::Child);

impl Deref for Program {
    type Target = process::Child;

    fn deref(&self) -> &process::Child {
        &self.0
    }
}

impl DerefMut for Program {
    fn deref_mut(&mut self) -> &mut process::Child {
        &mut self.0
    }
}

impl Drop for Program {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// Starts the program and returns where it listens, or what it wrote before ending.
pub fn run_program(args: &[&str], dir: &Path) -> Result<(Program, String), String> {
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
        Some(address) => Ok((Program(child), address.trim_end().into())),
        None => Err(text(&child.wait_with_output().unwrap())),
    }
}

pub fn connect_to(address: &str) -> Client {
    let stream = TcpStream::connect(address).unwrap();
    stream.set_read_timeout(Some(PATIENCE)).unwrap();
    Client(stream)
}

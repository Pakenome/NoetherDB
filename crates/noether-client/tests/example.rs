//! The example, with the real server.

use std::io::ErrorKind;
use std::net::SocketAddr;
use std::ops::Bound::{Excluded, Included};
use std::path::{Path, PathBuf};
use std::process::{Command, Output, Stdio};
use std::time::Duration;
use std::{fs, process};

use noether_client::{Client, Error};
use noether_protocol::{ErrorCode, LEN, MAX_FRAME, Response, frame_len};
use noether_server::{Rights, Server, Settings, create_namespace, create_user, grant};
use noether_storage::{Db, Options};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

// Its `main` is not used from here: the program itself runs too.
#[allow(dead_code)]
#[path = "../examples/basics.rs"]
mod basics;

const PASSWORD: &str = "correct horse battery";
/// For what always ends, but takes long when the computer has too much to do.
const PATIENCE: Duration = Duration::from_secs(120);
const EXPECTED: &str = "\
wrote 5 keys
read value 1
page: example/1 example/2
page: example/3 example/4
page: example/5
removed them
";

struct Folder(PathBuf);

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

/// What the first connection loses, right before it is lost too.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Loses {
    Request,
    /// The server did what was asked.
    Answer,
}

/// What the connections after that one find.
#[derive(Clone, Copy, Debug, PartialEq)]
enum Then {
    Works,
    /// The login works, and the write is refused without getting to the server.
    Refuses,
    /// They are closed without an answer. The port stays taken: on Windows, connecting to one
    /// that nobody has goes on trying for some time, and could find another program there.
    Closed,
}

async fn frame(input: &mut TcpStream) -> Vec<u8> {
    let mut frame = vec![0; LEN];
    input.read_exact(&mut frame).await.unwrap();
    let len = frame_len(frame[..].try_into().unwrap(), MAX_FRAME).unwrap();
    frame.resize(LEN + len, 0);
    input.read_exact(&mut frame[LEN..]).await.unwrap();
    frame
}

/// Passes on what comes, and then the end of it.
///
/// It never reads while it has something to write, as `copy` and `copy_bidirectional` do.
/// With them, a write was seen to wait until the deadline, on Windows with a busy processor.
/// The reads probably held it back.
async fn pass_on(mut from: OwnedReadHalf, mut to: OwnedWriteHalf) {
    let mut buffer = [0; 1024];
    while let Ok(len @ 1..) = from.read(&mut buffer).await {
        if to.write_all(&buffer[..len]).await.is_err() {
            return;
        }
    }
    let _ = to.shutdown().await;
}

/// One of the connections after the one that was lost.
async fn later(mut near: TcpStream, to: SocketAddr, then: Then) {
    let mut far = TcpStream::connect(to).await.unwrap();
    if then == Then::Refuses {
        far.write_all(&frame(&mut near).await).await.unwrap();
        near.write_all(&frame(&mut far).await).await.unwrap();
        let request = frame(&mut near).await;
        // After the length, the version and the kind.
        let id = u64::from_le_bytes(request[6..14].try_into().unwrap());
        let mut answer = Vec::new();
        let refused = Response::Error(ErrorCode::Busy);
        refused.encode(id, &mut answer).unwrap();
        near.write_all(&answer).await.unwrap();
    }
    // A task for each direction, for the same reason.
    let (from_near, to_near) = near.into_split();
    let (from_far, to_far) = far.into_split();
    tokio::spawn(pass_on(from_near, to_far));
    pass_on(from_far, to_near).await;
}

/// Loses the first connection after `requests` of them, that go one at a time.
async fn unreliable(to: SocketAddr, requests: usize, loses: Loses, then: Then) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (mut near, _) = listener.accept().await.unwrap();
        let mut far = TcpStream::connect(to).await.unwrap();
        for _ in 0..requests {
            far.write_all(&frame(&mut near).await).await.unwrap();
            near.write_all(&frame(&mut far).await).await.unwrap();
        }
        let request = frame(&mut near).await;
        if loses == Loses::Answer {
            far.write_all(&request).await.unwrap();
            frame(&mut far).await;
        }
        drop((near, far));
        loop {
            let (near, _) = listener.accept().await.unwrap();
            // Each one in its own task: the example only drops a connection that stopped
            // answering after it has the next one.
            if then != Then::Closed {
                tokio::spawn(later(near, to, then));
            }
        }
    });
    address
}

/// The keys of the example that are there.
async fn left(client: &Client) -> Vec<Vec<u8>> {
    let (start, end) = (&b"example/"[..], &b"example0"[..]);
    let scan = client.scan(b"app", Included(start), Excluded(end), 100);
    let items = scan.await.unwrap().items.into_iter();
    items.map(|(key, _)| key).collect()
}

/// Runs the program itself. Cargo builds it, if it is not already, because the name of the
/// file is not told to the tests.
async fn program(args: [&str; 4]) -> Output {
    let mut command = Command::new(env!("CARGO"));
    command.args(["run", "--quiet", "--locked", "--offline"]);
    // Where this test was built, even if that was chosen in the command line.
    let target = Path::new(env!("CARGO_TARGET_TMPDIR")).parent().unwrap();
    command.arg("--target-dir").arg(target);
    command.args(["--package", "noether-client", "--example", "basics", "--"]);
    command.args(args).current_dir(env!("CARGO_MANIFEST_DIR"));
    command.stdin(Stdio::null());
    let running = tokio::task::spawn_blocking(move || command.output().unwrap());
    running.await.unwrap()
}

/// Only its owner can read it, or the example refuses it.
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

fn options() -> noether_client::Options {
    noether_client::Options::default().with_timeout(PATIENCE)
}

async fn run(address: SocketAddr, user: &str, file: &Path) -> (Result<(), String>, String) {
    let args = [&address.to_string(), user, "app", file.to_str().unwrap()].map(String::from);
    let mut out = Vec::new();
    let result = basics::run(args.into_iter(), options(), &mut out).await;
    let result = result.map_err(|e| e.to_string());
    (result, String::from_utf8(out).unwrap())
}

#[test]
fn no_error_of_the_second_try_ends_the_doubt() {
    // The first one is what a server that is not running gives.
    for error in [
        Error::Io(ErrorKind::ConnectionRefused),
        Error::Timeout,
        Error::Disconnected,
        Error::Protocol,
        Error::Refused(ErrorCode::Busy),
        Error::RefusedWithUnknownCode(200),
        Error::Closed(ErrorCode::Malformed),
    ] {
        let expected = Error::UnknownOutcome(Box::new(error.clone()));
        assert_eq!(basics::still_in_doubt(error), expected);
        // Not said twice.
        assert_eq!(basics::still_in_doubt(expected.clone()), expected);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_example_works() {
    let path = Path::new(env!("CARGO_TARGET_TMPDIR"));
    let folder = Folder(path.join(format!("example-{}", process::id())));
    // From an older process with the same number, which was killed.
    let _ = fs::remove_dir_all(&folder.0);
    fs::create_dir(&folder.0).unwrap();
    let db = Db::open(folder.0.join("data"), Options::default()).unwrap();
    create_namespace(&db, b"app").unwrap();
    create_user(&db, "ana", PASSWORD).unwrap();
    let both = Rights {
        read: true,
        write: true,
    };
    assert!(grant(&db, "ana", b"app", both).unwrap());
    // What does not start with `example/` is of someone else.
    let other = |db: &Db| {
        let app = db.namespace(b"app").unwrap().unwrap();
        ["example", "example0"].map(|key| app.get(key.as_bytes()).unwrap())
    };
    for key in [&b"example"[..], b"example0"] {
        let app = db.namespace(b"app").unwrap().unwrap();
        app.put(key, b"other").unwrap();
    }
    let mut settings = Settings::default();
    settings.login_deadline = PATIENCE;
    let server = Server::bind(db, 0, settings).await.unwrap();
    let address = server.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(server.run(async { drop(stopped.await) }));

    let file = folder.0.join("password");
    for line_end in ["", "\n", "\r\n"] {
        write_private(&file, format!("{PASSWORD}{line_end}").as_bytes());
        assert_eq!(run(address, "ana", &file).await, (Ok(()), EXPECTED.into()));
    }

    let password = noether_client::Password::new(PASSWORD.into());
    let client = Client::connect_with_password_without_tls(address, "ana", password, options());
    let client = client.await.unwrap();
    assert_eq!(left(&client).await, [b""; 0]);

    // Lost at the second value written, and at the last removal. There are a login, 5 values,
    // a read, 3 pages and 5 removals.
    let again = "nobody knows if the write was made (the connection is closed): again\n";
    for (requests, before) in [(2, ""), (14, "wrote")] {
        for loses in [Loses::Request, Loses::Answer] {
            let through = unreliable(address, requests, loses, Then::Works).await;
            let (result, shown) = run(through, "ana", &file).await;
            assert_eq!(result, Ok(()), "{loses:?}: {shown}");
            // With the request lost, only repeating it makes the change.
            assert_eq!(shown.replace(again, ""), EXPECTED, "{loses:?}");
            assert!(shown.split(again).next().unwrap().starts_with(before));
            assert_eq!(shown.matches(again).count(), 1, "{shown}");
            assert_eq!(left(&client).await, [b""; 0], "{loses:?}");

            // If the second one cannot be sent or is refused, the first one can still have
            // been made.
            let made: &[&[u8]] = match (requests, loses) {
                (2, Loses::Request) => &[b"example/1"],
                (2, Loses::Answer) => &[b"example/1", b"example/2"],
                (_, Loses::Request) => &[b"example/5"],
                (_, Loses::Answer) => &[],
            };
            for (then, cause, step) in [
                (Then::Closed, "the connection is closed", "connecting again"),
                (
                    Then::Refuses,
                    "the server refused: the server is busy",
                    "repeating the write",
                ),
            ] {
                let through = unreliable(address, requests, loses, then).await;
                let (result, _) = run(through, "ana", &file).await;
                let error = result.unwrap_err();
                let expected = format!("the write may or may not have been made: {cause}");
                assert!(error.starts_with(&expected), "{error}");
                assert!(error.ends_with(&format!("({step})")), "{error}");
                assert_eq!(left(&client).await, made, "{loses:?} {then:?}");
                for key in made {
                    client.delete(b"app", key).await.unwrap();
                }
            }
        }
    }

    // The program itself.
    let (to, path) = (address.to_string(), file.to_str().unwrap());
    let output = program([&to, "ana", "app", path]).await;
    let errors = String::from_utf8(output.stderr).unwrap();
    let shown = String::from_utf8(output.stdout).unwrap();
    assert!(output.status.success(), "{errors}");
    assert_eq!(shown.replace("\r\n", "\n"), EXPECTED);
    let output = program([&to, "ana", "other", path]).await;
    let errors = String::from_utf8(output.stderr).unwrap();
    assert!(!output.status.success() && output.stdout.is_empty());
    assert!(errors.contains("error: the server refused"), "{errors}");

    // Someone else can write keys that a terminal would obey.
    client
        .put(b"app", b"example/\x1b[2J\n\xff", b"")
        .await
        .unwrap();
    let (result, shown) = run(address, "ana", &file).await;
    assert_eq!(result, Ok(()));
    assert!(
        shown.contains("page: example/\\x1b[2J\\n\\xff example/1\n"),
        "{shown}"
    );
    assert!(!shown.contains('\x1b'), "{shown}");

    // Nobody else can have any permission in the file of the password.
    #[cfg(unix)]
    for mode in [0o640, 0o604, 0o644, 0o620, 0o602, 0o610, 0o601] {
        set_mode(&file, mode);
        let (result, shown) = run(address, "ana", &file).await;
        let error = result.expect_err(&format!("accepted {mode:o}"));
        assert!(error.contains("chmod 600") && shown.is_empty(), "{error}");
    }
    for (contents, expected) in [
        (&b"horse \xff"[..], "not UTF-8"),
        (&[b'h'; 1027], "too large"),
        // The largest one gets to the server.
        (&[b'h'; 1024], "refused"),
    ] {
        write_private(&file, contents);
        let (result, shown) = run(address, "ana", &file).await;
        let error = result.unwrap_err();
        assert!(error.contains(expected) && shown.is_empty(), "{error}");
        assert!(!error.contains("horse"), "{error}");
    }

    // Errors never show a password, not even one given in place of the path.
    write_private(&file, b"wrong horse battery");
    for file in [&file, Path::new("wrong horse battery")] {
        let (result, shown) = run(address, "ana", file).await;
        let error = result.unwrap_err();
        assert!(!error.contains("horse") && shown.is_empty(), "{error}");
    }

    drop(stop);
    let mut db = server.await.unwrap();
    assert_eq!(
        other(&db),
        [Some(b"other".to_vec()), Some(b"other".to_vec())]
    );
    // Straight from the database, not from what the example or a client says.
    let app = db.namespace(b"app").unwrap().unwrap();
    for n in 1..=5 {
        assert_eq!(app.get(format!("example/{n}").as_bytes()).unwrap(), None);
    }
    drop(app);
    db.verify().unwrap();
    db.close().unwrap();
}

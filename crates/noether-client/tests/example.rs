//! The example, with the real server.

use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::{fs, process};

use noether_client::Client;
use noether_protocol::{LEN, MAX_FRAME, frame_len};
use noether_server::{Rights, Server, Settings, create_namespace, create_user, grant};
use noether_storage::{Db, Options};
use tokio::io::{AsyncReadExt, AsyncWriteExt, copy, copy_bidirectional};
use tokio::net::tcp::OwnedReadHalf;
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::oneshot;

// Its `main` is not used here.
#[allow(dead_code)]
#[path = "../examples/basics.rs"]
mod basics;

const PASSWORD: &str = "correct horse battery";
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

async fn frame(input: &mut OwnedReadHalf) -> Vec<u8> {
    let mut frame = vec![0; LEN];
    input.read_exact(&mut frame).await.unwrap();
    let len = frame_len(frame[..].try_into().unwrap(), MAX_FRAME).unwrap();
    frame.resize(LEN + len, 0);
    input.read_exact(&mut frame[LEN..]).await.unwrap();
    frame
}

/// Loses the first connection after `answers` answers. The next one was already on its way,
/// so the server did what was asked. The other connections work.
async fn loses_an_answer(to: SocketAddr, answers: usize) -> SocketAddr {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (near, _) = listener.accept().await.unwrap();
        let far = TcpStream::connect(to).await.unwrap();
        let ((mut from_client, mut to_client), (mut from_server, mut to_server)) =
            (near.into_split(), far.into_split());
        let passing = async {
            for _ in 0..answers {
                let answer = frame(&mut from_server).await;
                to_client.write_all(&answer).await.unwrap();
            }
            frame(&mut from_server).await;
        };
        tokio::select! {
            () = passing => {}
            _ = copy(&mut from_client, &mut to_server) => panic!("the client left"),
        }
        drop((from_client, to_client, from_server, to_server));
        loop {
            let (mut near, _) = listener.accept().await.unwrap();
            let mut far = TcpStream::connect(to).await.unwrap();
            let _ = copy_bidirectional(&mut near, &mut far).await;
        }
    });
    address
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

async fn run(address: SocketAddr, user: &str, file: &Path) -> (Result<(), String>, String) {
    let args = [&address.to_string(), user, "app", file.to_str().unwrap()].map(String::from);
    let mut out = Vec::new();
    let result = basics::run(args.into_iter(), &mut out).await;
    let result = result.map_err(|e| e.to_string());
    (result, String::from_utf8(out).unwrap())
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
    let server = Server::bind(db, 0, Settings::default()).await.unwrap();
    let address = server.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel::<()>();
    let server = tokio::spawn(server.run(async { drop(stopped.await) }));

    let file = folder.0.join("password");
    for line_end in ["", "\n", "\r\n"] {
        write_private(&file, format!("{PASSWORD}{line_end}").as_bytes());
        assert_eq!(run(address, "ana", &file).await, (Ok(()), EXPECTED.into()));
    }

    // The answer that is lost is of the second value written, or of the second removal.
    let again = "nobody knows if the write was made (the connection is closed): again\n";
    for (answers, before) in [(2, ""), (11, "wrote")] {
        let through = loses_an_answer(address, answers).await;
        let (result, shown) = run(through, "ana", &file).await;
        assert_eq!(result, Ok(()), "{shown}");
        assert_eq!(shown.replace(again, ""), EXPECTED);
        assert!(shown.split(again).next().unwrap().starts_with(before));
        assert_eq!(shown.matches(again).count(), 1, "{shown}");
    }

    // Someone else can write keys that a terminal would obey.
    let options = noether_client::Options::default();
    let password = noether_client::Password::new(PASSWORD.into());
    let client = Client::connect_with_password_without_tls(address, "ana", password, options);
    let client = client.await.unwrap();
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

    // Nobody else can have permission to read the password.
    #[cfg(unix)]
    for mode in [0o640, 0o604, 0o644] {
        set_mode(&file, mode);
        let (result, shown) = run(address, "ana", &file).await;
        assert!(result.unwrap_err().contains("chmod 600") && shown.is_empty());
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
    db.verify().unwrap();
    db.close().unwrap();
}

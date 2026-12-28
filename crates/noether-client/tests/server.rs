//! The client with the real server.

use std::net::{SocketAddr, TcpListener};
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;
use std::{fs, process};

use noether_client::{Client, Error, ErrorCode, MAX_KEY, MAX_VALUE, Options, Password};
use noether_server::{Rights, Server, Settings, create_namespace, create_user, grant};
use noether_storage::Db;
use tokio::sync::oneshot;
use tokio::task::{JoinHandle, JoinSet};
use tokio::time::sleep;

const PASSWORD: &str = "correct horse battery";
const ALL: Bound<&[u8]> = Bound::Unbounded;

struct Folder(PathBuf);

impl Folder {
    fn new() -> Self {
        static NEXT: AtomicU32 = AtomicU32::new(0);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        let path = Path::new(env!("CARGO_TARGET_TMPDIR"));
        let path = path.join(format!("client-{}-{n}", process::id()));
        // From an older process with the same number, which was killed.
        let _ = fs::remove_dir_all(&path);
        Folder(path)
    }
}

impl Drop for Folder {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct Running {
    address: SocketAddr,
    stop: oneshot::Sender<()>,
    task: JoinHandle<Db>,
    _folder: Folder,
}

/// `ana` can read and write in `app`, and `bia` can only read.
async fn start(settings: Settings, login: bool) -> Running {
    let folder = Folder::new();
    let db = Db::open(&folder.0, noether_storage::Options::default()).unwrap();
    create_namespace(&db, b"app").unwrap();
    for (user, write) in [("ana", true), ("bia", false)] {
        create_user(&db, user, PASSWORD).unwrap();
        assert!(grant(&db, user, b"app", Rights { read: true, write }).unwrap());
    }
    let server = match login {
        true => Server::bind(db, 0, settings).await,
        false => Server::bind_without_login(db, 0, settings).await,
    };
    let server = server.unwrap();
    let address = server.local_addr().unwrap();
    let (stop, stopped) = oneshot::channel();
    let task = tokio::spawn(server.run(async { drop(stopped.await) }));
    Running {
        address,
        stop,
        task,
        _folder: folder,
    }
}

impl Running {
    async fn connect(&self, user: &str, password: &str) -> Result<Client, Error> {
        let password = Password::new(password.into());
        let options = Options::default().with_timeout(Duration::from_secs(60));
        Client::connect_with_password_without_tls(self.address, user, password, options).await
    }

    async fn stop(self) {
        drop(self.stop);
        self.task.await.unwrap().close().unwrap();
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn reads_and_writes() {
    let server = start(Settings::default(), true).await;
    let client = server.connect("ana", PASSWORD).await.unwrap();
    assert_eq!(client.get(b"app", b"a").await, Ok(None));
    client.put(b"app", b"a", b"1").await.unwrap();
    client.put(b"app", b"b", b"").await.unwrap();
    let (key, value) = (vec![0xff; MAX_KEY], vec![7; MAX_VALUE]);
    client.put(b"app", &key, &value).await.unwrap();
    assert_eq!(client.get(b"app", b"b").await, Ok(Some(Vec::new())));
    assert_eq!(client.get(b"app", &key).await, Ok(Some(value)));

    let scan = client.scan(b"app", ALL, ALL, 2).await.unwrap();
    let expected = [(b"a".to_vec(), b"1".to_vec()), (b"b".to_vec(), Vec::new())];
    assert!(scan.items == expected && scan.more);
    let last = &scan.items[1].0;
    let scan = client.scan(b"app", Bound::Excluded(last), ALL, 2).await;
    let scan = scan.unwrap();
    assert!(scan.items.len() == 1 && scan.items[0].0 == key && !scan.more);

    client.delete(b"app", b"a").await.unwrap();
    client.delete(b"app", b"a").await.unwrap();
    assert_eq!(client.get(b"app", b"a").await, Ok(None));
    drop(client);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn many_requests_share_one_connection() {
    let server = start(Settings::default(), true).await;
    let client = server.connect("ana", PASSWORD).await.unwrap();
    let mut tasks = JoinSet::new();
    // More than fit at once.
    for n in 0..200_u32 {
        let client = client.clone();
        tasks.spawn(async move {
            let (key, value) = (n.to_be_bytes(), n.to_le_bytes());
            client.put(b"app", &key, &value).await.unwrap();
            let found = client.get(b"app", &key).await.unwrap();
            assert_eq!(found.as_deref(), Some(&value[..]));
        });
    }
    while let Some(ended) = tasks.join_next().await {
        ended.unwrap();
    }
    let scan = client.scan(b"app", ALL, ALL, 1000).await.unwrap();
    assert_eq!(scan.items.len(), 200);
    drop(client);
    server.stop().await;
}

#[tokio::test(flavor = "multi_thread")]
async fn logins_and_permissions_are_of_the_server() {
    let server = start(Settings::default(), true).await;
    let refused = Error::Refused(ErrorCode::LoginFailed);
    for user in ["ana", "nobody"] {
        let result = server.connect(user, "wrong").await;
        assert_eq!(result.unwrap_err(), refused);
    }
    // Not even sent.
    let result = server.connect("ana", "").await;
    assert_eq!(result.unwrap_err(), Error::Invalid(ErrorCode::LoginFailed));

    let bia = server.connect("bia", PASSWORD).await.unwrap();
    let no_access = Error::Refused(ErrorCode::NoAccess);
    assert_eq!(bia.get(b"app", b"a").await, Ok(None));
    assert_eq!(bia.put(b"app", b"a", b"").await, Err(no_access.clone()));
    assert_eq!(bia.get(b"other", b"a").await, Err(no_access));

    let client = Client::connect(server.address, Options::default()).await;
    let result = client.unwrap().put(b"app", b"a", b"").await;
    assert_eq!(result, Err(Error::Refused(ErrorCode::LoginRequired)));
    drop(bia);
    server.stop().await;

    let server = start(Settings::default(), false).await;
    let client = Client::connect(server.address, Options::default()).await;
    let client = client.unwrap();
    client.put(b"app", b"a", b"1").await.unwrap();
    assert_eq!(client.get(b"app", b"a").await, Ok(Some(b"1".to_vec())));
    drop(client);
    server.stop().await;
}

/// It never connects again by itself.
#[tokio::test(flavor = "multi_thread")]
async fn an_idle_connection_is_closed_by_the_server() {
    let mut settings = Settings::default();
    settings.idle = Duration::from_millis(200);
    let server = start(settings, false).await;
    let client = Client::connect(server.address, Options::default()).await;
    let client = client.unwrap();
    // The client sees it at some moment after this. A write before that is in doubt.
    let mut ended = 0;
    for _ in 0..200 {
        sleep(Duration::from_millis(300)).await;
        match client.put(b"app", b"a", b"1").await {
            Ok(()) => {}
            Err(Error::UnknownOutcome(cause)) => assert_eq!(*cause, Error::Disconnected),
            Err(error) => {
                assert_eq!(error, Error::Disconnected);
                ended += 1;
            }
        }
        if ended == 2 {
            break;
        }
    }
    assert_eq!(ended, 2);
    drop(client);
    let client = Client::connect(server.address, Options::default()).await;
    assert!(client.unwrap().get(b"app", b"a").await.is_ok());
    server.stop().await;
}

#[tokio::test]
async fn only_this_computer_is_accepted() {
    let connect = async |address: &str| {
        let options = Options::default();
        let address = address.parse().unwrap();
        let first = Client::connect(address, options).await;
        let password = Password::new(PASSWORD.into());
        let second =
            Client::connect_with_password_without_tls(address, "ana", password, options).await;
        [first.unwrap_err(), second.unwrap_err()]
    };
    for address in [
        "192.0.2.1:18820",
        "0.0.0.0:18820",
        "[2001:db8::1]:18820",
        "[::]:18820",
        "[::ffff:192.0.2.1]:18820",
    ] {
        let expected = [Error::NotLoopback, Error::NotLoopback];
        assert_eq!(connect(address).await, expected, "{address}");
    }
    // Nobody is listening there anymore.
    let free = TcpListener::bind("127.0.0.1:0").unwrap();
    let port = free.local_addr().unwrap().port();
    drop(free);
    for error in connect(&format!("127.0.0.1:{port}")).await {
        assert!(matches!(error, Error::Io(_) | Error::Timeout), "{error:?}");
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_ipv4_address_can_be_written_as_ipv6() {
    let server = start(Settings::default(), false).await;
    let address = format!("[::ffff:127.0.0.1]:{}", server.address.port());
    let client = Client::connect(address.parse().unwrap(), Options::default()).await;
    assert_eq!(client.unwrap().get(b"app", b"a").await, Ok(None));
    server.stop().await;
}

/// Passes bytes on, until so many of them went in each direction.
async fn passes_until(to: SocketAddr, limits: [u64; 2]) -> SocketAddr {
    use tokio::io::{AsyncReadExt, copy};
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    tokio::spawn(async move {
        let (near, _) = listener.accept().await.unwrap();
        let far = tokio::net::TcpStream::connect(to).await.unwrap();
        let ((from_client, mut to_client), (from_server, mut to_server)) =
            (near.into_split(), far.into_split());
        let (mut up, mut down) = (from_client.take(limits[0]), from_server.take(limits[1]));
        // Both sides are lost as soon as one of them ends.
        tokio::select! {
            _ = copy(&mut up, &mut to_server) => {}
            _ = copy(&mut down, &mut to_client) => {}
        }
    });
    address
}

/// The connection dies at any byte, with the real server. A write that was confirmed is
/// there, and one that is told as not made never appears.
#[tokio::test(flavor = "multi_thread")]
async fn what_a_lost_connection_leaves_is_what_was_told() {
    const WRITES: u32 = 60;
    let server = start(Settings::default(), false).await;
    let (mut done, mut in_doubt, mut not_made) = (0, 0, 0);
    let mut told = Vec::new();
    for round in 0..60_u32 {
        // A write takes about 1 KiB in one direction, and 14 bytes in the other.
        let limits = match round % 2 {
            0 => [u64::from(round * 997), u64::MAX],
            _ => [u64::MAX, u64::from(round * 13)],
        };
        let address = passes_until(server.address, limits).await;
        let options = Options::default().with_timeout(Duration::from_secs(60));
        // On a slow computer, the first limits can end before it is connected.
        let client = match Client::connect(address, options).await {
            Ok(client) => client,
            Err(Error::Io(_)) => continue,
            Err(error) => panic!("{error:?}"),
        };
        let mut tasks = JoinSet::new();
        for n in 0..WRITES {
            let client = client.clone();
            tasks.spawn(async move {
                let key = [round.to_be_bytes(), n.to_be_bytes()].concat();
                let result = client.put(b"app", &key, &[7; 1000]).await;
                (key, result)
            });
        }
        while let Some(ended) = tasks.join_next().await {
            told.push(ended.unwrap());
        }
    }
    // What was still on its way to the storage ends before the server does.
    let Running {
        stop,
        task,
        _folder,
        ..
    } = server;
    drop(stop);
    let db = task.await.unwrap();
    let app = db.namespace(b"app").unwrap().unwrap();
    for (key, result) in told {
        let is_there = app.get(&key).unwrap().is_some();
        match result {
            Ok(()) => {
                done += 1;
                assert!(is_there, "lost");
            }
            Err(Error::UnknownOutcome(_)) => in_doubt += 1,
            Err(error) => {
                not_made += 1;
                assert!(!is_there, "it was made: {error:?}");
            }
        }
    }
    println!("{done} done, {in_doubt} in doubt, {not_made} not made");
    assert!(done > 100 && in_doubt > 20 && not_made > 100);
}

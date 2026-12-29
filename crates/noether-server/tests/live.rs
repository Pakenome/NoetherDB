//! Changes of users and access while the server runs, over connections already open.

mod common;

use std::io::{Read, Write};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use noether_server::protocol::{ErrorCode, MAX_FRAME, Request, Response, frame_len};
use noether_server::{
    Rights, Server, Settings, UserError, create_user, grant, list_changes, list_users,
};
use tokio::runtime::Runtime;

const OTHER: &str = "bia";
const NEW: &str = "new horse battery";
const READ: Rights = Rights {
    read: true,
    write: false,
};
const WRITE: Rights = Rights {
    read: false,
    write: true,
};

/// The tests that keep every processor busy run one at a time on Windows. With all of them
/// busy, it prefers threads that just woke up, and others can wait for seconds.
fn alone() -> Option<MutexGuard<'static, ()>> {
    static ALONE: Mutex<()> = Mutex::new(());
    // A test that failed does not make the others fail.
    cfg!(windows).then(|| ALONE.lock().unwrap_or_else(PoisonError::into_inner))
}

/// `ana` is the administrator, and both can use `app`. There is also `two`.
fn start_both() -> Running {
    let folder = Folder::new();
    let db = folder.open();
    for name in [&b"app"[..], b"two"] {
        let namespace = db.create_namespace(name).unwrap();
        namespace.put(b"ana", b"x").unwrap();
    }
    for user in [USER, OTHER] {
        create_user(&db, user, PASSWORD).unwrap();
        grant(&db, user, b"app", BOTH).unwrap();
    }
    serve(db, folder, Settings::default(), true)
}

fn connect(server: &Running, user: &str) -> Client {
    let mut client = server.connect();
    client.ask(login(user, PASSWORD), Response::Done);
    client
}

/// Stops the other threads, also when a check fails.
struct Over<'a>(&'a AtomicBool);

impl Drop for Over<'_> {
    fn drop(&mut self) {
        self.0.store(true, SeqCst);
    }
}

fn denied<'a>() -> Response<'a> {
    error(ErrorCode::NoAccess)
}

/// Asks to read and to write, and tells what was allowed.
fn rights(client: &mut Client, namespace: &[u8]) -> Rights {
    let [read, write] = [0, 1].map(|n| {
        client.send(1, requests(namespace)[n]);
        match Response::decode(&client.frame()).unwrap() {
            (1, Response::Error(ErrorCode::NoAccess)) => false,
            (1, Response::Done | Response::Value(b"x")) => true,
            other => panic!("{other:?}"),
        }
    });
    Rights { read, write }
}

#[test]
fn access_changes_in_open_connections() {
    let server = start_both();
    let changes = server.changes.clone().unwrap();
    let runtime = Runtime::new().unwrap();
    let mut clients = [connect(&server, OTHER), connect(&server, OTHER)];
    let mut first = connect(&server, USER);
    let mut expect = |app: Rights, two: Rights| {
        for client in &mut clients {
            assert_eq!(rights(client, b"app"), app);
            assert_eq!(rights(client, b"two"), two);
        }
        // Nobody else changes, nor a new connection sees anything different.
        assert_eq!(rights(&mut first, b"app"), BOTH);
        assert_eq!(rights(&mut first, b"two"), Rights::default());
        assert_eq!(rights(&mut connect(&server, OTHER), b"app"), app);
    };
    let none = Rights::default();
    expect(BOTH, none);
    assert!(
        runtime
            .block_on(changes.revoke(OTHER, b"app", WRITE))
            .unwrap()
    );
    expect(READ, none);
    assert!(
        runtime
            .block_on(changes.grant(OTHER, b"two", WRITE))
            .unwrap()
    );
    expect(READ, WRITE);
    assert!(
        runtime
            .block_on(changes.revoke(OTHER, b"app", BOTH))
            .unwrap()
    );
    expect(none, WRITE);
    assert!(
        runtime
            .block_on(changes.grant(OTHER, b"app", BOTH))
            .unwrap()
    );
    expect(BOTH, WRITE);
    assert!(
        runtime
            .block_on(changes.revoke(OTHER, b"two", BOTH))
            .unwrap()
    );
    expect(BOTH, none);
    drop((clients, first));

    // It is what is stored, with a record of each change.
    let folder = server.stop();
    let db = folder.open();
    let users = list_users(&db).unwrap();
    assert_eq!(users[1].access, [(b"app".to_vec(), BOTH)].into());
    assert_eq!(list_changes(&db).unwrap().len(), 5 + 5);
}

#[test]
fn a_new_password_closes_every_connection_of_the_user() {
    let _alone = alone();
    let server = start_both();
    let changes = server.changes.clone().unwrap();
    let runtime = Runtime::new().unwrap();
    let mut clients = [connect(&server, OTHER), connect(&server, OTHER)];
    let mut first = connect(&server, USER);
    // Even if it is the same one.
    for (old, new) in [(PASSWORD, PASSWORD), (PASSWORD, NEW)] {
        runtime.block_on(changes.set_password(OTHER, new)).unwrap();
        for client in &mut clients {
            client.expect_end();
        }
        if old != new {
            let refused = error(ErrorCode::LoginFailed);
            server.connect().ask(login(OTHER, old), refused);
        }
        clients = [server.connect(), server.connect()];
        for client in &mut clients {
            client.ask(login(OTHER, new), Response::Done);
            assert_eq!(rights(client, b"app"), BOTH);
        }
        assert_eq!(rights(&mut first, b"app"), BOTH);
    }
}

#[test]
fn a_removed_user_is_out_at_once() {
    let server = start_both();
    let changes = server.changes.clone().unwrap();
    let runtime = Runtime::new().unwrap();
    let mut client = connect(&server, OTHER);
    let mut first = connect(&server, USER);
    runtime.block_on(changes.remove_user(OTHER)).unwrap();
    client.expect_end();
    let refused = error(ErrorCode::LoginFailed);
    server.connect().ask(login(OTHER, PASSWORD), refused);
    assert_eq!(rights(&mut first, b"app"), BOTH);
    let again = runtime.block_on(changes.remove_user(OTHER));
    assert!(matches!(again, Err(UserError::NoSuchUser)));
    drop((client, first));
    assert_eq!(list_users(&server.stop().open()).unwrap().len(), 1);
}

#[test]
fn a_refused_change_leaves_everything_as_it_was() {
    let server = start_both();
    let changes = server.changes.clone().unwrap();
    let runtime = Runtime::new().unwrap();
    let mut clients = [connect(&server, USER), connect(&server, OTHER)];
    runtime.block_on(async {
        use UserError::{InvalidPassword, IsAdministrator, NoSuchNamespace, NoSuchUser};
        for user in ["eva", "", "\0", "ANA"] {
            let result = changes.grant(user, b"app", BOTH).await;
            assert!(matches!(result, Err(NoSuchUser)), "{user:?}");
            let result = changes.revoke(user, b"app", BOTH).await;
            assert!(matches!(result, Err(NoSuchUser)), "{user:?}");
            let result = changes.set_password(user, NEW).await;
            assert!(matches!(result, Err(NoSuchUser)), "{user:?}");
            let result = changes.remove_user(user).await;
            assert!(matches!(result, Err(NoSuchUser)), "{user:?}");
        }
        for namespace in [&b"missing"[..], b"", INTERNAL, b"\0access", &[b'x'; 5000]] {
            let result = changes.grant(OTHER, namespace, BOTH).await;
            assert!(matches!(result, Err(NoSuchNamespace)));
            let result = changes.revoke(OTHER, namespace, BOTH).await;
            assert!(matches!(result, Err(NoSuchNamespace)));
        }
        let result = changes.set_password(OTHER, "").await;
        assert!(matches!(result, Err(InvalidPassword)));
        let result = changes.remove_user(USER).await;
        assert!(matches!(result, Err(IsAdministrator)));
        // Nothing to change.
        assert!(!changes.grant(OTHER, b"app", READ).await.unwrap());
        assert!(!changes.revoke(OTHER, b"two", BOTH).await.unwrap());
        assert!(
            !changes
                .revoke(OTHER, b"app", Rights::default())
                .await
                .unwrap()
        );
    });
    for client in &mut clients {
        assert_eq!(rights(client, b"app"), BOTH);
        assert_eq!(rights(client, b"two"), Rights::default());
    }
    drop(clients);
    assert_eq!(list_changes(&server.stop().open()).unwrap().len(), 5);
}

/// Someone can keep the changes for longer than the server. They do nothing, and do not
/// keep the database open.
#[test]
fn changes_end_with_the_server() {
    let runtime = Runtime::new().unwrap();
    let server = start_both();
    let changes = server.changes.clone().unwrap();
    // One can be in the middle when the server stops.
    let making = {
        let changes = changes.clone();
        runtime.spawn(async move {
            let mut made = 0_usize;
            loop {
                match changes.grant(OTHER, b"two", BOTH).await {
                    Ok(is_new) => made += usize::from(is_new),
                    Err(e) => break (made, e),
                }
                match changes.revoke(OTHER, b"two", BOTH).await {
                    Ok(is_new) => made += usize::from(is_new),
                    Err(e) => break (made, e),
                }
            }
        })
    };
    let mut client = connect(&server, OTHER);
    assert_eq!(rights(&mut client, b"app"), BOTH);
    drop(client);
    let folder = server.stop();
    let (made, e) = runtime.block_on(making).unwrap();
    assert!(matches!(e, UserError::Stopped), "{e}");
    let result = runtime.block_on(changes.remove_user(OTHER));
    assert!(matches!(result, Err(UserError::Stopped)));
    let db = folder.open();
    assert_eq!(list_changes(&db).unwrap().len(), 5 + made);

    // Also for a server that never ran.
    let server = runtime.block_on(Server::bind(db, 0, Settings::default()));
    let server = server.unwrap();
    let changes = server.user_changes().unwrap();
    drop(server);
    let result = runtime.block_on(changes.revoke(OTHER, b"app", BOTH));
    assert!(matches!(result, Err(UserError::Stopped)));

    let server = start_with(Settings::default(), false);
    assert!(server.changes.is_none(), "there is nothing to change");
}

/// Clients never stop while the access comes and goes. Whatever is sent after a change
/// returned, and answered before the next one began, follows that change.
#[test]
fn no_request_uses_an_access_from_before_a_change() {
    const ROUNDS: u64 = 60;
    let _alone = alone();
    let server = start_both();
    let changes = server.changes.clone().unwrap();
    let runtime = Runtime::new().unwrap();
    // Odd while a change is being made. Then, a multiple of four has access.
    let moment = AtomicU64::new(0);
    let is_over = AtomicBool::new(false);
    let checked = [const { AtomicU64::new(0) }; 2];
    thread::scope(|scope| {
        for n in 0..6 {
            let (server, moment, is_over, checked) = (&server, &moment, &is_over, &checked);
            scope.spawn(move || {
                let mut client = connect(server, OTHER);
                let mut id = 0;
                while !is_over.load(SeqCst) {
                    // Many at once, so that some are still waiting when it changes.
                    let ids = id + 1..=id + 8;
                    id += 8;
                    let before = moment.load(SeqCst);
                    for id in ids.clone() {
                        client.send(id, requests(b"app")[n % 2]);
                    }
                    let mut allowed = Vec::new();
                    for _ in ids {
                        let frame = client.frame();
                        let (_, response) = Response::decode(&frame).unwrap();
                        allowed.push(match response {
                            Response::Done | Response::Value(b"x") => true,
                            response => {
                                assert_eq!(response, denied());
                                false
                            }
                        });
                    }
                    if before.is_multiple_of(2) && moment.load(SeqCst) == before {
                        let expected = before.is_multiple_of(4);
                        assert!(allowed.iter().all(|was| *was == expected), "{before}");
                        checked[usize::from(expected)].fetch_add(1, SeqCst);
                    }
                }
            });
        }
        let _over = Over(&is_over);
        for round in 0..ROUNDS {
            for is_grant in [false, true] {
                moment.fetch_add(1, SeqCst);
                let changed = runtime.block_on(async {
                    match is_grant {
                        true => changes.grant(OTHER, b"app", BOTH).await,
                        false => changes.revoke(OTHER, b"app", BOTH).await,
                    }
                });
                moment.fetch_add(1, SeqCst);
                assert!(changed.unwrap(), "{round}");
                // Until someone saw it, so that this never passes without checking.
                let seen = &checked[usize::from(is_grant)];
                let before = seen.load(SeqCst);
                let began = Instant::now();
                while seen.load(SeqCst) == before && began.elapsed() < PATIENCE {
                    thread::yield_now();
                }
                assert!(seen.load(SeqCst) > before, "nobody checked {round}");
            }
        }
    });
}

/// Logins never stop while the password changes. One sent after a change never works with
/// the old password, and a connection that used it never gets another answer.
#[test]
fn no_login_survives_a_new_password() {
    const ROUNDS: u64 = 12;
    let _alone = alone();
    let server = start_both();
    let changes = server.changes.clone().unwrap();
    let runtime = Runtime::new().unwrap();
    let password = |n: u64| format!("password {n}");
    runtime
        .block_on(changes.set_password(OTHER, &password(0)))
        .unwrap();
    // Odd while it changes.
    let moment = AtomicU64::new(0);
    let is_over = AtomicBool::new(false);
    let ended = AtomicU64::new(0);
    let answer = |client: &mut Client| -> Option<Vec<u8>> {
        let mut field = [0; 4];
        client.0.read_exact(&mut field).ok()?;
        let mut frame = vec![0; frame_len(field, MAX_FRAME).unwrap()];
        client.0.read_exact(&mut frame).ok()?;
        Some(frame)
    };
    // It fails if the connection was already closed.
    let send = |client: &mut Client, request: Request<'_>| {
        let mut out = Vec::new();
        request.encode(1, &mut out).unwrap();
        let _ = client.0.write_all(&out);
    };
    thread::scope(|scope| {
        for _ in 0..3 {
            scope.spawn(|| {
                while !is_over.load(SeqCst) {
                    let used = moment.load(SeqCst) / 2;
                    let mut client = server.connect();
                    send(&mut client, login(OTHER, &password(used)));
                    let frame = answer(&mut client);
                    let is_in = frame
                        .is_some_and(|frame| Response::decode(&frame).unwrap().1 == Response::Done);
                    if !is_in {
                        continue;
                    }
                    loop {
                        let is_old = moment.load(SeqCst) / 2 > used;
                        send(&mut client, get());
                        let answered = answer(&mut client).is_some();
                        assert!(!(is_old && answered), "{used}");
                        if !answered {
                            ended.fetch_add(1, SeqCst);
                            break;
                        }
                        if is_over.load(SeqCst) {
                            break;
                        }
                    }
                }
            });
        }
        let _over = Over(&is_over);
        // Some of the others fail too, and then the next login has to wait.
        let try_log_in = |password: &str| {
            let began = Instant::now();
            loop {
                let mut client = server.connect();
                send(&mut client, login(OTHER, password));
                let frame = answer(&mut client).unwrap();
                match Response::decode(&frame).unwrap().1 {
                    Response::Done => return true,
                    Response::Error(ErrorCode::LoginFailed) => return false,
                    other => assert_eq!(other, error(ErrorCode::Busy)),
                }
                assert!(began.elapsed() < PATIENCE);
                thread::sleep(Duration::from_millis(50));
            }
        };
        for round in 0..ROUNDS {
            moment.fetch_add(1, SeqCst);
            let changed = runtime.block_on(changes.set_password(OTHER, &password(round + 1)));
            changed.unwrap();
            moment.fetch_add(1, SeqCst);
            assert!(!try_log_in(&password(round)), "{round}");
            assert!(try_log_in(&password(round + 1)), "{round}");
        }
    });
    assert!(ended.into_inner() > 0);
}

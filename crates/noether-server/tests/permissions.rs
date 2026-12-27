//! What each user can and cannot do, over real connections and with the real commands.

mod common;

use std::fs;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::thread;
use std::time::Instant;

use common::*;
use noether_server::protocol::{ErrorCode, Request, Response};
use noether_server::{Rights, Server, Settings, create_user, grant, revoke, set_password};
use noether_storage::Db;

const READ: Rights = Rights {
    read: true,
    write: false,
};
const WRITE: Rights = Rights {
    read: false,
    write: true,
};
/// Where the server keeps the changes of access.
const CHANGES: &[u8] = b"\0access";

fn denied<'a>() -> Response<'a> {
    error(ErrorCode::NoAccess)
}

/// A database with two namespaces, each with `ana` = `old`.
fn database() -> (Folder, Db) {
    let folder = Folder::new();
    let db = folder.open();
    for name in [b"app", b"two"] {
        let namespace = db.create_namespace(name).unwrap();
        namespace.put(b"ana", b"old").unwrap();
    }
    (folder, db)
}

fn connect(server: &Running, user: &str) -> Client {
    let mut client = server.connect();
    client.ask(login(user, PASSWORD), Response::Done);
    client
}

/// Sends one request of each kind, and checks which ones are allowed. The key is there
/// when it starts and when it ends.
fn check(client: &mut Client, namespace: &[u8], rights: Rights) {
    let key = b"ana";
    let [get, put, delete, scan] = requests(namespace);
    let found = |value| match rights.read {
        true => Response::Value(value),
        false => denied(),
    };
    let done = || match rights.write {
        true => Response::Done,
        false => denied(),
    };
    client.ask(get, found(b"old"));
    client.ask(delete, done());
    client.ask(
        get,
        match rights {
            BOTH => Response::NotFound,
            _ => found(b"old"),
        },
    );
    client.ask(put, done());
    let items = vec![(&key[..], if rights.write { &b"x"[..] } else { b"old" })];
    client.ask(
        scan,
        match rights.read {
            true => Response::Items { items, more: false },
            false => denied(),
        },
    );
    let value = b"old";
    let restore = Request::Put {
        namespace,
        key,
        value,
    };
    client.ask(restore, done());
}

#[test]
fn every_operation_needs_its_right_in_that_namespace() {
    let (folder, db) = database();
    let none = Rights::default();
    // The first user administers the server, and still cannot do anything here.
    let users = [("first", none), ("r", READ), ("w", WRITE), ("rw", BOTH)];
    for (user, rights) in users {
        create_user(&db, user, PASSWORD).unwrap();
        assert_eq!(grant(&db, user, b"app", rights).unwrap(), rights != none);
    }
    let server = serve(db, folder, Settings::default(), true);
    let mut other = connect(&server, "rw");
    for (user, rights) in users {
        let mut client = connect(&server, user);
        check(&mut client, b"app", rights);
        // The first exists, the others do not or are internal. All look the same.
        for namespace in [&b"two"[..], b"missing", INTERNAL, CHANGES, b"\0", b"App"] {
            check(&mut client, namespace, none);
        }
        // What was refused had no effect.
        other.ask(requests(b"app")[0], Response::Value(b"old"));
    }
    let folder = server.stop();
    let db = folder.open();
    let two = db.namespace(b"two").unwrap().unwrap();
    assert_eq!(two.get(b"ana").unwrap().as_deref(), Some(&b"old"[..]));
    db.close().unwrap();
}

/// Not even other mistakes in a request tell whether the namespace exists.
#[test]
fn a_refusal_does_not_tell_whether_the_namespace_exists() {
    let (folder, db) = database();
    create_user(&db, USER, PASSWORD).unwrap();
    let server = serve(db, folder, Settings::default(), true);
    let mut client = connect(&server, USER);
    let mut answers = Vec::new();
    for namespace in [&b"app"[..], b"zzz", INTERNAL] {
        let mut these = Vec::new();
        for request in requests(namespace) {
            client.send(1, request);
            these.push(client.frame());
        }
        // An empty key. The names have the same size, except the internal one.
        let mut frame = vec![0, 0, 0, 0, 1, 2, 1, 0, 0, 0, 0, 0, 0, 0];
        frame.push(namespace.len() as u8);
        frame.extend(namespace);
        frame.extend([0, 0]);
        let len = frame.len() as u32 - 4;
        frame[..4].copy_from_slice(&len.to_le_bytes());
        std::io::Write::write_all(&mut client.0, &frame).unwrap();
        these.push(client.frame());
        answers.push(these);
    }
    assert_eq!(answers[0], answers[1]);
    assert_eq!(answers[0], answers[2]);
}

#[test]
fn users_never_reach_the_namespace_of_each_other() {
    let (folder, db) = database();
    for (user, namespace) in [(USER, b"app"), ("bia", b"two")] {
        create_user(&db, user, PASSWORD).unwrap();
        grant(&db, user, namespace, BOTH).unwrap();
    }
    let server = serve(db, folder, Settings::default(), true);
    // Both at the same time, each mixing allowed and refused requests in one connection.
    thread::scope(|scope| {
        for (user, own, other) in [(USER, b"app", b"two"), ("bia", b"two", b"app")] {
            let mut client = connect(&server, user);
            scope.spawn(move || {
                for round in 0..20_u64 {
                    // Fewer than the connection can have at once.
                    for n in 0..24 {
                        let key = &[b'k', n as u8];
                        let namespace: &[u8] = if n % 2 == 0 { own } else { other };
                        let value = user.as_bytes();
                        let request = match n % 6 {
                            0 | 1 => Request::Put {
                                namespace,
                                key,
                                value,
                            },
                            2 | 3 => Request::Get {
                                namespace,
                                key: b"ana",
                            },
                            _ => Request::Delete { namespace, key },
                        };
                        client.send(round * 24 + n + 1, request);
                    }
                    for _ in 0..24 {
                        let frame = client.frame();
                        let (id, response) = Response::decode(&frame).unwrap();
                        let n = (id - 1) % 24;
                        let expected = match n % 6 {
                            1 | 3 | 5 => denied(),
                            2 => Response::Value(b"old"),
                            _ => Response::Done,
                        };
                        assert_eq!(response, expected, "{user}, request {n}");
                    }
                }
                // Nothing written by the other one is here.
                let scan = Request::Scan {
                    namespace: own,
                    start: Bound::Included(b"k"),
                    end: Bound::Unbounded,
                    limit: 100,
                };
                client.send(1, scan);
                let frame = client.frame();
                let Ok((1, Response::Items { items, .. })) = Response::decode(&frame) else {
                    panic!("no items");
                };
                assert_eq!(items.len(), 4);
                assert!(items.iter().all(|(_, value)| *value == user.as_bytes()));
            });
        }
    });
}

#[test]
fn what_was_revoked_no_longer_works() {
    let (folder, db) = database();
    create_user(&db, USER, PASSWORD).unwrap();
    create_user(&db, "bia", PASSWORD).unwrap();
    for user in [USER, "bia"] {
        grant(&db, user, b"app", BOTH).unwrap();
        grant(&db, user, b"two", READ).unwrap();
    }
    let mut server = serve(db, folder, Settings::default(), true);
    check(&mut connect(&server, USER), b"app", BOTH);
    for (taken, left) in [(WRITE, READ), (READ, Rights::default())] {
        let folder = server.stop();
        let db = folder.open();
        assert!(revoke(&db, USER, b"app", taken).unwrap());
        server = serve(db, folder, Settings::default(), true);
        check(&mut connect(&server, USER), b"app", left);
        // Neither the other namespace nor the other user lost anything.
        check(&mut connect(&server, USER), b"two", READ);
        check(&mut connect(&server, "bia"), b"app", BOTH);
    }
    let folder = server.stop();
    let db = folder.open();
    assert!(grant(&db, USER, b"app", WRITE).unwrap());
    // A new password does not change the access.
    set_password(&db, USER, WRONG).unwrap();
    let server = serve(db, folder, Settings::default(), true);
    let mut client = server.connect();
    client.ask(login(USER, PASSWORD), error(ErrorCode::LoginFailed));
    client.ask(login(USER, WRONG), Response::Done);
    check(&mut client, b"app", WRITE);
}

#[test]
fn damaged_changes_stop_the_start_and_are_not_shown() {
    for damage in [&b"secret"[..], b""] {
        let (folder, db) = database();
        create_user(&db, USER, PASSWORD).unwrap();
        grant(&db, USER, b"app", BOTH).unwrap();
        let changes = db.namespace(CHANGES).unwrap().unwrap();
        changes.put(&1_u64.to_be_bytes(), damage).unwrap();
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let bound = runtime.block_on(Server::bind(db, 0, Settings::default()));
        let e = bound.err().expect("it started");
        let shown = format!("{e} {e:?}");
        assert!(
            !shown.contains("secret") && !shown.contains(USER),
            "{shown}"
        );
        // Without login, there are no permissions to read.
        let server = serve(folder.open(), folder, Settings::default(), false);
        check(&mut server.connect(), b"app", BOTH);
        check(&mut server.connect(), CHANGES, Rights::default());
    }
}

/// Runs a command, and returns what it wrote and whether it worked.
fn run(args: &[&str], dir: &Path) -> (bool, String) {
    let output = program(args, dir).output().unwrap();
    let text = text(&output);
    assert!(!text.contains("argon2"), "{text}");
    (output.status.success(), text)
}

fn works(args: &[&str], dir: &Path) -> String {
    let (success, text) = run(args, dir);
    assert!(success, "{args:?}: {text}");
    text
}

fn password_file(folder: &Folder, password: &str) -> String {
    let _ = fs::create_dir(&folder.0);
    let file = folder.0.join("password");
    write_private(&file, password.as_bytes());
    file.to_str().unwrap().into()
}

fn on<'a>(command: &'a str, user: &'a str, rest: &[&'a str]) -> Vec<&'a str> {
    [&[command, "--user", user, "--namespace", "app"], rest].concat()
}

#[test]
fn the_commands_manage_users_and_access() {
    let (files, folder) = (Folder::new(), Folder::new());
    let dir = &folder.0;
    // Only creating a user creates a database.
    for command in ["list-users", "list-changes"] {
        assert!(run(&[command], dir).1.contains("no database"));
    }
    assert!(!run(&on("grant", USER, &["--read"]), dir).0);
    let file = password_file(&files, PASSWORD);
    let run_credential = |command: &str, user: &str, file: &str| {
        run(&[command, "--user", user, "--password-file", file], dir)
    };
    assert!(!run_credential("set-password", USER, &file).0);
    assert!(!dir.exists());

    for user in [USER, "bia"] {
        let (success, shown) = run_credential("create-user", user, &file);
        assert!(success && shown.contains("without access"), "{shown}");
    }
    assert!(!run_credential("create-user", "bia", &file).0);
    assert!(!run_credential("set-password", "eva", &file).0);
    assert!(
        run(&on("grant", USER, &["--read"]), dir)
            .1
            .contains("no namespace")
    );
    let (mut child, _) = run_program(&["--port", "0", "--namespace", "app"], dir).unwrap();
    // The server has to be stopped.
    let busy = run(&on("grant", USER, &["--read"]), dir);
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!busy.0 && busy.1.contains("another program"), "{}", busy.1);

    assert!(!run(&on("grant", "eva", &["--read"]), dir).0);
    let give = on("grant", USER, &["--read", "--write"]);
    assert!(works(&give, dir).contains("access changed"));
    assert!(works(&give, dir).contains("nothing to change"));
    works(&on("grant", "bia", &["--read"]), dir);
    works(&on("revoke", USER, &["--write"]), dir);
    let listed = works(&["list-users"], dir);
    let expected = "\"ana\" (server administrator)\n  \"app\": read\n\"bia\"\n  \"app\": read\n";
    assert!(listed.starts_with(expected), "{listed}");
    let changes = works(&["list-changes"], dir);
    let expected = [
        "local operator: made \"ana\" the server administrator",
        "local operator: granted read and write on \"app\" to \"ana\"",
        "local operator: granted read on \"app\" to \"bia\"",
        "local operator: revoked write on \"app\" from \"ana\"",
    ];
    let lines = changes.lines().take(4).map(|line| line.split_once(' '));
    for (line, expected) in lines.zip(expected) {
        let (when, what) = line.unwrap();
        assert!(when.starts_with("20") && when.ends_with('Z'), "{when}");
        assert_eq!(what, expected);
    }

    let new = password_file(&files, WRONG);
    assert!(run_credential("set-password", "bia", &new).0);
    let (mut child, address) = run_program(&["--port", "0"], dir).unwrap();
    let mut client = connect_to(&address);
    client.send(1, login("bia", PASSWORD));
    let old = client.frame();
    client.send(1, login("bia", WRONG));
    let new = client.frame();
    let [get, put, ..] = requests(b"app");
    let answers = [get, put].map(|request| {
        client.send(1, request);
        client.frame()
    });
    child.kill().unwrap();
    child.wait().unwrap();
    let failed = error(ErrorCode::LoginFailed);
    assert_eq!(Response::decode(&old), Ok((1, failed)));
    assert_eq!(Response::decode(&new), Ok((1, Response::Done)));
    assert_eq!(Response::decode(&answers[0]), Ok((1, Response::NotFound)));
    assert_eq!(Response::decode(&answers[1]), Ok((1, denied())));
}

/// Everything in a directory, with the contents of the files.
fn contents(dir: &Path) -> Vec<(PathBuf, Option<Vec<u8>>)> {
    let mut all = Vec::new();
    for entry in fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.is_dir() {
            all.push((path.clone(), None));
            all.extend(contents(&path));
        } else {
            let bytes = fs::read(&path).unwrap();
            all.push((path, Some(bytes)));
        }
    }
    all.sort();
    all
}

/// Only `create-user` and starting the server create a database.
#[test]
fn commands_for_an_existing_database_leave_other_directories_alone() {
    let files = Folder::new();
    let file = password_file(&files, PASSWORD);
    let set_password = ["set-password", "--user", USER, "--password-file", &file];
    let commands = [
        vec!["list-users"],
        vec!["list-changes"],
        on("grant", USER, &["--read"]),
        on("revoke", USER, &["--read"]),
        set_password.to_vec(),
    ];
    let refused = |dir: &Path| {
        let before = contents(dir);
        for command in &commands {
            let (success, shown) = run(command, dir);
            assert!(!success && shown.contains("no database"), "{shown}");
            assert!(contents(dir) == before, "{command:?} changed the directory");
        }
    };
    let folder = Folder::new();
    let dir = &folder.0;
    fs::create_dir(dir).unwrap();
    refused(dir);
    fs::write(dir.join("notes"), b"mine").unwrap();
    refused(dir);
    // Files of someone else, with the same name as the ones of a database.
    fs::write(dir.join("control"), b"mine").unwrap();
    refused(dir);
    fs::write(dir.join("data"), b"mine").unwrap();
    refused(dir);
    // A database whose creation was interrupted.
    fs::write(dir.join("control"), b"").unwrap();
    fs::write(dir.join("data"), b"").unwrap();
    fs::create_dir(dir.join("wal")).unwrap();
    refused(dir);
    works(
        &["create-user", "--user", USER, "--password-file", &file],
        dir,
    );
    works(&["list-users"], dir);
    // A real one that lost a part.
    for part in ["control", "data", "wal"] {
        let (from, to) = (dir.join(part), dir.join("moved"));
        fs::rename(&from, &to).unwrap();
        refused(dir);
        fs::rename(&to, &from).unwrap();
    }
    works(&["list-users"], dir);
}

/// Databases from before permissions have a user and no record of any change.
#[test]
fn a_user_from_before_permissions_logs_in_and_can_be_given_access() {
    let (folder, db) = database();
    create_user(&db, USER, PASSWORD).unwrap();
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    changes.delete(&0_u64.to_be_bytes()).unwrap();
    db.close().unwrap();
    let dir = &folder.0;
    let listed = works(&["list-users"], dir);
    assert!(listed.starts_with("\"ana\" (server administrator)\n  no access"));
    let server = serve(folder.open(), folder, Settings::default(), true);
    check(&mut connect(&server, USER), b"app", Rights::default());
    let folder = server.stop();
    works(&on("grant", USER, &["--read", "--write"]), &folder.0);
    let server = serve(folder.open(), folder, Settings::default(), true);
    check(&mut connect(&server, USER), b"app", BOTH);
}

/// The program ends at any moment during a change. Afterwards, the access is there if
/// and only if its record is.
#[test]
fn a_command_that_is_interrupted_leaves_access_and_record_together() {
    let (folder, db) = database();
    create_user(&db, USER, PASSWORD).unwrap();
    db.close().unwrap();
    let dir = &folder.0;
    let begin = Instant::now();
    works(&on("grant", USER, &["--read"]), dir);
    let whole = begin.elapsed();
    let mut has_write = false;
    for step in 0..12 {
        let command = if has_write { "revoke" } else { "grant" };
        let args = on(command, USER, &["--write"]);
        let mut command = program(&args, dir);
        command.stdout(Stdio::null()).stderr(Stdio::null());
        let mut child = command.spawn().unwrap();
        thread::sleep(whole * step / 9);
        let _ = child.kill();
        child.wait().unwrap();
        let changes = works(&["list-changes"], dir);
        let count = |what| changes.lines().filter(|line| line.contains(what)).count();
        has_write = count("granted write") > count("revoked write");
        let listed = works(&["list-users"], dir);
        assert_eq!(listed.contains("read and write"), has_write, "{changes}");
        assert!(listed.contains("\"app\": read"), "{listed}");
    }
}

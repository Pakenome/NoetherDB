//! What each user can and cannot do, over real connections and with the real commands.

mod common;

use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::thread;
use std::time::{Duration, Instant};

use common::*;
use noether_server::protocol::{ErrorCode, Request, Response};
use noether_server::{
    Rights, Server, Settings, UserError, create_namespace, create_user, grant, list_namespaces,
    revoke, set_password,
};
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

/// Every start is refused, and not only the one right after the loss.
#[test]
fn losing_the_last_revoke_stops_the_start() {
    let (folder, db) = database();
    create_user(&db, USER, PASSWORD).unwrap();
    grant(&db, USER, b"app", BOTH).unwrap();
    revoke(&db, USER, b"app", BOTH).unwrap();
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    changes.delete(&3_u64.to_be_bytes()).unwrap();
    db.close().unwrap();
    for _ in 0..2 {
        let shown = run_program(&["--port", "0"], &folder.0).err();
        assert!(shown.expect("it started").contains("change of access"));
        let (success, shown) = run(&["list-users"], &folder.0);
        assert!(!success && shown.contains("change of access"), "{shown}");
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
        "local operator: created the user \"ana\"",
        "local operator: created the user \"bia\"",
        "local operator: granted read and write on \"app\" to \"ana\"",
        "local operator: granted read on \"app\" to \"bia\"",
        "local operator: revoked write on \"app\" from \"ana\"",
    ];
    let lines = changes
        .lines()
        .take(expected.len())
        .map(|line| line.split_once(' '));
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
        vec!["list-namespaces"],
        vec!["create-namespace", "--namespace", "app"],
        vec!["remove-user", "--user", USER],
        vec!["remove-namespace", "--namespace", "app", "--confirm", "app"],
        vec!["set-quota", "--namespace", "app", "--pages", "5"],
        vec!["set-quota", "--namespace", "app", "--no-limit"],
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
    #[cfg(unix)]
    set_mode(dir, 0o700);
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
    #[cfg(unix)]
    set_mode(&dir.join("wal"), 0o700);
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

/// Everything is set up with the server stopped, and it works in the first start.
#[test]
fn a_new_database_is_ready_in_the_first_start() {
    let (files, folder) = (Folder::new(), Folder::new());
    let dir = &folder.0;
    let file = password_file(&files, PASSWORD);
    let create = ["create-namespace", "--namespace", "app"];
    // Only a user creates the database.
    assert!(run(&create, dir).1.contains("no database"));
    assert!(!dir.exists());
    works(
        &["create-user", "--user", USER, "--password-file", &file],
        dir,
    );
    assert!(
        run(&on("grant", USER, &["--read"]), dir)
            .1
            .contains("no namespace")
    );
    assert!(works(&create, dir).contains("namespace created"));
    // It gives no access by itself.
    assert!(works(&["list-users"], dir).contains("no access"));
    works(&on("grant", USER, &["--read", "--write"]), dir);

    let (mut child, address) = run_program(&["--port", "0"], dir).unwrap();
    let busy = run(&["create-namespace", "--namespace", "late"], dir);
    let mut client = connect_to(&address);
    client.ask(login(USER, PASSWORD), Response::Done);
    let [get, put, ..] = requests(b"app");
    client.ask(put, Response::Done);
    client.ask(get, Response::Value(b"x"));
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!busy.0 && busy.1.contains("another program"), "{}", busy.1);

    // The one that exists keeps its data and its access.
    let access = works(&["list-users"], dir);
    let (success, shown) = run(&create, dir);
    assert!(!success && shown.contains("already exists"), "{shown}");
    assert_eq!(works(&["list-users"], dir), access);
    for name in ["", &"x".repeat(256)] {
        let (success, shown) = run(&["create-namespace", "--namespace", name], dir);
        assert!(!success && shown.contains("empty or too large"), "{shown}");
    }
    let db = folder.open();
    let app = db.namespace(b"app").unwrap().unwrap();
    assert_eq!(app.get(b"ana").unwrap().as_deref(), Some(&b"x"[..]));
    assert!(db.namespace(b"late").unwrap().is_none());
    db.close().unwrap();
}

/// No program can receive such a name as an argument, but the library can.
#[test]
fn internal_namespaces_cannot_be_created_by_hand() {
    let (_folder, db) = database();
    create_user(&db, USER, PASSWORD).unwrap();
    for name in [&b"\0"[..], b"\0new", INTERNAL, CHANGES] {
        let refused = create_namespace(&db, name);
        assert!(matches!(refused, Err(UserError::InternalNamespace)));
    }
    assert!(db.namespace(b"\0new").unwrap().is_none());
}

#[test]
fn a_user_can_be_removed_and_created_again_with_the_program() {
    let (files, folder) = (Folder::new(), Folder::new());
    let dir = &folder.0;
    let file = password_file(&files, PASSWORD);
    let create = |user| ["create-user", "--user", user, "--password-file", &file];
    let remove = |user| ["remove-user", "--user", user];
    works(&create(USER), dir);
    works(&create("bia"), dir);
    works(&["create-namespace", "--namespace", "app"], dir);
    works(&on("grant", "bia", &["--read", "--write"]), dir);
    let (success, shown) = run(&remove(USER), dir);
    assert!(!success && shown.contains("administrator"), "{shown}");
    assert!(run(&remove("eva"), dir).1.contains("no user"));
    assert!(works(&remove("bia"), dir).contains("user removed"));
    assert!(!run(&remove("bia"), dir).0);

    let answer = |request: Request<'_>| {
        let (mut child, address) = run_program(&["--port", "0"], dir).unwrap();
        let mut client = connect_to(&address);
        client.send(1, login("bia", PASSWORD));
        let first = client.frame();
        client.send(1, request);
        let second = client.frame();
        child.kill().unwrap();
        child.wait().unwrap();
        (first, second)
    };
    let get = requests(b"app")[0];
    let (login, _) = answer(get);
    let failed = error(ErrorCode::LoginFailed);
    assert_eq!(Response::decode(&login), Ok((1, failed)));
    works(&create("bia"), dir);
    let (login, get) = answer(get);
    assert_eq!(Response::decode(&login), Ok((1, Response::Done)));
    assert_eq!(Response::decode(&get), Ok((1, denied())));

    let changes = works(&["list-changes"], dir);
    let about: Vec<_> = changes
        .lines()
        .filter(|line| line.contains("bia"))
        .collect();
    let expected = ["created", "granted", "removed", "created"];
    assert_eq!(about.len(), expected.len(), "{changes}");
    assert!(
        about
            .iter()
            .zip(expected)
            .all(|(line, what)| line.contains(what))
    );
}

#[test]
fn a_namespace_can_be_removed_and_created_again_with_the_program() {
    let (files, folder) = (Folder::new(), Folder::new());
    let dir = &folder.0;
    let file = password_file(&files, PASSWORD);
    works(
        &["create-user", "--user", USER, "--password-file", &file],
        dir,
    );
    let create = ["create-namespace", "--namespace", "app"];
    works(&create, dir);
    works(&on("grant", USER, &["--read", "--write"]), dir);
    let mut db = folder.open();
    let app = db.namespace(b"app").unwrap().unwrap();
    for n in 0..200_u8 {
        app.put(&[n; 100], &[n; 20_000]).unwrap();
    }
    drop(app);
    let used = db.verify().unwrap().pages;
    db.close().unwrap();

    // Without the right confirmation, nothing changes.
    let remove = ["remove-namespace", "--namespace", "app"];
    let before = contents(dir);
    for confirm in [&[][..], &["--confirm", "App"], &["--confirm", ""]] {
        let (success, shown) = run(&[&remove[..], confirm].concat(), dir);
        assert!(!success && shown.contains("to confirm"), "{shown}");
        assert!(contents(dir) == before);
    }
    let missing = ["remove-namespace", "--namespace", "two", "--confirm", "two"];
    assert!(run(&missing, dir).1.contains("no namespace"));
    let remove = [&remove[..], &["--confirm", "app"]].concat();
    assert!(works(&remove, dir).contains("namespace removed"));
    assert!(!run(&remove, dir).0);
    assert!(works(&["list-users"], dir).contains("no access"));

    // The pages go on being freed in the next openings.
    let mut db = folder.open();
    let start = Instant::now();
    while db.verify().unwrap().pages > used / 10 {
        assert!(start.elapsed() < PATIENCE, "the pages were not freed");
        thread::sleep(Duration::from_millis(1));
    }
    assert_eq!(db.verify().unwrap().leaked, 0);
    db.close().unwrap();

    works(&create, dir);
    let (mut child, address) = run_program(&["--port", "0"], dir).unwrap();
    let mut client = connect_to(&address);
    client.ask(login(USER, PASSWORD), Response::Done);
    for request in requests(b"app") {
        client.ask(request, denied());
    }
    child.kill().unwrap();
    child.wait().unwrap();
    let changes = works(&["list-changes"], dir);
    assert!(
        changes.contains("removed the namespace \"app\""),
        "{changes}"
    );
    assert!(changes.contains("finished removing the namespace \"app\""));
}

/// Without login, nothing else reads the changes when the server starts.
#[test]
fn a_start_without_login_finishes_a_removal() {
    let (folder, db) = database();
    create_user(&db, USER, PASSWORD).unwrap();
    // The third change: version, action, no rights, number, time, two empty names.
    let removal = [
        &[1, 7, 0][..],
        &2_u64.to_le_bytes(),
        &[0; 8],
        &[0, 0],
        b"app",
    ]
    .concat();
    let changes = db.namespace(CHANGES).unwrap().unwrap();
    changes.put(&2_u64.to_be_bytes(), &removal).unwrap();
    drop(changes);
    let server = serve(db, folder, Settings::default(), false);
    let get = requests(b"app")[0];
    server.connect().ask(get, denied());
    check(&mut server.connect(), b"two", BOTH);
}

/// More than what the storage gives at once, with internal names at the start of it.
#[test]
fn every_namespace_is_listed_except_the_internal_ones() {
    let folder = Folder::new();
    let dir = &folder.0;
    let db = folder.open();
    assert!(list_namespaces(&db).unwrap().is_empty());
    create_user(&db, USER, PASSWORD).unwrap();
    // The server keeps things in these, and has more than one.
    assert!(db.namespace(INTERNAL).unwrap().is_some());
    db.create_namespace(b"\0app").unwrap();
    assert!(list_namespaces(&db).unwrap().is_empty());
    db.close().unwrap();
    assert!(works(&["list-namespaces"], dir).starts_with("no namespace yet\n"));

    let db = folder.open();
    let long = [0xff; 255];
    let strange = [&b"\x01"[..], b"a\nb\" \x1b[2J", b"\xff\n", &long];
    let mut expected: Vec<Vec<u8>> = strange.map(Vec::from).into();
    expected.extend((0..2100).map(|n| format!("n{n:04}").into_bytes()));
    for name in &expected {
        db.create_namespace(name).unwrap();
    }
    expected.sort();
    assert!(list_namespaces(&db).unwrap() == expected);
    // Also the ones where a part ends, which is not the same with internal names.
    for name in ["n0000", "n0994", "n0995", "n0996", "n1000", "n2099"] {
        db.remove_namespace(name.as_bytes()).unwrap();
        expected.retain(|other| other != name.as_bytes());
        assert!(list_namespaces(&db).unwrap() == expected, "{name}");
    }
    db.close().unwrap();

    let output = program(&["list-namespaces"], dir).output().unwrap();
    assert!(output.status.success());
    let shown = String::from_utf8(output.stdout).unwrap();
    // One line each, whatever is in the name.
    assert_eq!(shown.lines().count(), expected.len());
    assert!(shown.starts_with("\"\\u{1}\"\n\"a\\nb\\\" \\u{1b}[2J\"\n\"n0001\"\n"));
    assert!(shown.contains("\n\"\\xff\\n\"\n") && !shown.contains("access"));
    let (mut child, _) = run_program(&["--port", "0"], dir).unwrap();
    let busy = run(&["list-namespaces"], dir);
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!busy.0 && busy.1.contains("another program"), "{}", busy.1);
}

/// Databases from before permissions have a user and no record of any change.
#[test]
fn a_user_from_before_permissions_logs_in_and_can_be_given_access() {
    let (_newer, with_permissions) = database();
    create_user(&with_permissions, USER, PASSWORD).unwrap();
    let users = with_permissions.namespace(INTERNAL).unwrap().unwrap();
    let record = users.get(USER.as_bytes()).unwrap().unwrap();
    // The first version of the record had no number of the change.
    let record = [&[1], &record[9..]].concat();
    drop(with_permissions);
    let (folder, db) = database();
    let users = db.create_namespace(INTERNAL).unwrap();
    users.put(USER.as_bytes(), &record).unwrap();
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

/// Every key and value of the namespaces for data.
fn dump(db: &Db) -> BTreeMap<(Vec<u8>, Vec<u8>), Vec<u8>> {
    let mut all = BTreeMap::new();
    for name in [&b"app"[..], b"two"] {
        let namespace = db.namespace(name).unwrap().unwrap();
        let scan = namespace.range_scan(Bound::Unbounded, Bound::Unbounded, 1000, usize::MAX);
        for (key, value) in scan.unwrap().items {
            all.insert((name.to_vec(), key), value);
        }
    }
    all
}

/// Random access that changes between starts, with several connections for each user
/// at the same time. Each answer and the final contents are the ones of a simple model.
#[test]
fn many_users_and_connections_match_a_simple_model() {
    const USERS: [&str; 3] = ["ana", "bia", "eva"];
    const SPACES: [&[u8]; 4] = [b"app", b"two", b"missing", CHANGES];
    let (mut folder, mut db) = database();
    for user in USERS {
        create_user(&db, user, PASSWORD).unwrap();
    }
    let mut random = 1_u64;
    let mut below = move |n: u64| {
        random = random
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1);
        (random >> 33) % n
    };
    let mut rights = [[Rights::default(); 2]; 3];
    let mut expected = dump(&db);
    let (mut refused, mut accepted) = (0, 0);
    for round in 0..5_u8 {
        for _ in 0..6 {
            let (user, space) = (below(3) as usize, below(2) as usize);
            let (read, write) = (below(2) == 0, below(2) == 0);
            let had = &mut rights[user][space];
            if below(3) > 0 {
                grant(&db, USERS[user], SPACES[space], Rights { read, write }).unwrap();
                (had.read, had.write) = (had.read || read, had.write || write);
            } else {
                revoke(&db, USERS[user], SPACES[space], Rights { read, write }).unwrap();
                (had.read, had.write) = (had.read && !read, had.write && !write);
            }
        }
        let server = serve(db, folder, Settings::default(), true);
        thread::scope(|scope| {
            let mut threads = Vec::new();
            for connection in 0..6_u8 {
                let user = usize::from(connection % 3);
                let plan: Vec<_> = (0..200)
                    .map(|_| (below(4) as usize, below(4) as u8, below(20) as u8))
                    .collect();
                let (server, rights) = (&server, &rights);
                threads.push(scope.spawn(move || {
                    let mut client = connect(server, USERS[user]);
                    let mut mine = BTreeMap::new();
                    let mut counts = (0, 0);
                    for (batch, plan) in plan.chunks(20).enumerate() {
                        let mut waiting = BTreeMap::new();
                        for (n, &(space, kind, key)) in plan.iter().enumerate() {
                            // Different keys in a batch, as it is answered in any order.
                            let key = [round, connection, key, n as u8];
                            let value = [batch as u8, n as u8];
                            let namespace = SPACES[space];
                            let had = rights[user].get(space).copied().unwrap_or_default();
                            let place = (space, key);
                            let request = match kind {
                                0 => Request::Get {
                                    namespace,
                                    key: &key,
                                },
                                1 => Request::Scan {
                                    namespace,
                                    start: Bound::Included(&key),
                                    end: Bound::Included(&key),
                                    limit: 5,
                                },
                                2 => Request::Delete {
                                    namespace,
                                    key: &key,
                                },
                                _ => Request::Put {
                                    namespace,
                                    key: &key,
                                    value: &value,
                                },
                            };
                            let id = (batch * 100 + n + 1) as u64;
                            client.send(id, request);
                            let allowed = if kind < 2 { had.read } else { had.write };
                            waiting.insert(id, (allowed, kind, place, mine.get(&place).copied()));
                            if allowed && kind == 2 {
                                mine.remove(&place);
                            } else if allowed && kind == 3 {
                                mine.insert(place, value);
                            }
                        }
                        while !waiting.is_empty() {
                            let frame = client.frame();
                            let (id, response) = Response::decode(&frame).unwrap();
                            let (allowed, kind, (_, key), old) =
                                waiting.remove(&id).expect("answered twice");
                            let expected = match (allowed, kind, &old) {
                                (false, ..) => denied(),
                                (_, 0, None) => Response::NotFound,
                                (_, 0, Some(old)) => Response::Value(old),
                                (_, 1, old) => Response::Items {
                                    items: old.iter().map(|old| (&key[..], &old[..])).collect(),
                                    more: false,
                                },
                                _ => Response::Done,
                            };
                            assert_eq!(response, expected);
                            match allowed {
                                true => counts.1 += 1,
                                false => counts.0 += 1,
                            }
                        }
                    }
                    (mine, counts)
                }));
            }
            for thread in threads {
                let (mine, counts) = thread.join().unwrap();
                refused += counts.0;
                accepted += counts.1;
                for ((space, key), value) in mine {
                    let place = (SPACES[space].to_vec(), key.to_vec());
                    expected.insert(place, value.to_vec());
                }
            }
        });
        folder = server.stop();
        db = folder.open();
        // Nothing that was refused is here, and nothing that was accepted is missing.
        assert_eq!(dump(&db), expected, "round {round}");
        assert!(db.namespace(b"missing").unwrap().is_none());
    }
    db.close().unwrap();
    assert!(refused > 500 && accepted > 500, "{refused} {accepted}");
}

/// The stored password goes back to an older one, as after a crash in the middle of a
/// change. The program says who is out and what to do, and the others go on.
#[test]
fn a_user_with_an_outdated_password_is_told_and_only_that_one_is_out() {
    let (folder, db) = database();
    for user in ["ana", "bia"] {
        create_user(&db, user, PASSWORD).unwrap();
    }
    let go_back = |db: &Db, user: &str| {
        let users = db.namespace(INTERNAL).unwrap().unwrap();
        let record = users.get(user.as_bytes()).unwrap().unwrap();
        set_password(db, user, WRONG).unwrap();
        users.put(user.as_bytes(), &record).unwrap();
    };
    go_back(&db, "bia");
    db.close().unwrap();
    let dir = &folder.0;
    let start = || {
        let (mut server, address) = run_program(&["--port", "0"], dir).unwrap();
        for password in [PASSWORD, WRONG] {
            let refused = error(ErrorCode::LoginFailed);
            connect_to(&address).ask(login("bia", password), refused);
        }
        connect_to(&address).ask(login("ana", PASSWORD), Response::Done);
        server.kill().unwrap();
        let mut shown = String::new();
        let stderr = server.stderr.as_mut().unwrap();
        stderr.read_to_string(&mut shown).unwrap();
        shown
    };
    let shown = start();
    let warning = "warning: \"bia\" cannot log in: the stored password is not from the last";
    assert!(
        shown.contains(warning) && shown.contains("set-password"),
        "{shown}"
    );
    assert!(!shown.contains("\"ana\" cannot"), "{shown}");
    let listed = works(&["list-users"], dir);
    assert_eq!(listed.matches("cannot log in").count(), 1, "{listed}");
    let bia = listed.find("\"bia\"").unwrap();
    assert!(listed.find("cannot log in").unwrap() > bia, "{listed}");

    // With everyone out, it does not say that there is no user.
    let db = folder.open();
    go_back(&db, "ana");
    db.close().unwrap();
    let shown = run_program(&["--port", "0"], dir).err().unwrap();
    assert!(shown.contains("no user can log in") && shown.contains("set-password"));
    assert!(!shown.contains("create-user"), "{shown}");

    let db = folder.open();
    for user in ["ana", "bia"] {
        set_password(&db, user, PASSWORD).unwrap();
    }
    db.close().unwrap();
    assert!(!works(&["list-users"], dir).contains("cannot log in"));
    let server = serve(folder.open(), folder, Settings::default(), true);
    for user in ["ana", "bia"] {
        connect(&server, user);
    }
}

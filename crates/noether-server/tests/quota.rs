//! Quotas set by the commands, and what a client sees at the limit.

mod common;

use std::collections::BTreeMap;
use std::ops::Bound;
use std::path::Path;
use std::process::Stdio;
use std::sync::atomic::{AtomicU32, Ordering::SeqCst};
use std::thread;
use std::time::Instant;

use common::*;
use noether_server::protocol::{ErrorCode, Request, Response};
use noether_server::{
    Settings, UserError, create_namespace, create_user, describe_namespaces, grant, set_quota,
};
use noether_storage::PAGE_SIZE;

fn run(args: &[&str], dir: &Path) -> (bool, String) {
    let output = program(args, dir).output().unwrap();
    (output.status.success(), text(&output))
}

fn works(args: &[&str], dir: &Path) -> String {
    let (success, shown) = run(args, dir);
    assert!(success, "{args:?}: {shown}");
    shown
}

fn limit<'a>(name: &'a str, pages: &'a str) -> Vec<&'a str> {
    vec!["set-quota", "--namespace", name, "--pages", pages]
}

fn put<'a>(namespace: &'a [u8], key: &'a [u8], value: &'a [u8]) -> Request<'a> {
    Request::Put {
        namespace,
        key,
        value,
    }
}

/// `ana` can use `app` and `two`.
fn database() -> Folder {
    let folder = Folder::new();
    let db = folder.open();
    create_user(&db, USER, PASSWORD).unwrap();
    for name in [&b"app"[..], b"two"] {
        create_namespace(&db, name).unwrap();
        grant(&db, USER, name, BOTH).unwrap();
    }
    db.close().unwrap();
    folder
}

/// Limit and pages in use of `app`.
fn quota_of_app(folder: &Folder) -> Option<(u64, u64)> {
    let db = folder.open();
    let all = describe_namespaces(&db).unwrap();
    let app = all.into_iter().find(|space| space.name == b"app").unwrap();
    db.close().unwrap();
    app.quota.unwrap().map(|quota| (quota.limit, quota.used))
}

#[test]
fn a_client_is_told_that_the_quota_is_used_up() {
    let folder = database();
    let dir = &folder.0;
    assert!(works(&limit("app", "4"), dir).contains("quota set"));
    let server = serve(folder.open(), folder, Settings::default(), true);
    let mut client = server.connect();
    client.log_in();
    // Large values take pages of their own.
    let large = [7; 9000];
    client.ask(put(b"app", b"a", &large), Response::Done);
    let refused = error(ErrorCode::QuotaExceeded);
    for _ in 0..3 {
        client.ask(put(b"app", b"b", &large), refused.clone());
    }
    // It had no effect, the connection goes on, and everything else works.
    let [namespace, key] = [&b"app"[..], b"b"];
    client.ask(Request::Get { namespace, key }, Response::NotFound);
    client.ask(put(b"app", b"b", b"small"), Response::Done);
    client.ask(put(b"two", b"b", &large), Response::Done);
    client.ask(put(b"app", b"a", &large), Response::Done);
    let key = b"a";
    client.ask(Request::Get { namespace, key }, Response::Value(&large));
    client.ask(Request::Delete { namespace, key }, Response::Done);
    client.ask(put(b"app", b"c", &large), Response::Done);
    // Whoever cannot write there does not learn that there is a quota.
    client.ask(put(b"missing", b"b", &large), error(ErrorCode::NoAccess));
    drop(client);
    let folder = server.stop();
    assert_eq!(quota_of_app(&folder), Some((4, 4)));

    works(
        &["set-quota", "--namespace", "app", "--no-limit"],
        &folder.0,
    );
    let server = serve(folder.open(), folder, Settings::default(), true);
    let mut client = server.connect();
    client.log_in();
    client.ask(put(b"app", b"d", &large), Response::Done);
}

#[test]
fn quotas_are_listed_with_what_is_in_use() {
    let folder = database();
    let dir = &folder.0;
    let list = || {
        let output = program(&["list-namespaces"], dir).output().unwrap();
        assert!(output.status.success());
        String::from_utf8(output.stdout).unwrap()
    };
    assert_eq!(list(), "\"app\"\n\"two\"\n");
    // It already has data when it gets the first limit.
    let db = folder.open();
    let app = db.namespace(b"app").unwrap().unwrap();
    app.put(b"a", &[7; 9000]).unwrap();
    drop(app);
    db.close().unwrap();
    works(&limit("app", "10"), dir);
    assert_eq!(list(), "\"app\": 4 of 10 pages of 4 KiB in use\n\"two\"\n");
    // Lower than what is in use, which removes nothing.
    works(&limit("app", "2"), dir);
    works(&limit("two", "1"), dir);
    let expected = "\"app\": 4 of 2 pages of 4 KiB in use\n\"two\": 1 of 1 pages of 4 KiB in use\n";
    assert_eq!(list(), expected);
    // Taking away what is not there is not a mistake.
    for _ in 0..2 {
        works(&["set-quota", "--namespace", "app", "--no-limit"], dir);
        assert_eq!(list(), "\"app\"\n\"two\": 1 of 1 pages of 4 KiB in use\n");
    }
    // Another namespace with the same name starts without one.
    works(
        &["remove-namespace", "--namespace", "two", "--confirm", "two"],
        dir,
    );
    works(&["create-namespace", "--namespace", "two"], dir);
    assert_eq!(list(), "\"app\"\n\"two\"\n");
}

#[test]
fn a_quota_is_only_for_a_namespace_that_exists() {
    let folder = database();
    let dir = &folder.0;
    for name in ["missing", "", "App"] {
        let (success, shown) = run(&limit(name, "5"), dir);
        assert!(!success && shown.contains("no namespace"), "{shown}");
    }
    let db = folder.open();
    // With a limit there, nobody could change users or access anymore.
    for name in [INTERNAL, b"\0access", b"\0missing"] {
        for pages in [Some(1), None] {
            let result = set_quota(&db, name, pages);
            assert!(matches!(result, Err(UserError::InternalNamespace)));
        }
    }
    let result = set_quota(&db, &[b'x'; 5000], Some(1));
    assert!(matches!(result, Err(UserError::NoSuchNamespace)));
    db.close().unwrap();
    let (mut child, _) = run_program(&["--port", "0"], dir).unwrap();
    let (success, shown) = run(&limit("app", "5"), dir);
    child.kill().unwrap();
    child.wait().unwrap();
    assert!(!success && shown.contains("another program"), "{shown}");
    assert_eq!(quota_of_app(&folder), None);
}

/// Each client has its own keys. A refused write leaves the value from before, and the
/// connection goes on.
#[test]
fn refused_writes_change_nothing_for_any_client() {
    const LIMIT: u64 = 40;
    let folder = database();
    works(&limit("app", &LIMIT.to_string()), &folder.0);
    let server = serve(folder.open(), folder, Settings::default(), true);
    let refused = AtomicU32::new(0);
    let models: Vec<_> = thread::scope(|scope| {
        let threads: Vec<_> = (0..3_u8)
            .map(|t| {
                let (server, refused) = (&server, &refused);
                scope.spawn(move || {
                    let mut client = server.connect();
                    client.log_in();
                    let mut model = BTreeMap::new();
                    let mut rng = u32::from(t) + 1;
                    let mut below = |n: u32| {
                        rng = rng.wrapping_mul(1_103_515_245).wrapping_add(12_345);
                        (rng >> 16) % n
                    };
                    for i in 0..250_u32 {
                        let key = [t, below(8) as u8];
                        let (namespace, key) = (&b"app"[..], &key[..]);
                        if below(5) == 0 {
                            model.remove(key);
                            client.ask(Request::Delete { namespace, key }, Response::Done);
                        } else {
                            let len = [10, 900, 9000, 20_000][below(4) as usize];
                            let value = vec![i as u8; len];
                            client.send(1, put(namespace, key, &value));
                            let frame = client.frame();
                            match Response::decode(&frame).unwrap().1 {
                                Response::Done => _ = model.insert(key.to_vec(), value),
                                other => {
                                    assert_eq!(other, error(ErrorCode::QuotaExceeded));
                                    refused.fetch_add(1, SeqCst);
                                }
                            }
                        }
                        let expected = match model.get(key) {
                            Some(value) => Response::Value(value),
                            None => Response::NotFound,
                        };
                        client.ask(Request::Get { namespace, key }, expected);
                    }
                    model
                })
            })
            .collect();
        let joined = threads.into_iter().map(|thread| thread.join().unwrap());
        joined.collect()
    });
    assert!(refused.into_inner() > 0);
    let folder = server.stop();
    let db = folder.open();
    // Compares the count with the pages.
    db.verify_shared().unwrap();
    let app = db.namespace(b"app").unwrap().unwrap();
    assert!(app.quota().unwrap().unwrap().used <= LIMIT);
    for (key, value) in models.iter().flatten() {
        assert!(app.get(key).unwrap().as_ref() == Some(value), "{key:?}");
    }
    let all = app.range_scan(Bound::Unbounded, Bound::Unbounded, 100, usize::MAX);
    let expected: usize = models.iter().map(BTreeMap::len).sum();
    assert_eq!(all.unwrap().items.len(), expected);
}

/// The program is killed at any moment. The quota is the one from before or the new one,
/// always with the right count, and the data stays.
#[test]
fn an_interrupted_command_leaves_the_old_quota_or_the_new_one() {
    const KEYS: u16 = 1500;
    let folder = database();
    let dir = &folder.0;
    let db = folder.open();
    let app = db.namespace(b"app").unwrap().unwrap();
    for i in 0..KEYS {
        let pending = app.start_put(&i.to_be_bytes(), &[7; 900]).unwrap();
        // The last one waits for all of them.
        if i + 1 == KEYS {
            pending.wait().unwrap();
        }
    }
    drop(app);
    db.close().unwrap();
    let began = Instant::now();
    works(&limit("app", "9000"), dir);
    let whole = began.elapsed();
    let mut before = quota_of_app(&folder);
    let used = before.unwrap().1;
    for step in 0..18_u32 {
        let pages = (9001 + step).to_string();
        let next = (step % 2 == 1).then(|| (u64::from(9001 + step), used));
        let args = match next {
            Some(_) => limit("app", &pages),
            None => vec!["set-quota", "--namespace", "app", "--no-limit"],
        };
        let mut command = program(&args, dir);
        command.stdout(Stdio::null()).stderr(Stdio::null());
        let mut child = command.spawn().unwrap();
        // The last two are never cut.
        let is_cut = step < 16;
        if is_cut {
            thread::sleep(whole * step / 12);
            let _ = child.kill();
        }
        let status = child.wait().unwrap();
        assert!(is_cut || status.success());
        let now = quota_of_app(&folder);
        assert!(now == before || now == next, "{step}: {now:?}");
        assert!(!status.success() || now == next, "{step}: {now:?}");
        let db = folder.open();
        let report = db.verify_shared().unwrap();
        assert_eq!(report.leaked, 0);
        let app = db.namespace(b"app").unwrap().unwrap();
        let (first, last) = (app.get(&[0, 0]), app.get(&(KEYS - 1).to_be_bytes()));
        assert_eq!(first.unwrap(), Some(vec![7; 900]));
        assert_eq!(last.unwrap(), Some(vec![7; 900]));
        before = now;
    }
    assert_eq!(before, Some((9018, used)));
}

fn crc32(bytes: &[u8]) -> u32 {
    !bytes.iter().fold(u32::MAX, |crc, byte| {
        (0..8).fold(crc ^ u32::from(*byte), |crc, _| {
            (crc >> 1) ^ (0xedb8_8320 & (crc & 1).wrapping_neg())
        })
    })
}

/// Makes the only quota one byte shorter than it should be, in a page that is intact.
fn damage_the_quota(dir: &Path) {
    let mut damaged = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let file = entry.unwrap().path();
        let mut bytes = std::fs::read(&file).unwrap_or_default();
        for page in bytes.as_chunks_mut::<PAGE_SIZE>().0 {
            // The lengths of the key and of the value, and the beginning of the key.
            let cell = [
                &264_u16.to_le_bytes()[..],
                &16_u32.to_le_bytes(),
                &[255; 256],
            ]
            .concat();
            let sum = u32::from_le_bytes(page[..4].try_into().unwrap());
            if sum != crc32(&page[4..]) {
                continue;
            }
            if let Some(at) = page.windows(cell.len()).position(|bytes| bytes == cell) {
                page[at + 2] = 15;
                let sum = crc32(&page[4..]);
                page[..4].copy_from_slice(&sum.to_le_bytes());
                damaged += 1;
            }
        }
        if damaged > 0 {
            std::fs::write(&file, bytes).unwrap();
            break;
        }
    }
    assert_eq!(damaged, 1);
}

/// It is told together with what to do, does not hide the other namespaces, and that
/// really fixes it.
#[test]
fn a_damaged_quota_is_told_and_can_be_fixed() {
    let folder = database();
    works(&limit("app", "10"), &folder.0);
    damage_the_quota(&folder.0);
    let shown = works(&["list-namespaces"], &folder.0);
    let lines: Vec<_> = shown.lines().collect();
    assert!(lines[0].starts_with("\"app\": the quota is damaged"));
    assert!(lines[0].contains("--no-limit") && lines[0].contains("--pages"));
    assert_eq!(lines[1], "\"two\"", "{shown}");

    // The server still runs, and only refuses what needs the quota.
    let server = serve(folder.open(), folder, Settings::default(), true);
    let mut client = server.connect();
    client.log_in();
    let large = [7; 9000];
    client.ask(put(b"app", b"a", &large), error(ErrorCode::Internal));
    client.ask(put(b"two", b"a", &large), Response::Done);
    drop(client);
    let folder = server.stop();

    let (success, _) = run(&limit("app", "20"), &folder.0);
    assert!(!success, "the count is not known");
    let no_limit = ["set-quota", "--namespace", "app", "--no-limit"];
    works(&no_limit, &folder.0);
    assert_eq!(quota_of_app(&folder), None);
    works(&limit("app", "20"), &folder.0);
    assert_eq!(quota_of_app(&folder), Some((20, 1)));
    folder.open().verify().unwrap();
}

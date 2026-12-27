//! The part of the queue that each user can have (D10).

use super::*;
use crate::users::create_user;

const SHARE: u64 = 6;

fn settings() -> Settings {
    Settings {
        requests_per_user: SHARE as usize,
        ..Settings::default()
    }
}

const BUSY: Response<'_> = Response::Error(ErrorCode::Busy);
/// All with the password `x`.
const USERS: [&str; 3] = ["ana", "bob", "eve"];

/// Every user can reach everything.
fn start_shared(settings: Settings) -> Running {
    let (data, log) = <(Memory, Memory)>::default();
    let db = open(&data, &log);
    for name in [&b"app"[..], b"other"] {
        db.create_namespace(name).unwrap();
    }
    for user in USERS {
        create_user(&db, user, PASSWORD).unwrap();
        for namespace in [&b"app"[..], b"other"] {
            let (read, write) = (true, true);
            assert!(crate::grant(&db, user, namespace, Rights { read, write }).unwrap());
        }
    }
    let users = Users::load(&db).unwrap();
    start_with(settings, users, data, log, db)
}

const PASSWORD: &str = "correct horse battery";

impl Running {
    fn connect_as(&self, user: &str) -> Client {
        let stream = TcpStream::connect(self.address).unwrap();
        stream.set_read_timeout(Some(PATIENCE)).unwrap();
        let mut client = Client(stream);
        let password = PASSWORD;
        client.send(1, Request::Login { user, password });
        client.expect_all(1..=1, &Response::Done);
        client
    }

    fn free_places(&self, user: &str) -> u64 {
        self.logins.by_user.of(user).available_permits() as u64
    }

    fn wait_for_places(&self, user: &str, places: u64) {
        let start = Instant::now();
        while self.free_places(user) != places {
            assert!(start.elapsed() < PATIENCE, "the places never came back");
            thread::sleep(Duration::from_millis(1));
        }
    }
}

#[test]
fn many_connections_of_a_user_do_not_take_the_places_of_another() {
    let mut server = start_shared(settings());
    let mut many: Vec<_> = (0..5).map(|_| server.connect_as("ana")).collect();
    let mut other = server.connect_as("bob");
    server.hold();
    // Two each, until the part of the user is full.
    for (first, client) in (1..).step_by(2).zip(&mut many[..3]) {
        client.send_puts(first..=first + 1);
        server.wait_until_applied(first..=first + 1);
    }
    for (id, client) in (100..).zip(&mut many) {
        client.send_puts(id..=id);
        client.expect_all(id..=id, &BUSY);
        assert!(!server.is_applied(id));
    }
    // Another connection does not help, nor does a read.
    let mut late = server.connect_as("ana");
    late.send_get(1, b"other", b"old");
    late.expect_all(1..=1, &BUSY);
    // The other user has a whole part.
    other.send_puts(201..=200 + SHARE);
    server.wait_until_applied(201..=200 + SHARE);
    other.expect_silence();
    other.send_puts(300..=300);
    other.expect_all(300..=300, &BUSY);

    server.release(false);
    for (first, client) in (1..).step_by(2).zip(&mut many[..3]) {
        client.expect_all(first..=first + 1, &Response::Done);
    }
    other.expect_all(201..=200 + SHARE, &Response::Done);
    // Every connection goes on, also the ones that were refused.
    for (id, client) in (100..).zip(&mut many) {
        client.send_puts(id..=id);
        client.expect_all(id..=id, &Response::Done);
    }
    drop((many, other, late));
    server.stop(true).join().unwrap().close().unwrap();
}

/// Whoever got an answer can count on its place, without trying again.
#[test]
fn a_user_within_their_part_is_never_refused() {
    let mut server = start_shared(settings());
    let threads: Vec<_> = (0..2 * SHARE)
        .map(|t| {
            let mut client = server.connect_as(USERS[t as usize % 2]);
            thread::spawn(move || {
                let mut rng = t + 1;
                for id in 1..=300 {
                    rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695);
                    match rng >> 62 {
                        0 => {
                            client.send_puts(id..=id);
                            client.expect_all(id..=id, &Response::Done);
                        }
                        1 => {
                            client.send_get(id, b"other", b"old");
                            client.expect_all(id..=id, &Response::Value(b"1"));
                        }
                        2 => {
                            client.send_get(id, b"other", b"missing");
                            client.expect_all(id..=id, &Response::NotFound);
                        }
                        _ => {
                            client.send_get(id, b"nothing", b"old");
                            let denied = Response::Error(ErrorCode::NoAccess);
                            client.expect_all(id..=id, &denied);
                        }
                    }
                }
            })
        })
        .collect();
    for thread in threads {
        thread.join().unwrap();
    }
    for user in USERS {
        assert_eq!(server.free_places(user), SHARE);
    }
    server.stop(true).join().unwrap().close().unwrap();
}

#[test]
fn places_come_back_whatever_happens() {
    // Refused for lack of memory, after taking a place.
    let mut server = start_shared(Settings {
        memory: MAX_FRAME,
        ..settings()
    });
    let mut client = server.connect_as("ana");
    for id in 1..=3 * SHARE {
        let (namespace, limit) = (&b"app"[..], 1);
        let (start, end) = (std::ops::Bound::Unbounded, std::ops::Bound::Unbounded);
        client.send(
            id,
            Request::Scan {
                namespace,
                start,
                end,
                limit,
            },
        );
        client.expect_all(id..=id, &BUSY);
        assert_eq!(server.free_places("ana"), SHARE);
    }
    drop(client);
    server.stop(true).join().unwrap().close().unwrap();

    // The client leaves with writes on their way. They keep their places meanwhile, or
    // coming back would give more.
    let mut server = start_shared(settings());
    server.hold();
    let mut client = server.connect_as("ana");
    client.send_puts(1..=SHARE);
    server.wait_until_applied(1..=SHARE);
    drop(client);
    let mut client = server.connect_as("ana");
    client.send_puts(50..=50);
    client.expect_all(50..=50, &BUSY);
    server.release(false);
    server.wait_for_places("ana", SHARE);

    // The disk fails.
    server.hold();
    client.send_puts(101..=100 + SHARE);
    server.wait_until_applied(101..=100 + SHARE);
    assert_eq!(server.free_places("ana"), 0);
    server.release(true);
    client.expect_all(101..=100 + SHARE, &INTERNAL);
    assert_eq!(server.free_places("ana"), SHARE);
    // And all that comes later fails too, but is not refused as busy.
    for id in 1..=3 * SHARE {
        client.send_puts(id..=id);
        client.expect_all(id..=id, &INTERNAL);
    }
    drop(client);
    assert!(server.stop(true).join().unwrap().close().is_err());
}

#[test]
fn places_come_back_when_the_server_stops() {
    for patient in [true, false] {
        let mut server = start_shared(settings());
        let mut client = server.connect_as("ana");
        server.hold();
        client.send_puts(1..=SHARE);
        server.wait_until_applied(1..=SHARE);
        let stopping = server.stop(patient);
        if !patient {
            client.expect_end();
        }
        assert_eq!(server.free_places("ana"), 0);
        server.release(false);
        if patient {
            client.expect_all(1..=SHARE, &Response::Done);
        }
        drop(client);
        stopping.join().unwrap().close().unwrap();
        server.wait_for_places("ana", SHARE);
    }
}

#[test]
fn names_that_do_not_exist_take_no_memory() {
    let mut server = start_shared(settings());
    let mut client = server.connect_as("ana");
    for (id, user) in (1..).zip(["nobody", "Ana", "bob"]) {
        let mut guess = Client(TcpStream::connect(server.address).unwrap());
        guess.0.set_read_timeout(Some(PATIENCE)).unwrap();
        let password = "wrong";
        guess.send(id, Request::Login { user, password });
        let refused = Response::Error(ErrorCode::LoginFailed);
        guess.expect_all(id..=id, &refused);
        assert_eq!(server.logins.by_user.len(), 1);
    }
    client.send_puts(1..=1);
    client.expect_all(1..=1, &Response::Done);
    drop(client);
    server.stop(true).join().unwrap().close().unwrap();
}

/// Random writes, answers, clients that leave and others that come, against a count of
/// the places that each user has taken.
#[test]
fn places_match_a_simple_count() {
    for seed in 1..=4u64 {
        let mut server = start_shared(settings());
        let mut rng = seed;
        let mut below = |n: u64| {
            rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695);
            (rng >> 33) % n
        };
        let mut clients: Vec<(usize, Client, Vec<u64>)> = Vec::new();
        let mut taken = [0; USERS.len()];
        let mut refused = 0;
        server.hold();
        for id in 1..=250u64 {
            match below(12) {
                0 | 1 if clients.len() < 9 => {
                    let user = below(USERS.len() as u64) as usize;
                    clients.push((user, server.connect_as(USERS[user]), Vec::new()));
                }
                2 if !clients.is_empty() => {
                    // What it asked for goes on without it.
                    let gone = below(clients.len() as u64) as usize;
                    drop(clients.swap_remove(gone));
                }
                3 if below(3) == 0 => {
                    server.release(false);
                    for (_, client, waiting) in &mut clients {
                        for _ in 0..waiting.len() {
                            let frame = client.receive();
                            let (id, response) = Response::decode(&frame).unwrap();
                            assert_eq!(response, Response::Done);
                            waiting.retain(|other| *other != id);
                        }
                        assert!(waiting.is_empty());
                    }
                    // The ones without a client have no answer to wait for.
                    for user in USERS {
                        server.wait_for_places(user, SHARE);
                    }
                    taken = [0; USERS.len()];
                    server.hold();
                }
                _ if !clients.is_empty() => {
                    let client = below(clients.len() as u64) as usize;
                    let (user, client, waiting) = &mut clients[client];
                    client.send_puts(id..=id);
                    if taken[*user] == SHARE {
                        client.expect_all(id..=id, &BUSY);
                        assert!(!server.is_applied(id));
                        refused += 1;
                    } else {
                        server.wait_until_applied(id..=id);
                        taken[*user] += 1;
                        waiting.push(id);
                    }
                }
                _ => {}
            }
            for (user, taken) in USERS.iter().zip(taken) {
                assert_eq!(server.free_places(user), SHARE - taken, "seed {seed}");
            }
        }
        assert!(refused > 0);
        server.release(false);
        drop(clients);
        server.stop(true).join().unwrap().close().unwrap();
    }
}

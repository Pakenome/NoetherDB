//! The part of the queue that each user can have (D10).

use super::*;
use crate::live::Live;
use crate::users::{create_user, remove_user, set_password};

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
        loop {
            let free = self.free_places(user);
            if free == places {
                return;
            }
            let waited = start.elapsed();
            assert!(
                waited < PATIENCE,
                "{free} places are free, and not {places}"
            );
            thread::sleep(Duration::from_millis(1));
        }
    }

    /// Waits until an answer to the only connection of `user` cannot be sent. That answer
    /// already gave its place back, and with every slot of the connection taken, no other
    /// request uses it. So one place can stay free.
    fn wait_until_stuck(&self, user: &str) {
        const STEADY: Duration = Duration::from_millis(300);
        let start = Instant::now();
        let (mut last, mut since) = (self.free_places(user), start);
        while last > 1 || since.elapsed() < STEADY {
            assert!(
                start.elapsed() < PATIENCE,
                "the answers never stopped, with {last} places free"
            );
            thread::sleep(Duration::from_millis(1));
            let free = self.free_places(user);
            if free != last {
                (last, since) = (free, Instant::now());
            }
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

/// With the limits that the server really uses, the connections of a user add up.
#[test]
fn the_default_part_is_256_for_all_the_connections() {
    let settings = Settings::default();
    let each = settings.requests_per_connection as u64;
    let mut server = start_shared(settings);
    server.hold();
    let mut clients: Vec<_> = (0..8).map(|_| server.connect_as("ana")).collect();
    let ids = |n: usize| {
        let first = 1000 + n as u64 * each;
        first..=first + each - 1
    };
    for (n, client) in clients.iter_mut().enumerate() {
        client.send_puts(ids(n));
        server.wait_until_applied(ids(n));
    }
    assert_eq!(server.free_places("ana"), 0);
    for _ in 0..3 {
        let mut more = server.connect_as("ana");
        more.send_puts(1..=each);
        more.expect_all(1..=each, &BUSY);
    }
    let mut other = server.connect_as("bob");
    other.send_puts(5000..=5000);
    server.wait_until_applied(5000..=5000);
    server.release(false);
    other.expect_all(5000..=5000, &Response::Done);
    for (n, client) in clients.iter_mut().enumerate() {
        client.expect_all(ids(n), &Response::Done);
    }
    assert_eq!(server.free_places("ana"), 256);
    drop((clients, other));
    server.stop(true).join().unwrap().close().unwrap();
}

/// Clients that send a lot and leave in every way, also without receiving the answers or
/// in the middle of a request. The other user never notices.
#[test]
fn no_place_is_lost_with_clients_that_misbehave() {
    use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
    let mut settings = settings();
    settings.answer_deadline = Duration::from_millis(300);
    let mut server = start_shared(settings);
    let mut setup = server.connect_as("eve");
    let (namespace, key, value) = (&b"other"[..], &b"large"[..], &vec![7; 60_000][..]);
    setup.send(
        2,
        Request::Put {
            namespace,
            key,
            value,
        },
    );
    setup.expect_all(2..=2, &Response::Done);
    let (stop, busy) = (AtomicBool::new(false), AtomicU64::new(0));
    let clients: Vec<Vec<Client>> = (0..6)
        .map(|_| (0..12).map(|_| server.connect_as("ana")).collect())
        .collect();
    let mut calm = server.connect_as("bob");
    thread::scope(|scope| {
        let (stop, busy) = (&stop, &busy);
        let threads: Vec<_> = clients
            .into_iter()
            .enumerate()
            .map(|(t, clients)| {
                scope.spawn(move || {
                    for (n, mut client) in clients.into_iter().enumerate() {
                        let count = 20;
                        for id in 1..=count {
                            match (id + t as u64) % 3 {
                                0 => client.send_puts(id..=id),
                                1 => client.send_get(id, b"other", b"large"),
                                _ => client.send_get(id, b"other", b"old"),
                            }
                        }
                        match n % 4 {
                            // Leaves at once.
                            0 => {}
                            // Receives everything.
                            1 => {
                                for _ in 0..count {
                                    let frame = client.receive();
                                    let (_, response) = Response::decode(&frame).unwrap();
                                    busy.fetch_add(u64::from(response == BUSY), SeqCst);
                                }
                            }
                            // Stays without receiving until the server gives up.
                            2 => thread::sleep(Duration::from_millis(500)),
                            // Half of a request.
                            _ => {
                                let _ = client.0.write_all(&[200, 0, 0]);
                                let _ = client.0.shutdown(std::net::Shutdown::Write);
                                thread::sleep(Duration::from_millis(20));
                            }
                        }
                    }
                })
            })
            .collect();
        let calm = scope.spawn(move || {
            let mut rounds = 0;
            while !stop.load(SeqCst) {
                let first = 1 + rounds * SHARE;
                for id in first..first + SHARE {
                    calm.send_get(id, b"other", b"old");
                }
                calm.expect_all(first..=first + SHARE - 1, &Response::Value(b"1"));
                rounds += 1;
            }
            rounds
        });
        let results: Vec<_> = threads.into_iter().map(|thread| thread.join()).collect();
        stop.store(true, SeqCst);
        assert!(calm.join().unwrap() > 0);
        assert!(results.iter().all(Result::is_ok));
    });
    assert!(busy.load(SeqCst) > 0, "nobody went over their part");
    for user in USERS {
        server.wait_for_places(user, SHARE);
    }
    drop(setup);
    server.stop(true).join().unwrap().close().unwrap();
}

/// The answers fill every buffer, so the server gives up on the client. The answers that
/// were never sent give their places back.
#[test]
fn a_client_that_never_receives_does_not_keep_its_places() {
    let mut settings = settings();
    settings.answer_deadline = Duration::from_millis(500);
    let mut server = start_shared(settings);
    let mut client = server.connect_as("ana");
    let (namespace, key, value) = (&b"other"[..], &b"large"[..], &vec![7; 60_000][..]);
    client.send(
        1,
        Request::Put {
            namespace,
            key,
            value,
        },
    );
    client.expect_all(1..=1, &Response::Done);
    client.0.set_write_timeout(Some(PATIENCE)).unwrap();
    let mut get = Vec::new();
    let mut closed = false;
    let start = Instant::now();
    for id in 2.. {
        get.clear();
        Request::Get { namespace, key }
            .encode(id, &mut get)
            .unwrap();
        if client.0.write_all(&get).is_err() {
            closed = true;
            break;
        }
        // Slowly, or it would only be refused as busy.
        thread::sleep(Duration::from_millis(1));
        if start.elapsed() > PATIENCE {
            break;
        }
    }
    assert!(closed, "the server never gave up");
    server.wait_for_places("ana", SHARE);
    let mut client = server.connect_as("ana");
    client.send_puts(1..=SHARE);
    client.expect_all(1..=SHARE, &Response::Done);
    drop(client);
    server.stop(true).join().unwrap().close().unwrap();
}

/// Refused because the queue is full, after taking a place.
#[test]
fn places_come_back_when_the_queue_is_full() {
    let settings = Settings {
        queue: 1,
        ..Settings::default()
    };
    let each = settings.requests_per_connection as u64;
    let mut server = start_shared(settings);
    let mut client = server.connect_as("ana");
    let (mut refused, start) = (0, Instant::now());
    while refused == 0 {
        assert!(start.elapsed() < PATIENCE, "the queue was never full");
        // Far below the part of the user, so only the queue can refuse.
        for id in 1..=each {
            client.send_get(id, b"other", b"old");
        }
        for _ in 0..each {
            let frame = client.receive();
            refused += u64::from(Response::decode(&frame).unwrap().1 == BUSY);
        }
    }
    assert_eq!(server.free_places("ana"), 256);
    drop(client);
    server.stop(true).join().unwrap().close().unwrap();
}

/// A new password or a removal closes the connections, but what they had started still
/// holds its places until it ends. So nobody gets more by coming back.
#[test]
fn closed_connections_keep_their_places_until_their_requests_end() {
    for is_removed in [false, true] {
        let mut server = start_shared(settings());
        let mut many: Vec<_> = (0..3).map(|_| server.connect_as("ana")).collect();
        let mut other = server.connect_as("bob");
        server.hold();
        for (first, client) in (1..).step_by(2).zip(&mut many) {
            client.send_puts(first..=first + 1);
            server.wait_until_applied(first..=first + 1);
        }
        match is_removed {
            true => server.logins.users.forget("ana"),
            false => server.logins.users.end_sessions("ana"),
        }
        for client in &mut many {
            client.expect_end();
        }
        assert_eq!(server.free_places("ana"), 0);
        // They all count together with the ones of a new connection.
        let mut back = (!is_removed).then(|| server.connect_as("ana"));
        if let Some(back) = &mut back {
            back.send_get(1, b"other", b"old");
            back.expect_all(1..=1, &BUSY);
        }
        other.send_get(1, b"other", b"old");
        other.expect_all(1..=1, &Response::Value(b"1"));

        server.release(false);
        server.wait_for_places("ana", SHARE);
        if let Some(back) = &mut back {
            server.hold();
            back.send_puts(11..=10 + SHARE);
            server.wait_until_applied(11..=10 + SHARE);
            back.send_puts(100..=100);
            back.expect_all(100..=100, &BUSY);
            server.release(false);
            back.expect_all(11..=10 + SHARE, &Response::Done);
        }
        drop((many, other, back));
        server.stop(true).join().unwrap().close().unwrap();
    }
}

/// Real changes, at any moment of the requests. Every place comes back,
/// wherever its request was: in the queue, in a thread, or with an answer never sent.
#[test]
fn every_place_comes_back_after_each_change() {
    let mut server = start_shared(settings());
    let db = Arc::clone(server.db.as_ref().unwrap());
    let live = Live::new(db, Arc::clone(&server.logins));
    for round in 0..24_u64 {
        let mut many: Vec<_> = (0..3).map(|_| server.connect_as("ana")).collect();
        for (client, first) in many.iter_mut().zip([1, 11, 21]) {
            client.send_puts(first..=first + 3);
        }
        thread::sleep(Duration::from_micros(round * 200));
        live.change("ana", |db, user| set_password(db, user, PASSWORD))
            .unwrap();
        // The clients are still there, so only the change gives the places back.
        server.wait_for_places("ana", SHARE);
    }
    let mut many: Vec<_> = (0..3).map(|_| server.connect_as("bob")).collect();
    for (client, first) in many.iter_mut().zip([1, 11, 21]) {
        client.send_puts(first..=first + 3);
    }
    live.change("bob", remove_user).unwrap();
    server.wait_for_places("bob", SHARE);
    drop((many, live));
    server.stop(true).join().unwrap().close().unwrap();
}

/// Random changes against a simple model, with requests on their way during each one.
/// Every connection is checked after each change, and another user never notices.
#[test]
fn live_changes_match_a_simple_model() {
    use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
    struct Over<'a>(&'a AtomicBool);
    impl Drop for Over<'_> {
        fn drop(&mut self) {
            self.0.store(true, SeqCst);
        }
    }
    const SPACES: [&[u8]; 2] = [b"app", b"other"];
    const PIPELINED: u64 = SHARE - 1;
    struct Person {
        /// `None` after a removal.
        password: Option<String>,
        /// Reading and writing, in each namespace.
        rights: [[bool; 2]; 2],
        clients: Vec<Client>,
    }
    let mut server = start_shared(settings());
    let live = Live::new(
        Arc::clone(server.db.as_ref().unwrap()),
        Arc::clone(&server.logins),
    );
    let mut rng = 7_u64;
    let mut below = |n: u64| {
        rng = rng.wrapping_mul(6364136223846793005).wrapping_add(1442695);
        (rng >> 33) % n
    };
    let request = |space: usize, writes: usize| match writes {
        0 => Request::Get {
            namespace: SPACES[space],
            key: b"old",
        },
        _ => Request::Put {
            namespace: SPACES[space],
            key: b"old",
            value: b"1",
        },
    };
    let was_allowed = |frame: &[u8]| {
        let (id, response) = Response::decode(frame).unwrap();
        let allowed = match response {
            Response::Done | Response::Value(b"1") => true,
            Response::Error(ErrorCode::NoAccess) => false,
            other => panic!("{other:?}"),
        };
        (id, allowed)
    };
    let log_in = |server: &Running, user: &str, password: &str| {
        let mut client = Client(TcpStream::connect(server.address).unwrap());
        client.0.set_read_timeout(Some(PATIENCE)).unwrap();
        client.send(1, Request::Login { user, password });
        let frame = client.receive();
        let is_in = Response::decode(&frame).unwrap().1 == Response::Done;
        is_in.then_some(client)
    };
    let mut calm = server.connect_as("ana");
    let is_over = AtomicBool::new(false);
    thread::scope(|scope| {
        scope.spawn(|| {
            for id in 1.. {
                calm.send_get(id, b"app", b"old");
                calm.expect_all(id..=id, &Response::Value(b"1"));
                if is_over.load(SeqCst) {
                    break;
                }
            }
        });
        let _over = Over(&is_over);
        for round in 0..3 {
            // The last step of the first round removes `eve`.
            let users = match round {
                0 => &["eve", "bob"][..],
                _ => &["bob"],
            };
            let mut people: Vec<_> = users
                .iter()
                .map(|_| Person {
                    password: Some(PASSWORD.into()),
                    rights: [[true; 2]; 2],
                    clients: Vec::new(),
                })
                .collect();
            for (user, person) in users.iter().zip(&mut people) {
                // As it was left by the round before.
                live.change(user, |db, user| set_password(db, user, PASSWORD))
                    .unwrap();
                for space in SPACES {
                    let (read, write) = (true, true);
                    live.change(user, |db, user| {
                        crate::grant(db, user, space, Rights { read, write })
                    })
                    .unwrap();
                }
                person.clients = (0..2)
                    .map(|_| log_in(&server, user, PASSWORD).unwrap())
                    .collect();
            }
            let steps = 25;
            for step in 0..steps {
                let is_removal = round == 0 && step + 1 == steps;
                let who = match is_removal {
                    true => 0,
                    false => below(users.len() as u64) as usize,
                };
                let (user, context) = (users[who], format!("round {round}, step {step}"));
                let (space, writes) = (below(2) as usize, below(2) as usize);
                let person = &mut people[who];
                let before = person.rights[space][writes];
                // These arrive before, during or after the change.
                let first = 10_000 * (step + 1);
                let sent = first..first + PIPELINED;
                if let Some(client) = person.clients.first_mut() {
                    for id in sent.clone() {
                        client.send(id, request(space, writes));
                    }
                }
                let rights = [(true, false), (false, true), (true, true)][below(3) as usize];
                let rights = Rights {
                    read: rights.0,
                    write: rights.1,
                };
                let kind = if is_removal { 9 } else { below(9) };
                let old_password = person.password.clone();
                match kind {
                    0..7 => {
                        let gives = kind < 3;
                        live.change(user, |db, user| match gives {
                            true => crate::grant(db, user, SPACES[space], rights),
                            false => crate::revoke(db, user, SPACES[space], rights),
                        })
                        .unwrap();
                        for (had, changed) in person.rights[space]
                            .iter_mut()
                            .zip([rights.read, rights.write])
                        {
                            *had = if changed { gives } else { *had };
                        }
                        // The ones that were accepted before the change come first.
                        let mut answers: Vec<_> = sent
                            .map(|_| was_allowed(&person.clients[0].receive()))
                            .collect();
                        answers.sort_unstable();
                        let after = person.rights[space][writes];
                        let turn = answers.partition_point(|(_, allowed)| *allowed == before);
                        for (id, allowed) in &answers[turn..] {
                            assert_eq!(*allowed, after, "{context}: {id} in {answers:?}");
                        }
                    }
                    7 | 8 => {
                        let new = format!("password {round} {step}");
                        live.change(user, |db, user| set_password(db, user, &new))
                            .unwrap();
                        person.password = Some(new);
                    }
                    _ => {
                        live.change(user, remove_user).unwrap();
                        person.password = None;
                    }
                }
                if person.password != old_password {
                    // Some of what was sent can have been answered already.
                    for mut client in person.clients.drain(..) {
                        let mut rest = Vec::new();
                        if let Err(e) = client.0.read_to_end(&mut rest) {
                            let is_open =
                                matches!(e.kind(), ErrorKind::WouldBlock | ErrorKind::TimedOut);
                            assert!(!is_open, "{context}: still open");
                        }
                    }
                    let old = old_password.unwrap();
                    assert!(log_in(&server, user, &old).is_none(), "{context}");
                }
                if let Some(password) = &person.password {
                    while person.clients.len() < 2 {
                        let client = log_in(&server, user, password);
                        person.clients.push(client.expect(&context));
                    }
                }
                // Everyone, and not only who changed.
                for person in &mut people {
                    for client in &mut person.clients {
                        for (space, rights) in person.rights.iter().enumerate() {
                            for (writes, expected) in rights.iter().enumerate() {
                                client.send(1, request(space, writes));
                                let answer = was_allowed(&client.receive());
                                assert_eq!(answer, (1, *expected), "{context}");
                            }
                        }
                    }
                }
                server.wait_for_places(user, SHARE);
            }
            // What is stored is what the connections had.
            let stored = crate::list_users(server.db.as_ref().unwrap()).unwrap();
            for (user, person) in users.iter().zip(&people) {
                let found = stored.iter().find(|found| found.name == *user);
                assert_eq!(found.is_some(), person.password.is_some());
                let Some(found) = found else { continue };
                for (space, rights) in SPACES.iter().zip(person.rights) {
                    let access = found.access.get(*space).copied().unwrap_or_default();
                    assert_eq!([access.read, access.write], rights);
                }
            }
        }
    });
    drop((calm, live));
    server.stop(true).join().unwrap().close().unwrap();
}

/// The answers fill every buffer, and the server would wait for this client for longer
/// than the test does. A new password closes the connection all the same.
#[test]
fn a_client_that_never_receives_is_closed_too() {
    let mut settings = settings();
    settings.answer_deadline = 10 * PATIENCE;
    let mut server = start_shared(settings);
    let live = Live::new(
        Arc::clone(server.db.as_ref().unwrap()),
        Arc::clone(&server.logins),
    );
    let mut client = server.connect_as("ana");
    let (namespace, key, value) = (&b"other"[..], &b"large"[..], &vec![7; 60_000][..]);
    let put = Request::Put {
        namespace,
        key,
        value,
    };
    client.send(1, put);
    client.expect_all(1..=1, &Response::Done);
    // More than the system keeps for a connection.
    let feeder = client.0.try_clone().unwrap();
    feeder.set_write_timeout(Some(PATIENCE)).unwrap();
    let feeding = thread::spawn(move || {
        let mut feeder = Client(feeder);
        for id in 2.. {
            let mut out = Vec::new();
            Request::Get { namespace, key }
                .encode(id, &mut out)
                .unwrap();
            if feeder.0.write_all(&out).is_err() {
                break;
            }
        }
    });
    server.wait_until_stuck("ana");
    live.change("ana", |db, user| set_password(db, user, PASSWORD))
        .unwrap();
    server.wait_for_places("ana", SHARE);
    feeding.join().unwrap();
    drop((client, live));
    server.stop(true).join().unwrap().close().unwrap();
}

/// It only waits for its answers, and the server no longer reads from it.
#[test]
fn a_client_that_finished_sending_is_closed_too() {
    let mut server = start_shared(settings());
    let mut client = server.connect_as("ana");
    server.hold();
    client.send_puts(1..=2);
    server.wait_until_applied(1..=2);
    client.0.shutdown(std::net::Shutdown::Write).unwrap();
    // So that the server sees it. If it does not in time, this still passes.
    thread::sleep(Duration::from_millis(100));
    server.logins.users.end_sessions("ana");
    client.expect_end();
    server.release(false);
    server.wait_for_places("ana", SHARE);
    drop(client);
    server.stop(true).join().unwrap().close().unwrap();
}

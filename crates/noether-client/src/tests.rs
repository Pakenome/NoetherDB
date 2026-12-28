//! The client against a false server, which can answer anything, or nothing. The time is
//! not real: it moves on by itself when everybody is waiting.

use std::collections::BTreeSet;
use std::fmt::Debug;
use std::fs;
use std::ops::Bound;
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use noether_protocol::{LEN, MAX_FRAME, MAX_KEY, MAX_VALUE, Request, Response, frame_len};
use proptest::collection::vec;
use proptest::prelude::*;
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream, duplex, split};
use tokio::task::{JoinHandle, yield_now};
use tokio::time::{Instant, sleep, sleep_until, timeout};

use crate::client::log_in;
use crate::{Client, Error, ErrorCode, Options, Password, Scan};

const SECOND: Duration = Duration::from_secs(1);
/// Nothing here waits this long, unless it never ends.
const FOREVER: Duration = Duration::from_secs(1000);
const ALL: Bound<&[u8]> = Bound::Unbounded;

struct Server(DuplexStream);

/// `room` is how many bytes fit on the way, in each direction.
fn start(room: usize) -> (Client, Server) {
    let (near, far) = duplex(room);
    let options = Options::default().with_timeout(5 * SECOND);
    (Client::start(split(near), options), Server(far))
}

impl Server {
    /// Next request, without its length field.
    async fn next(&mut self) -> Vec<u8> {
        let mut field = [0; LEN];
        self.0.read_exact(&mut field).await.unwrap();
        let mut frame = vec![0; frame_len(field, MAX_FRAME).unwrap()];
        self.0.read_exact(&mut frame).await.unwrap();
        frame
    }

    /// The key of the next request, and its identifier.
    async fn next_key(&mut self) -> (u64, Vec<u8>) {
        let frame = self.next().await;
        let (id, request) = Request::decode(&frame).unwrap();
        match request {
            Request::Get { key, .. } | Request::Put { key, .. } | Request::Delete { key, .. } => {
                (id, key.to_vec())
            }
            _ => panic!("{request:?}"),
        }
    }

    async fn send(&mut self, id: u64, response: Response<'_>) {
        self.raw(&whole(id, response)).await;
    }

    async fn raw(&mut self, bytes: &[u8]) {
        self.0.write_all(bytes).await.unwrap();
    }

    /// Nothing arrives, but the connection is open.
    async fn expect_silence(&mut self) {
        let read = timeout(SECOND, self.0.read_u8()).await;
        assert!(read.is_err(), "{read:?}");
    }

    async fn expect_end(&mut self) {
        let mut rest = Vec::new();
        let read = timeout(SECOND, self.0.read_to_end(&mut rest)).await;
        assert!(read.is_ok_and(|read| read.is_ok()) && rest.is_empty());
    }
}

fn whole(id: u64, response: Response<'_>) -> Vec<u8> {
    let mut out = Vec::new();
    response.encode(id, &mut out).unwrap();
    out
}

fn get(client: &Client, key: &'static [u8]) -> JoinHandle<Result<Option<Vec<u8>>, Error>> {
    let client = client.clone();
    tokio::spawn(async move { client.get(b"app", key).await })
}

fn put(client: &Client, key: &'static [u8]) -> JoinHandle<Result<(), Error>> {
    let client = client.clone();
    tokio::spawn(async move { client.put(b"app", key, b"value").await })
}

fn unknown<T>(cause: Error) -> Result<T, Error> {
    Err(Error::UnknownOutcome(Box::new(cause)))
}

#[tokio::test(start_paused = true)]
async fn answers_can_come_in_any_order() {
    let (client, mut server) = start(MAX_FRAME);
    let one = get(&client, b"one");
    let (id_one, key) = server.next_key().await;
    assert_eq!(key, b"one");
    let two = get(&client, b"two");
    let (id_two, _) = server.next_key().await;
    let write = put(&client, b"three");
    let (id_three, _) = server.next_key().await;
    assert_eq!(BTreeSet::from([id_one, id_two, id_three]).len(), 3);
    server.send(id_three, Response::Done).await;
    server.send(id_two, Response::NotFound).await;
    assert_eq!(write.await.unwrap(), Ok(()));
    assert_eq!(two.await.unwrap(), Ok(None));
    assert!(!one.is_finished());
    server.send(id_one, Response::Value(b"1")).await;
    assert_eq!(one.await.unwrap(), Ok(Some(b"1".to_vec())));
}

/// Even one byte at a time.
#[tokio::test(start_paused = true)]
async fn a_slow_answer_is_read_whole() {
    let (client, mut server) = start(MAX_FRAME);
    let read = get(&client, b"one");
    let (id, _) = server.next_key().await;
    for byte in whole(id, Response::Value(b"1")) {
        server.raw(&[byte]).await;
        sleep(SECOND / 10).await;
    }
    assert_eq!(read.await.unwrap(), Ok(Some(b"1".to_vec())));
}

#[tokio::test(start_paused = true)]
async fn after_its_deadline_a_write_is_in_doubt_and_the_connection_goes_on() {
    let (client, mut server) = start(MAX_FRAME);
    let begin = Instant::now();
    let (read, write) = (get(&client, b"one"), put(&client, b"two"));
    let ids = [server.next_key().await.0, server.next_key().await.0];
    assert_eq!(read.await.unwrap(), Err(Error::Timeout));
    assert_eq!(write.await.unwrap(), unknown(Error::Timeout));
    assert!((5 * SECOND..6 * SECOND).contains(&begin.elapsed()));
    // Nothing is sent again.
    server.expect_silence().await;
    // The late answers are of nobody, and do not go to another request.
    let next = get(&client, b"three");
    let (id, key) = server.next_key().await;
    assert!(key == b"three" && !ids.contains(&id));
    server.send(ids[1], Response::Done).await;
    server.send(ids[0], Response::Value(b"old")).await;
    server.send(id, Response::Value(b"new")).await;
    assert_eq!(next.await.unwrap(), Ok(Some(b"new".to_vec())));
    // Each client can have its own deadline.
    let begin = Instant::now();
    let result = client.with_timeout(2 * SECOND).get(b"app", b"four").await;
    assert_eq!(result, Err(Error::Timeout));
    assert!((2 * SECOND..3 * SECOND).contains(&begin.elapsed()));
}

/// Requests that nobody waits for anymore keep their places while the server owes the
/// answers.
#[tokio::test(start_paused = true)]
async fn there_are_never_more_requests_than_places() {
    let (client, mut server) = start(MAX_FRAME);
    let mut ids = Vec::new();
    for n in 0..32 {
        let request = put(&client, b"key");
        ids.push(server.next_key().await.0);
        // Half of them are dropped, and the others end by the deadline.
        if n % 2 == 0 {
            request.abort();
            assert!(request.await.unwrap_err().is_cancelled());
        } else {
            assert_eq!(request.await.unwrap(), unknown(Error::Timeout));
        }
    }
    // Without a place, a write is never sent, so there is no doubt.
    let result = client.put(b"app", b"late", b"").await;
    assert_eq!(result, Err(Error::Timeout));
    server.expect_silence().await;
    let next = put(&client, b"next");
    server.expect_silence().await;
    server.send(ids[7], Response::Done).await;
    let (id, key) = server.next_key().await;
    assert_eq!(key, b"next");
    server.send(id, Response::Done).await;
    assert_eq!(next.await.unwrap(), Ok(()));
}

/// The first one is stuck in the middle, and the others are still waiting to be sent.
#[tokio::test(start_paused = true)]
async fn a_dropped_request_is_sent_whole_or_not_at_all() {
    let (client, mut server) = start(16);
    let first = put(&client, b"first");
    yield_now().await;
    sleep(SECOND / 10).await;
    let second = put(&client, b"second");
    let late = client.with_timeout(SECOND);
    let late = late.put(b"app", b"late", b"").await;
    assert_eq!(late, Err(Error::Timeout));
    let third = put(&client, b"third");
    yield_now().await;
    first.abort();
    second.abort();
    assert!(first.await.unwrap_err().is_cancelled());
    assert!(second.await.unwrap_err().is_cancelled());
    let (first, key) = server.next_key().await;
    assert_eq!(key, b"first");
    let (id, key) = server.next_key().await;
    assert_eq!(key, b"third");
    server.send(first, Response::Done).await;
    server.send(id, Response::Done).await;
    assert_eq!(third.await.unwrap(), Ok(()));
    server.expect_silence().await;
}

/// How a server can end a connection.
async fn ended(end: impl AsyncFnOnce(&mut Server, [u64; 2]), cause: Error) {
    let (client, mut server) = start(MAX_FRAME);
    let (read, write) = (get(&client, b"one"), put(&client, b"two"));
    let (one, key) = server.next_key().await;
    assert_eq!(key, b"one");
    let (two, _) = server.next_key().await;
    end(&mut server, [one, two]).await;
    assert_eq!(read.await.unwrap(), Err(cause.clone()));
    assert_eq!(write.await.unwrap(), unknown(cause.clone()));
    // What comes later is not sent, so there is no doubt.
    let begin = Instant::now();
    let result = client.put(b"app", b"three", b"").await;
    assert_eq!(result, Err(cause.clone()));
    assert_eq!(client.get(b"app", b"three").await, Err(cause));
    assert_eq!(begin.elapsed(), Duration::ZERO);
}

/// Never as refused, which would tell that the writes had no effect.
#[tokio::test(start_paused = true)]
async fn an_error_that_closes_the_connection_ends_every_request() {
    for code in [
        ErrorCode::Malformed,
        ErrorCode::FrameTooLarge,
        ErrorCode::UnsupportedVersion,
    ] {
        // Without a request, and with each one of them.
        for which in 0..3 {
            let end = async |server: &mut Server, ids: [u64; 2]| {
                let id = [0, ids[0], ids[1]][which];
                server.send(id, Response::Error(code)).await;
            };
            ended(end, Error::Closed(code)).await;
        }
    }
}

#[tokio::test(start_paused = true)]
async fn a_lost_connection_leaves_the_writes_in_doubt() {
    let close = async |server: &mut Server, _| server.0.shutdown().await.unwrap();
    ended(close, Error::Disconnected).await;
    // In the middle of an answer, at every point.
    for len in 1..whole(1, Response::Value(b"1")).len() {
        let cut = async |server: &mut Server, [id, _]: [u64; 2]| {
            let bytes = whole(id, Response::Value(b"1"));
            server.raw(&bytes[..len]).await;
            server.0.shutdown().await.unwrap();
        };
        ended(cut, Error::Disconnected).await;
    }
}

#[tokio::test(start_paused = true)]
async fn an_answer_that_never_ends_closes_the_connection() {
    let (client, mut server) = start(MAX_FRAME);
    let client = client.with_timeout(FOREVER);
    let write = put(&client, b"one");
    let (id, _) = server.next_key().await;
    // An answer can take long to start.
    sleep(100 * SECOND).await;
    assert!(!write.is_finished());
    let bytes = whole(id, Response::Done);
    server.raw(&bytes[..bytes.len() - 1]).await;
    let begin = Instant::now();
    assert_eq!(write.await.unwrap(), unknown(Error::Protocol));
    assert!((9 * SECOND..12 * SECOND).contains(&begin.elapsed()));
}

/// Even if sending something else fails first.
#[tokio::test(start_paused = true)]
async fn the_answers_from_before_the_end_are_received() {
    // Which side fails first is not always the same.
    for _ in 0..100 {
        let (client, mut server) = start(MAX_FRAME);
        let first = put(&client, b"one");
        let (id, _) = server.next_key().await;
        let second = put(&client, b"two");
        server.send(id, Response::Done).await;
        let code = ErrorCode::Malformed;
        server.send(0, Response::Error(code)).await;
        drop(server);
        assert_eq!(first.await.unwrap(), Ok(()));
        let cause = Error::Closed(code);
        let result = second.await.unwrap();
        assert!(result == Err(cause.clone()) || result == unknown(cause));
    }
}

/// Otherwise, the connection would stay there forever, even without any client.
#[tokio::test(start_paused = true)]
async fn a_server_that_does_not_read_loses_the_connection() {
    let (client, _server) = start(16);
    let client = client.with_timeout(FOREVER);
    let (first, second) = (put(&client, b"one"), put(&client, b"two"));
    let begin = Instant::now();
    let results = [first.await.unwrap(), second.await.unwrap()];
    assert_eq!(results[0], unknown(Error::Disconnected));
    assert_eq!(results[1], Err(Error::Disconnected));
    assert!((9 * SECOND..12 * SECOND).contains(&begin.elapsed()));
}

#[tokio::test(start_paused = true)]
async fn bytes_that_are_not_an_answer_close_the_connection() {
    let good = whole(1, Response::Done);
    let change = |at: usize, byte: u8| {
        let mut bytes = good.clone();
        bytes[at] = byte;
        bytes
    };
    let too_large = ((MAX_FRAME - LEN + 1) as u32).to_le_bytes();
    for bytes in [
        // Another version, and a kind that does not exist.
        change(LEN, 2),
        change(LEN + 1, 9),
        // No request, one that does not exist, and too few bytes.
        change(LEN + 2, 0),
        change(LEN + 2, 77),
        [&1_u32.to_le_bytes()[..], &[1]].concat(),
        // Refused before the rest arrives.
        vec![0; LEN],
        too_large.to_vec(),
        vec![0xff; LEN],
    ] {
        let send = async |server: &mut Server, _| server.raw(&bytes).await;
        ended(send, Error::Protocol).await;
    }
}

/// Answers that make sense, but not to what was asked.
#[tokio::test(start_paused = true)]
async fn an_answer_to_something_else_closes_the_connection() {
    let empty = Response::Items {
        items: Vec::new(),
        more: false,
    };
    for response in [Response::Done, empty.clone()] {
        let send = async |server: &mut Server, [id, _]: [u64; 2]| {
            server.send(id, response.clone()).await;
        };
        ended(send, Error::Protocol).await;
    }
    for response in [Response::NotFound, Response::Value(b""), empty] {
        let send = async |server: &mut Server, [_, id]: [u64; 2]| {
            server.send(id, response.clone()).await;
        };
        ended(send, Error::Protocol).await;
    }

    // The same answer twice.
    let (client, mut server) = start(MAX_FRAME);
    let (read, write) = (get(&client, b"one"), put(&client, b"two"));
    let (id, _) = server.next_key().await;
    server.next_key().await;
    server.send(id, Response::NotFound).await;
    server.send(id, Response::NotFound).await;
    assert_eq!(read.await.unwrap(), Ok(None));
    assert_eq!(write.await.unwrap(), unknown(Error::Protocol));

    // Before anything was asked.
    let (client, mut server) = start(MAX_FRAME);
    server.send(1, Response::Done).await;
    sleep(SECOND).await;
    let result = client.put(b"app", b"one", b"").await;
    assert_eq!(result, Err(Error::Protocol));

    // To a request that was not sent yet, because the one before is stuck.
    let (client, mut server) = start(16);
    let (first, second) = (put(&client, b"one"), put(&client, b"two"));
    sleep(SECOND).await;
    server.send(2, Response::Done).await;
    assert_eq!(first.await.unwrap(), unknown(Error::Protocol));
    assert_eq!(second.await.unwrap(), Err(Error::Protocol));
}

type Item = (&'static [u8], &'static [u8]);

/// Scans up to 3 items with these bounds, and gets this answer.
async fn scan(
    start_at: Bound<&'static [u8]>,
    end_at: Bound<&'static [u8]>,
    items: &[Item],
) -> Result<Scan, Error> {
    let (client, mut server) = start(MAX_FRAME);
    let scan = tokio::spawn(async move { client.scan(b"app", start_at, end_at, 3).await });
    server.next().await;
    let items = items.to_vec();
    server.send(1, Response::Items { items, more: false }).await;
    scan.await.unwrap()
}

#[tokio::test(start_paused = true)]
async fn a_scan_accepts_only_what_was_asked() {
    use Bound::{Excluded, Included};
    let (a, b, c, d): (Item, Item, Item, Item) =
        ((b"a", b"1"), (b"b", b""), (b"c", b"3"), (b"d", b"4"));
    let (first, last): (&[u8], &[u8]) = (b"b", b"c");
    for (from, to, items) in [
        (ALL, ALL, &[][..]),
        (ALL, ALL, &[a, b, d]),
        (Included(first), Included(last), &[b, c]),
        (Excluded(first), Included(last), &[c]),
        (Included(first), Excluded(last), &[b]),
    ] {
        let scan = scan(from, to, items).await.unwrap();
        let found = scan.items.iter().map(|(k, v)| (&k[..], &v[..]));
        assert!(found.eq(items.iter().copied()) && !scan.more);
    }
    for (from, to, items) in [
        // Too many, out of order, and repeated.
        (ALL, ALL, &[a, b, c, d][..]),
        (ALL, ALL, &[b, a]),
        (ALL, ALL, &[a, a]),
        // Out of the range.
        (Included(first), ALL, &[a, b]),
        (Excluded(first), ALL, &[b, c]),
        (ALL, Included(last), &[c, d]),
        (ALL, Excluded(last), &[b, c]),
    ] {
        assert_eq!(scan(from, to, items).await, Err(Error::Protocol));
    }
}

#[tokio::test(start_paused = true)]
async fn a_refused_write_had_no_effect_unless_the_server_does_not_tell() {
    let (client, mut server) = start(MAX_FRAME);
    let mut ask = async |response: Response<'static>| {
        let (read, write) = (get(&client, b"one"), put(&client, b"two"));
        for _ in 0..2 {
            let (id, _) = server.next_key().await;
            server.send(id, response.clone()).await;
        }
        (
            read.await.unwrap().unwrap_err(),
            write.await.unwrap().unwrap_err(),
        )
    };
    for &code in ErrorCode::ALL {
        if code.closes_connection() {
            continue;
        }
        let (read, write) = ask(Response::Error(code)).await;
        assert_eq!(read, Error::Refused(code));
        match code {
            ErrorCode::Internal => assert_eq!(Err(write), unknown::<()>(read)),
            _ => assert_eq!(write, read),
        }
    }
    let (read, write) = ask(Response::UnknownError(200)).await;
    assert_eq!(read, Error::RefusedWithUnknownCode(200));
    assert_eq!(Err(write), unknown::<()>(read));
}

#[tokio::test(start_paused = true)]
async fn a_request_over_a_limit_is_not_sent() {
    let (client, mut server) = start(MAX_FRAME);
    let long = vec![0; MAX_VALUE + 1];
    let invalid = |code| Err(Error::Invalid(code));
    let result = client.put(b"app", b"key", &long).await;
    assert_eq!(result, invalid(ErrorCode::ValueTooLarge));
    let result = client.delete(b"app", &long[..=MAX_KEY]).await;
    assert_eq!(result, invalid(ErrorCode::InvalidKey));
    let result = client.get(b"", b"key").await;
    assert_eq!(result, Err(Error::Invalid(ErrorCode::NoAccess)));
    let result = client.scan(b"app", ALL, ALL, 0).await;
    assert_eq!(result, Err(Error::Invalid(ErrorCode::InvalidLimit)));
    server.expect_silence().await;
}

#[tokio::test(start_paused = true)]
async fn the_connection_closes_with_the_last_client() {
    let (client, mut server) = start(MAX_FRAME);
    let other = client.with_timeout(SECOND);
    drop(client);
    server.expect_silence().await;
    drop(other);
    server.expect_end().await;
}

/// The task of the connection goes away with its runtime, but a client can stay.
#[test]
fn requests_end_when_the_runtime_does() {
    let runtime = || {
        let mut builder = tokio::runtime::Builder::new_current_thread();
        builder.enable_all().build().unwrap()
    };
    let first = runtime();
    let (client, _server) = first.block_on(async { start(MAX_FRAME) });
    drop(first);
    let result = runtime().block_on(client.put(b"app", b"one", b""));
    assert_eq!(result, Err(Error::Disconnected));
}

async fn login(answer: &[u8]) -> Result<(), Error> {
    let (mut near, far) = duplex(MAX_FRAME);
    let mut server = Server(far);
    server.raw(answer).await;
    server.0.shutdown().await.unwrap();
    let request = Request::Login {
        user: "ana",
        password: "secret",
    };
    let result = log_in(&mut near, request).await;
    assert_eq!(Request::decode(&server.next().await), Ok((1, request)));
    result
}

#[tokio::test(start_paused = true)]
async fn a_login_needs_the_right_answer() {
    let error = |id, code| whole(id, Response::Error(code));
    let refused = ErrorCode::LoginFailed;
    let closed = ErrorCode::Malformed;
    let large = [&4093_u32.to_le_bytes()[..], &[1; 4093]].concat();
    let cut = &whole(1, Response::Done)[..9];
    for (answer, expected) in [
        (&whole(1, Response::Done)[..], Ok(())),
        (&error(1, refused), Err(Error::Refused(refused))),
        (&error(0, closed), Err(Error::Closed(closed))),
        (&error(1, closed), Err(Error::Closed(closed))),
        (
            &whole(1, Response::UnknownError(99)),
            Err(Error::RefusedWithUnknownCode(99)),
        ),
        // Of another request, of another kind, and larger than any answer to a login.
        (&whole(2, Response::Done), Err(Error::Protocol)),
        (&error(2, refused), Err(Error::Protocol)),
        (&whole(1, Response::NotFound), Err(Error::Protocol)),
        (&large, Err(Error::Protocol)),
        (cut, Err(Error::Disconnected)),
        (&[], Err(Error::Disconnected)),
    ] {
        assert_eq!(login(answer).await, expected);
    }
}

proptest! {
    #![proptest_config(ProptestConfig::with_cases(2_000))]

    /// Whatever the server sends, every request ends, and nothing panics.
    #[test]
    fn any_answer_is_handled(
        frames in vec((1u64..5, 0u8..7, vec(prop_oneof![0u8..4, any::<u8>()], 0..40)), 0..6),
        rest in vec(any::<u8>(), 0..20),
    ) {
        let mut bytes = Vec::new();
        for (id, kind, body) in &frames {
            bytes.extend((10 + body.len() as u32).to_le_bytes());
            bytes.extend([1, *kind]);
            bytes.extend(id.to_le_bytes());
            bytes.extend(body);
        }
        bytes.extend(&rest);
        let mut builder = tokio::runtime::Builder::new_current_thread();
        let runtime = builder.enable_all().start_paused(true).build().unwrap();
        runtime.block_on(async {
            let _ = login(&bytes).await;
            let (client, mut server) = start(MAX_FRAME);
            let reading = client.clone();
            let scan = tokio::spawn(async move {
                reading.scan(b"app", ALL, ALL, 10).await.map(drop)
            });
            let (read, write) = (get(&client, b"one"), put(&client, b"two"));
            for _ in 0..3 {
                server.next().await;
            }
            server.raw(&bytes).await;
            for result in [
                scan.await.unwrap(),
                read.await.unwrap().map(drop),
                write.await.unwrap(),
            ] {
                let _ = format!("{result:?}");
            }
        });
    }
}

/// Never names, keys, values or passwords, neither as text nor as numbers.
#[tokio::test]
async fn debug_does_not_show_contents() {
    let shown = |value: &dyn Debug| format!("{value:?} {value:#?}");
    let password = Password::new("zqx".into());
    assert_eq!(shown(&password), "Password Password");
    let scan = Scan {
        items: vec![(b"zqx".to_vec(), b"zqx".to_vec())],
        more: true,
    };
    assert_eq!(format!("{scan:?}"), "Scan(1 items, more: true)");
    assert_eq!(format!("{scan:#?}"), format!("{scan:?}"));
    let (client, _server) = start(16);
    assert_eq!(format!("{client:?}"), "Client { timeout: 5s, .. }");

    // A new public type has to be added here. `Error` has only codes, and `Options` only
    // numbers.
    let known = ["Client", "Error", "Options", "Password", "Scan"];
    let mut found = BTreeSet::new();
    let source = Path::new(env!("CARGO_MANIFEST_DIR")).join("src");
    for entry in fs::read_dir(source).unwrap() {
        for line in fs::read_to_string(entry.unwrap().path()).unwrap().lines() {
            let line = line.trim_start();
            let kinds = ["pub struct ", "pub enum ", "pub union ", "pub type "];
            if let Some(rest) = kinds.iter().find_map(|kind| line.strip_prefix(kind)) {
                let end = rest.find(|c: char| !c.is_alphanumeric()).unwrap();
                found.insert(rest[..end].to_owned());
            }
        }
    }
    assert!(found.iter().eq(known.iter()), "{found:?}");
}

struct Mixed(u64);

impl Mixed {
    fn below(&mut self, limit: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (z ^ (z >> 31)) % limit
    }
}

/// What the false server saw, by key. Each key is used once.
#[derive(Default)]
struct Seen {
    arrived: BTreeSet<Vec<u8>>,
    answered: BTreeSet<Vec<u8>>,
}

fn answer_to<'a>(kind: u64, key: &'a [u8]) -> Response<'a> {
    match kind {
        0 => Response::Value(key),
        1 => Response::Done,
        _ => Response::Items {
            items: vec![(key, key)],
            more: false,
        },
    }
}

/// Answers in any order, late, or never. It can stop at any moment, even in the middle of
/// an answer.
async fn answer_at_random(
    mut server: Server,
    seen: Arc<Mutex<Seen>>,
    seed: u64,
    unit: Duration,
    ends_after: u64,
) {
    let mut rng = Mixed(seed);
    let mut owed: Vec<(Instant, u64, u64, Vec<u8>)> = Vec::new();
    let mut answers = 0;
    let (mut input, mut output) = split(server_stream(&mut server));
    let (tell, mut told) = tokio::sync::mpsc::unbounded_channel();
    let reading = async {
        loop {
            let mut field = [0; LEN];
            if input.read_exact(&mut field).await.is_err() {
                return;
            }
            let mut frame = vec![0; frame_len(field, MAX_FRAME).unwrap()];
            if input.read_exact(&mut frame).await.is_err() {
                return;
            }
            let (id, request) = Request::decode(&frame).unwrap();
            let (kind, key) = match request {
                Request::Get { key, .. } => (0, key),
                Request::Put { key, value, .. } => {
                    assert_eq!(key, value);
                    (1, key)
                }
                Request::Scan {
                    start: Bound::Included(key),
                    ..
                } => (2, key),
                _ => panic!("{request:?}"),
            };
            assert!(seen.lock().unwrap().arrived.insert(key.to_vec()), "twice");
            tell.send((id, kind, key.to_vec())).unwrap();
        }
    };
    let writing = async {
        loop {
            let next = owed.iter().map(|owed| owed.0).min();
            let at = next.unwrap_or_else(|| Instant::now() + FOREVER);
            tokio::select! {
                request = told.recv() => {
                    let Some((id, kind, key)) = request else { return };
                    // The deadline of the client is 4 of these.
                    let late = [0, 0, 1, 2, 4, 4, 4, 5][rng.below(8) as usize];
                    owed.push((Instant::now() + unit * late, id, kind, key));
                }
                () = sleep_until(at) => {
                    let now = Instant::now().max(at);
                    let ready = owed.iter().filter(|owed| owed.0 <= now).count();
                    let nth = rng.below(ready as u64) as usize;
                    let mut ready = (0..owed.len()).filter(|n| owed[*n].0 <= now);
                    let which = ready.nth(nth).unwrap();
                    let (_, id, kind, key) = owed.swap_remove(which);
                    let bytes = whole(id, answer_to(kind, &key));
                    answers += 1;
                    if answers > ends_after {
                        let part = rng.below(bytes.len() as u64) as usize;
                        let _ = output.write_all(&bytes[..part]).await;
                        return;
                    }
                    seen.lock().unwrap().answered.insert(key);
                    if output.write_all(&bytes).await.is_err() {
                        return;
                    }
                }
            }
        }
    };
    tokio::select! {
        () = reading => {}
        () = writing => {}
    }
}

fn server_stream(server: &mut Server) -> &mut DuplexStream {
    &mut server.0
}

/// Many requests at once, with answers at the exact end of their deadlines, dropped
/// futures, and connections that die. What each one is told has to be true.
async fn everyone_is_told_the_truth(seed: u64, unit: Duration) -> [usize; 5] {
    let mut rng = Mixed(seed);
    let room = [16, 200, MAX_FRAME][rng.below(3) as usize];
    let (first, server) = start(room);
    let client = first.with_timeout(unit * 4);
    drop(first);
    let seen = Arc::<Mutex<Seen>>::default();
    let ends_after = [u64::MAX, 100, 20][rng.below(3) as usize];
    let false_server =
        answer_at_random(server, seen.clone(), rng.below(u64::MAX), unit, ends_after);
    let server = tokio::spawn(false_server);
    let mut tasks = Vec::new();
    for n in 0..120_u32 {
        let (client, kind) = (client.clone(), rng.below(3));
        let (wait, dropped) = (unit * rng.below(10) as u32, rng.below(5) == 0);
        let after = unit * rng.below(5) as u32;
        tasks.push(tokio::spawn(async move {
            sleep(wait).await;
            // Not all of the same size.
            let key = [&n.to_be_bytes()[..], &vec![7; n as usize % 90]].concat();
            let request = async {
                match kind {
                    0 => client.get(b"app", &key).await.map(|found| {
                        assert_eq!(found.as_deref(), Some(&key[..]), "of another request");
                    }),
                    1 => client.put(b"app", &key, &key).await,
                    _ => {
                        let scan = client.scan(b"app", Bound::Included(&key), ALL, 3).await;
                        scan.map(|scan| {
                            assert!(scan.items == [(key.clone(), key.clone())], "another scan");
                        })
                    }
                }
            };
            let result = match dropped {
                true => timeout(after, request).await.ok(),
                false => Some(timeout(FOREVER, request).await.expect("never ends")),
            };
            (kind, key.clone(), result)
        }));
    }
    let mut counts = [0; 5];
    let mut results = Vec::new();
    for task in tasks {
        results.push(task.await.unwrap());
    }
    // Whatever was on its way arrives, so that the server saw all it is going to see.
    drop(client);
    server.await.unwrap();
    let seen = seen.lock().unwrap();
    for (kind, key, result) in results {
        let (arrived, answered) = (seen.arrived.contains(&key), seen.answered.contains(&key));
        match result {
            None => counts[0] += 1,
            Some(Ok(())) => {
                counts[1] += 1;
                assert!(answered, "nobody answered");
            }
            Some(Err(Error::UnknownOutcome(_))) => {
                counts[2] += 1;
                assert_eq!(kind, 1);
            }
            Some(Err(error)) => {
                counts[3] += 1;
                counts[4] += usize::from(error == Error::Timeout);
                assert!(kind != 1 || !arrived, "it was sent: {error:?}");
            }
        }
    }
    counts
}

#[test]
fn everyone_is_told_the_truth_at_the_exact_deadline() {
    let mut all = [0; 5];
    for seed in 0..300 {
        let mut builder = tokio::runtime::Builder::new_current_thread();
        let runtime = builder.enable_all().start_paused(true).build().unwrap();
        let counts = runtime.block_on(everyone_is_told_the_truth(seed, SECOND));
        (0..5).for_each(|n| all[n] += counts[n]);
    }
    println!("dropped, done, in doubt, failed, too late: {all:?}");
    assert!(all.iter().all(|count| *count > 100), "{all:?}");
}

/// The same with real threads and real time.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn everyone_is_told_the_truth_with_threads() {
    let mut all = [0; 5];
    for seed in 0..300 {
        let unit = Duration::from_millis(1 + seed % 3);
        let counts = everyone_is_told_the_truth(seed, unit).await;
        (0..5).for_each(|n| all[n] += counts[n]);
    }
    println!("dropped, done, in doubt, failed, too late: {all:?}");
    assert!(all[1] > 0, "{all:?}");
}

/// The answer arrives at the same moment as the deadline ends. Either is right, but a write
/// is never told as not made.
#[tokio::test(start_paused = true)]
async fn an_answer_at_the_exact_deadline() {
    let mut done = 0;
    for early in [true, false] {
        let (client, mut server) = start(MAX_FRAME);
        let client = client.with_timeout(5 * SECOND);
        let begin = Instant::now();
        if early {
            // Its timer exists before the one of the client.
            let write = async { client.put(b"app", b"key", b"value").await };
            let answer = async {
                let at = begin + 5 * SECOND;
                let timer = sleep_until(at);
                let (id, _) = server.next_key().await;
                timer.await;
                server.send(id, Response::Done).await;
            };
            let ((), result) = tokio::join!(answer, write);
            assert!(
                result == Ok(()) || result == unknown(Error::Timeout),
                "{result:?}"
            );
            done += u32::from(result.is_ok());
        } else {
            let write = put(&client, b"key");
            let (id, _) = server.next_key().await;
            sleep_until(begin + 5 * SECOND).await;
            server.send(id, Response::Done).await;
            let result = write.await.unwrap();
            assert!(
                result == Ok(()) || result == unknown(Error::Timeout),
                "{result:?}"
            );
            done += u32::from(result.is_ok());
        }
        // The connection is still right.
        let next = get(&client, b"next");
        let (id, key) = server.next_key().await;
        assert_eq!(key, b"next");
        server.send(id, Response::Value(b"1")).await;
        assert_eq!(next.await.unwrap(), Ok(Some(b"1".to_vec())));
    }
    println!("{done} done");
    // The deadline is over before anything starts, or never ends.
    let (client, mut server) = start(MAX_FRAME);
    let result = client
        .with_timeout(Duration::ZERO)
        .put(b"app", b"a", b"")
        .await;
    assert!(result == Err(Error::Timeout) || result == unknown(Error::Timeout));
    let write = put(&client.with_timeout(Duration::MAX), b"b");
    loop {
        let (id, key) = server.next_key().await;
        server.send(id, Response::Done).await;
        if key == b"b" {
            break;
        }
    }
    assert_eq!(write.await.unwrap(), Ok(()));
}

/// The connection ends in every point of a large answer to a scan.
#[tokio::test(start_paused = true)]
async fn a_connection_that_dies_in_the_middle_of_a_scan() {
    let (keys, value) = (["a", "b", "c"], [7; 300]);
    let items: Vec<_> = keys
        .iter()
        .map(|key| (key.as_bytes(), &value[..]))
        .collect();
    let bytes = whole(1, Response::Items { items, more: true });
    for len in 0..=bytes.len() {
        let (client, mut server) = start(MAX_FRAME);
        let other = client.clone();
        let scan = tokio::spawn(async move { other.scan(b"app", ALL, ALL, 3).await });
        server.next().await;
        let write = put(&client, b"k");
        server.next().await;
        server.raw(&bytes[..len]).await;
        drop(server);
        let result = scan.await.unwrap();
        match len == bytes.len() {
            true => assert!(result.is_ok_and(|scan| scan.items.len() == 3 && scan.more)),
            false => assert_eq!(result.unwrap_err(), Error::Disconnected),
        }
        assert_eq!(write.await.unwrap(), unknown(Error::Disconnected));
    }
}

/// Something that takes connections, but never answers, does not hold a login forever.
#[tokio::test]
async fn a_login_without_an_answer_ends_with_its_deadline() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = listener.local_addr().unwrap();
    let password = Password::new("secret".into());
    let options = Options::default().with_timeout(Duration::from_millis(300));
    let login = Client::connect_with_password_without_tls(address, "ana", password, options);
    let result = timeout(Duration::from_secs(60), login).await.unwrap();
    assert_eq!(result.unwrap_err(), Error::Timeout);
}

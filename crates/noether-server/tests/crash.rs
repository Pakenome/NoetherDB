//! The real program is killed while clients write, and then it comes back.
//!
//! Each seed has a new database, which goes through several crashes. The clients write down
//! every request and its answer. After each crash, what is in the database has to be
//! something that those answers allow, and the users, the permissions and the quotas have
//! to be the same.
//!
//! **What this cannot show:** killing a process is not a power cut. What the program already
//! gave to the system stays, even without an fsync, so a server that confirms a write after
//! writing it to the file, and before the fsync, passes here. So does a checkpoint without
//! the fsync of the data. The tests of `noether-wal` and
//! `noether-storage` with a simulated disk cover that. The program also starts a checkpoint
//! by itself only after 512 MiB of log, much more than what is written here: the ones
//! interrupted here are those of an opening and of a closing.
//!
//! For a longer run, `SEEDS` is how many seeds, and `FIRST_SEED` is where they start:
//!
//! ```text
//! SEEDS=100 cargo test -p noether-server --test crash -- --nocapture
//! ```
//!
//! A seed decides what is done, but not the exact moment of each crash. So a failure shows
//! all that happened to the key, and keeps the database, also as the crash left it.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write;
use std::io::Read;
use std::ops::Bound;
use std::path::{Path, PathBuf};
use std::process::Stdio;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering::SeqCst};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use std::{env, fs, thread};

use common::{BOTH, Folder, PASSWORD, Program, WRONG, program, run_program, text};
use noether_client::{Client, Error, ErrorCode, MAX_SCAN, MAX_VALUE, Options, Password};
use noether_server::{Rights, create_namespace, create_user, describe_namespaces, grant};
use noether_server::{list_users, set_quota};
use tokio::task::JoinSet;
use tokio::time::{sleep, timeout};

/// Nothing should take this long, so it is a server that stopped answering.
const FOREVER: Duration = Duration::from_secs(60);
const ROUNDS: u64 = 8;
/// Connections that write, and how many requests each one has at once.
const CONNECTIONS: u64 = 3;
const TASKS: u64 = 6;
/// Pages that `small` can use.
const LIMIT: u64 = 60;
const ALL: Bound<&[u8]> = Bound::Unbounded;

struct Mixed(u64);

impl Mixed {
    fn next(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn below(&mut self, limit: u64) -> u64 {
        self.next() % limit
    }
}

/// A value that no other write has. Every part of it tells which one it is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
struct Value {
    id: u64,
    len: usize,
}

impl Value {
    fn bytes(self) -> Vec<u8> {
        let mut rng = Mixed(self.id);
        let mut bytes = self.id.to_le_bytes().to_vec();
        while bytes.len() < self.len {
            bytes.extend(rng.next().to_le_bytes());
        }
        bytes.truncate(self.len);
        bytes
    }
}

#[derive(Clone, Debug, PartialEq)]
enum Outcome {
    /// Still without an answer.
    Waiting,
    /// It was there before this round.
    Before,
    Confirmed,
    /// It has no effect, according to the server or to the client.
    NotMade(Error),
    Unknown(Error),
}

/// A write of one key. `None` removes it.
#[derive(Clone, Debug)]
struct Change {
    value: Option<Value>,
    who: String,
    /// Moments of one clock, that only counts.
    start: u64,
    end: u64,
    outcome: Outcome,
    /// When a client had already read it. A read only returns what is durable, so from then
    /// on it counts as confirmed.
    read: Option<u64>,
}

impl Change {
    fn can_be_seen(&self) -> bool {
        !matches!(self.outcome, Outcome::NotMade(_))
    }

    /// Moment at which it was certainly made.
    fn made_by(&self) -> Option<u64> {
        let answered = matches!(self.outcome, Outcome::Before | Outcome::Confirmed);
        let answered = answered.then_some(self.end);
        [answered, self.read].into_iter().flatten().min()
    }
}

/// What a client read.
#[derive(Clone, Copy, Debug)]
struct Reading {
    start: u64,
    end: u64,
    value: Option<Value>,
}

#[derive(Clone, Debug, Default)]
struct Key {
    changes: Vec<Change>,
    reads: Vec<Reading>,
}

impl Key {
    /// Whether a read that started at `start` and ended at `end` can find `value`: it is
    /// from a change that no other one certainly replaced before the read.
    fn allows(&self, value: Option<Value>, start: u64, end: u64) -> bool {
        self.changes.iter().any(|change| {
            let over = change.made_by().unwrap_or(u64::MAX);
            let replaced =
                |by: &Change| by.start > over && by.made_by().is_some_and(|made| made < start);
            change.value == value
                && change.can_be_seen()
                && change.start < end
                && !self.changes.iter().any(replaced)
        })
    }
}

type Place = (&'static str, Vec<u8>);

/// All that the clients know.
struct Notes {
    clock: AtomicU64,
    keys: Mutex<BTreeMap<Place, Key>>,
    /// Set right before the server is killed. An error before that is its fault.
    killed: AtomicBool,
    confirmed: AtomicU64,
    /// Confirmed, refused, never sent, unknown.
    counts: [AtomicU64; 4],
    failure: Mutex<Option<String>>,
}

impl Notes {
    fn new() -> Self {
        Notes {
            clock: AtomicU64::new(1),
            keys: Mutex::default(),
            killed: AtomicBool::new(false),
            confirmed: AtomicU64::new(0),
            counts: Default::default(),
            failure: Mutex::default(),
        }
    }

    fn now(&self) -> u64 {
        self.clock.fetch_add(1, SeqCst)
    }

    fn fail(&self, what: String) {
        self.failure.lock().unwrap().get_or_insert(what);
    }

    /// Whether the connection goes on after this error.
    fn goes_on(&self, error: &Error) -> bool {
        match error {
            Error::Refused(_) => true,
            Error::UnknownOutcome(inside) => self.goes_on(inside),
            Error::Disconnected | Error::Io(_) if self.killed.load(SeqCst) => false,
            error => {
                self.fail(format!(
                    "the server was running, and a client got {error:?}"
                ));
                false
            }
        }
    }

    /// Makes a change and writes it down. Returns the answer.
    async fn change(
        &self,
        client: &Client,
        who: String,
        place: Place,
        len: Option<usize>,
    ) -> Result<(), Error> {
        let start = self.now();
        // The moment is of only one change, and so is the value.
        let value = len.map(|len| Value { id: start, len });
        let (space, key) = place.clone();
        let position = {
            let mut keys = self.keys.lock().unwrap();
            let changes = &mut keys.entry(place.clone()).or_default().changes;
            if changes.is_empty() {
                changes.push(Change {
                    value: None,
                    who: "nobody".into(),
                    start: 0,
                    end: 0,
                    outcome: Outcome::Before,
                    read: None,
                });
            }
            changes.push(Change {
                value,
                who,
                start,
                end: u64::MAX,
                outcome: Outcome::Waiting,
                read: None,
            });
            changes.len() - 1
        };
        let result = match value {
            Some(value) => client.put(space.as_bytes(), &key, &value.bytes()).await,
            None => client.delete(space.as_bytes(), &key).await,
        };
        let (outcome, count) = match result.clone() {
            Ok(()) => (Outcome::Confirmed, 0),
            Err(Error::UnknownOutcome(error)) => (Outcome::Unknown(*error), 3),
            Err(error @ Error::Refused(_)) => (Outcome::NotMade(error), 1),
            Err(error) => (Outcome::NotMade(error), 2),
        };
        self.counts[count].fetch_add(1, SeqCst);
        self.confirmed.fetch_add(u64::from(count == 0), SeqCst);
        let mut keys = self.keys.lock().unwrap();
        let change = &mut keys.get_mut(&place).unwrap().changes[position];
        (change.outcome, change.end) = (outcome, self.now());
        result
    }

    /// Writes down what a client read since `start`.
    fn read(&self, place: Place, found: Option<&[u8]>, start: u64) {
        let mut keys = self.keys.lock().unwrap();
        let end = self.now();
        let nothing = &mut Key::default();
        let known = keys.get_mut(&place).unwrap_or(nothing);
        let from = |bytes: &[u8]| {
            let mut values = known.changes.iter().filter_map(|change| change.value);
            values.find(|value| value.len == bytes.len() && value.bytes() == bytes)
        };
        let value = match found.map(|bytes| (bytes, from(bytes))) {
            None => None,
            Some((_, Some(value))) => Some(value),
            Some((bytes, None)) => {
                let shown = describe(&place, known);
                self.fail(format!("nobody wrote this: {}\n{shown}", first(bytes)));
                return;
            }
        };
        if known.changes.is_empty() {
            return;
        }
        known.reads.push(Reading { start, end, value });
        // Which removal it was cannot be told.
        if value.is_some() {
            let mut changes = known.changes.iter_mut();
            let change = changes.find(|change| change.value == value).unwrap();
            change.read = Some(change.read.map_or(end, |read| read.min(end)));
        }
    }

    /// Compares all that is stored with what the answers allow. From here on, what was found
    /// is the only possibility.
    fn check(&self, found: &BTreeMap<Place, Vec<u8>>) -> Result<[u64; 2], String> {
        if let Some(failure) = self.failure.lock().unwrap().take() {
            return Err(failure);
        }
        let mut keys = self.keys.lock().unwrap();
        let mut unknown = [0; 2];
        for (place, bytes) in found {
            if !keys.contains_key(place) {
                return Err(format!("{place:?} was never written: {}", first(bytes)));
            }
        }
        for (place, key) in keys.iter_mut() {
            let bytes = found.get(place);
            let written = || key.changes.iter().filter_map(|change| change.value);
            let value = bytes.map(|bytes| written().find(|value| value.bytes() == *bytes));
            let wrong = |what: &str| Err(format!("{what}\n{}", describe(place, key)));
            let value = match value {
                Some(None) => {
                    let shown = first(bytes.unwrap());
                    return wrong(&format!("not a value that was written: {shown}"));
                }
                Some(value) => value,
                None => None,
            };
            for read in &key.reads {
                if !key.allows(read.value, read.start, read.end) {
                    return wrong(&format!("a wrong {read:?}"));
                }
            }
            if !key.allows(value, u64::MAX, u64::MAX) {
                return wrong(&format!("after the crash, it cannot be {value:?}"));
            }
            for change in &key.changes {
                if matches!(change.outcome, Outcome::Unknown(_)) && change.value.is_some() {
                    unknown[usize::from(change.value == value)] += 1;
                }
            }
            key.reads.clear();
            key.changes = vec![Change {
                value,
                who: "an earlier round".into(),
                start: 0,
                end: 0,
                outcome: Outcome::Before,
                read: None,
            }];
        }
        Ok(unknown)
    }
}

fn first(bytes: &[u8]) -> String {
    let start = &bytes[..bytes.len().min(16)];
    let id = start.first_chunk().map(|id| u64::from_le_bytes(*id));
    format!("{} bytes, id {id:?}, {start:02x?}", bytes.len())
}

/// All that happened to a key in this round.
fn describe((space, name): &Place, key: &Key) -> String {
    let mut out = format!("{space}/{}:\n", String::from_utf8_lossy(name));
    for change in &key.changes {
        writeln!(out, "  {}: {change:?}", change.who).unwrap();
    }
    for read in &key.reads {
        writeln!(out, "  {read:?}").unwrap();
    }
    out
}

async fn log_in(address: &str, user: &str, password: &str) -> Result<Client, Error> {
    let options = Options::default().with_timeout(FOREVER);
    let password = Password::new(password.into());
    let address = address.parse().unwrap();
    Client::connect_with_password_without_tls(address, user, password, options).await
}

/// Writes, removes and reads until the server dies.
async fn use_it(client: Client, notes: Arc<Notes>, me: String, mut rng: Mixed) {
    loop {
        // Most keys are only of this task, and some are of all.
        let space = ["app", "app", "app", "small"][rng.below(4) as usize];
        let key = match rng.below(4) {
            0 => format!("shared-{}", rng.below(6)),
            _ => format!("{me}-{}", rng.below(4)),
        };
        let place = (space, key.into_bytes());
        let len = match rng.below(10) {
            0..6 => 8 + rng.below(200),
            6..9 => 8 + rng.below(9000),
            _ => 8 + rng.below(MAX_VALUE as u64 - 7),
        };
        let start = notes.now();
        let result = match rng.below(10) {
            0 => {
                let found = client.get(space.as_bytes(), &place.1).await;
                found.map(|found| notes.read(place, found.as_deref(), start))
            }
            1 => {
                let from = Bound::Included(&place.1[..]);
                let scan = client.scan(space.as_bytes(), from, ALL, 5).await;
                scan.map(|scan| {
                    for (key, value) in scan.items {
                        notes.read((space, key), Some(&value), start);
                    }
                })
            }
            2 | 3 => notes.change(&client, me.clone(), place, None).await,
            _ => {
                let len = Some(len as usize);
                notes.change(&client, me.clone(), place, len).await
            }
        };
        match result {
            Err(error) if !notes.goes_on(&error) => return,
            Err(Error::Refused(code)) if code != ErrorCode::QuotaExceeded || space == "app" => {
                notes.fail(format!("{me} was refused in {space}: {code:?}"));
            }
            _ => {}
        }
    }
}

/// `bia` can read `app`, and nothing else. Her writes use keys that have other writes.
async fn try_what_is_refused(client: Client, notes: Arc<Notes>, mut rng: Mixed) {
    loop {
        let space = ["app", "small"][rng.below(2) as usize];
        let key = format!("shared-{}", rng.below(6)).into_bytes();
        let len = (rng.below(4) > 0).then_some(100);
        match notes.change(&client, "bia".into(), (space, key), len).await {
            Err(Error::Refused(ErrorCode::NoAccess)) => {}
            Err(error) if !notes.goes_on(&error) => return,
            other => {
                notes.fail(format!("bia could write in {space}: {other:?}"));
                return;
            }
        }
        sleep(Duration::from_millis(1)).await;
    }
}

/// Reads the keys that everyone writes, all the time. What it is told has to be durable, so
/// it cannot be missing after the crash.
async fn read_what_is_new(client: Client, notes: Arc<Notes>, mut rng: Mixed) {
    loop {
        let key = format!("shared-{}", rng.below(6)).into_bytes();
        let start = notes.now();
        match client.get(b"app", &key).await {
            Ok(found) => notes.read(("app", key), found.as_deref(), start),
            Err(error) if !notes.goes_on(&error) => return,
            Err(error) => {
                notes.fail(format!("bia could not read app: {error:?}"));
                return;
            }
        }
    }
}

/// All that a user can read in the two namespaces.
async fn read_all(client: &Client) -> Result<BTreeMap<Place, Vec<u8>>, String> {
    let mut found = BTreeMap::new();
    for space in ["app", "small"] {
        let mut last: Option<Vec<u8>> = None;
        loop {
            let start = last.as_deref().map_or(ALL, Bound::Excluded);
            let limit = MAX_SCAN as u32;
            let scan = client.scan(space.as_bytes(), start, ALL, limit).await;
            let scan = scan.map_err(|error| format!("ana cannot list {space}: {error:?}"))?;
            last = scan.items.last().map(|item| item.0.clone());
            found.extend(
                scan.items
                    .into_iter()
                    .map(|(key, value)| ((space, key), value)),
            );
            if !scan.more {
                break;
            }
        }
    }
    Ok(found)
}

/// Logins, permissions and quotas, all through the network.
async fn check_access(address: &str, ana: &Client, notes: &Notes) -> Result<(), String> {
    let refused = |code| Err(Error::Refused(code));
    let expect = |what: &str, right: bool| match right {
        true => Ok(()),
        false => Err(format!("access changed: {what}")),
    };
    let bia = log_in(address, "bia", PASSWORD).await;
    let bia = bia.map_err(|error| format!("bia cannot log in: {error:?}"))?;
    expect("bia reads app", bia.get(b"app", b"none").await == Ok(None))?;
    let none = refused(ErrorCode::NoAccess);
    let write = bia.put(b"app", b"none", b"x").await;
    expect("bia writes in app", write == none)?;
    let read = bia.get(b"small", b"none").await;
    expect(
        "bia reads small",
        read == Err(Error::Refused(ErrorCode::NoAccess)),
    )?;
    let read = ana.get(b"hidden", b"none").await;
    expect(
        "ana reads hidden",
        read == Err(Error::Refused(ErrorCode::NoAccess)),
    )?;
    let wrong = log_in(address, "ana", WRONG).await.map(drop);
    expect("a wrong password", wrong == refused(ErrorCode::LoginFailed))?;

    // The quota ends before this many values of 16 pages.
    let mut full = false;
    let probe = |n: u64| ("small", format!("probe-{n}").into_bytes());
    let most = LIMIT / 16 + 1;
    for n in 0..most {
        match notes
            .change(ana, "probe".into(), probe(n), Some(MAX_VALUE))
            .await
        {
            Ok(()) => {}
            Err(Error::Refused(ErrorCode::QuotaExceeded)) => full = true,
            Err(error) => return Err(format!("a probe failed: {error:?}")),
        }
    }
    expect("the quota of small", full)?;
    for n in 0..most {
        let removed = notes.change(ana, "probe".into(), probe(n), None).await;
        removed.map_err(|error| format!("a probe was not removed: {error:?}"))?;
    }
    Ok(())
}

/// Copies the database as the crash left it, for whoever investigates a failure.
fn keep_copy(from: &Path, to: &Path) {
    let _ = fs::remove_dir_all(to);
    fs::create_dir_all(to).unwrap();
    #[cfg(unix)]
    common::set_mode(to, 0o700);
    for entry in fs::read_dir(from).unwrap() {
        let entry = entry.unwrap();
        let to = to.join(entry.file_name());
        match entry.file_type().unwrap().is_dir() {
            true => keep_copy(&entry.path(), &to),
            false => drop(fs::copy(entry.path(), to).unwrap()),
        }
    }
}

/// Kills a program that this test started, and returns what it wrote as errors. One that
/// had already ended is a failure.
fn kill(mut child: Program) -> Result<String, String> {
    let ended = child.try_wait().unwrap();
    // It may end by itself in this instant, and then there is nothing to kill.
    let _ = child.kill();
    child.wait().unwrap();
    let mut shown = String::new();
    let stderr = child.stderr.as_mut().unwrap();
    stderr.read_to_string(&mut shown).unwrap();
    match ended {
        Some(status) => Err(format!("the server ended by itself: {status}\n{shown}")),
        None => Ok(shown),
    }
}

/// One database, with its copy from the last crash. A failure leaves both.
struct Kept {
    folder: Option<Folder>,
    copy: Option<Folder>,
}

impl Drop for Kept {
    fn drop(&mut self) {
        if thread::panicking() {
            std::mem::forget((self.folder.take(), self.copy.take()));
        }
    }
}

struct Totals {
    counts: [u64; 4],
    /// Writes with an unknown outcome that did not appear, and that did.
    unknown: [u64; 2],
    /// Openings and closings that were killed: how many did not end, and how many did.
    interrupted: [u64; 2],
}

fn new_database() -> Folder {
    let folder = Folder::new();
    let db = folder.open();
    for name in [&b"app"[..], b"small", b"hidden"] {
        create_namespace(&db, name).unwrap();
    }
    let only_read = Rights {
        read: true,
        write: false,
    };
    for user in ["ana", "bia", "caio"] {
        create_user(&db, user, PASSWORD).unwrap();
    }
    for user in ["ana", "caio"] {
        grant(&db, user, b"app", BOTH).unwrap();
        grant(&db, user, b"small", BOTH).unwrap();
    }
    grant(&db, "bia", b"app", only_read).unwrap();
    set_quota(&db, b"small", Some(LIMIT)).unwrap();
    db.close().unwrap();
    folder
}

/// What the program lists of users, accesses and changes.
fn listed(dir: &Path) -> Result<String, String> {
    let mut all = String::new();
    for command in ["list-users", "list-changes"] {
        let output = program(&[command], dir).output().unwrap();
        if !output.status.success() {
            return Err(format!("{command}: {}", text(&output)));
        }
        // The rest are warnings, which depend on the crash.
        all += str::from_utf8(&output.stdout).unwrap();
    }
    Ok(all)
}

/// Starts the program or a command, which open the database, and kills it on the way.
fn interrupt(dir: &Path, after: Duration, command: bool) -> Result<bool, String> {
    let args: &[&str] = if command {
        &["list-users"]
    } else {
        &["--port", "0"]
    };
    let mut starting = program(args, dir);
    starting.stdout(Stdio::piped()).stderr(Stdio::piped());
    let mut child = starting.spawn().unwrap();
    thread::sleep(after);
    let _ = child.kill();
    let output = child.wait_with_output().unwrap();
    let shown = text(&output);
    if shown.contains("error:") || shown.contains("panicked") {
        return Err(format!("{args:?} failed: {shown}"));
    }
    Ok(match command {
        true => output.status.success(),
        false => shown.contains("listening"),
    })
}

fn a_seed(seed: u64, totals: &mut Totals) {
    let place = Kept {
        folder: Some(new_database()),
        copy: Some(Folder::new()),
    };
    let dir: PathBuf = place.folder.as_ref().unwrap().0.clone();
    let copy: PathBuf = place.copy.as_ref().unwrap().0.clone();
    let mut round = 0;
    let result = rounds(seed, &dir, &copy, totals, &mut round);
    if let Err(what) = result {
        panic!(
            "FIRST_SEED={seed} SEEDS=1, round {round}: {what}\n\
             the database: {}\nas the crash left it: {}",
            dir.display(),
            copy.display()
        );
    }
}

fn rounds(
    seed: u64,
    dir: &Path,
    copy: &Path,
    totals: &mut Totals,
    round: &mut u64,
) -> Result<(), String> {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let mut rng = Mixed(seed);
    let notes = Arc::new(Notes::new());
    let access = listed(dir)?;
    for n in 0..ROUNDS {
        *round = n;
        notes.killed.store(false, SeqCst);
        let begin = Instant::now();
        let (server, address) = run_program(&["--port", "0"], dir)?;
        let opening = begin.elapsed();
        runtime.block_on(async {
            let ana = log_in(&address, "ana", PASSWORD).await;
            let ana = ana.map_err(|error| format!("ana cannot log in: {error:?}"))?;
            let unknown = notes.check(&read_all(&ana).await?)?;
            (0..2).for_each(|n| totals.unknown[n] += unknown[n]);
            check_access(&address, &ana, &notes).await
        })?;

        let crash = runtime.block_on(crash(server, &address, &notes, &mut rng));
        // Before anything opens it again.
        keep_copy(dir, copy);
        crash?;
        // An opening or a closing that is interrupted, sometimes more than once.
        for again in 0..rng.below(4) {
            let after = match again {
                0 => Duration::ZERO,
                _ => opening.mul_f64(rng.below(170) as f64 / 100.0),
            };
            let ended = interrupt(dir, after, rng.below(2) == 0)?;
            totals.interrupted[usize::from(ended)] += 1;
        }
        // A command that ends leaves the database closed.
        if rng.below(3) == 0 && listed(dir)? != access {
            return Err("the program lists other users, accesses or changes".into());
        }
    }
    (0..4).for_each(|n| totals.counts[n] += notes.counts[n].load(SeqCst));
    check_closed(dir, &notes)?;
    match listed(dir)? == access {
        true => Ok(()),
        false => Err("the program lists other users, accesses or changes".into()),
    }
}

/// Many clients use the server, until it is killed.
async fn crash(
    server: Program,
    address: &str,
    notes: &Arc<Notes>,
    rng: &mut Mixed,
) -> Result<(), String> {
    let mut tasks = JoinSet::new();
    for n in 0..=CONNECTIONS {
        let (address, notes) = (address.to_owned(), notes.clone());
        let mut rng = Mixed(rng.next());
        // Not all are inside when the first ones start, or even at the crash.
        tasks.spawn(async move {
            let user = ["ana", "caio", "ana", "bia"][n as usize];
            let client = match log_in(&address, user, PASSWORD).await {
                Ok(client) => client,
                Err(error) => {
                    notes.goes_on(&error);
                    return;
                }
            };
            let mut tasks = JoinSet::new();
            if user == "bia" {
                for _ in 0..3 {
                    let rng = Mixed(rng.next());
                    tasks.spawn(read_what_is_new(client.clone(), notes.clone(), rng));
                }
                tasks.spawn(try_what_is_refused(client, notes, rng));
            } else {
                for task in 0..TASKS {
                    let me = format!("{user}-{n}-{task}");
                    let rng = Mixed(rng.next());
                    tasks.spawn(use_it(client.clone(), notes.clone(), me, rng));
                }
            }
            tasks.join_all().await;
        });
    }
    let target = notes.confirmed.load(SeqCst) + rng.below(400);
    let enough = async {
        while notes.confirmed.load(SeqCst) < target && notes.failure.lock().unwrap().is_none() {
            sleep(Duration::from_millis(1)).await;
        }
    };
    let reached = timeout(FOREVER, enough).await;
    sleep(Duration::from_micros(rng.below(3000))).await;
    notes.killed.store(true, SeqCst);
    let shown = kill(server)?;
    let ended = timeout(FOREVER, tasks.join_all()).await;
    if let Some(failure) = notes.failure.lock().unwrap().take() {
        return Err(format!("{failure}\nthe server wrote: {shown}"));
    }
    reached.map_err(|_| format!("the writes stopped\nthe server wrote: {shown}"))?;
    ended.map_err(|_| "a client never ended after the server died".to_owned())?;
    Ok(())
}

/// After the last crash, without the server: every page, the contents and the quota.
fn check_closed(dir: &Path, notes: &Notes) -> Result<(), String> {
    let failed = |what: &str, e: &dyn std::fmt::Debug| format!("{what}: {e:?}");
    let db = noether_storage::Db::open(dir, noether_storage::Options::default());
    let mut db = db.map_err(|e| failed("opening", &e))?;
    db.verify().map_err(|e| failed("verifying", &e))?;
    let mut found = BTreeMap::new();
    for space in ["app", "small"] {
        let namespace = db.namespace(space.as_bytes());
        let namespace = namespace.map_err(|e| failed("finding a namespace", &e))?;
        let namespace = namespace.ok_or_else(|| format!("{space} is missing"))?;
        // Fewer keys than this are ever used.
        let scan = namespace.range_scan(ALL, ALL, MAX_SCAN, usize::MAX);
        let scan = scan.map_err(|e| failed("scanning", &e))?;
        if scan.more {
            return Err(format!("{space} has more keys than were ever used"));
        }
        let items = scan.items.into_iter();
        found.extend(items.map(|(key, value)| ((space, key), value)));
    }
    notes.check(&found)?;
    let spaces = describe_namespaces(&db).map_err(|e| failed("listing namespaces", &e))?;
    let users = list_users(&db).map_err(|e| failed("listing users", &e))?;
    let names: BTreeSet<_> = spaces.iter().map(|space| &space.name[..]).collect();
    let expected = BTreeSet::from([&b"app"[..], b"hidden", b"small"]);
    let quotas: Vec<_> = spaces
        .iter()
        .filter_map(|space| space.quota.as_ref().ok()?.as_ref())
        .collect();
    let right = matches!(quotas[..], [quota] if quota.limit == LIMIT && quota.used <= LIMIT);
    if names != expected
        || !right
        || spaces.iter().any(|space| space.quota.is_err())
        || users.len() != 3
    {
        return Err(format!(
            "the namespaces, quotas or users changed: {spaces:?}"
        ));
    }
    db.close().map_err(|e| failed("closing", &e))
}

#[test]
fn what_was_answered_survives_crashes_of_the_program() {
    let number = |name, default| env::var(name).map_or(default, |n| n.parse().unwrap());
    let (seeds, first): (u64, u64) = (number("SEEDS", 1), number("FIRST_SEED", 0));
    let mut totals = Totals {
        counts: [0; 4],
        unknown: [0; 2],
        interrupted: [0; 2],
    };
    for seed in first..first + seeds {
        a_seed(seed, &mut totals);
    }
    let [confirmed, refused, not_sent, unknown] = totals.counts;
    println!("{confirmed} confirmed, {refused} refused, {not_sent} not sent, {unknown} unknown");
    let [missing, there] = totals.unknown;
    println!("unknown insertions: {there} there, {missing} not there or replaced");
    let [early, late] = totals.interrupted;
    println!("killed while opening or closing: {early}; after that: {late}");
    // Otherwise it proves little.
    assert!(confirmed > 0 && refused > 0 && unknown > 0);
}

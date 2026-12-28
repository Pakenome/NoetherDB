use std::collections::HashMap;
use std::net::{IpAddr, Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::{fmt, io};

use noether_storage::Db;
use tokio::net::TcpListener;
use tokio::sync::{Semaphore, watch};
use tokio::task::{JoinSet, spawn_blocking};
use tokio::time::{sleep, timeout};

use crate::access::{finish_removals, list_users};
use crate::connection::{self, Shared};
use crate::live::{UserChanges, WhileRunning};
use crate::login::Logins;
use crate::protocol::MAX_FRAME;
use crate::users::{UserError, Users};
use crate::work::{Workers, lock};

/// Pause after the system refuses to accept a connection, which usually means that
/// there are too many open files.
const ACCEPT_PAUSE: Duration = Duration::from_millis(100);

/// Limits of the server. None can be turned off.
#[derive(Clone, Copy, Debug)]
#[non_exhaustive]
pub struct Settings {
    /// Connections at once. More are closed without an answer.
    pub connections: usize,
    /// Connections at once from the same address. All those from this computer
    /// count as one address.
    pub connections_per_ip: usize,
    /// Requests of a connection still without an answer. The server does not read
    /// more until one is answered.
    pub requests_per_connection: usize,
    /// Threads that use the storage. A write leaves its thread once it is in the log.
    pub threads: usize,
    /// Requests that wait for a thread. More are refused as busy.
    pub queue: usize,
    /// Requests of a user in progress at once, in all their connections: in the queue, in
    /// a thread, waiting for the disk, or with the answer still to be sent. More are
    /// refused as busy. Without login there are no users, so this does not apply.
    pub requests_per_user: usize,
    /// Memory for requests in progress and answers not sent yet, in bytes. Requests
    /// that could go over it are refused as busy.
    pub memory: usize,
    /// Passwords checked at once. Each one takes 19 MiB and a processor.
    pub logins: usize,
    /// Passwords checked at once for the same address.
    pub logins_per_ip: usize,
    /// Logins that wait to be checked. More are refused as busy.
    pub login_queue: usize,
    /// Time for a new connection to send its login. Starts again after a wrong
    /// password. The time that the server takes to answer does not count.
    pub login_deadline: Duration,
    /// Time to receive a whole frame, from its first byte.
    pub frame_deadline: Duration,
    /// Time for the client to receive each answer.
    pub answer_deadline: Duration,
    /// Time that a connection can stay open without starting a frame.
    pub idle: Duration,
    /// Time that open connections have to finish when the server stops.
    pub stop_deadline: Duration,
}

impl Default for Settings {
    fn default() -> Self {
        Settings {
            connections: 1024,
            connections_per_ip: 64,
            requests_per_connection: 32,
            threads: 64,
            queue: 1024,
            requests_per_user: 256,
            memory: 256 << 20,
            logins: 4,
            logins_per_ip: 2,
            login_queue: 64,
            login_deadline: Duration::from_secs(5),
            frame_deadline: Duration::from_secs(10),
            answer_deadline: Duration::from_secs(10),
            idle: Duration::from_secs(5 * 60),
            stop_deadline: Duration::from_secs(10),
        }
    }
}

/// A setting with a value that is not allowed.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InvalidSetting(&'static str);

impl fmt::Display for InvalidSetting {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "invalid setting: {}", self.0)
    }
}

impl std::error::Error for InvalidSetting {}

impl Settings {
    /// Checks every value.
    pub fn check(&self) -> Result<(), InvalidSetting> {
        let numbers = [
            (self.connections, "connections"),
            (self.connections_per_ip, "connections_per_ip"),
            (self.requests_per_connection, "requests_per_connection"),
            (self.threads, "threads"),
            (self.queue, "queue"),
            (self.requests_per_user, "requests_per_user"),
            (self.logins, "logins"),
            (self.logins_per_ip, "logins_per_ip"),
            (self.login_queue, "login_queue"),
        ];
        let times = [
            (self.login_deadline, "login_deadline"),
            (self.frame_deadline, "frame_deadline"),
            (self.answer_deadline, "answer_deadline"),
            (self.idle, "idle"),
            (self.stop_deadline, "stop_deadline"),
        ];
        // The largest that the semaphores accept.
        let too_large = |n| n > Semaphore::MAX_PERMITS;
        if let Some((_, name)) = numbers.iter().find(|(n, _)| *n == 0 || too_large(*n)) {
            return Err(InvalidSetting(name));
        }
        if let Some((_, name)) = times.iter().find(|(time, _)| time.is_zero()) {
            return Err(InvalidSetting(name));
        }
        // Below this, some requests would never be accepted.
        if self.memory < 2 * MAX_FRAME || too_large(self.memory) {
            return Err(InvalidSetting("memory"));
        }
        Ok(())
    }
}

/// A server that listens, but only starts to answer with [`Server::run`].
pub struct Server {
    listener: TcpListener,
    workers: Workers,
    settings: Settings,
    /// Without it, there is no login.
    logins: Option<Arc<Logins>>,
    /// The same.
    live: Option<WhileRunning>,
}

impl Server {
    /// Listens on `127.0.0.1`. Port zero lets the system choose one. Every connection
    /// has to log in before anything else.
    ///
    /// Fails if there is no user who can log in: see [`crate::create_user`] and
    /// [`crate::UserInfo::has_current_password`]. Each user can only read and write what
    /// [`crate::grant`] gave them.
    pub async fn bind(db: Db, port: u16, settings: Settings) -> io::Result<Self> {
        check(&settings)?;
        let loading = spawn_blocking(move || {
            let users = Users::load(&db)?;
            let is_new = users.is_empty() && list_users(&db)?.is_empty();
            Ok::<_, UserError>((db, users, is_new))
        });
        let loaded = loading.await.map_err(io::Error::other)?;
        let (db, users, is_new) = loaded.map_err(io::Error::other)?;
        if is_new {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                "there is no user yet; create the first one with create-user",
            ));
        }
        if users.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "no user can log in: no stored password is from the last change of it; \
                 use set-password",
            ));
        }
        let logins = Arc::new(Logins::new(users, &settings));
        Server::start(db, port, settings, Some(logins)).await
    }

    /// The same, but without login, even if there are users: **any program on this
    /// computer can read and write all the data**.
    pub async fn bind_without_login(db: Db, port: u16, settings: Settings) -> io::Result<Self> {
        check(&settings)?;
        let finishing = spawn_blocking(move || finish_removals(&db).map(|()| db));
        let finished = finishing.await.map_err(io::Error::other)?;
        let db = finished.map_err(io::Error::other)?;
        Server::start(db, port, settings, None).await
    }

    /// There is no way to listen on another address, because there is no TLS yet.
    async fn start(
        db: Db,
        port: u16,
        settings: Settings,
        logins: Option<Arc<Logins>>,
    ) -> io::Result<Self> {
        check(&settings)?;
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
        let workers = Workers::start(db, settings.threads, settings.queue)?;
        let live = logins.as_ref();
        let live = live.map(|logins| WhileRunning::new(workers.db(), Arc::clone(logins)));
        Ok(Server {
            listener,
            workers,
            settings,
            logins,
            live,
        })
    }

    /// Address where it listens.
    pub fn local_addr(&self) -> io::Result<SocketAddr> {
        self.listener.local_addr()
    }

    /// Changes users and access while the server runs, with effect on the connections
    /// already open. There is none without login, where permissions do not apply.
    pub fn user_changes(&self) -> Option<UserChanges> {
        self.live.as_ref().map(WhileRunning::changes)
    }

    /// Answers clients until `stop` ends.
    ///
    /// Then it accepts nothing more, answers the requests already received, for up to
    /// [`Settings::stop_deadline`], and returns the database, to be closed.
    pub async fn run(self, stop: impl Future<Output = ()>) -> Db {
        let Server {
            listener,
            workers,
            settings,
            logins,
            live,
        } = self;
        let (stopping, stopped) = watch::channel(false);
        let shared = Arc::new(Shared {
            jobs: workers.queue(),
            memory: Arc::new(Semaphore::new(settings.memory)),
            settings,
            logins,
            stopped,
        });
        let addresses = Arc::new(Addresses::default());
        let mut connections = JoinSet::new();
        tokio::pin!(stop);
        loop {
            let accepted = tokio::select! {
                () = &mut stop => break,
                // Only to forget the ones that ended.
                Some(_) = connections.join_next() => continue,
                accepted = listener.accept() => accepted,
            };
            let Ok((stream, address)) = accepted else {
                tokio::select! {
                    () = &mut stop => break,
                    () = sleep(ACCEPT_PAUSE) => continue,
                }
            };
            if connections.len() >= settings.connections {
                continue;
            }
            let Some(place) = addresses.enter(address.ip(), settings.connections_per_ip) else {
                continue;
            };
            let shared = Arc::clone(&shared);
            connections.spawn(async move {
                connection::serve(stream, place.address, &shared).await;
                drop(place);
            });
        }
        drop(listener);
        let _ = stopping.send(true);
        let all = async { while connections.join_next().await.is_some() {} };
        let _ = timeout(settings.stop_deadline, all).await;
        connections.shutdown().await;
        // The threads stop when nobody can send them anything else.
        drop(shared);
        let finished = spawn_blocking(move || {
            // It also has the database.
            drop(live);
            workers.finish()
        });
        let finished = finished.await;
        finished.expect("the threads never panic")
    }
}

fn check(settings: &Settings) -> io::Result<()> {
    let invalid = |e| io::Error::new(io::ErrorKind::InvalidInput, e);
    settings.check().map_err(invalid)
}

/// How many connections each address has.
#[derive(Default)]
struct Addresses(Mutex<HashMap<IpAddr, usize>>);

impl Addresses {
    fn enter(self: &Arc<Self>, address: IpAddr, max: usize) -> Option<Place> {
        // A program can use any address of 127.0.0.0/8, so they all count as one.
        let address = match address.is_loopback() {
            true => Ipv4Addr::LOCALHOST.into(),
            false => address,
        };
        let mut counts = lock(&self.0);
        let count = counts.entry(address).or_default();
        if *count >= max {
            return None;
        }
        *count += 1;
        Some(Place {
            addresses: Arc::clone(self),
            address,
        })
    }
}

/// One connection of an address. Dropping it makes room for another.
struct Place {
    addresses: Arc<Addresses>,
    address: IpAddr,
}

impl Drop for Place {
    fn drop(&mut self) {
        let mut counts = lock(&self.addresses.0);
        if let Some(count) = counts.get_mut(&self.address) {
            *count -= 1;
            if *count == 0 {
                counts.remove(&self.address);
            }
        }
    }
}

//! Limits on logins (D13). Each verification takes a lot of memory and processor time,
//! so without them a client could use up the server just by guessing passwords.

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tokio::task::spawn_blocking;
use tokio::time::sleep;
use zeroize::Zeroizing;

use crate::Settings;
use crate::access::Access;
use crate::pools::Pools;
use crate::protocol::{ErrorCode, Request};
use crate::users::Users;
use crate::work::lock;

/// Failures before attempts start to wait.
const FREE_FAILURES: u32 = 5;
const MAX_WAIT: Duration = Duration::from_secs(30);
/// Failures are forgotten after this time without another one.
const FORGET: Duration = Duration::from_secs(15 * 60);
/// Pairs of user and address with failures. A client can invent names, so there has to
/// be a limit. Pushing one out takes as many verifications as this.
const MAX_FAILURES: usize = 10_000;

pub(crate) struct Logins {
    users: Users,
    failures: Mutex<Failures>,
    /// Places for logins that wait for a verification.
    queue: Semaphore,
    /// Verifications at once.
    all: Arc<Semaphore>,
    /// The same, for each address.
    by_ip: Pools<IpAddr>,
    /// Requests in progress of each user. Only a right password gets here, so nobody
    /// can add names that do not exist.
    pub(crate) by_user: Pools<String>,
}

/// A login that was accepted.
#[cfg_attr(test, derive(Debug))]
pub(crate) struct LoggedIn {
    pub(crate) access: Access,
    /// The part of the queue of this user, which all their connections share.
    pub(crate) share: Arc<Semaphore>,
}

/// A login that was refused.
pub(crate) struct Denied {
    pub(crate) code: ErrorCode,
    /// The password was checked, and not just refused because the server is busy.
    pub(crate) verified: bool,
}

const BUSY: Denied = Denied {
    code: ErrorCode::Busy,
    verified: false,
};

impl Logins {
    pub(crate) fn new(users: Users, settings: &Settings) -> Self {
        Logins {
            users,
            failures: Mutex::default(),
            queue: Semaphore::new(settings.login_queue),
            all: Arc::new(Semaphore::new(settings.logins)),
            by_ip: Pools::new(settings.logins_per_ip),
            by_user: Pools::new(settings.requests_per_user),
        }
    }

    /// Checks a frame with a login, already decoded once.
    pub(crate) async fn attempt(
        self: &Arc<Self>,
        frame: Zeroizing<Vec<u8>>,
        ip: IpAddr,
    ) -> Result<LoggedIn, Denied> {
        let Ok((_, Request::Login { user, .. })) = Request::decode(&frame) else {
            unreachable!("only logins come here");
        };
        let key = (ip, user.to_owned());
        // Outside the queue, so that it never holds back other users.
        let wait = lock(&self.failures).wait(&key, Instant::now());
        sleep(wait).await;

        let permits = {
            let _place = self.queue.try_acquire().map_err(|_| BUSY)?;
            // First the one of the address, so that an address with many logins does
            // not hold back the others.
            let by_ip = acquire(self.by_ip.of(&ip)).await;
            (by_ip, acquire(Arc::clone(&self.all)).await)
        };
        // Others may have failed meanwhile, or taken this turn.
        if !lock(&self.failures).start(&key, Instant::now()) {
            return Err(BUSY);
        }
        let logins = Arc::clone(self);
        // If the client leaves, this still goes on, holds its place and counts.
        let checking = spawn_blocking(move || {
            let _permits = permits;
            let accepted = match Request::decode(&frame) {
                Ok((_, Request::Login { user, password })) => logins.users.verify(user, password),
                _ => None,
            };
            let user = key.1.clone();
            lock(&logins.failures).finish(key, Instant::now(), accepted.is_some());
            accepted.map(|access| LoggedIn {
                access,
                share: logins.by_user.of(&user),
            })
        });
        let code = match checking.await {
            Ok(Some(logged_in)) => return Ok(logged_in),
            Ok(None) => ErrorCode::LoginFailed,
            Err(_) => ErrorCode::Internal,
        };
        Err(Denied {
            code,
            verified: true,
        })
    }
}

async fn acquire(semaphore: Arc<Semaphore>) -> OwnedSemaphorePermit {
    let permit = semaphore.acquire_owned().await;
    permit.expect("it is never closed")
}

type Key = (IpAddr, String);

/// Failures of each user from each address. Names that do not exist count too, or the
/// wait would tell which ones do.
#[derive(Default)]
struct Failures(HashMap<Key, Failed>);

struct Failed {
    count: u32,
    last: Instant,
    /// No attempt starts before this.
    next: Instant,
}

impl Failures {
    /// How long an attempt has to wait.
    fn wait(&self, key: &Key, now: Instant) -> Duration {
        let next = self.0.get(key).map(|failed| failed.next);
        next.map_or(Duration::ZERO, |next| next.saturating_duration_since(now))
    }

    /// Whether an attempt can start now. If so, others of the same user and address
    /// have to wait again, so that many connections do not get more attempts than one.
    fn start(&mut self, key: &Key, now: Instant) -> bool {
        let Some(failed) = self.0.get_mut(key) else {
            return true;
        };
        if now < failed.next {
            return false;
        }
        failed.next = now + delay(failed.count);
        true
    }

    fn finish(&mut self, key: Key, now: Instant, accepted: bool) {
        self.0
            .retain(|_, failed| now.saturating_duration_since(failed.last) < FORGET);
        if accepted {
            self.0.remove(&key);
            return;
        }
        if self.0.len() >= MAX_FAILURES && !self.0.contains_key(&key) {
            let oldest = self.0.iter().min_by_key(|(_, failed)| failed.last);
            if let Some(oldest) = oldest.map(|(key, _)| key.clone()) {
                self.0.remove(&oldest);
            }
        }
        let failed = self.0.entry(key).or_insert(Failed {
            count: 0,
            last: now,
            next: now,
        });
        failed.count = failed.count.saturating_add(1);
        failed.last = now;
        failed.next = now + delay(failed.count);
    }
}

/// Wait after a number of failures: none at first, then 1 s, and then twice as much
/// each time.
fn delay(failures: u32) -> Duration {
    match failures.checked_sub(FREE_FAILURES) {
        None => Duration::ZERO,
        Some(extra) => MAX_WAIT.min(Duration::from_secs(1 << extra.min(5))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(user: &str, ip: u8) -> Key {
        (IpAddr::from([10, 0, 0, ip]), user.into())
    }

    fn fail(failures: &mut Failures, key: &Key, now: Instant) {
        assert!(failures.start(key, now));
        failures.finish(key.clone(), now, false);
    }

    #[tokio::test]
    async fn an_address_with_many_logins_does_not_hold_back_the_others() {
        let logins = Arc::new(Logins::new(Users::none(), &Settings::default()));
        let attempt = |ip: u8| {
            let mut frame = Vec::new();
            let (user, password) = ("ana", "x");
            let login = Request::Login { user, password };
            login.encode(1, &mut frame).unwrap();
            let frame = Zeroizing::new(frame.split_off(crate::protocol::LEN));
            let logins = Arc::clone(&logins);
            async move { logins.attempt(frame, [10, 0, 0, ip].into()).await }
        };
        let first = logins.by_ip.of(&IpAddr::from([10, 0, 0, 1]));
        let held = first.try_acquire_many(2).unwrap();
        // Its places are all taken, so more logins only wait.
        assert!(first.try_acquire().is_err());
        let waiting = tokio::spawn(attempt(1));
        let denied = attempt(2).await.unwrap_err();
        assert_eq!(denied.code, ErrorCode::LoginFailed);
        assert!(!waiting.is_finished());
        drop(held);
        assert!(waiting.await.unwrap().unwrap_err().verified);

        // The limit for all addresses together.
        let all = logins.all.try_acquire_many(4).unwrap();
        assert!(logins.all.try_acquire().is_err());
        let waiting = tokio::spawn(attempt(3));
        sleep(Duration::from_millis(200)).await;
        assert!(!waiting.is_finished());
        drop(all);
        assert!(waiting.await.unwrap().unwrap_err().verified);
    }

    #[test]
    fn the_wait_grows_up_to_its_maximum() {
        let mut failures = Failures::default();
        let mut now = Instant::now();
        let ana = key("ana", 1);
        for expected in [0, 0, 0, 0, 1, 2, 4, 8, 16, 30, 30, 30] {
            fail(&mut failures, &ana, now);
            let wait = failures.wait(&ana, now);
            assert_eq!(wait, Duration::from_secs(expected));
            if expected > 0 {
                let early = now + wait - Duration::from_millis(1);
                assert!(!failures.start(&ana, early));
            }
            now += wait;
        }
        // Neither another user nor another address waits.
        for other in [key("bia", 1), key("ana", 2)] {
            assert_eq!(failures.wait(&other, now), Duration::ZERO);
            assert!(failures.start(&other, now));
        }
    }

    #[test]
    fn many_connections_do_not_get_more_attempts() {
        let mut failures = Failures::default();
        let mut now = Instant::now();
        let ana = key("ana", 1);
        for _ in 0..FREE_FAILURES {
            fail(&mut failures, &ana, now);
        }
        now += Duration::from_secs(1);
        assert!(failures.start(&ana, now));
        // The first one is still being checked.
        assert!(!failures.start(&ana, now));
    }

    #[test]
    fn a_right_password_or_time_clears_the_failures() {
        let mut failures = Failures::default();
        let now = Instant::now();
        let (ana, bia) = (key("ana", 1), key("bia", 1));
        for _ in 0..FREE_FAILURES {
            fail(&mut failures, &ana, now);
            fail(&mut failures, &bia, now);
        }
        failures.finish(ana.clone(), now, true);
        assert_eq!(failures.wait(&ana, now), Duration::ZERO);
        assert!(failures.wait(&bia, now) > Duration::ZERO);
        fail(&mut failures, &bia, now + FORGET);
        assert_eq!(failures.wait(&bia, now + FORGET), Duration::ZERO);
    }

    #[test]
    fn invented_names_do_not_fill_the_memory() {
        let mut failures = Failures::default();
        let start = Instant::now();
        for n in 0..MAX_FAILURES + 10 {
            let now = start + Duration::from_micros(n as u64);
            failures.finish(key(&n.to_string(), 1), now, false);
        }
        assert_eq!(failures.0.len(), MAX_FAILURES);
        assert!(!failures.0.contains_key(&key("0", 1)));
        assert!(failures.0.contains_key(&key(&MAX_FAILURES.to_string(), 1)));
    }

    /// Leaving gives back every place, whatever the attempt was doing. One already being
    /// checked counts as a failure, and the others do not count nor get checked.
    #[tokio::test]
    async fn leaving_at_any_moment_keeps_every_count() {
        let logins = Arc::new(Logins::new(Users::none(), &Settings::default()));
        let address = IpAddr::from([10, 0, 0, 1]);
        let ana = key("ana", 1);
        let attempt = || {
            let mut frame = Vec::new();
            let (user, password) = ("ana", "x");
            let login = Request::Login { user, password };
            login.encode(1, &mut frame).unwrap();
            let frame = Zeroizing::new(frame.split_off(crate::protocol::LEN));
            let logins = Arc::clone(&logins);
            tokio::spawn(async move { logins.attempt(frame, address).await })
        };
        let count = || lock(&logins.failures).0.get(&ana).map_or(0, |f| f.count);
        let settings = Settings::default();
        let pause = || sleep(Duration::from_millis(1));

        // While it is checked. Nothing else can stop it from counting.
        for expected in 1..=FREE_FAILURES {
            let checking = attempt();
            while logins.all.available_permits() == settings.logins && count() < expected {
                tokio::task::yield_now().await;
            }
            checking.abort();
            while count() < expected || logins.all.available_permits() < settings.logins {
                pause().await;
            }
            assert_eq!(count(), expected);
        }

        // During the wait.
        lock(&logins.failures).0.get_mut(&ana).unwrap().next = Instant::now() + MAX_WAIT;
        let waiting: Vec<_> = (0..50).map(|_| attempt()).collect();
        pause().await;
        for attempt in &waiting {
            attempt.abort();
        }
        for attempt in waiting {
            assert!(attempt.await.is_err_and(|e| e.is_cancelled()));
        }
        assert!(lock(&logins.failures).wait(&ana, Instant::now()) > Duration::from_secs(15));

        // In the queue, for the address and for all of them.
        lock(&logins.failures).0.get_mut(&ana).unwrap().next = Instant::now();
        let slots = logins.by_ip.of(&address);
        for limit in [&slots, &logins.all] {
            let all = limit.available_permits();
            let held = limit.try_acquire_many(all as u32).unwrap();
            let waiting: Vec<_> = (0..settings.login_queue).map(|_| attempt()).collect();
            while logins.queue.available_permits() > 0 {
                pause().await;
            }
            assert!(attempt().await.unwrap().is_err_and(|e| !e.verified));
            for attempt in &waiting {
                attempt.abort();
            }
            for attempt in waiting {
                assert!(attempt.await.is_err_and(|e| e.is_cancelled()));
            }
            drop(held);
        }
        assert_eq!(count(), FREE_FAILURES);
        assert_eq!(logins.queue.available_permits(), settings.login_queue);
        assert_eq!(logins.all.available_permits(), settings.logins);
        assert_eq!(slots.available_permits(), settings.logins_per_ip);
        // The turn was not taken by any of them.
        assert!(attempt().await.unwrap().unwrap_err().verified);
    }
}

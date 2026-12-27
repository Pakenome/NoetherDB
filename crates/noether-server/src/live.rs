//! Changes of users and access while the server runs.
//!
//! Each one is made in the database first, exactly as the local commands make it, and
//! then the server reads the user again. So what the connections use always comes from
//! what is stored, and not from what a command meant to do.

use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::{Arc, Mutex};

use noether_storage::{Db, Dir, StdDir};
use tokio::task::spawn_blocking;
use zeroize::Zeroizing;

use crate::access::{Rights, grant, revoke};
use crate::login::Logins;
use crate::users::{UserError, Users, remove_user, set_password};
use crate::work::lock;

/// Changes users and their access while a [`crate::Server`] with login runs. It comes
/// from [`crate::Server::user_changes`], and works until the server stops.
///
/// Once a change returns, no request is accepted with what the user could do before it.
/// A request is accepted when its permission is checked, right after it arrives. The ones
/// accepted before still go on after [`revoke`](Self::revoke), and are answered. After
/// [`set_password`](Self::set_password) and [`remove_user`](Self::remove_user), the
/// connections of the user are closed without waiting for them: the ones that already
/// started may still end, without an answer.
///
/// After an error, a change may have been made or not, and the server applies what is
/// stored. If it cannot read that, it closes the connections of the user, who cannot log
/// in until a change of that user works or the server starts again.
///
/// Changes are made one at a time. Dropping the future of one does not undo it.
#[derive(Clone)]
pub struct UserChanges(Arc<Live>);

impl UserChanges {
    /// The same as [`crate::grant`], also for connections already open.
    pub async fn grant(
        &self,
        user: &str,
        namespace: &[u8],
        rights: Rights,
    ) -> Result<bool, UserError> {
        let namespace = namespace.to_vec();
        self.change(user, move |db, user| grant(db, user, &namespace, rights))
            .await
    }

    /// The same as [`crate::revoke`], also for connections already open.
    pub async fn revoke(
        &self,
        user: &str,
        namespace: &[u8],
        rights: Rights,
    ) -> Result<bool, UserError> {
        let namespace = namespace.to_vec();
        self.change(user, move |db, user| revoke(db, user, &namespace, rights))
            .await
    }

    /// The same as [`crate::set_password`], and closes every connection of the user, even
    /// if the password is the same as before.
    pub async fn set_password(&self, user: &str, password: &str) -> Result<(), UserError> {
        let password = Zeroizing::new(password.to_owned());
        self.change(user, move |db, user| set_password(db, user, &password))
            .await
    }

    /// The same as [`crate::remove_user`], and closes every connection of the user.
    pub async fn remove_user(&self, user: &str) -> Result<(), UserError> {
        self.change(user, remove_user).await
    }

    async fn change<T: Send + 'static>(
        &self,
        user: &str,
        change: impl FnOnce(&Db, &str) -> Result<T, UserError> + Send + 'static,
    ) -> Result<T, UserError> {
        let (live, user) = (Arc::clone(&self.0), user.to_owned());
        // It goes on even if nobody waits for it, so the server never stays behind what
        // is stored.
        let changing = spawn_blocking(move || live.change(&user, change));
        match changing.await {
            Ok(result) => result,
            Err(e) => match e.try_into_panic() {
                Ok(panic) => resume_unwind(panic),
                // Only when the runtime ends before it starts.
                Err(_) => Err(UserError::Stopped),
            },
        }
    }
}

/// The database and the users of a running server.
pub(crate) struct Live<D: Dir = StdDir> {
    /// Locked during each change. Empty once the server stopped, which gives the
    /// database back.
    db: Mutex<Option<Arc<Db<D>>>>,
    logins: Arc<Logins>,
}

impl<D: Dir> Live<D> {
    pub(crate) fn new(db: Arc<Db<D>>, logins: Arc<Logins>) -> Self {
        Live {
            db: Mutex::new(Some(db)),
            logins,
        }
    }

    pub(crate) fn change<T>(
        &self,
        user: &str,
        change: impl FnOnce(&Db<D>, &str) -> Result<T, UserError>,
    ) -> Result<T, UserError> {
        self.change_and(user, change, |users, db| users.reload(db, user))
    }

    /// With another way to read the user again, for the tests.
    pub(crate) fn change_and<T>(
        &self,
        user: &str,
        change: impl FnOnce(&Db<D>, &str) -> Result<T, UserError>,
        reload: impl FnOnce(&Users, &Db<D>) -> Result<(), UserError>,
    ) -> Result<T, UserError> {
        let db = lock(&self.db);
        let db = db.as_deref().ok_or(UserError::Stopped)?;
        let users = &self.logins.users;
        let result = catch_unwind(AssertUnwindSafe(|| change(db, user)));
        // Also after an error, because part of the change can be stored.
        let reloaded = catch_unwind(AssertUnwindSafe(|| reload(users, db)));
        // The same as when it fails, or the access from before would stay.
        let reloaded = reloaded.unwrap_or_else(|_| {
            users.forget(user);
            Err(UserError::Unreadable)
        });
        let value = result.unwrap_or_else(|panic| resume_unwind(panic))?;
        reloaded.map(|()| value)
    }
}

/// Lets go of the database when the server ends, even if someone still has a
/// [`UserChanges`].
pub(crate) struct WhileRunning(UserChanges);

impl WhileRunning {
    pub(crate) fn new(db: Arc<Db>, logins: Arc<Logins>) -> Self {
        WhileRunning(UserChanges(Arc::new(Live::new(db, logins))))
    }

    pub(crate) fn changes(&self) -> UserChanges {
        self.0.clone()
    }
}

impl Drop for WhileRunning {
    fn drop(&mut self) {
        // Waits for the change being made.
        lock(&self.0.0.db).take();
    }
}

//! Users and their password hashes.
//!
//! They live in a namespace of the same database, with a name that the server refuses
//! in every request. That gives them the same durability and checks as the data.

use std::collections::{HashMap, HashSet};
use std::fmt;
use std::ops::Bound;
use std::sync::Mutex;

use argon2::password_hash::phc::PasswordHash;
use argon2::password_hash::{self, PasswordHasher, PasswordVerifier};
use argon2::{Algorithm, Argon2, Params, Version};
use noether_storage::{Db, Dir, MAX_SCAN, Namespace};
use tokio::sync::watch;
use zeroize::Zeroizing;

use crate::access::{Access, Action, Permissions, finish_removals};
use crate::protocol::{MAX_PASSWORD, Request};
use crate::work::lock;

/// First byte of the names of internal namespaces.
const INTERNAL: u8 = 0;
/// Key: name of the user. Value: see [`encode`].
const USERS: &[u8] = b"\0users";
/// Version of the format of each user.
const RECORD: u8 = 2;
/// The one from before the number of the change. It is only read.
const OLD_RECORD: u8 = 1;

const MEMORY_KIB: u32 = 19 << 10;
const ITERATIONS: u32 = 2;
const LANES: u32 = 1;

/// Namespaces of the server itself. No request can reach them, with or without login.
pub(crate) fn is_internal(namespace: &[u8]) -> bool {
    namespace.first() == Some(&INTERNAL)
}

/// Why users or their access could not be read or changed. It never has the name or the
/// password.
#[derive(Debug)]
#[non_exhaustive]
pub enum UserError {
    /// The name is empty, larger than [`crate::protocol::MAX_USER`], or has control
    /// characters.
    InvalidName,
    /// The password is empty or larger than [`MAX_PASSWORD`].
    InvalidPassword,
    /// There is already a user with this name.
    AlreadyExists,
    /// There is no user with this name.
    NoSuchUser,
    /// The server administrator cannot be removed.
    IsAdministrator,
    /// The creation of the server administrator was recorded and never finished, and
    /// there are other users. Only creating the administrator is possible.
    AdministratorMissing,
    /// There is no namespace with this name.
    NoSuchNamespace,
    /// The name of the namespace starts with a zero byte, like the internal ones.
    InternalNamespace,
    /// A stored user is damaged, or was written by another version.
    Unreadable,
    /// A stored change of access is damaged, missing, or was written by another version.
    UnreadableAccess,
    /// The system could not provide memory or random numbers for the hash.
    Hash(password_hash::Error),
    /// The server already stopped, so nothing was changed.
    Stopped,
    /// The storage failed.
    Storage(noether_storage::Error),
}

impl fmt::Display for UserError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            UserError::InvalidName => {
                f.write_str("the user name is empty, too long or has control characters")
            }
            UserError::InvalidPassword => {
                write!(f, "the password is empty or above {MAX_PASSWORD} bytes")
            }
            UserError::AlreadyExists => f.write_str("there is already a user with this name"),
            UserError::NoSuchUser => f.write_str("there is no user with this name"),
            UserError::IsAdministrator => f.write_str("the server administrator cannot be removed"),
            UserError::AdministratorMissing => f.write_str(
                "the creation of the server administrator was interrupted; finish it first, \
                 using create-user with the last administrator that list-changes shows",
            ),
            UserError::NoSuchNamespace => f.write_str("there is no namespace with this name"),
            UserError::InternalNamespace => {
                f.write_str("names that start with a zero byte are only for internal namespaces")
            }
            UserError::Unreadable => {
                f.write_str("a stored user is damaged or was written by another version")
            }
            UserError::UnreadableAccess => f.write_str(
                "a stored change of access is damaged, missing or was written by another version",
            ),
            UserError::Hash(e) => write!(f, "could not hash the password: {e}"),
            UserError::Stopped => f.write_str("the server already stopped"),
            UserError::Storage(e) => e.fmt(f),
        }
    }
}

impl std::error::Error for UserError {}

impl From<noether_storage::Error> for UserError {
    fn from(e: noether_storage::Error) -> Self {
        UserError::Storage(e)
    }
}

impl From<password_hash::Error> for UserError {
    fn from(e: password_hash::Error) -> Self {
        UserError::Hash(e)
    }
}

/// Whether a user can have this name. The same rules as in a login.
pub(crate) fn is_valid_name(user: &str) -> bool {
    let password = "x";
    Request::Login { user, password }.check().is_ok()
}

/// Creates a user, who can reach no namespace until [`crate::grant`]. The first one is
/// the server administrator, which gives no access to data either.
///
/// It returns only after the user is durable. The password itself is not stored. Two
/// threads must not change users or access at the same time.
pub fn create_user<D: Dir>(db: &Db<D>, user: &str, password: &str) -> Result<(), UserError> {
    if !is_valid_name(user) {
        return Err(UserError::InvalidName);
    }
    let hash = new_hash(password)?;
    store_new_user(db, Permissions::load(db)?, user, &hash)
}

/// The rest of [`create_user`], with the changes already read.
pub(crate) fn store_new_user<D: Dir>(
    db: &Db<D>,
    mut permissions: Permissions,
    user: &str,
    hash: &str,
) -> Result<(), UserError> {
    let names = user_names(db, &permissions)?;
    if names.iter().any(|name| name == user) {
        return Err(UserError::AlreadyExists);
    }
    permissions.number_passwords(db)?;
    // Before the user, so that a crash never leaves two users and no way to tell which
    // one was the first.
    match &names[..] {
        [] => permissions.set_administrator(db, user)?,
        // From before permissions, when there was only one user.
        [only] if !permissions.has_administrator() => permissions.set_administrator(db, only)?,
        // Its creation was interrupted, and then a version from before permissions, which
        // saw no user, created another one. This tells that not every user has a record.
        _ if permissions.administrator(&names) == Some(user) => {
            permissions.record(db, user, Action::MakeAdministrator)?;
        }
        _ => {}
    }
    // The old password of a removed user must not come back with the name. Reading the
    // changes already deleted it, unless the disk was full.
    if permissions.is_removed(user) {
        delete_user(db, user)?;
    }
    store_password(db, permissions, user, Action::CreateUser, hash)
}

/// Records the change, and then stores the password with its number. If only the first
/// one is done, the user cannot log in until another change of the password.
fn store_password<D: Dir>(
    db: &Db<D>,
    mut permissions: Permissions,
    user: &str,
    action: Action,
    hash: &str,
) -> Result<(), UserError> {
    let number = permissions.record(db, user, action)?;
    Ok(create_internal(db, USERS)?.put(user.as_bytes(), &encode(number, hash))?)
}

/// Replaces the password of a user. The access stays the same. The rest is as in
/// [`create_user`].
///
/// After an error of the storage, the user may be left without a password that works,
/// until this is done again. The old one never works again once the change is recorded.
pub fn set_password<D: Dir>(db: &Db<D>, user: &str, password: &str) -> Result<(), UserError> {
    let hash = new_hash(password)?;
    let mut permissions = Permissions::load(db)?;
    if !user_exists(db, user, &permissions)? {
        return Err(UserError::NoSuchUser);
    }
    permissions.number_passwords(db)?;
    store_password(db, permissions, user, Action::SetPassword, &hash)
}

/// Removes a user and every access that the user had. Another user with the same name
/// starts without any. The server administrator cannot be removed. The rest is as in
/// [`create_user`].
pub fn remove_user<D: Dir>(db: &Db<D>, user: &str) -> Result<(), UserError> {
    let mut permissions = Permissions::load(db)?;
    if !user_exists(db, user, &permissions)? {
        return Err(UserError::NoSuchUser);
    }
    if permissions.administrator(&user_names(db, &permissions)?) == Some(user) {
        return Err(UserError::IsAdministrator);
    }
    // From here on, the user can do nothing. After a crash, the next opening deletes it.
    permissions.record(db, user, Action::RemoveUser)?;
    delete_user(db, user)
}

pub(crate) fn delete_user<D: Dir>(db: &Db<D>, user: &str) -> Result<(), UserError> {
    if is_stored(db, user)?
        && let Some(users) = db.namespace(USERS)?
    {
        users.delete(user.as_bytes())?;
    }
    Ok(())
}

/// Also if the user was removed and a crash left it here.
pub(crate) fn is_stored<D: Dir>(db: &Db<D>, user: &str) -> Result<bool, UserError> {
    match db.namespace(USERS)? {
        Some(users) if is_valid_name(user) => Ok(users.get(user.as_bytes())?.is_some()),
        _ => Ok(false),
    }
}

pub(crate) fn new_hash(password: &str) -> Result<String, UserError> {
    // The same rules as in a login, or the user could never log in.
    let user = "x";
    if (Request::Login { user, password }).check().is_err() {
        return Err(UserError::InvalidPassword);
    }
    Ok(argon2().hash_password(password.as_bytes())?.to_string())
}

/// [`RECORD`], the number of the change that made the password (8 bytes, little-endian),
/// and the hash as a PHC string. So a password that is not from the last change is
/// noticed.
pub(crate) fn encode(number: u64, hash: &str) -> Vec<u8> {
    [&[RECORD], &number.to_le_bytes()[..], hash.as_bytes()].concat()
}

/// The number of the change, which [`OLD_RECORD`] does not have, and the hash.
fn decode(record: &[u8]) -> Option<(Option<u64>, &str)> {
    let (version, rest) = record.split_first()?;
    let (number, hash) = match *version {
        OLD_RECORD => (None, rest),
        RECORD => {
            let (number, hash) = rest.split_first_chunk()?;
            (Some(u64::from_le_bytes(*number)), hash)
        }
        _ => return None,
    };
    Some((number, str::from_utf8(hash).ok()?))
}

/// Whether any stored password has the number of its change.
pub(crate) fn has_numbers<D: Dir>(db: &Db<D>) -> Result<bool, UserError> {
    let mut found = false;
    for_each(db, USERS, |_, record| {
        found |= record.first() == Some(&RECORD);
        Ok(())
    })?;
    Ok(found)
}

/// Users whose stored password is not the one of their last change. They cannot log in.
/// A record that cannot be read is not here: the server does not start with it.
pub(crate) fn left_out<D: Dir>(
    db: &Db<D>,
    permissions: &Permissions,
) -> Result<HashSet<Vec<u8>>, UserError> {
    let mut left_out = HashSet::new();
    for_each(db, USERS, |name, record| {
        if let (Ok(user), Some((number, _))) = (str::from_utf8(name), decode(record))
            && !permissions.is_current(user, number)
        {
            left_out.insert(name.to_vec());
        }
        Ok(())
    })?;
    Ok(left_out)
}

pub(crate) fn user_exists<D: Dir>(
    db: &Db<D>,
    user: &str,
    permissions: &Permissions,
) -> Result<bool, UserError> {
    Ok(!permissions.is_removed(user) && is_stored(db, user)?)
}

/// In order.
pub(crate) fn user_names<D: Dir>(
    db: &Db<D>,
    permissions: &Permissions,
) -> Result<Vec<String>, UserError> {
    let mut names = Vec::new();
    for_each(db, USERS, |name, _| {
        names.push(String::from_utf8(name.to_vec()).map_err(|_| UserError::Unreadable)?);
        Ok(())
    })?;
    names.retain(|name| !permissions.is_removed(name));
    Ok(names)
}

/// The name of every namespace for data, in byte order. The internal ones are left out.
pub fn list_namespaces<D: Dir>(db: &Db<D>) -> Result<Vec<Vec<u8>>, UserError> {
    finish_removals(db)?;
    let mut all = Vec::new();
    let mut from = Bound::Unbounded;
    loop {
        let start = from.as_ref().map(|name: &Vec<u8>| &name[..]);
        let part = db.list_namespaces(start, MAX_SCAN)?;
        let last = part.names.last().cloned();
        all.extend(part.names.into_iter().filter(|name| !is_internal(name)));
        match last {
            Some(last) if part.more => from = Bound::Excluded(last),
            _ => return Ok(all),
        }
    }
}

/// Finds an internal namespace, or creates it.
pub(crate) fn create_internal<'a, D: Dir>(
    db: &'a Db<D>,
    name: &[u8],
) -> Result<Namespace<'a, D>, UserError> {
    Ok(match db.namespace(name)? {
        Some(namespace) => namespace,
        None => db.create_namespace(name)?,
    })
}

/// Reads every key and value of an internal namespace, in order. It may not exist yet.
pub(crate) fn for_each<D: Dir>(
    db: &Db<D>,
    name: &[u8],
    mut each: impl FnMut(&[u8], &[u8]) -> Result<(), UserError>,
) -> Result<(), UserError> {
    let Some(namespace) = db.namespace(name)? else {
        return Ok(());
    };
    let mut from = Bound::Unbounded;
    loop {
        let start = from.as_ref().map(|key: &Vec<u8>| &key[..]);
        let scan = namespace.range_scan(start, Bound::Unbounded, MAX_SCAN, usize::MAX)?;
        for (key, value) in &scan.items {
            each(key, value)?;
        }
        match scan.items.into_iter().next_back() {
            Some((last, _)) if scan.more => from = Bound::Excluded(last),
            _ => return Ok(()),
        }
    }
}

fn argon2() -> Argon2<'static> {
    let params = Params::new(MEMORY_KIB, ITERATIONS, LANES, None);
    let params = params.expect("the parameters are valid");
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
}

/// Every user and what each one can do, read when the server starts and after each change
/// made by it. No other program can change them, because only one can have the database
/// open.
pub(crate) struct Users {
    users: Mutex<HashMap<String, User>>,
    /// Checked for users that do not exist, so that they take the same work.
    nobody: PasswordHash,
}

/// Replaced by another one when the password changes.
struct User {
    hash: PasswordHash,
    sessions: SessionOwner,
}

/// What the sessions of a user can do. Dropping it ends all of them.
pub(crate) struct SessionOwner(watch::Sender<Option<Access>>);

impl SessionOwner {
    pub(crate) fn new(access: Access) -> Self {
        SessionOwner(watch::Sender::new(Some(access)))
    }

    pub(crate) fn session(&self) -> Session {
        Session(self.0.subscribe())
    }

    /// Once it returns, no session can use the access from before.
    fn replace(&self, access: Access) {
        self.0.send_replace(Some(access));
    }
}

impl Drop for SessionOwner {
    fn drop(&mut self) {
        self.0.send_replace(None);
    }
}

/// A login that was accepted, for as long as the user stays and keeps the password.
#[derive(Clone)]
pub(crate) struct Session(watch::Receiver<Option<Access>>);

impl Session {
    /// Uses what the user can do now. A change waits for it. `None` if the session ended.
    pub(crate) fn with_access<T>(&self, run: impl FnOnce(&Access) -> T) -> Option<T> {
        self.0.borrow().as_ref().map(run)
    }

    pub(crate) async fn ended(&mut self) {
        // It fails only if the owner is gone, which is the same.
        let _ = self.0.wait_for(Option::is_none).await;
    }
}

/// For tests that expect a login to be refused.
impl fmt::Debug for Session {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str("Session")
    }
}

impl Users {
    pub(crate) fn load<D: Dir>(db: &Db<D>) -> Result<Self, UserError> {
        let random = Zeroizing::new(password_hash::generate_salt());
        let nobody = argon2().hash_password(&*random)?;
        let mut permissions = Permissions::load(db)?;
        let mut users = HashMap::new();
        for_each(db, USERS, |name, record| {
            let read = read(name, record, &nobody).ok_or(UserError::Unreadable)?;
            let (name, number, hash) = read;
            // Only this user is out. The others do not depend on it.
            if permissions.is_removed(&name) || !permissions.is_current(&name, number) {
                return Ok(());
            }
            let sessions = SessionOwner::new(permissions.take(&name));
            users.insert(name, User { hash, sessions });
            Ok(())
        })?;
        let users = Mutex::new(users);
        Ok(Users { users, nobody })
    }

    /// Reads one user again, after a change. The sessions stay only if the user and the
    /// password are still the same. If this fails, nobody knows what the user can do, so
    /// the user is out.
    pub(crate) fn reload<D: Dir>(&self, db: &Db<D>, name: &str) -> Result<(), UserError> {
        let stored = self.read_one(db, name);
        let mut users = lock(&self.users);
        match stored {
            Ok(Some((hash, access))) => match users.get(name) {
                Some(user) if user.hash == hash => user.sessions.replace(access),
                _ => {
                    let sessions = SessionOwner::new(access);
                    users.insert(name.into(), User { hash, sessions });
                }
            },
            Ok(None) => drop(users.remove(name)),
            Err(e) => {
                users.remove(name);
                return Err(e);
            }
        }
        Ok(())
    }

    fn read_one<D: Dir>(
        &self,
        db: &Db<D>,
        name: &str,
    ) -> Result<Option<(PasswordHash, Access)>, UserError> {
        let mut permissions = Permissions::load(db)?;
        if !user_exists(db, name, &permissions)? {
            return Ok(None);
        }
        let users = db.namespace(USERS)?.ok_or(UserError::Unreadable)?;
        let record = users.get(name.as_bytes())?.ok_or(UserError::Unreadable)?;
        let read = read(name.as_bytes(), &record, &self.nobody);
        let (_, number, hash) = read.ok_or(UserError::Unreadable)?;
        if !permissions.is_current(name, number) {
            return Ok(None);
        }
        Ok(Some((hash, permissions.take(name))))
    }

    /// Without any user.
    #[cfg(test)]
    pub(crate) fn none() -> Self {
        let nobody = argon2().hash_password(b"x").unwrap();
        let users = Mutex::default();
        Users { users, nobody }
    }

    /// Changes what a user can do.
    #[cfg(test)]
    pub(crate) fn with_access(self, user: &str, access: Access) -> Self {
        self.set_access(user, access);
        self
    }

    /// The same, with the connections already open.
    #[cfg(test)]
    pub(crate) fn set_access(&self, user: &str, access: Access) {
        lock(&self.users)[user].sessions.replace(access);
    }

    /// Ends the connections already open, as a new password does. This one stays the same.
    #[cfg(test)]
    pub(crate) fn end_sessions(&self, user: &str) {
        let mut users = lock(&self.users);
        let user = users.get_mut(user).unwrap();
        let access = user.sessions.session().with_access(Access::clone);
        user.sessions = SessionOwner::new(access.unwrap());
    }

    /// Closes the connections of a user, who cannot log in until read again.
    pub(crate) fn forget(&self, user: &str) {
        lock(&self.users).remove(user);
    }

    /// One user, who can reach everything.
    #[cfg(test)]
    pub(crate) fn one(user: &str, password: &str) -> Self {
        let users = Users::none();
        let hash = argon2().hash_password(password.as_bytes()).unwrap();
        let sessions = SessionOwner::new(Access::Everything);
        lock(&users.users).insert(user.into(), User { hash, sessions });
        users
    }

    pub(crate) fn is_empty(&self) -> bool {
        lock(&self.users).is_empty()
    }

    /// Checks a password. It takes tens of milliseconds and 19 MiB, also when the user
    /// does not exist.
    pub(crate) fn log_in(&self, user: &str, password: &str) -> Option<Session> {
        // Nothing waits for the verification.
        let (hash, session) = match lock(&self.users).get(user) {
            Some(user) => (user.hash.clone(), Some(user.sessions.session())),
            None => (self.nobody.clone(), None),
        };
        let matches = argon2().verify_password(password.as_bytes(), &hash);
        // The user can be gone, or have another password, since it began.
        let is_open = |session: &Session| session.with_access(|_| ()).is_some();
        session.filter(|session| matches.is_ok() && is_open(session))
    }

    /// The same, and returns what the user can do.
    #[cfg(test)]
    pub(crate) fn verify(&self, user: &str, password: &str) -> Option<Access> {
        self.log_in(user, password)?.with_access(Access::clone)
    }
}

/// Name, number of the change, and hash.
fn read(
    name: &[u8],
    record: &[u8],
    expected: &PasswordHash,
) -> Option<(String, Option<u64>, PasswordHash)> {
    let (number, hash) = decode(record)?;
    let hash = PasswordHash::new(hash).ok()?;
    let size = |hash: &PasswordHash| hash.hash.as_ref().map(|hash| hash.as_ref().len());
    // Other parameters would take a different time than a user that does not exist.
    let same_work = hash.algorithm == expected.algorithm
        && hash.version == expected.version
        && hash.params == expected.params
        && hash.salt.is_some()
        && size(&hash) == size(expected);
    let name = String::from_utf8(name.to_vec()).ok()?;
    same_work.then_some((name, number, hash))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_records_with_the_expected_work_are_read() {
        let nobody = argon2().hash_password(b"x").unwrap();
        let hash = nobody.to_string();
        assert!(hash.starts_with("$argon2id$v=19$m=19456,t=2,p=1$"));
        let read = |hash: &str| {
            let old = [&[OLD_RECORD], hash.as_bytes()].concat();
            let old = read(b"ana", &old, &nobody).map(|read| read.1);
            let new = read(b"ana", &encode(7, hash), &nobody).map(|read| read.1);
            assert_eq!((old, new), (old.map(|_| None), old.map(|_| Some(7))));
            new
        };
        assert!(read(&hash).is_some());
        // Every byte of the number is there, and nothing shorter is read.
        let number = u64::from_le_bytes([1, 2, 3, 4, 5, 6, 7, 8]);
        let record = encode(number, "h");
        assert_eq!(record, b"\x02\x01\x02\x03\x04\x05\x06\x07\x08h");
        assert_eq!(decode(&record), Some((Some(number), "h")));
        assert_eq!(decode(&record[..8]), None);
        for version in [0, 3, 255] {
            assert_eq!(decode(&[&[version], &record[1..]].concat()), None);
        }
        for (from, to) in [("t=2", "t=1"), ("m=19456", "m=8"), ("argon2id", "argon2i")] {
            assert!(read(&hash.replace(from, to)).is_none(), "{to}");
        }
        assert!(read("").is_none());
        assert!(super::read(b"ana", hash.as_bytes(), &nobody).is_none());
    }

    #[test]
    fn each_hash_has_its_own_salt() {
        let hash = || argon2().hash_password(b"x").unwrap().to_string();
        assert_ne!(hash(), hash());
    }
}

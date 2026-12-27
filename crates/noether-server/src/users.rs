//! Users and their password hashes.
//!
//! They live in a namespace of the same database, with a name that the server refuses
//! in every request. That gives them the same durability and checks as the data.

use std::collections::HashMap;
use std::fmt;
use std::ops::Bound;

use argon2::password_hash::phc::PasswordHash;
use argon2::password_hash::{self, PasswordHasher, PasswordVerifier};
use argon2::{Algorithm, Argon2, Params, Version};
use noether_storage::{Db, MAX_SCAN};
use zeroize::Zeroizing;

use crate::protocol::{MAX_PASSWORD, Request};

/// First byte of the names of internal namespaces.
const INTERNAL: u8 = 0;
/// Key: name of the user. Value: [`RECORD`], and then the hash as a PHC string.
const USERS: &[u8] = b"\0users";
/// Version of the format of each user.
const RECORD: u8 = 1;

const MEMORY_KIB: u32 = 19 << 10;
const ITERATIONS: u32 = 2;
const LANES: u32 = 1;

/// Namespaces of the server itself. No request can reach them, with or without login.
pub(crate) fn is_internal(namespace: &[u8]) -> bool {
    namespace.first() == Some(&INTERNAL)
}

/// Why a user could not be created or read. It never has the name or the password.
#[derive(Debug)]
#[non_exhaustive]
pub enum UserError {
    /// The name is empty, larger than [`crate::protocol::MAX_USER`], or has control
    /// characters.
    InvalidName,
    /// The password is empty or larger than [`MAX_PASSWORD`].
    InvalidPassword,
    /// There is already a user, so this would not be the first.
    AlreadyExists,
    /// A stored user is damaged, or was written by another version.
    Unreadable,
    /// The system could not provide memory or random numbers for the hash.
    Hash(password_hash::Error),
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
            UserError::AlreadyExists => f.write_str("there is already a user"),
            UserError::Unreadable => {
                f.write_str("a stored user is damaged or was written by another version")
            }
            UserError::Hash(e) => write!(f, "could not hash the password: {e}"),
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

/// Creates the first user. Fails if there is already one.
///
/// It returns only after the user is durable. The password itself is not stored.
pub fn create_first_user(db: &Db, user: &str, password: &str) -> Result<(), UserError> {
    // The same rules as in a login, or the user could never log in.
    let valid = |user, password| Request::Login { user, password }.check().is_ok();
    if !valid(user, "x") {
        return Err(UserError::InvalidName);
    }
    if !valid("x", password) {
        return Err(UserError::InvalidPassword);
    }
    let users = match db.namespace(USERS)? {
        Some(users) => users,
        None => db.create_namespace(USERS)?,
    };
    let any = users.range_scan(Bound::Unbounded, Bound::Unbounded, 1, usize::MAX)?;
    if !any.items.is_empty() {
        return Err(UserError::AlreadyExists);
    }
    let hash = argon2().hash_password(password.as_bytes())?.to_string();
    let record = [&[RECORD], hash.as_bytes()].concat();
    Ok(users.put(user.as_bytes(), &record)?)
}

fn argon2() -> Argon2<'static> {
    let params = Params::new(MEMORY_KIB, ITERATIONS, LANES, None);
    let params = params.expect("the parameters are valid");
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
}

/// Every user, read when the server starts. They cannot change while it runs, because
/// only one program can have the database open.
pub(crate) struct Users {
    hashes: HashMap<String, PasswordHash>,
    /// Checked for users that do not exist, so that they take the same work.
    nobody: PasswordHash,
}

impl Users {
    pub(crate) fn load(db: &Db) -> Result<Self, UserError> {
        let random = Zeroizing::new(password_hash::generate_salt());
        let nobody = argon2().hash_password(&*random)?;
        let mut hashes = HashMap::new();
        let Some(users) = db.namespace(USERS)? else {
            return Ok(Users { hashes, nobody });
        };
        let mut from = Bound::Unbounded;
        loop {
            let start = from.as_ref().map(|name: &Vec<u8>| &name[..]);
            let scan = users.range_scan(start, Bound::Unbounded, MAX_SCAN, usize::MAX)?;
            for (name, record) in &scan.items {
                let (name, hash) = read(name, record, &nobody).ok_or(UserError::Unreadable)?;
                hashes.insert(name, hash);
            }
            match scan.items.into_iter().next_back() {
                Some((last, _)) if scan.more => from = Bound::Excluded(last),
                _ => return Ok(Users { hashes, nobody }),
            }
        }
    }

    /// Without any user.
    #[cfg(test)]
    pub(crate) fn none() -> Self {
        let nobody = argon2().hash_password(b"x").unwrap();
        let hashes = HashMap::new();
        Users { hashes, nobody }
    }

    #[cfg(test)]
    pub(crate) fn one(user: &str, password: &str) -> Self {
        let mut users = Users::none();
        let hash = argon2().hash_password(password.as_bytes()).unwrap();
        users.hashes.insert(user.into(), hash);
        users
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.hashes.is_empty()
    }

    /// Checks a password. It takes tens of milliseconds and 19 MiB, also when the user
    /// does not exist.
    pub(crate) fn verify(&self, user: &str, password: &str) -> bool {
        let found = self.hashes.get(user);
        let hash = found.unwrap_or(&self.nobody);
        let matches = argon2().verify_password(password.as_bytes(), hash);
        matches.is_ok() && found.is_some()
    }
}

fn read(name: &[u8], record: &[u8], expected: &PasswordHash) -> Option<(String, PasswordHash)> {
    let hash = str::from_utf8(record.strip_prefix(&[RECORD])?).ok()?;
    let hash = PasswordHash::new(hash).ok()?;
    let size = |hash: &PasswordHash| hash.hash.as_ref().map(|hash| hash.as_ref().len());
    // Other parameters would take a different time than a user that does not exist.
    let same_work = hash.algorithm == expected.algorithm
        && hash.version == expected.version
        && hash.params == expected.params
        && hash.salt.is_some()
        && size(&hash) == size(expected);
    let name = String::from_utf8(name.to_vec()).ok()?;
    same_work.then_some((name, hash))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn only_records_with_the_expected_work_are_read() {
        let nobody = argon2().hash_password(b"x").unwrap();
        let hash = nobody.to_string();
        assert!(hash.starts_with("$argon2id$v=19$m=19456,t=2,p=1$"));
        let read = |hash: &str| read(b"ana", &[&[RECORD], hash.as_bytes()].concat(), &nobody);
        assert!(read(&hash).is_some());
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

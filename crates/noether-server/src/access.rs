//! Who can read and write each namespace.
//!
//! Only the changes are stored, and never the result of them: what each user can do
//! comes from reading every change in order. So a change and its record are the same
//! write, and a crash cannot leave one without the other.
//!
//! Each change has its own number, and how many there are is stored apart, after each
//! one. So a change that was lost, copied or moved is noticed, even the last one.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::fmt;
use std::sync::Arc;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use noether_storage::{Db, Dir, Error, MAX_NAME};

use crate::users::{
    UserError, create_internal, delete_user, for_each, has_numbers, is_internal, is_stored,
    is_valid_name, left_out, user_exists, user_names,
};

/// Key: number of the change, from zero, in big-endian order. Value: see
/// [`Change::encode`].
pub(crate) const CHANGES: &[u8] = b"\0access";
/// Has [`COUNT_KEY`], with how many changes there are (8 bytes, little-endian). It
/// starts at zero, before the first change, and is updated after each one. It can also
/// have [`NUMBERED_KEY`].
pub(crate) const COUNT: &[u8] = b"\0access-count";
pub(crate) const COUNT_KEY: &[u8] = b"changes";
/// Number of the first change (8 bytes, little-endian) from which every new password is
/// stored with the number of its change. It is written once, before that change, and
/// never again. So it is also known which passwords without a number are too old.
pub(crate) const NUMBERED_KEY: &[u8] = b"numbered-passwords";
/// Version of the format of each change.
const RECORD: u8 = 1;

const GRANT: u8 = 1;
const REVOKE: u8 = 2;
const MAKE_ADMINISTRATOR: u8 = 3;
const CREATE_USER: u8 = 4;
const SET_PASSWORD: u8 = 5;
const REMOVE_USER: u8 = 6;
const REMOVE_NAMESPACE: u8 = 7;
const NAMESPACE_REMOVED: u8 = 8;

const READ: u8 = 1;
const WRITE: u8 = 2;

/// What a user can do in a namespace. Nothing, by default.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Rights {
    /// Read values and ranges.
    pub read: bool,
    /// Insert, replace and remove values.
    pub write: bool,
}

impl Rights {
    /// Neither reading nor writing.
    pub fn is_empty(self) -> bool {
        !self.read && !self.write
    }

    fn bits(self) -> u8 {
        u8::from(self.read) * READ + u8::from(self.write) * WRITE
    }

    fn from_bits(bits: u8) -> Option<Self> {
        (bits & !(READ | WRITE) == 0).then_some(Rights {
            read: bits & READ != 0,
            write: bits & WRITE != 0,
        })
    }

    fn with(self, other: Rights) -> Self {
        Rights {
            read: self.read || other.read,
            write: self.write || other.write,
        }
    }

    fn without(self, other: Rights) -> Self {
        Rights {
            read: self.read && !other.read,
            write: self.write && !other.write,
        }
    }
}

/// Namespaces and rights of one user.
type Grants = BTreeMap<Vec<u8>, Rights>;

/// What a connection can reach.
#[derive(Clone)]
pub(crate) enum Access {
    /// There is no login.
    Everything,
    /// Only these. Every other namespace is refused, whether it exists or not.
    Only(Arc<Grants>),
}

impl Access {
    /// Whether every one of these rights was granted in this namespace.
    pub(crate) fn allows(&self, namespace: &[u8], needed: Rights) -> bool {
        // Nobody can reach these, not even without login.
        if is_internal(namespace) {
            return false;
        }
        match self {
            Access::Everything => true,
            Access::Only(grants) => {
                let granted = grants.get(namespace).copied().unwrap_or_default();
                !needed.is_empty() && needed.without(granted).is_empty()
            }
        }
    }
}

/// Without the names of the namespaces.
impl fmt::Debug for Access {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(match self {
            Access::Everything => "Everything",
            Access::Only(_) => "Only",
        })
    }
}

/// What changed in a user or in the access of one.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub enum Action {
    /// These rights in this namespace were given.
    Grant(Vec<u8>, Rights),
    /// These rights in this namespace were taken away.
    Revoke(Vec<u8>, Rights),
    /// The user became the server administrator. This does not let them read or write
    /// any data.
    MakeAdministrator,
    /// The user was created. This and the next two are recorded before they are done, so
    /// after a crash or an error, the last one may not have happened.
    CreateUser,
    /// The password of the user was replaced.
    SetPassword,
    /// The user was removed, with every access. If this is recorded, it happened.
    RemoveUser,
    /// This namespace is being removed, and every access to it was taken away. If this
    /// is recorded, the next opening finishes it.
    RemoveNamespace(Vec<u8>),
    /// The removal of this namespace ended. From here on, one with this name is new.
    NamespaceRemoved(Vec<u8>),
}

/// Shows only the size of the names, so that they do not end up in a log.
impl fmt::Debug for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let (kind, name) = match self {
            Action::Grant(name, rights) => {
                return write!(f, "Grant({}-byte name, {rights:?})", name.len());
            }
            Action::Revoke(name, rights) => {
                return write!(f, "Revoke({}-byte name, {rights:?})", name.len());
            }
            Action::MakeAdministrator => return f.write_str("MakeAdministrator"),
            Action::CreateUser => return f.write_str("CreateUser"),
            Action::SetPassword => return f.write_str("SetPassword"),
            Action::RemoveUser => return f.write_str("RemoveUser"),
            Action::RemoveNamespace(name) => ("RemoveNamespace", name),
            Action::NamespaceRemoved(name) => ("NamespaceRemoved", name),
        };
        write!(f, "{kind}({}-byte name)", name.len())
    }
}

/// The record of one change.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct Change {
    /// When it was made, in whole seconds, by the clock of the system.
    pub when: SystemTime,
    /// User who made it, or `None` for whoever ran a command on this computer.
    pub by: Option<String>,
    /// User who changed, or whose access did. Empty when a whole namespace is removed.
    pub user: String,
    /// What changed.
    pub action: Action,
}

/// Without the names of the users.
impl fmt::Debug for Change {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Change")
            .field("when", &self.when)
            .field("action", &self.action)
            .finish_non_exhaustive()
    }
}

impl Change {
    /// By whoever is running this program, now.
    fn local(user: &str, action: Action) -> Self {
        // A clock before 1970 is as wrong as 1970 itself.
        let since = SystemTime::now().duration_since(UNIX_EPOCH);
        Change {
            when: UNIX_EPOCH + Duration::from_secs(since.unwrap_or_default().as_secs()),
            by: None,
            user: user.into(),
            action,
        }
    }

    /// Version, action, rights, number of the change and seconds since 1970 (8 bytes
    /// each, little-endian), who made it and whose access changed (each after its length
    /// in one byte), and the namespace. Whoever ran a command on this computer is an
    /// empty name.
    fn encode(&self, number: u64) -> Vec<u8> {
        let none = Rights::default();
        let (action, rights, namespace) = match &self.action {
            Action::Grant(namespace, rights) => (GRANT, *rights, &namespace[..]),
            Action::Revoke(namespace, rights) => (REVOKE, *rights, &namespace[..]),
            Action::MakeAdministrator => (MAKE_ADMINISTRATOR, none, &[][..]),
            Action::CreateUser => (CREATE_USER, none, &[][..]),
            Action::SetPassword => (SET_PASSWORD, none, &[][..]),
            Action::RemoveUser => (REMOVE_USER, none, &[][..]),
            Action::RemoveNamespace(namespace) => (REMOVE_NAMESPACE, none, &namespace[..]),
            Action::NamespaceRemoved(namespace) => (NAMESPACE_REMOVED, none, &namespace[..]),
        };
        let since = self.when.duration_since(UNIX_EPOCH).unwrap_or_default();
        let mut record = vec![RECORD, action, rights.bits()];
        record.extend(number.to_le_bytes());
        record.extend(since.as_secs().to_le_bytes());
        for name in [self.by.as_deref().unwrap_or_default(), &self.user] {
            // The names were checked, and are much shorter than this.
            record.push(name.len() as u8);
            record.extend(name.as_bytes());
        }
        record.extend(namespace);
        record
    }

    /// Accepts only what [`Change::encode`] writes for this number.
    fn decode(number: u64, record: &[u8]) -> Option<Self> {
        let ([version, action, rights], rest) = record.split_first_chunk()?;
        let (own_number, rest) = rest.split_first_chunk()?;
        let (seconds, rest) = rest.split_first_chunk()?;
        let (by, rest) = split_name(rest)?;
        let (user, namespace) = split_name(rest)?;
        let rights = Rights::from_bits(*rights)?;
        let is_name = (1..=MAX_NAME).contains(&namespace.len()) && !is_internal(namespace);
        let has_target = !rights.is_empty() && is_name;
        let only_name = rights.is_empty() && is_name && user.is_empty();
        let action = match *action {
            GRANT if has_target => Action::Grant(namespace.into(), rights),
            REVOKE if has_target => Action::Revoke(namespace.into(), rights),
            REMOVE_NAMESPACE if only_name => Action::RemoveNamespace(namespace.into()),
            NAMESPACE_REMOVED if only_name => Action::NamespaceRemoved(namespace.into()),
            // The others have neither.
            _ if !rights.is_empty() || !namespace.is_empty() => return None,
            MAKE_ADMINISTRATOR => Action::MakeAdministrator,
            CREATE_USER => Action::CreateUser,
            SET_PASSWORD => Action::SetPassword,
            REMOVE_USER => Action::RemoveUser,
            _ => return None,
        };
        if *version != RECORD || u64::from_le_bytes(*own_number) != number {
            return None;
        }
        if !only_name && !is_valid_name(user) {
            return None;
        }
        let seconds = Duration::from_secs(u64::from_le_bytes(*seconds));
        Some(Change {
            when: UNIX_EPOCH.checked_add(seconds)?,
            by: match by {
                "" => None,
                by if is_valid_name(by) => Some(by.into()),
                _ => return None,
            },
            user: user.into(),
            action,
        })
    }
}

fn split_name(bytes: &[u8]) -> Option<(&str, &[u8])> {
    let (len, rest) = bytes.split_first()?;
    let (name, rest) = rest.split_at_checked((*len).into())?;
    Some((str::from_utf8(name).ok()?, rest))
}

/// What the changes tell about whether a user exists.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Stored {
    /// The last change created it. A crash can come before the user is stored, and then
    /// it is created again.
    Maybe,
    /// A command found it, and made another change.
    Yes,
    /// It was removed. A crash can leave it stored, but it is as if it was not there.
    No,
}

/// The result of every change so far.
#[derive(Default)]
pub(crate) struct Permissions {
    grants: HashMap<String, Grants>,
    administrator: Option<String>,
    /// The users in the changes. Older versions did not record their creation.
    users: HashMap<String, Stored>,
    /// Whether the creation of every user was recorded.
    knows_all: bool,
    /// Namespaces whose removal was recorded and did not end. One can still be stored.
    removing: BTreeSet<Vec<u8>>,
    /// Whether the administrator was recorded again, because there were already other
    /// users, without a record.
    has_others: bool,
    /// Number of the change that made the password of each user.
    passwords: HashMap<String, u64>,
    /// See [`NUMBERED_KEY`]. `None` if no password has a number yet.
    numbered: Option<u64>,
    /// Number of the next change, which is also how many there are.
    next: u64,
    /// The stored count. `None` before the first change.
    counted: Option<u64>,
}

impl Permissions {
    pub(crate) fn load<D: Dir>(db: &Db<D>) -> Result<Self, UserError> {
        let mut permissions = Permissions::default();
        permissions.counted = read_changes(db, |change| permissions.apply(change))?;
        permissions.numbered = read_number(db, NUMBERED_KEY)?;
        let is_possible = match permissions.numbered {
            // It can be the next change, if a crash came right after it was written.
            Some(numbered) => numbered <= permissions.next,
            // Losing it would accept old passwords again.
            None => !has_numbers(db)?,
        };
        if !is_possible {
            return Err(UserError::UnreadableAccess);
        }
        // Nothing was written until here, where every change was accepted.
        for (user, stored) in &permissions.users {
            if *stored == Stored::Yes && !is_stored(db, user)? {
                return Err(UserError::UnreadableAccess);
            }
        }
        if permissions.counted.is_some() {
            let repaired = permissions.count(db);
            match repaired.and_then(|()| permissions.finish_removals(db)) {
                // The access can still be read, and a removed user stays out. The next
                // change tries again, and is refused if this does not work.
                Err(UserError::Storage(Error::DiskFull)) => {}
                result => result?,
            }
        }
        Ok(permissions)
    }

    /// Stores how many changes there are, if that is not what is stored.
    fn count<D: Dir>(&mut self, db: &Db<D>) -> Result<(), UserError> {
        if self.counted != Some(self.next) {
            create_internal(db, COUNT)?.put(COUNT_KEY, &self.next.to_le_bytes())?;
            self.counted = Some(self.next);
        }
        Ok(())
    }

    /// Deletes the users and namespaces that a crash left after their removal was
    /// recorded.
    fn finish_removals<D: Dir>(&mut self, db: &Db<D>) -> Result<(), UserError> {
        for (user, stored) in &self.users {
            if *stored == Stored::No {
                delete_user(db, user)?;
            }
        }
        while let Some(namespace) = self.removing.first().cloned() {
            db.remove_namespace(&namespace)?;
            // Without this, the next opening would remove a new one with this name.
            self.record(db, "", Action::NamespaceRemoved(namespace))?;
        }
        Ok(())
    }

    /// Whether a command could have made this change now. The commands look at the
    /// stored users first, and what they found is known here only in part.
    fn is_possible(&self, change: &Change) -> bool {
        let user = &change.user;
        let stored = self.users.get(user).copied();
        let is_administrator = self.administrator.as_ref() == Some(user);
        let mut found = self
            .users
            .iter()
            .filter(|(_, stored)| **stored == Stored::Yes);
        let can_exist = match stored {
            Some(stored) => stored != Stored::No,
            None => !self.knows_all,
        };
        match &change.action {
            Action::RemoveNamespace(namespace) => !self.removing.contains(namespace),
            Action::NamespaceRemoved(namespace) => self.removing.contains(namespace),
            Action::Grant(namespace, _) | Action::Revoke(namespace, _) => {
                can_exist && !self.removing.contains(namespace)
            }
            Action::SetPassword => can_exist,
            Action::RemoveUser => can_exist && self.administrator.is_some() && !is_administrator,
            // When there is no user yet. Or when there is only this one, from before
            // there was a record of who it is. Or again, if it was never found and there
            // are others.
            Action::MakeAdministrator => match self.administrator {
                _ if is_administrator => stored != Some(Stored::Yes),
                None => found.all(|(name, _)| name == user),
                Some(_) => found.next().is_none(),
            },
            // The administrator is always the first one, unless it was recorded again.
            Action::CreateUser if is_administrator => {
                stored != Some(Stored::Yes) && (self.has_others || found.next().is_none())
            }
            Action::CreateUser => self.administrator.is_some() && stored != Some(Stored::Yes),
        }
    }

    /// Fails if no command makes such a change after the ones before it.
    fn apply(&mut self, change: Change) -> Result<(), UserError> {
        if !self.is_possible(&change) {
            return Err(UserError::UnreadableAccess);
        }
        match change.action {
            Action::CreateUser | Action::SetPassword => {
                self.passwords.insert(change.user.clone(), self.next);
            }
            Action::RemoveUser => drop(self.passwords.remove(&change.user)),
            _ => {}
        }
        self.next += 1;
        // Any other user is only created or removed after the administrator is found.
        if let Action::CreateUser | Action::RemoveUser = change.action
            && let Some(administrator) = &self.administrator
        {
            match *administrator == change.user {
                true => self.knows_all = !self.has_others,
                false => {
                    self.users.insert(administrator.clone(), Stored::Yes);
                }
            }
        }
        let stored = match change.action {
            Action::CreateUser => Some(Stored::Maybe),
            Action::RemoveUser => Some(Stored::No),
            Action::Grant(..) | Action::Revoke(..) | Action::SetPassword => Some(Stored::Yes),
            _ => None,
        };
        if let Some(stored) = stored {
            self.users.insert(change.user.clone(), stored);
        }
        let before = |namespace: &[u8]| self.granted(&change.user, namespace);
        let (namespace, after) = match change.action {
            Action::Grant(namespace, rights) => {
                let after = before(&namespace).with(rights);
                (namespace, after)
            }
            Action::Revoke(namespace, rights) => {
                let after = before(&namespace).without(rights);
                (namespace, after)
            }
            Action::MakeAdministrator => {
                self.has_others = self.administrator.as_ref() == Some(&change.user);
                self.administrator = Some(change.user);
                return Ok(());
            }
            // A new user never inherits what another one with the same name had.
            Action::CreateUser | Action::RemoveUser => {
                self.grants.remove(&change.user);
                return Ok(());
            }
            Action::SetPassword => return Ok(()),
            Action::RemoveNamespace(namespace) => {
                for grants in self.grants.values_mut() {
                    grants.remove(&namespace);
                }
                self.removing.insert(namespace);
                return Ok(());
            }
            Action::NamespaceRemoved(namespace) => {
                self.removing.remove(&namespace);
                return Ok(());
            }
        };
        let grants = self.grants.entry(change.user).or_default();
        match after.is_empty() {
            true => grants.remove(&namespace),
            false => grants.insert(namespace, after),
        };
        Ok(())
    }

    fn granted(&self, user: &str, namespace: &[u8]) -> Rights {
        let grants = self.grants.get(user);
        let rights = grants.and_then(|grants| grants.get(namespace));
        rights.copied().unwrap_or_default()
    }

    /// Takes the access of a user out. One without any grant can reach nothing.
    pub(crate) fn take(&mut self, user: &str) -> Access {
        Access::Only(Arc::new(self.grants.remove(user).unwrap_or_default()))
    }

    /// One that is being removed is as if it was not there.
    fn has_namespace<D: Dir>(&self, db: &Db<D>, name: &[u8]) -> Result<bool, UserError> {
        Ok(!self.removing.contains(name) && db.namespace(name)?.is_some())
    }

    pub(crate) fn is_removed(&self, user: &str) -> bool {
        self.users.get(user) == Some(&Stored::No)
    }

    /// Whether a stored password is from the last change of it. One without a number is
    /// from an older version, which did not tell. So it is only accepted if that change
    /// is from before the numbers.
    pub(crate) fn is_current(&self, user: &str, number: Option<u64>) -> bool {
        let last = self.passwords.get(user);
        match (number, last, &self.numbered) {
            (Some(number), last, _) => last == Some(&number),
            (None, Some(last), Some(numbered)) => last < numbered,
            (None, _, _) => true,
        }
    }

    /// Has to come before anything else that a new password writes. See
    /// [`NUMBERED_KEY`].
    pub(crate) fn number_passwords<D: Dir>(&mut self, db: &Db<D>) -> Result<(), UserError> {
        if self.numbered.is_none() {
            create_internal(db, COUNT)?.put(NUMBERED_KEY, &self.next.to_le_bytes())?;
            self.numbered = Some(self.next);
        }
        Ok(())
    }

    /// Makes a change by whoever is running this program, now. Returns its number.
    pub(crate) fn record<D: Dir>(
        &mut self,
        db: &Db<D>,
        user: &str,
        action: Action,
    ) -> Result<u64, UserError> {
        let change = Change::local(user, action);
        // These would prove that the administrator exists, or prevent creating it.
        let is_about_users = matches!(
            change.action,
            Action::CreateUser
                | Action::RemoveUser
                | Action::SetPassword
                | Action::Grant(..)
                | Action::Revoke(..)
        );
        if is_about_users
            && let Some(administrator) = &self.administrator
            && administrator != user
            && !is_stored(db, administrator)?
        {
            return Err(UserError::AdministratorMissing);
        }
        // Or the next opening would refuse it.
        if !self.is_possible(&change) {
            return Err(UserError::UnreadableAccess);
        }
        // The count is never more than one change behind, even after many crashes.
        self.count(db)?;
        let number = self.next;
        let changes = create_internal(db, CHANGES)?;
        changes.put(&number.to_be_bytes(), &change.encode(number))?;
        self.apply(change)?;
        self.count(db)?;
        Ok(number)
    }

    /// Remembers who is the server administrator, before there are other users and
    /// nobody can tell which one came first. `only` is the first user.
    pub(crate) fn set_administrator<D: Dir>(
        &mut self,
        db: &Db<D>,
        only: &str,
    ) -> Result<(), UserError> {
        if self.administrator.as_deref() == Some(only) {
            return Ok(());
        }
        self.record(db, only, Action::MakeAdministrator).map(drop)
    }

    /// Whether there is a record of who it is.
    pub(crate) fn has_administrator(&self) -> bool {
        self.administrator.is_some()
    }

    /// The server administrator, given the names of every user.
    pub(crate) fn administrator<'a>(&'a self, names: &'a [String]) -> Option<&'a str> {
        match (&self.administrator, names) {
            // Databases from before permissions have only the first user, and no record
            // of it.
            (None, [only]) => Some(only),
            (administrator, _) => administrator.as_deref(),
        }
    }
}

/// Reads one of the numbers in [`COUNT`].
fn read_number<D: Dir>(db: &Db<D>, key: &[u8]) -> Result<Option<u64>, UserError> {
    let number = match db.namespace(COUNT)? {
        Some(numbers) => numbers.get(key)?,
        None => None,
    };
    let number = number.map(|number| <[u8; 8]>::try_from(number).map(u64::from_le_bytes));
    number.transpose().map_err(|_| UserError::UnreadableAccess)
}

/// Reads every change, in order, and stops if `each` fails. One that is damaged, or missing in the middle, is an
/// error, because it could be the one that took an access away. So is a count that does
/// not match. Returns the count, or `None` if there was never a change.
fn read_changes<D: Dir>(
    db: &Db<D>,
    mut each: impl FnMut(Change) -> Result<(), UserError>,
) -> Result<Option<u64>, UserError> {
    let mut next = 0_u64;
    for_each(db, CHANGES, |key, record| {
        let change = Change::decode(next, record).filter(|_| key == next.to_be_bytes());
        each(change.ok_or(UserError::UnreadableAccess)?)?;
        next += 1;
        Ok(())
    })?;
    let counted = read_number(db, COUNT_KEY)?;
    let matches = match counted {
        // One more is a crash between the change and its count. More than that is not.
        Some(counted) => matches!(next.checked_sub(counted), Some(0 | 1)),
        // It is there before the first change, so not even a crash explains this.
        None => next == 0,
    };
    match matches {
        true => Ok(counted),
        false => Err(UserError::UnreadableAccess),
    }
}

/// Lets a user do more in a namespace. Returns whether anything changed: rights that
/// the user already had are not recorded again.
///
/// It returns only after the change is durable. A server sees it when it starts. After
/// an error of the storage, the change may have been made or not. Two threads must not
/// change users or access at the same time.
pub fn grant<D: Dir>(
    db: &Db<D>,
    user: &str,
    namespace: &[u8],
    rights: Rights,
) -> Result<bool, UserError> {
    let mut permissions = check_change(db, user, namespace)?;
    let missing = rights.without(permissions.granted(user, namespace));
    if missing.is_empty() {
        return Ok(false);
    }
    let action = Action::Grant(namespace.into(), missing);
    permissions.record(db, user, action)?;
    Ok(true)
}

/// Takes rights of a user in a namespace away. The rest is as in [`grant`].
pub fn revoke<D: Dir>(
    db: &Db<D>,
    user: &str,
    namespace: &[u8],
    rights: Rights,
) -> Result<bool, UserError> {
    let mut permissions = check_change(db, user, namespace)?;
    let granted = permissions.granted(user, namespace);
    let taken = granted.without(granted.without(rights));
    if taken.is_empty() {
        return Ok(false);
    }
    let action = Action::Revoke(namespace.into(), taken);
    permissions.record(db, user, action)?;
    Ok(true)
}

fn check_change<D: Dir>(
    db: &Db<D>,
    user: &str,
    namespace: &[u8],
) -> Result<Permissions, UserError> {
    let permissions = Permissions::load(db)?;
    if !user_exists(db, user, &permissions)? {
        return Err(UserError::NoSuchUser);
    }
    // The storage refuses names with a wrong size.
    let is_valid = (1..=MAX_NAME).contains(&namespace.len()) && !is_internal(namespace);
    if !is_valid || !permissions.has_namespace(db, namespace)? {
        return Err(UserError::NoSuchNamespace);
    }
    Ok(permissions)
}

/// Creates an empty namespace for data, which no user can reach until [`grant`]. One
/// that already exists is an error of the storage, and stays as it is.
pub fn create_namespace<D: Dir>(db: &Db<D>, name: &[u8]) -> Result<(), UserError> {
    if is_internal(name) {
        return Err(UserError::InternalNamespace);
    }
    match Permissions::load(db) {
        // The storage removes a namespace without knowing who had access to it.
        Ok(mut permissions) => {
            let is_granted = permissions.grants.values().any(|g| g.contains_key(name));
            if is_granted && !permissions.has_namespace(db, name)? {
                permissions.record(db, "", Action::RemoveNamespace(name.into()))?;
            }
            // Reading the changes did this, unless the disk was full. The next opening
            // would remove the new namespace otherwise.
            permissions.finish_removals(db)?;
        }
        // Nobody can log in, and without login there is no access to look at.
        Err(UserError::UnreadableAccess) => {}
        Err(e) => return Err(e),
    }
    db.create_namespace(name)?;
    Ok(())
}

/// Removes a namespace with **all the data** in it, and every access to it. Another one
/// with the same name starts empty, and nobody can reach it until [`grant`].
///
/// It returns only after the removal is durable. The space is freed later, while the
/// database is open. After an error of the storage, the removal may have been recorded,
/// and then the next command or start of the server finishes it.
pub fn remove_namespace<D: Dir>(db: &Db<D>, name: &[u8]) -> Result<(), UserError> {
    if is_internal(name) {
        return Err(UserError::InternalNamespace);
    }
    let mut permissions = Permissions::load(db)?;
    let is_valid = (1..=MAX_NAME).contains(&name.len());
    if !is_valid || !permissions.has_namespace(db, name)? {
        return Err(UserError::NoSuchNamespace);
    }
    permissions.record(db, "", Action::RemoveNamespace(name.into()))?;
    permissions.finish_removals(db)
}

/// Finishes what a crash interrupted, for whoever does not look at the permissions.
/// Otherwise, they could write to a namespace that the next opening removes.
pub(crate) fn finish_removals<D: Dir>(db: &Db<D>) -> Result<(), UserError> {
    match Permissions::load(db) {
        Ok(permissions) if permissions.removing.is_empty() => Ok(()),
        Ok(_) => Err(UserError::Storage(Error::DiskFull)),
        // As above, without login this does not matter.
        Err(UserError::UnreadableAccess) => Ok(()),
        Err(e) => Err(e),
    }
}

/// A user, without the hash of the password.
#[derive(Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct UserInfo {
    /// Name of the user.
    pub name: String,
    /// Whether this is the server administrator, which gives no access to data.
    pub administrator: bool,
    /// Every namespace that the user can read or write.
    pub access: BTreeMap<Vec<u8>, Rights>,
    /// Whether the stored password is from the last change of it. If not, a crash, an
    /// error or damage came in the middle, and the user cannot log in until
    /// [`crate::set_password`].
    pub has_current_password: bool,
}

/// Without the name, and only with how many namespaces the user can reach.
impl fmt::Debug for UserInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("UserInfo")
            .field("administrator", &self.administrator)
            .field("access", &self.access.len())
            .finish_non_exhaustive()
    }
}

/// Every user and what each one can do, in order of name.
pub fn list_users<D: Dir>(db: &Db<D>) -> Result<Vec<UserInfo>, UserError> {
    let mut permissions = Permissions::load(db)?;
    let names = user_names(db, &permissions)?;
    let administrator = permissions.administrator(&names).map(String::from);
    let left_out = left_out(db, &permissions)?;
    let users = names.into_iter().map(|name| UserInfo {
        has_current_password: !left_out.contains(name.as_bytes()),
        administrator: administrator.as_deref() == Some(&name),
        access: permissions.grants.remove(&name).unwrap_or_default(),
        name,
    });
    Ok(users.collect())
}

/// Every change of users and access, from the oldest. The ones made by versions that did
/// not record them are missing.
pub fn list_changes<D: Dir>(db: &Db<D>) -> Result<Vec<Change>, UserError> {
    // Only if they are accepted, or the list would hide that something is wrong.
    Permissions::load(db)?;
    let mut changes = Vec::new();
    read_changes(db, |change| {
        changes.push(change);
        Ok(())
    })?;
    Ok(changes)
}

#[cfg(test)]
mod tests;

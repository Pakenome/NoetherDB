//! Quotas of the namespaces for data (D2). The storage counts the pages and refuses what
//! goes over the limit.

use std::fmt;

use noether_storage::{Db, Dir, Error, MAX_NAME, Quota};

use crate::access::finish_removals;
use crate::users::{UserError, is_internal, list_namespaces};

/// Sets how many pages of [`noether_storage::PAGE_SIZE`] bytes a namespace can use, or
/// takes the limit away. A limit below what is in use removes nothing.
///
/// The first limit of a namespace reads most of it, to count the pages. It is not in
/// [`crate::list_changes`], which only has users and access.
pub fn set_quota<D: Dir>(db: &Db<D>, name: &[u8], pages: Option<u64>) -> Result<(), UserError> {
    if is_internal(name) {
        return Err(UserError::InternalNamespace);
    }
    // One whose removal was interrupted no longer exists.
    finish_removals(db)?;
    if !(1..=MAX_NAME).contains(&name.len()) {
        return Err(UserError::NoSuchNamespace);
    }
    let namespace = db.namespace(name)?.ok_or(UserError::NoSuchNamespace)?;
    Ok(namespace.set_quota(pages)?)
}

/// A namespace for data.
#[non_exhaustive]
pub struct NamespaceInfo {
    /// Name of the namespace.
    pub name: Vec<u8>,
    /// Limit and pages in use, or `None` without a limit, when nobody counts them. An
    /// error if the record of the quota is damaged, which [`set_quota`] fixes by taking
    /// the limit away and setting it again.
    pub quota: Result<Option<Quota>, Error>,
}

/// Without the name.
impl fmt::Debug for NamespaceInfo {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("NamespaceInfo")
            .field("quota", &self.quota)
            .finish_non_exhaustive()
    }
}

/// Every namespace for data with its quota, in byte order of the names.
pub fn describe_namespaces<D: Dir>(db: &Db<D>) -> Result<Vec<NamespaceInfo>, UserError> {
    let names = list_namespaces(db)?.into_iter();
    let all = names.map(|name| {
        let namespace = db.namespace(&name)?.ok_or(UserError::NoSuchNamespace)?;
        let quota = match namespace.quota() {
            // Or a single damaged one would hide all the others.
            Err(e) if !matches!(e, Error::Corrupt { .. }) => return Err(e.into()),
            quota => quota,
        };
        Ok(NamespaceInfo { name, quota })
    });
    all.collect()
}

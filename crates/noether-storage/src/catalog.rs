//! Entries of the catalog, which is a tree like the others.
//!
//! - A name, with the root of its tree (8 bytes, little-endian).
//! - 248 bytes of `0xff` and a root (8 bytes, big-endian), with the root again: a tree
//!   whose namespace was removed, and that is still to be freed.
//! - 256 bytes of `0xff` and a root (8 bytes, big-endian), with the limit and the pages
//!   in use (8 bytes each, little-endian): the quota of the namespace with that root.
//!
//! The last two are longer than any name, so they can never be one.

use crate::MAX_NAME;
use crate::error::{Result, corrupt};
use crate::page::PageId;

/// Root of the catalog.
pub(crate) const CATALOG: PageId = 1;

const REMOVED: usize = 248;
const QUOTA: usize = 256;

/// Limit of a namespace, in pages of [`crate::PAGE_SIZE`] bytes.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[non_exhaustive]
pub struct Quota {
    /// Pages that the namespace can use.
    pub limit: u64,
    /// Pages that it uses, with the ones that are only partly full. It can be above the
    /// limit, if the limit was lowered.
    pub used: u64,
}

impl Quota {
    pub(crate) fn encode(self) -> [u8; 16] {
        let mut bytes = [0; 16];
        bytes[..8].copy_from_slice(&self.limit.to_le_bytes());
        bytes[8..].copy_from_slice(&self.used.to_le_bytes());
        bytes
    }

    pub(crate) fn decode(value: &[u8]) -> Result<Self> {
        let (limit, used) = value
            .split_first_chunk()
            .and_then(|(limit, used)| Some((*limit, used.try_into().ok()?)))
            .ok_or_else(|| corrupt(CATALOG, "bad quota"))?;
        Ok(Quota {
            limit: u64::from_le_bytes(limit),
            used: u64::from_le_bytes(used),
        })
    }
}

/// What an entry of the catalog says.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Entry {
    /// A namespace, with its root.
    Name(PageId),
    /// Root of a removed tree.
    Removed(PageId),
    /// Quota of the namespace with that root. Its content is only checked when it is
    /// used, since nobody may need it.
    Quota(PageId),
    /// From a version that knows more than this one.
    Unknown,
}

impl Entry {
    pub fn decode(key: &[u8], value: &[u8]) -> Result<Self> {
        if key.len() <= MAX_NAME {
            return Ok(Entry::Name(root_from(value)?));
        }
        let Some((prefix, root)) = key.split_last_chunk() else {
            return Ok(Entry::Unknown);
        };
        let root = u64::from_be_bytes(*root);
        let is_prefix = prefix.iter().all(|byte| *byte == u8::MAX);
        match prefix.len() {
            REMOVED if is_prefix && root_from(value)? == root => Ok(Entry::Removed(root)),
            REMOVED if is_prefix => Err(corrupt(CATALOG, "bad removed tree")),
            QUOTA if is_prefix => Ok(Entry::Quota(root)),
            _ => Ok(Entry::Unknown),
        }
    }
}

/// The least key of the entries that are not names. Some names come after it.
pub(crate) fn first_special() -> Vec<u8> {
    vec![u8::MAX; REMOVED]
}

pub(crate) fn removed_key(root: PageId) -> Vec<u8> {
    [&[u8::MAX; REMOVED][..], &root.to_be_bytes()].concat()
}

pub(crate) fn quota_key(root: PageId) -> Vec<u8> {
    [&[u8::MAX; QUOTA][..], &root.to_be_bytes()].concat()
}

/// Root in the key of a quota, or `None` for any other key.
pub(crate) fn quota_root(key: &[u8]) -> Option<PageId> {
    let (prefix, root) = key.split_last_chunk()?;
    let is_quota = prefix.len() == QUOTA && prefix.iter().all(|byte| *byte == u8::MAX);
    is_quota.then(|| u64::from_be_bytes(*root))
}

pub(crate) fn root_from(value: &[u8]) -> Result<PageId> {
    let bytes = value
        .try_into()
        .map_err(|_| corrupt(CATALOG, "bad namespace"))?;
    Ok(u64::from_le_bytes(bytes))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn entries_are_never_confused() {
        let quota = Quota { limit: 7, used: 3 };
        let root = 0x0102_0304_u64;
        let value = root.to_le_bytes();
        let decode = |key: &[u8], value: &[u8]| Entry::decode(key, value).unwrap();
        for name in [vec![0], vec![255; 248], vec![255; 255]] {
            assert_eq!(decode(&name, &value), Entry::Name(root));
        }
        assert_eq!(decode(&removed_key(root), &value), Entry::Removed(root));
        let entry = decode(&quota_key(root), &quota.encode());
        assert_eq!(entry, Entry::Quota(root));
        assert_eq!(Quota::decode(&quota.encode()).unwrap(), quota);
        assert_eq!(quota_root(&quota_key(root)), Some(root));
        assert_eq!(quota_root(&removed_key(root)), None);
        // One byte apart from each of them.
        for mut key in [removed_key(root), quota_key(root)] {
            key.insert(0, 255);
            assert_eq!(decode(&key, &value), Entry::Unknown);
            key.remove(0);
            key[0] = 254;
            assert_eq!(decode(&key, &value), Entry::Unknown);
        }
        assert!(Entry::decode(&removed_key(root), &[1; 8]).is_err());
        assert!(Entry::decode(&removed_key(root), &quota.encode()).is_err());
        for len in [0, 8, 15, 17] {
            assert_eq!(decode(&quota_key(root), &vec![0; len]), Entry::Quota(root));
            assert!(Quota::decode(&vec![0; len]).is_err());
        }
    }
}

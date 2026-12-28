//! B+ tree operations.
//!
//! Latches are taken from the root down, then the allocator, then the bitmaps.
//! Every operation returns the LSN that has to be durable before it is answered.

use std::cell::{Cell, RefCell};
use std::fmt;
use std::ops::{Bound, Range};
use std::sync::atomic::{AtomicU64, Ordering};

use noether_wal::Dir;

use crate::alloc::{Allocation, Allocator};
use crate::catalog::{CATALOG, Quota, quota_key, quota_root};
use crate::error::{Error, Result, corrupt};
use crate::page::{self, Identity, Kind, MAX_INTERNAL, Page, PageId, Reference, Value};
use crate::pager::{Attempt, Change, Pager, Read, Stop, Write};

/// Values outside the leaf that [`Tree::drop_part`] frees at once. The first page of
/// each has to be in the cache at the same time.
const DROPPED_VALUES: usize = 8;

/// Pages whose old quotas [`Tree::put_new_tree`] looks for at once. Free pages are
/// mostly taken in order, so others that take them meanwhile rarely make it look again.
const CHECKED_ROOTS: PageId = 512;

/// Result of a scan.
#[derive(Clone, Default, PartialEq, Eq)]
#[non_exhaustive]
pub struct Scan {
    /// Keys and values, in key order.
    pub items: Vec<(Vec<u8>, Vec<u8>)>,
    /// The scan stopped at a limit and there may be more. To continue, start after
    /// the last key.
    pub more: bool,
}

/// Shows only sizes, so that user data does not end up in a log.
impl fmt::Debug for Scan {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Scan")
            .field("items", &self.items.len())
            .field("more", &self.more)
            .finish()
    }
}

/// Source of identities for values outside the leaf.
pub(crate) struct Identities {
    /// Drawn each time the database is opened. A counter alone could repeat after
    /// a crash, as not every identity reaches the log.
    pub opening: u64,
    pub next: AtomicU64,
}

impl Identities {
    fn take(&self) -> Identity {
        let next = self.next.fetch_add(1, Ordering::Relaxed);
        Identity::from(self.opening) << 64 | Identity::from(next)
    }
}

pub(crate) struct Tree<'a, D: Dir> {
    pub pager: &'a Pager<D>,
    pub allocator: &'a Allocator,
    pub identities: &'a Identities,
    pub root: PageId,
    /// Of the namespace. `None` if it has no limit.
    pub quota: Option<Limited>,
}

/// The tree belongs to a namespace with a quota.
#[derive(Default)]
pub(crate) struct Limited {
    /// Latest change of the count that refused the operation.
    pub refused_by: Cell<u64>,
}

/// A leaf and what is known from the way to it.
struct Leaf<L> {
    latch: L,
    /// Latest change in the leaf or above it. Removing a leaf only changes the
    /// pages above, so they count too.
    lsn: u64,
    /// First key that is not in this leaf, or `None` in the last one.
    end: Option<Vec<u8>>,
}

#[derive(Clone, Copy)]
enum Content<'v> {
    Value(&'v [u8]),
    NewTree(&'v OldQuotas),
}

/// Quotas left behind for pages that are free. A version that does not know quotas
/// frees a root without them, and the next tree there would get the quota of another.
///
/// This version removes the quota before it frees the root, so nobody adds one for a
/// free page, and what is known here stays true while the operation starts again.
#[derive(Default)]
struct OldQuotas {
    checked: RefCell<Range<PageId>>,
    /// Of the checked pages, the ones with a quota. Some can be in use.
    found: RefCell<Vec<PageId>>,
    /// Page that the new tree would have taken, but was not checked.
    missing: Cell<Option<PageId>>,
    /// Page with a quota that the new tree probably takes. The way to the quota is
    /// latched too.
    next: Cell<Option<PageId>>,
}

impl<'v> Content<'v> {
    /// Of a new tree, only the size is right until its root is known.
    fn value(self) -> &'v [u8] {
        match self {
            Content::Value(value) => value,
            Content::NewTree(_) => &[0; size_of::<PageId>()],
        }
    }
}

enum Found {
    Nothing,
    Bytes(Vec<u8>),
    Overflow(Reference),
}

impl<'a, D: Dir> Tree<'a, D> {
    pub fn get(&self, key: &[u8]) -> Result<(Option<Vec<u8>>, u64)> {
        let mut previous = None;
        loop {
            let (found, lsn) = self.pager.run(|| {
                let leaf = self.leaf(key)?;
                let page = &leaf.latch.page;
                let found = match page.find(key) {
                    Err(_) => Found::Nothing,
                    Ok(i) => match page.value(i) {
                        Value::Inline(value) => Found::Bytes(value.to_vec()),
                        Value::Overflow(reference) => Found::Overflow(reference),
                    },
                };
                Ok((found, leaf.lsn))
            })?;
            match found {
                Found::Nothing => return Ok((None, lsn)),
                Found::Bytes(value) => return Ok((Some(value), lsn)),
                Found::Overflow(reference) => {
                    if let Some(value) = self.overflow(reference)? {
                        return Ok((Some(value), lsn));
                    }
                    check_moved(&mut previous, reference)?;
                }
            }
        }
    }

    /// Reads a value outside the leaf. Returns `None` if its pages were reused.
    pub fn overflow(&self, reference: Reference) -> Result<Option<Vec<u8>>> {
        let mut value = Vec::new();
        let mut others = Vec::new();
        let mut id = reference.page;
        for n in 0..page::overflow_count(reference.len) {
            if n > 0 {
                let Some(&other) = others.get(n - 1) else {
                    return Err(corrupt(reference.page, "value with missing pages"));
                };
                id = other;
            }
            let same = self.pager.run(|| {
                let page = &self.pager.read(id)?.page;
                if !page.is(Kind::Overflow) || page.identity() != reference.identity {
                    return Ok(false);
                }
                if n == 0 {
                    others = page.overflow_pages();
                }
                let data = page.overflow_data();
                value.extend_from_slice(&data[..data.len().min(reference.len - value.len())]);
                Ok(true)
            })?;
            if !same {
                return Ok(None);
            }
        }
        if value.len() != reference.len {
            return Err(corrupt(reference.page, "value with missing pages"));
        }
        Ok(Some(value))
    }

    /// Goes down to the leaf that has `key`.
    fn leaf(&self, key: &[u8]) -> Attempt<Leaf<Read<'a>>> {
        let latch = self.pager.read(self.root)?;
        let lsn = latch.page.lsn();
        self.descend(latch, lsn, None, key)
    }

    fn descend(
        &self,
        mut latch: Read<'a>,
        mut lsn: u64,
        mut end: Option<Vec<u8>>,
        key: &[u8],
    ) -> Attempt<Leaf<Read<'a>>> {
        while !latch.page.is_leaf() {
            let (id, level) = step(&latch.page, key, &mut end)?;
            let child = self.pager.read(id)?;
            check_level(&child.page, level)?;
            lsn = lsn.max(child.page.lsn());
            latch = child;
        }
        Ok(Leaf { latch, lsn, end })
    }

    /// Like [`Tree::leaf`], but only the leaf is latched for writing.
    fn leaf_for_write(&self, key: &[u8]) -> Attempt<Leaf<Write<'a>>> {
        let mut latch = self.pager.read(self.root)?;
        if latch.page.is_leaf() {
            drop(latch);
            let latch = self.pager.write(self.root)?;
            if !latch.page.is_leaf() {
                return Err(Stop::Restart);
            }
            let lsn = latch.page.lsn();
            return Ok(Leaf {
                latch,
                lsn,
                end: None,
            });
        }
        let mut lsn = latch.page.lsn();
        let mut end = None;
        loop {
            let (id, level) = step(&latch.page, key, &mut end)?;
            if level == 0 {
                let leaf = self.pager.write(id)?;
                check_level(&leaf.page, 0)?;
                lsn = lsn.max(leaf.page.lsn());
                return Ok(Leaf {
                    latch: leaf,
                    lsn,
                    end,
                });
            }
            let child = self.pager.read(id)?;
            check_level(&child.page, level)?;
            lsn = lsn.max(child.page.lsn());
            latch = child;
        }
    }

    /// Latches for writing the leaf and every page above that may change with it.
    ///
    /// `is_safe` tells whether an internal page can take the change without
    /// passing it on to its parent.
    fn path_for_write(
        &self,
        key: &[u8],
        is_safe: impl Fn(&Page) -> bool,
    ) -> Attempt<Vec<Write<'a>>> {
        let mut path = vec![self.pager.write(self.root)?];
        loop {
            let page = &path[path.len() - 1].page;
            if page.is_leaf() {
                return Ok(path);
            }
            let (id, level) = step(page, key, &mut None)?;
            let child = self.pager.write(id)?;
            check_level(&child.page, level)?;
            if level > 0 && is_safe(&child.page) {
                path.clear();
            }
            path.push(child);
        }
    }

    /// Pages outside the leaf used by the value at `i`.
    fn pages_of(&self, leaf: &Page, i: usize) -> Attempt<Vec<PageId>> {
        let Value::Overflow(reference) = leaf.value(i) else {
            return Ok(Vec::new());
        };
        let first = self.pager.read(reference.page)?;
        if !first.page.is(Kind::Overflow) || first.page.identity() != reference.identity {
            return Err(corrupt(reference.page, "not the expected value").into());
        }
        let mut pages = first.page.overflow_pages();
        pages.push(reference.page);
        Ok(pages)
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> Result<u64> {
        self.put_content(key, Content::Value(value))
    }

    /// Creates an empty tree and puts its root as the value of `key`, all in one
    /// record, so that no crash leaves a tree that nothing refers to. The same record
    /// removes the quota that an earlier tree left for that root.
    ///
    /// Only for the catalog.
    pub fn put_new_tree(&self, key: &[u8]) -> Result<u64> {
        self.put_content(key, Content::NewTree(&OldQuotas::default()))
    }

    /// As if others had taken pages since `checked` was checked.
    #[cfg(test)]
    pub fn put_new_tree_after(&self, key: &[u8], checked: Range<PageId>) -> Result<u64> {
        let old = OldQuotas {
            checked: RefCell::new(checked),
            ..OldQuotas::default()
        };
        self.put_content(key, Content::NewTree(&old))
    }

    /// Looks for quotas of the page that is missing and the ones next to it.
    fn look_for_quotas(&self, old: &OldQuotas) -> Result<()> {
        let Some(id) = old.missing.take() else {
            return Ok(());
        };
        let first = id - id % CHECKED_ROOTS;
        let range = first..first.saturating_add(CHECKED_ROOTS);
        let (mut from, end) = (quota_key(range.start), quota_key(range.end));
        let mut found = Vec::new();
        // Only the keys, since a damaged quota has to go away too.
        loop {
            let (mut roots, next) = self.pager.run(|| {
                let leaf = self.leaf(&from)?;
                let page = &leaf.latch.page;
                let (Ok(first) | Err(first)) = page.find(&from);
                let keys = (first..page.count()).map(|i| page.key(i));
                let keys = keys.take_while(|key| *key < &end[..]);
                let roots: Vec<PageId> = keys.filter_map(quota_root).collect();
                Ok((roots, leaf.end))
            })?;
            found.append(&mut roots);
            match next {
                Some(next) if next < end => from = next,
                _ => break,
            }
        }
        *old.found.borrow_mut() = found;
        *old.checked.borrow_mut() = range;
        Ok(())
    }

    /// Latches for writing the pages from the root to the leaf of `key` that are not in
    /// `path`, which has every page from the root to another leaf.
    fn rest_of_path(&self, path: &[Write<'a>], key: &[u8]) -> Attempt<Vec<Write<'a>>> {
        let mut rest: Vec<Write<'a>> = Vec::new();
        let mut at = 0;
        loop {
            // The ways are the same down to some page, and then never meet again.
            let page = match rest.last() {
                Some(last) => &last.page,
                None => &path.get(at).ok_or(Stop::Restart)?.page,
            };
            if page.is_leaf() {
                return Ok(rest);
            }
            let (id, level) = step(page, key, &mut None)?;
            if rest.is_empty() && path.get(at + 1).is_some_and(|next| next.page.id() == id) {
                at += 1;
                continue;
            }
            let child = self.pager.write(id)?;
            check_level(&child.page, level)?;
            rest.push(child);
        }
    }

    /// Removes a quota from the catalog, which an operation is changing. `changes` has
    /// its changes so far, and `latched` the other pages on the way to `key`.
    ///
    /// Only a damaged quota has pages outside the leaf. They could belong to something
    /// else, so they are not freed, and `verify` counts them as leaked if they do not.
    ///
    /// The latches of the pages that it returns must be kept until the commit.
    fn remove_too(
        &self,
        changes: &mut Vec<Change<'a>>,
        latched: Vec<Write<'a>>,
        key: &[u8],
        allocation: &mut Allocation<'a, D>,
    ) -> Attempt<Vec<Change<'a>>> {
        let before = changes.len();
        changes.extend(latched.into_iter().map(|slot| Change {
            page: slot.page.clone(),
            slot,
        }));
        let mut is_changed = vec![true; before];
        is_changed.resize(changes.len(), false);
        let mut way = Vec::new();
        let mut id = self.root;
        loop {
            let at = changes.iter().position(|change| change.page.id() == id);
            let at = at.ok_or_else(|| corrupt(id, "not the expected tree page"))?;
            way.push(at);
            if changes[at].page.is_leaf() {
                break;
            }
            id = step(&changes[at].page, key, &mut None)?.0;
        }
        let mut at = way.pop().ok_or(Stop::Restart)?;
        // Without it, it was of a tree that was still being freed.
        if let Ok(i) = changes[at].page.find(key) {
            changes[at].page.remove_cell(i);
            is_changed[at] = true;
            // The new entry is in the tree, so the root always keeps something.
            while changes[at].page.count() == 0 {
                let above = way.pop();
                let above = above.ok_or_else(|| corrupt(self.root, "empty tree"))?;
                allocation.free(changes[at].page.id())?;
                is_changed[at] = false;
                at = above;
                if changes[at].page.count() > 0 {
                    let child = changes[at].page.child_index(key);
                    changes[at].page.remove_child(child);
                    is_changed[at] = true;
                    break;
                }
            }
        }
        let mut is_changed = is_changed.into_iter();
        let (kept, others) = std::mem::take(changes)
            .into_iter()
            .partition(|_| is_changed.next().unwrap_or(false));
        *changes = kept;
        Ok(others)
    }

    fn put_content(&self, key: &[u8], content: Content<'_>) -> Result<u64> {
        let value = content.value();
        let identity = if page::fits_inline(key, value) {
            0
        } else {
            self.identities.take()
        };
        // Almost every write only changes the leaf.
        let whole_path = Cell::new(false);
        self.pager.run(|| {
            let mut every_page = false;
            if let Content::NewTree(old) = content {
                self.look_for_quotas(old)?;
                every_page = old.next.get().is_some();
            }
            let path = if every_page {
                self.path_for_write(key, |_| false)?
            } else if whole_path.get() {
                self.path_for_write(key, |page| page.free_space() >= MAX_INTERNAL)?
            } else {
                vec![self.leaf_for_write(key)?.latch]
            };
            self.try_put(path, key, content, identity, &whole_path)
        })
    }

    fn try_put(
        &self,
        mut path: Vec<Write<'a>>,
        key: &[u8],
        content: Content<'_>,
        identity: Identity,
        whole_path: &Cell<bool>,
    ) -> Attempt<u64> {
        let value = content.value();
        let is_new_tree = matches!(content, Content::NewTree(_));
        let mut others = Vec::new();
        if let Content::NewTree(old) = content
            && let Some(root) = old.next.get()
        {
            others = self.rest_of_path(&path, &quota_key(root))?;
        }
        let slot = path.pop().ok_or(Stop::Restart)?;
        let mut leaf = slot.page.clone();
        let mut old_pages = Vec::new();
        let position = match leaf.find(key) {
            Ok(i) => {
                old_pages = self.pages_of(&leaf, i)?;
                leaf.remove_cell(i);
                i
            }
            Err(i) => i,
        };
        let inline = page::fits_inline(key, value);
        let mut cell = if inline {
            page::leaf_cell(key, &Value::Inline(value))
        } else {
            // Only the size matters until the pages are known.
            let (page, identity) = (0, identity);
            let len = value.len();
            let reference = Reference {
                len,
                page,
                identity,
            };
            page::leaf_cell(key, &Value::Overflow(reference))
        };
        let fits = leaf.clone().insert_cell(position, &cell);
        if !fits && !whole_path.get() {
            whole_path.set(true);
            return Err(Stop::Restart);
        }
        if fits && inline && old_pages.is_empty() && !is_new_tree {
            let _ = leaf.insert_cell(position, &cell);
            return self.pager.commit(vec![Change { slot, page: leaf }]);
        }

        let counter = self.counter()?;
        let mut allocation = self.allocator.begin(self.pager);
        let mut changes = Vec::new();
        if !inline {
            let mut ids = Vec::new();
            let mut slots = Vec::new();
            for _ in 0..page::overflow_count(value.len()) {
                let (id, slot) = allocation.take()?;
                ids.push(id);
                slots.push(slot);
            }
            let pages = page::overflow(&ids, identity, value);
            let pair = |(slot, page)| Change { slot, page };
            changes.extend(slots.into_iter().zip(pages).map(pair));
            let reference = Reference {
                len: value.len(),
                page: ids[0],
                identity,
            };
            cell = page::leaf_cell(key, &Value::Overflow(reference));
        }

        let mut old_quota = None;
        if let Content::NewTree(old) = content {
            let (id, slot) = allocation.take()?;
            if !old.checked.borrow().contains(&id) {
                old.missing.set(Some(id));
                return Err(Stop::Restart);
            }
            if old.found.borrow().contains(&id) {
                if old.next.replace(Some(id)) != Some(id) {
                    return Err(Stop::Restart);
                }
                old_quota = Some(quota_key(id));
            }
            let page = Page::new(Kind::Leaf, id, 0);
            changes.push(Change { slot, page });
            cell = page::leaf_cell(key, &Value::Inline(&id.to_le_bytes()));
        }

        // From the leaf up, until a page has room.
        let (mut slot, mut page, mut position) = (slot, leaf, position);
        while !page.insert_cell(position, &cell) {
            let (right_id, right_slot) = allocation.take()?;
            let (left, right, separator) = page::split(&page, position, &cell, right_id);
            changes.push(Change {
                slot: right_slot,
                page: right,
            });
            if page.id() == self.root {
                // The root stays in place, and its contents go down one level.
                let (left_id, left_slot) = allocation.take()?;
                let cells: Vec<&[u8]> = (0..left.count()).map(|i| left.cell(i)).collect();
                changes.push(Change {
                    slot: left_slot,
                    page: left.rebuilt(left_id, &cells),
                });
                let Some(level) = page.level().checked_add(1) else {
                    return Err(corrupt(self.root, "impossible tree height").into());
                };
                page = Page::new(Kind::Internal, self.root, level);
                page.set_link(left_id);
                position = 0;
            } else {
                changes.push(Change { slot, page: left });
                slot = path.pop().ok_or(Stop::Restart)?;
                page = slot.page.clone();
                position = page.child_index(&separator);
            }
            cell = page::internal_cell(&separator, right_id);
        }
        changes.push(Change { slot, page });
        let mut _latched = Vec::new();
        if let Some(key) = old_quota {
            path.append(&mut others);
            _latched = self.remove_too(&mut changes, path, &key, &mut allocation)?;
        }
        for id in old_pages {
            allocation.free(id)?;
        }
        changes.extend(self.count(counter, &allocation)?);
        allocation.commit(changes)
    }

    pub fn delete(&self, key: &[u8]) -> Result<u64> {
        self.delete_and_free(key, None)
    }

    /// Removes a key and frees a page with it. Without the key, does nothing.
    pub fn delete_and_free(&self, key: &[u8], also: Option<PageId>) -> Result<u64> {
        let whole_path = Cell::new(false);
        self.pager.run(|| {
            let mut path = Vec::new();
            let lsn;
            let slot = if whole_path.get() {
                // Losing one child is fine while there is another.
                path = self.path_for_write(key, |page| page.count() > 0)?;
                lsn = 0;
                path.pop().ok_or(Stop::Restart)?
            } else {
                let leaf = self.leaf_for_write(key)?;
                lsn = leaf.lsn;
                leaf.latch
            };
            let Ok(i) = slot.page.find(key) else {
                if whole_path.get() {
                    // Someone removed it meanwhile. The other way knows the LSN.
                    whole_path.set(false);
                    return Err(Stop::Restart);
                }
                return Ok(lsn);
            };
            if slot.page.count() == 1 && slot.page.id() != self.root && !whole_path.get() {
                whole_path.set(true);
                return Err(Stop::Restart);
            }
            let mut freed = self.pages_of(&slot.page, i)?;
            freed.extend(also);
            let mut leaf = slot.page.clone();
            leaf.remove_cell(i);
            if freed.is_empty() && (leaf.count() > 0 || leaf.id() == self.root) {
                return self.pager.commit(vec![Change { slot, page: leaf }]);
            }

            self.prune(path, Change { slot, page: leaf }, freed, key)
        })
    }

    /// Commits a leaf that lost cells, and frees the pages that they used. From the
    /// leaf up, also removes the pages that are left with nothing.
    fn prune(
        &self,
        mut path: Vec<Write<'a>>,
        leaf: Change<'a>,
        mut freed: Vec<PageId>,
        key: &[u8],
    ) -> Attempt<u64> {
        let counter = self.counter()?;
        let mut allocation = self.allocator.begin(self.pager);
        let Change { mut slot, mut page } = leaf;
        let mut empty = page.count() == 0;
        let mut unused = Vec::new();
        while empty && page.id() != self.root {
            freed.push(page.id());
            unused.push(slot);
            slot = path.pop().ok_or(Stop::Restart)?;
            page = slot.page.clone();
            empty = page.count() == 0;
            if !empty {
                page.remove_child(page.child_index(key));
            }
        }
        if empty && !page.is_leaf() {
            page = Page::new(Kind::Leaf, self.root, 0);
        }
        for id in freed {
            allocation.free(id)?;
        }
        let mut changes = vec![Change { slot, page }];
        changes.extend(self.count(counter, &allocation)?);
        allocation.commit(changes)
    }

    /// Latches the leaf of the catalog that has the quota, if there is one.
    ///
    /// Call it after latching the tree and before [`Allocator::begin`]. Whoever changes
    /// the catalog takes its latches before the allocator too, and none in other trees.
    fn counter(&self) -> Attempt<Option<Write<'a>>> {
        if self.quota.is_none() {
            return Ok(None);
        }
        let catalog = Tree {
            root: CATALOG,
            quota: None,
            ..*self
        };
        let leaf = catalog.leaf_for_write(&quota_key(self.root))?;
        Ok(Some(leaf.latch))
    }

    /// Change to the count for the pages that an operation takes and frees. Refuses the
    /// operation if it needs more pages than there are left.
    fn count(
        &self,
        counter: Option<Write<'a>>,
        allocation: &Allocation<'a, D>,
    ) -> Attempt<Option<Change<'a>>> {
        let (Some(slot), Some(limited)) = (counter, &self.quota) else {
            return Ok(None);
        };
        let (taken, freed) = (allocation.taken, allocation.freed);
        if taken == freed {
            return Ok(None);
        }
        let missing = || corrupt(CATALOG, "the quota is missing");
        let i = slot.page.find(&quota_key(self.root));
        let i = i.map_err(|_| missing())?;
        let Value::Inline(value) = slot.page.value(i) else {
            return Err(missing().into());
        };
        let mut quota = Quota::decode(value)?;
        // It can only be too low after a version that does not count. Removing keys has
        // to work even then, and `verify` tells.
        quota.used = quota.used.saturating_add(taken).saturating_sub(freed);
        if taken > freed && quota.used > quota.limit {
            limited.refused_by.set(slot.page.lsn());
            return Err(Error::QuotaExceeded.into());
        }
        let mut page = slot.page.clone();
        page.set_inline(i, &quota.encode());
        Ok(Some(Change { slot, page }))
    }

    /// Removes the first leaf, or a part of it if it has many large values. Returns
    /// `None` if there is nothing left but an empty root.
    ///
    /// What is left is always a valid tree. Nobody else can be using it.
    pub fn drop_part(&self) -> Result<Option<u64>> {
        // Before every key, so it leads to the first leaf.
        let key = &[];
        self.pager.run(|| {
            let mut path = self.path_for_write(key, |page| page.count() > 0)?;
            let slot = path.pop().ok_or(Stop::Restart)?;
            let mut page = slot.page.clone();
            if page.count() == 0 {
                return Ok(None);
            }
            let mut freed = Vec::new();
            let mut values = 0;
            while page.count() > 0 && values < DROPPED_VALUES {
                let last = page.count() - 1;
                let pages = self.pages_of(&page, last)?;
                values += usize::from(!pages.is_empty());
                freed.extend(pages);
                page.remove_cell(last);
            }
            self.prune(path, Change { slot, page }, freed, key)
                .map(Some)
        })
    }

    pub fn scan(
        &self,
        start: Bound<&[u8]>,
        end: Bound<&[u8]>,
        limit: usize,
        max_bytes: usize,
    ) -> Result<(Scan, u64)> {
        let mut scan = Scan::default();
        let mut bytes = 0;
        let mut lsn = 0;
        let mut from = start.map(<[u8]>::to_vec);
        if is_empty(start, end) {
            return Ok((scan, lsn));
        }
        let mut previous = None;
        'leaves: loop {
            let (found, leaf_lsn, leaf_end, full) = self.pager.run(|| {
                let key = match &from {
                    Bound::Included(key) | Bound::Excluded(key) => &key[..],
                    Bound::Unbounded => &[],
                };
                let leaf = self.leaf(key)?;
                let page = &leaf.latch.page;
                let first = match (page.find(key), &from) {
                    (Ok(i), Bound::Excluded(_)) => i + 1,
                    (Ok(i) | Err(i), _) => i,
                };
                let mut found = Vec::new();
                let mut total = bytes;
                for i in first..page.count() {
                    let key = page.key(i);
                    if is_past(key, end) {
                        break;
                    }
                    let value = page.value(i);
                    let len = match &value {
                        Value::Inline(value) => value.len(),
                        Value::Overflow(reference) => reference.len,
                    };
                    total += key.len() + len;
                    let count = scan.items.len() + found.len();
                    if count == limit || (count > 0 && total > max_bytes) {
                        return Ok((found, leaf.lsn, leaf.end, true));
                    }
                    let value = match value {
                        Value::Inline(value) => Found::Bytes(value.to_vec()),
                        Value::Overflow(reference) => Found::Overflow(reference),
                    };
                    found.push((key.to_vec(), value));
                }
                Ok((found, leaf.lsn, leaf.end, false))
            })?;
            let mut items = Vec::with_capacity(found.len());
            for (key, value) in found {
                let value = match value {
                    Found::Nothing => continue,
                    Found::Bytes(value) => value,
                    Found::Overflow(reference) => match self.overflow(reference)? {
                        Some(value) => value,
                        None => {
                            // Reads the whole leaf again, to keep it consistent.
                            check_moved(&mut previous, reference)?;
                            continue 'leaves;
                        }
                    },
                };
                items.push((key, value));
            }
            lsn = lsn.max(leaf_lsn);
            bytes += items.iter().map(|(k, v)| k.len() + v.len()).sum::<usize>();
            scan.items.append(&mut items);
            if full {
                scan.more = true;
                return Ok((scan, lsn));
            }
            match leaf_end {
                Some(next) if !is_past(&next, end) => from = Bound::Included(next),
                _ => return Ok((scan, lsn)),
            }
        }
    }

    /// Counts the pages, without reading the values outside the leaves. Calls `check`
    /// before each page of the tree, and what it returns is kept until the page is read.
    ///
    /// Nobody else can be writing.
    pub fn count_pages<T>(&self, check: impl Fn() -> Result<T>) -> Result<u64> {
        let mut pages = 0;
        let mut pending = vec![(self.root, None)];
        while let Some((id, level)) = pending.pop() {
            let _checked = check()?;
            let page = self.pager.run(|| {
                let page = &self.pager.read(id)?.page;
                if let Some(level) = level {
                    check_level(page, level)?;
                }
                Ok(page.clone())
            })?;
            pages += 1;
            if !page.is_leaf() {
                let children = (0..=page.count()).map(|i| page.child(i));
                pending.extend(children.map(|id| (id, Some(page.level() - 1))));
                continue;
            }
            for i in 0..page.count() {
                if let Value::Overflow(reference) = page.value(i) {
                    pages += page::overflow_count(reference.len) as u64;
                }
            }
        }
        Ok(pages)
    }

    /// Checks the whole tree. Adds its pages to `used` and returns its keys.
    ///
    /// Nobody else can be writing.
    pub fn verify(&self, used: &mut Vec<PageId>) -> Result<u64> {
        let mut keys = 0;
        let mut pending = vec![(self.root, None, Vec::new(), None::<Vec<u8>>)];
        while let Some((id, level, low, high)) = pending.pop() {
            let page = self.pager.run(|| Ok(self.pager.read(id)?.page.clone()))?;
            page.check_structure().map_err(|why| corrupt(id, why))?;
            if !page.is_leaf() && !page.is(Kind::Internal) {
                return Err(corrupt(id, "not a tree page"));
            }
            if level.is_some_and(|level| level != page.level()) {
                return Err(corrupt(id, "wrong level"));
            }
            used.push(id);
            let mut last = None;
            for i in 0..page.count() {
                let key = page.key(i);
                let inside = key >= &low[..] && high.as_deref().is_none_or(|high| key < high);
                if !inside || last.is_some_and(|last| last >= key) {
                    return Err(corrupt(id, "keys out of order"));
                }
                last = Some(key);
            }
            if page.is_leaf() {
                if page.count() == 0 && id != self.root {
                    return Err(corrupt(id, "empty leaf"));
                }
                keys += page.count() as u64;
                for i in 0..page.count() {
                    let Value::Overflow(reference) = page.value(i) else {
                        continue;
                    };
                    if self.overflow(reference)?.is_none() {
                        return Err(corrupt(reference.page, "not the expected value"));
                    }
                    used.extend(self.pager.run(|| self.pages_of(&page, i))?);
                }
                continue;
            }
            for i in 0..=page.count() {
                let low = match i.checked_sub(1) {
                    Some(i) => page.key(i).to_vec(),
                    None => low.clone(),
                };
                let high = if i < page.count() {
                    Some(page.key(i).to_vec())
                } else {
                    high.clone()
                };
                pending.push((page.child(i), Some(page.level() - 1), low, high));
            }
        }
        Ok(keys)
    }
}

/// Child that has `key` and its level. Narrows `end` to the end of the child.
fn step(page: &Page, key: &[u8], end: &mut Option<Vec<u8>>) -> Attempt<(PageId, u8)> {
    if !page.is(Kind::Internal) {
        return Err(corrupt(page.id(), "not a tree page").into());
    }
    let index = page.child_index(key);
    if index < page.count() {
        *end = Some(page.key(index).to_vec());
    }
    Ok((page.child(index), page.level() - 1))
}

fn check_level(page: &Page, level: u8) -> Attempt<()> {
    let is_tree = page.is_leaf() || page.is(Kind::Internal);
    if !is_tree || page.level() != level {
        return Err(corrupt(page.id(), "not the expected tree page").into());
    }
    Ok(())
}

/// A value whose pages were reused must also have changed in the leaf.
fn check_moved(previous: &mut Option<Reference>, reference: Reference) -> Result<()> {
    if previous.replace(reference) == Some(reference) {
        return Err(corrupt(reference.page, "not the expected value"));
    }
    Ok(())
}

fn is_past(key: &[u8], end: Bound<&[u8]>) -> bool {
    match end {
        Bound::Included(end) => key > end,
        Bound::Excluded(end) => key >= end,
        Bound::Unbounded => false,
    }
}

fn is_empty(start: Bound<&[u8]>, end: Bound<&[u8]>) -> bool {
    match (start, end) {
        (Bound::Unbounded, _) | (_, Bound::Unbounded) => false,
        (Bound::Included(start), Bound::Included(end)) => start > end,
        (
            Bound::Included(start) | Bound::Excluded(start),
            Bound::Included(end) | Bound::Excluded(end),
        ) => start >= end,
    }
}

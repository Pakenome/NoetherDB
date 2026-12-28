//! Page format.
//!
//! ```text
//! 0   CRC32 of the rest      16  LSN of the last change
//! 4   kind                   24  start of the cells
//! 5   level (0 in a leaf)    28  database tag, in page 0
//! 6   number of cells        32  link
//! 8   page number            40  slots, free space, cells
//! ```
//!
//! `link` is the leftmost child of an internal page and, in page 0, the number
//! of bitmap pages. Slots are 2-byte cell offsets, in key order.
//!
//! - Leaf cell: key length (2), value length (4), key, value. If the top bit of
//!   the value length is set, the value is a reference: first page (8), identity (16).
//! - Internal cell: key length (2), child (8), key. The child has the keys from
//!   this one up to the next cell.
//! - Overflow page: identity (16), then the data. The first page of a value has,
//!   before the data, the numbers of the others.
//! - Bitmap page: one bit per page, set while it is in use.

use crate::MAX_KEY;

pub(crate) type PageId = u64;

/// Size of a page, in bytes. Quotas count pages. It is part of the format of the files,
/// so it is not an option.
pub const PAGE_SIZE: usize = 4096;
pub(crate) const HEADER: usize = 40;
/// Largest leaf cell. Four fit in a page, so a split always makes enough room.
pub(crate) const MAX_CELL: usize = 1000;
/// Room that the largest internal cell takes, with its slot.
pub(crate) const MAX_INTERNAL: usize = INTERNAL_PREFIX + MAX_KEY + SLOT;
/// Pages that each bitmap page describes, itself included.
pub(crate) const BITMAP_PAGES: u64 = ((PAGE_SIZE - HEADER) * 8) as u64;

const SLOT: usize = 2;
const LEAF_PREFIX: usize = 6;
const INTERNAL_PREFIX: usize = 10;
const OVERFLOW_FLAG: u32 = 1 << 31;
const IDENTITY: usize = 16;
const REFERENCE: usize = 8 + IDENTITY;
const OVERFLOW_DATA: usize = HEADER + IDENTITY;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub(crate) enum Kind {
    /// Never used, or not written yet.
    Free = 0,
    Leaf = 1,
    Internal = 2,
    Overflow = 3,
    Bitmap = 4,
}

/// Tells values outside the leaf apart. Not used twice in a database.
pub(crate) type Identity = u128;

/// Where a value that does not fit in the leaf is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct Reference {
    pub len: usize,
    pub page: PageId,
    pub identity: Identity,
}

pub(crate) enum Value<'a> {
    Inline(&'a [u8]),
    Overflow(Reference),
}

#[derive(Clone)]
pub(crate) struct Page(Box<[u8; PAGE_SIZE]>);

impl Page {
    pub fn new(kind: Kind, id: PageId, level: u8) -> Self {
        let mut page = Page(Box::new([0; PAGE_SIZE]));
        page.0[4] = kind as u8;
        page.0[5] = level;
        page.put(8, id.to_le_bytes());
        page.put(24, (PAGE_SIZE as u16).to_le_bytes());
        page
    }

    pub fn zeroed() -> Self {
        Page(Box::new([0; PAGE_SIZE]))
    }

    pub fn bytes(&self) -> &[u8; PAGE_SIZE] {
        &self.0
    }

    pub fn bytes_mut(&mut self) -> &mut [u8; PAGE_SIZE] {
        &mut self.0
    }

    fn put<const N: usize>(&mut self, at: usize, bytes: [u8; N]) {
        self.0[at..at + N].copy_from_slice(&bytes);
    }

    fn u16(&self, at: usize) -> usize {
        u16_at(&self.0[..], at)
    }

    pub fn is(&self, kind: Kind) -> bool {
        self.0[4] == kind as u8
    }

    pub fn is_leaf(&self) -> bool {
        self.is(Kind::Leaf)
    }

    pub fn level(&self) -> u8 {
        self.0[5]
    }

    pub fn count(&self) -> usize {
        self.u16(6)
    }

    pub fn id(&self) -> PageId {
        u64_at(&self.0[..], 8)
    }

    pub fn lsn(&self) -> u64 {
        u64_at(&self.0[..], 16)
    }

    pub fn set_lsn(&mut self, lsn: u64) {
        self.put(16, lsn.to_le_bytes());
    }

    fn cells_start(&self) -> usize {
        self.u16(24)
    }

    pub fn link(&self) -> u64 {
        u64_at(&self.0[..], 32)
    }

    pub fn set_link(&mut self, link: u64) {
        self.put(32, link.to_le_bytes());
    }

    pub fn tag(&self) -> u32 {
        u32_at(&self.0[..], 28)
    }

    pub fn set_tag(&mut self, tag: u32) {
        self.put(28, tag.to_le_bytes());
    }

    pub fn checksum(&self) -> u32 {
        crc32fast::hash(&self.0[4..])
    }

    pub fn seal(&mut self) {
        self.put(0, self.checksum().to_le_bytes());
    }

    pub fn is_intact(&self) -> bool {
        self.checksum().to_le_bytes() == self.0[..4]
    }

    /// Checks a page read from disk, so that the methods below cannot go out of
    /// its bounds.
    pub fn check(&self, id: PageId) -> Result<(), &'static str> {
        if !self.is_intact() {
            return Err("checksum mismatch");
        }
        if self.id() != id {
            return Err("this is another page");
        }
        self.check_structure()
    }

    pub fn check_structure(&self) -> Result<(), &'static str> {
        const BAD: Result<(), &str> = Err("invalid page structure");
        if self.is(Kind::Overflow) {
            let ids = self.count() * 8;
            return if OVERFLOW_DATA + ids <= PAGE_SIZE {
                Ok(())
            } else {
                BAD
            };
        }
        if self.is(Kind::Bitmap) || self.is(Kind::Free) {
            return Ok(());
        }
        let (prefix, leveled) = if self.is_leaf() {
            (LEAF_PREFIX, self.level() == 0)
        } else if self.is(Kind::Internal) {
            (INTERNAL_PREFIX, self.level() > 0)
        } else {
            return BAD;
        };
        let start = self.cells_start();
        if !leveled || start > PAGE_SIZE || HEADER + self.count() * SLOT > start {
            return BAD;
        }
        let mut cells = Vec::with_capacity(self.count());
        for i in 0..self.count() {
            let at = self.slot(i);
            if at < start || at + prefix > PAGE_SIZE || at + self.cell_len(at) > PAGE_SIZE {
                return BAD;
            }
            cells.push((at, at + self.cell_len(at)));
        }
        cells.sort_unstable();
        let overlap = cells.windows(2).any(|pair| pair[1].0 < pair[0].1);
        if overlap { BAD } else { Ok(()) }
    }

    fn slot(&self, i: usize) -> usize {
        self.u16(HEADER + i * SLOT)
    }

    fn cell_len(&self, at: usize) -> usize {
        let key = self.u16(at);
        if self.is_leaf() {
            let value = u32_at(&self.0[..], at + 2);
            let stored = if value & OVERFLOW_FLAG != 0 {
                REFERENCE
            } else {
                value as usize
            };
            LEAF_PREFIX + key + stored
        } else {
            INTERNAL_PREFIX + key
        }
    }

    pub fn cell(&self, i: usize) -> &[u8] {
        let at = self.slot(i);
        &self.0[at..at + self.cell_len(at)]
    }

    pub fn key(&self, i: usize) -> &[u8] {
        let prefix = if self.is_leaf() {
            LEAF_PREFIX
        } else {
            INTERNAL_PREFIX
        };
        let at = self.slot(i);
        &self.0[at + prefix..at + prefix + self.u16(at)]
    }

    /// Position of `key`, or where it would go.
    pub fn find(&self, key: &[u8]) -> Result<usize, usize> {
        let (mut low, mut high) = (0, self.count());
        while low < high {
            let middle = (low + high) / 2;
            match self.key(middle).cmp(key) {
                std::cmp::Ordering::Equal => return Ok(middle),
                std::cmp::Ordering::Less => low = middle + 1,
                std::cmp::Ordering::Greater => high = middle,
            }
        }
        Err(low)
    }

    pub fn value(&self, i: usize) -> Value<'_> {
        let cell = self.cell(i);
        let len = u32_at(cell, 2);
        let stored = &cell[LEAF_PREFIX + u16_at(cell, 0)..];
        if len & OVERFLOW_FLAG == 0 {
            return Value::Inline(stored);
        }
        Value::Overflow(Reference {
            len: (len & !OVERFLOW_FLAG) as usize,
            page: u64_at(stored, 0),
            identity: u128_at(stored, 8),
        })
    }

    /// Index of the child that has `key`. There is one more child than cells.
    pub fn child_index(&self, key: &[u8]) -> usize {
        match self.find(key) {
            Ok(i) => i + 1,
            Err(i) => i,
        }
    }

    pub fn child(&self, index: usize) -> PageId {
        match index.checked_sub(1) {
            None => self.link(),
            Some(i) => u64_at(self.cell(i), 2),
        }
    }

    pub fn remove_child(&mut self, index: usize) {
        if index == 0 {
            self.set_link(self.child(1));
        }
        self.remove_cell(index.saturating_sub(1));
    }

    /// Free bytes, counting the ones left behind by removed cells.
    pub fn free_space(&self) -> usize {
        let used: usize = (0..self.count()).map(|i| self.cell(i).len() + SLOT).sum();
        PAGE_SIZE - HEADER - used
    }

    /// Inserts a cell. Returns false, changing nothing, if there is no room.
    #[must_use]
    pub fn insert_cell(&mut self, i: usize, cell: &[u8]) -> bool {
        let slots_end = HEADER + self.count() * SLOT;
        if self.cells_start() - slots_end < cell.len() + SLOT {
            if self.free_space() < cell.len() + SLOT {
                return false;
            }
            let cells: Vec<&[u8]> = (0..self.count()).map(|i| self.cell(i)).collect();
            *self = self.rebuilt(self.id(), &cells);
        }
        let at = self.cells_start() - cell.len();
        self.0[at..at + cell.len()].copy_from_slice(cell);
        let slot = HEADER + i * SLOT;
        self.0.copy_within(slot..slots_end, slot + SLOT);
        self.put(slot, (at as u16).to_le_bytes());
        self.put(6, (self.count() as u16 + 1).to_le_bytes());
        self.put(24, (at as u16).to_le_bytes());
        true
    }

    /// Replaces a value inside a leaf by another of the same size, in place.
    pub fn set_inline(&mut self, i: usize, value: &[u8]) {
        let at = self.slot(i);
        let end = at + self.cell_len(at);
        self.0[end - value.len()..end].copy_from_slice(value);
    }

    pub fn remove_cell(&mut self, i: usize) {
        let slot = HEADER + i * SLOT;
        let slots_end = HEADER + self.count() * SLOT;
        self.0.copy_within(slot + SLOT..slots_end, slot);
        self.put(6, (self.count() as u16 - 1).to_le_bytes());
    }

    /// Page of the same kind and level with other cells, which must fit.
    pub fn rebuilt(&self, id: PageId, cells: &[&[u8]]) -> Page {
        let mut page = Page::zeroed();
        page.0[4] = self.0[4];
        page.0[5] = self.0[5];
        page.put(8, id.to_le_bytes());
        page.set_lsn(self.lsn());
        page.set_link(self.link());
        let mut at = PAGE_SIZE;
        for (i, cell) in cells.iter().enumerate() {
            at -= cell.len();
            page.0[at..at + cell.len()].copy_from_slice(cell);
            page.put(HEADER + i * SLOT, (at as u16).to_le_bytes());
        }
        page.put(6, (cells.len() as u16).to_le_bytes());
        page.put(24, (at as u16).to_le_bytes());
        page
    }

    /// First free page at or after `from`, relative to this bitmap.
    pub fn first_clear(&self, from: usize) -> Option<usize> {
        let bits = &self.0[HEADER..];
        let byte = (from / 8..bits.len()).find(|&i| bits[i] != u8::MAX)?;
        Some(byte * 8 + bits[byte].trailing_ones() as usize)
    }

    pub fn bit(&self, i: usize) -> bool {
        self.0[HEADER + i / 8] & (1 << (i % 8)) != 0
    }

    pub fn flip_bit(&mut self, i: usize) {
        self.0[HEADER + i / 8] ^= 1 << (i % 8);
    }

    pub fn identity(&self) -> Identity {
        u128_at(&self.0[..], HEADER)
    }

    /// Numbers of the other pages of a value, in its first page.
    pub fn overflow_pages(&self) -> Vec<PageId> {
        let at = |i| u64_at(&self.0[..], OVERFLOW_DATA + i * 8);
        (0..self.count()).map(at).collect()
    }

    pub fn overflow_data(&self) -> &[u8] {
        &self.0[OVERFLOW_DATA + self.count() * 8..]
    }
}

/// How many pages a value of `len` bytes takes outside the leaf.
pub(crate) fn overflow_count(len: usize) -> usize {
    let per_page = PAGE_SIZE - OVERFLOW_DATA;
    // The first page also spends 8 bytes for each of the others.
    1 + len.saturating_sub(per_page).div_ceil(per_page - 8)
}

/// Splits a value into the pages `ids`.
pub(crate) fn overflow(ids: &[PageId], identity: Identity, value: &[u8]) -> Vec<Page> {
    let mut rest = value;
    let mut pages = Vec::with_capacity(ids.len());
    for (n, &id) in ids.iter().enumerate() {
        let mut page = Page::new(Kind::Overflow, id, 0);
        page.put(HEADER, identity.to_le_bytes());
        let mut at = OVERFLOW_DATA;
        if n == 0 {
            page.put(6, (ids.len() as u16 - 1).to_le_bytes());
            for other in &ids[1..] {
                page.put(at, other.to_le_bytes());
                at += 8;
            }
        }
        let (data, tail) = rest.split_at(rest.len().min(PAGE_SIZE - at));
        page.0[at..at + data.len()].copy_from_slice(data);
        rest = tail;
        pages.push(page);
    }
    debug_assert!(rest.is_empty());
    pages
}

pub(crate) fn fits_inline(key: &[u8], value: &[u8]) -> bool {
    LEAF_PREFIX + key.len() + value.len() <= MAX_CELL
}

pub(crate) fn leaf_cell(key: &[u8], value: &Value) -> Vec<u8> {
    let mut cell = Vec::with_capacity(MAX_CELL);
    cell.extend_from_slice(&(key.len() as u16).to_le_bytes());
    match value {
        Value::Inline(value) => {
            cell.extend_from_slice(&(value.len() as u32).to_le_bytes());
            cell.extend_from_slice(key);
            cell.extend_from_slice(value);
        }
        Value::Overflow(r) => {
            cell.extend_from_slice(&(r.len as u32 | OVERFLOW_FLAG).to_le_bytes());
            cell.extend_from_slice(key);
            cell.extend_from_slice(&r.page.to_le_bytes());
            cell.extend_from_slice(&r.identity.to_le_bytes());
        }
    }
    cell
}

pub(crate) fn internal_cell(key: &[u8], child: PageId) -> Vec<u8> {
    let mut cell = Vec::with_capacity(INTERNAL_PREFIX + key.len());
    cell.extend_from_slice(&(key.len() as u16).to_le_bytes());
    cell.extend_from_slice(&child.to_le_bytes());
    cell.extend_from_slice(key);
    cell
}

/// The page did not have room for `cell` at position `i`, so its cells go to two.
///
/// Returns the pages and the first key of the right one. The left page keeps the
/// number of the original.
pub(crate) fn split(page: &Page, i: usize, cell: &[u8], right: PageId) -> (Page, Page, Vec<u8>) {
    let mut cells: Vec<&[u8]> = (0..page.count()).map(|i| page.cell(i)).collect();
    cells.insert(i, cell);
    let last = cells.len() - 1;
    let at = if page.is_leaf() && i == last {
        // Keys often arrive in order. This leaves full pages behind.
        last
    } else {
        let total: usize = cells.iter().map(|c| c.len() + SLOT).sum();
        let mut left = 0;
        let half = cells.iter().position(|c| {
            left += c.len() + SLOT;
            left >= total / 2
        });
        half.map_or(last, |i| i + 1).clamp(1, last)
    };
    let left_page = page.rebuilt(page.id(), &cells[..at]);
    if page.is_leaf() {
        let key = |c: &[u8]| c[LEAF_PREFIX..LEAF_PREFIX + u16_at(c, 0)].to_vec();
        let (before, mut first) = (key(cells[at - 1]), key(cells[at]));
        // The shortest key that still separates the two pages.
        let common = before.iter().zip(&first).take_while(|(a, b)| a == b);
        first.truncate(common.count() + 1);
        return (left_page, page.rebuilt(right, &cells[at..]), first);
    }
    // The cell in the middle moves up, and its child is the leftmost on the right.
    let mut right_page = page.rebuilt(right, &cells[at + 1..]);
    right_page.set_link(u64_at(cells[at], 2));
    (left_page, right_page, cells[at][INTERNAL_PREFIX..].to_vec())
}

fn u16_at(b: &[u8], at: usize) -> usize {
    u16::from_le_bytes([b[at], b[at + 1]]).into()
}

fn u32_at(b: &[u8], at: usize) -> u32 {
    let mut bytes = [0; 4];
    bytes.copy_from_slice(&b[at..at + 4]);
    u32::from_le_bytes(bytes)
}

fn u128_at(b: &[u8], at: usize) -> u128 {
    u128::from(u64_at(b, at)) | u128::from(u64_at(b, at + 8)) << 64
}

fn u64_at(b: &[u8], at: usize) -> u64 {
    let mut bytes = [0; 8];
    bytes.copy_from_slice(&b[at..at + 8]);
    u64::from_le_bytes(bytes)
}

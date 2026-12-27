//! Which pages of the data file are in use.
//!
//! Page `i * BITMAP_PAGES` is a bitmap for itself and the pages after it. The
//! allocator is a single lock, taken after every tree latch and never held during
//! I/O. Only operations that add or free pages use it.

use std::sync::{Mutex, MutexGuard};

use noether_wal::Dir;

use crate::error::{Error, corrupt};
use crate::page::{BITMAP_PAGES, Kind, Page, PageId};
use crate::pager::{Attempt, Change, Pager, Write, lock};

/// Number of the first bitmap that may have a free page.
#[derive(Default)]
pub(crate) struct Allocator(Mutex<u64>);

/// Changes to the bitmaps made by one operation.
pub(crate) struct Allocation<'a, D: Dir> {
    pager: &'a Pager<D>,
    first: MutexGuard<'a, u64>,
    bitmaps: Vec<(u64, Write<'a>, Page)>,
    /// Pages taken and freed, without the bitmaps.
    pub taken: u64,
    pub freed: u64,
}

impl Allocator {
    pub fn begin<'a, D: Dir>(&'a self, pager: &'a Pager<D>) -> Allocation<'a, D> {
        Allocation {
            pager,
            first: lock(&self.0),
            bitmaps: Vec::new(),
            taken: 0,
            freed: 0,
        }
    }
}

impl<'a, D: Dir> Allocation<'a, D> {
    /// Index in `bitmaps` of the bitmap number `n`, which must exist.
    fn bitmap(&mut self, n: u64) -> Attempt<usize> {
        if let Some(i) = self.bitmaps.iter().position(|b| b.0 == n) {
            return Ok(i);
        }
        let slot = self.pager.write(n * BITMAP_PAGES)?;
        if !slot.page.is(Kind::Bitmap) {
            return Err(corrupt(n * BITMAP_PAGES, "not a bitmap page").into());
        }
        let page = slot.page.clone();
        self.bitmaps.push((n, slot, page));
        Ok(self.bitmaps.len() - 1)
    }

    /// Takes a free page. Its latch is part of the result.
    pub fn take(&mut self) -> Attempt<(PageId, Write<'a>)> {
        let zero = self.bitmap(0)?;
        let mut n = *self.first;
        loop {
            if n >= self.bitmaps[zero].2.link() {
                self.add_bitmap(zero, n)?;
            }
            let i = self.bitmap(n)?;
            if let Some(bit) = self.bitmaps[i].2.first_clear(0) {
                let id = n * BITMAP_PAGES + bit as u64;
                let slot = self.pager.fresh(id)?;
                self.bitmaps[i].2.flip_bit(bit);
                self.taken += 1;
                return Ok((id, slot));
            }
            n += 1;
        }
    }

    fn add_bitmap(&mut self, zero: usize, n: u64) -> Attempt<()> {
        let id = n * BITMAP_PAGES;
        let slot = self.pager.fresh(id)?;
        let mut page = Page::new(Kind::Bitmap, id, 0);
        page.flip_bit(0);
        self.bitmaps.push((n, slot, page));
        self.bitmaps[zero].2.set_link(n + 1);
        Ok(())
    }

    /// Frees a page. Call it after every [`Allocation::take`] of the operation.
    pub fn free(&mut self, id: PageId) -> Attempt<()> {
        let (n, bit) = (id / BITMAP_PAGES, (id % BITMAP_PAGES) as usize);
        let zero = self.bitmap(0)?;
        if bit == 0 || n >= self.bitmaps[zero].2.link() {
            return Err(corrupt(id, "reference to an impossible page").into());
        }
        let i = self.bitmap(n)?;
        let bitmap = &mut self.bitmaps[i].2;
        if !bitmap.bit(bit) {
            return Err(corrupt(id, "page in use is marked as free").into());
        }
        bitmap.flip_bit(bit);
        self.freed += 1;
        Ok(())
    }

    /// Commits the operation, bitmaps included.
    pub fn commit(mut self, mut changes: Vec<Change<'a>>) -> Attempt<u64> {
        let mut first = *self.first;
        // Only bitmaps seen from the first one on can be known to be full.
        let mut seen: Vec<_> = self.bitmaps.iter().map(|b| (b.0, &b.2)).collect();
        seen.sort_unstable_by_key(|b| b.0);
        for (n, page) in seen {
            let has_room = page.first_clear(0).is_some();
            if n < first && has_room {
                first = n;
            } else if n == first && !has_room {
                first = n + 1;
            }
            if n == first {
                break;
            }
        }
        for (_, slot, page) in self.bitmaps.drain(..) {
            changes.push(Change { slot, page });
        }
        let lsn = self.pager.commit(changes)?;
        *self.first = first;
        Ok(lsn)
    }
}

/// Pages of a new data file: the first bitmap and an empty catalog.
pub(crate) fn initial_pages(catalog: PageId, tag: u32) -> [Page; 2] {
    let mut bitmap = Page::new(Kind::Bitmap, 0, 0);
    bitmap.flip_bit(0);
    bitmap.flip_bit(catalog as usize);
    bitmap.set_link(1);
    bitmap.set_tag(tag);
    [bitmap, Page::new(Kind::Leaf, catalog, 0)]
}

/// Compares the bitmaps with the pages that are really in use, in order.
///
/// Returns how many pages are marked as in use without being so.
pub(crate) fn compare<D: Dir>(pager: &Pager<D>, used: &[PageId]) -> Result<u64, Error> {
    if let Some(twice) = used.windows(2).find(|w| w[0] == w[1]) {
        return Err(corrupt(twice[0], "page used twice"));
    }
    let count = pager.run(|| Ok(pager.read(0)?.page.link()))?;
    let mut used = used.iter().copied().peekable();
    let mut unused = 0;
    for n in 0..count {
        let bitmap = pager.run(|| Ok(pager.read(n * BITMAP_PAGES)?.page.clone()))?;
        for bit in 0..BITMAP_PAGES {
            let id = n * BITMAP_PAGES + bit;
            let in_use = used.next_if_eq(&id).is_some() || bit == 0;
            match (in_use, bitmap.bit(bit as usize)) {
                (true, false) => return Err(corrupt(id, "page in use is marked as free")),
                (false, true) => unused += 1,
                _ => {}
            }
        }
    }
    match used.next() {
        Some(id) => Err(corrupt(id, "reference to an impossible page")),
        None => Ok(unused),
    }
}

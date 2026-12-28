//! Log records. Each one has every page change of an operation.
//!
//! ```text
//! version (1), then for each page:
//!   page number (8), kind (1)
//!   kind 0: the whole page
//!   kind 1: LSN before the change (8), number of ranges (2),
//!           and for each range: offset (2), length (2), bytes
//! ```
//!
//! The checksum and LSN of the page are not part of the changes: the LSN is the
//! position of the record, and the checksum is made when the page goes to disk.

use crate::page::{PAGE_SIZE, Page, PageId};

const VERSION: u8 = 1;
const IMAGE: u8 = 0;
const DELTA: u8 = 1;
/// Equal bytes shorter than this do not split a range.
const GAP: usize = 8;

pub(crate) enum Change<'a> {
    Image(&'a [u8; PAGE_SIZE]),
    Delta { before: u64, ranges: &'a [u8] },
}

pub(crate) fn start() -> Vec<u8> {
    vec![VERSION]
}

/// Adds the change from `old` to `new`, as a whole page if `image` or if smaller.
pub(crate) fn push(record: &mut Vec<u8>, old: &Page, new: &Page, image: bool) {
    record.extend_from_slice(&new.id().to_le_bytes());
    let start = record.len();
    if !image {
        record.push(DELTA);
        record.extend_from_slice(&old.lsn().to_le_bytes());
        push_ranges(record, old.bytes(), new.bytes());
        if record.len() - start <= PAGE_SIZE {
            return;
        }
        record.truncate(start);
    }
    record.push(IMAGE);
    record.extend_from_slice(new.bytes());
}

fn push_ranges(record: &mut Vec<u8>, old: &[u8; PAGE_SIZE], new: &[u8; PAGE_SIZE]) {
    let count_at = record.len();
    record.extend_from_slice(&[0; 2]);
    let mut count = 0u16;
    let mut at = 4;
    while let Some(first) = next_difference(old, new, at) {
        let mut end = first + 1;
        while let Some(next) = next_difference(old, new, end) {
            if next - end >= GAP {
                break;
            }
            end = next + 1;
        }
        record.extend_from_slice(&(first as u16).to_le_bytes());
        record.extend_from_slice(&((end - first) as u16).to_le_bytes());
        record.extend_from_slice(&new[first..end]);
        count += 1;
        at = end;
    }
    record[count_at..count_at + 2].copy_from_slice(&count.to_le_bytes());
}

fn next_difference(old: &[u8; PAGE_SIZE], new: &[u8; PAGE_SIZE], from: usize) -> Option<usize> {
    let mut at = from;
    while at < PAGE_SIZE {
        if (16..24).contains(&at) {
            at = 24;
        }
        if at.is_multiple_of(GAP) && old[at..at + GAP] == new[at..at + GAP] {
            at += GAP;
        } else if old[at] == new[at] {
            at += 1;
        } else {
            return Some(at);
        }
    }
    None
}

/// Whether this code knows the format of the record. The version is the first byte in
/// every one of them.
pub(crate) fn is_known(record: &[u8]) -> bool {
    record.first() == Some(&VERSION)
}

/// Calls `visit` with each change. Returns `None` if the record is malformed.
pub(crate) fn read<E>(
    record: &[u8],
    mut visit: impl FnMut(PageId, Change) -> Result<(), E>,
) -> Option<Result<(), E>> {
    let mut rest = record.strip_prefix(&[VERSION])?;
    while !rest.is_empty() {
        let page = u64::from_le_bytes(*take(&mut rest)?);
        let [kind] = *take(&mut rest)?;
        let change = match kind {
            IMAGE => Change::Image(take(&mut rest)?),
            DELTA => {
                let before = u64::from_le_bytes(*take(&mut rest)?);
                let all = rest;
                let count = u16::from_le_bytes(*take(&mut rest)?);
                for _ in 0..count {
                    take_range(&mut rest)?;
                }
                let ranges = &all[..all.len() - rest.len()];
                Change::Delta { before, ranges }
            }
            _ => return None,
        };
        if let Err(e) = visit(page, change) {
            return Some(Err(e));
        }
    }
    Some(Ok(()))
}

/// Applies the ranges of a [`Change::Delta`].
pub(crate) fn apply(page: &mut Page, mut ranges: &[u8]) {
    let _: Option<&[u8; 2]> = take(&mut ranges);
    while let Some((at, bytes)) = take_range(&mut ranges) {
        page.bytes_mut()[at..at + bytes.len()].copy_from_slice(bytes);
    }
}

fn take_range<'a>(rest: &mut &'a [u8]) -> Option<(usize, &'a [u8])> {
    let at = usize::from(u16::from_le_bytes(*take(rest)?));
    let len = usize::from(u16::from_le_bytes(*take(rest)?));
    let (bytes, tail) = rest.split_at_checked(len)?;
    *rest = tail;
    (at + len <= PAGE_SIZE).then_some((at, bytes))
}

fn take<'a, const N: usize>(rest: &mut &'a [u8]) -> Option<&'a [u8; N]> {
    let (bytes, tail) = rest.split_first_chunk()?;
    *rest = tail;
    Some(bytes)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::page::Kind;

    #[test]
    fn a_delta_rebuilds_the_page() {
        let mut old = Page::new(Kind::Leaf, 7, 0);
        old.set_lsn(5);
        for at in [4, 15, 16, 23, 24, 100, 105, 120, 4095] {
            let mut new = old.clone();
            new.bytes_mut()[at] ^= 1;
            new.bytes_mut()[2000..2100].fill(9);
            let mut record = start();
            push(&mut record, &old, &new, false);
            assert!(record.len() < 300);
            let mut rebuilt = old.clone();
            read(&record, |page, change| {
                let Change::Delta { before, ranges } = change else {
                    return Err("not a delta");
                };
                // The page number is only a label here, even when it changes.
                assert_eq!((page, before), (new.id(), 5));
                apply(&mut rebuilt, ranges);
                Ok(())
            })
            .unwrap()
            .unwrap();
            new.set_lsn(5);
            assert_eq!(rebuilt.bytes(), new.bytes(), "byte {at}");
        }
    }

    #[test]
    fn malformed_records_are_refused() {
        let old = Page::new(Kind::Leaf, 7, 0);
        let mut new = old.clone();
        new.bytes_mut()[500..600].fill(3);
        for image in [false, true] {
            let mut record = start();
            push(&mut record, &old, &new, image);
            for cut in 2..record.len() {
                assert!(read(&record[..cut], |_, _| Ok::<_, ()>(())).is_none());
            }
        }
        assert!(read(&[9], |_, _| Ok::<_, ()>(())).is_none());
    }
}

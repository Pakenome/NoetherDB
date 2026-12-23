//! Compares the database with a `BTreeMap`, also after crashes and reopening.

#[path = "../../shannon-wal/tests/common/mod.rs"]
mod common;

use std::collections::BTreeMap;
use std::ops::Bound;

use common::{Disk, Rng};
use proptest::prelude::*;
use shannon_storage::{Db, Options};

type Model = BTreeMap<Vec<u8>, Vec<u8>>;

fn options() -> Options {
    let mut options = Options::default();
    options.cache_pages = 256;
    options.max_log_size = 1 << 20;
    options
}

fn open(disks: &(Disk, Disk)) -> Db<Disk> {
    Db::open_in(disks.0.clone(), disks.1.clone(), options()).unwrap()
}

fn as_slice(bound: &Bound<Vec<u8>>) -> Bound<&[u8]> {
    bound.as_ref().map(|key| &key[..])
}

/// Whole contents, read in pieces of `limit`.
fn contents(db: &Db<Disk>, limit: usize) -> Model {
    let space = db.namespace(b"test").unwrap().unwrap();
    let mut all = Model::new();
    let mut from = Bound::Unbounded;
    loop {
        let start = as_slice(&from);
        let scan = space
            .range_scan(start, Bound::Unbounded, limit, 100_000)
            .unwrap();
        assert!(scan.items.is_sorted_by(|a, b| a.0 < b.0));
        let last = scan.items.last().map(|item| item.0.clone());
        for (key, value) in scan.items {
            assert!(all.insert(key, value).is_none(), "key returned twice");
        }
        match last {
            Some(last) if scan.more => from = Bound::Excluded(last),
            _ => return all,
        }
    }
}

#[derive(Clone, Debug)]
enum Step {
    Put(Vec<u8>, usize),
    Delete(Vec<u8>),
    /// Removes every key that starts with this byte.
    Clear(u8),
    /// Many keys in order, or in reverse order.
    Fill(u8, bool, usize),
    Scan(Bound<Vec<u8>>, Bound<Vec<u8>>, usize),
    Checkpoint,
    Close,
    Crash(u64),
}

/// Few different keys, so that steps meet, and some very long ones.
fn key() -> impl Strategy<Value = Vec<u8>> {
    (
        0u8..4,
        0u8..60,
        prop_oneof![8 => Just(0usize), 1 => 200usize..510],
    )
        .prop_map(|(first, second, more)| {
            let mut key = vec![first, second];
            key.resize(2 + more, second);
            key
        })
}

fn bound() -> impl Strategy<Value = Bound<Vec<u8>>> {
    prop_oneof![
        Just(Bound::Unbounded),
        key().prop_map(Bound::Included),
        key().prop_map(Bound::Excluded),
    ]
}

fn step() -> impl Strategy<Value = Step> {
    let size = prop_oneof![6 => 0usize..1100, 1 => 1100usize..=65536, 1 => Just(65536usize)];
    let fill = (0u8..4, any::<bool>(), 0usize..900);
    prop_oneof![
        20 => (key(), size).prop_map(|(k, n)| Step::Put(k, n)),
        8 => key().prop_map(Step::Delete),
        1 => (0u8..4).prop_map(Step::Clear),
        2 => fill.prop_map(|(first, up, n)| Step::Fill(first, up, n)),
        4 => (bound(), bound(), 1usize..50).prop_map(|(a, b, n)| Step::Scan(a, b, n)),
        1 => Just(Step::Checkpoint),
        1 => Just(Step::Close),
        2 => any::<u64>().prop_map(Step::Crash),
    ]
}

fn run(steps: Vec<Step>) {
    let mut disks = (Disk::default(), Disk::default());
    let mut db = open(&disks);
    db.create_namespace(b"test").unwrap();
    db.create_namespace(b"other")
        .unwrap()
        .put(b"\0", b"mine")
        .unwrap();
    let mut model = Model::new();
    for (i, step) in steps.into_iter().enumerate() {
        let space = db.namespace(b"test").unwrap().unwrap();
        match step {
            Step::Put(key, len) => {
                let value: Vec<u8> = (0..len).map(|at| (at / 7 + i) as u8).collect();
                space.put(&key, &value).unwrap();
                assert_eq!(space.get(&key).unwrap().as_ref(), Some(&value));
                model.insert(key, value);
            }
            Step::Delete(key) => {
                space.delete(&key).unwrap();
                assert_eq!(space.get(&key).unwrap(), None);
                model.remove(&key);
            }
            Step::Clear(first) => {
                let keys: Vec<_> = model.keys().filter(|k| k[0] == first).cloned().collect();
                for key in keys {
                    space.delete(&key).unwrap();
                    model.remove(&key);
                }
            }
            Step::Fill(first, up, len) => {
                for n in 0..60u8 {
                    let key = vec![first, if up { n } else { 59 - n }, 1];
                    space.put(&key, &vec![n; len]).unwrap();
                    model.insert(key, vec![n; len]);
                }
            }
            Step::Scan(start, end, limit) => {
                let bounds = (as_slice(&start), as_slice(&end));
                let scan = space
                    .range_scan(bounds.0, bounds.1, limit, usize::MAX)
                    .unwrap();
                let inside = |key: &[u8]| std::ops::RangeBounds::contains(&bounds, key);
                let mut expected = model.iter().filter(|(k, _)| inside(k));
                for (key, value) in &scan.items {
                    assert_eq!(expected.next(), Some((key, value)));
                }
                assert_eq!(expected.next().is_some(), scan.more);
                assert!(scan.items.len() <= limit);
            }
            Step::Checkpoint => db.checkpoint().unwrap(),
            Step::Close => {
                db.close().unwrap();
                db = open(&disks);
                assert_eq!(contents(&db, 1000), model);
            }
            Step::Crash(seed) => {
                let mut rng = Rng(seed);
                let crashed = (disks.0.crash(&mut rng), disks.1.crash(&mut rng));
                drop(db);
                disks = crashed;
                if rng.coin() {
                    // The power goes out again during recovery.
                    drop(open(&disks));
                    disks = (disks.0.crash(&mut rng), disks.1.crash(&mut rng));
                }
                db = open(&disks);
                assert_eq!(contents(&db, 1000), model);
            }
        }
    }
    assert_eq!(contents(&db, 7), model);
    let other = db.namespace(b"other").unwrap().unwrap();
    assert_eq!(other.get(b"\0").unwrap().as_deref(), Some(&b"mine"[..]));
    let report = db.verify().unwrap();
    assert_eq!((report.keys, report.leaked), (model.len() as u64 + 1, 0));
}

proptest! {
    #![proptest_config(ProptestConfig { failure_persistence: None, ..ProptestConfig::with_cases(96) })]

    #[test]
    fn behaves_like_an_ordered_map(steps in prop::collection::vec(step(), 1..120)) {
        run(steps);
    }
}

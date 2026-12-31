//! The disk that the other tests use, for the failures that are hard to notice there.

mod common;

use std::collections::BTreeMap;
use std::sync::Barrier;
use std::sync::atomic::{AtomicBool, Ordering::SeqCst};
use std::thread;

use common::{Disk, Rng};
use noether_wal::{Dir, LogFile};

fn read(file: &impl LogFile, len: usize) -> std::io::Result<Vec<u8>> {
    let mut bytes = vec![0; len];
    file.read_exact_at(&mut bytes, 0).map(|()| bytes)
}

fn file(disk: &Disk) -> impl LogFile + use<> {
    let file = disk.create("a").unwrap();
    file.write_all_at(&[1; 2000], 0).unwrap();
    file.sync().unwrap();
    disk.sync().unwrap();
    file
}

#[test]
fn reads_fail_until_it_is_healed() {
    let disk = Disk::default();
    let file = file(&disk);
    disk.fail_read_after(2);
    assert!(read(&file, 9).is_ok() && read(&file, 9).is_ok());
    assert!(read(&file, 9).is_err() && read(&file, 9).is_err());
    assert_eq!(disk.failures(), 2);
    disk.heal();
    assert!(read(&file, 9).is_ok());
    assert_eq!(disk.failures(), 0);
}

#[test]
fn damage_reaches_what_is_open_and_what_is_durable() {
    let disk = Disk::default();
    let file = file(&disk);
    disk.damage("a", 100, |byte| byte ^ 0x80, 3);
    // Past the end, there is nothing to change.
    disk.damage("a", 1999, |_| 7, 50);
    for bytes in [
        read(&file, 2000).unwrap(),
        disk.crash(&mut Rng(1)).contents("a"),
    ] {
        assert_eq!(bytes[99..104], [1, 0x81, 0x81, 0x81, 1]);
        assert_eq!((bytes.len(), bytes[1998], bytes[1999]), (2000, 1, 7));
    }
}

#[test]
fn the_power_goes_out_for_both_disks_at_one_write() {
    let mut seen = std::collections::BTreeSet::new();
    for seed in 0..50 {
        let (one, other) = <(Disk, Disk)>::default();
        other.join(&one);
        let files = (file(&one), file(&other));
        one.cut_power_at_write(1);
        files.0.write_all_at(&[2; 512], 0).unwrap();
        files.1.write_all_at(&[3; 1024], 0).unwrap_err();
        assert!(one.is_off() && other.is_off());
        assert!(files.0.sync().is_err() && read(&files.0, 1).is_err());
        assert!(one.list().is_err() && one.free_space().is_err());
        let mut rng = Rng(seed);
        let after = one.crash_both(&other, &mut rng);
        assert!(!after.0.is_off() && !after.1.is_off());
        let bytes = after.1.contents("a");
        // Each sector arrived whole or not at all.
        let sectors = [&bytes[..512], &bytes[512..1024]];
        assert!(sectors.iter().all(|s| s.iter().all(|byte| *byte == s[0])));
        seen.insert((sectors[0][0], sectors[1][0], after.0.contents("a")[0]));
    }
    assert_eq!(seen.len(), 8);
}

#[test]
fn the_power_goes_out_before_a_sync() {
    let disk = Disk::default();
    let file = file(&disk);
    disk.cut_power_at_sync(0);
    file.write_all_at(&[2; 512], 0).unwrap();
    file.sync().unwrap_err();
    let first = |seed| disk.crash(&mut Rng(seed)).contents("a")[0];
    let seen: std::collections::BTreeSet<_> = (0..20).map(first).collect();
    assert_eq!(seen, [1, 2].into());
}

/// The crash starts in the middle of a write, and the sync comes right after it. In this
/// order, the crash always finds the write on its way.
#[test]
fn a_crash_finds_a_write_on_its_way() {
    let mut seen = std::collections::BTreeSet::new();
    for seed in 0..50 {
        let disk = Disk::default();
        let file = file(&disk);
        disk.hold_write();
        let (could_start, after) = thread::scope(|scope| {
            scope.spawn(|| {
                file.write_all_at(&[2; 1024], 0).unwrap();
                file.sync().unwrap();
            });
            disk.wait_for_held_write();
            let could_start = !disk.is_busy();
            let crash = scope.spawn(|| disk.crash(&mut Rng(seed)));
            while !disk.is_busy() {
                thread::yield_now();
            }
            // The crash waits for the write, and the sync for the crash.
            disk.release_write();
            (could_start, crash.join().unwrap())
        });
        assert!(could_start, "the write does not let the crash start");
        let bytes = after.contents("a");
        seen.insert((bytes[0], bytes[512]));
        assert_eq!(first_bytes(&disk), [2, 2]);
    }
    // Each sector arrived or not, whatever the other one did.
    assert_eq!(seen, [(1, 1), (1, 2), (2, 1), (2, 2)].into());
}

fn first_bytes(disk: &Disk) -> [u8; 2] {
    let bytes = disk.crash(&mut Rng(1)).contents("a");
    [bytes[0], bytes[512]]
}

/// A sync cuts the power while other threads change files on both disks of the computer.
/// It stays off, and nothing changes from then on.
#[test]
fn the_power_stays_off() {
    type Change = fn(&Disk, u32) -> std::io::Result<()>;
    let changes: [(&str, Change); 5] = [
        ("write", |disk, n| {
            disk.open("a")?.write_all_at(&n.to_le_bytes(), 0)
        }),
        ("set_size", |disk, n| {
            disk.open("a")?.set_size(2000 + u64::from(n % 9))
        }),
        ("create", |disk, n| disk.create(&n.to_string()).map(drop)),
        ("remove", |disk, n| {
            disk.create(&n.to_string())?;
            disk.remove(&n.to_string())
        }),
        ("sync", |disk, n| {
            let file = disk.open("a")?;
            file.write_all_at(&n.to_le_bytes(), 0)?;
            file.sync()?;
            Dir::sync(disk)
        }),
    ];
    let (mut on_again, mut changed) = (BTreeMap::new(), BTreeMap::new());
    for round in 0..500 {
        for (what, change) in changes {
            let (one, other) = <(Disk, Disk)>::default();
            other.join(&one);
            one.start_trace();
            drop((file(&one), file(&other)));
            let last = one.create("last").unwrap();
            let (started, is_cut) = (Barrier::new(3), AtomicBool::new(false));
            let at_cut = thread::scope(|scope| {
                for disk in [&one, &other] {
                    let (started, is_cut) = (&started, &is_cut);
                    scope.spawn(move || {
                        started.wait();
                        let mut after = 0;
                        for n in 0.. {
                            let _ = change(disk, n);
                            after += u32::from(is_cut.load(SeqCst));
                            if after == 20 {
                                return;
                            }
                        }
                    });
                }
                started.wait();
                // At another moment each time.
                (0..round).for_each(|_| std::hint::spin_loop());
                one.cut_power_at_sync(0);
                last.sync().unwrap_err();
                let at_cut = (one.trace(), all_contents(&one), all_contents(&other));
                is_cut.store(true, SeqCst);
                at_cut
            });
            *on_again.entry(what).or_insert(0) += u32::from(!one.is_off());
            let at_end = (one.trace(), all_contents(&one), all_contents(&other));
            *changed.entry(what).or_insert(0) += u32::from(at_cut != at_end);
        }
    }
    let is_right = |counts: &BTreeMap<_, u32>| counts.values().all(|count| *count == 0);
    assert!(
        is_right(&on_again) && is_right(&changed),
        "on again: {on_again:?}, changed: {changed:?}"
    );
}

fn all_contents(disk: &Disk) -> Vec<(String, Vec<u8>)> {
    // At one moment, since files come and go.
    let disk = disk.snapshot();
    let names = disk.names().into_iter();
    names
        .map(|name| (name.clone(), disk.contents(&name)))
        .collect()
}

#[test]
fn the_free_space_is_another_one_each_time() {
    let answers = || {
        let disk = Disk::default();
        let file = file(&disk);
        disk.change_free_space(5, 1000, 5000);
        let answers: Vec<_> = (0..20).map(|_| disk.free_space().unwrap()).collect();
        // The last answer is also what there is.
        let last = answers[19] as usize;
        assert!(file.write_all_at(&vec![0; last + 1], 2000).is_err());
        file.write_all_at(&vec![0; last], 2000).unwrap();
        answers
    };
    let first = answers();
    assert!(first.iter().all(|free| (1000..=5000).contains(free)));
    assert!(first.windows(2).any(|pair| pair[0] < pair[1]));
    assert!(first.windows(2).any(|pair| pair[0] > pair[1]));
    assert_eq!(first, answers());
}

#[test]
fn the_trace_tells_every_change_apart() {
    let trace = |change: fn(&Disk)| {
        let (one, other) = <(Disk, Disk)>::default();
        other.join(&one);
        one.start_trace();
        drop((file(&one), file(&other)));
        change(&other);
        one.trace().unwrap()
    };
    let changes: [fn(&Disk); 8] = [
        |_| {},
        |disk| disk.open("a").unwrap().write_all_at(&[1], 0).unwrap(),
        |disk| disk.open("a").unwrap().write_all_at(&[1], 1).unwrap(),
        |disk| disk.open("a").unwrap().write_all_at(&[1, 0], 0).unwrap(),
        |disk| disk.open("a").unwrap().sync().unwrap(),
        |disk| disk.open("a").unwrap().set_size(1).unwrap(),
        |disk| disk.remove("a").unwrap(),
        |disk| Dir::sync(disk).unwrap(),
    ];
    let traces: std::collections::BTreeSet<_> = changes.map(trace).into();
    assert_eq!(traces.len(), changes.len());
    assert_eq!(trace(changes[3]), trace(changes[3]));
}

//! The disk that the other tests use, for the failures that are hard to notice there.

mod common;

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
        let after = (one.crash(&mut rng), other.crash(&mut rng));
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

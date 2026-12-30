//! The names of the files are part of the format: a segment with another name would not
//! be read.

mod common;

use common::Disk;
use noether_wal::{Error, Lsn, Options, Wal};

#[test]
fn the_names_of_the_segments_never_change() {
    let disk = Disk::default();
    let mut options = Options::default();
    // One batch in each segment.
    options.segment_size = 4096;
    let wal = Wal::open(disk.clone(), [7; 16], Lsn::FIRST, options).unwrap();
    for n in 0..20_u8 {
        wal.wait_durable(wal.append(&[n]).unwrap()).unwrap();
    }
    wal.close().unwrap();
    let names = disk.names();
    // Beyond the decimal digits, in lowercase.
    for name in [
        "0000000000000001.wal",
        "000000000000000a.wal",
        "000000000000000f.wal",
        "0000000000000010.wal",
    ] {
        assert!(names.iter().any(|found| found == name), "{names:?}");
    }
    assert!(names.iter().all(|name| name.len() == 20), "{names:?}");
}

fn open(disk: &Disk) -> Result<Wal<Disk>, Error> {
    Wal::open(disk.clone(), [7; 16], Lsn::FIRST, Options::default())
}

#[test]
fn a_segment_with_another_name_is_refused_without_changes() {
    const RIGHT: &str = "0000000000000001.wal";
    let disk = Disk::default();
    let wal = open(&disk).unwrap();
    wal.wait_durable(wal.append(b"confirmed").unwrap()).unwrap();
    wal.close().unwrap();
    let bytes = disk.contents(RIGHT);
    for name in [
        "0000000000000001 - Copy.wal",
        "0000000000000001 (1).wal",
        "00000000000000001.wal",
        "000000000000001.wal",
        "1.wal",
        "+000000000000001.wal",
        "0000000000000000.wal",
        "000000000000000A.wal",
        "000000000000000g.wal",
        "0000000000000002.WAL",
        "\u{fffd}.wal",
        ".wal",
        "._0000000000000001.WAL",
        "._0000000000000001 - Copy.wal",
        "._._0000000000000001.wal",
        "._0000000000000000.wal",
        "._1.wal",
        "._.wal",
    ] {
        // Alone, even if it is empty, or beside the right one.
        for (beside, bytes) in [(false, &bytes), (false, &vec![]), (true, &bytes)] {
            let disk = Disk::default();
            disk.set_contents(name, bytes.clone());
            if beside {
                disk.set_contents(RIGHT, bytes.clone());
            }
            let names = disk.names();
            let writes = (disk.writes(), disk.syncs());
            match open(&disk).map(drop) {
                Err(Error::UnexpectedName(found)) => assert_eq!(found, name),
                other => panic!("{name}: {other:?}"),
            }
            assert_eq!((disk.writes(), disk.syncs()), writes, "{name}");
            assert_eq!(disk.names(), names);
            assert!(names.iter().all(|name| disk.contents(name) == *bytes));
        }
    }
}

/// The directory also has the file of the lock, and maybe others that are not of the log,
/// such as the ones that macOS can create.
#[test]
fn files_that_do_not_seem_to_be_segments_are_ignored() {
    let disk = Disk::default();
    let ignored = [
        "lock",
        "wal",
        "notes.txt",
        "0000000000000001.wal.txt",
        "._0000000000000001.wal",
        "._00000000000000ff.wal",
    ];
    for name in ignored {
        disk.set_contents(name, vec![1]);
    }
    open(&disk).unwrap().close().unwrap();
    assert!(ignored.iter().all(|name| disk.contents(name) == [1]));
    assert_eq!(disk.names().len(), ignored.len() + 1);
}

/// On Linux a name can have any bytes. macOS and Windows refuse these.
#[cfg(target_os = "linux")]
#[test]
fn a_name_that_is_not_unicode_is_refused_too() {
    use std::os::unix::ffi::OsStrExt;
    let folder = std::env::temp_dir().join(format!("noether-wal-names-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&folder);
    let dir = noether_wal::StdDir::open(&folder).unwrap();
    let name = std::ffi::OsStr::from_bytes(b"0000000000000001\xff.wal");
    std::fs::write(folder.join(name), b"").unwrap();
    let result = Wal::open(dir, [7; 16], Lsn::FIRST, Options::default()).map(drop);
    std::fs::remove_dir_all(&folder).unwrap();
    assert!(
        matches!(result, Err(Error::UnexpectedName(_))),
        "{result:?}"
    );
}

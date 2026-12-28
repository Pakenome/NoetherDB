//! The names of the files are part of the format: a segment with another name would not
//! be read.

mod common;

use common::Disk;
use noether_wal::{Lsn, Options, Wal};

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

//! What the operator is told when the database cannot be opened.

mod common;

use std::fs;

use common::*;

#[test]
fn commands_and_the_server_tell_a_damaged_log() {
    let folder = Folder::new();
    let db = folder.open();
    db.create_namespace(b"secret").unwrap();
    db.close().unwrap();
    let entries = fs::read_dir(folder.0.join("wal")).unwrap();
    let mut paths = entries.map(|entry| entry.unwrap().path());
    let log = paths.find(|path| path.extension().is_some_and(|end| end == "wal"));
    let log = log.unwrap();
    let mut bytes = fs::read(&log).unwrap();
    bytes[70] ^= 1;
    fs::write(&log, &bytes).unwrap();
    for args in [&["list-namespaces"][..], &["--port", "0", "--no-login"]] {
        let shown = run_program(args, &folder.0).err().unwrap();
        // Where it is, and not only that it is damaged.
        assert!(
            shown.contains("data corrupted: log corrupted at segment"),
            "{shown}"
        );
        assert!(
            !shown.contains("another program") && !shown.contains("secret"),
            "{shown}"
        );
    }
    assert!(fs::read(&log).unwrap() == bytes, "it was changed");
}

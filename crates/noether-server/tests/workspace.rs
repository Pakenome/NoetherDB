//! Rules about the packages themselves, which no lint checks.

use std::fs;
use std::path::Path;

/// Cargo does not warn about a package without this, and then nothing forbids `unsafe`
/// in it.
#[test]
fn every_crate_inherits_the_lints_of_the_workspace() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut checked = 0;
    for entry in fs::read_dir(crates).unwrap() {
        let manifest = entry.unwrap().path().join("Cargo.toml");
        if !manifest.exists() {
            continue;
        }
        let text = fs::read_to_string(&manifest).unwrap();
        let mut lines = text.lines().skip_while(|line| line.trim() != "[lints]");
        lines.next();
        let inherits = lines
            .next()
            .is_some_and(|line| line.trim() == "workspace = true");
        assert!(
            inherits,
            "no `[lints]` with `workspace = true` in {manifest:?}"
        );
        checked += 1;
    }
    assert!(checked >= 6, "only {checked} crates found");
}

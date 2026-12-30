//! Rules about the packages themselves, which no lint checks.

use std::fs;
use std::path::Path;

/// Whether the manifest has this line in this section.
fn has_line(manifest: &Path, section: &str, line: &str) -> bool {
    let text = fs::read_to_string(manifest).unwrap();
    let mut lines = text.lines().map(str::trim);
    lines.any(|found| found == section)
        && lines
            .take_while(|found| !found.starts_with('['))
            .any(|found| found == line)
}

/// Every crate gets this from here.
#[test]
fn the_workspace_forbids_unsafe() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../Cargo.toml");
    assert!(
        has_line(&root, "[workspace.lints.rust]", "unsafe_code = \"forbid\""),
        "no `unsafe_code = \"forbid\"` in `[workspace.lints.rust]`"
    );
}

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
        assert!(
            has_line(&manifest, "[lints]", "workspace = true"),
            "no `[lints]` with `workspace = true` in {manifest:?}"
        );
        checked += 1;
    }
    assert!(checked >= 6, "only {checked} crates found");
}

# Contributing

**English** · [Português](CONTRIBUTING.pt-BR.md)

## Running the checks

Install stable Rust with [rustup](https://rustup.rs) and run:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

CI runs them on Linux and Windows. It also runs `cargo audit`, `cargo deny --all-features check` and a short fuzzing of the protocol.

## Opening a PR

1. For large changes, open an issue first.
2. Create a branch from `main`.
3. Include tests and update the affected documents, in English and Portuguese.
4. Open the PR explaining what changed and why. CI must pass before the merge.

Issues and PRs are welcome in either language.

The crates forbid `unsafe`, and [D15](docs/design.md#d15-restricted-unsafe) says what it would take to allow it. Architecture changes must update [docs/design.md](docs/design.md).

Vulnerabilities do not go in issues or PRs: follow [SECURITY.md](SECURITY.md).

## License

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the project shall be licensed under [AGPL-3.0-only](LICENSE), without any additional terms.

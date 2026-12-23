# Contributing

**English** · [Português](CONTRIBUTING.pt-BR.md)

## Running the checks

Install stable Rust with [rustup](https://rustup.rs) and run:

```sh
cargo fmt --all --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```

CI also runs `cargo audit` and `cargo deny check`.

## Opening a PR

1. For large changes, open an issue first.
2. Create a branch from `main`.
3. Include tests and update the affected documents, in English and Portuguese.
4. Open the PR explaining what changed and why. CI must pass before the merge.

Issues and PRs are welcome in either language.

Every `unsafe` block needs a `SAFETY` comment with the justification and the invariant. Architecture changes must update [docs/design.md](docs/design.md).

Vulnerabilities do not go in issues or PRs: follow [SECURITY.md](SECURITY.md).

## License

Unless you explicitly state otherwise, any contribution intentionally submitted for inclusion in the project, as defined in the Apache-2.0 license, shall be dual licensed under MIT OR Apache-2.0, without any additional terms.

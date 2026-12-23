<p align="center">
  <img src="assets/logo.svg" alt="shannon logo" width="200">
</p>

<h1 align="center">shannon</h1>

<p align="center">Ordered key-value database in Rust, focused on low p99 latency and security from the start.</p>

<p align="center"><b>English</b> · <a href="README.pt-BR.md">Português</a></p>

> **Status: under development, do not use in production.**
> Today the repository holds only the workspace skeleton and the design documents. There is no working database yet.

## Documents

- [Design](docs/design.md): architecture decisions and the reasons behind them
- [Threat model](docs/threat-model.md): what we protect and what is out of scope
- [Security](SECURITY.md): how to report a vulnerability
- [Contributing](CONTRIBUTING.md)

## Crates

| Crate | Planned role |
| --- | --- |
| `shannon-storage` | File-backed paged B+ tree with a page cache |
| `shannon-wal` | Write-ahead log with CRC32 and batched fsync |
| `shannon-server` | Binary TCP protocol and TLS via rustls |
| `shannon-bench` | Constant-rate load generator |

## License

Licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

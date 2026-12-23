<p align="center">
  <img src="assets/logo.svg" alt="ShannonDB logo" width="200">
</p>

<h1 align="center">ShannonDB</h1>

<p align="center">Ordered key-value database in Rust, focused on low p99 latency and security from the start.</p>

<p align="center"><b>English</b> · <a href="README.pt-BR.md">Português</a></p>

> **Status: under development, do not use in production.**
> The write-ahead log and the storage are implemented and tested. The server does not exist yet, so nothing can connect to the database.

## Documents

- [Design](docs/design.md): architecture decisions and the reasons behind them
- [Threat model](docs/threat-model.md): what we protect and what is out of scope
- [Security](SECURITY.md): how to report a vulnerability
- [Contributing](CONTRIBUTING.md)

## Crates

| Crate | Role | State |
| --- | --- | --- |
| `shannon-storage` | File-backed paged B+ tree with a page cache | Implemented, with [parts missing](docs/design.md#storage-parts-still-missing) |
| `shannon-wal` | Write-ahead log with CRC32 and batched fsync | Implemented |
| `shannon-server` | Binary TCP protocol and TLS via rustls | Planned |
| `shannon-bench` | Constant-rate load generator | Planned |

## License

Licensed under either [MIT](LICENSE-MIT) or [Apache-2.0](LICENSE-APACHE), at your option.

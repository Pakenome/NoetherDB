<p align="center">
  <img src="assets/logo.svg" alt="NoetherDB logo" width="200">
</p>

<h1 align="center">NoetherDB</h1>

<p align="center">Ordered key-value database in Rust, focused on low p99 latency and security from the start.</p>

<p align="center"><a href="https://pakenome.github.io/NoetherDB/"><b>See how it works on the site</b></a></p>

<p align="center"><a href="https://github.com/Pakenome/NoetherDB/actions/workflows/ci.yml"><img src="https://github.com/Pakenome/NoetherDB/actions/workflows/ci.yml/badge.svg?branch=main" alt="CI status"></a></p>

<p align="center"><b>English</b> · <a href="README.pt-BR.md">Português</a></p>

> **Status: under development, do not use in production.**
> The storage works as a Rust library, and there is a first server with login, that only accepts connections from the same computer. Each user has permissions per namespace. There is no TLS yet. The disk format is frozen: a future version may require converting the databases written in it. That version will include the tool, which does not exist yet, and it has to keep all their contents ([rules and limits](docs/design.md#d17-frozen-disk-format)).

## What works today

- `get`, `put`, `delete` and range scans in key order, with separate namespaces.
- A write is confirmed only after it is durable, and reads return only durable data.
- After a crash, the database recovers from the log. If the log shows that confirmed data was lost, it refuses to open. Not every loss shows: damage at the very end of the log can look like an interrupted write, and then the database opens without the last confirmed writes and warns that the end was cut. The [design](docs/design.md#d8-recovery-that-does-not-hide-corruption) explains the limits.
- With little free space on the disk, writes are refused and reads continue. The [design](docs/design.md#d9-continuous-checkpoint-and-disk-space) explains the limits.
- No `unsafe` in the project's own code.

The tests compare the database with a simple model across simulated crashes, disk failures and concurrent use. A real power cut was not tested, and there are no performance numbers yet: low p99 is the goal, not a measured result.

## Trying the storage

It is not on crates.io. Add it from this repository:

```toml
[dependencies]
noether-storage = { git = "https://github.com/Pakenome/NoetherDB" }
```

```rust,no_run
use std::ops::Bound;
use noether_storage::{Db, Options, Result};

fn main() -> Result<()> {
    let db = Db::open("my-data", Options::default())?;
    let users = match db.namespace(b"users")? {
        Some(users) => users,
        None => db.create_namespace(b"users")?,
    };

    // Returns only after the data is durable.
    users.put(b"ana", b"1")?;
    users.put(b"bia", b"2")?;
    assert_eq!(users.get(b"ana")?, Some(b"1".to_vec()));

    // Up to 100 items and 1 MiB, in key order.
    let page = users.range_scan(Bound::Included(b"a"), Bound::Unbounded, 100, 1 << 20)?;
    for (key, value) in &page.items {
        println!("{} bytes, {} bytes", key.len(), value.len());
    }

    db.close()
}
```

A key has up to 512 bytes and a value up to 64 KiB. By default, the database keeps 256 MiB of free space on the disk and uses up to 256 MiB of memory for pages. To change that, use for example `Options::default().with_reserve(1 << 30)`. The page size is always 4 KiB. Only one program can have a database open at a time, and the others get `Error::InUse`.

## Server

Create a user, which asks for a password, and a namespace. Let the user read and write there, and start the server:

```sh
cargo run --release -p noether-server -- create-user --dir my-data --user ana
cargo run --release -p noether-server -- create-namespace --dir my-data --namespace app
cargo run --release -p noether-server -- grant --dir my-data --user ana --namespace app --read --write
cargo run --release -p noether-server -- --dir my-data
```

It listens on `127.0.0.1:18820` until you press Ctrl+C. A user can do nothing until you grant it, and that includes the first one and users created by older versions. The other commands are `revoke`, `set-password`, `remove-user`, `remove-namespace`, `set-quota`, `list-users`, `list-namespaces`, `list-changes` and `verify`: `--help` explains them, and all of them need the server to be stopped. **Versions from before permissions ignore them**, so do not open this database with one of them: any user would be able to use all the data. To read the password from a file, use `--password-file`. On Linux and macOS, only you can have permission to read or change it (`chmod 600`); on Windows, this is not checked. With `--no-login`, the server needs no user, and any program on the computer can use all the data. For Rust programs, there is a first client library, [noether-client](crates/noether-client/src/lib.rs). For other languages, the messages are in [noether-protocol](crates/noether-protocol/src/lib.rs). The [design](docs/design.md#server-parts-still-missing) lists what is missing.

## Next steps

1. Measure the latency of the storage.
2. The rest of the server: TLS and administration over the network.
3. The [storage parts still missing](docs/design.md#storage-parts-still-missing).

## Documents

- [Design](docs/design.md): architecture decisions and the reasons behind them
- [Threat model](docs/threat-model.md): what we protect and what is out of scope
- [Copying and restoring](docs/backup.md): how to copy a database with the server stopped, check the copy and restore it
- [Security](SECURITY.md): how to report a vulnerability
- [Contributing](CONTRIBUTING.md)

## Crates

| Crate | Role | State |
| --- | --- | --- |
| `noether-storage` | File-backed paged B+ tree with a page cache | Implemented |
| `noether-wal` | Write-ahead log with CRC32 and batched fsync | Implemented |
| `noether-server` | Binary TCP protocol, with login and permissions per namespace | Works only on the same computer, with [parts missing](docs/design.md#server-parts-still-missing) |
| `noether-protocol` | Messages between client and server | Done |
| `noether-client` | Client library for Rust, with Tokio | Connects only to the same computer, without TLS. If the port is forwarded, as by an SSH tunnel, passwords and data can leave it |
| `noether-bench` | Constant-rate load generator | Measures the storage; over the network is planned |

## License

Licensed under the [GNU Affero General Public License, version 3 only](LICENSE) (`AGPL-3.0-only`).

In plain words: you can use, change and sell NoetherDB. If you distribute it, changed or not, you have to offer its source code under this same license. If you change it and let other people use your version over a network, you have to offer them the source code of that version, also under this license. This may also apply to a program that includes the library, so check the license before you distribute one or offer it over a network.

This is only a summary, not legal advice. What counts is the text of the [LICENSE](LICENSE) file.

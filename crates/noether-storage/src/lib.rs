//! B+ tree on 4 KiB pages, stored in a file, with a page cache.
//!
//! Each namespace has its own tree. Every change goes to the log before the data
//! file, and is acknowledged only when it is durable. The reasons behind the
//! structure are in `docs/design.md` (D1 to D9).
//!
//! Keys and values are user data. Nothing in this crate prints or logs them.

/// Compiles the examples of the READMEs with the tests.
#[cfg(doctest)]
#[doc = include_str!("../../../README.md")]
#[doc = include_str!("../../../README.pt-BR.md")]
mod readme {}

mod alloc;
mod brake;
mod catalog;
#[cfg(test)]
#[allow(dead_code)]
#[path = "../../noether-wal/tests/common/mod.rs"]
mod common;
mod control;
mod db;
mod env;
mod error;
mod page;
mod pager;
mod record;
mod space;
mod tree;

pub use catalog::Quota;
pub use db::{Db, Discarded, Names, Namespace, Options, Pending, Report};
pub use error::{Cause, Error, Result};
/// Where the files of a [`Db`] are. Only for the tests, which replace it to simulate
/// failures: **this is not a stable interface**, and can change in any version.
#[doc(hidden)]
pub use noether_wal::{Dir, LogFile, StdDir};
pub use page::PAGE_SIZE;
pub use tree::Scan;

/// Largest key, in bytes. Keys cannot be empty.
pub const MAX_KEY: usize = 512;
/// Largest value, in bytes.
pub const MAX_VALUE: usize = 64 << 10;
/// Largest number of items that a scan or a list of namespaces can ask for.
pub const MAX_SCAN: usize = 1000;
/// Largest namespace name, in bytes. Names cannot be empty.
pub const MAX_NAME: usize = 255;

//! Binary TCP protocol on Tokio, with TLS via rustls.
//!
//! So far, the [`Server`] accepts connections only from this computer, and has no TLS,
//! login or permissions. The decisions are in `docs/design.md`.

pub mod protocol;

mod connection;
mod server;
mod work;

pub use server::{InvalidSetting, Server, Settings};

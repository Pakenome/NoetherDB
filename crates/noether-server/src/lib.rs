//! Binary TCP protocol on Tokio, with TLS via rustls.
//!
//! So far, the [`Server`] accepts connections only from this computer, and has no TLS
//! or permissions: every user can read and write all the data. The decisions are in `docs/design.md`.

pub mod protocol;

mod connection;
mod input;
mod login;
mod server;
mod users;
mod work;

pub use server::{InvalidSetting, Server, Settings};
pub use users::{UserError, create_first_user};

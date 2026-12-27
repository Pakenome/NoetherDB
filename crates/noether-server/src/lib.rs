//! Binary TCP protocol on Tokio, with TLS via rustls.
//!
//! So far, the [`Server`] accepts connections only from this computer, and has no TLS.
//! Each user can only reach the namespaces that they were given. The decisions are in
//! `docs/design.md`.

pub mod protocol;

mod access;
mod connection;
mod input;
mod login;
mod pools;
mod server;
mod users;
mod work;

pub use access::{Action, Change, Rights, UserInfo, grant, list_changes, list_users, revoke};
pub use server::{InvalidSetting, Server, Settings};
pub use users::{
    UserError, create_namespace, create_user, list_namespaces, remove_user, set_password,
};

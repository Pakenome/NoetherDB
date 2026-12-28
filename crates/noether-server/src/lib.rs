//! Binary TCP protocol on Tokio, with TLS via rustls.
//!
//! So far, the [`Server`] accepts connections only from this computer, and has no TLS.
//! Each user can only reach the namespaces that they were given. The decisions are in
//! `docs/design.md`.

pub mod protocol;

mod access;
mod connection;
mod input;
mod live;
mod login;
mod pools;
mod quota;
mod server;
mod users;
mod work;

pub use access::{
    Action, Change, Rights, UserInfo, create_namespace, grant, list_changes, list_users,
    remove_namespace, revoke,
};
pub use live::UserChanges;
pub use quota::{NamespaceInfo, describe_namespaces, set_quota};
pub use server::{InvalidSetting, Server, Settings};
pub use users::{UserError, create_user, list_namespaces, remove_user, set_password};

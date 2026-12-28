//! Binary TCP protocol on Tokio, with TLS via rustls.
//!
//! So far, the [`Server`] accepts connections only from this computer, and has no TLS.
//! Each user can only reach the namespaces that they were given. The decisions are in
//! `docs/design.md`.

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
pub use noether_protocol as protocol;
pub use quota::{NamespaceInfo, describe_namespaces, set_quota};
pub use server::{InvalidSetting, Server, Settings};
pub use users::{UserError, create_user, list_namespaces, remove_user, set_password};

// The protocol does not depend on the storage, so the same limits are in both.
const _: () = {
    assert!(protocol::MAX_NAME == noether_storage::MAX_NAME);
    assert!(protocol::MAX_KEY == noether_storage::MAX_KEY);
    assert!(protocol::MAX_VALUE == noether_storage::MAX_VALUE);
    assert!(protocol::MAX_SCAN == noether_storage::MAX_SCAN);
};

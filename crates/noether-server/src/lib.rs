//! Server of NoetherDB: gives access to a database of `noether-storage` through a binary
//! TCP protocol, with login and permissions.
//!
//! [`Server`] answers the clients, with the messages in [`protocol`]. The functions, such
//! as [`create_user`] and [`grant`], manage users and namespaces of a database that no
//! server is using, and [`UserChanges`] changes users while the server runs. The program
//! `noether-server` does the same from the command line, except for [`UserChanges`].
//!
//! The [`Server`] accepts connections only from this computer, because there is no TLS
//! yet. Each user can only reach the namespaces that they were given. The decisions are in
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

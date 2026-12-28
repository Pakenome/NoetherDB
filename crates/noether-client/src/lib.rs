//! Client of NoetherDB, for programs that use Tokio.
//!
//! A [`Client`] is one connection to a port of this computer. It can be cloned and used
//! by many tasks at once, and every request has a deadline.
//!
//! ```no_run
//! use noether_client::{Client, Options, Password};
//!
//! # async fn example(password: String) -> Result<(), noether_client::Error> {
//! let address = "127.0.0.1:18820".parse().unwrap();
//! let password = Password::new(password);
//! let options = Options::default();
//! let client =
//!     Client::connect_with_password_without_tls(address, "ana", password, options).await?;
//! // Returns only after the data is durable.
//! client.put(b"app", b"key", b"value").await?;
//! assert_eq!(client.get(b"app", b"key").await?, Some(b"value".to_vec()));
//! # Ok(())
//! # }
//! ```
//!
//! # Writes with an unknown outcome
//!
//! When the answer to a write does not come, nobody can tell whether it was made. The
//! error is then [`Error::UnknownOutcome`], and nothing is ever sent again on its own.
//! Any other error of a write means that it had no effect.
//!
//! The write can also still be made later. A busy server is enough for that, with nothing
//! wrong in the network. So repeating the same `put` or `delete` is safe only if the key
//! does not change again while the first one can still be made, not even by this same
//! program: a late one undoes a newer change, even a confirmed one, without any warning.
//!
//! There is no known limit for how long that takes. Closing the connection does not cancel
//! what the server already accepted, and reading the key first does not help, because the
//! write can still be made after the read. A program that cannot accept this should use a
//! new key for each change, and never reuse it.
//!
//! The server closes a connection that is idle for some minutes, so this can also happen
//! to the first write after a pause. A write whose future is dropped before it ends has an
//! unknown outcome too, but there is nobody left to tell.
//!
//! A connection that was lost is not opened again: every request on it fails, and the
//! program has to connect again.
//!
//! # Without TLS
//!
//! There is no TLS yet, so only addresses of this computer are accepted. Even so, the
//! client cannot know whether it is talking to the real server: another program can listen
//! on the same port when the server is not running, and would receive the password. If the port
//! is forwarded, as by an SSH tunnel, passwords and data can leave this computer.

mod client;
mod connection;
mod error;
#[cfg(test)]
mod tests;

pub use client::{Client, Options, Password, Scan};
pub use error::Error;
pub use noether_protocol::{
    ErrorCode, MAX_KEY, MAX_NAME, MAX_PASSWORD, MAX_SCAN, MAX_USER, MAX_VALUE,
};

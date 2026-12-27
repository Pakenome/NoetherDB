//! Binary TCP protocol on Tokio, with TLS via rustls.
//!
//! Only the [`protocol`] exists so far: there is no server to connect to yet. The
//! decisions are in `docs/design.md`.

pub mod protocol;

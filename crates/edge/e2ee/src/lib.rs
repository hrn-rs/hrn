//! `pq-e2ee-v1`: the sans-IO handshake, key schedule and record layer of the remote phone
//! channel. No hrn-internal dependencies, no async runtime, no IO.
//!
//! A client calls [`ClientHs::start`] with injected randomness, sends CH, feeds SH to
//! [`ClientHs::finish`], sends CF, and then seals and opens records. A host parses CH with
//! [`ClientHello::parse`], picks the PSK with [`find_key`], answers with [`HostHs::respond`] and
//! checks CF with [`HostHs::finish`].

pub mod b64;
pub mod error;
pub mod handshake;
pub mod kdf;
pub mod pairing;
pub mod record;
pub mod relay_id;
pub mod relay_wire;
pub mod suite;
pub mod wire;

pub use error::{Error, Result};
pub use handshake::{
    ClientHs, ClientRand, ClientSecret, HostHs, HostKey, HostRand, SessionKeys, ek_check, find_key,
};
pub use record::{Dir, Opener, Record, Sealer};
pub use suite::Mode;
pub use wire::{ClientFinished, ClientHello, ServerHello};

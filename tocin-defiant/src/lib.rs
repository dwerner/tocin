//! Defiant codec implementation for tonic.
//!
//! This crate provides the [`ProstCodec`] for encoding and decoding protobuf
//! messages using the [`defiant`] library.
//!
//! # Example
//!
//! ```rust,ignore
//! use tocin_defiant::DefiantCodec;
//!
//! let codec = DefiantCodec::<Message, Message>::default();
//! ```

#![warn(
    missing_docs,
    missing_debug_implementations,
    rust_2018_idioms,
    unreachable_pub
)]
#![doc(
    html_logo_url = "https://raw.githubusercontent.com/tokio-rs/website/master/public/img/icons/tonic.svg"
)]
#![doc(html_root_url = "https://docs.rs/tonic-defiant/0.14.1")]
#![doc(issue_tracker_base_url = "https://github.com/hyperium/tonic/issues/")]

mod codec;

pub use codec::{ProstCodec, ProstDecoder, ProstEncoder};

// Re-export defiant types that users might need
pub use defiant;

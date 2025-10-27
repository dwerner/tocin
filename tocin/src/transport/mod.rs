//! Monoio-based transport for gRPC over HTTP/2.
//!
//! This module provides a thread-per-core transport implementation using monoio's
//! async runtime and monoio-http's HTTP/2 stack.

pub mod server;

pub use server::Server;

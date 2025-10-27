//! Codegen exports used by `tocin-build`.

pub use async_trait::async_trait;
pub use futures_core::Stream;

pub use std::future::Future;
pub use std::pin::Pin;
pub use std::sync::Arc;
pub use std::task::{Context, Poll};

pub type StdError = Box<dyn std::error::Error + Send + Sync + 'static>;
pub use crate::codec::{CompressionEncoding, EnabledCompressionEncodings};
pub use crate::extensions::GrpcMethod;
pub use bytes::Bytes;
pub use http;

// Re-export transport traits for generated code
pub use crate::transport::server::{GrpcService, NamedService};

// Re-export server types
pub use crate::server::Grpc;

// Monoio doesn't require Send, but futures still need 'static
pub type BoxFuture<T, E> = self::Pin<Box<dyn self::Future<Output = Result<T, E>> + 'static>>;

// Streams need arena lifetime, not Send
// The 'arena lifetime will be added by generated code where needed

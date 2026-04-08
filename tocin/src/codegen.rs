//! Codegen exports used by `tocin-build`.

pub use async_trait::async_trait;
pub use futures_core::Stream;

pub use std::future::Future;
pub use std::pin::Pin;
pub use std::sync::Arc;
pub use std::task::{Context, Poll};

pub type StdError = Box<dyn std::error::Error + 'static>;
pub use crate::codec::{CompressionEncoding, EnabledCompressionEncodings};
pub use crate::extensions::GrpcMethod;
pub use bytes::Bytes;
pub use http;
pub use monoio_http::common::body::Body;
pub use monoio_http::h2;
pub use monoio_http;

// Re-export futures types needed by generated client code
pub use futures_util;

// Re-export transport traits for generated code
pub use crate::transport::server::{GrpcService, NamedService};

// Re-export server types
pub use crate::server::Grpc;

// Monoio doesn't require Send, and futures may borrow from arena
pub type BoxFuture<'a, T, E> = self::Pin<Box<dyn self::Future<Output = Result<T, E>> + 'a>>;

use std::future::Future;
use std::task::{Context, Poll};

/// Definition of the gRPC service trait for clients.
///
/// This trait defines the interface for sending gRPC requests over HTTP/2.
/// The request body is type-erased via a `BoxBody` which wraps a stream
/// of bytes chunks.
pub trait GrpcService {
    /// Responses body given by the service.
    type ResponseBody: monoio_http::common::body::Body;
    /// Errors produced by the service.
    type Error: Into<crate::BoxError>;

    /// Returns `Ready` when the service is able to process requests.
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>>;

    /// Process the request and return the response asynchronously.
    ///
    /// The body is a stream of bytes chunks. The implementation is responsible
    /// for draining the body into the HTTP/2 stream.
    fn call<'a>(
        &'a mut self,
        request: http::Request<BoxBody<'a>>,
    ) -> impl Future<Output = Result<http::Response<Self::ResponseBody>, Self::Error>> + 'a;
}

/// A type-erased body for client requests.
///
/// This wraps any `Stream<Item = Result<Bytes, Status>>` into a trait object,
/// so the `GrpcService` trait doesn't need to be generic over the body type.
///
/// The lifetime `'a` allows the body to borrow from an arena or other
/// context — the body only needs to live until `GrpcService::call` drains it.
pub struct BoxBody<'a> {
    inner: std::pin::Pin<Box<dyn futures_core::Stream<Item = Result<bytes::Bytes, crate::Status>> + Unpin + 'a>>,
}

impl<'a> BoxBody<'a> {
    /// Create a new BoxBody wrapping a stream.
    pub fn new<S>(stream: S) -> Self
    where
        S: futures_core::Stream<Item = Result<bytes::Bytes, crate::Status>> + Unpin + 'a,
    {
        BoxBody {
            inner: Box::pin(stream),
        }
    }
}

impl<'a> futures_core::Stream for BoxBody<'a> {
    type Item = Result<bytes::Bytes, crate::Status>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Self::Item>> {
        self.inner.as_mut().poll_next(cx)
    }
}

impl<'a> Unpin for BoxBody<'a> {}

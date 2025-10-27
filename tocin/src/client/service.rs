use std::future::Future;
use std::task::{Context, Poll};

/// Definition of the gRPC service trait for clients.
///
/// This trait defines the interface for sending gRPC requests over HTTP/2.
pub trait GrpcService<ReqBody> {
    /// Responses body given by the service.
    type ResponseBody: monoio_http::common::body::Body;
    /// Errors produced by the service.
    type Error: Into<crate::BoxError>;
    /// The future response value.
    type Future: Future<Output = Result<http::Response<Self::ResponseBody>, Self::Error>>;

    /// Returns `Ready` when the service is able to process requests.
    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>>;

    /// Process the request and return the response asynchronously.
    fn call(&mut self, request: http::Request<ReqBody>) -> Self::Future;
}

use crate::{Request, Response, Status, Streaming};
use std::future::Future;
use futures_core::Stream;

/// Service for handling unary gRPC requests.
///
/// The lifetime 'arena represents the lifetime of the arena which both
/// request and response messages may borrow from.
pub trait UnaryService<'arena, R> {
    /// Protobuf response message type
    type Response;

    /// Response future (may borrow from arena)
    type Future: Future<Output = Result<Response<Self::Response>, Status>> + 'arena;

    /// Call the service with access to the arena
    fn call(&mut self, arena: &'arena defiant::Arena, request: Request<R>) -> Self::Future;
}

/// Service for handling server streaming gRPC requests.
///
/// The lifetime 'arena represents the lifetime of the arena from which
/// response messages may borrow.
pub trait ServerStreamingService<'arena, R> {
    /// Protobuf response message type
    type Response;

    /// Stream of outbound response messages (may borrow from arena)
    type ResponseStream: Stream<Item = Result<Self::Response, Status>> + 'arena;

    /// Response future (may borrow from arena)
    type Future: Future<Output = Result<Response<Self::ResponseStream>, Status>> + 'arena;

    /// Call the service with access to the arena
    fn call(&mut self, arena: &'arena defiant::Arena, request: Request<R>) -> Self::Future;
}

/// Service for handling client streaming gRPC requests.
///
/// The lifetime 'arena represents the lifetime of the arena from which
/// decoded request messages will borrow.
pub trait ClientStreamingService<'arena, D> {
    /// Protobuf response message type
    type Response;

    /// Response future (may borrow from arena)
    type Future: Future<Output = Result<Response<Self::Response>, Status>> + 'arena;

    /// Call the service with access to the arena
    fn call(&mut self, arena: &'arena defiant::Arena, request: Request<Streaming<'arena, D>>) -> Self::Future;
}

/// Service for handling bidirectional streaming gRPC requests.
///
/// The lifetime 'arena represents the lifetime of the arena from which
/// both request and response messages may borrow.
pub trait StreamingService<'arena, D> {
    /// Protobuf response message type
    type Response;

    /// Stream of outbound response messages (may borrow from arena)
    type ResponseStream: Stream<Item = Result<Self::Response, Status>> + 'arena;

    /// Response future (may borrow from arena)
    type Future: Future<Output = Result<Response<Self::ResponseStream>, Status>> + 'arena;

    /// Call the service with access to the arena
    fn call(&mut self, arena: &'arena defiant::Arena, request: Request<Streaming<'arena, D>>) -> Self::Future;
}

//! Monoio-based gRPC server implementation.
//!
//! This module provides a server that uses monoio's thread-per-core runtime
//! with HTTP/2 from monoio-http. The connection handler owns an arena that
//! is used for zero-copy message decoding.

use monoio::net::{TcpListener, TcpStream};
use monoio_http::h2;
use std::net::SocketAddr;
use thiserror::Error;

/// A trait for services that can handle gRPC requests.
///
/// This trait is implemented by generated service code and allows the transport
/// layer to dispatch incoming requests to the appropriate handler.
pub trait NamedService {
    /// The name of the service, used for routing.
    const NAME: &'static str;
}

/// A trait for services that can be called with a gRPC request.
///
/// This is the main trait that routes requests to service implementations.
/// The generated code will implement this for each service.
pub trait GrpcService {
    /// The future returned by call
    type CallFuture<'arena>: std::future::Future<Output = Result<(), crate::Status>> + 'arena
    where
        Self: 'arena;

    /// Handle a gRPC request.
    ///
    /// The service receives the arena, request, and response sender, and is
    /// responsible for calling the appropriate handler method.
    fn call<'arena>(
        &'arena mut self,
        arena: &'arena defiant::Arena,
        request: http::Request<h2::RecvStream>,
        respond: h2::server::SendResponse<bytes::Bytes>,
    ) -> Self::CallFuture<'arena>;
}

/// Errors that can occur in the transport layer.
#[derive(Debug, Error)]
pub enum TransportError {
    /// I/O error
    #[error("I/O error: {0}")]
    Io(#[from] std::io::Error),

    /// HTTP/2 protocol error
    #[error("HTTP/2 error: {0}")]
    H2(#[from] monoio_http::h2::Error),

    /// gRPC status error
    #[error("gRPC status error: {0}")]
    Status(#[from] crate::Status),
}

/// A monoio-based gRPC server.
///
/// This server uses the monoio runtime (thread-per-core, !Send tasks) and
/// monoio-http's HTTP/2 implementation.
pub struct Server {
    listener: TcpListener,
}

impl Server {
    /// Create a new server bound to the given address.
    pub async fn bind(addr: SocketAddr) -> Result<Self, TransportError> {
        let listener = TcpListener::bind(addr)?;
        Ok(Self { listener })
    }

    /// Accept incoming connections and handle them.
    ///
    /// Each connection gets its own arena for zero-copy message decoding.
    pub async fn serve<S>(self, service: S) -> Result<(), TransportError>
    where
        S: GrpcService + Clone + 'static,
    {
        loop {
            let (stream, peer_addr) = self.listener.accept().await?;
            let service = service.clone();

            // Spawn a new task to handle this connection
            // In monoio, spawned tasks are !Send but still need 'static lifetime
            // because they outlive the spawning function
            let _handle = monoio::spawn(async move {
                if let Err(e) = handle_connection(stream, peer_addr, service).await {
                    tracing::error!("Connection error from {}: {:?}", peer_addr, e);
                }
            });

            // Alternative: handle connections sequentially without spawning
            // This would block new connections until current one completes:
            // if let Err(e) = handle_connection(stream, peer_addr, service.clone()).await {
            //     tracing::error!("Connection error from {}: {:?}", peer_addr, e);
            // }
        }
    }
}

/// Handle a single HTTP/2 connection.
///
/// This function owns the arena for the lifetime of the connection.
/// The arena is reset between messages to reclaim memory.
async fn handle_connection<S>(
    stream: TcpStream,
    peer_addr: SocketAddr,
    mut service: S,
) -> Result<(), TransportError>
where
    S: GrpcService,
{
    tracing::debug!("Handling connection from {}", peer_addr);

    // Create the arena for this connection
    // This arena will be used for all messages on this connection
    // and will live for the duration of the connection.
    let mut arena = defiant::Arena::new();

    // Perform HTTP/2 handshake
    let mut h2_conn = h2::server::handshake(stream).await?;

    // Accept incoming HTTP/2 streams (gRPC requests)
    while let Some(result) = h2_conn.accept().await {
        let (request, respond) = result?;

        tracing::debug!("Received request: {} {}", request.method(), request.uri());

        // Handle this gRPC request/stream
        // Pass the arena reference to the handler
        handle_grpc_request(&arena, &mut service, request, respond).await?;

        // Reset the arena after each request/response to reclaim memory
        // This is safe because the request has been fully consumed
        arena.reset();
    }

    tracing::debug!("Connection from {} closed", peer_addr);
    Ok(())
}

/// Handle a single gRPC request on an HTTP/2 stream.
///
/// This function receives the arena reference from the connection handler
/// and uses it for zero-copy decoding of request messages.
async fn handle_grpc_request<S>(
    arena: &defiant::Arena,
    service: &mut S,
    request: http::Request<h2::RecvStream>,
    respond: h2::server::SendResponse<bytes::Bytes>,
) -> Result<(), TransportError>
where
    S: GrpcService,
{
    // Extract the gRPC method path from the URI
    let path = request.uri().path();

    tracing::trace!("Handling gRPC method: {}", path);

    // Delegate to the service's call method
    // The service will route to the appropriate method handler based on the path
    service.call(arena, request, respond).await?;

    Ok(())
}

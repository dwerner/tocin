use crate::transport::Error;
use bytes::Bytes;
use http::Uri;
use monoio_http::h2;
use std::cell::RefCell;
use std::rc::Rc;
use std::{fmt, str::FromStr, task::{Context, Poll}};

/// HTTP/2 channel for gRPC client connections.
///
/// This provides a client connection over monoio's h2 implementation.
/// The channel establishes a TCP connection, performs the HTTP/2 handshake,
/// and multiplexes gRPC requests over the single connection.
///
/// # Example
///
/// ```rust,no_run
/// use tocin::transport::Channel;
///
/// # async fn example() -> Result<(), Box<dyn std::error::Error>> {
/// let channel = Channel::builder("http://[::1]:50051".parse().unwrap())
///     .connect()
///     .await?;
/// # Ok(())
/// # }
/// ```
#[derive(Clone)]
pub struct Channel {
    uri: Uri,
    sender: Rc<RefCell<h2::client::SendRequest<Bytes>>>,
}

impl Channel {
    /// Create an endpoint builder from a static URI string.
    pub fn from_static(s: &'static str) -> Endpoint {
        let uri = Uri::from_str(s).expect("invalid URI");
        Endpoint::from(uri)
    }

    /// Create an endpoint builder from a shared URI string.
    pub fn from_shared(s: impl Into<Vec<u8>>) -> Result<Endpoint, Error> {
        let s = s.into();
        let uri = Uri::from_maybe_shared(Bytes::from(s))
            .map_err(|_| Error::new_invalid_uri())?;
        Ok(Endpoint::from(uri))
    }

    /// Create an endpoint builder from a URI.
    pub fn builder(uri: Uri) -> Endpoint {
        Endpoint::from(uri)
    }

    /// Get the URI this channel is connected to.
    pub fn uri(&self) -> &Uri {
        &self.uri
    }

    /// Connect to the given URI, establishing an HTTP/2 connection.
    ///
    /// This performs TCP connect → HTTP/2 handshake → spawns the connection
    /// driver task. The returned Channel can then be used to send gRPC requests.
    pub async fn connect(uri: Uri) -> Result<Self, Error> {
        // Extract host and port from the URI
        let authority = uri.authority()
            .ok_or_else(|| Error::new_connect("URI has no authority (host:port)"))?;

        let host = authority.host();
        let port = authority.port_u16().unwrap_or(match uri.scheme_str() {
            Some("https") => 443,
            _ => 80,
        });

        let addr = format!("{}:{}", host, port);

        tracing::debug!("Connecting to {}", addr);

        // Establish TCP connection using monoio
        let tcp = monoio::net::TcpStream::connect(&addr).await
            .map_err(|e| Error::new_connect(format!("TCP connect to {} failed: {}", addr, e)))?;

        tracing::debug!("TCP connected, performing HTTP/2 handshake");

        // Perform HTTP/2 client handshake
        let (sender, connection) = h2::client::handshake(tcp).await
            .map_err(|e| Error::new_connect(format!("HTTP/2 handshake failed: {}", e)))?;

        // Spawn the connection driver task.
        // This must run in the background to process h2 frames.
        // In monoio, spawned tasks are !Send which is fine.
        monoio::spawn(async move {
            if let Err(e) = connection.await {
                tracing::error!("HTTP/2 connection error: {:?}", e);
            }
        });

        tracing::debug!("HTTP/2 connection established");

        Ok(Channel {
            uri,
            sender: Rc::new(RefCell::new(sender)),
        })
    }
}

/// Channel endpoint configuration.
pub struct Endpoint {
    uri: Uri,
}

impl Endpoint {
    /// Create a new endpoint.
    pub fn new<D>(dst: D) -> Result<Self, Error>
    where
        D: TryInto<Self>,
        D::Error: Into<crate::BoxError>,
    {
        dst.try_into().map_err(|e| Error::from_source(e.into()))
    }

    /// Connect to the endpoint, creating a Channel.
    pub async fn connect(self) -> Result<Channel, Error> {
        Channel::connect(self.uri).await
    }
}

impl From<Uri> for Endpoint {
    fn from(uri: Uri) -> Self {
        Endpoint { uri }
    }
}

impl TryFrom<&'static str> for Endpoint {
    type Error = Error;

    fn try_from(s: &'static str) -> Result<Self, Self::Error> {
        let uri = Uri::from_str(s).map_err(|_| Error::new_invalid_uri())?;
        Ok(Endpoint::from(uri))
    }
}

impl fmt::Debug for Channel {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Channel")
            .field("uri", &self.uri)
            .finish()
    }
}

impl fmt::Debug for Endpoint {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Endpoint")
            .field("uri", &self.uri)
            .finish()
    }
}

// Implement GrpcService for Channel.
//
// The Channel receives BoxBody (type-erased stream of bytes) as the request body.
// It drains the body into h2 SendStream data frames.
impl crate::client::GrpcService for Channel {
    type ResponseBody = h2::RecvStream;
    type Error = Error;

    fn poll_ready(&mut self, cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        self.sender.borrow_mut().poll_ready(cx)
            .map_err(|e| Error::new_connect(format!("h2 not ready: {}", e)))
    }

    async fn call<'a>(
        &'a mut self,
        req: http::Request<crate::client::BoxBody<'a>>,
    ) -> Result<http::Response<h2::RecvStream>, Error> {
        let (parts, body) = req.into_parts();

        // Build the h2 request with an empty body (headers only).
        // We'll send body data separately via SendStream.
        let h2_request = http::Request::from_parts(parts, ());

        // For gRPC, there's always at least the encoded message,
        // so we don't end the stream with the headers.
        let end_of_stream = false;

        let (response_future, mut send_stream) = {
            let mut sender = self.sender.borrow_mut();
            sender.send_request(h2_request, end_of_stream)
                .map_err(|e| Error::new_connect(format!("h2 send_request failed: {}", e)))?
        };

        // Stream the body data into the h2 SendStream
        use futures_util::StreamExt;
        let mut body = std::pin::pin!(body);
        while let Some(result) = body.next().await {
            let chunk = result
                .map_err(|e| Error::new_connect(format!("body stream error: {}", e)))?;
            send_stream.send_data(chunk, false)
                .map_err(|e| Error::new_connect(format!("h2 send_data failed: {}", e)))?;
        }

        // Signal end of stream
        send_stream.send_data(Bytes::new(), true)
            .map_err(|e| Error::new_connect(format!("h2 send_data (eos) failed: {}", e)))?;

        // Wait for the response
        let response = response_future.await
            .map_err(|e| Error::new_connect(format!("h2 response failed: {}", e)))?;

        Ok(response)
    }
}

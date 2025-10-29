use crate::transport::Error;
use bytes::Bytes;
use http::Uri;
use std::{fmt, str::FromStr, task::{Context, Poll}};
use std::future::Future;
use pin_project::pin_project;

/// HTTP/2 channel for gRPC client connections.
///
/// This provides a simple client connection over monoio.
#[derive(Clone)]
pub struct Channel {
    uri: Uri,
}

impl Channel {
    /// Create a new channel from a URI.
    pub fn from_static(s: &'static str) -> Self {
        let uri = Uri::from_str(s).expect("invalid URI");
        Channel { uri }
    }

    /// Create an endpoint builder from a URI.
    pub fn from_shared(s: impl Into<Vec<u8>>) -> Result<Endpoint, Error> {
        let s = s.into();
        let uri = Uri::from_maybe_shared(Bytes::from(s))
            .map_err(|_| Error::new_invalid_uri())?;
        Ok(Endpoint::from(uri))
    }

    /// Connect to the endpoint.
    pub async fn connect(uri: Uri) -> Result<Self, Error> {
        // TODO: Actually establish a connection
        Ok(Channel { uri })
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

// Implement GrpcService for Channel
impl crate::client::GrpcService<crate::body::Body> for Channel {
    type ResponseBody = monoio_http::h2::RecvStream;
    type Error = Error;
    type Future = ChannelFuture;

    fn poll_ready(&mut self, _cx: &mut Context<'_>) -> Poll<Result<(), Self::Error>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: http::Request<crate::body::Body>) -> Self::Future {
        ChannelFuture {
            inner: Box::pin(async {
                Err(Error::new_connect("client transport not yet implemented"))
            })
        }
    }
}

#[pin_project]
pub struct ChannelFuture {
    #[pin]
    inner: std::pin::Pin<Box<dyn Future<Output = Result<http::Response<monoio_http::h2::RecvStream>, Error>>>>,
}

impl Future for ChannelFuture {
    type Output = Result<http::Response<monoio_http::h2::RecvStream>, Error>;

    fn poll(self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Self::Output> {
        self.project().inner.poll(cx)
    }
}

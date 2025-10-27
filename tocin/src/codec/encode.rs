use super::compression::{
    compress, CompressionEncoding, CompressionSettings, SingleMessageCompressionOverride,
};
use super::{EncodeBuf, Encoder, DEFAULT_MAX_SEND_MESSAGE_SIZE, HEADER_SIZE};
use crate::Status;
use bytes::{BufMut, Bytes, BytesMut};
use futures_core::Stream;
use futures_util::stream::{Fuse, StreamExt};
use http::HeaderMap;
use pin_project::pin_project;
use std::{
    pin::Pin,
    task::{ready, Context, Poll},
};

/// Combinator for efficient encoding of messages into reasonably sized buffers.
/// EncodedBytes encodes ready messages from its delegate stream into a BytesMut,
/// splitting off and yielding a buffer when either:
///  * The delegate stream polls as not ready, or
///  * The encoded buffer surpasses YIELD_THRESHOLD.
#[pin_project(project = EncodedBytesProj)]
#[derive(Debug)]
struct EncodedBytes<T, U> {
    #[pin]
    source: Fuse<U>,
    encoder: T,
    compression_encoding: Option<CompressionEncoding>,
    max_message_size: Option<usize>,
    buf: BytesMut,
    uncompression_buf: BytesMut,
    error: Option<Status>,
}

impl<T: Encoder, U: Stream> EncodedBytes<T, U> {
    fn new(
        encoder: T,
        source: U,
        compression_encoding: Option<CompressionEncoding>,
        compression_override: SingleMessageCompressionOverride,
        max_message_size: Option<usize>,
    ) -> Self {
        let buffer_settings = encoder.buffer_settings();
        let buf = BytesMut::with_capacity(buffer_settings.buffer_size);

        let compression_encoding =
            if compression_override == SingleMessageCompressionOverride::Disable {
                None
            } else {
                compression_encoding
            };

        let uncompression_buf = if compression_encoding.is_some() {
            BytesMut::with_capacity(buffer_settings.buffer_size)
        } else {
            BytesMut::new()
        };

        Self {
            source: source.fuse(),
            encoder,
            compression_encoding,
            max_message_size,
            buf,
            uncompression_buf,
            error: None,
        }
    }
}

impl<T, U> Stream for EncodedBytes<T, U>
where
    T: Encoder<Error = Status>,
    U: Stream<Item = Result<T::Item, Status>>,
{
    type Item = Result<Bytes, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let EncodedBytesProj {
            mut source,
            encoder,
            compression_encoding,
            max_message_size,
            buf,
            uncompression_buf,
            error,
        } = self.project();
        let buffer_settings = encoder.buffer_settings();

        if let Some(status) = error.take() {
            return Poll::Ready(Some(Err(status)));
        }

        loop {
            match source.as_mut().poll_next(cx) {
                Poll::Pending if buf.is_empty() => {
                    return Poll::Pending;
                }
                Poll::Ready(None) if buf.is_empty() => {
                    return Poll::Ready(None);
                }
                Poll::Pending | Poll::Ready(None) => {
                    // Return what we have in the buffer
                    let split = buf.split().freeze();
                    return Poll::Ready(Some(Ok(split)));
                }
                Poll::Ready(Some(Ok(item))) => {
                    if let Err(e) = encode_item(
                        encoder,
                        item,
                        *compression_encoding,
                        *max_message_size,
                        buf,
                        uncompression_buf,
                    ) {
                        *error = Some(e.clone());
                        return Poll::Ready(Some(Err(e)));
                    }

                    if buf.len() > buffer_settings.yield_threshold {
                        let split = buf.split().freeze();
                        return Poll::Ready(Some(Ok(split)));
                    }
                }
                Poll::Ready(Some(Err(status))) => {
                    *error = Some(status.clone());
                    return Poll::Ready(Some(Err(status)));
                }
            }
        }
    }
}

fn encode_item<T: Encoder<Error = Status>>(
    encoder: &mut T,
    item: T::Item,
    compression_encoding: Option<CompressionEncoding>,
    max_message_size: Option<usize>,
    buf: &mut BytesMut,
    uncompression_buf: &mut BytesMut,
) -> Result<(), Status> {
    let buffer_settings = encoder.buffer_settings();
    let offset = buf.len();
    buf.reserve(HEADER_SIZE);
    unsafe {
        buf.advance_mut(HEADER_SIZE);
    }

    if let Some(encoding) = compression_encoding {
        uncompression_buf.clear();

        encoder.encode(item, &mut EncodeBuf::new(uncompression_buf))?;

        let uncompressed_len = uncompression_buf.len();

        compress(
            CompressionSettings {
                encoding,
                buffer_growth_interval: buffer_settings.buffer_size,
            },
            uncompression_buf,
            buf,
            uncompressed_len,
        )?;
    } else {
        encoder.encode(item, &mut EncodeBuf::new(buf))?;
    }

    let len = buf.len() - offset - HEADER_SIZE;

    // Check if message fits in u32 (gRPC wire format limitation)
    if len > u32::MAX as usize {
        return Err(Status::resource_exhausted(format!(
            "Error, message length too large: found {len} bytes, the maximum is: {} bytes",
            u32::MAX
        )));
    }

    let limit = max_message_size.unwrap_or(DEFAULT_MAX_SEND_MESSAGE_SIZE);

    if len > limit {
        return Err(Status::out_of_range(format!(
            "Error, message length too large: found {len} bytes, the limit is: {limit} bytes"
        )));
    }

    {
        let mut buf = &mut buf[offset..offset + HEADER_SIZE];
        buf.put_u8(compression_encoding.is_some() as u8);
        buf.put_u32(len as u32);
    }

    Ok(())
}

#[derive(Debug)]
enum Role {
    Client,
    Server,
}

/// A stream of encoded gRPC messages ready to be sent over the wire.
///
/// This type handles encoding messages into the gRPC wire format with
/// optional compression, and generates trailers for server responses.
#[pin_project]
#[derive(Debug)]
pub struct EncodeBody<T, U> {
    #[pin]
    inner: EncodedBytes<T, U>,
    state: EncodeState,
}

#[derive(Debug)]
struct EncodeState {
    error: Option<Status>,
    role: Role,
    trailers_sent: bool,
}

impl<T: Encoder, U: Stream> EncodeBody<T, U> {
    /// Turns a stream of grpc messages into [EncodeBody] which is used by grpc clients for
    /// turning the messages into http frames for sending over the network.
    pub fn new_client(
        encoder: T,
        source: U,
        compression_encoding: Option<CompressionEncoding>,
        max_message_size: Option<usize>,
    ) -> Self {
        Self {
            inner: EncodedBytes::new(
                encoder,
                source,
                compression_encoding,
                SingleMessageCompressionOverride::default(),
                max_message_size,
            ),
            state: EncodeState {
                error: None,
                role: Role::Client,
                trailers_sent: false,
            },
        }
    }

    /// Turns a stream of grpc results (message or error status) into [EncodeBody] which is used by grpc
    /// servers for turning the messages into http frames for sending over the network.
    pub fn new_server(
        encoder: T,
        source: U,
        compression_encoding: Option<CompressionEncoding>,
        compression_override: SingleMessageCompressionOverride,
        max_message_size: Option<usize>,
    ) -> Self {
        Self {
            inner: EncodedBytes::new(
                encoder,
                source,
                compression_encoding,
                compression_override,
                max_message_size,
            ),
            state: EncodeState {
                error: None,
                role: Role::Server,
                trailers_sent: false,
            },
        }
    }

    /// Get the trailers for this response (server-side only).
    /// Returns None if trailers have already been sent or if this is a client.
    pub fn trailers(&mut self) -> Option<Result<HeaderMap, Status>> {
        match self.state.role {
            Role::Client => None,
            Role::Server => {
                if self.state.trailers_sent {
                    return None;
                }

                self.state.trailers_sent = true;
                let status = if let Some(status) = self.state.error.take() {
                    status
                } else {
                    Status::ok("")
                };
                Some(status.to_header_map())
            }
        }
    }

    /// Get the trailers for a pinned response (server-side only).
    /// Returns None if trailers have already been sent or if this is a client.
    pub fn trailers_pinned(self: std::pin::Pin<&mut Self>) -> Option<Result<HeaderMap, Status>> {
        let this = self.project();
        match this.state.role {
            Role::Client => None,
            Role::Server => {
                if this.state.trailers_sent {
                    return None;
                }

                this.state.trailers_sent = true;
                let status = if let Some(status) = this.state.error.take() {
                    status
                } else {
                    Status::ok("")
                };
                Some(status.to_header_map())
            }
        }
    }
}

impl<T, U> Stream for EncodeBody<T, U>
where
    T: Encoder<Error = Status>,
    U: Stream<Item = Result<T::Item, Status>>,
{
    type Item = Result<Bytes, Status>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let self_proj = self.project();

        match ready!(self_proj.inner.poll_next(cx)) {
            Some(Ok(data)) => Poll::Ready(Some(Ok(data))),
            Some(Err(status)) => {
                // For servers, we'll send the error in trailers
                // For clients, propagate the error
                match self_proj.state.role {
                    Role::Client => Poll::Ready(Some(Err(status))),
                    Role::Server => {
                        self_proj.state.error = Some(status);
                        Poll::Ready(None) // End the stream, trailers will have the error
                    }
                }
            }
            None => Poll::Ready(None),
        }
    }
}

impl<T, U> monoio_http::common::body::Body for EncodeBody<T, U>
where
    T: Encoder<Error = Status> + Unpin,
    U: Stream<Item = Result<T::Item, Status>> + Unpin,
{
    type Data = Bytes;
    type Error = Status;

    async fn next_data(&mut self) -> Option<Result<Self::Data, Self::Error>> {
        use futures_util::StreamExt;
        self.next().await
    }

    fn stream_hint(&self) -> monoio_http::common::body::StreamHint {
        monoio_http::common::body::StreamHint::Stream
    }
}

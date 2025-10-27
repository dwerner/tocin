use super::compression::{decompress, CompressionEncoding, CompressionSettings};
use super::{BufferSettings, DecodeBuf, Decoder, DEFAULT_MAX_RECV_MESSAGE_SIZE, HEADER_SIZE};
use crate::{metadata::MetadataMap, Status};
use bytes::{Buf, BufMut, BytesMut};
use http::StatusCode;
use std::{
    fmt, future,
    task::{Context, Poll},
};
use futures_core::Stream;
use tracing::{debug, trace};

/// Trait for types that can act as receiving streams.
/// This allows testing by implementing this trait for mock types.
pub trait RecvStream {
    /// Poll for the next data chunk from the stream
    fn poll_data(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Result<bytes::Bytes, monoio_http::h2::Error>>>;
    /// Check if the stream has ended
    fn is_end_stream(&self) -> bool;
    /// Get the trailers for this stream
    fn trailers(&mut self) -> impl std::future::Future<Output = Result<Option<http::HeaderMap>, monoio_http::h2::Error>>;
}

// Implement the trait for the actual monoio RecvStream
impl RecvStream for monoio_http::h2::RecvStream {
    fn poll_data(&mut self, cx: &mut std::task::Context<'_>) -> std::task::Poll<Option<Result<bytes::Bytes, monoio_http::h2::Error>>> {
        self.poll_data(cx)
    }

    fn is_end_stream(&self) -> bool {
        self.is_end_stream()
    }

    fn trailers(&mut self) -> impl std::future::Future<Output = Result<Option<http::HeaderMap>, monoio_http::h2::Error>> {
        self.trailers()
    }
}

/// Streaming requests and responses.
///
/// This wraps a receiving stream (typically [`monoio_http::h2::RecvStream`]) and [`Decoder`] and provides an interface
/// to fetch the message stream and trailing metadata.
///
/// Generic over D (the decoder type) and S (the stream type).
/// The stream type S must implement RecvStream.
///
/// The arena lifetime 'arena represents the lifetime of the arena from which
/// decoded messages will borrow. The arena is owned by the connection handler
/// and passed in at construction time.
pub struct Streaming<'arena, D, S = monoio_http::h2::RecvStream> {
    decoder: D,
    arena: &'arena defiant::Arena,
    inner: StreamingInner<S>,
}

struct StreamingInner<S> {
    recv_stream: S,
    state: State,
    direction: Direction,
    buf: BytesMut,
    decompress_buf: BytesMut,
    encoding: Option<CompressionEncoding>,
    max_message_size: Option<usize>,
}

impl<'arena, D, S> Unpin for Streaming<'arena, D, S> {}

#[derive(Debug, Clone)]
enum State {
    ReadHeader,
    ReadBody {
        compression: Option<CompressionEncoding>,
        len: usize,
    },
    Error(Option<Status>),
}

#[derive(Debug, PartialEq, Eq)]
enum Direction {
    Request,
    Response(StatusCode),
    EmptyResponse,
}

impl<'arena, D, S> Streaming<'arena, D, S>
where
    D: Decoder<'arena, Error = Status>,
    S: RecvStream,
{
    /// Create a new streaming response in the grpc response format for decoding a response
    pub fn new_response(
        decoder: D,
        arena: &'arena defiant::Arena,
        recv_stream: S,
        status_code: StatusCode,
        encoding: Option<CompressionEncoding>,
        max_message_size: Option<usize>,
    ) -> Self {
        Self::new(
            decoder,
            arena,
            recv_stream,
            Direction::Response(status_code),
            encoding,
            max_message_size,
        )
    }

    /// Create empty response. For creating responses that have no content (headers + trailers only)
    pub fn new_empty(
        decoder: D,
        arena: &'arena defiant::Arena,
        recv_stream: S,
    ) -> Self {
        Self::new(decoder, arena, recv_stream, Direction::EmptyResponse, None, None)
    }

    /// Create a new streaming request in the grpc response format for decoding a request
    pub fn new_request(
        decoder: D,
        arena: &'arena defiant::Arena,
        recv_stream: S,
        encoding: Option<CompressionEncoding>,
        max_message_size: Option<usize>,
    ) -> Self {
        Self::new(
            decoder,
            arena,
            recv_stream,
            Direction::Request,
            encoding,
            max_message_size,
        )
    }

    fn new(
        decoder: D,
        arena: &'arena defiant::Arena,
        recv_stream: S,
        direction: Direction,
        encoding: Option<CompressionEncoding>,
        max_message_size: Option<usize>,
    ) -> Self {
        let buffer_size = decoder.buffer_settings().buffer_size;
        Self {
            decoder,
            arena,
            inner: StreamingInner {
                recv_stream,
                state: State::ReadHeader,
                direction,
                buf: BytesMut::with_capacity(buffer_size),
                decompress_buf: BytesMut::new(),
                encoding,
                max_message_size,
            },
        }
    }
}

impl<S: RecvStream> StreamingInner<S> {
    fn decode_chunk(
        &mut self,
        buffer_settings: BufferSettings,
    ) -> Result<Option<DecodeBuf<'_>>, Status> {
        if let State::ReadHeader = self.state {
            if self.buf.remaining() < HEADER_SIZE {
                return Ok(None);
            }

            let compression_encoding = match self.buf.get_u8() {
                0 => None,
                1 => {
                    {
                        if self.encoding.is_some() {
                            self.encoding
                        } else {
                            // https://grpc.github.io/grpc/core/md_doc_compression.html
                            // An ill-constructed message with its Compressed-Flag bit set but lacking a grpc-encoding
                            // entry different from identity in its metadata MUST fail with INTERNAL status,
                            // its associated description indicating the invalid Compressed-Flag condition.
                            return Err(Status::internal( "protocol error: received message with compressed-flag but no grpc-encoding was specified"));
                        }
                    }
                }
                f => {
                    trace!("unexpected compression flag");
                    let message = if let Direction::Response(status) = self.direction {
                        format!(
                            "protocol error: received message with invalid compression flag: {f} (valid flags are 0 and 1) while receiving response with status: {status}"
                        )
                    } else {
                        format!("protocol error: received message with invalid compression flag: {f} (valid flags are 0 and 1), while sending request")
                    };
                    return Err(Status::internal(message));
                }
            };

            let len = self.buf.get_u32() as usize;
            let limit = self
                .max_message_size
                .unwrap_or(DEFAULT_MAX_RECV_MESSAGE_SIZE);
            if len > limit {
                return Err(Status::out_of_range(
                    format!(
                        "Error, decoded message length too large: found {len} bytes, the limit is: {limit} bytes"
                    ),
                ));
            }

            self.buf.reserve(len);

            self.state = State::ReadBody {
                compression: compression_encoding,
                len,
            }
        }

        if let State::ReadBody { len, compression } = self.state {
            // if we haven't read enough of the message then return and keep
            // reading
            if self.buf.remaining() < len || self.buf.len() < len {
                return Ok(None);
            }

            let decode_buf = if let Some(encoding) = compression {
                self.decompress_buf.clear();

                if let Err(err) = decompress(
                    CompressionSettings {
                        encoding,
                        buffer_growth_interval: buffer_settings.buffer_size,
                    },
                    &mut self.buf,
                    &mut self.decompress_buf,
                    len,
                ) {
                    let message = if let Direction::Response(status) = self.direction {
                        format!(
                            "Error decompressing: {err}, while receiving response with status: {status}"
                        )
                    } else {
                        format!("Error decompressing: {err}, while sending request")
                    };
                    return Err(Status::internal(message));
                }
                let decompressed_len = self.decompress_buf.len();
                DecodeBuf::new(&mut self.decompress_buf, decompressed_len)
            } else {
                DecodeBuf::new(&mut self.buf, len)
            };

            return Ok(Some(decode_buf));
        }

        Ok(None)
    }

    // Returns Some(()) if data was found or None if the loop in `poll_next` should break
    fn poll_data(&mut self, cx: &mut Context<'_>) -> Poll<Result<Option<()>, Status>> {
        match self.recv_stream.poll_data(cx) {
            Poll::Ready(Some(Ok(data))) => {
                self.buf.put(data);
                Poll::Ready(Ok(Some(())))
            }
            Poll::Ready(Some(Err(err))) => {
                if self.direction == Direction::Request && matches!(err.reason(), Some(monoio_http::h2::Reason::CANCEL)) {
                    return Poll::Ready(Ok(None));
                }

                let status = Status::from_h2_error(Box::new(err));
                let _ = std::mem::replace(&mut self.state, State::Error(Some(status.clone())));
                debug!("decoder inner stream error: {:?}", status);
                Poll::Ready(Err(status))
            }
            Poll::Ready(None) => {
                // FIXME: improve buf usage.
                Poll::Ready(if self.buf.has_remaining() {
                    trace!("unexpected EOF decoding stream, state: {:?}", self.state);
                    Err(Status::internal("Unexpected EOF decoding stream."))
                } else {
                    Ok(None)
                })
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

impl<'arena, D, S> Streaming<'arena, D, S>
where
    D: Decoder<'arena, Error = Status>,
    S: RecvStream,
{
    /// Fetch the next message from this stream.
    ///
    /// # Return value
    ///
    /// - `Result::Err(val)` means a gRPC error was sent by the sender instead
    ///   of a valid response message. Refer to [`Status::code`] and
    ///   [`Status::message`] to examine possible error causes.
    ///
    /// - `Result::Ok(None)` means the stream was closed by the sender and no
    ///   more messages will be delivered. Further attempts to call
    ///   [`Streaming::message`] will result in the same return value.
    ///
    /// - `Result::Ok(Some(val))` means the sender streamed a valid response
    ///   message `val`.
    ///
    /// ```rust
    /// # use tocin::{Streaming, Status, codec::Decoder};
    /// # use std::fmt::Debug;
    /// # async fn next_message_ex<'arena, D>(mut request: Streaming<'arena, D>) -> Result<(), Status>
    /// # where D: Decoder<'arena, Error = Status>,
    /// # {
    /// if let Some(next_message) = request.message().await? {
    ///     println!("{:?}", next_message);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn message(&mut self) -> Result<Option<D::Item>, Status> {
        match future::poll_fn(|cx| std::pin::Pin::new(&mut *self).poll_next(cx)).await {
            Some(Ok(m)) => Ok(Some(m)),
            Some(Err(e)) => Err(e),
            None => Ok(None),
        }
    }

    /// Fetch the trailing metadata.
    ///
    /// This will drain the stream of all its messages to receive the trailing
    /// metadata. If [`Streaming::message`] returns `None` then this function
    /// will not need to poll for trailers since the body was totally consumed.
    ///
    /// ```rust
    /// # use tocin::{Streaming, Status};
    /// # async fn trailers_ex<T>(mut request: Streaming<T>) -> Result<(), Status> {
    /// if let Some(metadata) = request.trailers().await? {
    ///     println!("{:?}", metadata);
    /// }
    /// # Ok(())
    /// # }
    /// ```
    pub async fn trailers(&mut self) -> Result<Option<MetadataMap>, Status> {
        // To fetch the trailers we must clear the body and drop it.
        while self.message().await?.is_some() {}

        // Get trailers from h2 stream
        match self.inner.recv_stream.trailers().await {
            Ok(Some(trailers)) => Ok(Some(MetadataMap::from_headers(trailers))),
            Ok(None) => Ok(None),
            Err(err) => Err(Status::from_h2_error(Box::new(err))),
        }
    }

    fn decode_chunk(&mut self) -> Result<Option<D::Item>, Status> {
        match self
            .inner
            .decode_chunk(self.decoder.buffer_settings())?
        {
            Some(mut decode_buf) => {
                match self.decoder.decode(&mut decode_buf, self.arena)? {
                    Some(msg) => {
                        self.inner.state = State::ReadHeader;
                        Ok(Some(msg))
                    }
                    None => Ok(None),
                }
            }
            None => Ok(None),
        }
    }
}

impl<'arena, D, S> Stream for Streaming<'arena, D, S>
where
    D: Decoder<'arena, Error = Status>,
    S: RecvStream,
{
    type Item = Result<D::Item, Status>;

    fn poll_next(mut self: std::pin::Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        loop {
            // When the stream encounters an error yield that error once and then on subsequent
            // calls to poll_next return Poll::Ready(None) indicating that the stream has been
            // fully exhausted.
            if let State::Error(status) = &mut self.inner.state {
                return Poll::Ready(status.take().map(Err));
            }

            if let Some(item) = self.decode_chunk()? {
                return Poll::Ready(Some(Ok(item)));
            }

            match std::task::ready!(self.inner.poll_data(cx))? {
                Some(()) => {
                    // Got data, continue loop to try decoding
                }
                None => {
                    // Stream ended. In monoio version, errors are detected via
                    // explicit trailers() call, not synchronously here.
                    return Poll::Ready(None);
                }
            }
        }
    }
}

impl<'arena, D, S> fmt::Debug for Streaming<'arena, D, S> {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Streaming").finish()
    }
}

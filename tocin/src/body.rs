//! HTTP specific body utilities.

use bytes::Bytes;
use monoio_http::common::body::{Body as MonoioBody, StreamHint};

/// A body type used in `tocin`.
///
/// This wraps different body implementations and provides a unified interface
/// compatible with monoio-http's Body trait.
#[derive(Debug)]
pub struct Body {
    kind: Kind,
}

#[derive(Debug)]
enum Kind {
    Empty,
    Once(Option<Bytes>),
}

impl Body {
    /// Create a new empty `Body`.
    pub const fn empty() -> Self {
        Self { kind: Kind::Empty }
    }

    /// Create a new `Body` with a single chunk of data.
    pub fn from_bytes(bytes: Bytes) -> Self {
        if bytes.is_empty() {
            Self::empty()
        } else {
            Self {
                kind: Kind::Once(Some(bytes)),
            }
        }
    }
}

impl Default for Body {
    fn default() -> Self {
        Self::empty()
    }
}

impl MonoioBody for Body {
    type Data = Bytes;
    type Error = crate::Status;

    async fn next_data(&mut self) -> Option<Result<Self::Data, Self::Error>> {
        match &mut self.kind {
            Kind::Empty => None,
            Kind::Once(data) => data.take().map(Ok),
        }
    }

    fn stream_hint(&self) -> StreamHint {
        match &self.kind {
            Kind::Empty => StreamHint::None,
            Kind::Once(_) => StreamHint::Fixed,
        }
    }
}

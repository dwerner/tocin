//! A codec bridging standard `prost::Message` types to the tocin arena-based codec interface.
//!
//! The gRPC reflection service uses standard `prost::Message` types (not arena-allocated
//! defiant views), so we need a codec that decodes prost messages but satisfies the
//! `tocin::codec::Codec<'arena>` trait.

use std::marker::PhantomData;
use tocin::codec::{BufferSettings, Codec, DecodeBuf, Decoder, EncodeBuf, Encoder};
use tocin::Status;

/// A codec for standard `prost::Message` types that satisfies the tocin arena-based
/// codec interface. The arena parameter is accepted but unused since prost messages
/// are fully owned (no arena borrowing).
#[derive(Debug, Clone)]
pub(crate) struct ProstStdCodec<T, U> {
    _pd: PhantomData<(T, U)>,
}

impl<T, U> Default for ProstStdCodec<T, U> {
    fn default() -> Self {
        Self { _pd: PhantomData }
    }
}

impl<'arena, T, U> Codec<'arena> for ProstStdCodec<T, U>
where
    T: prost::Message + Default + 'static,
    U: prost::Message + Default + 'static,
{
    type Encode = T;
    type Decode = U;

    type Encoder = ProstStdEncoder<T>;
    type Decoder = ProstStdDecoder<U>;

    fn encoder(&mut self) -> Self::Encoder {
        ProstStdEncoder { _pd: PhantomData }
    }

    fn decoder(&mut self) -> Self::Decoder {
        ProstStdDecoder { _pd: PhantomData }
    }
}

/// Encoder for standard prost messages.
#[derive(Debug, Clone, Default)]
pub(crate) struct ProstStdEncoder<T> {
    _pd: PhantomData<T>,
}

impl<T: prost::Message> Encoder for ProstStdEncoder<T> {
    type Item = T;
    type Error = Status;

    fn encode(&mut self, item: Self::Item, buf: &mut EncodeBuf<'_>) -> Result<(), Self::Error> {
        item.encode(buf)
            .expect("Message only errors if not enough space");
        Ok(())
    }

    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::default()
    }
}

/// Decoder for standard prost messages. Ignores the arena since prost messages are owned.
#[derive(Debug, Clone, Default)]
pub struct ProstStdDecoder<U> {
    _pd: PhantomData<U>,
}

impl<'arena, U: prost::Message + Default + 'static> Decoder<'arena> for ProstStdDecoder<U> {
    type Item = U;
    type Error = Status;

    fn decode(
        &mut self,
        buf: &mut DecodeBuf<'_>,
        _arena: &'arena defiant::Arena,
    ) -> Result<Option<Self::Item>, Self::Error> {
        let item = U::decode(buf)
            .map(Some)
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(item)
    }

    fn buffer_settings(&self) -> BufferSettings {
        BufferSettings::default()
    }
}

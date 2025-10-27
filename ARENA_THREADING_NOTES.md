# Arena Threading Implementation Notes

## Current Architecture

The decode path goes:
```
Streaming<T>
  └─> decode_chunk() [tocin/src/codec/decode.rs:375]
      └─> decoder.decode(&mut decode_buf)
          └─> ProstDecoder::decode() [tocin-defiant/src/codec.rs:130]
              └─> Arena::new() ← PROBLEM: Creates arena here, drops immediately
```

## Problem

Line `tocin-defiant/src/codec.rs:130-141`:
```rust
fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
    let arena = Arena::new();  // Created per decode
    let item = Decode::decode(buf, &arena)?;
    Ok(item)  // arena dropped, item uses owned String
}
```

The arena is created and dropped inside the `decode` method, so decoded messages can't actually borrow from it - they must use owned `String` types.

## Required Changes

### 1. Update `Decoder` Trait

**File:** `tocin/src/codec/mod.rs:142-160`

**Current:**
```rust
pub trait Decoder {
    type Item;
    type Error: From<io::Error>;

    fn decode(&mut self, src: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error>;
}
```

**Target:**
```rust
pub trait Decoder {
    type Item<'a> where Self: 'a;  // GAT for arena lifetime
    type Error: From<io::Error>;

    fn decode<'a>(
        &mut self,
        src: &mut DecodeBuf<'_>,
        arena: &'a defiant::Arena,
    ) -> Result<Option<Self::Item<'a>>, Self::Error>;
}
```

**Issues:**
- This requires GATs (Generic Associated Types) - stable since Rust 1.65
- Breaking change to `Decoder` trait
- All implementors must update

### 2. Thread Arena Through `Streaming<T>`

**File:** `tocin/src/codec/decode.rs`

**Current struct:**
```rust
pub struct Streaming<T> {
    decoder: SyncWrapper<Box<dyn Decoder<Item = T, Error = Status> + Send + 'static>>,
    inner: StreamingInner,
}
```

**Target struct:**
```rust
pub struct Streaming<T> {
    decoder: SyncWrapper<Box<dyn for<'a> Decoder<Item<'a> = T, Error = Status> + Send + 'static>>,
    inner: StreamingInner,
    arena: defiant::Arena,  // Connection-owned arena
}
```

**Decode method change (line 375):**
```rust
// Before
match self.decoder.get_mut().decode(&mut decode_buf)? {

// After
match self.decoder.get_mut().decode(&mut decode_buf, &self.arena)? {
```

### 3. Update `ProstDecoder` Implementation

**File:** `tocin-defiant/src/codec.rs:126-146`

**Target:**
```rust
impl<U: for<'a> Decode<'a> + Default> Decoder for ProstDecoder<U> {
    type Item<'arena> = U where Self: 'arena;
    type Error = Status;

    fn decode<'a>(
        &mut self,
        buf: &mut DecodeBuf<'_>,
        arena: &'a Arena,  // Passed from Streaming
    ) -> Result<Option<Self::Item<'a>>, Self::Error> {
        // Use provided arena
        let item = Decode::decode(buf, arena)
            .map(Option::Some)
            .map_err(from_decode_error)?;

        Ok(item)  // item contains &'a str
    }
}
```

### 4. Update `ProstCodec` Type Bounds

**File:** `tocin-defiant/src/codec.rs:50-74`

**Current:**
```rust
impl<T, U> Codec for ProstCodec<T, U>
where
    T: Encode + Send + 'static,
    U: for<'a> Decode<'a> + Default + Send + 'static,
{
    type Encode = T;
    type Decode = U;  // ← This becomes problematic with GATs
    ...
}
```

**Challenge:** The `Codec` trait also needs updating to support GATs.

### 5. Update `Codec` Trait

**File:** `tocin/src/codec/mod.rs:105-120`

**Current:**
```rust
pub trait Codec {
    type Encode: Send + 'static;
    type Decode: Send + 'static;

    type Encoder: Encoder<Item = Self::Encode, Error = Status> + Send + 'static;
    type Decoder: Decoder<Item = Self::Decode, Error = Status> + Send + 'static;
    ...
}
```

**Target:**
```rust
pub trait Codec {
    type Encode: Send + 'static;
    type Decode<'a>: Send + 'a;  // GAT

    type Encoder: Encoder<Item = Self::Encode, Error = Status> + Send + 'static;
    type Decoder: for<'a> Decoder<Item<'a> = Self::Decode<'a>, Error = Status> + Send + 'static;
    ...
}
```

## Monoio-Specific Simplification

**Key insight:** Once we move to monoio, we can remove `Send` bounds since tasks never migrate threads!

**Simplified traits for monoio:**
```rust
pub trait Decoder {
    type Item<'a> where Self: 'a;
    type Error: From<io::Error>;

    fn decode<'a>(
        &mut self,
        src: &mut DecodeBuf<'_>,
        arena: &'a defiant::Arena,
    ) -> Result<Option<Self::Item<'a>>, Self::Error>;
}

// No Send required!
pub trait Codec {
    type Encode: 'static;
    type Decode<'a>: 'a;

    type Encoder: Encoder<Item = Self::Encode, Error = Status> + 'static;
    type Decoder: for<'a> Decoder<Item<'a> = Self::Decode<'a>, Error = Status> + 'static;
    ...
}
```

## Alternative Approach: Skip Intermediate Step

Given the complexity, we might want to:

1. **Skip** updating current tokio-based tocin with arenas
2. **Go directly** to monoio implementation with arena support from the start
3. Rewrite the transport layer first, then update codec traits

This avoids:
- Complex GAT threading through tokio-based code
- `Send` bound complications
- Maintaining two versions (tokio + monoio)

## Recommended Path Forward

### Option A: Incremental (Complex)
1. Add GATs to Decoder/Codec traits
2. Thread arena through Streaming
3. Update ProstDecoder
4. Test with tokio (still creating per-decode arenas)
5. Then switch to monoio

### Option B: Direct (Simpler)
1. Create new `tocin::monoio` module
2. Implement monoio transport with arena-aware Decoder trait from scratch
3. Copy/adapt server/client logic with new trait definitions
4. Remove tokio dependencies
5. Delete old transport code

**Recommendation: Option B**

Reasoning:
- Fewer intermediate states
- Cleaner final architecture
- Avoid complex GAT + Send bound interactions
- Can test monoio integration independently

## Next Steps

If going with Option B:
1. Create `tocin/src/monoio/` module
2. Define arena-aware Decoder/Codec traits in that module
3. Implement monoio-http based transport
4. Update tocin-defiant to implement new traits
5. Update examples to use monoio

This keeps the old tokio code intact during development and makes the transition cleaner.

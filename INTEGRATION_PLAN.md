# Tocin + Monoio + Defiant Integration Plan

## Overview

This document describes the integration of three components for high-performance gRPC:

1. **Tocin** (renamed tonic fork): gRPC framework
2. **Monoio**: Thread-per-core async runtime (io_uring based)
3. **Defiant** (renamed prost fork): Arena-based protobuf with zero-copy deserialization

**Repository Links:**
- Tocin: `/home/dan/Development/en/memory/tocin/` (local)
- Monoio: `/home/dan/Development/en/memory/monoio/` (local cache)
- Monoio-http: `/home/dan/Development/en/memory/monoio-http/` (local cache)
- Defiant: `/home/dan/Development/en/memory/defiant/` (local) + `github.com/dwerner/defiant`

---

## Why This Combination?

### Problem with Original Tonic + Prost
- Tokio's work-stealing scheduler moves tasks between threads at `.await` points
- Arena-allocated messages contain `&'arena` references (not `Send`)
- Messages become dangling pointers if task migrates threads
- **Conclusion**: Arena allocation fundamentally incompatible with tokio

### Solution: Thread-Per-Core
- Monoio tasks NEVER migrate threads (pinned to core)
- Tasks can be `!Send` (no cross-thread requirement)
- Arena-allocated messages with `&'arena str` work perfectly
- Each connection owns an arena, resets between requests

---

## Architecture

### Current Tonic Stack (Tokio-based)
```
┌─────────────────────┐
│   Tonic (gRPC)      │
├─────────────────────┤
│   Tower (Service)   │
├─────────────────────┤
│   Hyper (HTTP/2)    │
├─────────────────────┤
│   Tokio (Runtime)   │ ← Work-stealing (tasks migrate threads)
└─────────────────────┘
```

### Target Tocin Stack (Monoio-based)
```
┌─────────────────────┐
│   Tocin (gRPC)      │
├─────────────────────┤
│   Simple async fns  │ ← No tower, direct composition
├─────────────────────┤
│   Monoio-http (H2)  │ ← Native HTTP/2 implementation
├─────────────────────┤
│   Monoio (Runtime)  │ ← Thread-per-core (tasks pinned)
└─────────────────────┘
```

---

## Defiant: Arena-Based Protobuf

### Key Concepts

**Arena Allocation:**
```rust
let mut arena = Arena::with_capacity(64 * 1024);

// Decode: copies wire bytes into arena once
let message = HelloRequest::decode(bytes, &arena)?;

// message.name() returns &'arena str (zero-copy read)
println!("{}", message.name());

// Reset for next message (keeps capacity)
arena.reset();
```

**View/Builder Pattern:**
```rust
// Reading (Views - immutable, borrowed from arena)
let view: HelloRequest<'arena> = decode(bytes, &arena)?;
let name: &str = view.name();  // &'arena str

// Writing (Builders - mutable, allocate into arena)
let mut builder = HelloRequestBuilder::new(&arena);
builder.set_name("Alice");
builder.set_age(30);
let view: HelloRequest<'arena> = builder.build();
```

### Performance Characteristics

**Benchmark Results (from defiant):**
```
Small messages (12 bytes):   237-253ns (identical to owned)
Medium messages (1KB):       ~400ns (37% faster than owned)
Large messages (84KB):       105µs (52% faster than owned)
```

**Memory Profile:**
- 1-2 allocations per message (vs 100+ for owned strings)
- Arena grows to largest message size, then stable
- Reset between messages = O(1) operation
- Per-connection memory = peak message size on that connection

---

## Monoio + Monoio-http

### Monoio Runtime

**Thread-per-core execution:**
```rust
#[monoio::main(threads = 8)]  // 8 worker threads
async fn main() {
    let listener = TcpListener::bind("0.0.0.0:50051").unwrap();

    loop {
        let (stream, _) = listener.accept().await.unwrap();

        // Spawn on same thread, never migrates
        monoio::spawn(async move {
            handle_connection(stream).await
        });
    }
}
```

**Key properties:**
- Tasks spawn on specific thread, never move
- Can use `!Send` types (like arena-allocated messages)
- Work is distributed via accept() on multiple threads
- No work-stealing overhead

### Monoio-http H2 Implementation

**API:**
```rust
// Server-side HTTP/2 handling
let mut h2 = h2::server::handshake(stream).await?;

while let Some(result) = h2.accept().await {
    let (request, respond) = result?;
    // request: http::Request<RecvStream>
    // respond: SendResponse
}
```

**Structure:**
- Complete HTTP/2 implementation in `monoio-http/src/h2/`
- Server and client support
- Stream multiplexing, flow control, settings frames
- Compatible with monoio's io_uring/legacy drivers

---

## Arena Ownership Strategy

### Per-Connection Arena

Each connection handler owns its arena for the connection lifetime:

```rust
async fn handle_connection(stream: TcpStream) -> Result<(), Error> {
    // Connection owns arena (not pooled, not thread-local)
    let mut arena = Arena::with_capacity(64 * 1024);

    let mut h2 = h2::server::handshake(stream).await?;

    while let Some(result) = h2.accept().await {
        let (request, respond) = result?;

        // Decode request into arena
        let message = codec.decode(request.body(), &arena)?;

        // Process (message borrows from arena)
        let response = handler.handle(message, &arena).await?;

        // Encode response from same arena
        let bytes = codec.encode(response, &arena)?;
        respond.send_response(..., bytes)?;

        // Reset arena for next request
        arena.reset();
    }

    // Arena dropped when connection closes
    Ok(())
}
```

**Why this works:**
1. Connection handler is `!Send` (contains arena)
2. Monoio tasks don't migrate, so `!Send` is fine
3. Arena scope = connection lifetime
4. Reset between requests = bounded memory
5. Each concurrent connection has its own arena

**Memory profile:**
- 1000 concurrent connections = 1000 arenas
- Each arena sized to that connection's largest message
- 8 threads × 125 connections/thread × 4KB avg = ~4MB total

---

## Service API Design

### Service Trait Patterns

**Unary RPC:**
```rust
#[async_trait(?Send)]
impl Greeter for MyGreeter {
    async fn say_hello<'a>(
        &self,
        request: Request<HelloRequest<'a>>,  // View (borrowed)
        arena: &'a Arena,                     // To build response
    ) -> Result<Response<HelloReply<'a>>, Status> {
        let name = request.get_ref().name();

        let mut reply = HelloReplyBuilder::new(arena);
        reply.set_message(&format!("Hello {}", name));

        Ok(Response::new(reply.build()))
    }
}
```

**Server Streaming RPC:**
```rust
async fn stream_messages<'a>(
    &self,
    request: Request<Req<'a>>,
    mut send: impl FnMut(&'a Arena) -> Result<Resp<'a>, Status>,
) -> Result<(), Status> {
    for i in 0..10 {
        send(|arena| {
            let mut resp = RespBuilder::new(arena);
            resp.set_data(&format!("Message {}", i));
            Ok(resp.build())
        })?;
    }
    Ok(())
}
```

**Client Streaming RPC:**
```rust
// Called once per incoming message
async fn on_message<'a>(
    &mut self,
    request: Req<'a>,
) -> Result<(), Status> {
    self.accumulate(request);
    Ok(())
}

// Called after stream ends
async fn finish<'a>(
    &mut self,
    arena: &'a Arena,
) -> Result<Response<Resp<'a>>, Status> {
    let mut resp = RespBuilder::new(arena);
    resp.set_summary(&self.compute());
    Ok(Response::new(resp.build()))
}
```

**Bidirectional Streaming:**
```rust
// Called once per message, can return immediate response
async fn on_message<'a>(
    &mut self,
    request: Req<'a>,
    arena: &'a Arena,
) -> Result<Option<Resp<'a>>, Status> {
    if should_respond(request) {
        let mut resp = RespBuilder::new(arena);
        resp.set_echo(request.text());
        Ok(Some(resp.build()))
    } else {
        Ok(None)  // No response for this message
    }
}
```

### Key API Differences from Tonic

| Aspect | Tonic | Tocin |
|--------|-------|-------|
| Message ownership | Owned (`String`) | Borrowed (`&'a str`) |
| Arena parameter | None | Explicit `arena: &'a Arena` |
| Lifetime | No lifetimes | `<'a>` on messages |
| Async trait | `#[async_trait]` (Send) | `#[async_trait(?Send)]` |
| Client streaming | Single method | Split: `on_message` + `finish` |
| Server streaming | Returns Stream | Takes `send` callback |
| Runtime | tokio | monoio |

---

## Implementation Tasks

### 1. Update tocin-defiant Codec

**Current Path:** `tocin-defiant/src/codec.rs:130-141`

**Current decode path:**
```
Streaming<T>
  └─> decode_chunk() [tocin/src/codec/decode.rs:375]
      └─> decoder.decode(&mut decode_buf)
          └─> ProstDecoder::decode() [tocin-defiant/src/codec.rs:130]
              └─> Creates Arena::new() and immediately drops it
```

**Current:**
```rust
fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error> {
    let arena = Arena::new();  // Created per decode
    let item = Decode::decode(buf, &arena)?;
    Ok(item)  // arena dropped, item uses owned String
}
```

**Target:**
```rust
fn decode<'a>(
    &mut self,
    buf: &mut DecodeBuf<'_>,
    arena: &'a Arena,  // Passed from connection handler
) -> Result<Option<Item<'a>>, Self::Error> {
    let item = Decode::decode(buf, arena)?;
    Ok(item)  // item contains &'a str
}
```

**Decoder Trait Update:**
```rust
// Old
pub trait Decoder {
    type Item;
    fn decode(&mut self, buf: &mut DecodeBuf<'_>) -> Result<Option<Self::Item>, Self::Error>;
}

// New (with arena and GAT)
pub trait Decoder {
    type Item<'a>;  // GAT for lifetime
    fn decode<'a>(
        &mut self,
        buf: &mut DecodeBuf<'_>,
        arena: &'a Arena,
    ) -> Result<Option<Self::Item<'a>>, Self::Error>;
}
```

### 2. Replace Transport Dependencies

**File:** `tocin/Cargo.toml`

**Remove:**
```toml
# tokio = "1.0"
# hyper = "1"
# hyper-util = "0.1.4"
# tower = "0.5"
# h2 = "0.4"
# axum = "0.8"
# tokio-stream = "0.1"
# tower-service = "0.3"
# tower-layer = "0.3"
# sync_wrapper = "1.0.2"
```

**Add:**
```toml
monoio = { version = "0.2", features = ["sync"] }
monoio-http = { version = "0.3" }
defiant = { path = "../defiant/defiant" }
monoio-rustls = { version = "0.1", optional = true }  # For TLS
futures-core = "0.3"
futures-util = "0.3"
```

**Workspace Dependencies (root Cargo.toml):**
```toml
[workspace.dependencies]
monoio = { version = "0.2", features = ["sync"] }
monoio-http = { version = "0.3" }
monoio-rustls = { version = "0.1" }
defiant = { path = "../defiant/defiant" }
bytes = "1.0"
http = "1.1.0"
tracing = "0.1"
async-trait = "0.1.13"
```

### 3. Implement Monoio Transport Layer

**Files to update:**
- `tocin/src/transport/server/mod.rs` - Replace hyper-based transport
- `tocin/src/server/grpc.rs` - Update Grpc<T> handlers

**monoio-http H2 API:**
```rust
// From monoio-http
pub fn handshake<T>(io: T) -> Handshake<T, Bytes>
pub struct Connection<T, B: Buf> { ... }

impl Connection {
    pub async fn accept(&mut self)
        -> Option<Result<(Request<RecvStream>, SendResponse), Error>>
}

pub struct SendResponse<B: Buf> {
    pub fn send_response(&mut self, response: Response<()>, end_of_stream: bool)
        -> Result<SendStream<B>, Error>
}

pub struct SendStream<B: Buf> {
    pub fn send_data(&mut self, data: Bytes, end_of_stream: bool) -> Result<(), Error>
}
```

**New implementation pattern:**
```rust
async fn handle_connection<S: GrpcService>(
    io: TcpStream,
    mut service: S,
) -> Result<(), Error> {
    let mut arena = Arena::new();
    let mut h2 = h2::server::handshake(io).await?;

    while let Some(result) = h2.accept().await {
        let (request, mut respond) = result?;

        // Decode with arena
        let message = decode(request.body(), &arena)?;

        // Call service
        let response = service.call(message, &arena).await?;

        // Encode and send
        let bytes = encode(response, &arena)?;
        let mut send = respond.send_response(
            http::Response::new(()),
            false
        )?;
        send.send_data(bytes, true)?;

        arena.reset();  // Reuse for next request
    }

    Ok(())
}
```

**Memory Lifecycle per Streaming Type:**

| Pattern | Arena Lifecycle | Peak Memory |
|---------|----------------|-------------|
| Unary | Request + Response in one arena, then reset | max(req_size, res_size) |
| Server Streaming | Request + each response | max(req_size, any_res_size) |
| Client Streaming | Each request individually | max(any_req_size, final_res_size) |
| Bidirectional | Each req/res pair | max(req_size + res_size) for any pair |

### 4. Update Service Traits

**Files:**
- `tocin/src/server/service.rs` - Server service traits
- `tocin/src/client/service.rs` - Client service traits

**Remove:**
- `tower_service::Service` - replace with direct traits
- `tower_layer::Layer` - no middleware initially
- All tower compatibility blanket impls

**Service Trait Bounds:**
```rust
#[async_trait(?Send)]  // Critical: ?Send allows !Send futures
pub trait Greeter: Send + Sync + 'static {
    async fn method<'a>(...) -> Result<...>
}
```

**Streaming Challenge Solution:**

Problem: Standard `Stream` trait yields owned values, but arena items are borrowed.

Solution: Per-message callback pattern instead of Stream

```rust
// Framework manages stream loop
while let Some(data) = body.data().await {
    arena.reset();  // Fresh arena for this message
    let request = decode(&data, &arena)?;
    service.on_message(request, &arena).await?;
    // Both request and response dropped before arena.reset()
}
```

### 5. Update tocin-build Codegen

**Files:**
- `tocin-build/src/` - Code generation logic
- `tocin/src/codegen.rs` - Codegen exports

**Generated Trait Structure:**
```rust
// Generated by tocin-build
pub mod greeter_server {
    use tocin::{async_trait, Request, Response, Status, Arena};

    #[async_trait(?Send)]  // Changed: added ?Send
    pub trait Greeter: Send + Sync + 'static {
        // Unary: added 'a lifetime and arena parameter
        async fn say_hello<'a>(
            &self,
            request: Request<HelloRequest<'a>>,  // Changed: added 'a
            arena: &'a Arena,                     // New parameter
        ) -> Result<Response<HelloReply<'a>>, Status>;  // Changed: added 'a

        // Server streaming: added 'a and callback
        async fn say_hello_stream<'a>(
            &self,
            request: Request<HelloRequest<'a>>,
            send: impl FnMut(&'a Arena) -> Result<HelloReply<'a>, Status>,
        ) -> Result<(), Status>;

        // Client streaming: split into two methods
        async fn say_hello_client_stream<'a>(
            &mut self,
            request: HelloRequest<'a>,
        ) -> Result<(), Status>;

        async fn say_hello_client_stream_finish<'a>(
            &mut self,
            arena: &'a Arena,
        ) -> Result<Response<HelloReply<'a>>, Status>;

        // Bidirectional: added arena parameter
        async fn say_hello_chat<'a>(
            &mut self,
            request: HelloRequest<'a>,
            arena: &'a Arena,
        ) -> Result<Option<HelloReply<'a>>, Status>;
    }
}
```

**Key Changes:**
- Add `<'a>` lifetime parameter to all methods
- Add `arena: &'a Arena` parameter
- Messages use `HelloRequest<'a>` instead of `HelloRequest`
- Client streaming split into `on_message` + `finish` methods
- Server streaming uses callback instead of returning Stream
- `#[async_trait(?Send)]` instead of `#[async_trait]`

**View/Builder Lifetimes:**
```rust
// Views borrow from arena
pub struct HelloRequest<'a> {
    name: &'a str,  // Borrowed
    age: i32,       // Copied
}

// Builders write to arena
pub struct HelloRequestBuilder<'a> {
    arena: &'a Arena,
    // fields...
}

impl<'a> HelloRequestBuilder<'a> {
    pub fn new(arena: &'a Arena) -> Self { ... }
    pub fn set_name(&mut self, name: &str) { /* copies into arena */ }
    pub fn build(self) -> HelloRequest<'a> { /* freezes to view */ }
}
```

### 6. Update Examples

Convert examples like `helloworld/server.rs`:
```rust
#[monoio::main(threads = 4)]
async fn main() -> Result<(), Box<dyn std::error::Error>> {
    let greeter = MyGreeter::default();

    tocin::transport::Server::builder()
        .add_service(GreeterServer::new(greeter))
        .serve("0.0.0.0:50051")
        .await?;

    Ok(())
}
```

---

## Technical Challenges and Solutions

### Challenge 1: Arena Lifetime Threading

**Problem:** Current decode creates and drops arena per message, defeating the purpose.

**Current decode path:**
```
Streaming<T>
  └─> decode_chunk() [tocin/src/codec/decode.rs:375]
      └─> decoder.decode(&mut decode_buf)
          └─> ProstDecoder::decode() [tocin-defiant/src/codec.rs:130]
              └─> Creates Arena::new() and immediately drops it
```

**Solution:** Pass arena from connection handler through entire decode path. Requires:
- Update `Decoder` trait with GAT: `type Item<'a>`
- Add `arena: &'a Arena` parameter to `decode()`
- Thread arena through all codec layers

### Challenge 2: Streaming with Arena-Borrowed Data

**Problem:** Standard `Stream` trait yields owned values, arena items are borrowed.

**Solution:** Per-message callback pattern. Framework manages stream loop:
```rust
while let Some(data) = body.data().await {
    arena.reset();  // Fresh arena for this message
    let request = decode(&data, &arena)?;
    service.on_message(request, &arena).await?;
    // Both request and response dropped before arena.reset()
}
```

### Challenge 3: Borrow Checker Constraints

**Problem:** Messages must not outlive arena.

**Solution:** Enforced by lifetimes:
```rust
async fn handle_request<'a>(
    request: Request<'a>,  // Borrows from arena
    arena: &'a Arena,
) -> Result<Response<'a>, Status> {
    // Can .await here - borrow is held across await points
    // Other tasks on same thread have their own arenas
    // Task is !Send so can't migrate threads
    let response = process(request).await?;
    Ok(response)  // Response also borrows from arena
}
// Both request and response must be dropped before arena.reset()
```

**Connection Handler Constraints:**
```rust
// Handler must be !Send but that's OK with monoio
async fn handle_connection(stream: TcpStream) -> Result<(), Error> {
    let mut arena = Arena::new();  // !Send
    // ... entire handler stays on one thread
    // Borrow checker ensures messages don't outlive arena
}
```

---

## Performance Targets

### Current Tonic Benchmarks
```
Small messages (12 bytes):   237-253ns
Medium messages (1KB):       ~400ns
Large messages (84KB):       105µs
Many small allocations:      100+ per decode
```

### Target with Defiant + Arena
```
Goal: <150ns for 10KB messages (~50% improvement)
```

**Expected improvements:**
- 1-2 allocations per message (vs 100+)
- Single-copy decode (vs zero-fill + copy)
- Zero allocations after arena warmup
- Direct memory reuse via arena.reset()

---

## Migration Path

### Phase 1: Foundation (Week 1)
- [ ] Update tocin-defiant codec to accept arena parameter
- [ ] Add monoio/monoio-http dependencies
- [ ] Remove tokio/hyper/tower dependencies

### Phase 2: Core Transport (Week 2)
- [ ] Implement monoio-based server transport
- [ ] Update service traits with arena lifetimes
- [ ] Implement connection-scoped arena management

### Phase 3: Codegen (Week 3)
- [ ] Update tocin-build to generate arena-aware traits
- [ ] Update generated code to use `?Send`
- [ ] Handle streaming patterns (split client streaming, etc.)

### Phase 4: Polish (Week 4)
- [ ] Update all examples
- [ ] Run benchmarks and verify performance
- [ ] Documentation updates
- [ ] Test with real workloads

---

## Open Questions

1. **Client support**: Focus on server first, or implement client in parallel?
2. **Middleware**: How to replace tower layers with simple composition?
3. **Compression**: Keep gzip/deflate/zstd support?
4. **TLS**: monoio-rustls integration needed?
5. **Metrics**: How to expose connection/arena stats?

---

## Key File Paths

### Tocin Files to Modify

**Core Transport & Runtime:**
- `tocin/Cargo.toml` - Dependency changes (tokio → monoio)
- `tocin/src/transport/server/mod.rs` - Server transport (hyper → monoio-http)
- `tocin/src/server/grpc.rs` - Core Grpc<T> handlers with arena support
- `tocin/src/codec/mod.rs` - Codec traits (add arena parameter)
- `tocin/src/codec/decode.rs:375` - Streaming decode path

**Service Layer:**
- `tocin/src/server/service.rs` - Service traits (remove tower, add arena)
- `tocin/src/client/service.rs` - Client service trait

**Code Generation:**
- `tocin-build/src/` - Code generation logic
- `tocin/src/codegen.rs` - Codegen exports

**Codec Implementation:**
- `tocin-defiant/src/codec.rs:130-141` - ProstDecoder (critical: arena lifetime)

### External Dependencies

**Local Repositories:**
- `/home/dan/Development/en/memory/tocin/` - Main tocin framework
- `/home/dan/Development/en/memory/defiant/` - Arena-based protobuf
- `/home/dan/Development/en/memory/monoio/` - Thread-per-core runtime (cached)
- `/home/dan/Development/en/memory/monoio-http/` - HTTP/2 implementation (cached)

**Remote Repositories:**
- Defiant: `github.com/dwerner/defiant`
- Monoio: `github.com/bytedance/monoio`
- Monoio-http: `github.com/monoio-rs/monoio-http`
- Original tonic: `github.com/hyperium/tonic`

---

## Summary of Key Decisions

1. **Runtime:** Monoio (thread-per-core) instead of Tokio (work-stealing)
   - Rationale: Arena references are `!Send`, require thread pinning

2. **Arena Ownership:** Per-connection, not pooled or thread-local
   - Each connection handler owns arena for its lifetime
   - Reset between requests for bounded memory

3. **Service API:** Explicit arena parameters, no `Stream` trait
   - Methods take `arena: &'a Arena` parameter
   - Server streaming uses callback pattern
   - Client streaming split into `on_message` + `finish`

4. **Trait Bounds:** `#[async_trait(?Send)]` everywhere
   - Allows `!Send` futures containing arena references
   - Safe because monoio tasks never migrate threads

5. **Decoder Trait:** Generic Associated Type (GAT) for lifetimes
   - `type Item<'a>` instead of `type Item`
   - Enables arena-borrowed messages

6. **No Tower/Hyper:** Direct integration with monoio-http
   - Simpler stack, fewer abstractions
   - Direct H2 connection handling

---

## References

- Defiant repo: `github.com/dwerner/defiant`
- Monoio: `https://github.com/bytedance/monoio`
- Monoio-http: `https://github.com/monoio-rs/monoio-http`
- Original tonic: `https://github.com/hyperium/tonic`

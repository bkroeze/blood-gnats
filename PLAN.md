# `gnats` — NATS Client Library & CLI for Blood

## 1. Goals & Scope

Build **`gnats`**, a high-performance NATS client library and CLI written in Blood (`0.0.28+`), targeting feature parity with Go's official [`nats.go`](https://github.com/nats-io/nats.go) client and competitive/superior throughput and tail latency for publication on Blood library boards.

### Feature Parity Scope
- **Core NATS:** TCP transport, full wire protocol (`INFO`, `CONNECT`, `PUB`, `HPUB`, `SUB`, `UNSUB`, `MSG`, `HMSG`, `PING`, `PONG`, `+OK`, `-ERR`), `NATS/1.0` headers, NUID, Pub/Sub/QueueSub, Request/Reply (modern inbox mux + `503 No Responders`), buffered write coalescing, server pool discovery & reconnect with pending buffer, graceful `drain`, PING/PONG RTT & stale connection detection.
- **Auth & Transports:** User/password, token, NKey (Ed25519 nonce signing), JWT + `.creds` files, TLS/mTLS (pure-Blood default + pluggable `gnats.awslc` companion for production AWS-LC TLS 1.2/1.3), WebSocket (`ws://` and `wss://`).
- **JetStream (modern `jetstream` API):** Stream CRUD/Purge/GetMsg/DeleteMsg, `publish` & `publish_async` (`PubAckFuture`, dedup/expected headers), Consumer CRUD, Pull (`fetch`/`consume`/`messages`), Push, and Ordered consumers, full ack lifecycle (`ack`, `nak`, `nak_with_delay`, `in_progress`, `term`, `double_ack`).
- **Key-Value (`kv`):** Bucket CRUD, `get`, `put`, `create`, `update`, `delete`, `purge`, `history`, `keys`, `watch` / `watch_all`, revision CAS.
- **Object Store (`obj`):** Bucket CRUD, chunked streaming `put`/`get`, SHA-256 verification, `info`, `delete`, `seal`, `list`, `watch`.
- **Micro (`micro`):** Service/group/endpoint registration, `$SRV.PING` / `$SRV.INFO` / `$SRV.STATS` discovery, stats & error headers.
- **CLI (`gnats`):** Core commands (`pub`, `sub`, `req`, `reply`, `rtt`, `bench`) in Wave 3, extended with `stream`, `consumer`, `kv`, `obj`, `micro` in Wave 5.

### Explicit Non-Goals
- Deprecated `nats.go` APIs: `EncodedConn`, legacy `nats.JetStreamContext`, `oldRequestStyle`.
- Mechanical 1:1 Go signature cloning (e.g., detached GC-managed goroutines, `func(*Msg)` callbacks with shared mutable state). Instead, `gnats` uses Blood-idiomatic structured concurrency, linear handles, and typed channels.

---

## 2. Workspace & Package Layout

Replace the placeholder `hello/` directory with a root Blood workspace at `/home/bruce/Projects/blood-gnats/`:

```text
blood-gnats/
├── workspace.blood          # Workspace { members: ["gnats", "gnats.awslc", "gnats-cli", "bench"] }
├── PLAN.md                  # This document
├── gnats/                   # Pure Blood library (importable via `blood pkg add`)
│   ├── package.blood        # name: "gnats", no `main`, minimal caps, zero FFI
│   └── src/
│       ├── lib.blood        # Public facade & re-exports
│       ├── proto.blood      # Zero-alloc incremental wire parser & encoder
│       ├── headers.blood    # NATS/1.0 header codec & status codes
│       ├── nuid.blood       # 22-byte NUID generator
│       ├── subject.blood    # Subject validation & wildcard matching (*, >)
│       ├── options.blood    # Fluent connection options builder
│       ├── transport.blood  # Swappable Transport service (TCP/Poll/Uring, TLS, WS)
│       ├── auth.blood       # User/pass, token, NKey, JWT/.creds + Crypto service
│       ├── conn.blood       # Linear Conn handle, I/O tasks, flusher, reconnect, drain
│       ├── sub.blood        # Linear Sub handle, bounded Channel<Msg>, scoped handlers
│       ├── request.blood    # Inbox mux & request/reply router
│       ├── js/              # JetStream: client, stream, consumer, msg, api
│       ├── kv/              # Key-Value store over JetStream
│       ├── obj/             # Object Store over JetStream
│       └── micro/           # NATS Micro service framework
├── gnats.awslc/             # Optional FFI companion package (tls.awslc + crypto.awslc)
│   ├── package.blood        # name: "gnats.awslc", depends on gnats + tls.awslc + crypto.awslc
│   └── src/
├── gnats-cli/               # Executable CLI package (builds `gnats` binary)
│   ├── package.blood        # name: "gnats-cli", entry: "gnats_cli.main"
│   └── src/
└── bench/                   # Blood vs. Go (`nats.go`) benchmark & comparison suite
    ├── package.blood        # Blood microbenchmarks (`blood bench`) & E2E runner
    ├── src/
    ├── go/                  # Go `nats.go` microbenchmarks & E2E runner (go.mod)
    └── run_compare.sh       # Interleaved benchmark runner & Markdown table generator
```

### Why Separate Library & CLI Packages?
Blood's package rules prohibit fetched libraries from providing host layers (like `std.tasks.PoolTasks`) in a `main`, and any `main` in a library forces downstream apps to grant its capabilities. Keeping `gnats/` pure (no `main`, no FFI) makes `blood pkg add` frictionless for downstream Blood apps, while `gnats-cli/` owns the executable entry point and `gnats.awslc/` isolates FFI grants for users needing production AWS-LC TLS/crypto.

---

## 3. Blood-Idiomatic Concurrency & API Design

### Resource Ownership & Structured Concurrency
- **`Conn` is a linear handle:** Created via `gnats.connect(url, opts)` inside a `scope` or with an explicit lifecycle, and terminated cleanly via `Conn.drain(move c)` or `Conn.close(move c)`. No silent leaks or GC finalizers.
- **Dedicated I/O Loop:** Each `Conn` runs reader and writer tasks (`std.tasks.Tasks`) communicating via lock-free atomics, a `std.sync.WaitFlag` (flush kick), and a mutex-guarded coalescing write `Bytes` buffer.
- **Subscriptions are Channel-First + Scoped Handlers:**
  - `let sub = conn.subscribe("foo.>")?` returns a linear `Sub` handle backed by a bounded `std.sync.Channel<Msg>` (configurable `PendingLimits` for slow-consumer detection).
  - Pull style: `sub.next()` / `sub.next_timeout(dur)` / `sub.try_next()`.
  - Scoped callback style: `sub.for_each { msg => ... }` (runs inside caller's scope, clean cancellation via `CancelToken`).
  - Queue groups: `conn.queue_subscribe("jobs.*", "workers")?`.
  - Auto-unsub & drain: `sub.auto_unsub(n)?`, `Sub.drain(move sub)?`, `Sub.unsubscribe(move sub)?`.
- **Pluggable Services (Effects, no `dyn`):**
  - `Transport` service abstracts raw TCP (`std.sys.Net` + `std.sys.Poll`, with optional Linux `std.sys.Uring` fast path), TLS, WebSocket, and deterministic in-memory mock transports for unit tests.
  - `Crypto` service abstracts Ed25519 signing and SHA-256 hashing (pure-Blood default vs. `gnats.awslc`).
  - `TlsConnector` service abstracts TLS 1.3 pure-Blood (`tls.io`) vs. `tls.awslc` (TLS 1.2/1.3 + mTLS).

---

## 4. Performance & Zero-Allocation Architecture

To match or beat `nats.go` on both throughput and tail latency:

1. **Zero-Alloc Incremental Parser (`proto.blood`):**
   - Operates directly on a reusable `std.bytes.Bytes` read buffer via `std.bytes.Reader` and SIMD CRLF/space scanning (`std.simd` `u8x32` on x86-64-v3).
   - Handles arbitrary TCP frame splits cleanly without intermediate `str` allocations for command verbs, SIDs, or lengths.
   - Enforced in CI/tests with `@budget(max_heap_allocs: 0)` wrapper tests on frame parse/encode hot paths.
2. **Write Coalescing Flusher (`conn.blood`):**
   - Publishers append directly into a reusable outbound `Bytes` buffer (matching `nats.go`'s `bw` batching) and signal the writer task via `WaitFlag` only on empty-to-non-empty transitions.
   - Single `write` syscall flushes entire batches of `PUB`/`HPUB` frames, avoiding per-message syscall overhead.
   - Swaps double-buffers (`pending` vs. `flushing`) under a brief lock so publishers never block on socket writes unless the outbound buffer reaches `max_pending`.
3. **Hot-Path Allocation Discipline:**
   - Pre-sized `Bytes` buffers (`Bytes.with_capacity`), `clear()` + reuse instead of reallocation.
   - `std.sync.CachePadded<Atomic<u64>>` for hot counters (bytes/msgs in/out, pending counts).
   - Subject/SID lookup tables keyed by integer SID (`Vec` or dense slab) rather than string hashing on every inbound `MSG`.
4. **Build Flags for Benchmarks:**
   - `blood build --opt 3 --lto thin` (with `BLOOD_CPU=native` for local comparisons and `x86-64-v3` for portable baselines; optional PGO measurement).

---

## 5. Benchmark & Speed Comparison Suite (`bench/`)

### Local `nats-server` Setup
- Install native `nats-server` via `go install github.com/nats-io/nats-server/v2@latest`.
- Both `gnats` and Go `nats.go` (Go `1.27.5`) connect to the exact same local loopback `nats-server` instance to eliminate container/network variance.

### Tier 1: Microbenchmarks (`blood bench` vs. `go test -bench`)
- Wire protocol `MSG` / `HMSG` parsing (64B, 1KB payloads, batched 100 frames)
- Wire protocol `PUB` / `HPUB` encoding
- `NATS/1.0` header parse & encode
- NUID generation throughput
- Subject wildcard matching

### Tier 2: End-to-End Benchmarks (`gnats` vs. `nats.go`)
- **Publish throughput:** 0B, 64B, 1KB, 64KB payloads (msgs/sec & MB/sec)
- **Pub/Sub fan-out:** 1 pub → 1 sub, 1 pub → 4 subs
- **Request/Reply latency:** sequential & concurrent (p50, p95, p99, p99.9, req/sec)
- **Headers overhead:** `HPUB`/`HMSG` vs. `PUB`/`MSG`
- **JetStream (Wave 4+):** sync `publish`, async `publish_async` pipelined, pull `fetch` batch throughput

### Fairness & Reporting (`bench/run_compare.sh`)
- Interleaved runs (minimum 6 runs per scenario, alternating Blood and Go) with warmup.
- Captures CPU model, kernel, Blood version + build flags (`--opt 3 --lto thin`, noting Blood's checked integer arithmetic), Go version, `nats-server` version, heap allocs/op, and median ± MAD.
- Emits clean Markdown tables ready for Blood library board posts.

---

## 6. Testing & Verification Strategy

- **Unit & Property Tests (`verify`):** Arbitrary TCP chunking (1-byte, random splits) through the wire parser, malformed frame rejection, header round-trips, subject wildcard matrix, NUID uniqueness & monotonicity.
- **Allocation Budget Tests:** `@budget(max_heap_allocs: 0)` wrappers for parser, encoder, NUID, and subject matching.
- **Deterministic Simulation Tests:** Using `std.tasks.Tasks.Deterministic` + `SimClock` + mock `Transport` to deterministically test reconnect backoff/jitter, pending buffer flush on reconnect, PING/PONG stale disconnect, slow-consumer drops, and graceful drain ordering.
- **Live Integration Tests:** Spawning ephemeral `nats-server -p 0 -js` processes per test suite to verify real wire interoperability for Core NATS, Auth/TLS/WS, JetStream, KV, Object Store, and Micro.

---

## 7. Implementation Waves

| Wave | Theme | Deliverables |
|---|---|---|
| **Wave 1** | **Foundation & Core NATS** | Root workspace + `nats-server` setup; zero-alloc wire codec + headers + NUID + subject matcher; TCP transport + `Conn` I/O loop & write coalescing; Pub/Sub/Queue/Channel/Scoped handlers; Request/Reply inbox mux; Reconnect/failover/drain/PING-PONG + live integration tests. |
| **Wave 2** | **Auth & Transports** | NKey/JWT/`.creds` + Ed25519 + pluggable `Crypto` service; TLS/mTLS (`tls.io` default + `gnats.awslc` companion); WebSocket (`ws://`/`wss://`) transport + live TLS/Auth/WS tests. |
| **Wave 3** | **CLI & Benchmarks** | `gnats` CLI (`pub`, `sub`, `req`, `reply`, `rtt`, `bench`); Microbenchmark parity suite (`blood bench` vs `go test -bench`); E2E benchmark suite + interleaved comparison runner + board-ready report. |
| **Wave 4** | **JetStream** | `$JS.API.*` client + Stream CRUD/Purge/GetMsg/DeleteMsg; JetStream `publish` & `publish_async` (`PubAckFuture`, dedup/expected headers); Consumer CRUD + Pull/Push/Ordered consumers + full Ack lifecycle. |
| **Wave 5** | **KV, Object Store, Micro & Full CLI** | Key-Value store (`kv`); Object Store (`obj`) with chunked streaming & SHA-256; Micro (`micro`) service framework; CLI subcommands (`stream`, `consumer`, `kv`, `obj`, `micro`) + JetStream E2E benchmarks. |

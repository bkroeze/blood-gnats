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
│       ├── transport.blood  # TCP, TLS upgrade, RFC 6455 WebSocket framing
│       ├── auth.blood       # User/pass, token, NKey, JWT/.creds + Crypto service
│       ├── conn.blood       # Caller-driven polling, buffered writes, reconnect, drain
│       ├── sub.blood        # Linear Sub handle, bounded Channel<Msg>, receive loops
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

### Resource Ownership & Caller-Driven I/O

**One driver at a time per connection.** `Conn` is linear. Two tasks cannot drive the same connection concurrently. The caller performs reads and writes; no background task advances the connection. Finish with `Conn.drain(move c)?` or `Conn.close(move c)`.

`Transport` is a concrete linear handle over a TCP or TLS stream with optional RFC 6455 WebSocket framing. The connection manages readiness internally: it waits for `.Readable` when a receive would block and `.Writable` when a send or transport flush stalls. Callers pass a timeout to `Conn.poll`, not an interest mask.

### Receiving Messages

Each linear `Sub` has a bounded message channel. `Sub.next(mut s, mut c)?` and `Sub.next_timeout(mut s, mut c, timeout_ns)?` drive the connection while waiting. `s.try_next()` only checks the channel. To drive several subscriptions yourself:

1. Drain queued messages with `s.try_next()` for each subscription. Stop waiting on closed subscriptions.
2. When more input is needed, call `Conn.poll(mut c, .None)?` to wait indefinitely, `.Some(remaining_ns)` for a bounded wait, or `.Some(0u64)` to try a read without waiting for input.
3. Read the channels again and repeat, respecting any deadline. Poll parses and dispatches frames itself and services PING/PONG. Its return value counts frames, not messages for a particular subscription; a control frame or another subscription's message can wake the loop.

---

## 4. Performance & Buffering

1. **Zero-allocation incremental parser (`proto.blood`):** Parse frames from the connection's reusable receive buffer. Incomplete frames stay buffered across reads. The allocation claim concerns parsing, not message delivery or header construction.
2. **Batched writes (`conn.blood`):** `publish` and `publish_msg` append encoded `PUB` or `HPUB` frames to `c.tx`. A publish writes the batch inline when `auto_flush_bytes` is nonzero and the buffer reaches or exceeds that threshold. Zero disables this trigger.
   - To send a smaller batch before waiting for a reply, call `Conn.flush_pending(mut c)?`. Polling can flush control traffic but is not a general publish flush. For a server round trip, `Conn.flush(mut c)?` appends PING, writes the batch and waits for PONG.
   - The caller advances `tx_pos` across partial sends, retries interruptions and waits for writability up to the write deadline. After sending the batch it clears `tx` for reuse, resets the offset and drains the transport. A batch can take multiple writes.
3. **Build Flags for Benchmarks:**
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
- **Deterministic connection tests:** `blood test gnats -k scripted` runs without `nats-server`. `gnats/src/scripted_tests.blood` drives the caller-operated connection with a scripted `std.sys.Net`, `Clock.Test` and `Poll.Test`. It checks exact reconnect delays (fixed base plus attempt-derived jitter, not exponential backoff or a configurable seed), replay after a short write and reset, unanswered PINGs, drops at the subscription channel capacity, and drain ordering with an in-flight message.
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

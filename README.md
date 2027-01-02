<p align="center">
  <img src="images/gnats-logo.svg" alt="gnats" width="440">
</p>

<p align="center">
  <img src="images/gnats-icon.svg" alt="" width="28" align="middle">
  <strong>NATS client library, CLI &amp; benchmarks for Blood</strong>
</p>

`gnats` is a NATS client library, command-line client, and Go-`nats.go` comparison suite written in [Blood](https://github.com/blood-lang/blood) (`0.0.28`). It targets practical feature parity with `nats.go` for core NATS, JetStream, Key-Value, Object Store, and NATS Micro, with Blood-idiomatic linear resource ownership, explicit capabilities, and zero-allocation hot paths.

**Status:** Waves 1–5 implemented; Group 1 (core/transport/benchmark/workspace hardening) and Group 2 (JetStream/KV/Object Store/Micro hardening) complete. The 102 workspace tests include unit tests, scripted connection tests (`blood test gnats -k scripted`, no server required), and live `nats-server` interoperability tests.

## Workspace Layout

```text
blood-gnats/
├── workspace.blood       # Blood workspace; pins toolchain 0.0.28
├── gnats/                # Pure-Blood client library (no FFI, zero FFI in normal build)
│   └── src/
│       ├── conn.blood    # Linear connection, handshake, I/O poll, reconnect, drain
│       ├── transport.blood # TCP, TLS upgrade, RFC 6455 WebSocket framing
│       ├── proto.blood   # Incremental NATS wire parser/encoder
│       ├── headers.blood # NATS/1.0 header codec and status codes
│       ├── auth.blood    # NKey seeds/signatures, .creds files, base32/base64url
│       ├── options.blood # URL parsing, CONNECT JSON, Options builder
│       ├── sub.blood     # Linear Sub handles, bounded channels, unsubscribe
│       ├── request.blood # Inbox routing/request-reply
│       ├── js/           # JetStream API, streams, consumers, publish/acks
│       ├── kv/           # Key-Value store over JetStream
│       ├── obj/          # Object Store over JetStream
│       └── micro/        # NATS Micro services and discovery
├── gnats.awslc/          # Optional AWS-LC TLS/crypto backend (FFI companion)
├── gnats-cli/            # `gnats` executable and CLI tests
├── bench/                # Blood vs Go nats.go E2E + microbenchmark suite
│   ├── src/              # Blood E2E runner and `blood bench` microbenchmarks
│   ├── go/               # Go nats.go E2E runner and microbenchmarks
│   ├── run_compare.sh    # Interleaved benchmark runner
│   └── report.py         # Markdown report generator
├── LICENSE               # MIT
├── PLAN.md               # Design and implementation-wave plan
├── justfile              # Development, build, test, lint, and benchmark recipes
└── blood-lint.json       # Lint configuration (`gnats.Nuid` affine allowlist)
```

## Requirements

- Blood `0.0.28` (pinned in `workspace.blood`).
- `nats-server` on `PATH` for live integration tests and benchmarks. Tests use `-p -1 --ports_file_dir` and clean up their child processes.
- Go `1.27.5` and `nats.go v1.56.0` for the comparison benchmarks (in `bench/go`).
- Python 3 for `bench/report.py`.
- [`just`](https://just.systems/) for the development recipes defined in `justfile`.
- Linux x86-64 is the currently verified environment; the transport uses `std.sys.Poll` and is written portably, but other platforms are not part of the current test matrix.

## Build and Test

The repository's primary development interface is `justfile`. Run `just` with no arguments to list all recipes.

| Recipe | Action |
| --- | --- |
| `just check` | Typecheck the whole workspace (`blood check`). |
| `just lint [--fix]` | Lint the workspace (`blood lint`; pass `--fix` to apply safe fixes). |
| `just lint-dead` | Report dead code (`blood lint --dead`). |
| `just test [args]` | Run workspace tests (`blood test`); forward package/test filters, e.g. `just test gnats` or `just test -k nuid`. |
| `just scan [args]` | Run the Blood security scanner on the workspace (`blood-scanner scan .`); pass limit/output flags, e.g. `--fail-on-severity high`. |
| `just ci` | Run `check`, `lint`, `test`, and `scan` in sequence. |
| `just build` | Build the release CLI at `bin/gnats` (`--opt 3 --lto thin`, `BLOOD_CPU=native` by default). Override CPU with `BLOOD_CPU=x86-64-v3 just build`. |
| `just run [args]` | Build/run the CLI from source through `blood run gnats-cli -- ...`, e.g. `just run pub foo hi`. |
| `just install` | Build and install `bin/gnats` to `~/.local/bin/gnats` (override with `PREFIX=/path just install`). |
| `just serve [port]` | Start a local JetStream-enabled `nats-server` on `127.0.0.1:<port>` (default `4222`), storing data under `.blood/dev-js`. |
| `just bench [args]` | Run Blood microbenchmarks (`blood bench bench --samples 5 --min-ms 40`); pass extra flags as needed. |
| `just bench-compare [output.md]` | Run the interleaved Blood vs Go `nats.go` E2E + microbenchmark comparison via `./bench/run_compare.sh`. |
| `just bench-go` | Run only the Go `nats.go` microbenchmarks in `bench/go`. |
| `just clean` | Remove the `bin/` build directory. |

Example workflows:

```sh
# Full local validation
just ci

# Run only the library package tests, or filter by test name
just test gnats
just test -k nuid

# Use the local dev server from another terminal
just serve 4222

# Build, run, and install the CLI
just build
just run pub demo.hello hi
PREFIX="$HOME/.local/bin" just install

# Current comparison report
just bench-compare /tmp/gnats-vs-natsgo.md
```

Equivalent direct commands (used when `just` is unavailable):

```sh
blood check
blood lint
BLOOD_NO_VERDICT_CACHE=1 blood test
blood build gnats_cli.main -o bin/gnats --opt 3 --lto thin
```

`BLOOD_NO_VERDICT_CACHE=1` forces a fresh test run when desired; it can be combined with recipes, e.g. `BLOOD_NO_VERDICT_CACHE=1 just test`.

The workspace test suite covers unit tests, `@budget(max_heap_allocs: 0)` hot-path checks, deterministic transport/state tests, and live `nats-server` tests for core NATS, auth, TLS/WebSocket, JetStream, KV, Object Store, Micro, and the CLI.

## Library Overview

`gnats` is imported with `blood pkg add` or used through the workspace path. Connections and subscriptions are linear handles: `Conn.close(move c)` / `Conn.drain(move c)` and `Conn.unsubscribe(mut c, move sub)` / `Sub.unsubscribe(move sub, mut c)` are explicit cleanup points.

```blood
provide { std.sys.Host, crypto.Unaudited, tls.Unaudited } {
    let c = gnats.connect("nats://127.0.0.1:4222", gnats.Options.default())?
    defer gnats.Conn.close(move c)

    let sub = gnats.Conn.subscribe(mut c, "demo.>")?

    gnats.Conn.publish(mut c, "demo.hello", b"hello")?
    gnats.Conn.flush(mut c)?

    let msg = gnats.Sub.next_timeout(mut sub, mut c, 1_000_000_000)?
    assert std.text.from_utf8_lossy(msg.payload.view_of()) == "hello"
    gnats.Conn.unsubscribe_quiet(mut c, move sub)
}
```

Useful entry points:

- **Connection/options:** `connect(url, Options.default())`, `Options.with_servers`, `with_user_pass`, `with_token`, `with_nkey_seed`, `with_jwt`, `with_creds_file`, `with_tls_ca_file`, `with_tls_server_name`, reconnect/write/flush timeouts, `with_auto_flush_bytes`.
- **Core messaging:** `Conn.publish`, `Conn.publish_msg`, `Conn.subscribe`, `Conn.queue_subscribe`, `Conn.subscribe_with`, `Sub.next`, `Sub.next_timeout`, `Sub.try_next`, `Sub.for_each`, `Sub.auto_unsub`, `Conn.request`, `Conn.request_msg`, `Conn.poll`, `Conn.flush`, `Conn.flush_pending`, `Conn.drain`, `Conn.close`.
- **State/observability:** `Conn.is_connected`, `Conn.max_payload`, `Conn.headers_supported`, `Conn.connect_urls`, `Conn.current_server_url`, `Conn.reconnects`, `Conn.dropped_messages`, `Conn.poll`, `Conn.subscription_count`.
- **JetStream:** `js_stream_{create,update,info,delete,purge,purge_filter,list,names,get_msg,get_last_msg,delete_msg}`, `js_consumer_{create,update,info,delete}`, `js_pull_{fetch,fetch_no_wait,consume,next}`, `js_push_subscribe` / `JsPushConsumer.{next,close}`, `js_ordered_consumer` / `JsOrderedConsumer.{next,close}`, `js_publish`, `js_publish_async`, `js_async_publisher`, `js_async_publish`, `js_async_wait_one`, `js_async_wait_all`, `JsMessage.{ack,ack_async,double_ack,nak,nak_with_delay,in_progress,term}`.
- **KV:** bucket `create`, `bind`, `delete`, `status`, `names`; `KvBucket.{get,get_revision,put,create,update,delete,purge,history,keys,watch,watch_all}`; `KvWatcher.{next,close}`; `kv_valid_key`, `kv_valid_search`.
- **Object Store:** bucket `create`, `bind`, `delete`, `status`, `names`; `obj_{put,put_bytes,get_bytes,info,delete,seal,list,list_all,watch}`; `ObjWatcher.{next,close}`.
- **Micro:** `MicroService.{new,add_metadata,add_endpoint,add_group,add_group_endpoint,reset_stats}`, `micro_serve`, `MicroServer.{serve_one,respond,record_request,service,close}`, `micro_discover`, `micro_ping`, `micro_info`, `micro_stats`.

## Implementation Status

### Core NATS — implemented

- TCP transport with buffered incremental reads and coalesced writes.
- Full wire protocol: `INFO`, `CONNECT`, `PUB`, `HPUB`, `SUB`, `UNSUB`, `MSG`, `HMSG`, `PING`, `PONG`, `+OK`, `-ERR`, including partial/coalesced frames and strict CRLF/length validation.
- `NATS/1.0` header encoding/parsing, status messages, `503 No Responders`.
- Subject validation/matching (`*`, `>`), queue groups, auto-unsubscribe, bounded subscription channels with drop accounting.
- Request/reply over multiplexed inbox subjects with per-inbox reply routes; sync requests and async JetStream publishers do not drop or consume each other's replies.
- Server pool parsing and `INFO` discovery URL merge (bounded), round-robin failover, reconnect with jittered wait, pending-buffer replay, PING/PONG stale detection, graceful `drain`.
- NUID generation with rollover-safe random refill; Ed25519 NKey signing; JWT/`.creds` loading.

### Transports, Auth & TLS — implemented

- URL schemes: `nats://`, `tls://`, `ws://`, `wss://` (including URL userinfo credentials).
- Server-authenticated TLS with CA bundle and SNI override, TLS upgrade handshake timeout, and WebSocket RFC 6455 framing with masked client frames, PONG handling, fragmentation checks, and bounded frame/control sizes.
- Pure-Blood default TLS backend (`tls.io`) and optional AWS-LC FFI backend exposed through `gnats.awslc.Backend`.
- Authentication: user/password, token, NKey seed nonce signing, JWT, and `.creds` file.
- Negative TLS coverage includes wrong CA, SNI/server-name mismatch, and AWS-LC Ed25519 signature verification.

### JetStream — implemented

- Stream CRUD, filtered purge, message get/delete, stream list/names with offset pagination and null-safe empty-account decoding.
- Structured `Error.JsApi { code, err_code, description }` with error-envelope decoding before full response decoding; missing KV/object entries are mapped only from `err_code 10037`, while bucket errors such as `10059` surface structurally.
- Sync publish and pipelined async publish with deduplication/expected-sequence headers, bounded `max_ack_pending` backpressure, explicit 503/status ack failures, and slot cleanup before ack parsing.
- Durable/ephemeral consumer CRUD; pull fetch (client timeout cushioned beyond server expiry, 409 consumer status surfaced), push consumers (overall timeout preserved across heartbeats, flow-control replies and `Nats-Consumer-Stalled` handled), and ordered consumers tracked by `consumer_seq` with `start_seq == 0` handling and deleted-sequence recovery.
- Full ack lifecycle: `ack`, `ack_async`, `double_ack`, `nak`, `nak_with_delay`, `in_progress`, `term`.
- `$JS.ACK` metadata parsing validates the `$JS.ACK` prefix and front-indexes legacy and ADR-37 formats (including trailing tokens).

### Key-Value — implemented

- Bucket CRUD/status/names, revision CAS, `get`, `get_revision`, `put`, `create`, `update`, `delete`, `purge`, `history`, `keys`, `watch`/`watch_all`.
- `KvBucket.get` parses stored timestamps into `created_ns`; `keys()` uses a `last_per_subject` consumer with headers-only delivery.
- Watchers use push consumers with flow control and 5-second idle heartbeats; teardown unsubscribes and deletes ephemeral consumers.
- `kv_valid_key` uses subject-token validation; `kv_valid_search` validates watch patterns.

### Object Store — implemented

- Bucket CRUD/status/names, chunked `put`/`put_bytes` and `get_bytes`, metadata/list/list-all/info/delete/seal/watch.
- Streaming SHA-256 digest computation through `std.crypto.Sha256` on write and read (custom `sha256.blood` removed).
- Reads fetch bounded batches (`OBJ_FETCH_BATCH_MAX = 64`) with consumer-sequence continuity and idle timeouts; truncated reads and missing/unsupported digest prefixes are rejected instead of silently returning short or unverified data.
- Failed chunk/metadata writes attempt chunk cleanup; seal/update preserves modeled stream `compression` and `metadata` fields (and consumer `metadata`).

### Micro — implemented

- Service metadata, groups, endpoints, endpoint stats (`record_request`, `reset_stats`), JSON ping/info/stats payloads.
- Discovery control subscriptions for `$SRV.PING`, `$SRV.INFO`, `$SRV.STATS` are broadcast (no queue group) so every instance answers; `$SRV.PING`/`INFO`/`STATS` discovery collects all responders.
- Zero-instance discovery returns empty; `micro_ping`/`micro_info`/`micro_stats` map absence/503 to `Error.NoResponders`.
- Micro error headers reject CR/LF/NUL; `MicroServer.respond` replies before recording stats so an unknown endpoint name cannot drop the reply.
- Service IDs fail closed if random entropy is unavailable.

### CLI — implemented

Build with `just build` (outputs `bin/gnats`); `just install` installs it into `${PREFIX:-$HOME/.local/bin}`. Direct command: `blood build gnats_cli.main -o bin/gnats --opt 3 --lto thin`.

```sh
./gnats -s nats://127.0.0.1:4222 pub demo.hello "hello"
./gnats -s nats://127.0.0.1:4222 sub 'demo.>' --count 5
./gnats -s nats://127.0.0.1:4222 req demo.echo "ping"
./gnats -s nats://127.0.0.1:4222 stream names
./gnats -s nats://127.0.0.1:4222 kv get MYBUCKET key
./gnats -s nats://127.0.0.1:4222 obj list MYBUCKET
./gnats -s nats://127.0.0.1:4222 micro ping --service MySvc
```

Global/common flags: `-s/--server` (default `NATS_URL` or `nats://127.0.0.1:4222`), `--creds`, `--nkey`, `-u/--user`, `-p/--password`, `--token`, `--tlsca`, `--timeout`, `--name`; `--tlscert` and `--tlskey` are accepted only to report the deferred mTLS limitation.

Subcommands: `pub`, `sub`, `req`, `reply`, `rtt`, `bench`, `stream`, `consumer`, `kv`, `obj`, `micro`. Limits (`--count`, batch size, chunk size, payload sizes, timeouts) are validated before connecting; binary payloads (including stdin `-`) are preserved without UTF-8 assumptions; broken pipes fail cleanly.

### Benchmarks — implemented

`bench/run_compare.sh` builds Blood (`--opt 3 --lto thin`, native CPU by default) and Go runners, starts one local JetStream-enabled `nats-server`, and runs alternating Blood/Go rounds:

- E2E: publish (0B/64B/1KB/64KB), pub/sub fan-out (1 and 4), request/reply latency/throughput, headers overhead, JetStream sync publish, async publish, and pull fetch.
- Microbenchmarks: `blood bench` vs `go test -bench` for wire parsing/encoding, headers, NUID, and subject matching.
- Reports include toolchain/hardware metadata, median ± MAD (minimum 6 rounds), and Markdown tables.
- Run with `just bench-compare [output.md]` (or `./bench/run_compare.sh [output.md]`); `just bench` and `just bench-go` run the microbenchmark halves independently.

## Current Timing Comparisons

Measured **2026-12-31** on:

- CPU: AMD Ryzen 7 7735U with Radeon Graphics
- Kernel: Linux 7.3.11-2-omarchy x86_64
- Blood: `blood 0.0.28 (#de7e0ab5, store vintage #b6a0044a)` (`--opt 3 --lto thin`, `BLOOD_CPU=native`)
- Go: `go1.27.5 linux/amd64`; `nats.go v1.56.0`; `nats-server v2.15.4`
- E2E scale: 1; 6 alternating rounds per language, median ± MAD; loopback only.

> For throughput rows, Blood/Go > 1 means Blood is faster; for latency rows, Blood/Go < 1 means Blood is faster. These are single-machine loopback results, not a universal performance guarantee.

### End-to-End (`gnats` vs `nats.go`)

| Scenario | Metric | Blood (gnats, median ± MAD) | Go (nats.go, median ± MAD) | Blood/Go |
| --- | --- | ---: | ---: | ---: |
| pub_0b | msgs/s | 6.06M ± 364.98k | 5.71M ± 432.03k | 1.06x |
| pub_64b | msgs/s | 4.76M ± 336.42k | 5.26M ± 669.75k | 0.90x |
| pub_64b | MB/s | 290.4 ± 20.53 | 320.8 ± 40.88 | 0.90x |
| pub_1kb | msgs/s | 2.94M ± 153.16k | 2.39M ± 118.40k | 1.23x |
| pub_1kb | MB/s | 2.88k ± 149.6 | 2.33k ± 115.6 | 1.23x |
| pub_64kb | msgs/s | 38.72k ± 11.39k | 46.06k ± 1.95k | 0.84x |
| pub_64kb | MB/s | 2.42k ± 711.8 | 2.88k ± 121.7 | 0.84x |
| pubsub_1 | msgs/s | 946.77k ± 83.95k | 1.52M ± 277.73k | 0.62x |
| pubsub_1 | MB/s | 57.79 ± 5.12 | 92.72 ± 16.95 | 0.62x |
| pubsub_4 | msgs/s | 1.46M ± 12.98k | 1.56M ± 61.93k | 0.94x |
| pubsub_4 | MB/s | 89.31 ± 0.792 | 94.93 ± 3.78 | 0.94x |
| req_64b | req/s | 21.39k ± 591.5 | 17.12k ± 900.5 | 1.25x |
| req_64b | p50 (µs) | 44.93 ± 0.781 | 54.70 ± 3.43 | 0.82x |
| req_64b | p95 (µs) | 56.38 ± 3.35 | 73.92 ± 4.50 | 0.76x |
| req_64b | p99 (µs) | 66.41 ± 6.54 | 91.46 ± 6.90 | 0.73x |
| headers_64b | msgs/s | 2.80M ± 132.62k | 2.54M ± 216.12k | 1.10x |
| headers_64b | MB/s | 171.0 ± 8.09 | 155.1 ± 13.19 | 1.10x |
| js_pub_256b | msgs/s | 29.35k ± 2.37k | 23.22k ± 534.0 | 1.26x |
| js_pub_256b | MB/s | 7.17 ± 0.578 | 5.67 ± 0.130 | 1.26x |
| js_pub_async_256b | msgs/s | 139.84k ± 3.54k | 220.10k ± 4.31k | 0.64x |
| js_pub_async_256b | MB/s | 34.14 ± 0.865 | 53.73 ± 1.05 | 0.64x |
| js_fetch_256b | msgs/s | 211.52k ± 22.41k | 217.63k ± 31.86k | 0.97x |
| js_fetch_256b | MB/s | 51.64 ± 5.47 | 53.13 ± 7.78 | 0.97x |

### Microbenchmarks (per operation, median ns/iter)

| Benchmark | Blood ns/op | Go ns/op | Blood/Go | Blood allocs | Go allocs |
| --- | ---: | ---: | ---: | ---: | ---: |
| bench_msg_parse_64 | 29.47 | 23.86 | 1.23x | 0.00 | 0.00 |
| bench_msg_parse_1k | 31.44 | 25.60 | 1.23x | 0.00 | 0.00 |
| bench_msg_parse_batch100 | 2957.33 | 2423.00 | 1.22x | 0.00 | 0.00 |
| bench_hmsg_parse_64 | 41.56 | 28.44 | 1.46x | 0.00 | 0.00 |
| bench_hmsg_parse_1k | 42.98 | 29.83 | 1.44x | 0.00 | 0.00 |
| bench_pub_encode_64 | 11.96 | 10.65 | 1.12x | 0.00 | 0.00 |
| bench_pub_encode_1k | 20.42 | 19.76 | 1.03x | 0.00 | 0.00 |
| bench_hpub_encode_64 | 17.42 | 20.74 | 0.84x | 0.00 | 0.00 |
| bench_headers_encode | 77.99 | 25.19 | 3.10x | 0.00 | 0.00 |
| bench_headers_parse | 194.83 | 322.00 | 0.61x | 4.00 | 10.00 |
| bench_nuid_next | 1.17 | 29.17 | 0.04x | 0.00 | 1.00 |
| bench_subject_match_literal | 15.98 | 18.24 | 0.88x | 0.00 | 0.00 |
| bench_subject_match_wildcard | 24.80 | 23.27 | 1.07x | 0.00 | 0.00 |
| bench_subject_validate | 13.47 | 19.80 | 0.68x | 0.00 | 0.00 |

Notes:
- Blood E2E runner: `bench/src/e2e_main.blood`; Go runner: `bench/go/cmd/e2e/main.go` (`nats.go`).
- Go microbenchmarks use equivalent hand-written wire/header/subject codecs in `bench/go/micro_test.go` because `nats.go`'s parser is internal; NUID uses `github.com/nats-io/nuid`.
- `blood bench` checks zero-allocation hot paths; `bench/micro.blood` includes a `heap_allocs` guard test.
- The benchmark build may warn that Clang `23.1.5` has a known loop-vectorization miscompile at `-O2/-O3`; the report above was generated with the workspace's installed toolchain. Use Clang `23.1.8+` (or `BLOOD_CC`) for production optimization builds.

## Known Limitations

### mTLS is deferred

Mutual TLS (client certificate authentication) is **not implemented** in the current transport/options layer:

- `Options`/`Conn` support server authentication via `with_tls_ca_file` and `with_tls_server_name` for `tls://` and `wss://` URLs, but there is no API for loading a client certificate + private key or configuring client-certificate verification.
- The CLI exposes `--tlscert` and `--tlskey`, but rejects them with an explicit error (`mTLS client certificates are deferred...`) rather than silently ignoring them.
- `gnats.awslc` replaces the TLS/crypto backend with AWS-LC FFI but does not add client-certificate plumbing to `Options`; mTLS remains a transport/options gap, not just a missing CLI flag.
- Server-auth TLS tests (valid CA, wrong CA, hostname mismatch, wss) pass; mTLS handshake tests are intentionally absent until the upstream Blood TLS client API supports client certificates.

### Other current limitations

- **Deprecated `nats.go` APIs are intentionally not implemented:** `EncodedConn`, legacy `nats.JetStreamContext`, and `oldRequestStyle`.
- **JetStream configuration coverage is typed and partial:** common stream/consumer fields plus `compression`/`metadata` preservation are modeled, but server-side extras outside those types (for example consumer `backoff`, limits, or custom stream fields not represented in `JsStreamConfig`) may not round-trip through read-modify-write updates. API responses with unmodeled fields are decoded by ignoring unknown fields; updates only send modeled fields.
- **Server discovery:** `INFO.connect_urls` discovery and explicit `Options.with_servers` are supported; DNS SRV discovery and NATS cluster administration APIs are not.
- **Micro server execution is caller-driven:** `micro_serve` registers control subscriptions and returns a linear `MicroServer`; the caller must run `MicroServer.serve_one` in its own loop/task. The CLI `micro` command only performs discovery (`ping`, `info`, `stats`), not service hosting.
- **`just serve` is a foreground development server:** it writes JetStream state to `.blood/dev-js`, which is ignored by git; stop it with `Ctrl-C` and use `just test`/`just bench-compare` for isolated ephemeral servers.
- **Object Store / KV** cover the common client workflows, not every `nats.go` KV/Object convenience helper (for example object links are not modeled as a first-class `options.link` field, and bucket configuration exposes the modeled subset).
- **Platform scope:** verified on Linux x86-64 with the current Blood/Poll backend. Other operating systems and architectures have no dedicated CI coverage in this repository.
- **Performance numbers are hardware- and compiler-specific:** E2E and microbenchmark results above are loopback measurements on one machine; Blood's checked integer arithmetic and Clang optimizer behavior can shift results across toolchains.

## License

MIT — Copyright (c) 2026 Bruce Kroeze <bkroeze@gmail.com>. See [`LICENSE`](LICENSE).

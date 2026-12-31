# Development commands for gnats (Blood NATS client library + CLI).

set shell := ["bash", "-euo", "pipefail", "-c"]

# Default: list available recipes.
default:
    @just --list

# Typecheck the whole workspace.
check:
    blood check

# Run workspace tests; pass a package or filter, e.g. `just test gnats` or `just test -k nuid`.
test *args:
    blood test {{args}}

# Run the Blood security scanner; pass limits or output flags, e.g. `just scan --fail-on-severity high`.
scan *args:
    blood-scanner scan . {{args}}

# Typecheck, lint, test, and scan the workspace.
ci: check lint test scan

# Lint the workspace; pass --fix to apply safe fixes.
lint *args:
    blood lint {{args}}

# Report dead code.
lint-dead:
    blood lint --dead

# Build the release CLI at bin/gnats.
build:
    mkdir -p bin
    BLOOD_CPU=${BLOOD_CPU:-native} blood build gnats_cli.main -o bin/gnats --opt 3 --lto thin

# Build and run the CLI; e.g. `just run pub foo hi`.
run *args:
    blood run gnats-cli -- {{args}}

# Install the release CLI into ~/.local/bin (override with PREFIX=/path).
install: build
    install -Dm755 bin/gnats "${PREFIX:-$HOME/.local/bin}/gnats"

# Start a local JetStream-enabled nats-server for development.
serve port="4222":
    mkdir -p .blood/dev-js
    nats-server -a 127.0.0.1 -p {{port}} -js -sd .blood/dev-js

# Run Blood microbenchmarks (protocol, headers, NUID, subjects).
bench *args:
    blood bench bench --samples 5 --min-ms 40 {{args}}

# Run the interleaved gnats vs Go nats.go comparison (optional output .md path).
bench-compare *args:
    ./bench/run_compare.sh {{args}}

# Run the Go nats.go microbenchmarks.
bench-go:
    cd bench/go && go test -bench . -benchmem -benchtime=250ms

# Remove build artifacts.
clean:
    rm -rf bin

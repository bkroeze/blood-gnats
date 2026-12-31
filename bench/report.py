#!/usr/bin/env python3
"""Render interleaved Blood gnats vs Go nats.go results as Markdown tables."""
from __future__ import annotations

import json
import os
import re
import sys
from collections import defaultdict
import statistics


GO_BENCH_MAP = {
    "MsgParse64": "bench_msg_parse_64",
    "MsgParse1K": "bench_msg_parse_1k",
    "MsgParseBatch100": "bench_msg_parse_batch100",
    "HmsgParse64": "bench_hmsg_parse_64",
    "HmsgParse1K": "bench_hmsg_parse_1k",
    "PubEncode64": "bench_pub_encode_64",
    "PubEncode1K": "bench_pub_encode_1k",
    "HpubEncode64": "bench_hpub_encode_64",
    "HeadersEncode": "bench_headers_encode",
    "HeadersParse": "bench_headers_parse",
    "NuidNext": "bench_nuid_next",
    "SubjectMatchLiteral": "bench_subject_match_literal",
    "SubjectMatchWildcard": "bench_subject_match_wildcard",
    "SubjectValidate": "bench_subject_validate",
}


def read_cpu_model() -> str:
    try:
        with open("/proc/cpuinfo", encoding="utf-8", errors="replace") as f:
            for line in f:
                if line.lower().startswith("model name"):
                    return line.split(":", 1)[1].strip()
    except OSError:
        pass
    return "unknown"


def parse_kv(line: str) -> dict[str, str]:
    out = {}
    for tok in line.strip().split():
        if "=" in tok:
            k, v = tok.split("=", 1)
            out[k] = v
    return out


def load_e2e(path: str):
    # scenario -> lang -> metric -> list of values
    data = defaultdict(lambda: defaultdict(lambda: defaultdict(list)))
    order = []
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            scenario, lang, _round, payload = line.split("\t", 3)
            if scenario not in order:
                order.append(scenario)
            kv = parse_kv(payload)
            for k, v in kv.items():
                if k in ("lang", "mode"):
                    continue
                try:
                    data[scenario][lang][k].append(float(v))
                except ValueError:
                    pass
    return order, data


def median(vals: list[float]) -> float:
    return float(statistics.median(vals)) if vals else 0.0


def mad(vals: list[float]) -> float:
    if not vals:
        return 0.0
    m = median(vals)
    return float(statistics.median([abs(v - m) for v in vals]))


def summary(vals: list[float]):
    return median(vals), mad(vals)


def fmt_num(x: float) -> str:
    if x >= 1_000_000:
        return f"{x / 1_000_000:.2f}M"
    if x >= 1_000:
        return f"{x / 1_000:.2f}k"
    if x >= 100:
        return f"{x:.1f}"
    if x >= 1:
        return f"{x:.2f}"
    return f"{x:.3f}"


def metric_rows(scenario: str, data):
    # Emit rows: (metric label, blood median, blood mad, go median, go mad, higher_is_better)
    b = data[scenario]["blood"]
    g = data[scenario]["go"]

    def get(lang, key, scale=1.0):
        d = b if lang == "blood" else g
        m, spread = summary(d.get(key, []))
        return m / scale, spread / scale

    if "req_per_sec" in b or "req_per_sec" in g:
        br, brm = get("blood", "req_per_sec")
        gr, grm = get("go", "req_per_sec")
        rows = [("req/s", br, brm, gr, grm, True)]
        for label, key in (("p50 (µs)", "p50_ns"), ("p95 (µs)", "p95_ns"), ("p99 (µs)", "p99_ns")):
            bm, bmad = get("blood", key, 1000.0)
            gm, gmad = get("go", key, 1000.0)
            rows.append((label, bm, bmad, gm, gmad, False))
        return rows
    bm, bmad = get("blood", "msgs_per_sec")
    gm, gmad = get("go", "msgs_per_sec")
    rows = [("msgs/s", bm, bmad, gm, gmad, True)]
    bm, bmad = get("blood", "bytes_per_sec", 1_048_576.0)
    gm, gmad = get("go", "bytes_per_sec", 1_048_576.0)
    if bm != 0.0 or gm != 0.0:
        rows.append(("MB/s", bm, bmad, gm, gmad, True))
    return rows


def load_blood_micro(path: str):
    with open(path, encoding="utf-8") as f:
        doc = json.load(f)
    out = {}
    for b in doc.get("benchmarks", []):
        name = b["name"]
        key = name.removeprefix("bench.")
        stats = b.get("stats", {})
        out[key] = {
            "ns": stats.get("median_ns_per_iter", 0.0),
            "mbps": b.get("mb_per_sec", 0.0),
            "allocs": stats.get("allocs_per_iter", 0.0),
        }
    return out


GO_LINE_RE = re.compile(
    r"^(Benchmark\w+?)(?:-\d+)?\s+\d+\s+([\d.]+)\s+ns/op"
    r"(?:\s+([\d.]+)\s+MB/s)?"
    r"(?:\s+(\d+)\s+B/op\s+(\d+)\s+allocs/op)?"
)


def load_go_micro(path: str):
    out = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            m = GO_LINE_RE.match(line.strip())
            if not m:
                continue
            go_name, ns, mbps, bop, allocs = m.groups()
            raw = go_name.removeprefix("Benchmark")
            key = GO_BENCH_MAP.get(raw)
            if not key:
                continue
            out[key] = {
                "ns": float(ns),
                "mbps": float(mbps) if mbps else 0.0,
                "allocs": float(allocs) if allocs is not None else 0.0,
                "bop": float(bop) if bop is not None else 0.0,
            }
    return out


def main() -> int:
    if len(sys.argv) != 4:
        print(__doc__, file=sys.stderr)
        return 2
    raw_path, blood_micro_path, go_micro_path = sys.argv[1:]
    order, e2e = load_e2e(raw_path)
    blood_micro = load_blood_micro(blood_micro_path)
    go_micro = load_go_micro(go_micro_path)

    print("# gnats vs nats.go benchmark report")
    print()
    print("Machine and toolchain:")
    print()
    print(f"- CPU: {read_cpu_model()}")
    print(f"- Kernel: {os.environ.get('BENCH_KERNEL', 'unknown')}")
    print(f"- Blood: {os.environ.get('BENCH_BLOOD_VERSION', 'unknown')} (`--opt 3 --lto thin`, `BLOOD_CPU={os.environ.get('BENCH_BLOOD_CPU', 'native')}`)")
    print(f"- Go: {os.environ.get('BENCH_GO_VERSION', 'unknown')}")
    print(f"- nats.go: v1.56.0")
    print(f"- nats-server: {os.environ.get('BENCH_NATS_VERSION', 'unknown')}")
    print(f"- E2E scale: {os.environ.get('BENCH_SCALE', '1')}")
    print()
    rounds = os.environ.get("BENCH_ROUNDS", "6")
    print(f"Protocol: one local loopback nats-server; E2E runs interleaved alternating rounds ({rounds} per language, median ± MAD);")
    print("microbenchmarks use `blood bench --samples 5 --min-ms 40` and `go test -bench -benchmem -benchtime=250ms`.")
    print("For throughput rows, Blood/Go > 1 means Blood is faster; for latency rows, Blood/Go < 1 means Blood is faster.")
    print()
    print("## End-to-end (live nats-server, loopback)")
    print()
    print("| Scenario | Metric | Blood (gnats, median ± MAD) | Go (nats.go, median ± MAD) | Blood/Go |")
    print("| --- | --- | ---: | ---: | ---: |")
    for scenario in order:
        for label, bval, bmad, gval, gmad, _higher in metric_rows(scenario, e2e):
            ratio = bval / gval if gval else 0.0
            ratio_text = f"{ratio:.2f}x" if gval else "—"
            print(
                f"| {scenario} | {label} | {fmt_num(bval)} ± {fmt_num(bmad)} | "
                f"{fmt_num(gval)} ± {fmt_num(gmad)} | {ratio_text} |"
            )
    print()
    print("## Microbenchmarks (per operation, median ns/iter)")
    print()
    print("| Benchmark | Blood ns/op | Go ns/op | Blood/Go | Blood MB/s | Go MB/s | Blood allocs | Go allocs |")
    print("| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |")
    micro_order = [
        "bench_msg_parse_64",
        "bench_msg_parse_1k",
        "bench_msg_parse_batch100",
        "bench_hmsg_parse_64",
        "bench_hmsg_parse_1k",
        "bench_pub_encode_64",
        "bench_pub_encode_1k",
        "bench_hpub_encode_64",
        "bench_headers_encode",
        "bench_headers_parse",
        "bench_nuid_next",
        "bench_subject_match_literal",
        "bench_subject_match_wildcard",
        "bench_subject_validate",
    ]
    for key in micro_order:
        b = blood_micro.get(key)
        g = go_micro.get(key)
        if not b and not g:
            continue
        bns = (b or {}).get("ns") or 0.0
        gns = (g or {}).get("ns") or 0.0
        bmb = (b or {}).get("mbps") or 0.0
        gmb = (g or {}).get("mbps") or 0.0
        balloc = (b or {}).get("allocs") or 0.0
        galloc = (g or {}).get("allocs") or 0.0
        ratio = bns / gns if gns else 0.0
        print(
            f"| {key} | {bns:.2f} | {gns:.2f} | {ratio:.2f}x | "
            f"{bmb:.1f} | {gmb:.1f} | "
            f"{balloc:.2f} | {galloc:.2f} |"
        )
    print()
    print("Notes:")
    print("- Blood E2E runner is `bench/src/e2e_main.blood`; Go E2E runner is `bench/go/cmd/e2e/main.go` using nats.go.")
    print("- Go microbenchmarks use equivalent hand-written wire/header/subject codecs in `bench/go/micro_test.go` because nats.go's parser is internal; NUID uses `github.com/nats-io/nuid`.")
    print("- `blood bench` enforces zero-alloc hot paths; `bench/micro.blood` includes a heap_allocs guard test.")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())

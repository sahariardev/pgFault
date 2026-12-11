# Performance budgets and gates

pgFault is a proxy: every message pays for framing, matching, and (only when a
rule needs it) body work. The budgets below are the contract the tests enforce.
Numbers are **added** cost versus a direct connection on the same machine.

## Budgets

| Path | Metric | Target | Gate |
|---|---|---|---|
| Chaos matching, 1 rule | per message | < 1 µs | unit test |
| Chaos matching, 20 rules | per message | < 3 µs | unit test |
| Fast path | allocations per message | < 0.05 | `tests/alloc.rs` |
| Raw passthrough | added round-trip p50 / p99 | < 50 / 200 µs | nightly harness |
| Framed passthrough, no match | added round-trip p50 / p99 | < 80 / 300 µs | nightly harness |
| Framed + session state | added round-trip p50 / p99 | < 90 / 320 µs | nightly harness |
| Throughput | proxied tps ÷ direct tps | ≥ 0.80 | nightly `pgbench` |
| Idle session memory | RSS delta ÷ sessions | < 64 KiB | nightly harness |
| Streaming memory | peak RSS during 512 MiB `COPY` | < 64 MiB above baseline | integration |

Noise tolerance before a change is called a regression: **±15 % on p50** and
**±25 % on p99**. The comparison logic lives in `crates/pgfault-core/src/perf.rs`.

## Method

1. Measure the baseline in the same run, on the same machine, with the same
   client binary. Never compare against a stored absolute number.
2. Warm up and discard: 5 % warmup, at least 1,000 iterations.
3. Report percentiles, not means; subtract per percentile.
4. One variable per run: `raw`, `framed`, chaos with N rules.
5. Record provenance: git SHA, mode, rule count, iterations, CPU, and whether the
   proxy ran in-process or as a subprocess.
6. A gate failure is a fix or a documented budget change with numbers — never a
   silent threshold bump.

## What runs now

```bash
# matcher budget: 0 / 1 / 20 rules (debug build)
cargo test -p pgfault-core --lib chaos::plan::tests::chaos_match_cost

# allocation gate: < 0.05 allocations/message
cargo test -p pgfault-core --test alloc

# TCP_NODELAY is asserted on accepted sockets
cargo test -p pgfault-core --lib proxy::server::tests::accepted_sockets_enable_tcp_nodelay

# end-to-end throughput and latency against a real PostgreSQL (CI / Docker)
PGFAULT_E2E=1 cargo test -p pgfault --test e2e -- --nocapture
```

The nightly E2E workflow starts PostgreSQL 14 and 18, runs the chaos scenario and
`pgbench -S`, and uploads logs on failure. See `.github/workflows/e2e.yml`.

## Caveats

- Loopback exaggerates per-message cost because the mechanical round trip is
  tiny. The E2E harness prints the local RTT with every result.
- Debug builds are slower than release; the matcher gate uses generous headroom,
  while the nightly job measures release builds.
- `stall` is a forwarding delay at the hook layer; it is not a read-side pause.
- Semantic decoding/AST budgets (tasks 13–16) are not in this release.

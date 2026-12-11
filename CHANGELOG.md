# Changelog

## v0.1.0 — 2026-12-11

The first usable release: protocol-safe chaos for PostgreSQL, driven over HTTP.

### Added

- **Chaos core** — validated rule model, compiled matcher, immutable priority
  plan, per-session `skip`/`count` budgets, seeded ChaCha8 draws, and a decision
  log.
- **Actions** — `delay`, `stall`, `drop`, `duplicate`, `replace`, `truncate`,
  `error_response`, `notice`, `terminate`, `tcp_reset`, with `safe`/`raw`
  policy and explicit `injected` / `refused` / `degraded` outcomes.
- **Protocol safety** — suppression window, synthesized `ErrorResponse` +
  `ReadyForQuery`, transaction-status-aware refusal, streamed-message
  degradation.
- **HTTP control plane** — bearer auth, rule CRUD/enable/disable, simulate,
  decision log, sessions, metrics, config, credential reload, problem-details
  errors, body/rate limits.
- **Live sessions** — registry with counters, transaction/phase/mode, optional
  query text, and admin kill (`FATAL 57P01`).
- **Observability** — Prometheus text metrics for the plan, sessions, chaos
  outcomes, and API traffic.
- **Performance gates** — matcher budget (0/1/20 rules), fast-path allocation
  gate, `TCP_NODELAY` assertion, documented budgets and noise tolerance.
- **Real PostgreSQL E2E** — Docker Compose for PostgreSQL 14 and 18, an
  API-created rule changing real client behaviour, decision-log verification,
  rule removal, and optional `pgbench` throughput ratio.
- **Mutation check** — four planted regressions prove the unit suite has teeth.
- **Docs** — a static GitHub Pages site with the user API reference and
  cookbook.

### Known limitations

- Control-plane TLS is not built in; bind to loopback or front it with a TLS
  reverse proxy.
- `stall` is a forwarding delay at the hook layer, not a read-side pause.
- `tcp_reset` closes the session; the connection owner applies the true RST.
- Query-text rules require `limits.capture_query_text: true` and see the
  captured prefix.
- The semantic engine (typed message model, codecs, query AST/rewrites,
  response mutations) is not part of v0.1.

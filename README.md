# pgFault

**Chaos for PostgreSQL that keeps both ends of the wire sane.**

pgFault is a PostgreSQL proxy that injects faults on purpose — latency, errors,
dropped frames, terminated sessions — while keeping the client and the server
protocol state machines consistent. It is built for the question every team asks
too late: *what does our application do when the database misbehaves?*

> Status: the chaos core (task 7) is implemented and tested. The HTTP control
> plane (task 8) is the next milestone; the library API below is the surface it
> will drive.

---

## Why it exists

Most "database chaos" tools drop bytes and hope. A dropped response hangs the
client; a fake error makes the client believe a transaction failed while the
server committed it. pgFault treats the protocol as a contract:

- **Match precisely** — direction, phase, message type, user, database,
  application name, query text, transaction status, probability, budgets.
- **Act safely by default** — `safe` mode rewrites or refuses an action that
  would desynchronise the session; `raw` is the deliberate escape hatch.
- **Reproduce exactly** — a per-session seeded RNG and a decision log turn
  "it failed once" into a test case.

---

## Quick start

```bash
# build and run the core tests
cargo test -p pgfault-core --lib

# lint
cargo clippy -p pgfault-core --all-targets
```

A rule is plain YAML/JSON:

```yaml
id: two-failures
match:
  direction: frontend_to_backend
  phase: query
  skip: 1          # let the first statement through
  count: 2         # inject twice, per session
  seed: 42         # reproducible
action:
  type: error_response
  severity: ERROR
  sqlstate: "40001"
  message: "could not serialize access due to concurrent update"
```

The second and third statements fail with a serialization error; the fourth
succeeds, and the client's retry path has been exercised with the exact error
class it is supposed to handle.

---

## What is implemented

| Area | Status |
|---|---|
| Rule model, defaults, `deny_unknown_fields`, schema version | ✅ |
| Field-path validation and plan-level checks (unique ids, limits) | ✅ |
| Compiled matcher (regex compiled once, cheap filter order) | ✅ |
| Immutable priority plan, first structural match wins | ✅ |
| Per-session `skip`/`count` budgets and seeded ChaCha8 draws | ✅ |
| Actions: delay, stall, drop, duplicate, replace, truncate, error, notice, terminate, tcp_reset | ✅ |
| Safe/raw policy with explicit Inject/Refuse/Degrade outcomes | ✅ |
| Suppression window, synthesized `ErrorResponse` + `ReadyForQuery` | ✅ |
| Decision log (bounded ring, cursor pagination) | ✅ |
| Metrics (atomic counters) | ✅ |
| Action descriptor registry | ✅ |
| `ArcSwap` plan swap + epoch notification | ✅ |
| HTTP control plane (task 8) | ⏳ next |
| Semantic matchers/mutations (task 16) | ⏳ later |

Known limits at this layer:

- `stall` is applied as a forwarding delay; a true read-side stall needs the
  I/O owner.
- `tcp_reset` closes the session; a real RST (`SO_LINGER 0`) belongs to the
  connection owner in task 8/9.
- Query-text matching requires query capture to be enabled, and sees the
  captured (possibly truncated) prefix.

---

## Documentation

- **Site:** [`docs/index.html`](docs/index.html) — GitHub Pages ready.
- **API reference:** [`docs/api.html`](docs/api.html) — rule schema, safety
  matrix, Rust library API, decision log.
- **Cookbook:** [`docs/cookbook.html`](docs/cookbook.html) — retries, timeouts,
  row mismatches, RST vs FIN, COPY, CI scoping.

To publish on GitHub Pages, point **Settings → Pages → Source** at the `docs/`
folder on the default branch. No build step is required.

---

## Workspace

```
crates/
  pgfault-core/          # proxy, relay, chaos engine
    src/chaos/           # rule, plan, session, action, hook, log, metrics
    src/relay/           # framed relay, hooks, suppression, teardown
  pgfault/               # binary entry point
docs/                    # static GitHub Pages site
```

---

## Design rules

1. Rules are configuration; session state is not shared.
2. The hot path never parses. Regexes and type sets are compiled at plan build.
3. At most one action applies per message; the first structural match wins.
4. A refusal is logged with a reason. Nothing is a silent no-op.
5. Counters are keyed by rule content, so an unrelated plan swap does not reset
   a live session's budget.

---

## License

MIT. See `Cargo.toml` for the workspace metadata.

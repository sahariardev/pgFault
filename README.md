# pgFault

**Chaos for PostgreSQL that keeps both ends of the wire sane.**

pgFault is a PostgreSQL proxy that injects latency, errors, dropped frames, and
connection failures on purpose — while keeping the client and the server
protocol state machines consistent. Point your application at the proxy, add a
rule over HTTP, and find out what happens before an incident does.

---

## Why pgFault

Most "database chaos" tools drop bytes and hope. A dropped response hangs the
client; a fake error makes the client believe a transaction failed while the
server committed it. pgFault treats the protocol as a contract:

- **Match precisely** — direction, phase, message type, user, database,
  application name, query text, transaction status, probability, and budgets.
- **Act safely by default** — `safe` mode rewrites or refuses an action that
  would desynchronise the session; `raw` is the deliberate escape hatch.
- **Reproduce exactly** — a per-session seeded RNG and a decision log turn
  "it failed once" into a test case.

---

## Quick start

```bash
cargo run -p pgfault -- proxy --config pgfault.yaml
```

```yaml
# pgfault.yaml
listen:
  frontend: "127.0.0.1:6432"
backend:
  address: "127.0.0.1:5432"
  tls:
    mode: prefer
control:
  bind: "127.0.0.1:6433"
  token_env: "PGFAULT_API_TOKEN"
limits:
  capture_query_text: true   # needed for query_regex rules
```

```bash
export PGFAULT_API_TOKEN="$(openssl rand -hex 24)"

# point any PostgreSQL client at 127.0.0.1:6432
psql -h 127.0.0.1 -p 6432 -U alice -d appdb
```

Add a rule:

```bash
curl -s -X POST http://127.0.0.1:6433/v1/rules \
  -H "authorization: Bearer $PGFAULT_API_TOKEN" \
  -H "content-type: application/json" \
  -d '{
    "id": "two-failures",
    "match": {
      "direction": "frontend_to_backend",
      "phase": "query",
      "skip": 1,
      "count": 2,
      "seed": 42
    },
    "action": {
      "type": "error_response",
      "severity": "ERROR",
      "sqlstate": "40001",
      "message": "could not serialize access"
    }
  }'
```

The second and third statements of a session fail with a serialization error;
the fourth succeeds, and the client's retry path has been exercised with the
exact error class it is supposed to handle.

---

## API

The control plane listens on `127.0.0.1:6433` by default and requires a bearer
token for everything under `/v1/`.

| Method | Path | Purpose |
|---|---|---|
| `POST` | `/v1/rules` | Add a rule |
| `GET` | `/v1/rules` | List the active rules |
| `PUT` / `DELETE` | `/v1/rules/{id}` | Replace or remove a rule |
| `POST` | `/v1/rules/{id}/enable` / `disable` | Toggle a rule |
| `POST` | `/v1/simulate` | Dry-run a rule against a message |
| `GET` | `/v1/decisions` | Cursor-paginated decision log |
| `GET` | `/v1/sessions` | Live sessions and counters |
| `DELETE` | `/v1/sessions/{id}` | Kill one session (`57P01`) |
| `GET` | `/metrics` | Prometheus metrics |
| `GET` | `/v1/config` | Effective config, secrets redacted |

Full request/response documentation and the rule schema:
**[docs/api.html](docs/api.html)**.

---

## Documentation

- **Overview and quick start:** [`docs/index.html`](docs/index.html)
- **API reference:** [`docs/api.html`](docs/api.html)
- **Cookbook:** [`docs/cookbook.html`](docs/cookbook.html) — retries, timeouts,
  row mismatches, RST vs FIN, COPY, CI scoping, replay.

The site is static HTML/CSS with no build step. To publish it, point
**Settings → Pages → Source** at the `docs/` folder on the default branch
(`.nojekyll` is included).

---

## Safety model

`mode: safe` (the default) is the important part:

- Dropping a frontend query becomes `ErrorResponse` + `ReadyForQuery`; the
  session stays usable.
- `error_response` forwards the query, suppresses the real response, and
  synthesizes a `ReadyForQuery` with the client's transaction status.
- Dropping `Z`/`E`/`C`, truncating, or duplicating stateful frames is refused
  and recorded in the decision log.
- Body actions on streamed messages degrade to a delay.
- Injecting inside a failed transaction is refused.

`mode: raw` applies the action literally, including the desynchronisation. Use it
when the fault *is* the test.

Injected errors do not undo backend work. Outside a transaction the statement
really executes while the client sees an error; use `txn_status: in_transaction`
for the safe rollback pattern.

---

## Workspace

```
crates/
  pgfault-core/          # proxy, relay, chaos engine, control plane
    src/chaos/           # rule, plan, session, action, hook, log, metrics
    src/control.rs       # HTTP API
    src/session.rs       # live session registry
    src/relay/           # framed relay, hooks, suppression, teardown
  pgfault/               # binary entry point
docs/                    # static GitHub Pages site
```

---

## Development

```bash
cargo test --workspace --all-features
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo fmt --all -- --check

# fast-path allocation gate (< 0.05 allocations/message)
cargo test -p pgfault-core --test alloc

# prove the tests detect regressions
python3 scripts/mutation_check.py

# real PostgreSQL 14 + 18 (Docker; skipped when PGFAULT_E2E is unset)
docker compose -f docker/compose.yaml up -d --wait
PGFAULT_E2E=1 \
PGFAULT_E2E_BACKEND=127.0.0.1:55432 \
PGFAULT_E2E_PG18=127.0.0.1:55433 \
PGFAULT_PERF=1 \
cargo test -p pgfault --test e2e -- --nocapture
docker compose -f docker/compose.yaml down -v
```

Performance budgets and the measurement rules are in
[`PERFORMANCE.md`](PERFORMANCE.md). The nightly workflow is
[`.github/workflows/e2e.yml`](.github/workflows/e2e.yml).

---

## Release v0.1 scope

Included: the chaos core, the HTTP control plane, the live session registry,
metrics/decision log, and the performance/injection gates.

Not included: the semantic protocol engine (typed message model, value codecs,
query AST/rewrites, semantic chaos). That is the v0.2 milestone.

---

## License

MIT.

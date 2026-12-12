# pgFault

[![Docker Hub](https://img.shields.io/docker/v/sahariardev/pgfault?label=docker%20hub&logo=docker&sort=semver)](https://hub.docker.com/r/sahariardev/pgfault)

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

## Docker

The image is published as
[`sahariardev/pgfault`](https://hub.docker.com/r/sahariardev/pgfault) on Docker
Hub. Tags follow the release (`0.1.0`, `0.1`, `latest`); the image is built for
`linux/amd64` and includes the optional `auth-query` feature.

```bash
docker pull sahariardev/pgfault:latest
```

### Start with Docker Compose

The shortest path is a Compose file with a throwaway PostgreSQL. The proxy
listens on `6432`, and the HTTP control plane listens on `6433`:

```yaml
# docker-compose.yaml
services:
  postgres:
    image: postgres:18
    environment:
      POSTGRES_USER: postgres
      POSTGRES_PASSWORD: postgres
    healthcheck:
      test: ["CMD-SHELL", "pg_isready -U postgres -d postgres"]
      interval: 2s
      timeout: 3s
      retries: 30

  pgfault:
    image: sahariardev/pgfault:latest
    depends_on:
      postgres:
        condition: service_healthy
    environment:
      PGFAULT_BACKEND: postgres:5432
      PGFAULT_USER: postgres
      PGFAULT_PASSWORD: postgres
      PGFAULT_API_TOKEN: change-me
    ports:
      - "6432:6432"   # PostgreSQL frontend
      - "6433:6433"   # HTTP control plane
    volumes:
      - pgfault-data:/var/lib/pgfault

volumes:
  pgfault-data:
```

```bash
docker compose up -d
docker compose logs -f pgfault
```

Connect through the proxy, not to PostgreSQL directly:

```bash
psql "postgresql://postgres:postgres@127.0.0.1:6432/postgres"
```

The `pgfault-data` volume keeps the generated config and credentials across
container restarts; rules themselves are held in memory and start empty.

### Use an existing PostgreSQL

If PostgreSQL is already running on the Docker host, map
`host.docker.internal` to the host (automatic on Docker Desktop) and point
`PGFAULT_BACKEND` at it:

```bash
docker run -d --name pgfault \
  --add-host=host.docker.internal:host-gateway \
  -p 6432:6432 -p 6433:6433 \
  -e PGFAULT_BACKEND=host.docker.internal:5432 \
  -e PGFAULT_USER=postgres \
  -e PGFAULT_PASSWORD=postgres \
  -e PGFAULT_API_TOKEN="$(openssl rand -hex 24)" \
  -v pgfault-data:/var/lib/pgfault \
  sahariardev/pgfault:latest
```

For a PostgreSQL container, put both containers on the same Docker network and
use the database's service name as the backend, for example
`PGFAULT_BACKEND=postgres:5432`. `PGFAULT_USER` and `PGFAULT_PASSWORD` must be
credentials the backend accepts; that user is the one clients use to log in to
the proxy.

```bash
docker logs -f pgfault
```

### Verify and inject a fault

```bash
curl -s -H "authorization: Bearer $PGFAULT_API_TOKEN" \
  http://127.0.0.1:6433/v1/rules
```

Add a rule that fails one query per session:

```bash
curl -s -X POST http://127.0.0.1:6433/v1/rules \
  -H "authorization: Bearer $PGFAULT_API_TOKEN" \
  -H "content-type: application/json" \
  -d '{
    "id": "fail-next",
    "match": {
      "direction": "frontend_to_backend",
      "phase": "query",
      "count": 1,
      "seed": 7
    },
    "action": {
      "type": "error_response",
      "severity": "ERROR",
      "sqlstate": "40001",
      "message": "could not serialize access"
    }
  }'
```

Then run statements in one `psql` session to see `skip`/`count` behaviour, or
use the longer `two-failures` example from the [Quick start](#quick-start). A
rule is matched per session, so budget counters do not leak between clients.

### Configuration and credentials

On first start the entrypoint generates `/var/lib/pgfault/pgfault.yaml` and a
`0600` `users.yaml` from these variables:

| Variable | Default | Purpose |
|---|---|---|
| `PGFAULT_BACKEND` | `postgres:5432` | PostgreSQL backend `host:port` |
| `PGFAULT_FRONTEND` | `0.0.0.0:6432` | Frontend listen address |
| `PGFAULT_CONTROL_BIND` | `0.0.0.0:6433` | Control-plane listen address |
| `PGFAULT_BACKEND_TLS_MODE` | `prefer` | `disable`, `prefer`, `require`, `verify-full` |
| `PGFAULT_API_TOKEN` | — | Bearer token; required when the control plane is not loopback |
| `PGFAULT_USER` / `PGFAULT_PASSWORD` | — | One frontend user, written to `users.yaml` |
| `PGFAULT_USERS_FILE` | generated `users.yaml` | Mounted credential file to use instead |
| `PGFAULT_CONFIG` | generated `pgfault.yaml` | Mounted config file to use instead |
| `PGFAULT_DATA_DIR` | `/var/lib/pgfault` | Writable directory for generated files |
| `PGFAULT_CAPTURE_QUERY_TEXT` | `true` | Required for `query_regex` rules |

The plaintext `PGFAULT_PASSWORD` stays in the generated `users.yaml` because the
proxy needs it to answer the backend's SCRAM or MD5 challenge. The file is mode
`0600`, but prefer a mounted credential file when the password must not appear
in the environment.

To skip generation entirely, mount a complete config and credential file at the
paths the entrypoint scans automatically:

```yaml
# pgfault.yaml
listen:
  frontend: "0.0.0.0:6432"
backend:
  address: "postgres:5432"
  tls:
    mode: prefer
control:
  bind: "0.0.0.0:6433"
  token_env: "PGFAULT_API_TOKEN"
limits:
  capture_query_text: true
credentials:
  source: file
  file: "/etc/pgfault/users.yaml"
```

```yaml
# users.yaml
users:
  - name: postgres
    password: postgres
```

```bash
docker run --rm -p 6432:6432 -p 6433:6433 \
  -e PGFAULT_API_TOKEN=change-me \
  -v "$PWD/pgfault.yaml:/etc/pgfault/pgfault.yaml:ro" \
  -v "$PWD/users.yaml:/etc/pgfault/users.yaml:ro" \
  sahariardev/pgfault:latest
```

For a SCRAM-only deployment, replace `password:` with a `scram_secret:` copied
from `pg_authid.rolpassword` (salt reuse), or set
`credentials.source: auth_query` and let the proxy read the verifier from the
live catalog. The image is compiled with the `auth-query` feature for this
reason. The `auth_query` block takes a lookup `host`, `port`, `user`,
`password_env`, `database`, and a query returning `(usename, passwd)` for the
single `$1` parameter.

The control plane refuses to start on a non-loopback address without
`PGFAULT_API_TOKEN`. To run without the control plane, set
`control.enabled: false` in a mounted config. `RUST_LOG` controls verbosity,
for example `RUST_LOG=pgfault_core=debug`.

### Stop and reset

```bash
docker compose down          # stop, keep generated config and credentials
docker compose down -v       # also delete the pgfault-data volume
```

Rules and decision history live in memory and reset when the proxy restarts.
Generated config and credentials survive only if `/var/lib/pgfault` is on a
volume or bind mount.

### Build and publish

Build the image yourself with:

```bash
docker build \
  -t sahariardev/pgfault:0.1.0 \
  -t sahariardev/pgfault:0.1 \
  -t sahariardev/pgfault:latest .
docker push sahariardev/pgfault:0.1.0
docker push sahariardev/pgfault:0.1
docker push sahariardev/pgfault:latest
```

Tagged pushes publish automatically from
[`.github/workflows/docker.yml`](.github/workflows/docker.yml) using the
`DOCKERHUB_USERNAME` and `DOCKERHUB_TOKEN` repository secrets.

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
docker/
  entrypoint.sh          # container config/credential bootstrap
  compose.yaml           # PostgreSQL 14 + 18 for the E2E suite
Dockerfile               # multi-stage release image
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

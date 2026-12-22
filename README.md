# solana-events-api

A Rust service that indexes **SPL Token transfers and burns on Solana devnet** in real time and
serves them over a REST + WebSocket API.

- **Listener:** a Tokio task subscribes to `logsSubscribe` for the SPL Token program, fetches
  each matching transaction (`getTransaction`, jsonParsed, v0/v1), and extracts every
  `transfer`, `transferChecked`, `burn` and `burnChecked`. That covers top-level, inner (CPI),
  and nested SPL Token `batch` instructions. It writes them to Postgres idempotently and
  broadcasts new rows.
- **API:** Axum with tower layers: tracing with request ids, timeout, CORS, per-IP rate limit, and
  JSON errors everywhere.
- **Built spec-first.** [docs/SPEC.md](docs/SPEC.md) has 25 numbered rules (R1–R26; R3 was
  replaced by R24 after real devnet data contradicted it). Each rule has must-succeed and
  must-fail cases and maps 1:1 to tests. Tests run against real Postgres and live devnet, with
  no mocks.

## Architecture

```
 Solana devnet                              solana-events-api (one process, one Tokio runtime)
┌───────────────┐   logsSubscribe (WS)   ┌─────────────────────────────────────────────────────────┐
│ RPC PubSub    │───────────────────────▶│ listener                                                │
│               │   ping / reconnect     │  ws reader ──try_send──▶ bounded queue ──▶ dispatcher    │
│               │   (backoff + jitter)   │                                  (semaphore: N workers)  │
│ RPC HTTP      │◀──── getTransaction ───│  fetch worker: retry(5) ─▶ parser ─▶ ingest              │
└───────────────┘                        │                                        │                 │
                                         │          INSERT … ON CONFLICT DO NOTHING (1 tx / sig)    │
                                         │                         ▼              │ after commit    │
                                         │                  ┌────────────┐  ┌─────▼──────────────┐  │
                                         │                  │  Postgres  │  │ tokio::broadcast   │  │
                                         │                  └─────▲──────┘  └─────┬──────────────┘  │
                                         │                        │               │                 │
                                         │  axum Router + AppState { PgPool, broadcast::Sender, … } │
                                         │  ┌──────────────────────────────────────────────────┐   │
                                         │  │ request-id → trace → CORS → JSON errors → timeout │   │
                                         │  │ per-IP rate limit (all routes except /health)     │   │
                                         │  └──────────────────────────────────────────────────┘   │
                                         │   GET /health  GET /events  GET /events/{sig}           │
                                         │   GET /stats   WS  /stream                              │
                                         └───────────────────────────▲─────────────────────────────┘
                                                                     │ HTTP / WebSocket
                                                                  clients
```

Shutdown on SIGINT/SIGTERM is graceful:
1. Stop accepting connections and drain in-flight requests.
2. Send a WebSocket Close frame to every `/stream` client.
3. Cancel the listener and close the pool.
4. Exit 0, or exit 1 if this exceeds `SHUTDOWN_GRACE_SECS`.

### Design notes from real devnet data

- **The SPL Token program on devnet no longer logs instruction names.** That is the new p-token
  program: 0 `Program log: Instruction: …` lines across 26 invocations in our fixtures. So the
  listener fetches every successful transaction in which Tokenkeg actually ran (an exact
  `Program Tokenkeg… invoke [n]` match), and the parser decides what is a transfer or burn (R24).
- **Devnet carries version 1 transactions.** Requests use `maxSupportedTransactionVersion: 1`
  (R26).
- **SPL Token `batch` instructions nest several transfers.** Each one is stored with a
  `batch_index` (R25).
- **A plain `transfer` carries no mint.** It is resolved from pre/post token balances; events
  that can't be resolved are skipped and counted (R5).
- **Amounts are u64.** They are stored as `NUMERIC(20,0)` and returned as strings.

## Run it

Requirements: Docker with Compose v2. For local development and tests you also need Rust 1.96
(pinned in `rust-toolchain.toml`).

```bash
# optional: private devnet RPC (public devnet allows ~10 req/s); never logged, gitignored
cp .env.example .env   # then set SOLANA_RPC_HTTP_URL / SOLANA_RPC_WS_URL (e.g. Helius devnet)

docker compose up --build -d
curl -s localhost:8080/health
```

Local run without the container:

```bash
docker compose up -d postgres
export DATABASE_URL=postgres://events:events@localhost:55432/events
set -a; [ -f .env ] && . ./.env; set +a      # optional RPC overrides
cargo run --release
```

All configuration is environment variables with validated defaults: see [docs/SPEC.md §2](docs/SPEC.md).
Invalid config exits with code 2 and names the variable.

## API

| Method | Path | Notes |
|---|---|---|
| GET | `/health` | DB reachability and listener status/counters. 503 `degraded` if DB is down. Not rate limited |
| GET | `/events?mint=&kind=&limit=&before=` | newest first; `kind` ∈ `transfer`/`burn`; `limit` 1–500 (default 50); `before` = event id cursor, `next_before` in response |
| GET | `/events/{signature}` | all events of one transaction, in instruction order |
| GET | `/stats?limit=` | `total_events` and counts per (mint, kind) |
| WS | `/stream?mint=&kind=` | pushes `{"type":"event","data":…}` for each new event; `{"type":"lagged","skipped":n}` if a client falls behind |

Every error is JSON: `{"error":{"code":"invalid_param","message":"…"}}` with codes
`invalid_param`, `not_found`, `method_not_allowed`, `rate_limited` (+ `Retry-After`), `timeout`,
`db_unavailable`, `too_many_clients`, `internal`.

## Example output (captured from `docker compose up` against live devnet)

<!-- EXAMPLES -->

## Tests

```bash
docker compose up -d postgres
export DATABASE_URL=postgres://events:events@localhost:55432/events
cargo test --test config --test listener --test store --test api --test process --test adversarial
cargo test --test devnet          # R22: live devnet (uses SOLANA_RPC_* if set)
```

<!-- TESTS -->

CI ([.github/workflows/ci.yml](.github/workflows/ci.yml)) runs the following on every push and PR:
- `cargo fmt --check` and `cargo clippy --all-targets -- -D warnings`
- the test suite against Postgres 17
- the Docker build
- the devnet end-to-end test as a separate job. It always runs but is non-blocking, because
  devnet outages aren't regressions.

## Layout

```
src/
  main.rs            config → tracing → runtime → app::run (exit codes)
  app.rs             AppState, router, tower layers, handlers, /stream, graceful shutdown
  config.rs          env config with validation; secret redaction (R23)
  error.rs           ApiError → JSON (IntoResponse)
  store.rs           migrations, idempotent ingest + broadcast, queries
  listener/          rpc_ws (subscribe, R24 filter), fetch (queue, retries), parser, backoff
migrations/          schema
tests/               spec tests named after rules (r11_…), fixtures from real devnet
docs/SPEC.md         rules R1–R26, decisions, risks, review log
```

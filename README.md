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

REST (`jq` for readability):

```text
$ curl -s localhost:8080/health | jq
{
  "db": "up",
  "listener": {
    "dropped": 0,
    "fetch_failed": 24,
    "last_event_at": "2026-12-22T18:06:48.532791369Z",
    "reconnects": 0,
    "state": "connected",
    "unresolved_mint": 0
  },
  "status": "ok"
}

$ curl -s "localhost:8080/events?limit=2" | jq
{
  "events": [
    {
      "amount": "4997130",
      "authority": "Ai9aFMYc5u9674tyPbiP5dfrre87Y736Hgkqom3NR34T",
      "batch_index": null,
      "block_time": "2026-12-22T18:06:48Z",
      "decimals": 6,
      "destination": "A8Av2u8iT3JFvimgfQiKrNZ2bRdYuqmC5A2YHMege2Es",
      "id": 15,
      "inner_index": 1,
      "ix_index": 5,
      "kind": "transfer",
      "mint": "Aj1qyqJRvi7VFdCriNvLiiCvjkLW3pTRgFCKSyGtAbsk",
      "signature": "4Y7gaP7uUqbLFSKjJrdsYBzrqpwpC8QYnmXJuN1q5wNewbBqEwLChCxdTtcqnZarzeeu51zEXzqrFgHDiHg9GMj2",
      "slot": 535948450,
      "source": "FxYQMFk4S2uPmVo6hozw1K6fYWCbH7AEvfxWYczPfwF1"
    },
    {
      "amount": "5000000",
      "authority": "4tvnspM9Af164V6sBLrCB14p4nKUrJeNWTRRDRVUVWHo",
      "batch_index": null,
      "block_time": "2026-12-22T18:06:48Z",
      "decimals": 6,
      "destination": "FxYQMFk4S2uPmVo6hozw1K6fYWCbH7AEvfxWYczPfwF1",
      "id": 14,
      "inner_index": null,
      "ix_index": 4,
      "kind": "transfer",
      "mint": "Aj1qyqJRvi7VFdCriNvLiiCvjkLW3pTRgFCKSyGtAbsk",
      "signature": "4Y7gaP7uUqbLFSKjJrdsYBzrqpwpC8QYnmXJuN1q5wNewbBqEwLChCxdTtcqnZarzeeu51zEXzqrFgHDiHg9GMj2",
      "slot": 535948450,
      "source": "8AnqSPLDLU5gPpEpKs2zGBRHJYW11M1F2EwAwqYt4XbW"
    }
  ],
  "next_before": 14
}

$ curl -s localhost:8080/events/4Y7gaP7uUqbLFSKjJrdsYBzrqpwpC8QYnmXJuN1q5wNewbBqEwLChCxdTtcqnZarzeeu51zEXzqrFgHDiHg9GMj2 | jq
{
  "events": [
    {
      "amount": "5000000",
      "authority": "4tvnspM9Af164V6sBLrCB14p4nKUrJeNWTRRDRVUVWHo",
      "batch_index": null,
      "block_time": "2026-12-22T18:06:48Z",
      "decimals": 6,
      "destination": "FxYQMFk4S2uPmVo6hozw1K6fYWCbH7AEvfxWYczPfwF1",
      "id": 14,
      "inner_index": null,
      "ix_index": 4,
      "kind": "transfer",
      "mint": "Aj1qyqJRvi7VFdCriNvLiiCvjkLW3pTRgFCKSyGtAbsk",
      "signature": "4Y7gaP7uUqbLFSKjJrdsYBzrqpwpC8QYnmXJuN1q5wNewbBqEwLChCxdTtcqnZarzeeu51zEXzqrFgHDiHg9GMj2",
      "slot": 535948450,
      "source": "8AnqSPLDLU5gPpEpKs2zGBRHJYW11M1F2EwAwqYt4XbW"
    },
    {
      "amount": "4997130",
      "authority": "Ai9aFMYc5u9674tyPbiP5dfrre87Y736Hgkqom3NR34T",
      "batch_index": null,
      "block_time": "2026-12-22T18:06:48Z",
      "decimals": 6,
      "destination": "A8Av2u8iT3JFvimgfQiKrNZ2bRdYuqmC5A2YHMege2Es",
      "id": 15,
      "inner_index": 1,
      "ix_index": 5,
      "kind": "transfer",
      "mint": "Aj1qyqJRvi7VFdCriNvLiiCvjkLW3pTRgFCKSyGtAbsk",
      "signature": "4Y7gaP7uUqbLFSKjJrdsYBzrqpwpC8QYnmXJuN1q5wNewbBqEwLChCxdTtcqnZarzeeu51zEXzqrFgHDiHg9GMj2",
      "slot": 535948450,
      "source": "FxYQMFk4S2uPmVo6hozw1K6fYWCbH7AEvfxWYczPfwF1"
    }
  ],
  "signature": "4Y7gaP7uUqbLFSKjJrdsYBzrqpwpC8QYnmXJuN1q5wNewbBqEwLChCxdTtcqnZarzeeu51zEXzqrFgHDiHg9GMj2"
}

$ curl -s "localhost:8080/stats?limit=3" | jq
{
  "by_mint_kind": [
    {
      "count": 5,
      "kind": "transfer",
      "mint": "Aj1qyqJRvi7VFdCriNvLiiCvjkLW3pTRgFCKSyGtAbsk"
    },
    {
      "count": 3,
      "kind": "transfer",
      "mint": "CYsVGQjQDAk73W1515jKEFRpWHDA9GmqvMA4LYgD8H2"
    },
    {
      "count": 2,
      "kind": "transfer",
      "mint": "3NL1XFSX2G1NtCczZ1P75TKwZd7ZJhypPjcsJ7Qqo68q"
    }
  ],
  "total_events": 15
}

$ curl -s -i "localhost:8080/events?kind=mint"
HTTP/1.1 400 Bad Request
content-type: application/json
x-request-id: dc91bebd-dea8-4b39-84a2-42bdb0e8621b
content-length: 80

{"error":{"code":"invalid_param","message":"kind must be 'transfer' or 'burn'"}}
```

`/stream` with [websocat](https://github.com/vi/websocat). One JSON message arrives per committed event; the output below is passed through `jq -c`:

```text
$ websocat "ws://localhost:8080/stream"
{"data":{"amount":"118980","authority":"9vTExnRdXh367kgWpkxXNvMLa6PwUbftxGAGGQ7cYuA5","batch_index":null,"block_time":"2026-12-22T18:09:39Z","decimals":6,"destination":"B8kod5Lnw6xTZnKXhJqPikUzRYJ19YCfKnHYmvm8sL5M","id":16,"inner_index":0,"ix_index":0,"kind":"transfer","mint":"2x7Bzkssm4aVZ6KAKL4RXDcS3MDmE8hs8hGwXxY7hHNr","signature":"5m9sSJV8qYYniE1UGqx8suGYBUca9rf11aLuinNWMnA8dT9oDJwwYYvKqSuhXav7G2dQNFeYYrhwMebcu6x2PjqZ","slot":535949162,"source":"63smeZNrCRjGAZ1eGipnCbVgYFYuvB5Bo2EvNHimRM6x"},"type":"event"}
{"data":{"amount":"2119052","authority":"CXniRufdq5xL8t8jZAPxsPZDpuudwuJSPWnbcD5Y5Nxq","batch_index":null,"block_time":"2026-12-22T18:09:39Z","decimals":9,"destination":"6sWrLj3kQqTYXb1XwvkZ5ZhqY6tyTfFfU1hrmHnXJRad","id":17,"inner_index":1,"ix_index":0,"kind":"transfer","mint":"So11111111111111111111111111111111111111112","signature":"5m9sSJV8qYYniE1UGqx8suGYBUca9rf11aLuinNWMnA8dT9oDJwwYYvKqSuhXav7G2dQNFeYYrhwMebcu6x2PjqZ","slot":535949162,"source":"2yCbJbAKPzi6N9ygzNtKTv96PBJLLsuC2QUkmktXXCQq"},"type":"event"}
{"data":{"amount":"36607933","authority":"BqoRoCkRFRFPDYHRepkv6BJALPNwaCGkjMmhn4G9w5z3","batch_index":null,"block_time":"2026-12-22T18:09:39Z","decimals":6,"destination":"9U7NsasrivijwpmMCZj4TpSoYKaQCWPqE4sf5gfSYJjZ","id":18,"inner_index":0,"ix_index":2,"kind":"transfer","mint":"73Wjd8N2ku7EhbgRT6oLvA5PXgZ79q1kTTapN9qxuUc3","signature":"2EbziQb8RqkFekZzzfRRiER5bBNRrGNUNjm5bqpXYJszsGyhRiuye9Bb4LsGfP14CwYN5eAJKF76z8jYUtVnp8UA","slot":535949162,"source":"9yA78VCy733SnwHivrr1Tc2XsFcXdeeczTE1LvvDfJZ"},"type":"event"}
```

> **Public devnet rate limits.** The public endpoint `api.devnet.solana.com` throttles `getTransaction` (HTTP 429). Under load these calls fail and show up as `fetch_failed` in `/health` (this was 24 at the time of the capture above). If you don't have a key, use `LISTENER_CONCURRENCY=1`. For steady ingestion, set `SOLANA_RPC_HTTP_URL` / `SOLANA_RPC_WS_URL` to a Helius (or other) devnet endpoint in `.env`. Startup logs mask the key (`api-key=***`).

## Tests

```bash
docker compose up -d postgres
export DATABASE_URL=postgres://events:events@localhost:55432/events
cargo test --test config --test listener --test store --test api --test process --test adversarial
cargo test --test devnet          # R22: live devnet (uses SOLANA_RPC_* if set)
```

Every spec rule in [docs/SPEC.md](docs/SPEC.md) maps to tests named after it (`r11_…`). No mocks are used. Database tests run against real Postgres, and each test gets a fresh database (`#[sqlx::test]`). Process tests start the real binary and send it real signals. The devnet test talks to live devnet.

| Rule | Area | Tests |
|---|---|---|
| R1 | config from env, validation | 8 |
| R2 | backoff with jitter | 2 |
| R3/R24 | fetch only on a successful SPL Token invoke | 3 + 3 |
| R4 | transfer / transferChecked / burn / burnChecked parsing | 7 |
| R5 | mint resolution, unresolved mints skipped | 3 |
| R6 | malformed tx rejected | 3 |
| R7 | idempotent ingest | 3 |
| R8 | broadcast after commit only | 3 |
| R9 | bounded queue, drop and count | 3 |
| R10 | `/health` | 4 |
| R11 | `/events` filters and validation | 9 |
| R12 | cursor pagination | 4 |
| R13 | `/events/{signature}` | 4 |
| R14 | per-IP rate limit | 6 |
| R15 | timeout → JSON 503 | 3 |
| R16 | `/stream` filters, lagged, client cap | 5 |
| R17 | CORS | 2 |
| R18 | JSON errors everywhere | 4 |
| R19 | DB down → 503 `db_unavailable` | 3 |
| R20 | `/stats` | 3 |
| R21 | graceful shutdown on SIGINT/SIGTERM | 3 |
| R22 | live devnet end to end | 1 |
| R23 | secrets never logged | 3 |
| R25 | SPL Token `batch` instructions | 2 |
| R26 | v1 transactions | 1 |
| | **spec tests** | **95** |
| | adversarial (mutation fuzzing of the parser and filter, redaction property, max sizes, SQL in path, oversized WS frames, ingest lock, panics → JSON 500, signals during startup) | **14** |

All 109 pass locally and in CI. In CI, Postgres runs with fsync off, and the test job takes under two minutes, compile included (1m42s on the last run).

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

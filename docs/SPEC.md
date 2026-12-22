# solana-events-api: Specification

Status: **APPROVED 2026-12-22**: R1–R2, R4–R26, A1–A9. R3 removed (replaced by R24). See §8a. Approved rules are never renumbered; a retired rule
is kept as "Rn (removed)".

## 0. Overview

A single Rust binary that runs two things under one Tokio runtime:

1. **Listener**: a background task. It subscribes to Solana devnet logs over WebSocket
   (`logsSubscribe`, mentioning the SPL Token program), fetches each matching transaction over
   HTTP RPC (`getTransaction`, `jsonParsed`), extracts transfer and burn events, writes them to
   Postgres (sqlx), and publishes newly inserted rows on a `tokio::sync::broadcast` channel.
2. **API**: an Axum HTTP server. It serves the stored events over REST and streams new events
   over a WebSocket.

```
 Solana devnet                         solana-events-api (one process)                    clients
 ┌──────────────┐  logsSubscribe (WS) ┌──────────────────────────────────────────┐
 │ RPC PubSub   │────────────────────▶│ listener: ws reader ─▶ bounded queue     │
 │              │                     │           ─▶ N fetch workers             │
 │ RPC HTTP     │◀── getTransaction ──│           ─▶ parser ─▶ ingest (tx/sig)   │
 └──────────────┘                     │                  │            │           │
                                      │          INSERT ON CONFLICT  broadcast   │
                                      │                  ▼            ▼           │
                                      │            ┌──────────┐  ┌───────────┐   │  REST / WS
                                      │            │ Postgres │  │ broadcast │──▶│──────────▶
                                      │            └──────────┘  └───────────┘   │
                                      │ axum Router + tower layers ◀─ AppState   │
                                      └──────────────────────────────────────────┘
```

Ideas reused from `usdc-burn-listener`:
- `getTransaction` with `encoding: jsonParsed` and `maxSupportedTransactionVersion: 0`.
- Scan both `transaction.message.instructions` and `meta.innerInstructions`.
- JSON-RPC errors (HTTP status not 2xx, or an `error` field) are treated as errors.

Bugs in that repo that this spec fixes:
- It stops after the first burn in a transaction. Here every matching instruction becomes an event (R4).
- It reads `info.source` for burns. jsonParsed burns use `info.account` (R4).
- It polls `getSignaturesForAddress` although its README says PubSub. Here we use `logsSubscribe` (R2).
- It has no persistence, no dedup across restarts and no backoff. See R6 and R8.

### Stack (exact versions pinned in Phase 3 after a compile check)

Rust stable (edition 2024), tokio 1.x, axum 0.8, tower 0.5, tower-http (TraceLayer, CorsLayer,
request-id), tower_governor (per-IP rate limit), sqlx 0.9 (postgres, runtime-tokio, rustls,
migrate, chrono), tokio-tungstenite (listener WS client and test WS client), reqwest (RPC HTTP),
serde/serde_json, thiserror, tracing + tracing-subscriber, tokio-util (CancellationToken), bs58.
Postgres 17 (needs ≥ 15 for `UNIQUE NULLS NOT DISTINCT`).

Queries use sqlx's runtime API (`query_as`), not the compile-time macros. That way the Docker
build and `cargo clippy` need no database or `.sqlx` cache. The SQL is still covered by
integration tests against real Postgres.

## 1. Data model

Migration `migrations/0001_events.sql`:

```sql
CREATE TABLE events (
    id           BIGSERIAL PRIMARY KEY,
    signature    TEXT        NOT NULL,          -- base58 tx signature
    slot         BIGINT      NOT NULL,
    block_time   TIMESTAMPTZ NULL,              -- null if RPC returns no blockTime
    ix_index     SMALLINT    NOT NULL,          -- index of the top-level instruction
    inner_index  SMALLINT    NULL,              -- index inside innerInstructions; NULL = top-level
    kind         TEXT        NOT NULL CHECK (kind IN ('transfer', 'burn')),
    mint         TEXT        NOT NULL,
    amount       NUMERIC(20,0) NOT NULL CHECK (amount >= 0 AND amount <= 18446744073709551615), -- u64
    decimals     SMALLINT    NULL,              -- known for *Checked, or from token balances
    source       TEXT        NOT NULL,          -- token account debited (transfer.source / burn.account)
    destination  TEXT        NULL,              -- token account credited; NULL for burn
    authority    TEXT        NULL,              -- authority or multisigAuthority
    inserted_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    CONSTRAINT events_uniq UNIQUE NULLS NOT DISTINCT (signature, ix_index, inner_index)
);
CREATE INDEX events_mint_id_idx ON events (mint, id DESC);
CREATE INDEX events_kind_id_idx ON events (kind, id DESC);
CREATE INDEX events_signature_idx ON events (signature);
```

`amount` is a u64 and can exceed `i64`. It is stored as `NUMERIC(20,0)`, written as `$n::numeric`
from a decimal string and read back as `amount::text`. In JSON it is always a **string**, the
same as Solana RPC does it.

### Event JSON (used by REST and WS)

```json
{
  "id": 1842,
  "signature": "4vJ9JU1bJJE96FWSJKvHsmmFADCg4gpZQff4P3bkLKi...",
  "slot": 331245981,
  "block_time": "2026-12-22T16:02:11Z",
  "ix_index": 2,
  "inner_index": null,
  "kind": "burn",
  "mint": "Gh9ZwEmdLJ8DscKNTkTqPbNwLNNBjuSzaG9Vp2KGtKJr",
  "amount": "1000000",
  "decimals": 6,
  "source": "7xKXtg2CW87d97TXJSDpbD5jBkheTqA83TZRuJosgAsU",
  "destination": null,
  "authority": "9WzDXwBbmkg8ZTbNMqUxvQRAyrZzDsGYdLVL9zYtAWWM"
}
```

## 2. Configuration (environment)

| Variable | Default | Validation |
|---|---|---|
| `DATABASE_URL` | **required** | non-empty |
| `BIND_ADDR` | `0.0.0.0:8080` | parses as `SocketAddr` |
| `SOLANA_RPC_HTTP_URL` | `https://api.devnet.solana.com` | `http(s)://` URL |
| `SOLANA_RPC_WS_URL` | `wss://api.devnet.solana.com` | `ws(s)://` URL |
| `LISTENER_ENABLED` | `true` | `true` / `false` |
| `LISTENER_MENTIONS` | `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA` | base58, 32 bytes |
| `LISTENER_COMMITMENT` | `confirmed` | `confirmed` / `finalized` (`processed` rejected: `getTransaction` does not support it) |
| `LISTENER_CONCURRENCY` | `4` | 1..=64 |
| `LISTENER_QUEUE_CAPACITY` | `1024` | 1..=100000 |
| `BACKOFF_INITIAL_MS` | `500` | 1..=60000 |
| `BACKOFF_MAX_MS` | `30000` | ≥ `BACKOFF_INITIAL_MS`, ≤ 600000 |
| `BROADCAST_CAPACITY` | `1024` | 1..=65536 |
| `DB_MAX_CONNECTIONS` | `10` | 1..=200 |
| `REQUEST_TIMEOUT_MS` | `10000` | 1..=300000 |
| `RATE_LIMIT_PER_SECOND` | `10` | 1..=10000 (token refill rate per IP) |
| `RATE_LIMIT_BURST` | `20` | 1..=10000 |
| `CORS_ALLOWED_ORIGINS` | `*` | `*` or comma-separated `http(s)://` origins |
| `MAX_WS_CLIENTS` | `1000` | 1..=100000 |
| `SHUTDOWN_GRACE_SECS` | `10` | 1..=300 |
| `RUST_LOG` | `info,solana_events_api=debug` | tracing EnvFilter syntax |

`Config::from_env()` is a pure function over a key/value map (`Config::from_map`) so it can be
tested without touching process env. The binary calls it with `std::env::vars()`.

## 3. Error format

Every non-2xx HTTP response, including ones produced by tower layers and the router fallback,
has `Content-Type: application/json` and this body:

```json
{ "error": { "code": "invalid_param", "message": "limit must be between 1 and 500" } }
```

| HTTP | `code` | When |
|---|---|---|
| 400 | `invalid_param` | bad query/path value, unknown query parameter |
| 404 | `not_found` | no events for a signature; unknown route |
| 405 | `method_not_allowed` | e.g. `POST /events` |
| 429 | `rate_limited` | per-IP limit exceeded (also sets `Retry-After` seconds) |
| 503 | `timeout` | handler exceeded `REQUEST_TIMEOUT_MS` |
| 503 | `db_unavailable` | pool cannot get a connection / DB unreachable |
| 503 | `too_many_clients` | `/stream` at `MAX_WS_CLIENTS` |
| 500 | `internal` | anything else. The message is always `"internal error"`; details go to logs only |

Implemented as `enum ApiError` (thiserror) with `impl IntoResponse`.

## 4. Endpoints

| Method | Path | Success |
|---|---|---|
| GET | `/health` | 200 `{"status":"ok","db":"up","listener":{...}}` |
| GET | `/events?mint=&kind=&limit=&before=` | 200 `{"events":[Event...],"next_before":<id or null>}` |
| GET | `/events/{signature}` | 200 `{"signature":"...","events":[Event...]}` |
| GET | `/stats?limit=` | 200 `{"total_events":N,"by_mint_kind":[{"mint","kind","count"}...]}` |
| GET (upgrade) | `/stream?mint=&kind=` | 101, then text frames `{"type":"event","data":Event}` |

Pagination: `before` is the `id` of an event (an opaque, stable, strictly decreasing cursor). A
signature is not used because one signature can map to several events.

## 5. Rules

### Configuration

### R1: Config loads from env with documented defaults and rejects invalid values at startup

- Why: a misconfigured service should fail loudly at boot, not misbehave at runtime.
- Must succeed:
  - only `DATABASE_URL` set -> every other field equals the default in §2
  - every variable set to a valid non-default value -> each field reflects it
  - `CORS_ALLOWED_ORIGINS=http://a.test,https://b.test` -> two origins parsed
- Must fail (`ConfigError` naming the variable; the binary exits with code 2 and stderr contains the variable name):
  - `DATABASE_URL` missing -> `ConfigError::Missing("DATABASE_URL")`
  - `LISTENER_COMMITMENT=processed` -> `ConfigError::Invalid("LISTENER_COMMITMENT")`
  - `LISTENER_CONCURRENCY=0` and `=65` -> `Invalid("LISTENER_CONCURRENCY")`
  - `BACKOFF_MAX_MS` < `BACKOFF_INITIAL_MS` -> `Invalid("BACKOFF_MAX_MS")`
  - `BIND_ADDR=not-an-addr` -> `Invalid("BIND_ADDR")`
  - `LISTENER_MENTIONS=xyz` (not a 32-byte base58 key) -> `Invalid("LISTENER_MENTIONS")`
  - `SOLANA_RPC_WS_URL=https://x` (wrong scheme) -> `Invalid("SOLANA_RPC_WS_URL")`
- Tests:
  - `R1: defaults when only DATABASE_URL is set`
  - `R1: all overrides are applied`
  - `R1: missing DATABASE_URL is rejected`
  - `R1: processed commitment is rejected`
  - `R1: out-of-range numeric values are rejected`
  - `R1: backoff max below initial is rejected`
  - `R1: malformed addr, pubkey and url scheme are rejected`
  - `R1: binary exits 2 and names the bad variable`
- Layer: unit (`Config::from_map`) + process (spawn the built binary)

### Listener

### R2: The listener subscribes with logsSubscribe to the configured program at the configured commitment

- Why: this is the ingest source. A wrong filter silently ingests nothing.
- Must succeed:
  - built subscribe request == `{"jsonrpc":"2.0","id":1,"method":"logsSubscribe","params":[{"mentions":["<LISTENER_MENTIONS>"]},{"commitment":"<LISTENER_COMMITMENT>"}]}`
  - server reply `{"result":<u64>,"id":1}` -> subscription id stored, listener state `connected`
- Must fail:
  - reply with an `error` field -> `ListenerError::SubscribeRejected`, followed by a reconnect (R8)
- Tests:
  - `R2: subscribe request matches the configured mentions and commitment`
  - `R2: subscribe error reply is a SubscribeRejected error`
  - (live path covered by R22)
- Layer: unit (pure request builder / reply parser)

### R3 (removed 2026-12-22, replaced by R24): Only successful notifications whose logs show a transfer or burn instruction trigger a getTransaction

- Why: devnet token traffic is heavy, and each fetch costs an RPC request against a rate-limited endpoint.
- Must succeed (`should_fetch == true`):
  - `err: null` and logs contain `Program log: Instruction: Transfer`
  - same for `TransferChecked`, `Burn`, `BurnChecked`
- Must fail (`should_fetch == false`):
  - `err` non-null (failed tx), even with a `Transfer` log line
  - logs contain only `MintTo`, `InitializeAccount3`, `CloseAccount`, `Approve`
  - a lookalike line such as `Program log: Instruction: TransferFeeExtension` or `Program log: Burned 5` (exact-line match only)
  - notification JSON missing `signature` -> `ListenerError::MalformedNotification`
- Tests:
  - `R3: transfer, transferChecked, burn, burnChecked logs trigger fetch`
  - `R3: failed transaction does not trigger fetch`
  - `R3: unrelated token instructions do not trigger fetch`
  - `R3: lookalike log lines do not trigger fetch`
  - `R3: malformed notification is rejected`
- Layer: unit

### R4: The parser emits exactly one event per SPL Token transfer, transferChecked, burn or burnChecked instruction, top-level and inner

- Why: this is the core correctness property of the data. The old repo lost every burn after the first in a tx.
- Field mapping (jsonParsed `parsed.type` -> event):
  - `transfer`: kind=transfer, source=`info.source`, destination=`info.destination`, amount=`info.amount`, mint per R5, decimals from token balances if available
  - `transferChecked`: kind=transfer, mint=`info.mint`, amount=`info.tokenAmount.amount`, decimals=`info.tokenAmount.decimals`
  - `burn`: kind=burn, source=`info.account`, mint=`info.mint`, amount=`info.amount`, destination=null
  - `burnChecked`: kind=burn, source=`info.account`, mint=`info.mint`, amount/decimals from `info.tokenAmount`
  - authority = `info.authority` or else `info.multisigAuthority`
  - top-level instruction i -> `ix_index=i, inner_index=null`. Inner instruction j of group `index=i` -> `ix_index=i, inner_index=j`
  - `slot` from the response, `block_time` from `blockTime` (unix seconds -> UTC)
- Must succeed:
  - tx with 1 top-level burnChecked -> 1 burn event with exact fields
  - tx with 2 transfers + 1 burn (top-level and inner mixed) -> 3 events with correct indexes
  - amount `"18446744073709551615"` (u64::MAX) -> stored and returned exactly
- Must fail (zero events produced, no error):
  - same instruction types but `programId` != `TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA` (e.g. Token-2022 `TokenzQdBNbLqP5VEhdkAS6EPFLC1PHnBqCXEpPxuEb`)
  - spl-token `mintTo`, `approve`, `closeAccount`
  - `meta.err` non-null
- Must fail (error):
  - `amount` not a decimal u64 string (e.g. `"-1"`, `"1.5"`, `"18446744073709551616"`) -> `ParseError::BadAmount`, the whole tx is rejected (no partial insert)
  - `getTransaction` result `null` -> `ParseError::TxNotFound` (handled by R9 retry)
- Tests:
  - `R4: single burnChecked yields one exact burn event`
  - `R4: mixed top-level and inner instructions yield all events with correct indexes`
  - `R4: u64 max amount round-trips`
  - `R4: token-2022 and other programs are ignored`
  - `R4: non transfer/burn spl-token instructions are ignored`
  - `R4: failed transaction yields no events`
  - `R4: malformed amount rejects the transaction`
- Layer: unit, using **recorded real devnet `getTransaction` responses** in `tests/fixtures/*.json`. Each file is named by its devnet signature so anyone can re-fetch it. Synthetic edge cases (u64::MAX, bad amount) are recorded devnet responses with one field edited, and each file says which field. See open question Q1.

### R5: Mint for plain `transfer` is resolved from token balances; unresolvable events are skipped and counted

- Why: `transfer` (non-checked) carries no mint in its parsed info, and `mint` is NOT NULL and filterable.
- Must succeed:
  - `info.source` appears in `meta.preTokenBalances` (via `accountIndex` -> `message.accountKeys[i].pubkey`) -> mint and decimals taken from there
  - source absent from pre but `info.destination` in `postTokenBalances` -> mint from destination
- Must fail:
  - neither account found in token balances -> event skipped, `listener.unresolved_mint` counter +1, other events in the same tx still stored
- Tests:
  - `R5: transfer mint resolved from preTokenBalances`
  - `R5: transfer mint resolved from destination postTokenBalances`
  - `R5: unresolvable mint is skipped and counted`
- Layer: unit (fixtures)

### R6: Storage is idempotent per (signature, ix_index, inner_index)

- Why: reconnects, duplicate notifications and restarts must not create duplicate rows.
- Must succeed:
  - ingest tx T (3 events) into empty DB -> 3 rows, `ingest` returns the 3 inserted events with ids
- Must fail:
  - ingest T again -> 0 new rows, `ingest` returns empty vec
  - ingest a tx whose second event violates a CHECK constraint -> transaction rolled back, 0 rows from that tx
- Tests:
  - `R6: first ingest inserts all events`
  - `R6: re-ingest inserts nothing`
  - `R6: ingest is atomic per transaction`
- Layer: integration (real Postgres)

### R7: Newly inserted events are broadcast after commit, exactly once each

- Why: `/stream` clients must never see an event that is not queryable, or see one twice.
- Must succeed:
  - subscriber attached, ingest T -> receives 3 events in (ix_index, inner_index) order, each already visible to `SELECT`
  - zero subscribers, ingest T -> no error, rows stored
- Must fail:
  - re-ingest T -> subscriber receives nothing within 500 ms
- Tests:
  - `R7: inserted events are broadcast after commit in order`
  - `R7: ingest with no subscribers succeeds`
  - `R7: duplicates are not re-broadcast`
- Layer: integration

### R8: The listener reconnects forever with capped exponential backoff and full jitter

- Why: devnet WS drops connections. The listener must self-heal without thundering-herd retries.
- Policy: attempt n (0-based) sleeps a uniform random duration in `[0, min(BACKOFF_MAX_MS, BACKOFF_INITIAL_MS * 2^n)]`. n resets to 0 after a subscription is confirmed. The listener exits only on shutdown (R20).
- Must succeed:
  - `backoff_ceiling(n)` == 500, 1000, 2000, … capped at 30000 for defaults. No overflow at n = 1000.
  - 10 000 samples of `backoff_delay(n)` all lie in `[0, ceiling(n)]`
  - listener pointed at a closed local port (`ws://127.0.0.1:1`) with `BACKOFF_MAX_MS=50` -> after 1 s the task is still running, `/health` shows `listener.state == "connecting"` and `listener.reconnects >= 3`
- Must fail:
  - (the property is "never gives up": there is no must-fail return path. The test asserts the task has NOT finished)
- Tests:
  - `R8: backoff ceiling doubles and caps without overflow`
  - `R8: backoff delay stays within full-jitter bounds`
  - `R8: listener keeps reconnecting against an unreachable endpoint`
- Layer: unit + integration (real socket refusal, no fake server)

### R9: Fetching is bounded: bounded queue, bounded concurrency, bounded retries

- Why: a slow RPC must not block the WS read loop (which would get us disconnected) or grow memory without limit.
- Policy: the WS reader pushes signatures into an mpsc of `LISTENER_QUEUE_CAPACITY` with `try_send`. When full, the signature is dropped and `listener.dropped` +1. `LISTENER_CONCURRENCY` workers each run `getTransaction`. A `null` result or HTTP 429/5xx is retried up to 5 attempts with the R8 backoff (with `BACKOFF_INITIAL_MS`). After 5 attempts the signature is dropped and `listener.fetch_failed` +1.
- Must succeed:
  - `retry_decision(attempt=0..3, TxNotFound | Http429 | Http5xx)` == `Retry`
- Must fail:
  - `retry_decision(attempt=4, _)` == `GiveUp`
  - `retry_decision(_, Http400 | ParseError::BadAmount)` == `GiveUp` (non-retryable)
  - queue of capacity 1 with no consumer: second `enqueue` returns `Dropped` and counter == 1
- Tests:
  - `R9: retryable errors are retried up to 5 attempts`
  - `R9: non-retryable errors give up immediately`
  - `R9: full queue drops and counts`
- Layer: unit

### API

### R10: GET /health reports DB reachability and listener status

- Must succeed:
  - DB reachable -> 200 `{"status":"ok","db":"up","listener":{"state":"connected|connecting|disabled","reconnects":N,"dropped":N,"fetch_failed":N,"unresolved_mint":N,"last_event_at":<RFC3339 or null>}}`
  - `LISTENER_ENABLED=false` -> `listener.state == "disabled"`
  - not rate limited (exempt), so orchestrator probes never get a 429
- Must fail:
  - pool points at an unreachable DB (`connect_lazy` to `127.0.0.1:1`, 1 s acquire timeout) -> 503 `{"status":"degraded","db":"down",...}`. Health is the only route whose 503 body is not the §3 error shape, because probes parse it.
- Tests:
  - `R10: healthy service reports db up`
  - `R10: disabled listener is reported`
  - `R10: health is exempt from rate limiting`
  - `R10: unreachable db reports 503 degraded`
- Layer: integration

### R11: GET /events filters, validates and paginates

- Params: `mint` (base58 32-byte key), `kind` (`transfer`|`burn`), `limit` (1..=500, default 50), `before` (i64 ≥ 1). Unknown params are rejected.
- Order: `id DESC`. `next_before` = id of the last returned event if `events.len() == limit`, else `null`.
- Must succeed:
  - seed 5 events (2 mints × kinds) -> no params returns all 5 newest first
  - `mint=M1` -> only M1. `kind=burn` -> only burns. Both -> intersection
  - `limit=2` -> 2 events and `next_before` = 2nd id. Following `before=<next_before>` walks all pages with no duplicates and no gaps, and the last page has `next_before: null`
  - empty DB -> 200 `{"events":[],"next_before":null}`
- Must fail (400 `invalid_param`):
  - `limit=0`, `limit=501`, `limit=abc`
  - `kind=mint`
  - `mint=notbase58!`, `mint=` + valid base58 that decodes to ≠ 32 bytes
  - `mint=' OR 1=1 --` (rejected by validation, so it never reaches SQL)
  - `before=0`, `before=-5`, `before=99999999999999999999` (overflows i64)
  - `mnt=X` (unknown parameter)
- Tests:
  - `R11: lists events newest first`
  - `R11: filters by mint, kind, and both`
  - `R11: cursor pagination is complete and gap-free`
  - `R11: empty database returns empty page`
  - `R11: invalid limit is rejected`
  - `R11: invalid kind is rejected`
  - `R11: invalid mint is rejected`
  - `R11: invalid before is rejected`
  - `R11: unknown query parameter is rejected`
- Layer: integration

### R12: GET /events/{signature} returns all events of one transaction

- Must succeed:
  - seeded tx with 3 events -> 200, `events` ordered by (ix_index, inner_index NULLS FIRST)
- Must fail:
  - valid-format signature not in DB -> 404 `not_found`
  - signature not base58, or decodes to ≠ 64 bytes -> 400 `invalid_param`
  - 10 000-character path segment -> 400 `invalid_param` (no DB query issued)
- Tests:
  - `R12: returns all events for a signature in instruction order`
  - `R12: unknown signature is 404`
  - `R12: malformed signature is 400`
  - `R12: oversized signature is 400`
- Layer: integration

### R13: GET /stats returns counts per (mint, kind)

- Params: `limit` (1..=1000, default 100) caps the `by_mint_kind` rows. `total_events` is always the full count.
- Order: `count DESC, mint ASC, kind ASC`.
- Must succeed:
  - seed M1: 3 transfers + 1 burn, M2: 2 burns -> `total_events=6`, rows `[(M1,transfer,3),(M2,burn,2),(M1,burn,1)]`
  - `limit=1` -> one row, `total_events` still 6
  - empty DB -> `{"total_events":0,"by_mint_kind":[]}`
- Must fail:
  - `limit=0`, `limit=1001` -> 400 `invalid_param`
- Tests:
  - `R13: counts per mint and kind in order`
  - `R13: limit caps rows but not total`
  - `R13: empty database stats`
  - `R13: invalid stats limit is rejected`
- Layer: integration

### R14: WS /stream pushes each new event to every connected client, with optional filters

- Messages server -> client: `{"type":"event","data":Event}`. If the client falls behind by more than `BROADCAST_CAPACITY`: `{"type":"lagged","skipped":N}`, then the stream continues. Client text/binary messages are ignored. Ping gets pong. Close is honoured.
- Must succeed:
  - two clients connected, ingest tx with 2 events -> both receive the same 2 event messages
  - client on `?kind=burn` -> receives only burns. `?mint=M1` -> only M1
  - `BROADCAST_CAPACITY=2`, client does not read while 5 events are ingested -> client then reads a `lagged` message with `skipped >= 1`, and the connection stays open
  - client sends garbage text -> connection stays open and still receives events
- Must fail:
  - `?kind=mint` -> 400 `invalid_param` before upgrade
  - `MAX_WS_CLIENTS=1`, second connection -> 503 `too_many_clients` before upgrade. After the first closes, a new one succeeds
- Tests:
  - `R14: all clients receive new events`
  - `R14: stream filters by kind and mint`
  - `R14: slow client gets lagged notice and stays connected`
  - `R14: client garbage is ignored`
  - `R14: invalid stream filter is rejected before upgrade`
  - `R14: client cap is enforced and released`
- Layer: integration (real TCP server on an ephemeral port, tokio-tungstenite client)

### R15: Every error response uses the JSON error format

- Must succeed:
  - (cases in R11–R14 and R16–R17 assert the body shape)
- Must fail (still JSON, correct code):
  - `GET /nope` -> 404 `not_found`
  - `POST /events` -> 405 `method_not_allowed`
  - a DB error other than unavailability (e.g. table dropped mid-test) -> 500 `internal` with message exactly `"internal error"` (no SQL text in body)
- Tests:
  - `R15: unknown route is JSON 404`
  - `R15: wrong method is JSON 405`
  - `R15: internal errors do not leak details`
- Layer: integration

### R16: Requests are rate limited per client IP

- Key: TCP peer IP (`ConnectInfo<SocketAddr>`). `X-Forwarded-For` is **ignored**, because trusting it lets any client pick its own key.
- Must succeed:
  - `RATE_LIMIT_PER_SECOND=1, RATE_LIMIT_BURST=2`: 2 immediate requests from 127.0.0.1 -> 200
  - after a 3rd request from 127.0.0.1 is limited, a request bound to source IP 127.0.0.2 -> 200 (separate bucket)
  - after waiting ≥ 1 s, 127.0.0.1 is allowed again
- Must fail:
  - 3rd immediate request from 127.0.0.1 -> 429 `rate_limited` with a `Retry-After` header
  - 3rd request with `X-Forwarded-For: 10.9.9.9` from 127.0.0.1 -> still 429
- Tests:
  - `R16: burst is allowed`
  - `R16: exceeding burst returns 429 with Retry-After`
  - `R16: limits are per IP`
  - `R16: X-Forwarded-For cannot bypass the limit`
  - `R16: tokens refill over time`
- Layer: integration (Linux loopback 127.0.0.0/8)

### R17: Requests exceeding REQUEST_TIMEOUT_MS are aborted with a JSON 503

- The production layer stack is exposed as `app::apply_layers(Router, &Config) -> Router`. The test wraps its own slow route (`tokio::time::sleep`) with that exact stack. No production test-only routes.
- Must succeed:
  - `REQUEST_TIMEOUT_MS=200`, handler finishing in 50 ms -> 200
- Must fail:
  - same config, handler sleeping 1 s -> 503 `timeout` within ~200 ms (< 600 ms)
- Tests:
  - `R17: fast request passes the timeout layer`
  - `R17: slow request times out with JSON 503`
- Layer: integration

### R18: CORS allows only configured origins, GET only

- Must succeed:
  - `CORS_ALLOWED_ORIGINS=https://ok.test`: preflight `OPTIONS /events` with `Origin: https://ok.test`, `Access-Control-Request-Method: GET` -> `Access-Control-Allow-Origin: https://ok.test`, methods include GET
  - `CORS_ALLOWED_ORIGINS=*` -> `Access-Control-Allow-Origin: *`
- Must fail:
  - `Origin: https://evil.test` -> no `Access-Control-Allow-Origin` header
  - preflight requesting `POST` -> POST not in allowed methods
- Tests:
  - `R18: allowed origin gets CORS headers`
  - `R18: wildcard origin`
  - `R18: disallowed origin gets no CORS headers`
  - `R18: only GET is allowed cross-origin`
- Layer: integration

### R19: Every request is traced and carries a request id

- TraceLayer span with method, path, status, latency. `x-request-id` is propagated if the client sends one, otherwise generated (UUID v4) and returned.
- Must succeed:
  - request without `x-request-id` -> response has a non-empty `x-request-id`
  - request with `x-request-id: abc-123` -> response echoes `abc-123`
- Must fail:
  - two requests without an id -> ids differ
- Tests:
  - `R19: request id is generated`
  - `R19: request id is propagated`
  - `R19: generated request ids are unique`
- Layer: integration

### R20: SIGINT (and SIGTERM) triggers graceful shutdown

- Behaviour: stop accepting connections, let in-flight HTTP requests finish, send a WS Close frame to `/stream` clients, cancel the listener (CancellationToken), close the pool, exit 0. If not done within `SHUTDOWN_GRACE_SECS`, exit with code 1. SIGTERM is added beyond the brief because `docker stop` sends SIGTERM.
- Must succeed:
  - spawn the built binary (`LISTENER_ENABLED=false`), connect a WS client, send SIGINT -> client receives a Close frame, process exits 0 within `SHUTDOWN_GRACE_SECS`
  - same with SIGTERM -> exits 0
- Must fail:
  - after the signal, a new TCP connection to `BIND_ADDR` is refused once the process has exited
- Tests:
  - `R20: SIGINT closes streams and exits 0`
  - `R20: SIGTERM exits 0`
  - `R20: no connections accepted after shutdown`
- Layer: process (real binary, real Postgres)

### R21: Migrations run at startup and are idempotent

- Must succeed:
  - fresh DB -> app start creates `events` with the constraint `events_uniq`
  - second start on the same DB -> no error, no schema change
- Must fail:
  - inserting two rows with the same (signature, ix_index, NULL inner_index) directly in SQL -> unique violation (proves `NULLS NOT DISTINCT` is in effect)
- Tests:
  - `R21: migrations create schema on fresh database`
  - `R21: migrations are idempotent`
  - `R21: top-level duplicate with null inner_index is rejected by the database`
- Layer: integration

### R22: End to end against real devnet

- One test, `tests/devnet.rs`. It runs the real listener against `SOLANA_RPC_WS_URL`/`SOLANA_RPC_HTTP_URL` (devnet defaults) with real Postgres and the real API on an ephemeral port. No keys and no transactions sent: read-only.
- Must succeed:
  - within 120 s at least one event is stored. `GET /events/{its signature}` returns it. A `/stream` client connected before ingest received the same event id
- Must fail:
  - (none on devnet: the failure paths are covered by R3–R9 deterministically)
- Tests:
  - `R22: devnet transfer or burn flows from websocket to database to api and stream`
- Layer: testnet (devnet). See Q2 on CI gating.

## 6. Acceptance checks (delivery, not unit-tested)

| # | Check | How verified |
|---|---|---|
| A1 | `cargo fmt --check` clean | CI job |
| A2 | `cargo clippy --all-targets -- -D warnings` clean | CI job |
| A3 | `cargo test` (R1–R21) green against compose Postgres | CI job with a `postgres:17` service |
| A4 | R22 runs in CI | CI job (gating per Q2) |
| A5 | `docker compose up --build` -> `curl localhost:8080/health` returns 200 within 60 s | manual run, output pasted in README |
| A6 | Dockerfile is multi-stage, runtime image runs as non-root, no secrets baked in | review |
| A7 | All dependencies pinned to exact versions (`=x.y.z`), `Cargo.lock` committed, CI uses `--locked` | review + CI |
| A8 | README: architecture diagram, run instructions, real curl output captured from a run | review |
| A9 | `CLAUDE.md` and `.claude/` are gitignored | review |

## 7. Out of scope

- Token-2022 (`TokenzQ…`), and other instructions (mintTo, approve, closeAccount…).
- Backfill of history before the listener starts, and gap recovery for slots missed while disconnected (a restart misses what happened while down). See open risks.
- Mainnet. Devnet is the default, but any RPC URL works via config.
- Auth on the API. It is read-only public chain data.
- Reorg handling. `confirmed` events are stored as final. `finalized` is available via config.
- Horizontal scaling (several API replicas would each run a listener). One instance is assumed.
- Prometheus metrics. Counters are exposed in `/health` only.

## 8. Decisions (approved 2026-12-22)

- **Q1:** parser tests use recorded real devnet `getTransaction` responses in `tests/fixtures/`.
  Every edit to a recorded file is documented in `tests/fixtures/README.md`. The live devnet test
  (R22) stays.
- **Q2:** the devnet CI job is non-blocking (`continue-on-error: true`) but always runs. It is
  never skipped or `#[ignore]`d. The main job runs
  `cargo test --locked --lib --test config --test listener --test store --test api --test process --test adversarial`,
  and the devnet job runs `cargo test --locked --test devnet`.
- **Q3:** the pagination cursor is the event `id`.
- **Q4:** timeout is JSON 503 `timeout`.
- **Q5:** CORS defaults to `*` and is configurable with `CORS_ALLOWED_ORIGINS`.
- RPC endpoints are configurable (`SOLANA_RPC_HTTP_URL`, `SOLANA_RPC_WS_URL`), e.g. a Helius devnet
  URL `https://devnet.helius-rpc.com/?api-key=…` / `wss://devnet.helius-rpc.com/?api-key=…`.
  This motivates R23.

### R23 (approved 2026-12-22): Secrets in RPC and database URLs never appear in logs or Debug output

- Why: a Helius URL carries its API key in the query string, and `DATABASE_URL` carries a password.
  Logging the config at startup, or a reconnect error that prints the URL, would leak them.
- `redact_url` keeps scheme, host, port and path. It replaces the password with `***` and every
  query value with `***`. `impl Debug for Config` uses it for `database_url`, `rpc_http_url` and
  `rpc_ws_url`.
- Must succeed:
  - `redact_url("https://devnet.helius-rpc.com/?api-key=abc123")` == `"https://devnet.helius-rpc.com/?api-key=***"`
  - `redact_url("postgres://u:pw@db:5432/events")` == `"postgres://u:***@db:5432/events"`
  - `redact_url("https://api.devnet.solana.com")` unchanged
- Must fail (secret absent):
  - `format!("{:?}", config)` with secrets in all three URLs contains none of the secrets
  - the binary started with `SOLANA_RPC_WS_URL=ws://127.0.0.1:1/?api-key=sekret-r23` (so it logs reconnect errors) and a DB password `pw-r23`: after 2 s, stdout+stderr contain neither secret
- Tests:
  - `R23: redact_url hides api keys and passwords`
  - `R23: Config debug output hides secrets`
  - `R23: binary logs never contain rpc or db secrets`
- Layer: unit + process

## 8a. Spec changes after recording real devnet data (approved 2026-12-22)

Recording fixtures showed that three approved assumptions are false on devnet today:

1. **The SPL Token program no longer logs instruction names.** 26 Tokenkeg invocations across the
   recorded transactions, 0 `Program log: Instruction: …` lines. Approved R3 would therefore
   fetch almost nothing, and R22 would never see an event. The `Instruction: Burn…` lines that do
   appear come from other programs (e.g. Token-2022) in the same transaction.
2. **Devnet carries version 1 transactions.** With `maxSupportedTransactionVersion: 0`,
   `getBlock` fails with `-32015`, and `getTransaction` would too for v1 txs.
3. **SPL Token `batch` instructions** nest several transfers under one instruction
   (`parsed.type = "batch"`, `parsed.info.instructions[]`). With the approved R4 these transfers
   are silently lost, and the approved unique key `(signature, ix_index, inner_index)` cannot
   tell them apart.

### R24 (approved 2026-12-22, replaces R3): fetch every successful notification in which the SPL Token program actually executed

- Why: see (1). The log filter can only tell that Tokenkeg ran. R4 then decides what is a transfer/burn.
- Rule: `should_fetch` returns `Some(signature)` iff `err` is null and `logs` contains a line that
  exactly matches `Program TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA invoke [<n>]`.
- Must succeed: real devnet log sets (fixtures `446X…`, `4gyS…`, `2YU7…` batch, `2NRY…`) -> `Some(sig)`
- Must fail: failed tx (`5ynC…`) -> `None`. Only Token-2022 invoked (`3up1…`) -> `None`.
  Lookalikes (`Program log: Program Tokenkeg… invoke [1]`, `Program Tokenkeg…X invoke [1]`) -> `None`.
  Missing signature -> `MalformedNotification` (kept from R3).
- Tests: `R24: token program invocation in a successful tx triggers fetch`,
  `R24: failed tx does not trigger fetch`, `R24: tx without a token program invocation does not trigger fetch`,
  plus R3's `malformed notification is rejected` and `failed transaction does not trigger fetch`, carried over unchanged.
- Consequence: 3 R3 tests contradict R24 (they expect `None` when Tokenkeg ran): `transfer, transferChecked, burn,
  burnChecked logs trigger fetch` (would still pass), `unrelated token instructions do not trigger fetch` and
  `lookalike log lines do not trigger fetch`. The last two were **deleted** (approved 2026-12-22). The rest of R3's tests carry over under R24.
- Cost: every token tx is fetched. Public devnet allows ~10 req/s, so expect `dropped` to grow
  under load. A Helius URL in `SOLANA_RPC_HTTP_URL` fixes this. R9 already bounds memory.

### R25 (approved 2026-12-22): transfers and burns nested in an SPL Token `batch` instruction are emitted

- Rule: each `transfer`/`transferChecked`/`burn`/`burnChecked` in `parsed.info.instructions` of a
  Tokenkeg `batch` becomes an event with the enclosing instruction's `ix_index`/`inner_index` and
  `batch_index` = its position in the batch (0-based). Non-batched events have `batch_index = NULL`.
  R5 mint resolution applies.
- Schema: new column `batch_index SMALLINT NULL`. Unique key becomes
  `UNIQUE NULLS NOT DISTINCT (signature, ix_index, inner_index, batch_index)`. Event JSON gains `"batch_index"`.
- Must succeed: fixture `2YU7…` -> 6 events `(0,0,0..1)`, `(1,0,0..1)`, `(2,0,0..1)` with exact amounts and mints.
- Must fail: non-batched events never carry a `batch_index` (fixture `446X…`).
- Tests: `R25: transfers inside a batch instruction are emitted with batch_index`, `R25: non-batched events have no batch_index`.

### R26 (approved 2026-12-22): `getTransaction` requests support version 1 transactions

- Rule: request = `{"jsonrpc":"2.0","id":1,"method":"getTransaction","params":[sig,{"encoding":"jsonParsed","maxSupportedTransactionVersion":1,"commitment":<LISTENER_COMMITMENT>}]}`.
- Must fail: (version 0 would make the RPC return `-32015` for v1 txs. The test pins the exact request.)
- Test: `R26: getTransaction request supports version 1 transactions`.

### Test-detail notes (no rule change, flagged for transparency)

- R6 "atomic": with typed fields (`u64` amount, enum kind) no CHECK violation can be built from
  Rust, so the test makes Postgres reject the second row with a NUL byte in `mint`. Same property:
  the whole tx rolls back.
- R14 "lagged": a client not reading does not by itself make the server lag, because the TCP
  buffer absorbs 5 small frames. The test floods the capacity-2 channel with 1000 sends in a
  non-yielding loop while the client isn't reading, which is how lag actually happens.

## 9. Known risks (carried to JUDGE)

- Public devnet RPC limits (~100 req/10 s per IP). Under heavy token traffic, fetches will 429 and
  signatures get dropped (counted in `/health`). Use a private RPC URL for completeness.
- `logsSubscribe` gives at-most-once delivery while connected and nothing while disconnected.
  Events in a disconnect window are lost (no backfill, out of scope).
- `confirmed` commitment can in rare cases be rolled back. Such events would remain stored.
- No per-IP cap on concurrent `/stream` connections. One IP can hold up to `MAX_WS_CLIENTS`
  slots, about 10 new upgrades per second under the default rate limit. Mitigations in place:
  server ping every 30 s frees dead peers, and client messages are capped at 64 KiB. A per-IP WS
  cap is a follow-up.
- One malformed Token instruction (missing field) rejects the whole transaction (counted in
  `fetch_failed`), not only that instruction. A Tokenkeg instruction that the RPC cannot decode
  (no `parsed` object) is skipped without a counter.
- Hyper answers some malformed requests itself (400/414/431 for invalid HTTP, an oversized URI
  or oversized headers) before the router runs, so those bodies are not §3 JSON.
- If `REQUEST_TIMEOUT_MS` is set below 5 s (pool acquire timeout) or 2 s (health DB probe), a DB
  outage surfaces as `timeout` instead of `db_unavailable` / `degraded`. Defaults (10 s) are fine.
- The R2 subscription id is logged, not exposed in `/health`.

## 10. Independent review (VERIFY step 5, 2026-12-22)

A fresh reviewer that did not write the code got only this spec and the code. It reported no
high-severity findings and 11 medium/low ones:

| # | Finding | Outcome |
|---|---|---|
| 1 | R20: upgraded WS sessions are not tracked by axum's graceful shutdown, so the Close frame could race process exit | Fixed: `TaskTracker` for sessions, awaited inside the grace period. The Close send is bounded at 1 s. Covered by `R20: SIGINT closes streams and exits 0` |
| 2 | `/stream` buffered client messages up to 64 MiB; no keepalive; no per-IP cap | Fixed: 64 KiB message/frame cap and 30 s server ping (`adv_oversized_client_ws_message_ends_the_session`). Per-IP cap deferred (§9) |
| 3 | A DB outage during ingest dropped fetched events | Fixed: `FetchError::Db` is retried with backoff (`adv_transient_rpc_codes_and_db_outages_are_retried`) |
| 4 | Concurrent ingest workers could commit id N+1 before N, so `before` pagination could skip N | Fixed: transaction-scoped advisory lock serializes ingests (`adv_ingest_is_serialized_by_the_ingest_lock`) |
| 5 | Transient JSON-RPC codes (-32004/-32005/-32014/-32016/-32429) were not retried | Fixed (same test as #3) |
| 6 | No signal handling during startup (DB retry loop) | Fixed: signals handled from the first instruction (`adv_sigterm_during_startup_exits_cleanly`) |
| 7 | Handler panic dropped the connection; hyper-level errors are not JSON | Panic fixed with `CatchPanicLayer` (`adv_handler_panic_returns_json_500`). Hyper-level answered in §9 |
| 8 | Postgres 08xxx/57P0x outages surfaced as 500 `internal` | Fixed: `is_db_unavailable` maps them to 503 `db_unavailable`. Timeout interplay answered in §9 |
| 9 | Malformed instruction rejects whole tx; undecodable Tokenkeg instruction not counted | Answered in §9 |
| 10 | Listener never pinged; quiet filters reconnect every 60 s | Fixed: ping every 20 s, idle detection on last message |
| 11 | Subscription id only logged; invalid CORS header values dropped silently; invalid `RUST_LOG` silent | CORS validated at config (`adv_cors_origin_with_control_characters_is_rejected`). Invalid `RUST_LOG` now warns on stderr. Subscription id answered in §9 |

### Post-delivery fix (2026-12-22)

| # | Finding | Outcome |
|---|---|---|
| 12 | CI flake: `r20_sigint_closes_streams_and_exits_0` exited 1. After SIGINT, the shutdown branch and the finished-server branch of `run()`'s `select!` were both ready, and tokio picked one at random ("server stopped unexpectedly result=Ok(Ok(()))") | Fixed in `app::run`: the `select!` is `biased` toward shutdown, and a server exit counts as unexpected only when no shutdown was requested. The test is unchanged; the process suite passed 15/15 consecutive runs locally |

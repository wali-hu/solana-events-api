//! VERIFY-phase extra tests (on top of the spec tests R1–R26; these never replace them).
//! Invariants are stated next to each test. Deterministic pseudo-random mutation, no extra deps.

mod common;

use common::*;
use serde_json::{Value, json};
use solana_events_api::config::redact_url;
use solana_events_api::listener::parser::{TOKEN_PROGRAM_ID, parse_transaction};
use solana_events_api::listener::rpc_ws::should_fetch;
use solana_events_api::model::Kind;
use solana_events_api::store;
use sqlx::PgPool;

/// xorshift64*: deterministic so failures reproduce from the printed seed.
struct Rng(u64);
impl Rng {
    fn next(&mut self) -> u64 {
        self.0 ^= self.0 >> 12;
        self.0 ^= self.0 << 25;
        self.0 ^= self.0 >> 27;
        self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
    }
    fn below(&mut self, n: usize) -> usize {
        (self.next() % n as u64) as usize
    }
}

fn fixtures() -> Vec<(String, Value)> {
    let dir = format!("{}/tests/fixtures", env!("CARGO_MANIFEST_DIR"));
    let mut out = vec![];
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        if path.extension().is_some_and(|e| e == "json") {
            let v: Value = serde_json::from_str(&std::fs::read_to_string(&path).unwrap()).unwrap();
            let sig = v["transaction"]["signatures"][0].as_str().unwrap().to_string();
            out.push((sig, v));
        }
    }
    out
}

/// Pick a random node in the JSON tree and replace it with a hostile value.
fn mutate(v: &mut Value, rng: &mut Rng, depth: usize) {
    let hostile = |rng: &mut Rng| match rng.below(8) {
        0 => Value::Null,
        1 => json!(-1),
        2 => json!("18446744073709551616"),
        3 => json!(""),
        4 => json!([]),
        5 => json!({}),
        6 => json!(u64::MAX),
        _ => json!("not-a-number"),
    };
    match v {
        Value::Object(map) if !map.is_empty() && depth < 12 => {
            let keys: Vec<String> = map.keys().cloned().collect();
            let k = &keys[rng.below(keys.len())];
            if rng.below(4) == 0 {
                map.insert(k.clone(), hostile(rng));
            } else if rng.below(6) == 0 {
                map.remove(k);
            } else {
                mutate(map.get_mut(k).unwrap(), rng, depth + 1);
            }
        }
        Value::Array(arr) if !arr.is_empty() && depth < 12 => {
            let i = rng.below(arr.len());
            mutate(&mut arr[i], rng, depth + 1);
        }
        other => *other = hostile(rng),
    }
}

/// Invariant: for any mutation of a real transaction, `parse_transaction` returns Ok or Err and
/// never panics; every event it emits has a non-empty mint and source and comes from a valid index.
#[test]
fn adv_parser_never_panics_on_mutated_real_transactions() {
    let fx = fixtures();
    let mut rng = Rng(0x5EED_1234_ABCD_0001);
    for round in 0..4000 {
        let (sig, base) = &fx[round % fx.len()];
        let mut v = base.clone();
        for _ in 0..(1 + rng.below(4)) {
            mutate(&mut v, &mut rng, 0);
        }
        let result = std::panic::catch_unwind(|| parse_transaction(sig, &v));
        let outcome = result.unwrap_or_else(|_| panic!("parser panicked at round {round}"));
        if let Ok(out) = outcome {
            for e in &out.events {
                assert!(!e.mint.is_empty() && !e.source.is_empty(), "round {round}: {e:?}");
                assert!(e.ix_index >= 0);
            }
        }
    }
}

/// Invariant: `should_fetch` never panics on mutated notifications built from real logs.
#[test]
fn adv_should_fetch_never_panics_on_mutated_notifications() {
    let fx = fixtures();
    let mut rng = Rng(0x5EED_1234_ABCD_0002);
    for round in 0..4000 {
        let (sig, tx) = &fx[round % fx.len()];
        let mut n = json!({"params":{"result":{"context":{"slot":1},"value":{
            "signature": sig, "err": tx["meta"]["err"], "logs": tx["meta"]["logMessages"]}}}});
        mutate(&mut n, &mut rng, 0);
        let r = std::panic::catch_unwind(|| should_fetch(&n));
        assert!(r.is_ok(), "should_fetch panicked at round {round}");
    }
}

/// Invariant: a token program id that is only *mentioned* (account list, data) never triggers a fetch.
#[test]
fn adv_mentioning_the_token_program_without_invoking_it_does_not_trigger_fetch() {
    let n = json!({"params":{"result":{"context":{"slot":1},"value":{"signature":"s","err":null,"logs":[
        format!("Program log: account {TOKEN_PROGRAM_ID}"),
        format!("Program data: {TOKEN_PROGRAM_ID}"),
        format!("Program {TOKEN_PROGRAM_ID} invoke []"),
        format!("Program {TOKEN_PROGRAM_ID} invoke [1x]"),
    ]}}}});
    assert_eq!(should_fetch(&n), Ok(None));
}

/// Invariant: for random secrets in query values and passwords, `redact_url` never echoes them.
#[test]
fn adv_redact_url_never_echoes_random_secrets() {
    let mut rng = Rng(0x5EED_1234_ABCD_0003);
    let alphabet: Vec<char> = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789-_.~%"
        .chars()
        .collect();
    for _ in 0..2000 {
        let secret: String = (0..(8 + rng.below(40)))
            .map(|_| alphabet[rng.below(alphabet.len())])
            .collect();
        for url in [
            format!("https://devnet.helius-rpc.com/?api-key={secret}"),
            format!("wss://h.example/path?a=1&api-key={secret}&b=2"),
            format!("postgres://user:{secret}@db:5432/events"),
            format!("https://h.example/?{secret}"),
        ] {
            assert!(!redact_url(&url).contains(&secret), "{url} -> {}", redact_url(&url));
        }
    }
}

/// Max-size page: limit=500 returns exactly 500 rows and a cursor; the rest follows with no overlap.
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn adv_max_page_size_returns_500_and_a_cursor(pool: PgPool) {
    let s = sig(77);
    let events: Vec<_> = (0..600i16)
        .map(|i| ev(&s, i, None, Kind::Transfer, &pk(1), i as u64))
        .collect();
    store::ingest(&pool, &events).await.unwrap();
    let app = spawn_app(pool, test_config(&[])).await;
    let p1: Value = reqwest::get(app.url("/events?limit=500"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p1["events"].as_array().unwrap().len(), 500);
    let cursor = p1["next_before"].as_i64().expect("cursor on a full page");
    let p2: Value = reqwest::get(app.url(&format!("/events?limit=500&before={cursor}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert_eq!(p2["events"].as_array().unwrap().len(), 100);
    assert!(p2["next_before"].is_null());
}

/// SQL-shaped input in the path is rejected by validation and leaves the table intact.
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn adv_sql_in_signature_path_is_rejected_and_harmless(pool: PgPool) {
    store::ingest(&pool, &[ev(&sig(5), 0, None, Kind::Burn, &pk(1), 1)])
        .await
        .unwrap();
    let app = spawn_app(pool.clone(), test_config(&[])).await;
    let resp = reqwest::get(app.url("/events/x';DROP%20TABLE%20events;--"))
        .await
        .unwrap();
    assert_error(resp, 400, "invalid_param").await;
    let n: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(n, 1);
}

/// A very long query string still gets a JSON error, not a crash or an HTML/text body.
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn adv_huge_query_string_gets_json_error(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let mint = "1".repeat(8000);
    let resp = reqwest::Client::new()
        .get(app.url("/events"))
        .query(&[("mint", mint.as_str())])
        .send()
        .await
        .unwrap();
    assert_error(resp, 400, "invalid_param").await;
}

/// Repeated parameters are ambiguous and rejected.
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn adv_repeated_query_parameter_is_rejected(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let resp = reqwest::get(app.url("/events?limit=1&limit=500")).await.unwrap();
    assert_error(resp, 400, "invalid_param").await;
}

// ================================================================ regressions for review findings

use std::time::Duration;

use axum::Router;
use axum::routing::get;
use futures_util::{SinkExt, StreamExt};
use solana_events_api::app;
use solana_events_api::config::{Config, ConfigError};
use solana_events_api::listener::fetch::{FetchError, RetryDecision, retry_decision, rpc_error};
use tokio_tungstenite::tungstenite::Message;

/// Review #2: a client message larger than 64 KiB is refused and the session ends (no unbounded buffering).
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn adv_oversized_client_ws_message_ends_the_session(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let (mut ws, _) = tokio_tungstenite::connect_async(app.ws_url("/stream")).await.unwrap();
    let _ = ws.send(Message::Text("x".repeat(100 * 1024).into())).await;
    let ended = tokio::time::timeout(Duration::from_secs(3), async {
        loop {
            match ws.next().await {
                None | Some(Err(_)) | Some(Ok(Message::Close(_))) => return true,
                Some(Ok(_)) => continue,
            }
        }
    })
    .await;
    assert_eq!(ended, Ok(true), "server must end the session");
}

/// Review #4: ingests are serialized by a transaction-scoped advisory lock, so ids commit in order
/// and cursor pagination cannot skip a late-committing row. The key mirrors `store::INGEST_LOCK_KEY`.
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn adv_ingest_is_serialized_by_the_ingest_lock(pool: PgPool) {
    let mut holder = pool.begin().await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(0x5345_4150_4931_i64)
        .execute(&mut *holder)
        .await
        .unwrap();
    let p = pool.clone();
    let ingest = tokio::spawn(async move { store::ingest(&p, &[ev(&sig(3), 0, None, Kind::Burn, &pk(1), 1)]).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(!ingest.is_finished(), "ingest must wait for the lock");
    holder.commit().await.unwrap();
    let inserted = tokio::time::timeout(Duration::from_secs(3), ingest)
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(inserted.len(), 1);
}

/// Review #3 and #5: transient JSON-RPC codes and database outages are retried; others are not.
#[test]
fn adv_transient_rpc_codes_and_db_outages_are_retried() {
    for code in [-32004, -32005, -32014, -32016, -32429, 429] {
        let e = rpc_error(&json!({"code": code, "message": "x"}));
        assert!(matches!(e, FetchError::RpcRetryable(_)), "{code}");
        assert_eq!(retry_decision(0, &e), RetryDecision::Retry, "{code}");
    }
    let permanent = rpc_error(&json!({"code": -32602, "message": "invalid params"}));
    assert!(matches!(permanent, FetchError::Rpc(_)));
    assert_eq!(retry_decision(0, &permanent), RetryDecision::GiveUp);
    assert_eq!(
        retry_decision(0, &FetchError::Db("pool timed out".into())),
        RetryDecision::Retry
    );
    assert_eq!(
        retry_decision(4, &FetchError::Db("pool timed out".into())),
        RetryDecision::GiveUp
    );
}

/// Review #7: a panicking handler yields the §3 JSON 500, not a dropped connection.
#[tokio::test]
async fn adv_handler_panic_returns_json_500() {
    let config = test_config(&[]);
    let r: Router = Router::new().route(
        "/boom",
        get(|| async {
            if std::hint::black_box(true) {
                panic!("boom");
            }
            "unreachable"
        }),
    );
    let router = app::apply_layers(r, &config);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(app::serve(listener, router, std::future::pending()));
    let resp = reqwest::get(format!("http://{addr}/boom")).await.unwrap();
    let body = assert_error(resp, 500, "internal").await;
    assert_eq!(body["error"]["message"], "internal error");
}

/// Review #11: a CORS origin that is not a valid header value is rejected at startup.
#[test]
fn adv_cors_origin_with_control_characters_is_rejected() {
    let e = Config::from_map(&vars(&[("CORS_ALLOWED_ORIGINS", "http://a.test\u{7f}")])).unwrap_err();
    assert_eq!(e, ConfigError::Invalid("CORS_ALLOWED_ORIGINS"));
}

/// Review #6: SIGTERM while the database is still unreachable (startup retry loop) exits 0 promptly.
#[test]
fn adv_sigterm_during_startup_exits_cleanly() {
    let port = std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port();
    let mut child = std::process::Command::new(env!("CARGO_BIN_EXE_solana-events-api"))
        .env_clear()
        .env("DATABASE_URL", "postgres://u:p@127.0.0.1:1/db")
        .env("BIND_ADDR", format!("127.0.0.1:{port}"))
        .env("LISTENER_ENABLED", "false")
        .stdout(std::process::Stdio::null())
        .stderr(std::process::Stdio::null())
        .spawn()
        .unwrap();
    std::thread::sleep(Duration::from_millis(800));
    std::process::Command::new("kill")
        .arg("-TERM")
        .arg(child.id().to_string())
        .status()
        .unwrap();
    let deadline = std::time::Instant::now() + Duration::from_secs(3);
    let status = loop {
        if let Some(s) = child.try_wait().unwrap() {
            break s;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "did not exit after SIGTERM during startup"
        );
        std::thread::sleep(Duration::from_millis(50));
    };
    assert_eq!(status.code(), Some(0));
}

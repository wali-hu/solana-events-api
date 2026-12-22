//! Shared helpers for integration tests. Real Postgres (docker compose), real TCP, no mocks.
#![allow(dead_code)]

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use solana_events_api::app::{self, AppState};
use solana_events_api::config::Config;
use solana_events_api::model::{Kind, NewEvent};
use solana_events_api::stats::{ListenerState, ListenerStats};
use sqlx::PgPool;
use tokio::net::TcpListener;

/// Base env map with only `DATABASE_URL` set.
pub fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    let mut m: HashMap<String, String> = HashMap::new();
    m.insert("DATABASE_URL".into(), "postgres://u:p@localhost:5432/db".into());
    for (k, v) in pairs {
        m.insert((*k).into(), (*v).into());
    }
    m
}

/// Config for in-process API tests: listener off, generous rate limit so only R16 trips it.
pub fn test_config(overrides: &[(&str, &str)]) -> Config {
    let mut base = vec![
        ("LISTENER_ENABLED", "false"),
        ("RATE_LIMIT_PER_SECOND", "10000"),
        ("RATE_LIMIT_BURST", "10000"),
    ];
    base.extend_from_slice(overrides);
    Config::from_map(&vars(&base)).expect("test config must be valid")
}

pub struct TestApp {
    pub addr: SocketAddr,
    pub base: String,
    pub state: AppState,
}

impl TestApp {
    pub fn url(&self, path: &str) -> String {
        format!("{}{}", self.base, path)
    }
    pub fn ws_url(&self, path: &str) -> String {
        format!("ws://{}{}", self.addr, path)
    }
}

/// Start the real router on an ephemeral port.
pub async fn spawn_app(pool: PgPool, config: Config) -> TestApp {
    let stats = Arc::new(ListenerStats::new(ListenerState::Disabled));
    spawn_app_with_stats(pool, config, stats).await
}

pub async fn spawn_app_with_stats(pool: PgPool, config: Config, stats: Arc<ListenerStats>) -> TestApp {
    let state = AppState::new(pool, Arc::new(config), stats);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let router = app::router(state.clone());
    tokio::spawn(app::serve(listener, router, std::future::pending()));
    TestApp {
        addr,
        base: format!("http://{addr}"),
        state,
    }
}

/// Deterministic valid 32-byte base58 public key.
pub fn pk(n: u8) -> String {
    bs58::encode([n; 32]).into_string()
}

/// Deterministic valid 64-byte base58 signature.
pub fn sig(n: u8) -> String {
    bs58::encode([n; 64]).into_string()
}

pub fn ev(signature: &str, ix: i16, inner: Option<i16>, kind: Kind, mint: &str, amount: u64) -> NewEvent {
    NewEvent {
        signature: signature.into(),
        slot: 1000 + i64::from(ix),
        block_time: None,
        ix_index: ix,
        inner_index: inner,
        batch_index: None,
        kind,
        mint: mint.into(),
        amount,
        decimals: Some(6),
        source: pk(200),
        destination: if kind == Kind::Transfer { Some(pk(201)) } else { None },
        authority: Some(pk(202)),
    }
}

/// Assert a reqwest response is a §3 JSON error with `status` and `code`. Returns the body.
pub async fn assert_error(resp: reqwest::Response, status: u16, code: &str) -> Value {
    assert_eq!(resp.status().as_u16(), status, "status");
    let ct = resp
        .headers()
        .get("content-type")
        .map(|v| v.to_str().unwrap().to_string())
        .unwrap_or_default();
    assert!(ct.starts_with("application/json"), "content-type was {ct:?}");
    let body: Value = resp.json().await.expect("json body");
    assert_eq!(body["error"]["code"], code, "body: {body}");
    assert!(body["error"]["message"].is_string(), "body: {body}");
    body
}

/// Perform a WebSocket handshake with plain HTTP to read a rejection status and JSON body.
pub async fn ws_handshake(url: &str) -> (u16, Option<Value>) {
    let resp = reqwest::Client::new()
        .get(url)
        .header("connection", "Upgrade")
        .header("upgrade", "websocket")
        .header("sec-websocket-version", "13")
        .header("sec-websocket-key", "dGhlIHNhbXBsZSBub25jZQ==")
        .send()
        .await
        .unwrap();
    let status = resp.status().as_u16();
    let body = if status == 101 { None } else { resp.json().await.ok() };
    (status, body)
}

pub async fn wait_until<F: FnMut() -> bool>(timeout: Duration, mut f: F) -> bool {
    let deadline = tokio::time::Instant::now() + timeout;
    while tokio::time::Instant::now() < deadline {
        if f() {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    f()
}

/// Admin URL for the compose Postgres (the same variable `#[sqlx::test]` uses).
pub fn admin_database_url() -> String {
    std::env::var("DATABASE_URL").expect("DATABASE_URL must point at the compose Postgres")
}

/// Create a fresh, empty database and return its URL (for process tests).
pub async fn fresh_database_url(prefix: &str) -> String {
    let admin = admin_database_url();
    let pool = PgPool::connect(&admin).await.unwrap();
    let name = format!("{prefix}_{}", uuid::Uuid::new_v4().simple());
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&pool)
        .await
        .unwrap();
    pool.close().await;
    replace_db_name(&admin, &name)
}

pub fn replace_db_name(url: &str, name: &str) -> String {
    let (base, _) = url.rsplit_once('/').expect("url has a db name");
    let query = url.split_once('?').map(|(_, q)| format!("?{q}")).unwrap_or_default();
    format!("{base}/{name}{query}")
}

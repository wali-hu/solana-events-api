//! R22 — end to end against real Solana devnet (read-only, no keys). Real Postgres, real API.
//! Uses SOLANA_RPC_HTTP_URL / SOLANA_RPC_WS_URL from the environment when set (e.g. a Helius
//! devnet URL), otherwise the public devnet defaults.

mod common;

use std::sync::Arc;
use std::time::{Duration, Instant};

use common::*;
use futures_util::StreamExt;
use serde_json::Value;
use solana_events_api::listener;
use solana_events_api::stats::{ListenerState, ListenerStats};
use sqlx::PgPool;
use tokio_tungstenite::tungstenite::Message;

/// R22: devnet transfer or burn flows from websocket to database to api and stream
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r22_devnet_transfer_or_burn_flows_from_websocket_to_database_to_api_and_stream(pool: PgPool) {
    let mut overrides: Vec<(&str, String)> = vec![("LISTENER_ENABLED", "true".into())];
    for k in ["SOLANA_RPC_HTTP_URL", "SOLANA_RPC_WS_URL"] {
        if let Ok(v) = std::env::var(k) {
            overrides.push((k, v));
        }
    }
    let refs: Vec<(&str, &str)> = overrides.iter().map(|(k, v)| (*k, v.as_str())).collect();
    let config = test_config(&refs);
    let stats = Arc::new(ListenerStats::new(ListenerState::Connecting));
    let app = spawn_app_with_stats(pool, config, stats).await;

    // stream client connected before any ingest
    let (mut ws, _) = tokio_tungstenite::connect_async(app.ws_url("/stream")).await.unwrap();
    let s = &app.state;
    let handle = listener::spawn(
        s.config.clone(),
        s.pool.clone(),
        s.events_tx.clone(),
        s.stats.clone(),
        s.shutdown.clone(),
    );

    // first event from the stream
    let deadline = Instant::now() + Duration::from_secs(120);
    let streamed: Value = loop {
        let left = deadline
            .checked_duration_since(Instant::now())
            .expect("no devnet event within 120 s");
        match tokio::time::timeout(left, ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => {
                let v: Value = serde_json::from_str(&t).unwrap();
                if v["type"] == "event" {
                    break v["data"].clone();
                }
            }
            Ok(Some(Ok(_))) => continue,
            other => panic!("stream ended or timed out: {other:?}"),
        }
    };
    let id = streamed["id"].as_i64().unwrap();
    let signature = streamed["signature"].as_str().unwrap().to_string();
    assert!(["transfer", "burn"].contains(&streamed["kind"].as_str().unwrap()));

    // same event is queryable by signature
    let body: Value = reqwest::get(app.url(&format!("/events/{signature}")))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    let found = body["events"]
        .as_array()
        .unwrap()
        .iter()
        .any(|e| e["id"].as_i64() == Some(id));
    assert!(
        found,
        "streamed event {id} must be returned by GET /events/{signature}: {body}"
    );

    // and listed
    let page: Value = reqwest::get(app.url("/events?limit=500"))
        .await
        .unwrap()
        .json()
        .await
        .unwrap();
    assert!(
        page["events"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["id"].as_i64() == Some(id))
    );

    s.shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("listener stops")
        .unwrap();
}

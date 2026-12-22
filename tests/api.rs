//! R8 (reconnect, integration), R10–R19 — the real router on a real TCP port, real Postgres.

mod common;

use std::net::{IpAddr, Ipv4Addr};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::{Duration, Instant};

use axum::Router;
use axum::routing::get;
use common::*;
use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use solana_events_api::app;
use solana_events_api::listener;
use solana_events_api::model::{Event, Kind};
use solana_events_api::stats::{ListenerState, ListenerStats};
use solana_events_api::store;
use sqlx::PgPool;
use sqlx::postgres::PgPoolOptions;
use tokio::net::TcpListener;
use tokio_tungstenite::tungstenite::Message;

fn http() -> reqwest::Client {
    reqwest::Client::new()
}

/// 5 events: M1 transfer x2, M1 burn, M2 transfer, M2 burn; ids ascending in this order.
async fn seed5(pool: &PgPool) -> Vec<Event> {
    let mut out = vec![];
    let rows = [
        (Kind::Transfer, 1u8),
        (Kind::Transfer, 1),
        (Kind::Burn, 1),
        (Kind::Transfer, 2),
        (Kind::Burn, 2),
    ];
    for (i, (kind, m)) in rows.iter().enumerate() {
        let s = sig(10 + i as u8);
        out.extend(
            store::ingest(pool, &[ev(&s, 0, None, *kind, &pk(*m), 100 + i as u64)])
                .await
                .unwrap(),
        );
    }
    out
}

async fn get_json(url: &str) -> (u16, Value) {
    let r = http().get(url).send().await.unwrap();
    let s = r.status().as_u16();
    (s, r.json().await.unwrap())
}

fn ids(page: &Value) -> Vec<i64> {
    page["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["id"].as_i64().unwrap())
        .collect()
}

// ---------------------------------------------------------------- R8 (integration)

/// R8: listener keeps reconnecting against an unreachable endpoint
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r8_listener_keeps_reconnecting_against_an_unreachable_endpoint(pool: PgPool) {
    let config = test_config(&[
        ("LISTENER_ENABLED", "true"),
        ("SOLANA_RPC_WS_URL", "ws://127.0.0.1:1"),
        ("SOLANA_RPC_HTTP_URL", "http://127.0.0.1:1"),
        ("BACKOFF_INITIAL_MS", "10"),
        ("BACKOFF_MAX_MS", "50"),
    ]);
    let stats = Arc::new(ListenerStats::new(ListenerState::Connecting));
    let app = spawn_app_with_stats(pool, config, stats.clone()).await;
    let s = &app.state;
    let handle = listener::spawn(
        s.config.clone(),
        s.pool.clone(),
        s.events_tx.clone(),
        s.stats.clone(),
        s.shutdown.clone(),
    );
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(!handle.is_finished(), "listener must never give up");
    assert!(stats.reconnects.load(Ordering::Relaxed) >= 3);
    let (status, body) = get_json(&app.url("/health")).await;
    assert_eq!(status, 200);
    assert_eq!(body["listener"]["state"], "connecting");
    assert!(body["listener"]["reconnects"].as_u64().unwrap() >= 3);
    s.shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("listener stops on cancel")
        .unwrap();
}

// ---------------------------------------------------------------- R10

/// R10: healthy service reports db up
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r10_healthy_service_reports_db_up(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let (status, body) = get_json(&app.url("/health")).await;
    assert_eq!(status, 200);
    assert_eq!(body["status"], "ok");
    assert_eq!(body["db"], "up");
    for k in [
        "state",
        "reconnects",
        "dropped",
        "fetch_failed",
        "unresolved_mint",
        "last_event_at",
    ] {
        assert!(body["listener"].get(k).is_some(), "missing listener.{k}: {body}");
    }
}

/// R10: disabled listener is reported
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r10_disabled_listener_is_reported(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let (_, body) = get_json(&app.url("/health")).await;
    assert_eq!(body["listener"]["state"], "disabled");
}

/// R10: health is exempt from rate limiting
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r10_health_is_exempt_from_rate_limiting(pool: PgPool) {
    let app = spawn_app(
        pool,
        test_config(&[("RATE_LIMIT_PER_SECOND", "1"), ("RATE_LIMIT_BURST", "1")]),
    )
    .await;
    for _ in 0..10 {
        assert_eq!(http().get(app.url("/health")).send().await.unwrap().status(), 200);
    }
}

/// R10: unreachable db reports 503 degraded
#[tokio::test]
async fn r10_unreachable_db_reports_503_degraded() {
    let pool = PgPoolOptions::new()
        .acquire_timeout(Duration::from_secs(1))
        .connect_lazy("postgres://u:p@127.0.0.1:1/db")
        .unwrap();
    let app = spawn_app(pool, test_config(&[])).await;
    let (status, body) = get_json(&app.url("/health")).await;
    assert_eq!(status, 503);
    assert_eq!(body["status"], "degraded");
    assert_eq!(body["db"], "down");
}

// ---------------------------------------------------------------- R11

/// R11: lists events newest first
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_lists_events_newest_first(pool: PgPool) {
    let seeded = seed5(&pool).await;
    let app = spawn_app(pool, test_config(&[])).await;
    let (status, page) = get_json(&app.url("/events")).await;
    assert_eq!(status, 200);
    let mut want: Vec<i64> = seeded.iter().map(|e| e.id).collect();
    want.reverse();
    assert_eq!(ids(&page), want);
    assert_eq!(page["next_before"], Value::Null);
    let first: Event = serde_json::from_value(page["events"][0].clone()).unwrap();
    assert_eq!(first, seeded[4]);
    assert!(page["events"][0]["amount"].is_string(), "amount must be a JSON string");
}

/// R11: filters by mint, kind, and both
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_filters_by_mint_kind_and_both(pool: PgPool) {
    let s = seed5(&pool).await;
    let app = spawn_app(pool, test_config(&[])).await;
    let (_, p) = get_json(&app.url(&format!("/events?mint={}", pk(1)))).await;
    assert_eq!(ids(&p), vec![s[2].id, s[1].id, s[0].id]);
    let (_, p) = get_json(&app.url("/events?kind=burn")).await;
    assert_eq!(ids(&p), vec![s[4].id, s[2].id]);
    let (_, p) = get_json(&app.url(&format!("/events?mint={}&kind=transfer", pk(2)))).await;
    assert_eq!(ids(&p), vec![s[3].id]);
}

/// R11: cursor pagination is complete and gap-free
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_cursor_pagination_is_complete_and_gap_free(pool: PgPool) {
    let s = seed5(&pool).await;
    let app = spawn_app(pool, test_config(&[])).await;
    let (_, p1) = get_json(&app.url("/events?limit=2")).await;
    assert_eq!(ids(&p1), vec![s[4].id, s[3].id]);
    assert_eq!(p1["next_before"], s[3].id);
    let mut all = ids(&p1);
    let mut cursor = p1["next_before"].clone();
    let mut pages = 1;
    while !cursor.is_null() {
        let (_, p) = get_json(&app.url(&format!("/events?limit=2&before={cursor}"))).await;
        all.extend(ids(&p));
        cursor = p["next_before"].clone();
        pages += 1;
        assert!(pages < 10, "pagination must terminate");
    }
    let mut want: Vec<i64> = s.iter().map(|e| e.id).collect();
    want.reverse();
    assert_eq!(all, want, "no duplicates, no gaps");
}

/// R11: empty database returns empty page
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_empty_database_returns_empty_page(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let (status, p) = get_json(&app.url("/events")).await;
    assert_eq!(status, 200);
    assert_eq!(p, serde_json::json!({"events": [], "next_before": null}));
}

async fn expect_invalid(app: &TestApp, query: &[(&str, &str)]) {
    let resp = http().get(app.url("/events")).query(query).send().await.unwrap();
    assert_error(resp, 400, "invalid_param").await;
}

/// R11: invalid limit is rejected
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_invalid_limit_is_rejected(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    for v in ["0", "501", "abc", "-1"] {
        expect_invalid(&app, &[("limit", v)]).await;
    }
}

/// R11: invalid kind is rejected
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_invalid_kind_is_rejected(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    for v in ["mint", "BURN", ""] {
        expect_invalid(&app, &[("kind", v)]).await;
    }
}

/// R11: invalid mint is rejected
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_invalid_mint_is_rejected(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let short = bs58::encode([7u8; 31]).into_string();
    for v in ["notbase58!", short.as_str(), "' OR 1=1 --", ""] {
        expect_invalid(&app, &[("mint", v)]).await;
    }
}

/// R11: invalid before is rejected
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_invalid_before_is_rejected(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    for v in ["0", "-5", "99999999999999999999", "x"] {
        expect_invalid(&app, &[("before", v)]).await;
    }
}

/// R11: unknown query parameter is rejected
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r11_unknown_query_parameter_is_rejected(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    expect_invalid(&app, &[("mnt", "X")]).await;
}

// ---------------------------------------------------------------- R12

/// R12: returns all events for a signature in instruction order
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r12_returns_all_events_for_a_signature_in_instruction_order(pool: PgPool) {
    let s = sig(42);
    // inserted out of order on purpose
    store::ingest(&pool, &[ev(&s, 2, None, Kind::Burn, &pk(1), 3)])
        .await
        .unwrap();
    store::ingest(
        &pool,
        &[
            ev(&s, 1, Some(0), Kind::Transfer, &pk(1), 2),
            ev(&s, 1, None, Kind::Transfer, &pk(1), 1),
        ],
    )
    .await
    .unwrap();
    store::ingest(&pool, &[ev(&sig(43), 0, None, Kind::Burn, &pk(1), 9)])
        .await
        .unwrap();
    let app = spawn_app(pool, test_config(&[])).await;
    let (status, body) = get_json(&app.url(&format!("/events/{s}"))).await;
    assert_eq!(status, 200);
    assert_eq!(body["signature"], s);
    let order: Vec<(i64, Value)> = body["events"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| (e["ix_index"].as_i64().unwrap(), e["inner_index"].clone()))
        .collect();
    assert_eq!(order, vec![(1, Value::Null), (1, Value::from(0)), (2, Value::Null)]);
}

/// R12: unknown signature is 404
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r12_unknown_signature_is_404(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let resp = http()
        .get(app.url(&format!("/events/{}", sig(99))))
        .send()
        .await
        .unwrap();
    assert_error(resp, 404, "not_found").await;
}

/// R12: malformed signature is 400
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r12_malformed_signature_is_400(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let short = bs58::encode([5u8; 32]).into_string();
    for s in ["not-base58!", "0OIl", short.as_str()] {
        let resp = http().get(app.url(&format!("/events/{s}"))).send().await.unwrap();
        assert_error(resp, 400, "invalid_param").await;
    }
}

/// R12: oversized signature is 400
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r12_oversized_signature_is_400(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let huge = "1".repeat(10_000);
    let resp = http().get(app.url(&format!("/events/{huge}"))).send().await.unwrap();
    assert_error(resp, 400, "invalid_param").await;
}

// ---------------------------------------------------------------- R13

async fn seed_stats(pool: &PgPool) {
    let mut n = 0u8;
    let mut add = |kind: Kind, m: u8| {
        n += 1;
        ev(&sig(100 + n), 0, None, kind, &pk(m), 1)
    };
    let rows = vec![
        add(Kind::Transfer, 1),
        add(Kind::Transfer, 1),
        add(Kind::Transfer, 1),
        add(Kind::Burn, 1),
        add(Kind::Burn, 2),
        add(Kind::Burn, 2),
    ];
    for r in rows {
        store::ingest(pool, &[r]).await.unwrap();
    }
}

/// R13: counts per mint and kind in order
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r13_counts_per_mint_and_kind_in_order(pool: PgPool) {
    seed_stats(&pool).await;
    let app = spawn_app(pool, test_config(&[])).await;
    let (status, body) = get_json(&app.url("/stats")).await;
    assert_eq!(status, 200);
    assert_eq!(
        body,
        serde_json::json!({
            "total_events": 6,
            "by_mint_kind": [
                {"mint": pk(1), "kind": "transfer", "count": 3},
                {"mint": pk(2), "kind": "burn", "count": 2},
                {"mint": pk(1), "kind": "burn", "count": 1},
            ]
        })
    );
}

/// R13: limit caps rows but not total
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r13_limit_caps_rows_but_not_total(pool: PgPool) {
    seed_stats(&pool).await;
    let app = spawn_app(pool, test_config(&[])).await;
    let (_, body) = get_json(&app.url("/stats?limit=1")).await;
    assert_eq!(body["total_events"], 6);
    assert_eq!(body["by_mint_kind"].as_array().unwrap().len(), 1);
}

/// R13: empty database stats
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r13_empty_database_stats(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let (status, body) = get_json(&app.url("/stats")).await;
    assert_eq!(status, 200);
    assert_eq!(body, serde_json::json!({"total_events": 0, "by_mint_kind": []}));
}

/// R13: invalid stats limit is rejected
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r13_invalid_stats_limit_is_rejected(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    for v in ["0", "1001", "x"] {
        let resp = http()
            .get(app.url("/stats"))
            .query(&[("limit", v)])
            .send()
            .await
            .unwrap();
        assert_error(resp, 400, "invalid_param").await;
    }
}

// ---------------------------------------------------------------- R14

type Ws = tokio_tungstenite::WebSocketStream<tokio_tungstenite::MaybeTlsStream<tokio::net::TcpStream>>;

async fn connect(url: &str) -> Ws {
    tokio_tungstenite::connect_async(url).await.expect("ws connect").0
}

/// Next JSON text message (skipping ping/pong), with a timeout.
async fn next_json(ws: &mut Ws, timeout: Duration) -> Option<Value> {
    let deadline = Instant::now() + timeout;
    loop {
        let left = deadline.checked_duration_since(Instant::now())?;
        match tokio::time::timeout(left, ws.next()).await {
            Ok(Some(Ok(Message::Text(t)))) => return Some(serde_json::from_str(&t).unwrap()),
            Ok(Some(Ok(Message::Ping(_) | Message::Pong(_)))) => continue,
            _ => return None,
        }
    }
}

/// R14: all clients receive new events
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r14_all_clients_receive_new_events(pool: PgPool) {
    let app = spawn_app(pool.clone(), test_config(&[])).await;
    let mut a = connect(&app.ws_url("/stream")).await;
    let mut b = connect(&app.ws_url("/stream")).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let s = sig(7);
    let inserted = store::ingest_and_broadcast(
        &pool,
        &app.state.events_tx,
        &[
            ev(&s, 0, None, Kind::Transfer, &pk(1), 1),
            ev(&s, 1, None, Kind::Burn, &pk(1), 2),
        ],
    )
    .await
    .unwrap();
    for ws in [&mut a, &mut b] {
        for want in &inserted {
            let m = next_json(ws, Duration::from_secs(2)).await.expect("event message");
            assert_eq!(m["type"], "event");
            let got: Event = serde_json::from_value(m["data"].clone()).unwrap();
            assert_eq!(&got, want);
        }
    }
}

/// R14: stream filters by kind and mint
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r14_stream_filters_by_kind_and_mint(pool: PgPool) {
    let app = spawn_app(pool.clone(), test_config(&[])).await;
    let mut burns = connect(&app.ws_url("/stream?kind=burn")).await;
    let mut m2 = connect(&app.ws_url(&format!("/stream?mint={}", pk(2)))).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let s = sig(8);
    store::ingest_and_broadcast(
        &pool,
        &app.state.events_tx,
        &[
            ev(&s, 0, None, Kind::Transfer, &pk(1), 1),
            ev(&s, 1, None, Kind::Burn, &pk(1), 2),
            ev(&s, 2, None, Kind::Transfer, &pk(2), 3),
        ],
    )
    .await
    .unwrap();
    let m = next_json(&mut burns, Duration::from_secs(2)).await.unwrap();
    assert_eq!(m["data"]["ix_index"], 1);
    assert!(next_json(&mut burns, Duration::from_millis(300)).await.is_none());
    let m = next_json(&mut m2, Duration::from_secs(2)).await.unwrap();
    assert_eq!(m["data"]["ix_index"], 2);
    assert!(next_json(&mut m2, Duration::from_millis(300)).await.is_none());
}

/// R14: slow client gets lagged notice and stays connected
///
/// The client does not read while the server's channel (capacity 2) is flooded from a tight,
/// non-yielding loop, which is how a real slow consumer falls behind.
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r14_slow_client_gets_lagged_notice_and_stays_connected(pool: PgPool) {
    let app = spawn_app(pool.clone(), test_config(&[("BROADCAST_CAPACITY", "2")])).await;
    let mut ws = connect(&app.ws_url("/stream")).await;
    tokio::time::sleep(Duration::from_millis(100)).await;
    let s = sig(9);
    let e = store::ingest(&pool, &[ev(&s, 0, None, Kind::Burn, &pk(1), 1)])
        .await
        .unwrap()
        .remove(0);
    for _ in 0..1000 {
        let _ = app.state.events_tx.send(e.clone());
    }
    let mut saw_lagged = false;
    while let Some(m) = next_json(&mut ws, Duration::from_secs(2)).await {
        if m["type"] == "lagged" {
            assert!(m["skipped"].as_u64().unwrap() >= 1);
            saw_lagged = true;
            break;
        }
    }
    assert!(saw_lagged, "expected a lagged message");
    let _ = app.state.events_tx.send(e.clone());
    let mut still_open = false;
    while let Some(m) = next_json(&mut ws, Duration::from_secs(2)).await {
        if m["type"] == "event" {
            still_open = true;
            break;
        }
    }
    assert!(still_open, "connection must stay open after lag");
}

/// R14: client garbage is ignored
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r14_client_garbage_is_ignored(pool: PgPool) {
    let app = spawn_app(pool.clone(), test_config(&[])).await;
    let mut ws = connect(&app.ws_url("/stream")).await;
    ws.send(Message::Text("{not json".into())).await.unwrap();
    ws.send(Message::Binary(vec![0u8, 159, 146, 150].into())).await.unwrap();
    tokio::time::sleep(Duration::from_millis(100)).await;
    store::ingest_and_broadcast(
        &pool,
        &app.state.events_tx,
        &[ev(&sig(11), 0, None, Kind::Burn, &pk(1), 1)],
    )
    .await
    .unwrap();
    let m = next_json(&mut ws, Duration::from_secs(2))
        .await
        .expect("still receives events");
    assert_eq!(m["type"], "event");
}

/// R14: invalid stream filter is rejected before upgrade
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r14_invalid_stream_filter_is_rejected_before_upgrade(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    for q in ["kind=mint", "mint=nope", "bogus=1"] {
        let (status, body) = ws_handshake(&app.url(&format!("/stream?{q}"))).await;
        assert_eq!(status, 400, "{q}");
        assert_eq!(body.unwrap()["error"]["code"], "invalid_param", "{q}");
    }
}

/// R14: client cap is enforced and released
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r14_client_cap_is_enforced_and_released(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[("MAX_WS_CLIENTS", "1")])).await;
    let mut first = connect(&app.ws_url("/stream")).await;
    let (status, body) = ws_handshake(&app.url("/stream")).await;
    assert_eq!(status, 503);
    assert_eq!(body.unwrap()["error"]["code"], "too_many_clients");
    first.close(None).await.unwrap();
    drop(first);
    let mut ok = false;
    for _ in 0..50 {
        if tokio_tungstenite::connect_async(app.ws_url("/stream")).await.is_ok() {
            ok = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
    assert!(ok, "slot must be released after close");
}

// ---------------------------------------------------------------- R15

/// R15: unknown route is JSON 404
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r15_unknown_route_is_json_404(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    assert_error(http().get(app.url("/nope")).send().await.unwrap(), 404, "not_found").await;
}

/// R15: wrong method is JSON 405
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r15_wrong_method_is_json_405(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    assert_error(
        http().post(app.url("/events")).send().await.unwrap(),
        405,
        "method_not_allowed",
    )
    .await;
}

/// R15: internal errors do not leak details
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r15_internal_errors_do_not_leak_details(pool: PgPool) {
    let app = spawn_app(pool.clone(), test_config(&[])).await;
    sqlx::query("DROP TABLE events").execute(&pool).await.unwrap();
    let body = assert_error(http().get(app.url("/events")).send().await.unwrap(), 500, "internal").await;
    assert_eq!(body["error"]["message"], "internal error");
    assert!(!body.to_string().contains("relation"), "{body}");
}

// ---------------------------------------------------------------- R16

fn client_from(ip: [u8; 4]) -> reqwest::Client {
    reqwest::Client::builder()
        .local_address(IpAddr::V4(Ipv4Addr::from(ip)))
        .build()
        .unwrap()
}

async fn limited_app(pool: PgPool) -> TestApp {
    spawn_app(
        pool,
        test_config(&[("RATE_LIMIT_PER_SECOND", "1"), ("RATE_LIMIT_BURST", "2")]),
    )
    .await
}

/// R16: burst is allowed
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r16_burst_is_allowed(pool: PgPool) {
    let app = limited_app(pool).await;
    let c = client_from([127, 0, 0, 1]);
    for _ in 0..2 {
        assert_eq!(c.get(app.url("/stats")).send().await.unwrap().status(), 200);
    }
}

/// R16: exceeding burst returns 429 with Retry-After
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r16_exceeding_burst_returns_429_with_retry_after(pool: PgPool) {
    let app = limited_app(pool).await;
    let c = client_from([127, 0, 0, 1]);
    for _ in 0..2 {
        c.get(app.url("/stats")).send().await.unwrap();
    }
    let resp = c.get(app.url("/stats")).send().await.unwrap();
    let retry_after = resp
        .headers()
        .get("retry-after")
        .map(|v| v.to_str().unwrap().to_string());
    assert_error(resp, 429, "rate_limited").await;
    let secs: u64 = retry_after
        .expect("Retry-After header")
        .parse()
        .expect("Retry-After seconds");
    assert!(secs >= 1);
}

/// R16: limits are per IP
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r16_limits_are_per_ip(pool: PgPool) {
    let app = limited_app(pool).await;
    let a = client_from([127, 0, 0, 1]);
    for _ in 0..2 {
        a.get(app.url("/stats")).send().await.unwrap();
    }
    assert_eq!(a.get(app.url("/stats")).send().await.unwrap().status(), 429);
    let b = client_from([127, 0, 0, 2]);
    assert_eq!(b.get(app.url("/stats")).send().await.unwrap().status(), 200);
}

/// R16: X-Forwarded-For cannot bypass the limit
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r16_x_forwarded_for_cannot_bypass_the_limit(pool: PgPool) {
    let app = limited_app(pool).await;
    let a = client_from([127, 0, 0, 1]);
    for _ in 0..2 {
        a.get(app.url("/stats")).send().await.unwrap();
    }
    let resp = a
        .get(app.url("/stats"))
        .header("x-forwarded-for", "10.9.9.9")
        .send()
        .await
        .unwrap();
    assert_eq!(resp.status(), 429);
}

/// R16: tokens refill over time
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r16_tokens_refill_over_time(pool: PgPool) {
    let app = limited_app(pool).await;
    let a = client_from([127, 0, 0, 1]);
    for _ in 0..3 {
        a.get(app.url("/stats")).send().await.unwrap();
    }
    tokio::time::sleep(Duration::from_millis(1100)).await;
    assert_eq!(a.get(app.url("/stats")).send().await.unwrap().status(), 200);
}

// ---------------------------------------------------------------- R17

async fn timeout_app() -> String {
    let config = test_config(&[("REQUEST_TIMEOUT_MS", "200")]);
    let r = Router::new()
        .route(
            "/fast",
            get(|| async {
                tokio::time::sleep(Duration::from_millis(50)).await;
                "ok"
            }),
        )
        .route(
            "/slow",
            get(|| async {
                tokio::time::sleep(Duration::from_secs(1)).await;
                "late"
            }),
        );
    let router = app::apply_layers(r, &config);
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(app::serve(listener, router, std::future::pending()));
    format!("http://{addr}")
}

/// R17: fast request passes the timeout layer
#[tokio::test]
async fn r17_fast_request_passes_the_timeout_layer() {
    let base = timeout_app().await;
    let r = http().get(format!("{base}/fast")).send().await.unwrap();
    assert_eq!(r.status(), 200);
    assert_eq!(r.text().await.unwrap(), "ok");
}

/// R17: slow request times out with JSON 503
#[tokio::test]
async fn r17_slow_request_times_out_with_json_503() {
    let base = timeout_app().await;
    let t0 = Instant::now();
    let r = http().get(format!("{base}/slow")).send().await.unwrap();
    let took = t0.elapsed();
    assert_error(r, 503, "timeout").await;
    assert!(took < Duration::from_millis(600), "took {took:?}");
}

// ---------------------------------------------------------------- R18

async fn preflight(app: &TestApp, origin: &str, method: &str) -> reqwest::Response {
    http()
        .request(reqwest::Method::OPTIONS, app.url("/events"))
        .header("origin", origin)
        .header("access-control-request-method", method)
        .send()
        .await
        .unwrap()
}

fn header(r: &reqwest::Response, name: &str) -> Option<String> {
    r.headers().get(name).map(|v| v.to_str().unwrap().to_string())
}

/// R18: allowed origin gets CORS headers
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r18_allowed_origin_gets_cors_headers(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[("CORS_ALLOWED_ORIGINS", "https://ok.test")])).await;
    let r = preflight(&app, "https://ok.test", "GET").await;
    assert_eq!(
        header(&r, "access-control-allow-origin").as_deref(),
        Some("https://ok.test")
    );
    assert!(
        header(&r, "access-control-allow-methods")
            .unwrap_or_default()
            .contains("GET")
    );
    let r = http()
        .get(app.url("/stats"))
        .header("origin", "https://ok.test")
        .send()
        .await
        .unwrap();
    assert_eq!(
        header(&r, "access-control-allow-origin").as_deref(),
        Some("https://ok.test")
    );
}

/// R18: wildcard origin
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r18_wildcard_origin(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let r = http()
        .get(app.url("/stats"))
        .header("origin", "https://any.test")
        .send()
        .await
        .unwrap();
    assert_eq!(header(&r, "access-control-allow-origin").as_deref(), Some("*"));
}

/// R18: disallowed origin gets no CORS headers
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r18_disallowed_origin_gets_no_cors_headers(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[("CORS_ALLOWED_ORIGINS", "https://ok.test")])).await;
    let r = preflight(&app, "https://evil.test", "GET").await;
    assert_eq!(header(&r, "access-control-allow-origin"), None);
    let r = http()
        .get(app.url("/stats"))
        .header("origin", "https://evil.test")
        .send()
        .await
        .unwrap();
    assert_eq!(header(&r, "access-control-allow-origin"), None);
}

/// R18: only GET is allowed cross-origin
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r18_only_get_is_allowed_cross_origin(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[("CORS_ALLOWED_ORIGINS", "https://ok.test")])).await;
    let r = preflight(&app, "https://ok.test", "POST").await;
    let methods = header(&r, "access-control-allow-methods").unwrap_or_default();
    assert!(!methods.contains("POST"), "methods: {methods}");
}

// ---------------------------------------------------------------- R19

/// R19: request id is generated
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r19_request_id_is_generated(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let r = http().get(app.url("/health")).send().await.unwrap();
    assert!(!header(&r, "x-request-id").unwrap_or_default().is_empty());
}

/// R19: request id is propagated
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r19_request_id_is_propagated(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let r = http()
        .get(app.url("/health"))
        .header("x-request-id", "abc-123")
        .send()
        .await
        .unwrap();
    assert_eq!(header(&r, "x-request-id").as_deref(), Some("abc-123"));
}

/// R19: generated request ids are unique
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r19_generated_request_ids_are_unique(pool: PgPool) {
    let app = spawn_app(pool, test_config(&[])).await;
    let a = header(&http().get(app.url("/health")).send().await.unwrap(), "x-request-id");
    let b = header(&http().get(app.url("/health")).send().await.unwrap(), "x-request-id");
    assert!(a.is_some() && b.is_some());
    assert_ne!(a, b);
}

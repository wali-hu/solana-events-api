//! Solana logs listener (R2, R8, R9, R24): WS subscription, fetch workers, parser, ingest.
//!
//! ```text
//! ws reader --try_send--> bounded queue --> dispatcher --(semaphore: N)--> fetch worker
//!                                                         getTransaction -> parse -> ingest -> broadcast
//! ```

pub mod backoff;
pub mod fetch;
pub mod parser;
pub mod rpc_ws;

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use futures_util::{SinkExt, StreamExt};
use serde_json::Value;
use sqlx::PgPool;
use tokio::sync::{Semaphore, broadcast, mpsc};
use tokio::task::{JoinHandle, JoinSet};
use tokio_tungstenite::tungstenite::Message;
use tokio_util::sync::CancellationToken;
use tracing::{debug, info, warn};

use self::backoff::backoff_delay;
use self::fetch::{RetryDecision, SignatureQueue, fetch_transaction, retry_decision};
use self::parser::{ParseError, parse_transaction};
use crate::config::{Config, redact_url};
use crate::model::Event;
use crate::stats::{ListenerState, ListenerStats};
use crate::store;

/// Listener-level errors.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ListenerError {
    #[error("subscription rejected: {0}")]
    SubscribeRejected(String),
    #[error("malformed notification")]
    MalformedNotification,
    #[error("websocket error: {0}")]
    Ws(String),
}

/// A connection with no message for this long is considered dead and is replaced.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);
const CONNECT_TIMEOUT: Duration = Duration::from_secs(15);
/// Keepalive so quiet subscriptions are not mistaken for dead ones (and idle proxies keep the socket).
const PING_INTERVAL: Duration = Duration::from_secs(20);

/// Install the process-wide rustls crypto provider (idempotent). Two providers are compiled in
/// through dependencies, so rustls cannot pick one by itself.
pub fn install_crypto_provider() {
    let _ = rustls::crypto::aws_lc_rs::default_provider().install_default();
}

/// Spawn the listener task. It runs until `cancel` fires and never exits on network errors (R8).
pub fn spawn(
    config: Arc<Config>,
    pool: PgPool,
    events_tx: broadcast::Sender<Event>,
    stats: Arc<ListenerStats>,
    cancel: CancellationToken,
) -> JoinHandle<()> {
    install_crypto_provider();
    tokio::spawn(async move {
        stats.set_state(ListenerState::Connecting);
        let (queue, rx) = SignatureQueue::new(config.listener_queue_capacity, stats.clone());
        let dispatcher = tokio::spawn(dispatch(
            config.clone(),
            pool,
            events_tx,
            stats.clone(),
            rx,
            cancel.clone(),
        ));
        subscribe_loop(&config, &queue, &stats, &cancel).await;
        drop(queue);
        let _ = dispatcher.await;
        info!("listener stopped");
    })
}

/// Connect, subscribe and read forever; reconnect with capped, jittered backoff (R8).
async fn subscribe_loop(config: &Config, queue: &SignatureQueue, stats: &ListenerStats, cancel: &CancellationToken) {
    let mut attempt: u32 = 0;
    let url = redact_url(&config.rpc_ws_url);
    while !cancel.is_cancelled() {
        let result = tokio::select! {
            _ = cancel.cancelled() => break,
            r = run_connection(config, queue, stats, &mut attempt) => r,
        };
        stats.set_state(ListenerState::Connecting);
        if let Err(e) = result {
            warn!(url = %url, error = %e, attempt, "listener connection failed");
        }
        stats.reconnects.fetch_add(1, Ordering::Relaxed);
        let delay = backoff_delay(config.backoff_initial_ms, config.backoff_max_ms, attempt);
        attempt = attempt.saturating_add(1);
        tokio::select! {
            _ = cancel.cancelled() => break,
            _ = tokio::time::sleep(delay) => {}
        }
    }
}

/// One WebSocket session. Returns when the connection ends (always an error: it should not end).
async fn run_connection(
    config: &Config,
    queue: &SignatureQueue,
    stats: &ListenerStats,
    attempt: &mut u32,
) -> Result<(), ListenerError> {
    let (mut ws, _) = tokio::time::timeout(
        CONNECT_TIMEOUT,
        tokio_tungstenite::connect_async(config.rpc_ws_url.as_str()),
    )
    .await
    .map_err(|_| ListenerError::Ws("connect timed out".into()))?
    .map_err(|e| ListenerError::Ws(e.to_string()))?;

    let request = rpc_ws::subscribe_request(&config.listener_mentions, config.listener_commitment);
    ws.send(Message::Text(request.to_string().into()))
        .await
        .map_err(|e| ListenerError::Ws(e.to_string()))?;

    let mut ping = tokio::time::interval(PING_INTERVAL);
    ping.tick().await;
    let mut last_seen = tokio::time::Instant::now();
    loop {
        let msg = tokio::select! {
            m = ws.next() => m,
            _ = ping.tick() => {
                if last_seen.elapsed() > IDLE_TIMEOUT {
                    return Err(ListenerError::Ws("idle timeout".into()));
                }
                ws.send(Message::Ping(Vec::new().into())).await.map_err(|e| ListenerError::Ws(e.to_string()))?;
                continue;
            }
        };
        last_seen = tokio::time::Instant::now();
        let msg = match msg {
            None => return Err(ListenerError::Ws("connection closed".into())),
            Some(Err(e)) => return Err(ListenerError::Ws(e.to_string())),
            Some(Ok(m)) => m,
        };
        let text = match msg {
            Message::Text(t) => t,
            Message::Close(frame) => return Err(ListenerError::Ws(format!("closed by server: {frame:?}"))),
            _ => continue, // ping/pong are answered by tungstenite
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            debug!("ignoring non-JSON message");
            continue;
        };
        if value.get("id").and_then(Value::as_u64) == Some(1) {
            let sub = rpc_ws::parse_subscribe_reply(&value)?;
            stats.set_state(ListenerState::Connected);
            *attempt = 0;
            info!(subscription = sub, mentions = %config.listener_mentions, "listener subscribed");
            continue;
        }
        if value.get("method").and_then(Value::as_str) != Some("logsNotification") {
            continue;
        }
        match rpc_ws::should_fetch(&value) {
            Ok(Some(signature)) => {
                queue.enqueue(signature);
            }
            Ok(None) => {}
            Err(e) => debug!(error = %e, "ignoring notification"),
        }
    }
}

/// Pull signatures off the queue and run at most `listener_concurrency` fetch workers.
async fn dispatch(
    config: Arc<Config>,
    pool: PgPool,
    events_tx: broadcast::Sender<Event>,
    stats: Arc<ListenerStats>,
    mut rx: mpsc::Receiver<String>,
    cancel: CancellationToken,
) {
    let client = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(10))
        .build()
        .expect("http client");
    let permits = Arc::new(Semaphore::new(config.listener_concurrency));
    let mut workers = JoinSet::new();
    loop {
        let signature = tokio::select! {
            _ = cancel.cancelled() => break,
            s = rx.recv() => match s { Some(s) => s, None => break },
        };
        let permit = tokio::select! {
            _ = cancel.cancelled() => break,
            p = permits.clone().acquire_owned() => p.expect("semaphore never closed"),
        };
        let (config, pool, events_tx, stats, client) = (
            config.clone(),
            pool.clone(),
            events_tx.clone(),
            stats.clone(),
            client.clone(),
        );
        workers.spawn(async move {
            process_signature(&config, &pool, &events_tx, &stats, &client, &signature).await;
            drop(permit);
        });
        while workers.try_join_next().is_some() {}
    }
    workers.abort_all();
    while workers.join_next().await.is_some() {}
}

/// Fetch, parse and ingest one transaction, with bounded retries (R9).
async fn process_signature(
    config: &Config,
    pool: &PgPool,
    events_tx: &broadcast::Sender<Event>,
    stats: &ListenerStats,
    client: &reqwest::Client,
    signature: &str,
) {
    let mut attempt = 0u32;
    loop {
        let err = match fetch_transaction(client, &config.rpc_http_url, signature, config.listener_commitment).await {
            Ok(result) => match parse_transaction(signature, &result) {
                Ok(outcome) => {
                    if outcome.unresolved_mint > 0 {
                        stats
                            .unresolved_mint
                            .fetch_add(outcome.unresolved_mint, Ordering::Relaxed);
                    }
                    if outcome.events.is_empty() {
                        return;
                    }
                    match store::ingest_and_broadcast(pool, events_tx, &outcome.events).await {
                        Ok(inserted) => {
                            if !inserted.is_empty() {
                                stats.mark_event(chrono::Utc::now());
                                debug!(%signature, events = inserted.len(), "ingested");
                            }
                            return;
                        }
                        Err(e) if crate::error::is_db_unavailable(&e) => fetch::FetchError::Db(e.to_string()),
                        Err(e) => {
                            stats.fetch_failed.fetch_add(1, Ordering::Relaxed);
                            warn!(%signature, error = %e, "ingest failed");
                            return;
                        }
                    }
                }
                Err(ParseError::TxNotFound) => fetch::FetchError::TxNotFound,
                Err(e) => fetch::FetchError::Parse(e),
            },
            Err(e) => e,
        };
        match retry_decision(attempt, &err) {
            RetryDecision::Retry => {
                tokio::time::sleep(backoff_delay(config.backoff_initial_ms, config.backoff_max_ms, attempt)).await;
                attempt += 1;
            }
            RetryDecision::GiveUp => {
                stats.fetch_failed.fetch_add(1, Ordering::Relaxed);
                warn!(%signature, error = %err, attempts = attempt + 1, "giving up on transaction");
                return;
            }
        }
    }
}

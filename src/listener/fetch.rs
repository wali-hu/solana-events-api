//! `getTransaction` request, bounded queue and retry policy (R9, R26).

use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

use serde_json::{Value, json};
use tokio::sync::mpsc;

use super::parser::ParseError;
use crate::config::Commitment;
use crate::stats::ListenerStats;

/// Total attempts per signature, including the first.
pub const MAX_FETCH_ATTEMPTS: u32 = 5;

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum FetchError {
    #[error("transaction not found yet")]
    TxNotFound,
    #[error("http status {0}")]
    Http(u16),
    #[error("transport: {0}")]
    Transport(String),
    #[error("rpc error: {0}")]
    Rpc(String),
    /// JSON-RPC error that a node or provider returns while lagging or rate limiting.
    #[error("transient rpc error: {0}")]
    RpcRetryable(String),
    /// The database was unreachable while ingesting (the fetched transaction is retried).
    #[error("database unavailable: {0}")]
    Db(String),
    #[error("parse: {0}")]
    Parse(ParseError),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RetryDecision {
    Retry,
    GiveUp,
}

/// The `getTransaction` JSON-RPC request for `signature` (R26: v1 transactions supported).
pub fn get_transaction_request(signature: &str, commitment: Commitment) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "getTransaction",
        "params": [signature, {
            "encoding": "jsonParsed",
            "maxSupportedTransactionVersion": 1,
            "commitment": commitment.as_str()
        }]
    })
}

/// Decide whether attempt number `attempt` (0-based) that failed with `err` is retried.
/// Not-yet-visible transactions, rate limiting, server errors and transport errors are
/// transient; everything else is permanent.
pub fn retry_decision(attempt: u32, err: &FetchError) -> RetryDecision {
    let transient = match err {
        FetchError::TxNotFound | FetchError::Transport(_) | FetchError::RpcRetryable(_) | FetchError::Db(_) => true,
        FetchError::Http(code) => *code == 429 || (500..=599).contains(code),
        FetchError::Rpc(_) | FetchError::Parse(_) => false,
    };
    if transient && attempt + 1 < MAX_FETCH_ATTEMPTS {
        RetryDecision::Retry
    } else {
        RetryDecision::GiveUp
    }
}

/// One `getTransaction` call. Errors never contain the RPC URL (R23).
pub async fn fetch_transaction(
    client: &reqwest::Client,
    url: &str,
    signature: &str,
    commitment: Commitment,
) -> Result<Value, FetchError> {
    let resp = client
        .post(url)
        .json(&get_transaction_request(signature, commitment))
        .timeout(Duration::from_secs(20))
        .send()
        .await
        .map_err(|e| FetchError::Transport(e.without_url().to_string()))?;
    let status = resp.status();
    if !status.is_success() {
        return Err(FetchError::Http(status.as_u16()));
    }
    let body: Value = resp
        .json()
        .await
        .map_err(|e| FetchError::Transport(e.without_url().to_string()))?;
    if let Some(err) = body.get("error") {
        return Err(rpc_error(err));
    }
    match body.get("result") {
        None | Some(Value::Null) => Err(FetchError::TxNotFound),
        Some(result) => Ok(result.clone()),
    }
}

/// JSON-RPC error codes that mean "try again shortly": block/status not available yet (-32004,
/// -32014), node unhealthy/behind (-32005), min context slot not reached (-32016), and the 429
/// code some providers use inside a 200 response (-32429, 429).
pub fn rpc_error(err: &Value) -> FetchError {
    const TRANSIENT: [i64; 6] = [-32004, -32005, -32014, -32016, -32429, 429];
    match err.get("code").and_then(Value::as_i64) {
        Some(code) if TRANSIENT.contains(&code) => FetchError::RpcRetryable(err.to_string()),
        _ => FetchError::Rpc(err.to_string()),
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum EnqueueResult {
    Queued,
    Dropped,
}

/// Non-blocking producer side of the signature queue.
#[derive(Clone)]
pub struct SignatureQueue {
    tx: mpsc::Sender<String>,
    stats: Arc<ListenerStats>,
}

impl SignatureQueue {
    pub fn new(capacity: usize, stats: Arc<ListenerStats>) -> (Self, mpsc::Receiver<String>) {
        let (tx, rx) = mpsc::channel(capacity.max(1));
        (SignatureQueue { tx, stats }, rx)
    }

    /// Enqueue without waiting; when full, drop and count (`stats.dropped`).
    pub fn enqueue(&self, signature: String) -> EnqueueResult {
        match self.tx.try_send(signature) {
            Ok(()) => EnqueueResult::Queued,
            Err(_) => {
                self.stats.dropped.fetch_add(1, Ordering::Relaxed);
                EnqueueResult::Dropped
            }
        }
    }
}

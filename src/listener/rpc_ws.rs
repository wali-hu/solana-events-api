//! JSON-RPC PubSub messages for `logsSubscribe` (R2, R24).

use serde_json::{Value, json};

use super::ListenerError;
use super::parser::TOKEN_PROGRAM_ID;
use crate::config::Commitment;

/// The `logsSubscribe` request for `mentions` at `commitment`.
pub fn subscribe_request(mentions: &str, commitment: Commitment) -> Value {
    json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "logsSubscribe",
        "params": [{ "mentions": [mentions] }, { "commitment": commitment.as_str() }]
    })
}

/// Parse the subscribe reply into the subscription id.
pub fn parse_subscribe_reply(reply: &Value) -> Result<u64, ListenerError> {
    if let Some(err) = reply.get("error") {
        return Err(ListenerError::SubscribeRejected(err.to_string()));
    }
    reply
        .get("result")
        .and_then(Value::as_u64)
        .ok_or_else(|| ListenerError::SubscribeRejected(format!("unexpected reply: {reply}")))
}

/// Given a `logsNotification` message, return `Some(signature)` if the transaction should be
/// fetched, `None` otherwise (R24): it must have succeeded and the SPL Token program must have
/// actually executed (`Program Tokenkeg… invoke [n]`). The Token program on devnet no longer logs
/// instruction names, so the parser (R4) decides what is a transfer or burn.
pub fn should_fetch(notification: &Value) -> Result<Option<String>, ListenerError> {
    let value = notification
        .pointer("/params/result/value")
        .ok_or(ListenerError::MalformedNotification)?;
    let signature = value
        .get("signature")
        .and_then(Value::as_str)
        .ok_or(ListenerError::MalformedNotification)?;
    let logs = value
        .get("logs")
        .and_then(Value::as_array)
        .ok_or(ListenerError::MalformedNotification)?;
    if !value.get("err").is_none_or(Value::is_null) {
        return Ok(None);
    }
    let token_ran = logs.iter().filter_map(Value::as_str).any(is_token_invoke);
    Ok(token_ran.then(|| signature.to_string()))
}

/// Exact match for `Program <TOKEN_PROGRAM_ID> invoke [<digits>]`.
fn is_token_invoke(line: &str) -> bool {
    line.strip_prefix("Program ")
        .and_then(|r| r.strip_prefix(TOKEN_PROGRAM_ID))
        .and_then(|r| r.strip_prefix(" invoke ["))
        .and_then(|r| r.strip_suffix(']'))
        .is_some_and(|depth| !depth.is_empty() && depth.bytes().all(|b| b.is_ascii_digit()))
}

//! Configuration from environment variables (SPEC §2, R1, R23).

use std::collections::HashMap;
use std::fmt;
use std::net::SocketAddr;
use std::str::FromStr;

use crate::model::is_valid_pubkey;

/// Commitment level used for `logsSubscribe` and `getTransaction`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Commitment {
    Confirmed,
    Finalized,
}

impl Commitment {
    pub fn as_str(&self) -> &'static str {
        match self {
            Commitment::Confirmed => "confirmed",
            Commitment::Finalized => "finalized",
        }
    }
}

/// Allowed CORS origins.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum CorsOrigins {
    Any,
    List(Vec<String>),
}

/// Service configuration. `Debug` is implemented by hand so secrets are redacted (R23).
#[derive(Clone)]
pub struct Config {
    pub database_url: String,
    pub bind_addr: SocketAddr,
    pub rpc_http_url: String,
    pub rpc_ws_url: String,
    pub listener_enabled: bool,
    pub listener_mentions: String,
    pub listener_commitment: Commitment,
    pub listener_concurrency: usize,
    pub listener_queue_capacity: usize,
    pub backoff_initial_ms: u64,
    pub backoff_max_ms: u64,
    pub broadcast_capacity: usize,
    pub db_max_connections: u32,
    pub request_timeout_ms: u64,
    pub rate_limit_per_second: u64,
    pub rate_limit_burst: u32,
    pub cors_allowed_origins: CorsOrigins,
    pub max_ws_clients: usize,
    pub shutdown_grace_secs: u64,
    pub rust_log: String,
}

/// A configuration error names the offending variable.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ConfigError {
    #[error("missing required environment variable {0}")]
    Missing(&'static str),
    #[error("invalid value for environment variable {0}")]
    Invalid(&'static str),
}

struct Vars<'a>(&'a HashMap<String, String>);

impl Vars<'_> {
    /// A variable that is unset or set to the empty string counts as unset.
    fn get(&self, key: &str) -> Option<&str> {
        self.0.get(key).map(|v| v.trim()).filter(|v| !v.is_empty())
    }

    fn string(&self, key: &'static str, default: &str) -> String {
        self.get(key).unwrap_or(default).to_string()
    }

    fn range<T>(&self, key: &'static str, default: T, min: T, max: T) -> Result<T, ConfigError>
    where
        T: FromStr + PartialOrd + Copy,
    {
        let value = match self.get(key) {
            None => default,
            Some(raw) => raw.parse::<T>().map_err(|_| ConfigError::Invalid(key))?,
        };
        if value < min || value > max {
            return Err(ConfigError::Invalid(key));
        }
        Ok(value)
    }

    fn url(&self, key: &'static str, default: &str, schemes: &[&str]) -> Result<String, ConfigError> {
        let value = self.string(key, default);
        let ok = schemes.iter().any(|s| {
            value
                .strip_prefix(s)
                .and_then(|rest| rest.strip_prefix("://"))
                .is_some_and(|rest| !rest.is_empty() && !rest.starts_with('/'))
        });
        if ok { Ok(value) } else { Err(ConfigError::Invalid(key)) }
    }
}

impl Config {
    /// Build a config from a key/value map (pure; used by tests and by `from_env`).
    pub fn from_map(vars: &HashMap<String, String>) -> Result<Self, ConfigError> {
        let v = Vars(vars);

        let database_url = v
            .get("DATABASE_URL")
            .ok_or(ConfigError::Missing("DATABASE_URL"))?
            .to_string();

        let bind_addr = v
            .string("BIND_ADDR", "0.0.0.0:8080")
            .parse::<SocketAddr>()
            .map_err(|_| ConfigError::Invalid("BIND_ADDR"))?;

        let rpc_http_url = v.url(
            "SOLANA_RPC_HTTP_URL",
            "https://api.devnet.solana.com",
            &["http", "https"],
        )?;
        let rpc_ws_url = v.url("SOLANA_RPC_WS_URL", "wss://api.devnet.solana.com", &["ws", "wss"])?;

        let listener_enabled = match v.get("LISTENER_ENABLED").unwrap_or("true") {
            "true" => true,
            "false" => false,
            _ => return Err(ConfigError::Invalid("LISTENER_ENABLED")),
        };

        let listener_mentions = v.string("LISTENER_MENTIONS", crate::listener::parser::TOKEN_PROGRAM_ID);
        if !is_valid_pubkey(&listener_mentions) {
            return Err(ConfigError::Invalid("LISTENER_MENTIONS"));
        }

        let listener_commitment = match v.get("LISTENER_COMMITMENT").unwrap_or("confirmed") {
            "confirmed" => Commitment::Confirmed,
            "finalized" => Commitment::Finalized,
            _ => return Err(ConfigError::Invalid("LISTENER_COMMITMENT")),
        };

        let listener_concurrency = v.range("LISTENER_CONCURRENCY", 4usize, 1, 64)?;
        let listener_queue_capacity = v.range("LISTENER_QUEUE_CAPACITY", 1024usize, 1, 100_000)?;
        let backoff_initial_ms = v.range("BACKOFF_INITIAL_MS", 500u64, 1, 60_000)?;
        let backoff_max_ms = v.range("BACKOFF_MAX_MS", 30_000u64, 1, 600_000)?;
        if backoff_max_ms < backoff_initial_ms {
            return Err(ConfigError::Invalid("BACKOFF_MAX_MS"));
        }
        let broadcast_capacity = v.range("BROADCAST_CAPACITY", 1024usize, 1, 65_536)?;
        let db_max_connections = v.range("DB_MAX_CONNECTIONS", 10u32, 1, 200)?;
        let request_timeout_ms = v.range("REQUEST_TIMEOUT_MS", 10_000u64, 1, 300_000)?;
        let rate_limit_per_second = v.range("RATE_LIMIT_PER_SECOND", 10u64, 1, 10_000)?;
        let rate_limit_burst = v.range("RATE_LIMIT_BURST", 20u32, 1, 10_000)?;

        let cors_allowed_origins = match v.get("CORS_ALLOWED_ORIGINS").unwrap_or("*") {
            "*" => CorsOrigins::Any,
            list => {
                let origins: Vec<String> = list.split(',').map(|o| o.trim().to_string()).collect();
                let valid = origins.iter().all(|o| {
                    (o.starts_with("http://") || o.starts_with("https://"))
                        && o.split_once("://").is_some_and(|(_, h)| !h.is_empty())
                        && axum::http::HeaderValue::from_str(o).is_ok()
                });
                if !valid {
                    return Err(ConfigError::Invalid("CORS_ALLOWED_ORIGINS"));
                }
                CorsOrigins::List(origins)
            }
        };

        let max_ws_clients = v.range("MAX_WS_CLIENTS", 1000usize, 1, 100_000)?;
        let shutdown_grace_secs = v.range("SHUTDOWN_GRACE_SECS", 10u64, 1, 300)?;
        let rust_log = v.string("RUST_LOG", "info,solana_events_api=debug");

        Ok(Config {
            database_url,
            bind_addr,
            rpc_http_url,
            rpc_ws_url,
            listener_enabled,
            listener_mentions,
            listener_commitment,
            listener_concurrency,
            listener_queue_capacity,
            backoff_initial_ms,
            backoff_max_ms,
            broadcast_capacity,
            db_max_connections,
            request_timeout_ms,
            rate_limit_per_second,
            rate_limit_burst,
            cors_allowed_origins,
            max_ws_clients,
            shutdown_grace_secs,
            rust_log,
        })
    }

    /// Build a config from the process environment.
    pub fn from_env() -> Result<Self, ConfigError> {
        Self::from_map(&std::env::vars().collect())
    }
}

impl fmt::Debug for Config {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("Config")
            .field("database_url", &redact_url(&self.database_url))
            .field("bind_addr", &self.bind_addr)
            .field("rpc_http_url", &redact_url(&self.rpc_http_url))
            .field("rpc_ws_url", &redact_url(&self.rpc_ws_url))
            .field("listener_enabled", &self.listener_enabled)
            .field("listener_mentions", &self.listener_mentions)
            .field("listener_commitment", &self.listener_commitment)
            .field("listener_concurrency", &self.listener_concurrency)
            .field("listener_queue_capacity", &self.listener_queue_capacity)
            .field("backoff_initial_ms", &self.backoff_initial_ms)
            .field("backoff_max_ms", &self.backoff_max_ms)
            .field("broadcast_capacity", &self.broadcast_capacity)
            .field("db_max_connections", &self.db_max_connections)
            .field("request_timeout_ms", &self.request_timeout_ms)
            .field("rate_limit_per_second", &self.rate_limit_per_second)
            .field("rate_limit_burst", &self.rate_limit_burst)
            .field("cors_allowed_origins", &self.cors_allowed_origins)
            .field("max_ws_clients", &self.max_ws_clients)
            .field("shutdown_grace_secs", &self.shutdown_grace_secs)
            .field("rust_log", &self.rust_log)
            .finish()
    }
}

/// Redact the password and every query-string value of a URL (R23).
///
/// `https://h/?api-key=abc` -> `https://h/?api-key=***`, `postgres://u:pw@h/db` -> `postgres://u:***@h/db`.
/// Input without a `scheme://` prefix is fully redacted, since its structure is unknown.
pub fn redact_url(url: &str) -> String {
    let Some((scheme, rest)) = url.split_once("://") else {
        return "***".to_string();
    };
    let (before_query, query) = match rest.split_once('?') {
        Some((b, q)) => (b, Some(q)),
        None => (rest, None),
    };
    let authority_end = before_query.find('/').unwrap_or(before_query.len());
    let (authority, path) = before_query.split_at(authority_end);
    let authority = match authority.rsplit_once('@') {
        Some((userinfo, host)) => match userinfo.split_once(':') {
            Some((user, _password)) => format!("{user}:***@{host}"),
            None => format!("{userinfo}@{host}"),
        },
        None => authority.to_string(),
    };
    let mut out = format!("{scheme}://{authority}{path}");
    if let Some(q) = query {
        let redacted: Vec<String> = q
            .split('&')
            .map(|pair| match pair.split_once('=') {
                Some((k, _)) => format!("{k}=***"),
                None => "***".to_string(),
            })
            .collect();
        out.push('?');
        out.push_str(&redacted.join("&"));
    }
    out
}

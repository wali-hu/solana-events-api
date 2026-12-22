//! R1 (config) and R23 (secret redaction) — unit level.

mod common;

use common::vars;
use solana_events_api::config::{Commitment, Config, ConfigError, CorsOrigins, redact_url};

/// R1: defaults when only DATABASE_URL is set
#[test]
fn r1_defaults_when_only_database_url_is_set() {
    let c = Config::from_map(&vars(&[])).unwrap();
    assert_eq!(c.database_url, "postgres://u:p@localhost:5432/db");
    assert_eq!(c.bind_addr, "0.0.0.0:8080".parse().unwrap());
    assert_eq!(c.rpc_http_url, "https://api.devnet.solana.com");
    assert_eq!(c.rpc_ws_url, "wss://api.devnet.solana.com");
    assert!(c.listener_enabled);
    assert_eq!(c.listener_mentions, "TokenkegQfeZyiNwAJbNbGKPFXCWuBvf9Ss623VQ5DA");
    assert_eq!(c.listener_commitment, Commitment::Confirmed);
    assert_eq!(c.listener_concurrency, 4);
    assert_eq!(c.listener_queue_capacity, 1024);
    assert_eq!(c.backoff_initial_ms, 500);
    assert_eq!(c.backoff_max_ms, 30000);
    assert_eq!(c.broadcast_capacity, 1024);
    assert_eq!(c.db_max_connections, 10);
    assert_eq!(c.request_timeout_ms, 10000);
    assert_eq!(c.rate_limit_per_second, 10);
    assert_eq!(c.rate_limit_burst, 20);
    assert_eq!(c.cors_allowed_origins, CorsOrigins::Any);
    assert_eq!(c.max_ws_clients, 1000);
    assert_eq!(c.shutdown_grace_secs, 10);
    assert_eq!(c.rust_log, "info,solana_events_api=debug");
}

/// R1: all overrides are applied
#[test]
fn r1_all_overrides_are_applied() {
    let c = Config::from_map(&vars(&[
        ("BIND_ADDR", "127.0.0.1:9999"),
        ("SOLANA_RPC_HTTP_URL", "https://devnet.helius-rpc.com/?api-key=k"),
        ("SOLANA_RPC_WS_URL", "wss://devnet.helius-rpc.com/?api-key=k"),
        ("LISTENER_ENABLED", "false"),
        ("LISTENER_MENTIONS", "So11111111111111111111111111111111111111112"),
        ("LISTENER_COMMITMENT", "finalized"),
        ("LISTENER_CONCURRENCY", "64"),
        ("LISTENER_QUEUE_CAPACITY", "7"),
        ("BACKOFF_INITIAL_MS", "100"),
        ("BACKOFF_MAX_MS", "200"),
        ("BROADCAST_CAPACITY", "16"),
        ("DB_MAX_CONNECTIONS", "3"),
        ("REQUEST_TIMEOUT_MS", "1234"),
        ("RATE_LIMIT_PER_SECOND", "5"),
        ("RATE_LIMIT_BURST", "6"),
        ("CORS_ALLOWED_ORIGINS", "http://a.test,https://b.test"),
        ("MAX_WS_CLIENTS", "2"),
        ("SHUTDOWN_GRACE_SECS", "3"),
        ("RUST_LOG", "warn"),
    ]))
    .unwrap();
    assert_eq!(c.bind_addr, "127.0.0.1:9999".parse().unwrap());
    assert_eq!(c.rpc_http_url, "https://devnet.helius-rpc.com/?api-key=k");
    assert_eq!(c.rpc_ws_url, "wss://devnet.helius-rpc.com/?api-key=k");
    assert!(!c.listener_enabled);
    assert_eq!(c.listener_mentions, "So11111111111111111111111111111111111111112");
    assert_eq!(c.listener_commitment, Commitment::Finalized);
    assert_eq!(c.listener_concurrency, 64);
    assert_eq!(c.listener_queue_capacity, 7);
    assert_eq!(c.backoff_initial_ms, 100);
    assert_eq!(c.backoff_max_ms, 200);
    assert_eq!(c.broadcast_capacity, 16);
    assert_eq!(c.db_max_connections, 3);
    assert_eq!(c.request_timeout_ms, 1234);
    assert_eq!(c.rate_limit_per_second, 5);
    assert_eq!(c.rate_limit_burst, 6);
    assert_eq!(
        c.cors_allowed_origins,
        CorsOrigins::List(vec!["http://a.test".into(), "https://b.test".into()])
    );
    assert_eq!(c.max_ws_clients, 2);
    assert_eq!(c.shutdown_grace_secs, 3);
    assert_eq!(c.rust_log, "warn");
}

/// R1: missing DATABASE_URL is rejected
#[test]
fn r1_missing_database_url_is_rejected() {
    let mut m = vars(&[]);
    m.remove("DATABASE_URL");
    assert_eq!(Config::from_map(&m).unwrap_err(), ConfigError::Missing("DATABASE_URL"));
    m.insert("DATABASE_URL".into(), "".into());
    assert_eq!(Config::from_map(&m).unwrap_err(), ConfigError::Missing("DATABASE_URL"));
}

/// R1: processed commitment is rejected
#[test]
fn r1_processed_commitment_is_rejected() {
    let e = Config::from_map(&vars(&[("LISTENER_COMMITMENT", "processed")])).unwrap_err();
    assert_eq!(e, ConfigError::Invalid("LISTENER_COMMITMENT"));
}

/// R1: out-of-range numeric values are rejected
#[test]
fn r1_out_of_range_numeric_values_are_rejected() {
    let cases: &[(&'static str, &str)] = &[
        ("LISTENER_CONCURRENCY", "0"),
        ("LISTENER_CONCURRENCY", "65"),
        ("LISTENER_CONCURRENCY", "four"),
        ("LISTENER_QUEUE_CAPACITY", "0"),
        ("LISTENER_QUEUE_CAPACITY", "100001"),
        ("BACKOFF_INITIAL_MS", "0"),
        ("BROADCAST_CAPACITY", "65537"),
        ("DB_MAX_CONNECTIONS", "201"),
        ("REQUEST_TIMEOUT_MS", "0"),
        ("RATE_LIMIT_PER_SECOND", "0"),
        ("RATE_LIMIT_BURST", "10001"),
        ("MAX_WS_CLIENTS", "0"),
        ("SHUTDOWN_GRACE_SECS", "301"),
        ("LISTENER_ENABLED", "yes"),
    ];
    for (k, v) in cases {
        let e = Config::from_map(&vars(&[(k, v)])).unwrap_err();
        assert_eq!(e, ConfigError::Invalid(k), "{k}={v}");
    }
}

/// R1: backoff max below initial is rejected
#[test]
fn r1_backoff_max_below_initial_is_rejected() {
    let e = Config::from_map(&vars(&[("BACKOFF_INITIAL_MS", "1000"), ("BACKOFF_MAX_MS", "999")])).unwrap_err();
    assert_eq!(e, ConfigError::Invalid("BACKOFF_MAX_MS"));
}

/// R1: malformed addr, pubkey and url scheme are rejected
#[test]
fn r1_malformed_addr_pubkey_and_url_scheme_are_rejected() {
    let cases: &[(&'static str, &str)] = &[
        ("BIND_ADDR", "not-an-addr"),
        ("LISTENER_MENTIONS", "xyz"),
        ("LISTENER_MENTIONS", "0OIl0OIl0OIl0OIl0OIl0OIl0OIl0OIl"),
        ("SOLANA_RPC_WS_URL", "https://x"),
        ("SOLANA_RPC_HTTP_URL", "wss://x"),
        ("CORS_ALLOWED_ORIGINS", "ftp://x.test"),
    ];
    for (k, v) in cases {
        let e = Config::from_map(&vars(&[(k, v)])).unwrap_err();
        assert_eq!(e, ConfigError::Invalid(k), "{k}={v}");
    }
}

/// R23: redact_url hides api keys and passwords
#[test]
fn r23_redact_url_hides_api_keys_and_passwords() {
    assert_eq!(
        redact_url("https://devnet.helius-rpc.com/?api-key=abc123"),
        "https://devnet.helius-rpc.com/?api-key=***"
    );
    assert_eq!(
        redact_url("wss://devnet.helius-rpc.com/?api-key=abc123&x=1"),
        "wss://devnet.helius-rpc.com/?api-key=***&x=***"
    );
    assert_eq!(
        redact_url("postgres://u:pw@db:5432/events"),
        "postgres://u:***@db:5432/events"
    );
    assert_eq!(
        redact_url("https://api.devnet.solana.com"),
        "https://api.devnet.solana.com"
    );
}

/// R23: Config debug output hides secrets
#[test]
fn r23_config_debug_output_hides_secrets() {
    let mut m = vars(&[
        (
            "SOLANA_RPC_HTTP_URL",
            "https://devnet.helius-rpc.com/?api-key=http-secret-1",
        ),
        ("SOLANA_RPC_WS_URL", "wss://devnet.helius-rpc.com/?api-key=ws-secret-2"),
    ]);
    m.insert("DATABASE_URL".into(), "postgres://u:db-secret-3@db:5432/events".into());
    let dbg = format!("{:?}", Config::from_map(&m).unwrap());
    for secret in ["http-secret-1", "ws-secret-2", "db-secret-3"] {
        assert!(!dbg.contains(secret), "{secret} leaked in {dbg}");
    }
    assert!(dbg.contains("devnet.helius-rpc.com"), "host should stay visible: {dbg}");
}

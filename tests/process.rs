//! Process-level tests: the real binary, real Postgres, real signals.
//! R1 (exit code), R20 (graceful shutdown), R21 (migrations at startup), R23 (no secrets in logs).

mod common;

use std::io::Read;
use std::net::TcpStream as StdTcpStream;
use std::process::{Child, Command, ExitStatus, Stdio};
use std::time::{Duration, Instant};

use common::{admin_database_url, fresh_database_url, replace_db_name};
use futures_util::StreamExt;
use sqlx::PgPool;
use tokio_tungstenite::tungstenite::Message;

const BIN: &str = env!("CARGO_BIN_EXE_solana-events-api");

fn free_port() -> u16 {
    std::net::TcpListener::bind("127.0.0.1:0")
        .unwrap()
        .local_addr()
        .unwrap()
        .port()
}

fn command(env: &[(&str, &str)]) -> Command {
    let mut c = Command::new(BIN);
    c.env_clear();
    if let Ok(p) = std::env::var("PATH") {
        c.env("PATH", p);
    }
    for (k, v) in env {
        c.env(k, v);
    }
    c.stdout(Stdio::piped()).stderr(Stdio::piped());
    c
}

struct Running {
    child: Child,
    port: u16,
}

impl Running {
    fn start(db_url: &str, extra: &[(&str, &str)]) -> Self {
        let port = free_port();
        let bind = format!("127.0.0.1:{port}");
        let mut env: Vec<(&str, &str)> = vec![
            ("DATABASE_URL", db_url),
            ("BIND_ADDR", bind.as_str()),
            ("LISTENER_ENABLED", "false"),
            ("SHUTDOWN_GRACE_SECS", "5"),
        ];
        env.extend_from_slice(extra);
        let child = command(&env).spawn().expect("spawn binary");
        Running { child, port }
    }

    fn url(&self, path: &str) -> String {
        format!("http://127.0.0.1:{}{}", self.port, path)
    }

    async fn wait_healthy(&mut self) {
        let deadline = Instant::now() + Duration::from_secs(30);
        while Instant::now() < deadline {
            if let Some(status) = self.child.try_wait().unwrap() {
                panic!("binary exited early with {status}: {}", self.output());
            }
            if let Ok(r) = reqwest::get(self.url("/health")).await
                && r.status() == 200
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        panic!("binary never became healthy");
    }

    fn signal(&self, sig: &str) {
        let ok = Command::new("kill")
            .arg(format!("-{sig}"))
            .arg(self.child.id().to_string())
            .status()
            .unwrap();
        assert!(ok.success());
    }

    fn wait_exit(&mut self, timeout: Duration) -> ExitStatus {
        let deadline = Instant::now() + timeout;
        loop {
            if let Some(s) = self.child.try_wait().unwrap() {
                return s;
            }
            if Instant::now() > deadline {
                let _ = self.child.kill();
                panic!("binary did not exit within {timeout:?}");
            }
            std::thread::sleep(Duration::from_millis(50));
        }
    }

    /// Collected stdout + stderr (call after exit).
    fn output(&mut self) -> String {
        let mut s = String::new();
        if let Some(mut o) = self.child.stdout.take() {
            o.read_to_string(&mut s).ok();
        }
        if let Some(mut e) = self.child.stderr.take() {
            e.read_to_string(&mut s).ok();
        }
        s
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        let _ = self.child.kill();
    }
}

// ---------------------------------------------------------------- R1 (process)

/// R1: binary exits 2 and names the bad variable
#[test]
fn r1_binary_exits_2_and_names_the_bad_variable() {
    let out = command(&[]).output().unwrap();
    assert_eq!(out.status.code(), Some(2), "missing DATABASE_URL");
    assert!(String::from_utf8_lossy(&out.stderr).contains("DATABASE_URL"));

    let out = command(&[
        ("DATABASE_URL", "postgres://u:p@127.0.0.1:1/db"),
        ("LISTENER_COMMITMENT", "processed"),
    ])
    .output()
    .unwrap();
    assert_eq!(out.status.code(), Some(2), "processed commitment");
    assert!(String::from_utf8_lossy(&out.stderr).contains("LISTENER_COMMITMENT"));
}

// ---------------------------------------------------------------- R20

/// R20: SIGINT closes streams and exits 0
#[tokio::test]
async fn r20_sigint_closes_streams_and_exits_0() {
    let db = fresh_database_url("r20a").await;
    let mut app = Running::start(&db, &[]);
    app.wait_healthy().await;
    let (mut ws, _) = tokio_tungstenite::connect_async(format!("ws://127.0.0.1:{}/stream", app.port))
        .await
        .unwrap();
    app.signal("INT");
    let msg = tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            match ws.next().await {
                Some(Ok(Message::Ping(_) | Message::Pong(_))) => continue,
                other => return other,
            }
        }
    })
    .await
    .expect("stream must be closed by the server");
    assert!(
        matches!(msg, Some(Ok(Message::Close(_)))),
        "expected Close frame, got {msg:?}"
    );
    let status = app.wait_exit(Duration::from_secs(6));
    assert_eq!(status.code(), Some(0), "{}", app.output());
}

/// R20: SIGTERM exits 0
#[tokio::test]
async fn r20_sigterm_exits_0() {
    let db = fresh_database_url("r20b").await;
    let mut app = Running::start(&db, &[]);
    app.wait_healthy().await;
    app.signal("TERM");
    let status = app.wait_exit(Duration::from_secs(6));
    assert_eq!(status.code(), Some(0), "{}", app.output());
}

/// R20: no connections accepted after shutdown
#[tokio::test]
async fn r20_no_connections_accepted_after_shutdown() {
    let db = fresh_database_url("r20c").await;
    let mut app = Running::start(&db, &[]);
    app.wait_healthy().await;
    app.signal("INT");
    app.wait_exit(Duration::from_secs(6));
    let addr = format!("127.0.0.1:{}", app.port).parse().unwrap();
    assert!(StdTcpStream::connect_timeout(&addr, Duration::from_millis(500)).is_err());
}

// ---------------------------------------------------------------- R21 (startup)

async fn constraint_exists(db: &str) -> bool {
    let pool = PgPool::connect(db).await.unwrap();
    let n: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_constraint c JOIN pg_class t ON t.oid = c.conrelid
         WHERE t.relname = 'events' AND c.conname = 'events_uniq'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    pool.close().await;
    n == 1
}

/// R21: migrations create schema on fresh database
#[tokio::test]
async fn r21_migrations_create_schema_on_fresh_database() {
    let db = fresh_database_url("r21a").await;
    assert!(!constraint_exists(&db).await);
    let mut app = Running::start(&db, &[]);
    app.wait_healthy().await;
    assert!(constraint_exists(&db).await);
    app.signal("INT");
    app.wait_exit(Duration::from_secs(6));
}

/// R21: migrations are idempotent
#[tokio::test]
async fn r21_migrations_are_idempotent() {
    let db = fresh_database_url("r21b").await;
    for _ in 0..2 {
        let mut app = Running::start(&db, &[]);
        app.wait_healthy().await;
        app.signal("INT");
        assert_eq!(app.wait_exit(Duration::from_secs(6)).code(), Some(0));
    }
    assert!(constraint_exists(&db).await);
}

// ---------------------------------------------------------------- R23 (process)

/// R23: binary logs never contain rpc or db secrets
#[tokio::test]
async fn r23_binary_logs_never_contain_rpc_or_db_secrets() {
    let db = fresh_database_url("r23").await;
    let name = db.rsplit('/').next().unwrap().split('?').next().unwrap().to_string();
    let admin = PgPool::connect(&admin_database_url()).await.unwrap();
    sqlx::query(
        "DO $$ BEGIN
           IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'r23_user') THEN
             CREATE ROLE r23_user LOGIN PASSWORD 'pw-r23';
           END IF;
         END $$",
    )
    .execute(&admin)
    .await
    .unwrap();
    sqlx::query(sqlx::AssertSqlSafe(format!("ALTER DATABASE {name} OWNER TO r23_user")))
        .execute(&admin)
        .await
        .unwrap();
    admin.close().await;

    // same host/port as the admin URL, but as r23_user with password pw-r23
    let admin_url = admin_database_url();
    let host_part = admin_url.split_once('@').map(|(_, h)| h.to_string()).unwrap();
    let r23_url = replace_db_name(&format!("postgres://r23_user:pw-r23@{host_part}"), &name);

    let mut app = Running::start(
        &r23_url,
        &[
            ("LISTENER_ENABLED", "true"),
            ("SOLANA_RPC_WS_URL", "ws://127.0.0.1:1/?api-key=sekret-r23"),
            ("SOLANA_RPC_HTTP_URL", "http://127.0.0.1:1/?api-key=sekret-r23"),
            ("BACKOFF_INITIAL_MS", "10"),
            ("BACKOFF_MAX_MS", "50"),
            ("RUST_LOG", "debug"),
        ],
    );
    app.wait_healthy().await;
    tokio::time::sleep(Duration::from_secs(2)).await;
    app.signal("INT");
    app.wait_exit(Duration::from_secs(6));
    let logs = app.output();
    assert!(!logs.is_empty(), "expected some log output");
    assert!(!logs.contains("sekret-r23"), "rpc api key leaked:\n{logs}");
    assert!(!logs.contains("pw-r23"), "db password leaked:\n{logs}");
}

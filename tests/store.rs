//! R6 (idempotent storage), R7 (broadcast after commit), R21 (schema constraint). Real Postgres.

mod common;

use std::time::Duration;

use common::{ev, pk, sig};
use solana_events_api::model::{Kind, NewEvent};
use solana_events_api::store;
use sqlx::PgPool;
use tokio::sync::broadcast;

fn tx_t() -> Vec<NewEvent> {
    let s = sig(1);
    vec![
        ev(&s, 0, None, Kind::Transfer, &pk(1), 10),
        ev(&s, 1, Some(0), Kind::Transfer, &pk(1), 20),
        ev(&s, 1, Some(1), Kind::Burn, &pk(2), u64::MAX),
    ]
}

async fn count(pool: &PgPool) -> i64 {
    sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(pool)
        .await
        .unwrap()
}

// ---------------------------------------------------------------- R6

/// R6: first ingest inserts all events
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r6_first_ingest_inserts_all_events(pool: PgPool) {
    let t = tx_t();
    let inserted = store::ingest(&pool, &t).await.unwrap();
    assert_eq!(inserted.len(), 3);
    assert_eq!(count(&pool).await, 3);
    for (e, n) in inserted.iter().zip(&t) {
        assert!(e.id > 0);
        assert_eq!(
            (&e.signature, e.ix_index, e.inner_index, e.kind, &e.mint, e.amount),
            (&n.signature, n.ix_index, n.inner_index, n.kind, &n.mint, n.amount)
        );
        assert_eq!(
            (&e.source, &e.destination, &e.authority, e.decimals),
            (&n.source, &n.destination, &n.authority, n.decimals)
        );
    }
    let stored: String = sqlx::query_scalar("SELECT amount::text FROM events WHERE kind = 'burn'")
        .fetch_one(&pool)
        .await
        .unwrap();
    assert_eq!(stored, "18446744073709551615");
}

/// R6: re-ingest inserts nothing
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r6_re_ingest_inserts_nothing(pool: PgPool) {
    store::ingest(&pool, &tx_t()).await.unwrap();
    let again = store::ingest(&pool, &tx_t()).await.unwrap();
    assert!(again.is_empty());
    assert_eq!(count(&pool).await, 3);
}

/// R6: ingest is atomic per transaction
///
/// With typed fields (u64 amount, enum kind) a CHECK violation cannot be built from Rust, so the
/// second event carries a value Postgres rejects (a NUL byte in TEXT). The whole tx must roll back.
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r6_ingest_is_atomic_per_transaction(pool: PgPool) {
    let mut t = tx_t();
    t[1].mint = "bad\0mint".into();
    assert!(store::ingest(&pool, &t).await.is_err());
    assert_eq!(count(&pool).await, 0);
}

// ---------------------------------------------------------------- R7

/// R7: inserted events are broadcast after commit in order
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r7_inserted_events_are_broadcast_after_commit_in_order(pool: PgPool) {
    let (tx, mut rx) = broadcast::channel(16);
    let t = tx_t();
    store::ingest_and_broadcast(&pool, &tx, &t).await.unwrap();
    for n in &t {
        let got = tokio::time::timeout(Duration::from_secs(1), rx.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!((got.ix_index, got.inner_index), (n.ix_index, n.inner_index));
        // visible to a separate connection => committed before broadcast
        let visible: i64 = sqlx::query_scalar("SELECT count(*) FROM events WHERE id = $1")
            .bind(got.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(visible, 1);
    }
}

/// R7: ingest with no subscribers succeeds
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r7_ingest_with_no_subscribers_succeeds(pool: PgPool) {
    let (tx, rx) = broadcast::channel(16);
    drop(rx);
    let inserted = store::ingest_and_broadcast(&pool, &tx, &tx_t()).await.unwrap();
    assert_eq!(inserted.len(), 3);
    assert_eq!(count(&pool).await, 3);
}

/// R7: duplicates are not re-broadcast
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r7_duplicates_are_not_re_broadcast(pool: PgPool) {
    let (tx, mut rx) = broadcast::channel(16);
    store::ingest_and_broadcast(&pool, &tx, &tx_t()).await.unwrap();
    for _ in 0..3 {
        rx.recv().await.unwrap();
    }
    store::ingest_and_broadcast(&pool, &tx, &tx_t()).await.unwrap();
    assert!(
        tokio::time::timeout(Duration::from_millis(500), rx.recv())
            .await
            .is_err()
    );
}

// ---------------------------------------------------------------- R21 (db constraint)

/// R21: top-level duplicate with null inner_index is rejected by the database
#[sqlx::test(migrator = "solana_events_api::store::MIGRATOR")]
async fn r21_top_level_duplicate_with_null_inner_index_is_rejected_by_the_database(pool: PgPool) {
    let insert = "INSERT INTO events (signature, slot, ix_index, inner_index, kind, mint, amount, source)
                  VALUES ('s', 1, 0, NULL, 'burn', 'm', 1, 'a')";
    sqlx::query(insert).execute(&pool).await.unwrap();
    let err = sqlx::query(insert).execute(&pool).await.unwrap_err();
    let code = err.as_database_error().and_then(|e| e.code()).map(|c| c.to_string());
    assert_eq!(code.as_deref(), Some("23505"), "expected unique_violation, got {err}");
}

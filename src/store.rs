//! Postgres storage (R6, R7, R21, R25) and queries used by the API.

use sqlx::migrate::Migrator;
use sqlx::postgres::PgRow;
use sqlx::{PgPool, Row};
use tokio::sync::broadcast;

use crate::model::{Event, Kind, MintKindCount, NewEvent};

/// Embedded migrations from `./migrations`.
pub static MIGRATOR: Migrator = sqlx::migrate!("./migrations");

/// Advisory lock key held for the duration of each ingest transaction. Ingests are serialized so
/// BIGSERIAL ids become visible in commit order and `before`-cursor pagination never skips a row
/// that commits late (a concurrent writer could otherwise commit id N+1 before id N).
const INGEST_LOCK_KEY: i64 = 0x5345_4150_4931;

const COLUMNS: &str = "id, signature, slot, block_time, ix_index, inner_index, batch_index, kind, mint, \
                       amount::text AS amount, decimals, source, destination, authority";

/// Filter for `GET /events`.
#[derive(Debug, Clone, Default)]
pub struct EventFilter {
    pub mint: Option<String>,
    pub kind: Option<Kind>,
    pub limit: i64,
    pub before: Option<i64>,
}

fn decode_err(msg: String) -> sqlx::Error {
    sqlx::Error::Decode(msg.into())
}

fn row_to_event(row: &PgRow) -> Result<Event, sqlx::Error> {
    let kind: String = row.try_get("kind")?;
    let amount: String = row.try_get("amount")?;
    Ok(Event {
        id: row.try_get("id")?,
        signature: row.try_get("signature")?,
        slot: row.try_get("slot")?,
        block_time: row.try_get("block_time")?,
        ix_index: row.try_get("ix_index")?,
        inner_index: row.try_get("inner_index")?,
        batch_index: row.try_get("batch_index")?,
        kind: kind.parse().map_err(|_| decode_err(format!("bad kind {kind}")))?,
        mint: row.try_get("mint")?,
        amount: amount.parse().map_err(|_| decode_err(format!("bad amount {amount}")))?,
        decimals: row.try_get("decimals")?,
        source: row.try_get("source")?,
        destination: row.try_get("destination")?,
        authority: row.try_get("authority")?,
    })
}

/// Insert the events of one transaction atomically. Returns only newly inserted rows, in input
/// order (R6). Duplicates are skipped via the `events_uniq` constraint.
pub async fn ingest(pool: &PgPool, events: &[NewEvent]) -> Result<Vec<Event>, sqlx::Error> {
    const INSERT: &str = "INSERT INTO events \
        (signature, slot, block_time, ix_index, inner_index, batch_index, kind, mint, amount, decimals, source, destination, authority) \
        VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9::numeric, $10, $11, $12, $13) \
        ON CONFLICT ON CONSTRAINT events_uniq DO NOTHING \
        RETURNING id, signature, slot, block_time, ix_index, inner_index, batch_index, kind, mint, \
                  amount::text AS amount, decimals, source, destination, authority";
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock($1)")
        .bind(INGEST_LOCK_KEY)
        .execute(&mut *tx)
        .await?;
    let mut inserted = Vec::with_capacity(events.len());
    for e in events {
        let row = sqlx::query(INSERT)
            .bind(&e.signature)
            .bind(e.slot)
            .bind(e.block_time)
            .bind(e.ix_index)
            .bind(e.inner_index)
            .bind(e.batch_index)
            .bind(e.kind.as_str())
            .bind(&e.mint)
            .bind(e.amount.to_string())
            .bind(e.decimals)
            .bind(&e.source)
            .bind(&e.destination)
            .bind(&e.authority)
            .fetch_optional(&mut *tx)
            .await?;
        if let Some(row) = row {
            inserted.push(row_to_event(&row)?);
        }
    }
    tx.commit().await?;
    Ok(inserted)
}

/// `ingest`, then broadcast each newly inserted event after commit (R7).
pub async fn ingest_and_broadcast(
    pool: &PgPool,
    events_tx: &broadcast::Sender<Event>,
    events: &[NewEvent],
) -> Result<Vec<Event>, sqlx::Error> {
    let inserted = ingest(pool, events).await?;
    for e in &inserted {
        // an error only means there are no subscribers right now
        let _ = events_tx.send(e.clone());
    }
    Ok(inserted)
}

pub async fn list_events(pool: &PgPool, filter: &EventFilter) -> Result<Vec<Event>, sqlx::Error> {
    let sql = format!(
        "SELECT {COLUMNS} FROM events \
         WHERE ($1::text IS NULL OR mint = $1) \
           AND ($2::text IS NULL OR kind = $2) \
           AND ($3::bigint IS NULL OR id < $3) \
         ORDER BY id DESC LIMIT $4"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(filter.mint.as_deref())
        .bind(filter.kind.map(|k| k.as_str()))
        .bind(filter.before)
        .bind(filter.limit)
        .fetch_all(pool)
        .await?;
    rows.iter().map(row_to_event).collect()
}

pub async fn events_by_signature(pool: &PgPool, signature: &str) -> Result<Vec<Event>, sqlx::Error> {
    let sql = format!(
        "SELECT {COLUMNS} FROM events WHERE signature = $1 \
         ORDER BY ix_index, inner_index NULLS FIRST, batch_index NULLS FIRST"
    );
    let rows = sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(signature)
        .fetch_all(pool)
        .await?;
    rows.iter().map(row_to_event).collect()
}

/// Total count and per-(mint, kind) counts, capped at `limit` rows (R13). Both read from one
/// snapshot so `total_events` and the rows agree.
pub async fn stats(pool: &PgPool, limit: i64) -> Result<(i64, Vec<MintKindCount>), sqlx::Error> {
    let mut tx = pool.begin().await?;
    sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ READ ONLY")
        .execute(&mut *tx)
        .await?;
    let total: i64 = sqlx::query_scalar("SELECT count(*) FROM events")
        .fetch_one(&mut *tx)
        .await?;
    let rows = sqlx::query(
        "SELECT mint, kind, count(*) AS count FROM events GROUP BY mint, kind \
         ORDER BY count DESC, mint ASC, kind ASC LIMIT $1",
    )
    .bind(limit)
    .fetch_all(&mut *tx)
    .await?;
    tx.commit().await?;
    let by = rows
        .iter()
        .map(|r| {
            let kind: String = r.try_get("kind")?;
            Ok(MintKindCount {
                mint: r.try_get("mint")?,
                kind: kind.parse().map_err(|_| decode_err(format!("bad kind {kind}")))?,
                count: r.try_get("count")?,
            })
        })
        .collect::<Result<Vec<_>, sqlx::Error>>()?;
    Ok((total, by))
}

use anyhow::Result;
use serde_json::Value;
use sqlx::{PgPool, Row};

#[derive(Clone, Debug)]
pub struct Checkpoint {
    pub slot: i64,
    pub signature: Option<String>,
}

#[derive(Clone, Debug)]
pub struct IndexedLog {
    pub slot: i64,
    pub signature: String,
    pub log_index: i32,
    pub event_name: String,
    pub payload: Value,
}

pub async fn load_checkpoint(pool: &PgPool, indexer_id: &str) -> Result<Option<Checkpoint>> {
    let row = sqlx::query(
        "SELECT last_block_or_slot, last_tx_signature \
         FROM indexer_checkpoints WHERE id = $1",
    )
    .bind(indexer_id)
    .fetch_optional(pool)
    .await?;

    row.map(|row| {
        Ok(Checkpoint {
            slot: row.try_get("last_block_or_slot")?,
            signature: row.try_get("last_tx_signature")?,
        })
    })
    .transpose()
}

pub async fn commit_transaction(
    pool: &PgPool,
    indexer_id: &str,
    slot: i64,
    signature: &str,
    events: &[IndexedLog],
) -> Result<()> {
    let mut tx = pool.begin().await?;
    for event in events {
        sqlx::query(
            "INSERT INTO contract_events \
             (block_or_slot, tx_signature, log_index, event_name, payload) \
             VALUES ($1, $2, $3, $4, $5) \
             ON CONFLICT (tx_signature, log_index) DO NOTHING",
        )
        .bind(event.slot)
        .bind(&event.signature)
        .bind(event.log_index)
        .bind(&event.event_name)
        .bind(sqlx::types::Json(&event.payload))
        .execute(&mut *tx)
        .await?;
    }

    sqlx::query(
        "INSERT INTO indexer_checkpoints \
         (id, last_block_or_slot, last_tx_signature, updated_at) \
         VALUES ($1, $2, $3, NOW()) \
         ON CONFLICT (id) DO UPDATE SET \
         last_block_or_slot = EXCLUDED.last_block_or_slot, \
         last_tx_signature = EXCLUDED.last_tx_signature, \
         updated_at = NOW()",
    )
    .bind(indexer_id)
    .bind(slot)
    .bind(signature)
    .execute(&mut *tx)
    .await?;

    tx.commit().await?;
    Ok(())
}

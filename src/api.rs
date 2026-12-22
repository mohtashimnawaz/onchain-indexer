use axum::{
    extract::{Query, State},
    http::StatusCode,
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::{PgPool, Row};
use std::net::SocketAddr;

#[derive(Deserialize)]
struct EventsQuery {
    limit: Option<i64>,
    after_slot: Option<i64>,
    event_name: Option<String>,
}

#[derive(Serialize)]
struct EventResponse {
    id: i64,
    slot: i64,
    signature: String,
    log_index: i32,
    event_name: String,
    payload: Value,
}

pub async fn serve(pool: PgPool, address: SocketAddr) -> anyhow::Result<()> {
    let app = Router::new()
        .route("/health", get(health))
        .route("/events", get(events))
        .with_state(pool);
    let listener = tokio::net::TcpListener::bind(address).await?;
    axum::serve(listener, app).await?;
    Ok(())
}

async fn health(State(pool): State<PgPool>) -> Result<&'static str, StatusCode> {
    if let Err(error) = sqlx::query("SELECT 1").execute(&pool).await {
        tracing::error!(error = %error, "health check database query failed");
        return Err(StatusCode::SERVICE_UNAVAILABLE);
    }
    Ok("ok")
}

async fn events(
    State(pool): State<PgPool>,
    Query(query): Query<EventsQuery>,
) -> Result<Json<Vec<EventResponse>>, StatusCode> {
    let limit = query.limit.unwrap_or(100).clamp(1, 1000);
    let rows = sqlx::query(
        "SELECT id, block_or_slot, tx_signature, log_index, event_name, payload \
         FROM contract_events \
         WHERE ($1::BIGINT IS NULL OR block_or_slot > $1) \
         AND ($2::TEXT IS NULL OR event_name = $2) \
         ORDER BY block_or_slot DESC, id DESC \
         LIMIT $3",
    )
    .bind(query.after_slot)
    .bind(query.event_name)
    .bind(limit)
    .fetch_all(&pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "event query failed");
        StatusCode::INTERNAL_SERVER_ERROR
    })?;

    let events = rows
        .into_iter()
        .map(|row| {
            Ok(EventResponse {
                id: row
                    .try_get("id")
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
                slot: row
                    .try_get("block_or_slot")
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
                signature: row
                    .try_get("tx_signature")
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
                log_index: row
                    .try_get("log_index")
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
                event_name: row
                    .try_get("event_name")
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?,
                payload: row
                    .try_get::<sqlx::types::Json<Value>, _>("payload")
                    .map_err(|_| StatusCode::INTERNAL_SERVER_ERROR)?
                    .0,
            })
        })
        .collect::<Result<Vec<_>, StatusCode>>()?;
    Ok(Json(events))
}

mod api;
mod config;
mod indexer;
mod rpc;
mod storage;

use anyhow::{Context, Result};
use config::Config;
use sqlx::postgres::PgPoolOptions;
use std::{net::SocketAddr, time::Duration};
use tokio::sync::mpsc;
use tracing::{error, info};
use tracing_subscriber::EnvFilter;

#[tokio::main]
async fn main() -> Result<()> {
    dotenvy::dotenv().ok();
    tracing_subscriber::fmt()
        .json()
        .with_env_filter(
            EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info")),
        )
        .init();

    let config = Config::from_env()?;
    let pool = PgPoolOptions::new()
        .max_connections(10)
        .connect(&config.database_url)
        .await
        .context("connecting to PostgreSQL")?;
    sqlx::migrate!("./migrations")
        .run(&pool)
        .await
        .context("applying database migrations")?;

    let api_addr: SocketAddr = config.api_addr.parse().context("invalid API_ADDR")?;
    let api_pool = pool.clone();
    let api_task = tokio::spawn(async move {
        if let Err(err) = api::serve(api_pool, api_addr).await {
            error!(error = %err, "query API stopped");
        }
    });

    let (sender, receiver) = mpsc::channel(config.channel_capacity);
    let ws_config = config.clone();
    let ws_task = tokio::spawn(async move {
        indexer::websocket_loop(ws_config, sender).await;
    });

    info!(%api_addr, "indexer started");
    let result = tokio::select! {
        result = indexer::run(config, pool, receiver) => result,
        signal = shutdown_signal() => {
            signal?;
            info!("shutdown signal received");
            Ok(())
        }
    };

    ws_task.abort();
    api_task.abort();
    result
}

async fn shutdown_signal() -> Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{signal, SignalKind};
        let mut terminate =
            signal(SignalKind::terminate()).context("registering SIGTERM handler")?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result.context("waiting for Ctrl+C")?,
            _ = terminate.recv() => {}
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c()
        .await
        .context("waiting for Ctrl+C")?;
    Ok(())
}

use anyhow::{bail, Context, Result};
use std::env;

#[derive(Clone)]
pub struct Config {
    pub database_url: String,
    pub rpc_http_url: String,
    pub rpc_ws_url: String,
    pub program_id: String,
    pub indexer_id: String,
    pub api_addr: String,
    pub start_slot: u64,
    pub channel_capacity: usize,
    pub max_backfill_signatures: usize,
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let program_id = required("PROGRAM_ID")?;
        let decoded_program_id = bs58::decode(&program_id)
            .into_vec()
            .context("PROGRAM_ID must be a base58-encoded Solana public key")?;
        if decoded_program_id.len() != 32 {
            bail!("PROGRAM_ID must decode to exactly 32 bytes");
        }

        let channel_capacity = value_or("CHANNEL_CAPACITY", "1000")
            .parse::<usize>()
            .context("CHANNEL_CAPACITY must be a positive integer")?;
        if channel_capacity == 0 {
            bail!("CHANNEL_CAPACITY must be greater than zero");
        }
        let max_backfill_signatures = value_or("MAX_BACKFILL_SIGNATURES", "100000")
            .parse::<usize>()
            .context("MAX_BACKFILL_SIGNATURES must be a positive integer")?;
        if max_backfill_signatures == 0 {
            bail!("MAX_BACKFILL_SIGNATURES must be greater than zero");
        }

        Ok(Self {
            database_url: required("DATABASE_URL")?,
            rpc_http_url: required("RPC_HTTP_URL")?,
            rpc_ws_url: required("RPC_WS_URL")?,
            program_id,
            indexer_id: value_or("INDEXER_ID", "solana_program_mainnet"),
            api_addr: value_or("API_ADDR", "127.0.0.1:3000"),
            start_slot: value_or("START_SLOT", "0")
                .parse()
                .context("START_SLOT must be a non-negative integer")?,
            channel_capacity,
            max_backfill_signatures,
        })
    }
}

fn required(key: &str) -> Result<String> {
    env::var(key).with_context(|| format!("missing required environment variable {key}"))
}

fn value_or(key: &str, fallback: &str) -> String {
    env::var(key).unwrap_or_else(|_| fallback.to_owned())
}

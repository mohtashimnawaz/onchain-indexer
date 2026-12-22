use anyhow::{anyhow, bail, Context, Result};
use serde::Deserialize;
use serde_json::{json, Value};
use std::sync::atomic::{AtomicU64, Ordering};

#[derive(Clone)]
pub struct RpcClient {
    http: reqwest::Client,
    url: String,
}

#[derive(Clone, Debug, Deserialize)]
pub struct SignatureInfo {
    pub signature: String,
    pub slot: u64,
}

#[derive(Clone, Debug)]
pub struct TransactionLogs {
    pub slot: u64,
    pub logs: Vec<String>,
    pub error: Option<Value>,
}

static REQUEST_ID: AtomicU64 = AtomicU64::new(1);

impl RpcClient {
    pub fn new(url: String) -> Result<Self> {
        Ok(Self {
            http: reqwest::Client::builder()
                .timeout(std::time::Duration::from_secs(30))
                .build()?,
            url,
        })
    }

    pub async fn signatures(
        &self,
        program_id: &str,
        before: Option<&str>,
    ) -> Result<Vec<SignatureInfo>> {
        let mut options = json!({"limit": 1000, "commitment": "finalized"});
        if let Some(before) = before {
            options["before"] = json!(before);
        }
        self.call("getSignaturesForAddress", json!([program_id, options]))
            .await
    }

    pub async fn transaction_logs(&self, signature: &str) -> Result<Option<TransactionLogs>> {
        let result: Option<Value> = self
            .call(
                "getTransaction",
                json!([
                    signature,
                    {
                        "commitment": "finalized",
                        "encoding": "json",
                        "maxSupportedTransactionVersion": 0
                    }
                ]),
            )
            .await?;
        let Some(result) = result else {
            return Ok(None);
        };
        let slot = result
            .get("slot")
            .and_then(Value::as_u64)
            .context("getTransaction result omitted slot")?;
        let meta = result
            .get("meta")
            .context("getTransaction result omitted meta")?;
        let logs = meta
            .get("logMessages")
            .and_then(Value::as_array)
            .map(|messages| {
                messages
                    .iter()
                    .filter_map(Value::as_str)
                    .map(str::to_owned)
                    .collect()
            })
            .unwrap_or_default();
        Ok(Some(TransactionLogs {
            slot,
            logs,
            error: meta.get("err").filter(|value| !value.is_null()).cloned(),
        }))
    }

    async fn call<T: serde::de::DeserializeOwned>(&self, method: &str, params: Value) -> Result<T> {
        let id = REQUEST_ID.fetch_add(1, Ordering::Relaxed);
        let response: Value = self
            .http
            .post(&self.url)
            .json(&json!({"jsonrpc": "2.0", "id": id, "method": method, "params": params}))
            .send()
            .await
            .with_context(|| format!("calling Solana RPC method {method}"))?
            .error_for_status()
            .with_context(|| format!("Solana RPC HTTP error for {method}"))?
            .json()
            .await
            .with_context(|| format!("decoding Solana RPC response for {method}"))?;

        if let Some(error) = response.get("error") {
            bail!("Solana RPC {method} returned an error: {error}");
        }
        serde_json::from_value(
            response
                .get("result")
                .cloned()
                .ok_or_else(|| anyhow!("Solana RPC {method} response omitted result"))?,
        )
        .with_context(|| format!("invalid result from Solana RPC method {method}"))
    }
}

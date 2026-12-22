use crate::{
    config::Config,
    rpc::{RpcClient, SignatureInfo},
    storage::{self, Checkpoint, IndexedLog},
};
use anyhow::{anyhow, bail, Context, Result};
use futures_util::{SinkExt, StreamExt};
use serde::Deserialize;
use serde_json::{json, Value};
use sqlx::PgPool;
use std::{error::Error, fmt, time::Duration};
use tokio::{net::TcpStream, sync::mpsc, time::sleep};
use tokio_tungstenite::{
    connect_async,
    tungstenite::{client::IntoClientRequest, Message},
    MaybeTlsStream, WebSocketStream,
};
use tracing::{info, warn};

#[derive(Clone, Debug)]
pub(crate) enum StreamEvent {
    Connected,
    Notification(Notification),
}

#[derive(Clone, Debug)]
pub(crate) struct Notification {
    slot: u64,
    signature: String,
    logs: Vec<String>,
    error: Option<Value>,
}

#[derive(Debug)]
struct FatalBackfillError(String);

impl fmt::Display for FatalBackfillError {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl Error for FatalBackfillError {}

#[derive(Deserialize)]
struct WsEnvelope {
    method: Option<String>,
    params: Option<WsParams>,
    result: Option<Value>,
    error: Option<Value>,
}

#[derive(Deserialize)]
struct WsParams {
    result: WsResult,
}

#[derive(Deserialize)]
struct WsResult {
    context: WsContext,
    value: WsValue,
}

#[derive(Deserialize)]
struct WsContext {
    slot: u64,
}

#[derive(Deserialize)]
struct WsValue {
    signature: String,
    logs: Vec<String>,
    err: Option<Value>,
}

type Ws = WebSocketStream<MaybeTlsStream<TcpStream>>;

pub async fn run(
    config: Config,
    pool: PgPool,
    mut receiver: mpsc::Receiver<Result<StreamEvent>>,
) -> Result<()> {
    let rpc = RpcClient::new(config.rpc_http_url.clone())?;
    while let Some(event) = receiver.recv().await {
        match event {
            Ok(StreamEvent::Connected) => {
                let mut backoff = Duration::from_secs(1);
                loop {
                    let result = async {
                        let checkpoint =
                            storage::load_checkpoint(&pool, &config.indexer_id).await?;
                        backfill(&rpc, &config, &pool, checkpoint).await
                    }
                    .await;
                    match result {
                        Ok(()) => break,
                        Err(error) => {
                            warn!(error = %error, "backfill failed; retrying");
                            if error.downcast_ref::<FatalBackfillError>().is_some() {
                                return Err(error);
                            }
                            sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_secs(30));
                        }
                    }
                }
            }
            Ok(StreamEvent::Notification(notification)) => {
                let mut backoff = Duration::from_secs(1);
                loop {
                    match commit_notification(
                        &pool,
                        &config.indexer_id,
                        &config.program_id,
                        notification.clone(),
                    )
                    .await
                    {
                        Ok(()) => break,
                        Err(error) => {
                            warn!(error = %error, "event commit failed; retrying");
                            sleep(backoff).await;
                            backoff = (backoff * 2).min(Duration::from_secs(30));
                        }
                    }
                }
            }
            Err(error) => warn!(error = %error, "WebSocket connection lost"),
        }
    }
    bail!("WebSocket listener stopped unexpectedly")
}

async fn backfill(
    rpc: &RpcClient,
    config: &Config,
    pool: &PgPool,
    checkpoint: Option<Checkpoint>,
) -> Result<()> {
    let checkpoint_slot = checkpoint.as_ref().map(|checkpoint| checkpoint.slot);
    let checkpoint_signature = checkpoint.and_then(|checkpoint| checkpoint.signature);
    let mut before: Option<String> = None;
    let mut found_checkpoint = checkpoint_signature.is_none();
    let mut signatures_to_process = Vec::new();
    let mut reached_start_slot = false;

    loop {
        let page = rpc
            .signatures(&config.program_id, before.as_deref())
            .await?;
        if page.is_empty() {
            if !found_checkpoint {
                return Err(FatalBackfillError(format!(
                    "checkpoint signature {} was not found in RPC history; refusing to advance without verifying the gap",
                    checkpoint_signature.as_deref().unwrap_or_default()
                ))
                .into());
            }
            break;
        }

        for signature in &page {
            if checkpoint_signature.as_deref() == Some(signature.signature.as_str()) {
                found_checkpoint = true;
                break;
            }
            if signature.slot < config.start_slot {
                info!(
                    start_slot = config.start_slot,
                    "backfill reached configured start slot"
                );
                reached_start_slot = true;
                break;
            }
            signatures_to_process.push(signature.clone());
            if signatures_to_process.len() > config.max_backfill_signatures {
                return Err(FatalBackfillError(format!(
                    "backfill exceeds MAX_BACKFILL_SIGNATURES={} before reaching a checkpoint or START_SLOT; increase the limit or set START_SLOT",
                    config.max_backfill_signatures
                ))
                .into());
            }
        }

        if found_checkpoint || reached_start_slot {
            break;
        }
        let next_before = page.last().map(|signature| signature.signature.clone());
        if next_before.as_deref() == before.as_deref() {
            bail!("Solana RPC pagination did not advance");
        }
        before = next_before;
    }

    signatures_to_process.reverse();
    for signature in &signatures_to_process {
        let Some(transaction) = rpc.transaction_logs(&signature.signature).await? else {
            bail!(
                "transaction {} is unavailable from the RPC provider; refusing to checkpoint past it",
                signature.signature
            );
        };
        commit_signature(
            pool,
            &config.indexer_id,
            &config.program_id,
            signature,
            transaction.slot,
            transaction.logs,
            transaction.error,
        )
        .await?;
    }

    info!(
        scanned = signatures_to_process.len(),
        checkpoint_slot, "backfill complete"
    );
    Ok(())
}

async fn commit_notification(
    pool: &PgPool,
    indexer_id: &str,
    program_id: &str,
    notification: Notification,
) -> Result<()> {
    let signature = SignatureInfo {
        signature: notification.signature,
        slot: notification.slot,
    };
    commit_signature(
        pool,
        indexer_id,
        program_id,
        &signature,
        notification.slot,
        notification.logs,
        notification.error,
    )
    .await
}

async fn commit_signature(
    pool: &PgPool,
    indexer_id: &str,
    program_id: &str,
    signature: &SignatureInfo,
    slot: u64,
    logs: Vec<String>,
    error: Option<Value>,
) -> Result<()> {
    let slot = i64::try_from(slot).context("Solana slot exceeds PostgreSQL BIGINT")?;
    let events = target_program_logs(logs, program_id)
        .into_iter()
        .map(|(index, raw_log)| {
            let log_index =
                i32::try_from(index).context("transaction log index exceeds PostgreSQL INT")?;
            let event_name = classify_log(&raw_log);
            let payload = json!({
                "raw_log": raw_log,
                "transaction_error": error,
            });
            Ok(IndexedLog {
                slot,
                signature: signature.signature.clone(),
                log_index,
                event_name,
                payload,
            })
        })
        .collect::<Result<Vec<_>>>()?;

    storage::commit_transaction(pool, indexer_id, slot, &signature.signature, &events).await?;
    Ok(())
}

fn classify_log(raw_log: &str) -> String {
    if let Some(label) = raw_log
        .strip_prefix("Program log: ")
        .and_then(|message| message.split_once(':').map(|(label, _)| label.trim()))
        .filter(|label| !label.is_empty())
    {
        return label.chars().take(128).collect();
    }
    if raw_log.starts_with("Program data: ") {
        return "program_data".to_owned();
    }
    "program_log".to_owned()
}

fn target_program_logs(logs: Vec<String>, target_program: &str) -> Vec<(usize, String)> {
    let mut stack = Vec::new();
    let mut target_logs = Vec::new();

    for (index, line) in logs.into_iter().enumerate() {
        if let Some(program) = line
            .strip_prefix("Program ")
            .and_then(|line| line.split_once(" invoke [").map(|(program, _)| program))
        {
            stack.push(program.to_owned());
            continue;
        }

        if let Some(program) = line.strip_prefix("Program ").and_then(|line| {
            line.strip_suffix(" success")
                .or_else(|| line.split_once(" failed: ").map(|(program, _)| program))
        }) {
            if stack.last().is_some_and(|active| active == program) {
                stack.pop();
            }
            continue;
        }

        if stack.last().is_some_and(|active| active == target_program)
            && (line.starts_with("Program log: ")
                || line.starts_with("Program data: ")
                || line.starts_with(&format!("Program return: {target_program} ")))
        {
            target_logs.push((index, line));
        }
    }

    target_logs
}

pub async fn websocket_loop(config: Config, sender: mpsc::Sender<Result<StreamEvent>>) {
    let mut backoff = Duration::from_secs(1);
    loop {
        match connect_and_listen(&config, &sender).await {
            Ok(()) => {
                warn!("WebSocket stream ended");
                if sender
                    .send(Err(anyhow!("WebSocket stream ended")))
                    .await
                    .is_err()
                {
                    return;
                }
            }
            Err(error) => {
                warn!(error = %error, "WebSocket listener failed");
                if sender.send(Err(anyhow!(error.to_string()))).await.is_err() {
                    return;
                }
            }
        }
        sleep(backoff).await;
        backoff = (backoff * 2).min(Duration::from_secs(30));
    }
}

async fn connect_and_listen(
    config: &Config,
    sender: &mpsc::Sender<Result<StreamEvent>>,
) -> Result<()> {
    let (mut socket, _) = connect_async(
        config
            .rpc_ws_url
            .as_str()
            .into_client_request()
            .context("invalid RPC_WS_URL")?,
    )
    .await
    .context("connecting to Solana WebSocket RPC")?;
    socket
        .send(Message::Text(
            json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "logsSubscribe",
                "params": [
                    {"mentions": [config.program_id]},
                    {"commitment": "finalized"}
                ]
            })
            .to_string()
            .into(),
        ))
        .await
        .context("sending logsSubscribe request")?;

    let subscription = socket
        .next()
        .await
        .context("WebSocket closed before subscription acknowledgement")??
        .into_text()
        .context("subscription acknowledgement was not text")?;
    let acknowledgement: WsEnvelope =
        serde_json::from_str(&subscription).context("invalid subscription acknowledgement")?;
    if let Some(error) = acknowledgement.error {
        bail!("logsSubscribe failed: {error}");
    }
    if acknowledgement.result.is_none() {
        bail!("logsSubscribe acknowledgement omitted subscription result");
    }
    info!(program_id = %config.program_id, "subscribed to Solana logs");

    sender
        .send(Ok(StreamEvent::Connected))
        .await
        .context("indexer consumer stopped")?;
    listen(socket, sender).await
}

async fn listen(mut socket: Ws, sender: &mpsc::Sender<Result<StreamEvent>>) -> Result<()> {
    while let Some(message) = socket.next().await {
        match message? {
            Message::Text(text) => {
                let envelope: WsEnvelope =
                    serde_json::from_str(&text).context("invalid WebSocket JSON message")?;
                if envelope.method.as_deref() != Some("logsNotification") {
                    continue;
                }
                let params = envelope
                    .params
                    .ok_or_else(|| anyhow!("logsNotification omitted params"))?;
                let notification = Notification {
                    slot: params.result.context.slot,
                    signature: params.result.value.signature,
                    logs: params.result.value.logs,
                    error: params.result.value.err,
                };
                sender
                    .send(Ok(StreamEvent::Notification(notification)))
                    .await
                    .context("indexer consumer stopped")?;
            }
            Message::Ping(payload) => socket.send(Message::Pong(payload)).await?,
            Message::Close(_) => return Ok(()),
            Message::Binary(_) | Message::Pong(_) | Message::Frame(_) => {}
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::{classify_log, target_program_logs};

    #[test]
    fn classifies_event_labels_without_decoding_payloads() {
        assert_eq!(
            classify_log("Program log: Transfer: {amount: 5}"),
            "Transfer"
        );
        assert_eq!(classify_log("Program data: AQID"), "program_data");
        assert_eq!(classify_log("Program 111 success"), "program_log");
    }

    #[test]
    fn keeps_only_logs_emitted_by_the_selected_program() {
        let target = "Target111111111111111111111111111111111";
        let logs = vec![
            format!("Program {target} invoke [1]"),
            "Program log: Transfer: 5".to_owned(),
            "Program Other11111111111111111111111111111111 invoke [2]".to_owned(),
            "Program log: unrelated".to_owned(),
            "Program Other11111111111111111111111111111111 success".to_owned(),
            "Program data: AQID".to_owned(),
            format!("Program {target} success"),
        ];

        let indexed = target_program_logs(logs, target);
        assert_eq!(indexed.len(), 2);
        assert_eq!(indexed[0], (1, "Program log: Transfer: 5".to_owned()));
        assert_eq!(indexed[1], (5, "Program data: AQID".to_owned()));
    }
}

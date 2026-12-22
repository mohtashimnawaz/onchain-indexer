# Solana On-Chain Log Indexer

A Rust indexer for finalized Solana program logs. It stores raw log entries as JSON in PostgreSQL, backfills missing transactions after startup or WebSocket reconnects, and exposes `/health` and `/events`.

This initial version does not assume an Anchor IDL or event format. Logs are retained verbatim; labels such as `Transfer` are best-effort names derived from `Program log: LABEL: ...`, not decoded event types.

## Requirements

- Rust stable
- Docker Compose (or a PostgreSQL 14+ server)
- Solana HTTP and WebSocket RPC endpoints that support finalized `getSignaturesForAddress`, `getTransaction`, and `logsSubscribe`

## Run

1. Copy `.env.example` to `.env` and set `PROGRAM_ID` and your RPC endpoints. Use a provider with sufficient history for the desired backfill range.
2. Start PostgreSQL: `docker compose up -d postgres`
3. Start the indexer: `cargo run`

Migrations are applied automatically at startup. `START_SLOT` defaults to `0`, which requests all available history for the program on first run. Set it to a recent slot to constrain the initial backfill. `MAX_BACKFILL_SIGNATURES` bounds the in-memory signature batch (default `100000`); if exceeded, the indexer stops without advancing the checkpoint so you can set `START_SLOT` or raise the limit. The database checkpoint stores the last committed transaction signature; each transaction's event rows and checkpoint update are committed in one transaction.

## API

- `GET /health` — returns `200 ok` when PostgreSQL is reachable.
- `GET /events?limit=100&after_slot=123&event_name=Transfer` — returns matching indexed logs, newest slot first. `limit` is clamped to 1–1000; `after_slot` is an exclusive slot filter.

## Notes

- The bounded WebSocket channel applies backpressure while backfill or database writes are in progress.
- RPC or database failures are logged and retried; the checkpoint is not advanced past a transaction whose history cannot be fetched.
- For typed events, add the target program's IDL/decoder and preserve the raw log in the payload for troubleshooting.

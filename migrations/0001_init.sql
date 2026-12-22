CREATE TABLE indexer_checkpoints (
    id TEXT PRIMARY KEY,
    last_block_or_slot BIGINT NOT NULL,
    last_tx_signature TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE contract_events (
    id BIGSERIAL PRIMARY KEY,
    block_or_slot BIGINT NOT NULL,
    tx_signature TEXT NOT NULL,
    log_index INT NOT NULL,
    event_name TEXT NOT NULL,
    payload JSONB NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    UNIQUE (tx_signature, log_index)
);

CREATE INDEX idx_events_name_slot
    ON contract_events (event_name, block_or_slot DESC);

CREATE INDEX idx_events_slot
    ON contract_events (block_or_slot DESC);

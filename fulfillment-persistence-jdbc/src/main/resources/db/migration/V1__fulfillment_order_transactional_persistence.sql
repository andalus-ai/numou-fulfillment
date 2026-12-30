CREATE TABLE fulfillment_order (
    tenant_id VARCHAR(160) NOT NULL,
    fulfillment_order_id VARCHAR(160) NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version > 0),
    snapshot_payload TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, fulfillment_order_id)
);

CREATE TABLE fulfillment_command_receipt (
    tenant_id VARCHAR(160) NOT NULL,
    command_key VARCHAR(200) NOT NULL,
    request_fingerprint CHAR(64) NOT NULL,
    fulfillment_order_id VARCHAR(160) NOT NULL,
    result_version BIGINT NOT NULL CHECK (result_version > 0),
    result_payload TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, command_key)
);

CREATE INDEX fulfillment_receipt_order_idx
    ON fulfillment_command_receipt (tenant_id, fulfillment_order_id, recorded_at);

CREATE TABLE fulfillment_outbox_event (
    event_id VARCHAR(160) PRIMARY KEY,
    tenant_id VARCHAR(160) NOT NULL,
    aggregate_id VARCHAR(160) NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version > 0),
    event_type VARCHAR(200) NOT NULL,
    payload TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    published_at TIMESTAMPTZ,
    claim_owner VARCHAR(200),
    claim_until TIMESTAMPTZ,
    delivery_attempts INTEGER NOT NULL DEFAULT 0 CHECK (delivery_attempts >= 0),
    last_error TEXT
);

CREATE INDEX fulfillment_outbox_pending_idx
    ON fulfillment_outbox_event (occurred_at, event_id)
    WHERE published_at IS NULL;

CREATE INDEX fulfillment_outbox_claim_expiry_idx
    ON fulfillment_outbox_event (claim_until)
    WHERE published_at IS NULL;

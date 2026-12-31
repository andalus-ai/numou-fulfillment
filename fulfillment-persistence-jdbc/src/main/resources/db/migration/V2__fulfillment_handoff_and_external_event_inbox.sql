-- V2: durable Logistics handoff and source-event inbox/cursor state.
-- All identifiers are tenant-scoped; no cross-tenant foreign key or lookup is permitted.
CREATE TABLE fulfillment_logistics_handoff (
    tenant_id VARCHAR(160) NOT NULL,
    handoff_request_id VARCHAR(160) NOT NULL,
    fulfillment_order_id VARCHAR(160) NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version > 0),
    snapshot_payload TEXT NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, handoff_request_id)
);
CREATE INDEX fulfillment_handoff_order_idx
    ON fulfillment_logistics_handoff (tenant_id, fulfillment_order_id, requested_at);

CREATE TABLE fulfillment_handoff_command_receipt (
    tenant_id VARCHAR(160) NOT NULL,
    command_key VARCHAR(200) NOT NULL,
    request_fingerprint CHAR(64) NOT NULL,
    handoff_request_id VARCHAR(160) NOT NULL,
    result_payload TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, command_key)
);

-- Inbox records are immutable evidence of accepted/rejected delivery attempts.
-- A message ID is unique per tenant and authoritative source. A stream sequence is unique
-- per tenant/source/aggregate/stream, preventing two different messages claiming one slot.
CREATE TABLE fulfillment_external_event_inbox (
    tenant_id VARCHAR(160) NOT NULL,
    source VARCHAR(32) NOT NULL CHECK (source IN ('WAREHOUSE','LOGISTICS')),
    message_id VARCHAR(200) NOT NULL,
    source_aggregate_id VARCHAR(160) NOT NULL,
    source_stream_id VARCHAR(160) NOT NULL,
    source_stream_sequence BIGINT NOT NULL CHECK (source_stream_sequence > 0),
    source_aggregate_version BIGINT NOT NULL CHECK (source_aggregate_version > 0),
    event_type VARCHAR(200) NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    event_fingerprint CHAR(64) NOT NULL,
    envelope_payload TEXT NOT NULL,
    disposition VARCHAR(32) NOT NULL CHECK (disposition IN ('APPLIED','DUPLICATE','STALE','GAP','CONFLICT')),
    received_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    PRIMARY KEY (tenant_id, source, message_id)
);
-- Deliberately non-unique: conflicting messages claiming an already-used sequence must
-- be retained as inbox evidence and classified as CONFLICT by the atomic event adapter.
CREATE INDEX fulfillment_external_inbox_stream_idx
    ON fulfillment_external_event_inbox
       (tenant_id, source, source_aggregate_id, source_stream_id, source_stream_sequence);

CREATE TABLE fulfillment_external_event_cursor (
    tenant_id VARCHAR(160) NOT NULL,
    source VARCHAR(32) NOT NULL CHECK (source IN ('WAREHOUSE','LOGISTICS')),
    source_aggregate_id VARCHAR(160) NOT NULL,
    source_stream_id VARCHAR(160) NOT NULL,
    last_applied_sequence BIGINT NOT NULL CHECK (last_applied_sequence > 0),
    last_message_id VARCHAR(200) NOT NULL,
    last_fingerprint CHAR(64) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, source, source_aggregate_id, source_stream_id)
);

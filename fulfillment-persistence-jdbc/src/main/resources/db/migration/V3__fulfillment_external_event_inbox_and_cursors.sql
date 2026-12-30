CREATE TABLE fulfillment_external_event_inbox (
    tenant_id VARCHAR(160) NOT NULL,
    source VARCHAR(32) NOT NULL CHECK (source IN ('WAREHOUSE','LOGISTICS')),
    message_id VARCHAR(200) NOT NULL,
    source_aggregate_id VARCHAR(200) NOT NULL,
    source_stream_id VARCHAR(200) NOT NULL,
    source_stream_sequence BIGINT NOT NULL CHECK (source_stream_sequence > 0),
    event_type VARCHAR(200) NOT NULL,
    schema_version INTEGER NOT NULL CHECK (schema_version > 0),
    source_aggregate_version BIGINT NOT NULL CHECK (source_aggregate_version > 0),
    event_fingerprint CHAR(64) NOT NULL,
    envelope_payload TEXT NOT NULL,
    occurred_at TIMESTAMPTZ NOT NULL,
    received_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, source, message_id),
    UNIQUE (tenant_id, source, source_aggregate_id, source_stream_id, source_stream_sequence)
);

CREATE INDEX fulfillment_external_inbox_stream_idx
    ON fulfillment_external_event_inbox
       (tenant_id, source, source_aggregate_id, source_stream_id, source_stream_sequence);

CREATE TABLE fulfillment_external_event_cursor (
    tenant_id VARCHAR(160) NOT NULL,
    source VARCHAR(32) NOT NULL CHECK (source IN ('WAREHOUSE','LOGISTICS')),
    source_aggregate_id VARCHAR(200) NOT NULL,
    source_stream_id VARCHAR(200) NOT NULL,
    last_applied_sequence BIGINT NOT NULL CHECK (last_applied_sequence > 0),
    last_message_id VARCHAR(200) NOT NULL,
    last_fingerprint CHAR(64) NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (tenant_id, source, source_aggregate_id, source_stream_id)
);

CREATE TABLE fulfillment_logistics_event_receipt (
    tenant_id VARCHAR(160) NOT NULL,
    command_key VARCHAR(200) NOT NULL,
    request_fingerprint CHAR(64) NOT NULL,
    handoff_request_id VARCHAR(160) NOT NULL,
    result_version BIGINT NOT NULL CHECK (result_version > 0),
    result_payload TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, command_key)
);

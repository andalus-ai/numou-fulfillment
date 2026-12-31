CREATE TABLE fulfillment_logistics_handoff (
    tenant_id VARCHAR(160) NOT NULL,
    handoff_request_id VARCHAR(160) NOT NULL,
    fulfillment_order_id VARCHAR(160) NOT NULL,
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version > 0),
    status VARCHAR(32) NOT NULL CHECK (status IN ('REQUESTED','ACCEPTED','IN_TRANSIT','DELIVERED','FAILED','CANCELLED')),
    logistics_shipment_id VARCHAR(200),
    snapshot_payload TEXT NOT NULL,
    requested_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, handoff_request_id),
    FOREIGN KEY (tenant_id, fulfillment_order_id)
        REFERENCES fulfillment_order (tenant_id, fulfillment_order_id),
    CHECK ((status = 'REQUESTED' AND logistics_shipment_id IS NULL)
        OR status IN ('CANCELLED','FAILED')
        OR (status IN ('ACCEPTED','IN_TRANSIT','DELIVERED') AND logistics_shipment_id IS NOT NULL))
);

CREATE INDEX fulfillment_handoff_order_idx
    ON fulfillment_logistics_handoff (tenant_id, fulfillment_order_id, requested_at);

CREATE UNIQUE INDEX fulfillment_handoff_shipment_identity_idx
    ON fulfillment_logistics_handoff (tenant_id, logistics_shipment_id)
    WHERE logistics_shipment_id IS NOT NULL;

CREATE TABLE fulfillment_handoff_command_receipt (
    tenant_id VARCHAR(160) NOT NULL,
    command_key VARCHAR(200) NOT NULL,
    request_fingerprint CHAR(64) NOT NULL,
    handoff_request_id VARCHAR(160) NOT NULL,
    result_payload TEXT NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, command_key)
);

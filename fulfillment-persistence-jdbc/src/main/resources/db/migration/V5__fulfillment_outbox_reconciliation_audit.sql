CREATE TABLE fulfillment_outbox_replay_audit (
    audit_id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    tenant_id VARCHAR(160) NOT NULL,
    event_id VARCHAR(160) NOT NULL,
    operator_id VARCHAR(200) NOT NULL,
    reason VARCHAR(2000) NOT NULL,
    previous_dead_lettered_at TIMESTAMPTZ NOT NULL,
    previous_dead_letter_reason TEXT NOT NULL,
    previous_delivery_attempts INTEGER NOT NULL CHECK (previous_delivery_attempts > 0),
    replayed_at TIMESTAMPTZ NOT NULL
);

CREATE INDEX fulfillment_outbox_replay_audit_event_idx
    ON fulfillment_outbox_replay_audit (tenant_id, event_id, replayed_at DESC);

CREATE INDEX fulfillment_outbox_dead_letter_idx
    ON fulfillment_outbox_event (tenant_id, dead_lettered_at DESC, event_id)
    WHERE dead_lettered_at IS NOT NULL AND published_at IS NULL;

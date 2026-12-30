ALTER TABLE fulfillment_outbox_event
    ADD COLUMN next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN dead_lettered_at TIMESTAMPTZ,
    ADD COLUMN dead_letter_reason TEXT;

CREATE INDEX fulfillment_outbox_dispatchable_idx
    ON fulfillment_outbox_event (next_attempt_at, occurred_at, event_id)
    WHERE published_at IS NULL AND dead_lettered_at IS NULL;

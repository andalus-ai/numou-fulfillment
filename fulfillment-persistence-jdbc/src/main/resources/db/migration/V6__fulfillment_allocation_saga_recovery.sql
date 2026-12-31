CREATE TABLE fulfillment_allocation_saga (
    tenant_id VARCHAR(160) NOT NULL,
    workflow_key VARCHAR(200) NOT NULL,
    order_id VARCHAR(160) NOT NULL,
    warehouse_reference VARCHAR(200) NOT NULL,
    request_fingerprint CHAR(64) NOT NULL CHECK (request_fingerprint ~ '^[0-9a-fA-F]{64} TIMESTAMPTZ NOT NULL,
    status VARCHAR(40) NOT NULL CHECK (status IN (
        'RESERVING', 'RESERVATIONS_READY', 'CONFIRMING',
        'COMPLETED', 'COMPENSATION_REQUIRED', 'COMPENSATED'
    )),
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version > 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, workflow_key),
    CONSTRAINT fulfillment_allocation_saga_order_fk
        FOREIGN KEY (tenant_id, order_id)
        REFERENCES fulfillment_order (tenant_id, fulfillment_order_id)
);
CREATE UNIQUE INDEX fulfillment_allocation_saga_active_order_uq
    ON fulfillment_allocation_saga (tenant_id, order_id)
    WHERE status NOT IN ('COMPLETED', 'COMPENSATED');
CREATE INDEX fulfillment_allocation_saga_recovery_idx
    ON fulfillment_allocation_saga (tenant_id, updated_at, workflow_key)
    WHERE status NOT IN ('COMPLETED', 'COMPENSATED');
CREATE TABLE fulfillment_allocation_saga_reservation (
    tenant_id VARCHAR(160) NOT NULL,
    workflow_key VARCHAR(200) NOT NULL,
    line_id VARCHAR(160) NOT NULL,
    reservation_id VARCHAR(200) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, workflow_key, line_id),
    UNIQUE (tenant_id, reservation_id),
    CONSTRAINT fulfillment_allocation_saga_reservation_saga_fk
        FOREIGN KEY (tenant_id, workflow_key)
        REFERENCES fulfillment_allocation_saga (tenant_id, workflow_key)
        ON DELETE CASCADE
);
),
    reservation_expires_at TIMESTAMPTZ NOT NULL,
    status VARCHAR(40) NOT NULL CHECK (status IN (
        'RESERVING', 'RESERVATIONS_READY', 'CONFIRMING',
        'COMPLETED', 'COMPENSATION_REQUIRED', 'COMPENSATED'
    )),
    aggregate_version BIGINT NOT NULL CHECK (aggregate_version > 0),
    created_at TIMESTAMPTZ NOT NULL,
    updated_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, workflow_key),
    CONSTRAINT fulfillment_allocation_saga_order_fk
        FOREIGN KEY (tenant_id, order_id)
        REFERENCES fulfillment_order (tenant_id, fulfillment_order_id)
);
CREATE UNIQUE INDEX fulfillment_allocation_saga_active_order_uq
    ON fulfillment_allocation_saga (tenant_id, order_id)
    WHERE status NOT IN ('COMPLETED', 'COMPENSATED');
CREATE INDEX fulfillment_allocation_saga_recovery_idx
    ON fulfillment_allocation_saga (tenant_id, updated_at, workflow_key)
    WHERE status NOT IN ('COMPLETED', 'COMPENSATED');
CREATE TABLE fulfillment_allocation_saga_reservation (
    tenant_id VARCHAR(160) NOT NULL,
    workflow_key VARCHAR(200) NOT NULL,
    line_id VARCHAR(160) NOT NULL,
    reservation_id VARCHAR(200) NOT NULL,
    recorded_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (tenant_id, workflow_key, line_id),
    UNIQUE (tenant_id, reservation_id),
    CONSTRAINT fulfillment_allocation_saga_reservation_saga_fk
        FOREIGN KEY (tenant_id, workflow_key)
        REFERENCES fulfillment_allocation_saga (tenant_id, workflow_key)
        ON DELETE CASCADE
);

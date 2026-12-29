package tech.kayys.numou.fulfillment.application;

import java.time.Instant;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;

/**
 * Versioned request for Warehouse to execute physical work.
 * This is an instruction, not a Warehouse task or an inventory reservation.
 */
public record WarehouseWorkRequest(
        int contractVersion,
        String tenantId,
        String fulfillmentId,
        long fulfillmentVersion,
        String workRequestId,
        String originatingReference,
        List<WarehouseWorkLine> lines,
        String correlationId,
        Instant requestedAt) {
    public WarehouseWorkRequest {
        tenantId = requireText(tenantId, "tenantId");
        fulfillmentId = requireText(fulfillmentId, "fulfillmentId");
        workRequestId = requireText(workRequestId, "workRequestId");
        originatingReference = requireText(originatingReference, "originatingReference");
        correlationId = requireText(correlationId, "correlationId");
        Objects.requireNonNull(lines, "lines are required");
        lines = List.copyOf(lines);
        Objects.requireNonNull(requestedAt, "requestedAt is required");
        if (contractVersion != 1) throw new IllegalArgumentException("Unsupported WarehouseWorkRequest contractVersion");
        if (fulfillmentVersion < 1) throw new IllegalArgumentException("fulfillmentVersion must be positive");
        if (lines.isEmpty()) throw new IllegalArgumentException("Warehouse work request must contain lines");
        var ids = new HashSet<String>();
        for (WarehouseWorkLine line : lines) {
            Objects.requireNonNull(line, "lines cannot contain null");
            if (!ids.add(line.fulfillmentLineId())) throw new IllegalArgumentException("Duplicate fulfillment line id");
        }
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}

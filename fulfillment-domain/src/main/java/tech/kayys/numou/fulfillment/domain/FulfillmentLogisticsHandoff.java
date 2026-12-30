package tech.kayys.numou.fulfillment.domain;

import java.time.Instant;
import java.util.Objects;

/**
 * Fulfillment-owned coordination record for one handoff request.
 *
 * <p>The handoff request identity is created by Fulfillment. The shipment identity
 * is assigned by Logistics and is only recorded after an authenticated Logistics
 * event reports that the handoff has been accepted/created.</p>
 */
public record FulfillmentLogisticsHandoff(
        String tenantId,
        String handoffRequestId,
        FulfillmentOrderId fulfillmentOrderId,
        String warehouseWorkReference,
        FulfillmentLogisticsHandoffStatus status,
        String logisticsShipmentId,
        Instant requestedAt,
        Instant updatedAt,
        Instant deliveredAt,
        String failureCode,
        long version) {

    public FulfillmentLogisticsHandoff {
        tenantId = requireText(tenantId, "tenantId");
        handoffRequestId = requireText(handoffRequestId, "handoffRequestId");
        Objects.requireNonNull(fulfillmentOrderId, "fulfillmentOrderId is required");
        warehouseWorkReference = requireText(warehouseWorkReference, "warehouseWorkReference");
        Objects.requireNonNull(status, "status is required");
        Objects.requireNonNull(requestedAt, "requestedAt is required");
        Objects.requireNonNull(updatedAt, "updatedAt is required");
        if (version < 1) throw new IllegalArgumentException("version must be positive");

        boolean shipmentAssigned = logisticsShipmentId != null && !logisticsShipmentId.isBlank();
        if (status == FulfillmentLogisticsHandoffStatus.REQUESTED && shipmentAssigned) {
            throw new IllegalArgumentException("A requested handoff must not contain a Logistics shipment identity");
        }
        if (status != FulfillmentLogisticsHandoffStatus.REQUESTED
                && status != FulfillmentLogisticsHandoffStatus.CANCELLED
                && !shipmentAssigned && status != FulfillmentLogisticsHandoffStatus.FAILED) {
            throw new IllegalArgumentException("Accepted or executing handoff requires a Logistics shipment identity");
        }
        if (status == FulfillmentLogisticsHandoffStatus.DELIVERED && deliveredAt == null) {
            throw new IllegalArgumentException("Delivered handoff requires deliveredAt");
        }
        if (status != FulfillmentLogisticsHandoffStatus.DELIVERED && deliveredAt != null) {
            throw new IllegalArgumentException("deliveredAt is only valid for DELIVERED");
        }
        if (status == FulfillmentLogisticsHandoffStatus.FAILED) {
            failureCode = requireText(failureCode, "failureCode");
        } else if (failureCode != null) {
            throw new IllegalArgumentException("failureCode is only valid for FAILED");
        }
        if (shipmentAssigned) logisticsShipmentId = requireText(logisticsShipmentId, "logisticsShipmentId");
    }

    public static FulfillmentLogisticsHandoff request(
            String tenantId, String handoffRequestId, FulfillmentOrderId fulfillmentOrderId,
            String warehouseWorkReference) {
        return request(tenantId, handoffRequestId, fulfillmentOrderId, warehouseWorkReference, Instant.now());
    }

    public static FulfillmentLogisticsHandoff request(
            String tenantId, String handoffRequestId, FulfillmentOrderId fulfillmentOrderId,
            String warehouseWorkReference, Instant requestedAt) {
        Objects.requireNonNull(requestedAt, "requestedAt is required");
        return new FulfillmentLogisticsHandoff(tenantId, handoffRequestId, fulfillmentOrderId,
                warehouseWorkReference, FulfillmentLogisticsHandoffStatus.REQUESTED,
                null, requestedAt, requestedAt, null, null, 1);
    }

    /** Called only for a validated Logistics shipment-created/accepted event. */
    public FulfillmentLogisticsHandoff accept(String logisticsShipmentId) {
        requireStatus(FulfillmentLogisticsHandoffStatus.REQUESTED);
        return revise(FulfillmentLogisticsHandoffStatus.ACCEPTED,
                requireText(logisticsShipmentId, "logisticsShipmentId"), null, null);
    }

    /** Logistics reports that transport has begun; it owns the underlying shipment state. */
    public FulfillmentLogisticsHandoff markInTransit(String logisticsShipmentId) {
        requireShipment(logisticsShipmentId);
        requireStatus(FulfillmentLogisticsHandoffStatus.ACCEPTED);
        return revise(FulfillmentLogisticsHandoffStatus.IN_TRANSIT, this.logisticsShipmentId, null, null);
    }

    /** Logistics reports delivery; Fulfillment records a projection, not proof-of-delivery data. */
    public FulfillmentLogisticsHandoff markDelivered(String logisticsShipmentId, Instant occurredAt) {
        requireShipment(logisticsShipmentId);
        requireStatus(FulfillmentLogisticsHandoffStatus.IN_TRANSIT);
        Objects.requireNonNull(occurredAt, "occurredAt is required");
        return new FulfillmentLogisticsHandoff(tenantId, handoffRequestId, fulfillmentOrderId,
                warehouseWorkReference, FulfillmentLogisticsHandoffStatus.DELIVERED,
                this.logisticsShipmentId, requestedAt, Instant.now(), occurredAt, null, version + 1);
    }

    public FulfillmentLogisticsHandoff fail(String failureCode) {
        if (status != FulfillmentLogisticsHandoffStatus.REQUESTED
                && status != FulfillmentLogisticsHandoffStatus.ACCEPTED
                && status != FulfillmentLogisticsHandoffStatus.IN_TRANSIT) {
            throw new IllegalStateException("Cannot fail handoff in status " + status);
        }
        return revise(FulfillmentLogisticsHandoffStatus.FAILED, logisticsShipmentId,
                null, requireText(failureCode, "failureCode"));
    }

    public FulfillmentLogisticsHandoff cancel() {
        requireStatus(FulfillmentLogisticsHandoffStatus.REQUESTED);
        return revise(FulfillmentLogisticsHandoffStatus.CANCELLED, null, null, null);
    }

    private FulfillmentLogisticsHandoff revise(FulfillmentLogisticsHandoffStatus next,
                                                String shipmentId, Instant delivered, String failure) {
        return new FulfillmentLogisticsHandoff(tenantId, handoffRequestId, fulfillmentOrderId,
                warehouseWorkReference, next, shipmentId, requestedAt, Instant.now(),
                delivered, failure, version + 1);
    }

    private void requireShipment(String received) {
        String shipment = requireText(received, "logisticsShipmentId");
        if (logisticsShipmentId == null || !logisticsShipmentId.equals(shipment)) {
            throw new IllegalArgumentException("Logistics shipment identity does not match this handoff");
        }
    }

    private void requireStatus(FulfillmentLogisticsHandoffStatus expected) {
        if (status != expected) throw new IllegalStateException("Expected " + expected + " but was " + status);
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}

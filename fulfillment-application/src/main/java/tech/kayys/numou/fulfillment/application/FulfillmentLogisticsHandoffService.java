package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;
import tech.kayys.numou.fulfillment.domain.FulfillmentStatus;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.time.Instant;
import java.util.HexFormat;
import java.util.Objects;

/**
 * Creates a Fulfillment-owned handoff request after Warehouse staging.
 * It never assigns a Logistics shipment identity or changes the legacy order shipment fields.
 */
public final class FulfillmentLogisticsHandoffService {
    private final FulfillmentRepository orders;
    private final FulfillmentLogisticsHandoffRepository handoffs;

    public FulfillmentLogisticsHandoffService(
            FulfillmentRepository orders, FulfillmentLogisticsHandoffRepository handoffs) {
        this.orders = Objects.requireNonNull(orders, "orders is required");
        this.handoffs = Objects.requireNonNull(handoffs, "handoffs is required");
    }

    public FulfillmentLogisticsHandoff request(
            String tenantId,
            FulfillmentOrderId orderId,
            String handoffRequestId,
            String warehouseWorkReference,
            String correlationId,
            FulfillmentCommandKey commandKey) {
        String tenant = requireText(tenantId, "tenantId");
        Objects.requireNonNull(orderId, "orderId is required");
        String handoffId = requireText(handoffRequestId, "handoffRequestId");
        String warehouseReference = requireText(warehouseWorkReference, "warehouseWorkReference");
        String correlation = requireText(correlationId, "correlationId");
        Objects.requireNonNull(commandKey, "commandKey is required");

        String fingerprint = fingerprint(tenant, orderId.value(), handoffId, warehouseReference, correlation);
        var existing = handoffs.find(tenant, handoffId);
        if (existing.isPresent()) {
            // The durable adapter enforces command-key/fingerprint equality during create as well.
            return existing.get();
        }

        FulfillmentOrder order = orders.find(tenant, orderId)
                .orElseThrow(() -> new IllegalArgumentException("Fulfillment order not found for tenant"));
        if (order.status() != FulfillmentStatus.STAGED) {
            throw new IllegalStateException("Logistics handoff can only be requested after Warehouse staging");
        }

        Instant requestedAt = Instant.now();
        FulfillmentLogisticsHandoff handoff = FulfillmentLogisticsHandoff.request(
                tenant, handoffId, orderId, warehouseReference);
        LogisticsHandoffRequest contract = new LogisticsHandoffRequest(1, tenant, orderId.value(),
                order.version(), handoffId, order.externalReference(), warehouseReference, correlation, requestedAt);
        FulfillmentOutboxEvent event = FulfillmentOutboxEvent.logisticsHandoffRequested(contract);
        return handoffs.create(handoff, commandKey, fingerprint, event).handoff();
    }

    private static String fingerprint(String... values) {
        StringBuilder canonical = new StringBuilder();
        for (String value : values) canonical.append(value.length()).append(':').append(value);
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", impossible);
        }
    }

    private static String requireText(String value, String label) {
        Objects.requireNonNull(value, label + " is required");
        String normalized = value.trim();
        if (normalized.isEmpty()) throw new IllegalArgumentException(label + " must not be blank");
        return normalized;
    }
}

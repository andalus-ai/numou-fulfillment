package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentOrder;
import tech.kayys.numou.fulfillment.domain.FulfillmentOrderId;

import java.util.List;
import java.util.Objects;

/**
 * Applies authenticated Warehouse progress to Fulfillment's compatibility projection.
 * Warehouse remains authoritative for work/task state; this handler only advances the
 * Fulfillment coordination view and commits it with inbox/cursor/outbox state atomically.
 */
public final class FulfillmentWarehouseProgressEventHandler {
    private final FulfillmentExternalEventRepository externalEvents;
    private final FulfillmentRepository orders;
    private final FulfillmentWarehouseWorkReferenceRepository workReferences;
    private final FulfillmentProducerAuthorizer authorizer;
    private final FulfillmentExternalEventSequencer sequencer;

    public FulfillmentWarehouseProgressEventHandler(
            FulfillmentExternalEventRepository externalEvents,
            FulfillmentRepository orders,
            FulfillmentWarehouseWorkReferenceRepository workReferences,
            FulfillmentProducerAuthorizer authorizer,
            FulfillmentExternalEventSequencer sequencer) {
        this.externalEvents = Objects.requireNonNull(externalEvents, "externalEvents is required");
        this.orders = Objects.requireNonNull(orders, "orders is required");
        this.workReferences = Objects.requireNonNull(workReferences, "workReferences is required");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer is required");
        this.sequencer = Objects.requireNonNull(sequencer, "sequencer is required");
    }

    public FulfillmentExternalEventHandlingResult handle(
            AuthenticatedFulfillmentProducer producer,
            FulfillmentIntegrationEnvelope envelope,
            WarehouseWorkProgressPayload payload) {
        Objects.requireNonNull(producer, "producer is required");
        Objects.requireNonNull(envelope, "envelope is required");
        Objects.requireNonNull(payload, "payload is required");
        if (producer.source() != FulfillmentEventSource.WAREHOUSE
                || envelope.source() != FulfillmentEventSource.WAREHOUSE
                || !producer.tenantId().equals(envelope.tenantId())) {
            throw new SecurityException("Authenticated producer does not match event tenant/source");
        }
        validateEventContract(envelope, payload);
        if (!envelope.sourceAggregateId().equals(payload.warehouseWorkReference())) {
            throw new IllegalArgumentException("Event aggregate identity must match the Warehouse work reference");
        }
        authorizer.assertMayPublish(producer, envelope.sourceAggregateId());

        FulfillmentExternalEventCursor cursor = externalEvents.findCursor(
                envelope.tenantId(), envelope.source(), envelope.sourceAggregateId(), envelope.sourceStreamId())
                .orElse(null);
        var decision = sequencer.evaluate(envelope, java.util.Optional.ofNullable(cursor));
        if (!decision.shouldApply()) {
            return new FulfillmentExternalEventHandlingResult(decision.disposition(),
                    java.util.Optional.empty(), decision.expectedSourceSequence());
        }

        FulfillmentOrderId orderId = workReferences.findFulfillmentOrderId(
                        envelope.tenantId(), payload.warehouseWorkReference())
                .orElseThrow(() -> new IllegalArgumentException("Unknown Warehouse work reference for tenant"));
        FulfillmentOrder current = orders.find(envelope.tenantId(), orderId)
                .orElseThrow(() -> new IllegalArgumentException("Fulfillment order not found for tenant"));
        FulfillmentOrder candidate = applyProgress(current, payload);
        List<FulfillmentOutboxEvent> outbox = List.of(FulfillmentOutboxEvent.stateChanged(
                envelope.tenantId(), orderId.value(), candidate.version(),
                current.status().name(), candidate.status().name()));
        String commandKeyValue = "external:warehouse:" + envelope.sourceAggregateId() + ":" + envelope.sourceStreamId() + ":" + envelope.sourceStreamSequence();
        FulfillmentCommitResult committed = externalEvents.commitExternalEvent(
                envelope.tenantId(), orderId, current.version(), candidate,
                new FulfillmentCommandKey(commandKeyValue), decision.eventFingerprint(),
                envelope, cursor == null ? 0 : cursor.lastAppliedSequence());
        return new FulfillmentExternalEventHandlingResult(
                committed.replayed() ? FulfillmentExternalEventDisposition.DUPLICATE
                        : FulfillmentExternalEventDisposition.APPLY,
                java.util.Optional.of(committed.order()), decision.expectedSourceSequence());
    }

    private static FulfillmentOrder applyProgress(FulfillmentOrder current, WarehouseWorkProgressPayload payload) {
        return switch (payload.progressType()) {
            case PICKED -> current.pick(payload.fulfillmentLineId(), payload.quantity());
            case PACKED -> current.pack(payload.fulfillmentLineId(), payload.quantity());
            case STAGED -> current.stage();
        };
    }

    private static void validateEventContract(
            FulfillmentIntegrationEnvelope envelope, WarehouseWorkProgressPayload payload) {
        if (envelope.schemaVersion() != 1) {
            throw new IllegalArgumentException("Unsupported Warehouse progress schema version");
        }
        String expectedType = switch (payload.progressType()) {
            case PICKED -> "warehouse.work.picked.v1";
            case PACKED -> "warehouse.work.packed.v1";
            case STAGED -> "warehouse.work.staged.v1";
        };
        if (!expectedType.equals(envelope.eventType())) {
            throw new IllegalArgumentException("Warehouse event type does not match its typed payload");
        }
    }
}

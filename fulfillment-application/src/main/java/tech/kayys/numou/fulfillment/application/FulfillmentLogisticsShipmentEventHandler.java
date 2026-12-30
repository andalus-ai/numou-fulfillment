package tech.kayys.numou.fulfillment.application;

import tech.kayys.numou.fulfillment.domain.FulfillmentLogisticsHandoff;

import java.util.Optional;

import java.util.Objects;

/**
 * Projects authenticated Logistics shipment lifecycle events onto the Fulfillment
 * handoff coordination record. Logistics remains authoritative for shipment details.
 */
public final class FulfillmentLogisticsShipmentEventHandler {
    private final FulfillmentLogisticsEventRepository events;
    private final FulfillmentProducerAuthorizer authorizer;
    private final FulfillmentExternalEventSequencer sequencer;

    public FulfillmentLogisticsShipmentEventHandler(
            FulfillmentLogisticsEventRepository events,
            FulfillmentProducerAuthorizer authorizer,
            FulfillmentExternalEventSequencer sequencer) {
        this.events = Objects.requireNonNull(events, "events is required");
        this.authorizer = Objects.requireNonNull(authorizer, "authorizer is required");
        this.sequencer = Objects.requireNonNull(sequencer, "sequencer is required");
    }

    public FulfillmentLogisticsEventHandlingResult handle(
            AuthenticatedFulfillmentProducer producer,
            FulfillmentIntegrationEnvelope envelope,
            LogisticsShipmentEventPayload payload) {
        Objects.requireNonNull(producer, "producer is required");
        Objects.requireNonNull(envelope, "envelope is required");
        Objects.requireNonNull(payload, "payload is required");
        if (producer.source() != FulfillmentEventSource.LOGISTICS
                || envelope.source() != FulfillmentEventSource.LOGISTICS
                || !producer.tenantId().equals(envelope.tenantId())) {
            throw new SecurityException("Authenticated producer does not match event tenant/source");
        }
        validateContract(envelope, payload);
        if (!envelope.sourceAggregateId().equals(payload.handoffRequestId())) {
            throw new IllegalArgumentException("Event aggregate identity must match handoffRequestId");
        }
        authorizer.assertMayPublish(producer, envelope.sourceAggregateId());

        FulfillmentExternalEventCursor cursor = events.findCursor(envelope.tenantId(),
                envelope.source(), envelope.sourceAggregateId(), envelope.sourceStreamId()).orElse(null);
        var decision = sequencer.evaluate(envelope, java.util.Optional.ofNullable(cursor));
        if (!decision.shouldApply()) {
            return new FulfillmentLogisticsEventHandlingResult(decision.disposition(),
                    Optional.empty(), decision.expectedSourceSequence());
        }

        FulfillmentLogisticsHandoff current = events.findHandoff(envelope.tenantId(), payload.handoffRequestId())
                .orElseThrow(() -> new IllegalArgumentException("Unknown Logistics handoff request for tenant"));
        FulfillmentLogisticsHandoff candidate = apply(current, payload);
        String commandKey = "external:logistics:" + envelope.sourceAggregateId()
                + ":" + envelope.sourceStreamId() + ":" + envelope.sourceStreamSequence();
        FulfillmentLogisticsEventCommitResult committed = events.commitLogisticsEvent(
                envelope.tenantId(), candidate, current.version(), new FulfillmentCommandKey(commandKey),
                decision.eventFingerprint(), envelope, cursor == null ? 0 : cursor.lastAppliedSequence());
        return new FulfillmentLogisticsEventHandlingResult(
                committed.replayed() ? FulfillmentExternalEventDisposition.DUPLICATE
                        : FulfillmentExternalEventDisposition.APPLY,
                Optional.of(committed.handoff()), decision.expectedSourceSequence());
    }

    private static FulfillmentLogisticsHandoff apply(
            FulfillmentLogisticsHandoff handoff, LogisticsShipmentEventPayload payload) {
        return switch (payload.eventType()) {
            case ACCEPTED -> handoff.accept(payload.logisticsShipmentId());
            case IN_TRANSIT -> handoff.markInTransit(payload.logisticsShipmentId());
            case DELIVERED -> handoff.markDelivered(payload.logisticsShipmentId(), payload.occurredAt());
            case FAILED -> handoff.fail(payload.failureCode());
        };
    }

    private static void validateContract(
            FulfillmentIntegrationEnvelope envelope, LogisticsShipmentEventPayload payload) {
        if (envelope.schemaVersion() != 1) {
            throw new IllegalArgumentException("Unsupported Logistics shipment event schema version");
        }
        String expectedType = switch (payload.eventType()) {
            case ACCEPTED -> "logistics.shipment.accepted.v1";
            case IN_TRANSIT -> "logistics.shipment.in-transit.v1";
            case DELIVERED -> "logistics.shipment.delivered.v1";
            case FAILED -> "logistics.shipment.failed.v1";
        };
        if (!expectedType.equals(envelope.eventType())) {
            throw new IllegalArgumentException("Logistics event type does not match its typed payload");
        }
    }
}

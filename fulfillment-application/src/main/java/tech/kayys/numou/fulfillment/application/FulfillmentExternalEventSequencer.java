package tech.kayys.numou.fulfillment.application;

import java.nio.charset.StandardCharsets;
import java.security.MessageDigest;
import java.security.NoSuchAlgorithmException;
import java.util.HexFormat;
import java.util.Objects;
import java.util.Optional;

/**
 * Pure ordering/idempotency policy for inbound Warehouse and Logistics events.
 * It does not persist cursors or mutate an aggregate; adapters must commit those
 * changes atomically through FulfillmentExternalEventRepository.
 */
public final class FulfillmentExternalEventSequencer {

    public FulfillmentExternalEventDecision evaluate(
            FulfillmentIntegrationEnvelope event,
            Optional<FulfillmentExternalEventCursor> currentCursor) {
        Objects.requireNonNull(event, "event is required");
        Objects.requireNonNull(currentCursor, "currentCursor is required");
        String fingerprint = fingerprint(event);

        if (currentCursor.isEmpty()) {
            long expected = 1;
            return decision(event.sourceAggregateVersion() == expected
                    ? FulfillmentExternalEventDisposition.APPLY
                    : FulfillmentExternalEventDisposition.GAP, expected, event, fingerprint);
        }

        FulfillmentExternalEventCursor cursor = currentCursor.get();
        if (!cursor.tenantId().equals(event.tenantId())
                || cursor.source() != event.source()
                || !cursor.sourceAggregateId().equals(event.sourceAggregateId())) {
            return decision(FulfillmentExternalEventDisposition.CONFLICT,
                    cursor.lastAppliedVersion() + 1, event, fingerprint);
        }

        long last = cursor.lastAppliedVersion();
        long expected = last + 1;
        long received = event.sourceAggregateVersion();

        if (received == last) {
            boolean exactReplay = cursor.lastMessageId().equals(event.messageId())
                    && cursor.lastFingerprint().equals(fingerprint);
            return decision(exactReplay ? FulfillmentExternalEventDisposition.DUPLICATE
                    : FulfillmentExternalEventDisposition.CONFLICT, expected, event, fingerprint);
        }
        if (received < last) {
            return decision(FulfillmentExternalEventDisposition.STALE, expected, event, fingerprint);
        }
        if (received > expected) {
            return decision(FulfillmentExternalEventDisposition.GAP, expected, event, fingerprint);
        }
        return decision(FulfillmentExternalEventDisposition.APPLY, expected, event, fingerprint);
    }

    private static FulfillmentExternalEventDecision decision(
            FulfillmentExternalEventDisposition disposition, long expected,
            FulfillmentIntegrationEnvelope event, String fingerprint) {
        return new FulfillmentExternalEventDecision(disposition, expected,
                event.sourceAggregateVersion(), fingerprint);
    }

    private static String fingerprint(FulfillmentIntegrationEnvelope event) {
        StringBuilder canonical = new StringBuilder();
        append(canonical, event.messageId());
        append(canonical, event.tenantId());
        append(canonical, event.source().name());
        append(canonical, event.eventType());
        append(canonical, Integer.toString(event.schemaVersion()));
        append(canonical, event.sourceAggregateId());
        append(canonical, Long.toString(event.sourceAggregateVersion()));
        append(canonical, event.correlationId());
        append(canonical, event.causationId());
        append(canonical, event.occurredAt().toString());
        append(canonical, event.payload());
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256")
                    .digest(canonical.toString().getBytes(StandardCharsets.UTF_8)));
        } catch (NoSuchAlgorithmException impossible) {
            throw new IllegalStateException("SHA-256 is required by the Java platform", impossible);
        }
    }

    private static void append(StringBuilder target, String value) {
        target.append(value.length()).append(':').append(value);
    }
}

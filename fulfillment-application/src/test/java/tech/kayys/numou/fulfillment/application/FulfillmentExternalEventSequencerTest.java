package tech.kayys.numou.fulfillment.application;

import org.junit.jupiter.api.Test;

import java.time.Instant;
import java.util.Optional;

import static org.junit.jupiter.api.Assertions.assertEquals;

class FulfillmentExternalEventSequencerTest {
    private final FulfillmentExternalEventSequencer sequencer = new FulfillmentExternalEventSequencer();

    @Test
    void accepts_first_stream_sequence_and_rejects_a_stream_starting_after_sequence_one() {
        var first = event("message-1", 1, 3, "{\"status\":\"PICKED\"}");
        var skipped = event("message-3", 3, 9, "{\"status\":\"PACKED\"}");

        assertEquals(FulfillmentExternalEventDisposition.APPLY,
                sequencer.evaluate(first, Optional.empty()).disposition());
        var decision = sequencer.evaluate(skipped, Optional.empty());
        assertEquals(FulfillmentExternalEventDisposition.GAP, decision.disposition());
        assertEquals(1, decision.expectedSourceSequence());
    }

    @Test
    void sequences_delivery_stream_even_when_source_aggregate_revisions_skip() {
        var first = event("message-1", 1, 3, "{\"status\":\"PICKED\"}");
        var second = event("message-2", 2, 8, "{\"status\":\"PACKED\"}");
        assertEquals(FulfillmentExternalEventDisposition.APPLY,
                sequencer.evaluate(second, Optional.of(cursor(first))).disposition());
    }

    @Test
    void identifies_exact_duplicate_without_reapplying_it() {
        var first = event("message-1", 1, 3, "{\"status\":\"PICKED\"}");
        assertEquals(FulfillmentExternalEventDisposition.DUPLICATE,
                sequencer.evaluate(first, Optional.of(cursor(first))).disposition());
    }

    @Test
    void rejects_same_sequence_with_different_message_or_payload() {
        var first = event("message-1", 1, 3, "{\"status\":\"PICKED\"}");
        var conflicting = event("message-1", 1, 3, "{\"status\":\"PACKED\"}");

        assertEquals(FulfillmentExternalEventDisposition.CONFLICT,
                sequencer.evaluate(conflicting, Optional.of(cursor(first))).disposition());
    }

    @Test
    void marks_older_sequences_stale_and_detects_gaps() {
        var second = event("message-2", 2, 8, "{\"status\":\"PACKED\"}");
        var first = event("message-1", 1, 3, "{\"status\":\"PICKED\"}");
        var fourth = event("message-4", 4, 11, "{\"status\":\"STAGED\"}");
        var cursor = cursor(second);

        assertEquals(FulfillmentExternalEventDisposition.STALE,
                sequencer.evaluate(first, Optional.of(cursor)).disposition());
        var gap = sequencer.evaluate(fourth, Optional.of(cursor));
        assertEquals(FulfillmentExternalEventDisposition.GAP, gap.disposition());
        assertEquals(3, gap.expectedSourceSequence());
    }

    @Test
    void detects_tenant_and_stream_identity_mismatch() {
        var first = event("message-1", 1, 3, "{}");
        var otherTenant = new FulfillmentIntegrationEnvelope("message-2", "tenant-b",
                FulfillmentEventSource.WAREHOUSE, "warehouse.work-progress.v1", 1,
                "work-1", 10, "work-progress", 2, "correlation-1", "cause-1",
                Instant.parse("2026-12-29T00:00:00Z"), "{}");

        assertEquals(FulfillmentExternalEventDisposition.CONFLICT,
                sequencer.evaluate(otherTenant, Optional.of(cursor(first))).disposition());
    }

    @Test
    void enforces_source_namespace_for_event_type() {
        org.junit.jupiter.api.Assertions.assertThrows(IllegalArgumentException.class, () ->
                new FulfillmentIntegrationEnvelope("message-1", "tenant-a",
                        FulfillmentEventSource.WAREHOUSE, "logistics.shipment-progress.v1", 1,
                        "work-1", 1, "work-progress", 1, "correlation-1", "cause-1",
                        Instant.parse("2026-12-29T00:00:00Z"), "{}"));
    }

    private static FulfillmentIntegrationEnvelope event(String messageId, long sequence,
                                                         long aggregateVersion, String payload) {
        return new FulfillmentIntegrationEnvelope(messageId, "tenant-a", FulfillmentEventSource.WAREHOUSE,
                "warehouse.work-progress.v1", 1, "work-1", aggregateVersion, "work-progress", sequence,
                "correlation-1", "cause-1", Instant.parse("2026-12-29T00:00:00Z"), payload);
    }

    private static FulfillmentExternalEventCursor cursor(FulfillmentIntegrationEnvelope event) {
        var decision = new FulfillmentExternalEventSequencer().evaluate(event, Optional.empty());
        return new FulfillmentExternalEventCursor(event.tenantId(), event.source(), event.sourceAggregateId(),
                event.sourceStreamId(), event.sourceStreamSequence(), event.messageId(), decision.eventFingerprint());
    }
}

package tech.kayys.numou.fulfillment.application;

/** Deterministic result of evaluating an inbound source revision against its cursor. */
public enum FulfillmentExternalEventDisposition {
    APPLY,
    DUPLICATE,
    STALE,
    GAP,
    CONFLICT
}

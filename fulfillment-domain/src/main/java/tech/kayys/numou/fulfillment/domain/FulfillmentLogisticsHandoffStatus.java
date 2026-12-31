package tech.kayys.numou.fulfillment.domain;

/** Lifecycle of a Logistics handoff projection; shipment execution remains Logistics-owned. */
public enum FulfillmentLogisticsHandoffStatus {
    REQUESTED,
    ACCEPTED,
    IN_TRANSIT,
    DELIVERED,
    FAILED,
    CANCELLED
}

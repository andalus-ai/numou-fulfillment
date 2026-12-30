package tech.kayys.numou.fulfillment.application;

/** Logistics-owned shipment lifecycle events projected into Fulfillment coordination. */
public enum LogisticsShipmentEventType {
    ACCEPTED,
    IN_TRANSIT,
    DELIVERED,
    FAILED
}

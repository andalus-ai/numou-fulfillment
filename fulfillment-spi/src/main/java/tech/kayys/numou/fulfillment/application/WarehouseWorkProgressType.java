package tech.kayys.numou.fulfillment.application;

/** Warehouse-originated physical progress; Warehouse remains authoritative for execution. */
public enum WarehouseWorkProgressType {
    PICKED,
    PACKED,
    STAGED
}

package tech.kayys.numou.fulfillment.integration.inventory;

import org.junit.jupiter.api.Test;
import tech.kayys.numou.inventory.application.TenantScopedInventoryService;
import tech.kayys.numou.inventory.domain.reservation.InventoryReservation;
import tech.kayys.numou.inventory.domain.reservation.ReservationStatus;
import tech.kayys.numou.inventory.spi.InventoryRepository;
import tech.kayys.numou.inventory.spi.TenantInventoryRepositoryProvider;

import java.lang.reflect.Proxy;
import java.math.BigDecimal;
import java.time.Instant;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.*;

class TenantScopedInventoryReservationGatewayTest {

    @Test
    void reserveCanBeRecoveredAndReleasedThroughTenantScopedInventoryApi() {
        Map<String, InventoryReservation> reservations = new HashMap<>();
        AtomicReference<String> resolvedTenant = new AtomicReference<>();
        InventoryRepository repository = repository(reservations);
        TenantInventoryRepositoryProvider provider = tenant -> {
            resolvedTenant.set(tenant);
            return repository;
        };
        TenantScopedInventoryReservationGateway gateway =
                new TenantScopedInventoryReservationGateway(new TenantScopedInventoryService(provider));

        String reservationId = gateway.reserve(
                "tenant-a", "item-1", "warehouse-1", new BigDecimal("3"),
                "EA", "fulfillment-42", Instant.now().plusSeconds(600), "reserve-42"
        );

        assertEquals("tenant-a", resolvedTenant.get());
        assertNotNull(reservationId);
        assertEquals(Optional.of(reservationId),
                gateway.findReservationIdByCommandKey("tenant-a", "reserve-42"));

        gateway.release("tenant-a", reservationId, "release-42");
        gateway.release("tenant-a", reservationId, "release-42");

        assertEquals(ReservationStatus.RELEASED, reservations.values().stream()
                .filter(value -> value.id().value().equals(reservationId))
                .findFirst().orElseThrow().status());
    }

    @Test
    void identicalCommandKeysRemainIsolatedAcrossTenants() {
        Map<String, InventoryReservation> reservations = new HashMap<>();
        InventoryRepository repository = repository(reservations);
        TenantScopedInventoryReservationGateway gateway =
                new TenantScopedInventoryReservationGateway(new TenantScopedInventoryService(tenant -> repository));

        String tenantAReservation = gateway.reserve(
                "tenant-a", "item-1", "warehouse-1", BigDecimal.ONE,
                "EA", "fulfillment-tenant-a", null, "same-command"
        );
        String tenantBReservation = gateway.reserve(
                "tenant-b", "item-1", "warehouse-1", BigDecimal.ONE,
                "EA", "fulfillment-tenant-b", null, "same-command"
        );

        assertNotEquals(tenantAReservation, tenantBReservation);
        assertEquals(Optional.of(tenantAReservation),
                gateway.findReservationIdByCommandKey("tenant-a", "same-command"));
        assertEquals(Optional.of(tenantBReservation),
                gateway.findReservationIdByCommandKey("tenant-b", "same-command"));
    }

    @Test
    void releaseCommandKeyIsBoundToOneReservation() {
        Map<String, InventoryReservation> reservations = new HashMap<>();
        TenantScopedInventoryReservationGateway gateway =
                new TenantScopedInventoryReservationGateway(new TenantScopedInventoryService(
                        tenant -> repository(reservations)));

        String first = gateway.reserve("tenant-a", "item-1", "warehouse-1", BigDecimal.ONE,
                "EA", "line-1", null, "reserve-1");
        String second = gateway.reserve("tenant-a", "item-1", "warehouse-1", BigDecimal.ONE,
                "EA", "line-2", null, "reserve-2");

        gateway.release("tenant-a", first, "release-shared");
        assertThrows(IllegalArgumentException.class,
                () -> gateway.release("tenant-a", second, "release-shared"));
        assertEquals(ReservationStatus.RELEASED, reservations.values().stream()
                .filter(value -> value.id().value().equals(first)).findFirst().orElseThrow().status());
        assertEquals(ReservationStatus.ACTIVE, reservations.values().stream()
                .filter(value -> value.id().value().equals(second)).findFirst().orElseThrow().status());
    }

    @Test
    void rejectsBlankTenantAndCommandKeysBeforeCallingInventory() {
        TenantScopedInventoryReservationGateway gateway =
                new TenantScopedInventoryReservationGateway(new TenantScopedInventoryService(tenant -> {
                    throw new AssertionError("Inventory provider must not be called for invalid input");
                }));

        assertThrows(IllegalArgumentException.class, () -> gateway.findReservationIdByCommandKey(" ", "key"));
        assertThrows(IllegalArgumentException.class, () -> gateway.findReservationIdByCommandKey("tenant-a", " "));
    }

    private static InventoryRepository repository(Map<String, InventoryReservation> reservations) {
        Map<String, String> releaseCommands = new HashMap<>();
        return (InventoryRepository) Proxy.newProxyInstance(
                InventoryRepository.class.getClassLoader(),
                new Class<?>[]{InventoryRepository.class},
                (proxy, method, args) -> switch (method.getName()) {
                    case "reserveIfAvailable" -> {
                        InventoryReservation candidate = (InventoryReservation) args[1];
                        InventoryReservation existing = reservations.get(commandKey(args[0]));
                        if (existing != null) {
                            if (!samePayload(existing, candidate)) {
                                throw new IllegalStateException("Idempotency key reused with a different payload");
                            }
                            yield existing;
                        }
                        reservations.put(commandKey(args[0]), candidate);
                        yield candidate;
                    }
                    case "findReservationByCommandKey" -> {
                        String id = commandKey(args[0]);
                        yield Optional.ofNullable(reservations.get(id));
                    }
                    case "findReservation" -> reservations.values().stream()
                            .filter(value -> value.id().equals(args[0]))
                            .findFirst().orElseThrow();
                    case "updateReservation" -> {
                        InventoryReservation updated = (InventoryReservation) args[0];
                        String command = reservations.entrySet().stream()
                                .filter(entry -> entry.getValue().id().equals(updated.id()))
                                .map(Map.Entry::getKey).findFirst().orElseThrow();
                        reservations.put(command, updated);
                        yield updated;
                    }
                    case "releaseReservationIfActive" -> {
                        String command = args[0].toString();
                        String reservationId = ((tech.kayys.numou.inventory.domain.reservation.ReservationId) args[1]).value();
                        String prior = releaseCommands.get(command);
                        if (prior != null && !prior.equals(reservationId)) {
                            throw new IllegalArgumentException("Idempotency key payload mismatch: reservation differs");
                        }
                        Map.Entry<String, InventoryReservation> entry = reservations.entrySet().stream()
                                .filter(value -> value.getValue().id().value().equals(reservationId))
                                .findFirst().orElseThrow();
                        InventoryReservation current = entry.getValue();
                        if (current.status() == ReservationStatus.ACTIVE) {
                            current = current.release();
                            reservations.put(entry.getKey(), current);
                        } else if (current.status() != ReservationStatus.RELEASED
                                && current.status() != ReservationStatus.EXPIRED) {
                            throw new IllegalStateException("Reservation cannot be released from " + current.status());
                        }
                        releaseCommands.putIfAbsent(command, reservationId);
                        yield current;
                    }
                    case "findReservations", "findByItemAndWarehouse", "findByItem" -> List.of();
                    case "toString" -> "TestInventoryRepository";
                    case "hashCode" -> System.identityHashCode(proxy);
                    case "equals" -> proxy == args[0];
                    default -> null;
                }
        );
    }

    private static String commandKey(Object key) {
        return key.toString();
    }

    private static boolean samePayload(InventoryReservation left, InventoryReservation right) {
        return left.tenantId().equals(right.tenantId())
                && left.itemId().equals(right.itemId())
                && left.warehouseId().equals(right.warehouseId())
                && left.quantity().compareTo(right.quantity()) == 0
                && left.uom().equals(right.uom())
                && left.sourceReference().equals(right.sourceReference());
    }
}

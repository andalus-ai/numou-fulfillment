package tech.kayys.numou.fulfillment.application;

import org.junit.jupiter.api.Test;

import java.time.Clock;
import java.time.Instant;
import java.time.ZoneOffset;
import java.util.concurrent.atomic.AtomicBoolean;

import static org.junit.jupiter.api.Assertions.*;

class FulfillmentOutboxHealthServiceTest {
    @Test
    void authorizesBeforeReadingTenantHealth() {
        AtomicBoolean read = new AtomicBoolean();
        FulfillmentOutboxHealthRepository repository = (tenant, at) -> {
            read.set(true);
            return new FulfillmentOutboxHealthSnapshot(tenant, at, 0, 0, 0, 0, 0, 0,
                    java.time.Duration.ZERO, java.time.Duration.ZERO);
        };
        FulfillmentOutboxHealthAuthorizer authorizer = (tenant, principal) -> {
            throw new SecurityException("not allowed");
        };
        var service = new FulfillmentOutboxHealthService(repository, authorizer,
                Clock.fixed(Instant.parse("2027-01-01T00:00:00Z"), ZoneOffset.UTC));
        assertThrows(SecurityException.class, () -> service.snapshot("tenant-a", "user-1"));
        assertFalse(read.get());
    }

    @Test
    void rejectsInvalidTenantAndPrincipalBeforeCallingPorts() {
        var service = new FulfillmentOutboxHealthService((tenant, at) -> {
            fail("repository must not be called");
            return null;
        }, (tenant, principal) -> fail("authorizer must not be called"),
                Clock.systemUTC());
        assertThrows(IllegalArgumentException.class, () -> service.snapshot(" ", "user"));
        assertThrows(IllegalArgumentException.class, () -> service.snapshot("tenant", " "));
    }
}

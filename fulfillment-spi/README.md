# Fulfillment SPI

Public outbound ports and contracts used by the application layer. Implementations belong in concrete adapters, not in this module.

Contracts must be tenant-scoped, versioned where externally observable, idempotent where retried, and independent of concrete transport or persistence technology.

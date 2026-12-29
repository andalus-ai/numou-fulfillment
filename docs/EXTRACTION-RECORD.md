# Extraction Record

## Source and target

- Source repository: [andalus-ai/numou-supply-chain](https://github.com/andalus-ai/numou-supply-chain)
- Source module: `fulfillment/`
- Source ref: `feat/fulfillment-extraction-foundation`
- Source head at migration: `f77d2a5dc87ede4e5159f57639d4e1a8ee7261c6`
- Target repository: [andalus-ai/numou-fulfillment](https://github.com/andalus-ai/numou-fulfillment)
- Target branch: `feat/standalone-fulfillment-extraction`

## Migrated source

The existing domain, SPI, application and test files were copied into a standalone Maven reactor. Java package names and artifact coordinates were retained where practical; module paths were re-rooted from `fulfillment/<module>` to repository-root modules.

| Target module | Source responsibility |
|---|---|
| `fulfillment-domain` | Aggregate, line, ID, status and domain tests |
| `fulfillment-spi` | Persistence, inventory reservation, command idempotency, outbox and saga contracts |
| `fulfillment-application` | Application service, allocation coordinator and application tests |

The source module's new SPI boundary is defined by Supply Chain PR [#8](https://github.com/andalus-ai/numou-supply-chain/pull/8). That PR must be merged or its equivalent changes otherwise accepted before the source repository is refactored to consume this repository.

## Migration guarantees

- No source files have been deleted from `numou-supply-chain`.
- No production adapter or database implementation has been invented during the copy.
- Existing Java package names and business behavior are preserved in this first migration pass.
- Target Maven parent now resolves through the published Numou Core `numou-framework` parent artifact, not a sibling monorepo relative path.
- Standalone CI bootstraps the shared parent and Core framework POM before verifying this reactor.

## Follow-up

The current aggregate includes picked/packed quantity and shipment/delivery lifecycle state. The architecture documentation explicitly records this as a boundary-hardening task: Warehouse must own physical execution and Logistics must own shipment/delivery records. Do not remove or reinterpret these fields without a migration plan and compatibility tests.

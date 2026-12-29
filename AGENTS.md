# Agent guidance

This repository owns the industry-neutral Numou Fulfillment bounded context.

## Required reading
- `docs/MODULE-CATALOG.md` for module ownership and dependency rules.
- `docs/ARCHITECTURE.md` for domain boundaries and integration principles.
- `docs/ROADMAP.md` for planned work; verify implementation and CI before claiming completion.
- Relevant module README, SPI, domain, application, adapters and tests before changing behavior.

## Change policy
- Keep domain code framework- and persistence-neutral.
- Keep I/O behind explicit SPI ports and adapters.
- Reuse canonical Numou Foundation, tenant, identity, unit-of-measure, audit and event contracts; do not create competing primitives.
- Preserve tenant isolation, idempotency, optimistic concurrency, durable outbox and recoverable saga semantics.
- Do not own commercial orders, stock ledger/reservations, physical warehouse tasks, shipment records or financial settlement.
- Add regression and contract tests for changed invariants; add PostgreSQL integration tests for database-specific behavior.
- Avoid empty placeholder modules and unrelated refactors.
- Never claim tests passed unless actually executed.
- Use feature branches and pull requests; do not commit implementation changes directly to `main`.

Keep this file concise. Detailed architecture belongs in `docs/`.

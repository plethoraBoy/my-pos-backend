# Embedded backend implementation tasks

- [ ] Extract service routers behind library interfaces without changing standalone behavior.
- [ ] Add in-process router tests for health, public authentication routes, and protected API routes.
- [ ] Establish the shared application/service boundary needed for Postgres and SQLite stores.
- [ ] Implement POS-critical SQLite-backed routes and transactional outbox writes.
- [ ] Add authenticated cloud upload and durable inbound-feed contracts.
- [ ] Integrate the embedded router and lifecycle into the Tauri host.
- [ ] Build and verify the Windows x64 installer, including offline and restart scenarios.

## Checkpoint: API extraction

- [ ] Extracted services pass their existing tests.
- [ ] Existing standalone service targets still compile.
- [ ] New library router tests pass.

## Checkpoint: Single-process desktop

- [ ] Desktop app starts Axum in its own process and reports readiness accurately.
- [ ] POS operations work with the cloud disconnected.
- [ ] No service-role or PostgreSQL service credential is present in the package.

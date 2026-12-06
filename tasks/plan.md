# Plan: Embed Skyview POS Backend in Tauri

## Overview

Build the Windows Tauri application so the frontend, local Axum API, SQLite database, and sync worker ship in one desktop application. Preserve the current API paths and business rules. Keep privileged Supabase/PostgreSQL credentials on a trusted server; never package them in the desktop executable.

## Architecture findings

- The backend workspace currently contains a gateway plus twelve Axum service executables. Each service owns a private router builder in `src/main.rs`.
- Service handlers use SQLx `PgPool`; the desktop uses rusqlite and currently stores app state, local orders, and outbox records. The databases are not interchangeable.
- The API gateway authenticates requests and proxies to service ports 8001–8012. Starting only the gateway will not provide the API.
- The desktop therefore needs a SQLite-backed embedded API for local operations. Cloud synchronization must use an authenticated sync contract; direct Supabase service credentials cannot ship in the desktop executable.

## Implementation slices

1. **Extract service interfaces.** Separate route construction and service logic from process startup while keeping existing service binaries and contracts working.
2. **Define the embedded API boundary.** Compose local routes in one Axum router, preserve authentication and authorization, and add request/response contract checks.
3. **Add SQLite-backed application services.** Port the POS-critical entities and transactions to local SQLite, with migrations and transactional outbox writes.
4. **Add a protected cloud sync contract.** Provide idempotent upload and durable download feed endpoints without exposing privileged database credentials to desktop clients.
5. **Start the embedded API from Tauri.** Bind to loopback on an available port, await readiness, pass the endpoint through the desktop bridge, and stop workers/server cleanly.
6. **Package and verify.** Build the Windows x64 installer and verify startup, offline transactions, sync recovery, and upgrade data preservation.

## Acceptance checkpoints

- A Tauri test can start the composed router in-process and reach its health route.
- POS-critical writes use SQLite when the network is unavailable and atomically create outbox events.
- The desktop package contains no PostgreSQL service credential or service-role key.
- The installed app starts the local API itself; no separate backend process is required.
- Existing web/server service binaries continue to build and retain their API paths.

## Risks

- Existing SQL is PostgreSQL-specific and cannot be reused unchanged with rusqlite.
- Full API parity requires a deliberate entity-by-entity migration; returning success from placeholder handlers is not acceptable.
- Live Supabase sync requires an authorized server-side feed contract and deployment configuration.
- Source builds need both sibling repositories available until the projects are consolidated or the backend library is versioned.

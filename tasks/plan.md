# Plan: Online-First Embedded Tauri Backend

## Overview

Build the Windows Tauri application so the frontend, Axum API, SQLite cache, retry queue, and diagnostics ship in one application process. Supabase Auth and PostgreSQL are authoritative for cloud business data. The desktop uses the publishable key plus the signed-in user's JWT through HTTPS; no service-role or database credential ships in the executable.

## Architecture findings

- The backend workspace currently contains a gateway plus twelve Axum service executables. Their handlers use SQLx `PgPool` with server credentials and cannot be linked into a customer desktop build unchanged.
- The desktop already has Tauri, rusqlite, keyring storage, an outbound queue, a cloud-feed client, and a sync center. Its API bridge still targets a separate gateway.
- The audited Supabase project has RLS enabled but no policies, broad `anon`/`authenticated` table grants, and a custom `public.User`/JWT identity system. Direct client access must remain disabled until least-privilege grants, per-table policies, and authenticated CRUD tests exist.
- `public.User` does not currently map to `auth.users.id`; switching desktop login to Supabase Auth requires a deliberate account-linking and password transition.
- The cloud schema lacks a durable change feed. Realtime alone cannot provide a resumable download cursor; the online-first plan must either add a safe feed/RPC or explicitly rely on table-specific polling with version checkpoints.

## Implementation slices

1. **Define safe Supabase access.** Map authenticated Supabase users to restaurant users, then add deny-by-default grants, tenant/branch RLS policies, and SQL tests. Do not apply the migration to production without owner approval.
2. **Implement the embedded Rust Supabase client.** Use HTTPS Auth and PostgREST with a publishable key and request-scoped user JWT. Store rotating refresh tokens in Windows Credential Manager; never embed privileged keys.
3. **Expose the desktop API in Axum.** Preserve frontend API contracts for implemented routes, apply validation and authorization, use RPCs for atomic multi-table operations, and add contract tests.
4. **Use SQLite for cache and recovery.** Cache confirmed cloud reads, queue only policy-approved writes, persist idempotency keys and retry history, and never label queued payments as completed.
5. **Start Axum from Tauri.** Bind loopback on an available port, await health readiness, pass the endpoint through the bridge, and stop the server/workers cleanly.
6. **Connect Supabase Realtime and monitoring.** Subscribe only after auth, deduplicate subscriptions, reconnect with bounded retry, and derive displayed status from actual probes/events.
7. **Package and verify.** Build Windows x64 and verify auth, RLS allow/deny cases, offline queue recovery, Realtime recovery, upgrade data preservation, and no backend sidecar.

## Acceptance checkpoints

- Tauri starts Axum in-process and the frontend reaches it through the secure desktop bridge.
- Supabase sign-in, refresh, and a least-privilege table request use a publishable key plus user JWT.
- Database tests prove tenant/branch access and cross-tenant denial before any client-role data access is enabled.
- Cache/queue state survives app restart; server-confirmed and locally queued outcomes remain distinct.
- The package contains no PostgreSQL URL, service-role key, or separate backend executable.
- Existing web deployment and service binaries keep their existing contracts.

## Risks

- A publishable key is safe only after least-privilege grants and correct RLS policies are in place; the live project currently has neither.
- Existing Supabase Auth users may not exist for the custom `public.User` accounts; account linking/password reset needs a migration plan.
- Existing endpoint handlers use SQL, transactions, and joins that PostgREST does not automatically reproduce; preserve semantics with table-specific queries and trusted RPC functions.
- Atomic payment/order operations require database functions or another transaction-safe design; separate REST writes are not equivalent to a database transaction.
- A durable inbound cursor/feed is missing from the cloud schema; Realtime events alone are not a durable replay log.
- Production schema changes need Supabase owner review and a staging project before application.
- Source builds need both sibling repositories until they are consolidated or the embedded library is versioned.

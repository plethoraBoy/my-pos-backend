# Online-first embedded backend tasks

- [ ] Define and test Supabase Auth account mapping for existing `public.User` records.
- [ ] Revoke broad client-role table grants and write least-privilege grants/RLS policies for the desktop's exposed tables.
- [ ] Add pgTAP allow/deny tests for authentication, tenant isolation, branch isolation, and sensitive columns.
- [ ] Implement Rust Supabase Auth and PostgREST client using publishable key + user JWT.
- [ ] Implement Tauri Axum lifecycle: dynamic loopback port, readiness, frontend bridge, graceful shutdown.
- [ ] Preserve desktop API contracts for login/profile/catalog/order flows using Supabase APIs and transaction-safe RPCs.
- [ ] Define the durable inbound change strategy and Realtime subscription lifecycle.
- [ ] Keep SQLite cache and eligible operation recovery durable without misreporting cloud confirmation.
- [ ] Add actual telemetry and functional Cloud Sync Center actions for Supabase health, cache, and queue.
- [ ] Build and verify Windows x64 package; test that no service-role key or separate backend process is required.

## Checkpoint: Supabase access security

- [ ] No client-role data access works before the planned policies are applied.
- [ ] Signed-in users can access only authorized tenant/branch rows.
- [ ] Cross-tenant, cross-branch, anon, and sensitive-column reads are denied.
- [ ] Auth and RLS tests run against a disposable local/staging Supabase project.

## Checkpoint: Single-process desktop

- [ ] Desktop app starts Axum inside Tauri and reports readiness accurately.
- [ ] Frontend calls reach the embedded API without a manually started localhost service.
- [ ] Internet loss is reported accurately; eligible queued work survives restart.
- [ ] The package contains no service-role/PostgreSQL credential and no backend sidecar.

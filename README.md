# Skyview POS backend — Rust Axum microservices

Independent Axum services behind one API gateway. PostgreSQL/Supabase via SQLx.
The former monolith has been removed; its migrations are preserved in `migrations/`.

## Layout

```
crates/     shared libraries (auth, common, config, contracts, observability)
services/   api-gateway + 12 independently deployable services
migrations/ versioned SQL, preserved from the monolith and extended
docs/       architecture, mapping, deployment and migration status
scripts/    local development helpers
```

## Ports

| Service | Port |
|---|---:|
| api-gateway | 8000 |
| identity | 8001 |
| orders | 8002 |
| catalog | 8003 |
| kitchen | 8004 |
| payments | 8005 |
| billing | 8006 |
| inventory | 8007 |
| restaurant | 8008 |
| customers | 8009 |
| reporting | 8010 |
| notifications | 8011 |
| platform | 8012 |

## Frontend configuration

```
NEXT_PUBLIC_API_BASE_URL=http://localhost:8000/api/v1
```

Every client (web, React Native, Electron) uses the gateway as the single public
backend entry point. Internal service URLs are configured with `SERVICE_<NAME>_URL`.

## Build and test

```bash
cargo fmt --all -- --check
cargo check --workspace --all-targets
cargo test --workspace
cargo clippy --workspace --all-targets -- -D warnings
cargo build --workspace --release

# one service only
cargo build -p skyview-orders-service --release
```

## Run

```bash
# database connection (session pooler; one connection per service)
DATABASE_URL=postgresql://... JWT_SECRET=... JWT_REFRESH_SECRET=... \
  cargo run -p skyview-identity-service     # :8001

# gateway
JWT_SECRET=... \
  SERVICE_IDENTITY_URL=http://127.0.0.1:8001 \
  SERVICE_ORDERS_URL=http://127.0.0.1:8002 \
  EXTRACTED_SERVICES=catalog,identity,orders,kitchen,payments,billing,inventory,restaurant,customers,reporting,notifications,platform \
  cargo run -p skyview-api-gateway          # :8000
```

`GET /health` and `GET /ready` exist on every service and on the gateway.

## Migrations

- Apply versioned files in `migrations/` manually in a safe environment.
- Never reset or truncate production data.
- The current live database already has 001–008 applied.

## API paths

Services expose `/api/v1/<module>`. The gateway also accepts the browser's
`/api/<module>` form and forwards it to the same handler, so no second backend
or rewrite layer is needed. Both forms require the same JWT.

## Notes

The monolith and its `LEGACY_BACKEND_URL` / `EXTRACTED_SERVICES` fallback have
been removed; there is no hidden monolith route. See `docs/microservices/` for
the architecture and ownership map; where older documents in that folder
still describe the fallback, this README and the source are authoritative.


## Platform and tenant administration API

The platform service is a protected control plane. It verifies the bearer access
token itself and applies separate platform and tenant scopes.

- Platform administration: `/api/v1/platform/overview`, `/api/v1/platform/admins`,
  and `/api/v1/platform/feature-flags`.
- Tenant administration: `/api/v1/tenant/me`, `/api/v1/tenant/me/overview`,
  `/api/v1/tenant/me/admins`, and `/api/v1/tenant/me/features`.
- Platform tenant operations: tenant membership, status, and feature overrides
  under `/api/v1/tenants/:id`.

Apply `migrations/009_platform_tenant_governance.sql` after migration 008.
Platform Owner and Platform Admin can manage global tenants and plans.
Platform Support Admin receives read-only platform visibility. Tenant membership
is scoped to the tenant and linked branch set; it does not grant platform-wide
administration.

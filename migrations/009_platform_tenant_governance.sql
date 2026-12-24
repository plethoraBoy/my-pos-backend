-- 009_platform_tenant_governance.sql
-- Additive tenant ownership, branch membership, platform feature flags and role seeds.
-- Apply manually after migrations 001-008. No existing operational data is removed.

ALTER TABLE "Tenant" ADD COLUMN IF NOT EXISTS "restaurantId" TEXT;

CREATE TABLE IF NOT EXISTS "TenantBranch" (
    id TEXT NOT NULL PRIMARY KEY,
    "tenantId" TEXT NOT NULL,
    "branchId" TEXT NOT NULL,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS "Tenant_slug_key" ON "Tenant"(slug);
CREATE UNIQUE INDEX IF NOT EXISTS "TenantBranch_tenantId_branchId_key"
    ON "TenantBranch"("tenantId","branchId");
CREATE INDEX IF NOT EXISTS "TenantBranch_branchId_idx" ON "TenantBranch"("branchId");

CREATE TABLE IF NOT EXISTS "TenantUser" (
    id TEXT NOT NULL PRIMARY KEY,
    "tenantId" TEXT NOT NULL,
    "userId" TEXT NOT NULL,
    role TEXT NOT NULL DEFAULT 'STAFF',
    active BOOLEAN NOT NULL DEFAULT true,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE UNIQUE INDEX IF NOT EXISTS "TenantUser_tenantId_userId_key"
    ON "TenantUser"("tenantId","userId");
CREATE INDEX IF NOT EXISTS "TenantUser_userId_active_idx"
    ON "TenantUser"("userId",active);

CREATE TABLE IF NOT EXISTS "PlatformFeatureFlag" (
    id TEXT NOT NULL PRIMARY KEY,
    key TEXT NOT NULL UNIQUE,
    description TEXT,
    enabled BOOLEAN NOT NULL DEFAULT false,
    "killSwitch" BOOLEAN NOT NULL DEFAULT false,
    "rolloutPercentage" INTEGER NOT NULL DEFAULT 100 CHECK ("rolloutPercentage" BETWEEN 0 AND 100),
    "scheduledAt" TIMESTAMP(3),
    "createdById" TEXT,
    "updatedById" TEXT,
    "createdAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP,
    "updatedAt" TIMESTAMP(3) NOT NULL DEFAULT CURRENT_TIMESTAMP
);
CREATE INDEX IF NOT EXISTS "PlatformFeatureFlag_enabled_idx"
    ON "PlatformFeatureFlag"(enabled);

-- Add the distinct provider roles without changing existing role assignments.
INSERT INTO "Role" (id,name,description,"createdAt","updatedAt") VALUES
    ('role-platform-owner','Platform Owner','POS provider owner with full platform governance',NOW(),NOW()),
    ('role-platform-admin','Platform Admin','Platform operations administrator',NOW(),NOW()),
    ('role-platform-support-admin','Platform Support Admin','Read-only platform support administrator',NOW(),NOW()),
    ('role-tenant-admin','Tenant Admin','Administrator for one restaurant tenant',NOW(),NOW())
ON CONFLICT DO NOTHING;

-- Keep provider roles separate from restaurant-operation permissions.
INSERT INTO "Permission" (id,"key",label) VALUES
    ('perm-platform-view','platform.view','View platform control plane'),
    ('perm-platform-manage','platform.manage','Manage platform control plane'),
    ('perm-platform-tenants','platform.tenants.manage','Manage tenants and subscriptions'),
    ('perm-platform-features','platform.features.manage','Manage feature flags and entitlements'),
    ('perm-platform-admins','platform.admins.manage','Manage platform administrators'),
    ('perm-platform-audit','platform.audit.view','View platform audit history')
ON CONFLICT ("key") DO NOTHING;

INSERT INTO "RolePermission" ("roleId","permissionId")
SELECT role_row.id,p.id
FROM "Role" role_row CROSS JOIN "Permission" p
WHERE lower(role_row.name)='platform owner' AND p."key" LIKE 'platform.%'
ON CONFLICT ("roleId","permissionId") DO NOTHING;

INSERT INTO "RolePermission" ("roleId","permissionId")
SELECT role_row.id,p.id
FROM "Role" role_row CROSS JOIN "Permission" p
WHERE lower(role_row.name)='platform admin'
  AND p."key" IN ('platform.view','platform.manage','platform.tenants.manage','platform.features.manage','platform.audit.view')
ON CONFLICT ("roleId","permissionId") DO NOTHING;

INSERT INTO "RolePermission" ("roleId","permissionId")
SELECT role_row.id,p.id
FROM "Role" role_row CROSS JOIN "Permission" p
WHERE lower(role_row.name)='platform support admin'
  AND p."key" IN ('platform.view','platform.audit.view')
ON CONFLICT ("roleId","permissionId") DO NOTHING;

-- Tenant Admin starts with the established Restaurant Owner permission set.
INSERT INTO "RolePermission" ("roleId","permissionId")
SELECT tenant_role.id,rp."permissionId"
FROM "Role" tenant_role CROSS JOIN "RolePermission" rp
WHERE lower(tenant_role.name)='tenant admin' AND rp."roleId"='role-owner'
ON CONFLICT ("roleId","permissionId") DO NOTHING;

-- Backfill known one-restaurant tenants by exact restaurant name, plus the
-- existing Skyview demo slug. No cross-tenant branch inference is performed.
UPDATE "Tenant" t
SET "restaurantId"=r.id
FROM "Restaurant" r
WHERE t."restaurantId" IS NULL
  AND (
    lower(trim(t.name))=lower(trim(r.name))
    OR (lower(t.slug)='skyview' AND r.id='restaurant-skyview')
  );

INSERT INTO "TenantBranch" (id,"tenantId","branchId","createdAt")
SELECT 'tenant-branch-'||t.id||'-'||b.id,t.id,b.id,NOW()
FROM "Tenant" t
JOIN "Branch" b ON b."restaurantId"=t."restaurantId"
WHERE t."restaurantId" IS NOT NULL
ON CONFLICT ("tenantId","branchId") DO NOTHING;

-- Link already assigned users only to the tenant that owns their current branch.
INSERT INTO "TenantUser" (id,"tenantId","userId",role,active,"createdAt","updatedAt")
SELECT 'tenant-user-'||t.id||'-'||u.id,t.id,u.id,
       CASE
         WHEN lower(r.name) IN ('restaurant owner','tenant admin') THEN 'OWNER'
         WHEN lower(r.name) IN ('branch manager','restaurant admin') THEN 'ADMIN'
         ELSE 'STAFF'
       END,
       u.active,NOW(),NOW()
FROM "Tenant" t
JOIN "TenantBranch" tb ON tb."tenantId"=t.id
JOIN "User" u ON u."branchId"=tb."branchId" AND u."deletedAt" IS NULL
JOIN "Role" r ON r.id=u."roleId"
ON CONFLICT ("tenantId","userId") DO NOTHING;

UPDATE "Tenant" t
SET "ownerUserId"=(
    SELECT tu."userId" FROM "TenantUser" tu
    WHERE tu."tenantId"=t.id AND tu.role='OWNER' AND tu.active=true
    ORDER BY tu."createdAt" ASC LIMIT 1
)
WHERE t."ownerUserId" IS NULL
  AND EXISTS(SELECT 1 FROM "TenantUser" tu WHERE tu."tenantId"=t.id AND tu.role='OWNER' AND tu.active=true);

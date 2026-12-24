//! Versioned service routing contracts. No business logic lives here.

pub const API_PREFIX: &str = "/api/v1";

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ServiceRoute {
    pub prefix: &'static str,
    pub service: &'static str,
}

/// Longest prefix wins. These are the public v1 routes owned by each service.
pub const SERVICE_ROUTES: &[ServiceRoute] = &[
    ServiceRoute {
        prefix: "/api/v1/auth",
        service: "identity",
    },
    ServiceRoute {
        prefix: "/api/v1/users",
        service: "identity",
    },
    ServiceRoute {
        prefix: "/api/v1/roles",
        service: "identity",
    },
    ServiceRoute {
        prefix: "/api/v1/permissions",
        service: "identity",
    },
    ServiceRoute {
        prefix: "/api/v1/page-access",
        service: "platform",
    },
    ServiceRoute {
        prefix: "/api/v1/orders",
        service: "orders",
    },
    ServiceRoute {
        prefix: "/api/v1/pos-drafts",
        service: "orders",
    },
    ServiceRoute {
        prefix: "/api/v1/menu",
        service: "catalog",
    },
    ServiceRoute {
        prefix: "/api/v1/menu-items",
        service: "catalog",
    },
    ServiceRoute {
        prefix: "/api/v1/menu-csv",
        service: "catalog",
    },
    ServiceRoute {
        prefix: "/api/v1/categories",
        service: "catalog",
    },
    ServiceRoute {
        prefix: "/api/v1/products",
        service: "catalog",
    },
    ServiceRoute {
        prefix: "/api/v1/variants",
        service: "catalog",
    },
    ServiceRoute {
        prefix: "/api/v1/modifiers",
        service: "catalog",
    },
    ServiceRoute {
        prefix: "/api/v1/recipes",
        service: "catalog",
    },
    ServiceRoute {
        prefix: "/api/v1/kitchen",
        service: "kitchen",
    },
    ServiceRoute {
        prefix: "/api/v1/kot",
        service: "kitchen",
    },
    ServiceRoute {
        prefix: "/api/v1/kitchen-stations",
        service: "kitchen",
    },
    ServiceRoute {
        prefix: "/api/v1/payments/tax-configs",
        service: "billing",
    },
    ServiceRoute {
        prefix: "/api/v1/payments",
        service: "payments",
    },
    ServiceRoute {
        prefix: "/api/v1/invoices",
        service: "billing",
    },
    ServiceRoute {
        prefix: "/api/v1/billing",
        service: "billing",
    },
    ServiceRoute {
        prefix: "/api/v1/taxes",
        service: "billing",
    },
    ServiceRoute {
        prefix: "/api/v1/ingredients",
        service: "inventory",
    },
    ServiceRoute {
        prefix: "/api/v1/inventory",
        service: "inventory",
    },
    ServiceRoute {
        prefix: "/api/v1/suppliers",
        service: "inventory",
    },
    ServiceRoute {
        prefix: "/api/v1/waste",
        service: "inventory",
    },
    ServiceRoute {
        prefix: "/api/v1/purchase-orders",
        service: "inventory",
    },
    ServiceRoute {
        prefix: "/api/v1/branches",
        service: "restaurant",
    },
    ServiceRoute {
        prefix: "/api/v1/restaurants",
        service: "restaurant",
    },
    ServiceRoute {
        prefix: "/api/v1/floors",
        service: "restaurant",
    },
    ServiceRoute {
        prefix: "/api/v1/tables",
        service: "restaurant",
    },
    ServiceRoute {
        prefix: "/api/v1/reservations",
        service: "restaurant",
    },
    ServiceRoute {
        prefix: "/api/v1/settings",
        service: "restaurant",
    },
    ServiceRoute {
        prefix: "/api/v1/customers",
        service: "customers",
    },
    ServiceRoute {
        prefix: "/api/v1/loyalty",
        service: "customers",
    },
    ServiceRoute {
        prefix: "/api/v1/discounts",
        service: "customers",
    },
    ServiceRoute {
        prefix: "/api/v1/reports",
        service: "reporting",
    },
    ServiceRoute {
        prefix: "/api/v1/integrations/connections",
        service: "notifications",
    },
    ServiceRoute {
        prefix: "/api/v1/integrations/status",
        service: "notifications",
    },
    ServiceRoute {
        prefix: "/api/v1/integrations/logs",
        service: "notifications",
    },
    ServiceRoute {
        prefix: "/api/v1/notifications",
        service: "notifications",
    },
    ServiceRoute {
        prefix: "/api/v1/platform",
        service: "platform",
    },
    ServiceRoute {
        prefix: "/api/v1/tenant",
        service: "platform",
    },
    ServiceRoute {
        prefix: "/api/v1/plans",
        service: "platform",
    },
    ServiceRoute {
        prefix: "/api/v1/tenants",
        service: "platform",
    },
    ServiceRoute {
        prefix: "/api/v1/subscriptions",
        service: "platform",
    },
    ServiceRoute {
        prefix: "/api/v1/enterprise",
        service: "platform",
    },
    ServiceRoute {
        prefix: "/api/v1/automation",
        service: "platform",
    },
    ServiceRoute {
        prefix: "/api/v1/audit",
        service: "platform",
    },
];

pub fn resolve_service(path: &str) -> Option<&'static str> {
    SERVICE_ROUTES
        .iter()
        .filter(|route| path == route.prefix || path.starts_with(&format!("{}/", route.prefix)))
        .max_by_key(|route| route.prefix.len())
        .map(|route| route.service)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn resolves_longest_prefix() {
        assert_eq!(resolve_service("/api/v1/menu-items/123"), Some("catalog"));
        assert_eq!(resolve_service("/api/v1/kitchen/tickets"), Some("kitchen"));
        assert_eq!(resolve_service("/api/v1/audit"), Some("platform"));
        assert_eq!(resolve_service("/unknown"), None);
    }
}

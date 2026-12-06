use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::get,
    Json, Router,
};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use skyview_common::ApiError;
use sqlx::{PgPool, Row};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    pool: PgPool,
}

#[derive(Deserialize)]
struct OrderFilters {
    #[serde(default, alias = "branchId", alias = "branch_id")]
    branch_id: String,
    #[serde(default)]
    status: String,
    #[serde(default, alias = "orderType", alias = "order_type", alias = "type")]
    type_: String,
    #[serde(default)]
    search: String,
    #[serde(default)]
    from: String,
    #[serde(default)]
    to: String,
    #[serde(default = "default_page")]
    page: i64,
    #[serde(default = "default_page_size")]
    page_size: i64,
}

fn default_page() -> i64 {
    1
}
fn default_page_size() -> i64 {
    50
}

#[derive(Deserialize, Serialize)]
struct CreateOrder {
    #[serde(alias = "branch_id", alias = "branchId")]
    branch_id: String,
    #[serde(alias = "tableId", alias = "table_id")]
    table_id: Option<String>,
    #[serde(alias = "customerId", alias = "customer_id")]
    customer_id: Option<String>,
    #[serde(rename = "type", alias = "orderType", default)]
    type_: Option<String>,
    #[serde(default)]
    notes: Option<String>,
    #[serde(default)]
    discount: Option<f64>,
    #[serde(default, alias = "service_charge")]
    service_charge: Option<f64>,
    #[serde(default, alias = "delivery_charge")]
    delivery_charge: Option<f64>,
    items: Vec<CreateOrderItem>,
}

#[derive(Deserialize, Serialize)]
struct CreateOrderItem {
    #[serde(alias = "menu_item_id", alias = "menuItemId")]
    menu_item_id: String,
    #[serde(default, alias = "variant_name")]
    variant_name: Option<String>,
    quantity: i32,
    #[serde(default)]
    addons: Vec<CreateOrderAddon>,
    #[serde(default)]
    discount: Option<f64>,
    #[serde(default)]
    notes: Option<String>,
}

#[derive(Deserialize, Serialize)]
struct CreateOrderAddon {
    #[serde(default, alias = "addonName", alias = "addon_name")]
    name: Option<String>,
    #[serde(default)]
    price: f64,
    #[serde(default)]
    quantity: i32,
}

#[derive(Deserialize)]
struct StatusUpdate {
    status: String,
}

#[derive(Deserialize)]
struct TableRef {
    #[serde(alias = "tableId", alias = "table_id")]
    table_id: String,
}

#[derive(Deserialize)]
struct SplitDraft {
    #[serde(default)]
    percentage: Option<f64>,
    #[serde(alias = "amountMinor", alias = "amount_minor", default)]
    amount_minor: Option<i64>,
}

#[derive(Deserialize)]
struct CreateSplits {
    #[serde(default)]
    mode: String,
    splits: Vec<SplitDraft>,
}

#[derive(Deserialize)]
struct SettleSplit {
    method: String,
}

const ORDER_JSON: &str = r#"json_build_object(
    'id', o.id, 'orderNumber', o."orderNumber", 'type', o.type, 'status', o.status,
    'subtotal', o.subtotal::float8, 'discount', o.discount::float8, 'tax', o.tax::float8,
    'serviceCharge', o."serviceCharge"::float8, 'deliveryCharge', o."deliveryCharge"::float8,
    'total', o.total::float8,
    'tableId', o."tableId", 'customerId', o."customerId",
    'createdAt', o."createdAt",
    'table', CASE WHEN dt.id IS NULL THEN NULL ELSE json_build_object('id', dt.id, 'number', dt.number) END,
    'customer', CASE WHEN c.id IS NULL THEN NULL ELSE json_build_object('id', c.id, 'name', c.name, 'phone', c.phone) END,
    'payment', (SELECT CASE WHEN p.id IS NULL THEN NULL ELSE json_build_object('id', p.id, 'method', p.method, 'amount', p.amount::float8, 'status', p.status, 'createdAt', p."createdAt") END FROM "Payment" p WHERE p."orderId" = o.id ORDER BY p."createdAt" DESC LIMIT 1),
    'items', (SELECT COALESCE(json_agg(json_build_object(
        'id', oi.id, 'menuItemId', oi."menuItemId", 'quantity', oi.quantity,
        'unitPrice', oi."unitPrice"::float8, 'total', oi.total::float8, 'status', oi.status,
        'menuItem', json_build_object('name', mi.name)
    )), '[]'::json) FROM "OrderItem" oi LEFT JOIN "MenuItem" mi ON mi.id = oi."menuItemId"
      WHERE oi."orderId" = o.id)
)"#;

async fn caller_branch(pool: &PgPool, headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let user_id = headers
        .get("x-user-id")
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    if let Some(id) = user_id {
        sqlx::query_scalar(r#"SELECT "branchId" FROM "User" WHERE id = $1"#)
            .bind(id)
            .fetch_optional(pool)
            .await
            .map_err(|error| {
                tracing::error!(error = %error, "branch lookup failed");
                ApiError::Internal
            })
    } else {
        Ok(None)
    }
}

async fn order_stats(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(filters): Query<OrderFilters>,
) -> Result<Json<Value>, ApiError> {
    let caller = caller_branch(&state.pool, &headers).await?;
    let branch = if filters.branch_id.is_empty() {
        caller.unwrap_or_default()
    } else {
        filters.branch_id.clone()
    };
    let row = sqlx::query(
        r#"SELECT
            COUNT(*)::bigint AS total,
            COUNT(*) FILTER (WHERE status IN ('PENDING','ACCEPTED','PREPARING','READY','SERVED'))::bigint AS pending,
            COUNT(*) FILTER (WHERE status = 'COMPLETED')::bigint AS completed,
            COALESCE(SUM(total), 0)::float8 AS revenue,
            COUNT(*) FILTER (WHERE "createdAt"::date = CURRENT_DATE)::bigint AS today_total,
            COUNT(*) FILTER (WHERE "createdAt"::date = CURRENT_DATE AND status IN ('PENDING','ACCEPTED','PREPARING','READY','SERVED'))::bigint AS today_pending,
            COUNT(*) FILTER (WHERE "createdAt"::date = CURRENT_DATE AND status = 'COMPLETED')::bigint AS today_completed,
            COALESCE(SUM(total) FILTER (WHERE "createdAt"::date = CURRENT_DATE), 0)::float8 AS today_revenue,
            COUNT(*) FILTER (WHERE "createdAt"::date = CURRENT_DATE - INTERVAL '1 day')::bigint AS yesterday_total,
            COALESCE(SUM(total) FILTER (WHERE "createdAt"::date = CURRENT_DATE - INTERVAL '1 day'), 0)::float8 AS yesterday_revenue
           FROM "Order" WHERE "deletedAt" IS NULL AND ($1 = '' OR "branchId" = $1)"#,
    )
    .bind(&branch)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    use sqlx::Row;
    Ok(Json(json!({
        "total": row.get::<i64,_>("total"),
        "pending": row.get::<i64,_>("pending"),
        "completed": row.get::<i64,_>("completed"),
        "revenue": row.get::<f64,_>("revenue"),
        "today": {
            "total": row.get::<i64,_>("today_total"),
            "pending": row.get::<i64,_>("today_pending"),
            "completed": row.get::<i64,_>("today_completed"),
            "revenue": row.get::<f64,_>("today_revenue"),
        },
        "yesterday": {
            "total": row.get::<i64,_>("yesterday_total"),
            "revenue": row.get::<f64,_>("yesterday_revenue"),
        }
    })))
}

async fn list_orders(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(filters): Query<OrderFilters>,
) -> Result<Json<Value>, ApiError> {
    let caller = caller_branch(&state.pool, &headers).await?;
    let branch = if filters.branch_id.is_empty() {
        caller.unwrap_or_default()
    } else {
        filters.branch_id.clone()
    };
    let status = filters.status.clone();
    let type_ = filters.type_.clone();
    let search = filters.search.clone();
    let page = filters.page.max(1);
    let page_size = filters.page_size.clamp(1, 200);
    let offset = (page - 1) * page_size;
    let rows = sqlx::query(&format!(
        r#"SELECT {ORDER_JSON} AS value FROM "Order" o
           LEFT JOIN "DiningTable" dt ON dt.id = o."tableId"
           LEFT JOIN "Customer" c ON c.id = o."customerId"
           WHERE o."deletedAt" IS NULL
             AND ($1 = '' OR o."branchId" = $1)
             AND ($2 = '' OR o.status = $2)
             AND ($3 = '' OR o.type = $3)
             AND ($4 = '' OR o."orderNumber" ILIKE '%' || $4 || '%'
                  OR c.name ILIKE '%' || $4 || '%' OR COALESCE(c.phone,'') ILIKE '%' || $4 || '%')
             AND ($5 = '' OR o."createdAt" >= $5::date)
             AND ($6 = '' OR o."createdAt" < ($6::date + INTERVAL '1 day'))
           ORDER BY o."createdAt" DESC LIMIT $7 OFFSET $8"#
    ))
    .bind(&branch)
    .bind(&status)
    .bind(&type_)
    .bind(&search)
    .bind(&filters.from)
    .bind(&filters.to)
    .bind(page_size)
    .bind(offset)
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "order list failed");
        ApiError::Internal
    })?;
    let total: i64 = sqlx::query_scalar(
        r#"SELECT COUNT(*) FROM "Order" o
           LEFT JOIN "Customer" c ON c.id = o."customerId"
           WHERE o."deletedAt" IS NULL
             AND ($1 = '' OR o."branchId" = $1) AND ($2 = '' OR o.status = $2)
             AND ($3 = '' OR o.type = $3)
             AND ($4 = '' OR o."orderNumber" ILIKE '%' || $4 || '%'
                  OR COALESCE(c.name,'') ILIKE '%' || $4 || '%' OR COALESCE(c.phone,'') ILIKE '%' || $4 || '%')"#,
    )
    .bind(&branch)
    .bind(&status)
    .bind(&type_)
    .bind(&search)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let values: Vec<Value> = rows.into_iter().map(|row| row.get("value")).collect();
    Ok(Json(
        json!({ "items": values, "total": total, "page": page, "pageSize": page_size }),
    ))
}

async fn by_tables(
    State(state): State<Arc<AppState>>,
    Query(query): Query<std::collections::HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let ids: Vec<String> = query
        .get("tableIds")
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|v| !v.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default();
    let rows = sqlx::query(
        r#"SELECT json_build_object(
               'id', o.id, 'orderNumber', o."orderNumber", 'status', o.status,
               'type', o.type, 'subtotal', o.subtotal::float8, 'discount', o.discount::float8,
               'tax', o.tax::float8, 'serviceCharge', o."serviceCharge"::float8,
               'total', o.total::float8, 'tableId', o."tableId",
               'createdAt', o."createdAt",
               'itemCount', (SELECT COUNT(*) FROM "OrderItem" oi WHERE oi."orderId"=o.id)
           ) AS value FROM "Order" o
           WHERE o."deletedAt" IS NULL AND o."tableId" = ANY($1)
           ORDER BY o."createdAt" DESC LIMIT 200"#,
    )
    .bind(&ids)
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "by-tables query failed");
        ApiError::Internal
    })?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn get_order(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(&format!(
        r#"SELECT {ORDER_JSON} AS value FROM "Order" o WHERE o.id = $1 AND o."deletedAt" IS NULL"#
    ))
    .bind(&id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn create_order(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<CreateOrder>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let caller_branch = caller_branch(&state.pool, &headers).await?;
    if let Some(owned) = &caller_branch {
        if owned != &req.branch_id {
            return Err(ApiError::Forbidden);
        }
    }
    if req.items.is_empty() {
        return Err(ApiError::BadRequest(
            "Order must contain at least one item".to_string(),
        ));
    }
    for item in &req.items {
        if item.quantity <= 0 {
            return Err(ApiError::BadRequest(
                "Quantity must be greater than zero".to_string(),
            ));
        }
    }
    let branch_exists: bool =
        sqlx::query_scalar(r#"SELECT EXISTS(SELECT 1 FROM "Branch" WHERE id = $1)"#)
            .bind(&req.branch_id)
            .fetch_one(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if !branch_exists {
        return Err(ApiError::BadRequest("Unknown branch".to_string()));
    }

    let idem_key = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    let expected_hash = json!(&req).to_string();
    if let Some(key) = &idem_key {
        let cached: Option<(String, String)> = sqlx::query_as(
            r#"SELECT response, "requestHash" FROM "IdempotencyKey"
               WHERE scope = 'orders.create' AND key = $1 AND status = 'COMPLETED'"#,
        )
        .bind(key)
        .fetch_optional(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "idempotency lookup failed");
            ApiError::Internal
        })?;
        if let Some((response, hash)) = cached {
            if hash != expected_hash {
                return Err(ApiError::Conflict(
                    "Idempotency key used with a different payload".to_string(),
                ));
            }
            return Ok((
                StatusCode::OK,
                Json(serde_json::from_str(&response).unwrap_or(json!({}))),
            ));
        }
        sqlx::query(
            r#"INSERT INTO "IdempotencyKey" (id, scope, key, "requestHash", status, "expiresAt")
               VALUES ($1,'orders.create',$2,$3,'PENDING',NOW() + INTERVAL '24 hours')
               ON CONFLICT DO NOTHING"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(key)
        .bind(&expected_hash)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    }

    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let mut subtotal = 0.0f64;
    for item in &req.items {
        let price: Option<f64> = sqlx::query_scalar(
            r#"SELECT price::float8 FROM "MenuItem" WHERE id = $1 AND "deletedAt" IS NULL AND available = true"#,
        )
        .bind(&item.menu_item_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "price lookup failed");
            ApiError::Internal
        })?;
        let price = price.ok_or_else(|| {
            ApiError::BadRequest(format!("Unknown or unavailable item {}", item.menu_item_id))
        })?;
        let addons_total: f64 = item
            .addons
            .iter()
            .map(|addon| addon.price * addon.quantity.max(1) as f64)
            .sum();
        subtotal += price * item.quantity as f64 + addons_total - item.discount.unwrap_or(0.0);
    }
    let order_discount = req.discount.unwrap_or(0.0);
    let service_charge = req.service_charge.unwrap_or(0.0);
    let delivery_charge = req.delivery_charge.unwrap_or(0.0);
    let tax_rate: f64 = sqlx::query_as::<_, (f64, f64, f64)>(
        r#"SELECT cgst::float8, sgst::float8, igst::float8 FROM "TaxConfig"
           WHERE active = true ORDER BY "createdAt" DESC LIMIT 1"#,
    )
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?
    .map(|(cgst, sgst, igst)| if igst > 0.0 { igst } else { cgst + sgst })
    .unwrap_or(0.0);
    let tax = subtotal * tax_rate / 100.0;
    let total = subtotal - order_discount + tax + service_charge + delivery_charge;

    let id = Uuid::new_v4().to_string();
    let order_number = format!("ORD-{}", Uuid::new_v4().simple());
    sqlx::query(
        r#"INSERT INTO "Order" (id,"orderNumber","branchId","tableId","customerId",type,status,notes,subtotal,discount,tax,"serviceCharge","deliveryCharge",total,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6,'PENDING',$7,$8,$9,$10,$11,$12,$13,NOW(),NOW())"#,
    )
    .bind(&id)
    .bind(&order_number)
    .bind(&req.branch_id)
    .bind(req.table_id.as_deref())
    .bind(req.customer_id.as_deref())
    .bind(req.type_.as_deref().unwrap_or("DINE_IN"))
    .bind(req.notes.as_deref())
    .bind(subtotal)
    .bind(order_discount)
    .bind(tax)
    .bind(service_charge)
    .bind(delivery_charge)
    .bind(total)
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "order insert failed");
        ApiError::Internal
    })?;

    for item in &req.items {
        let price: f64 =
            sqlx::query_scalar(r#"SELECT price::float8 FROM "MenuItem" WHERE id = $1"#)
                .bind(&item.menu_item_id)
                .fetch_one(&mut *tx)
                .await
                .map_err(|_| ApiError::Internal)?;
        let addon_total: f64 = item
            .addons
            .iter()
            .map(|addon| addon.price * addon.quantity.max(1) as f64)
            .sum();
        let line_total = price * item.quantity as f64 + addon_total - item.discount.unwrap_or(0.0);
        let order_item_id = Uuid::new_v4().to_string();
        sqlx::query(
            r#"INSERT INTO "OrderItem" (id,"orderId","menuItemId","variantName",quantity,"unitPrice",discount,notes,total,status)
               VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,'PENDING')"#,
        )
        .bind(&order_item_id)
        .bind(&id)
        .bind(&item.menu_item_id)
        .bind(item.variant_name.as_deref())
        .bind(item.quantity)
        .bind(price)
        .bind(item.discount.unwrap_or(0.0))
        .bind(item.notes.as_deref())
        .bind(line_total)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;

        for addon in &item.addons {
            sqlx::query(
                r#"INSERT INTO "OrderItemAddon" (id,"orderItemId","addonName",price,quantity)
                   VALUES ($1,$2,$3,$4,$5)"#,
            )
            .bind(Uuid::new_v4().to_string())
            .bind(&order_item_id)
            .bind(addon.name.as_deref().unwrap_or("Add-on"))
            .bind(addon.price)
            .bind(addon.quantity.max(1))
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
        }

        let recipes = sqlx::query(
            r#"SELECT ri."ingredientId", ri.quantity::float8 AS quantity FROM "RecipeItem" ri
               JOIN "Recipe" r ON r.id = ri."recipeId" WHERE r."menuItemId" = $1"#,
        )
        .bind(&item.menu_item_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        for recipe in recipes {
            let ingredient_id: String = recipe.get("ingredientId");
            let amount: f64 = recipe.get("quantity");
            sqlx::query(
                r#"UPDATE "Inventory" SET quantity = quantity - $1, "updatedAt" = NOW()
                   WHERE "ingredientId" = $2 AND "branchId" = $3"#,
            )
            .bind(amount * item.quantity as f64)
            .bind(&ingredient_id)
            .bind(&req.branch_id)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
        }
    }
    tx.commit().await.map_err(|_| ApiError::Internal)?;

    let response = json!({
        "id": id,
        "orderNumber": order_number,
        "subtotal": subtotal,
        "tax": tax,
        "total": total,
        "status": "PENDING",
    });
    if let Some(key) = idem_key {
        sqlx::query(
            r#"UPDATE "IdempotencyKey" SET status = 'COMPLETED', response = $1
               WHERE scope = 'orders.create' AND key = $2"#,
        )
        .bind(response.to_string())
        .bind(key)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    }
    Ok((StatusCode::CREATED, Json(response)))
}

async fn update_status(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<StatusUpdate>,
) -> Result<Json<Value>, ApiError> {
    let result = sqlx::query(r#"UPDATE "Order" SET status = $1, "updatedAt" = NOW() WHERE id = $2 AND "deletedAt" IS NULL"#)
        .bind(req.status.as_str())
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id, "status": req.status })))
}

async fn cancel_order(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let record: Option<(String, String)> = sqlx::query_as(
        r#"SELECT status, "branchId" FROM "Order" WHERE id = $1 AND "deletedAt" IS NULL"#,
    )
    .bind(&id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    let (status, branch_id) = record.ok_or(ApiError::NotFound)?;
    if status == "CANCELLED" {
        return Ok(Json(json!({ "id": id, "status": "CANCELLED" })));
    }
    let items =
        sqlx::query(r#"SELECT "menuItemId", quantity::int4 AS quantity FROM "OrderItem" WHERE "orderId" = $1"#)
            .bind(&id)
            .fetch_all(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    for item in items {
        let menu_item_id: String = item.get("menuItemId");
        let quantity: i32 = item.get("quantity");
        let recipes = sqlx::query(
            r#"SELECT ri."ingredientId", ri.quantity::float8 AS quantity FROM "RecipeItem" ri
               JOIN "Recipe" r ON r.id = ri."recipeId" WHERE r."menuItemId" = $1"#,
        )
        .bind(&menu_item_id)
        .fetch_all(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        for recipe in recipes {
            let ingredient_id: String = recipe.get("ingredientId");
            let amount: f64 = recipe.get("quantity");
            sqlx::query(
                r#"UPDATE "Inventory" SET quantity = quantity + $1, "updatedAt" = NOW()
                   WHERE "ingredientId" = $2 AND "branchId" = $3"#,
            )
            .bind(amount * quantity as f64)
            .bind(&ingredient_id)
            .bind(&branch_id)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
        }
    }
    sqlx::query(r#"UPDATE "Order" SET status = 'CANCELLED', "updatedAt" = NOW() WHERE id = $1"#)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "id": id, "status": "CANCELLED" })))
}

async fn get_splits(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let total: Option<f64> =
        sqlx::query_scalar(r#"SELECT total::float8 FROM "Order" WHERE id = $1"#)
            .bind(&id)
            .fetch_optional(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    let total = total.ok_or(ApiError::NotFound)?;
    let row: Option<(Value, chrono::NaiveDateTime, chrono::NaiveDateTime)> = sqlx::query_as(
        r#"SELECT splits, "createdAt", "updatedAt" FROM "OrderSplit" WHERE "orderId" = $1"#,
    )
    .bind(&id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let (splits, created, updated) = row.unwrap_or_else(|| {
        (
            json!([]),
            chrono::Utc::now().naive_utc(),
            chrono::Utc::now().naive_utc(),
        )
    });
    Ok(Json(
        json!({ "orderId": id, "totalMinor": (total * 100.0).round() as i64, "splits": splits, "createdAt": created, "updatedAt": updated }),
    ))
}

async fn create_splits(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<CreateSplits>,
) -> Result<Json<Value>, ApiError> {
    let total: Option<f64> =
        sqlx::query_scalar(r#"SELECT total::float8 FROM "Order" WHERE id = $1"#)
            .bind(&id)
            .fetch_optional(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    let total_minor = (total.ok_or(ApiError::NotFound)? * 100.0).round() as i64;
    if req.splits.is_empty() {
        return Err(ApiError::BadRequest(
            "At least one split required".to_string(),
        ));
    }
    let amounts: Vec<i64> = match req.mode.as_str() {
        "EQUAL" => {
            let count = req.splits.len() as i64;
            let base = total_minor / count;
            let mut values = vec![base; count as usize];
            let last = values.len() - 1;
            values[last] += total_minor - base * count;
            values
        }
        "PERCENTAGE" => {
            let mut values: Vec<i64> = req
                .splits
                .iter()
                .map(|s| {
                    ((total_minor as f64) * s.percentage.unwrap_or(0.0) / 100.0).round() as i64
                })
                .collect();
            let used: i64 = values.iter().sum();
            let last = values.len() - 1;
            values[last] += total_minor - used;
            values
        }
        "CUSTOM" => req
            .splits
            .iter()
            .map(|s| s.amount_minor.unwrap_or(0))
            .collect(),
        _ => return Err(ApiError::BadRequest("Unknown split mode".to_string())),
    };
    if amounts.iter().any(|v| *v < 0) || amounts.iter().sum::<i64>() != total_minor {
        return Err(ApiError::BadRequest(
            "Split amounts must sum to order total".to_string(),
        ));
    }
    let splits: Vec<Value> = amounts
        .iter()
        .enumerate()
        .map(|(index, amount)| {
            json!({
                "id": format!("split-{}", index + 1),
                "amountMinor": amount,
                "settled": false,
                "method": Value::Null,
                "reference": Value::Null,
                "settledAt": Value::Null,
            })
        })
        .collect();
    sqlx::query(
        r#"INSERT INTO "OrderSplit" (id,"orderId","totalMinor",splits,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,NOW(),NOW())
           ON CONFLICT (id) DO UPDATE SET splits = EXCLUDED.splits, "updatedAt" = NOW()"#,
    )
    .bind(format!("split-{}", id))
    .bind(&id)
    .bind(total_minor)
    .bind(json!(splits))
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    get_splits(State(state), Path(id)).await
}

async fn settle_split(
    State(state): State<Arc<AppState>>,
    Path((id, split_id)): Path<(String, String)>,
    Json(req): Json<SettleSplit>,
) -> Result<Json<Value>, ApiError> {
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let row: Option<Value> =
        sqlx::query_scalar(r#"SELECT splits FROM "OrderSplit" WHERE "orderId" = $1"#)
            .bind(&id)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    let mut splits = row.ok_or(ApiError::NotFound)?;
    let amount_minor;
    {
        let entries = splits.as_array_mut().ok_or(ApiError::Internal)?;
        let entry = entries
            .iter_mut()
            .find(|e| e.get("id").and_then(Value::as_str) == Some(split_id.as_str()))
            .ok_or(ApiError::NotFound)?;
        if entry
            .get("settled")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            return Err(ApiError::Conflict("Split already settled".to_string()));
        }
        amount_minor = entry
            .get("amountMinor")
            .and_then(Value::as_i64)
            .unwrap_or(0);
        entry["settled"] = json!(true);
        entry["method"] = json!(req.method);
        entry["settledAt"] = json!(chrono::Utc::now().to_rfc3339());
    }
    sqlx::query(r#"UPDATE "OrderSplit" SET splits = $1, "updatedAt" = NOW() WHERE "orderId" = $2"#)
        .bind(&splits)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    sqlx::query(
        r#"INSERT INTO "Payment" (id,"orderId",method,amount,status,"createdAt")
           VALUES ($1,$2,$3,$4,'SUCCESS',NOW())"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&id)
    .bind(&req.method)
    .bind(amount_minor as f64 / 100.0)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    get_splits(State(state), Path(id)).await
}

async fn set_table(state: &AppState, id: &str, table_id: Option<&str>) -> Result<(), ApiError> {
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let old: Option<String> = sqlx::query_scalar(r#"SELECT "tableId" FROM "Order" WHERE id = $1"#)
        .bind(id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?
        .ok_or(ApiError::NotFound)?;
    if let Some(existing) = old {
        if Some(existing.as_str()) != table_id {
            sqlx::query(r#"UPDATE "DiningTable" SET status = 'AVAILABLE' WHERE id = $1"#)
                .bind(&existing)
                .execute(&mut *tx)
                .await
                .map_err(|_| ApiError::Internal)?;
        }
    }
    if let Some(table) = table_id {
        let exists: bool =
            sqlx::query_scalar(r#"SELECT EXISTS(SELECT 1 FROM "DiningTable" WHERE id = $1)"#)
                .bind(table)
                .fetch_one(&mut *tx)
                .await
                .map_err(|_| ApiError::Internal)?;
        if !exists {
            return Err(ApiError::BadRequest("Unknown table".to_string()));
        }
        sqlx::query(r#"UPDATE "DiningTable" SET status = 'OCCUPIED' WHERE id = $1"#)
            .bind(table)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    sqlx::query(r#"UPDATE "Order" SET "tableId" = $1, "updatedAt" = NOW() WHERE id = $2"#)
        .bind(table_id)
        .bind(id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(())
}

async fn link_table(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<TableRef>,
) -> Result<Json<Value>, ApiError> {
    set_table(&state, &id, Some(&req.table_id)).await?;
    get_order(State(state), Path(id)).await
}

async fn unlink_table(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    set_table(&state, &id, None).await?;
    get_order(State(state), Path(id)).await
}

async fn transfer_table(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<TableRef>,
) -> Result<Json<Value>, ApiError> {
    set_table(&state, &id, Some(&req.table_id)).await?;
    get_order(State(state), Path(id)).await
}

async fn list_drafts(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (SELECT * FROM "PosDraft" ORDER BY "updatedAt" DESC LIMIT 100) t"#)
        .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

#[derive(Deserialize)]
struct DraftInput {
    #[serde(default)]
    payload: Value,
}

async fn put_draft(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    Json(req): Json<DraftInput>,
) -> Result<Json<Value>, ApiError> {
    let user_id = "usr_superadmin_001";
    sqlx::query(r#"INSERT INTO "PosDraft" (id,"userId",key,payload,"updatedAt") VALUES ($1,$2,$3,$4,NOW()) ON CONFLICT ("userId",key) DO UPDATE SET payload=EXCLUDED.payload,"updatedAt"=NOW()"#)
        .bind(Uuid::new_v4().to_string()).bind(user_id).bind(&key).bind(req.payload.to_string())
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "key": key })))
}

async fn delete_draft(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "PosDraft" WHERE key=$1"#)
        .bind(&key)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

fn app(state: Arc<AppState>) -> Router {
    Router::new()
        .route(
            "/health",
            get(|| async { Json(json!({"status":"ok","service":"orders"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route("/api/v1/orders", get(list_orders).post(create_order))
        .route("/api/v1/orders/stats", get(order_stats))
        .route("/api/v1/orders/by-tables", get(by_tables))
        .route("/api/v1/pos-drafts", get(list_drafts))
        .route(
            "/api/v1/pos-drafts/:key",
            axum::routing::put(put_draft).delete(delete_draft),
        )
        .route("/api/v1/orders/:id", get(get_order))
        .route(
            "/api/v1/orders/:id/status",
            axum::routing::patch(update_status),
        )
        .route(
            "/api/v1/orders/:id/cancel",
            axum::routing::post(cancel_order),
        )
        .route(
            "/api/v1/orders/:id/link-table",
            axum::routing::post(link_table),
        )
        .route(
            "/api/v1/orders/:id/unlink-table",
            axum::routing::post(unlink_table),
        )
        .route(
            "/api/v1/orders/:id/transfer-table",
            axum::routing::post(transfer_table),
        )
        .route(
            "/api/v1/orders/:id/splits",
            get(get_splits).post(create_splits),
        )
        .route(
            "/api/v1/orders/:id/splits/:splitId/settle",
            axum::routing::post(settle_split),
        )
        .with_state(state)
}

/// Build the orders API router for an in-process host.
///
/// The caller owns database setup and server lifecycle; the standalone service
/// binary continues to use the same router through `app`. The returned router
/// does not include gateway authentication middleware and must not be exposed
/// until the embedding host applies the existing authorization layer.
pub fn embedded_router(pool: PgPool) -> Router {
    app(Arc::new(AppState { pool }))
}

#[tokio::main]
#[allow(dead_code)]
async fn main() {
    skyview_observability::init("orders-service");
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(30))
        .connect_lazy(&url)
        .expect("invalid DATABASE_URL");
    let state = Arc::new(AppState { pool });
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8002);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind orders service");
    tracing::info!(port, "orders service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("orders service failed");
}

#[allow(dead_code)]
async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

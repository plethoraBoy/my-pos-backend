use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
    routing::get,
    Json, Router,
};
use chrono::NaiveDate;
use serde::{de::Error as _, Deserialize, Deserializer};
use serde_json::{json, Value};
use skyview_common::ApiError;
use sqlx::{PgPool, Row};
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    pool: PgPool,
}

/// JSON numbers are sent as both numbers and decimal strings by the clients.
#[derive(Debug, Clone, Copy)]
struct LooseNumber(f64);

impl<'de> Deserialize<'de> for LooseNumber {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        #[derive(Deserialize)]
        #[serde(untagged)]
        enum Repr {
            Number(f64),
            Text(String),
        }
        match Repr::deserialize(deserializer)? {
            Repr::Number(value) => Ok(Self(value)),
            Repr::Text(value) => value.parse().map(Self).map_err(D::Error::custom),
        }
    }
}

#[derive(Deserialize)]
struct StockInput {
    #[serde(alias = "ingredientId", alias = "ingredient_id")]
    ingredient_id: String,
    #[serde(alias = "branchId", alias = "branch_id")]
    branch_id: String,
    quantity: f64,
    #[serde(default, alias = "type")]
    adjustment_type: Option<String>,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default, alias = "sourceRef", alias = "source_ref")]
    source_ref: Option<String>,
    #[serde(default, alias = "idempotencyKey", alias = "idempotency_key")]
    idempotency_key: Option<String>,
}

#[derive(Deserialize)]
struct SupplierInput {
    name: String,
    #[serde(default)]
    contact: Option<String>,
    #[serde(default)]
    phone: Option<String>,
}

#[derive(Deserialize)]
struct IngredientInput {
    name: String,
    #[serde(default, alias = "nameTa", alias = "name_ta")]
    name_ta: Option<String>,
    unit: String,
    #[serde(default, alias = "minStock", alias = "min_stock")]
    min_stock: f64,
    #[serde(default, alias = "costPerUnit", alias = "cost_per_unit")]
    cost_per_unit: f64,
}

#[derive(Deserialize)]
struct PurchaseItemInput {
    #[serde(alias = "ingredientId", alias = "ingredient_id")]
    ingredient_id: String,
    quantity: f64,
    #[serde(alias = "unitCost", alias = "unit_cost")]
    unit_cost: f64,
}

#[derive(Deserialize)]
struct PurchaseInput {
    #[serde(alias = "supplierId", alias = "supplier_id")]
    supplier_id: String,
    #[serde(alias = "branchId", alias = "branch_id")]
    branch_id: String,
    #[serde(default)]
    total: f64,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    items: Vec<PurchaseItemInput>,
}

#[derive(Deserialize)]
struct ReceiveLine {
    #[serde(alias = "purchaseOrderItemId", alias = "purchase_order_item_id")]
    purchase_order_item_id: String,
    quantity: LooseNumber,
    #[serde(default, alias = "batchCode", alias = "batch_code")]
    batch_code: Option<String>,
    #[serde(default, alias = "expiryDate", alias = "expiry_date")]
    expiry_date: Option<String>,
}

#[derive(Deserialize)]
struct ReceiveInput {
    #[serde(alias = "branchId", alias = "branch_id")]
    branch_id: String,
    #[serde(default, alias = "sourceRef", alias = "source_ref")]
    source_ref: Option<String>,
    #[serde(default)]
    lines: Vec<ReceiveLine>,
}

#[derive(Deserialize)]
struct WasteInput {
    #[serde(alias = "branchId", alias = "branch_id")]
    branch_id: String,
    #[serde(alias = "ingredientId", alias = "ingredient_id")]
    ingredient_id: String,
    quantity: f64,
    #[serde(default)]
    reason: Option<String>,
    #[serde(default, alias = "batchId", alias = "batch_id")]
    batch_id: Option<String>,
}

#[derive(Deserialize)]
struct BatchInput {
    #[serde(alias = "branchId", alias = "branch_id")]
    branch_id: String,
    #[serde(alias = "ingredientId", alias = "ingredient_id")]
    ingredient_id: String,
    #[serde(alias = "batchCode", alias = "batch_code")]
    batch_code: String,
    #[serde(alias = "expiryDate", alias = "expiry_date")]
    expiry_date: String,
    quantity: LooseNumber,
    #[serde(default, alias = "unitCost", alias = "unit_cost")]
    unit_cost: Option<LooseNumber>,
    #[serde(default, alias = "supplierId", alias = "supplier_id")]
    supplier_id: Option<String>,
    #[serde(default, alias = "purchaseOrderId", alias = "purchase_order_id")]
    purchase_order_id: Option<String>,
}

#[derive(Deserialize)]
struct BatchUsageInput {
    quantity: LooseNumber,
    #[serde(alias = "usageType", alias = "usage_type")]
    usage_type: String,
    #[serde(default)]
    reason: Option<String>,
}

async fn caller_branch(pool: &PgPool, headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let id = headers
        .get("x-user-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if let Some(id) = id {
        sqlx::query_scalar(r#"SELECT "branchId" FROM "User" WHERE id = $1"#)
            .bind(id)
            .fetch_optional(pool)
            .await
            .map_err(|_| ApiError::Internal)
    } else {
        Ok(None)
    }
}

fn date_filter(query: &HashMap<String, String>, key: &str) -> Result<Option<String>, ApiError> {
    query
        .get(key)
        .filter(|value| !value.is_empty())
        .map(|value| {
            NaiveDate::parse_from_str(value, "%Y-%m-%d")
                .map(|date| date.format("%Y-%m-%d").to_string())
                .map_err(|_| ApiError::BadRequest(format!("Invalid {key} date")))
        })
        .transpose()
}

fn adjustment_hash(req: &StockInput) -> String {
    json!({
        "branchId": req.branch_id,
        "ingredientId": req.ingredient_id,
        "quantity": req.quantity,
        "type": req.adjustment_type,
        "reason": req.reason,
        "sourceRef": req.source_ref,
    })
    .to_string()
}

async fn list_inventory(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let branch = query
        .get("branchId")
        .cloned()
        .or(caller_branch(&state.pool, &headers).await?)
        .unwrap_or_default();
    let rows = sqlx::query(
        r#"SELECT json_build_object('id', id, 'branchId', "branchId", 'ingredientId', "ingredientId",
               'quantity', quantity::float8, 'updatedAt', "updatedAt") AS value
           FROM "Inventory" WHERE ($1 = '' OR "branchId" = $1) ORDER BY "ingredientId" LIMIT 200"#,
    )
    .bind(&branch)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn list_ingredients(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id', id, 'name', name, 'unit', unit, 'minStock', "minStock"::float8,
               'costPerUnit', "costPerUnit"::float8) AS value FROM "Ingredient"
           ORDER BY name LIMIT 200"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "ingredient list failed");
        ApiError::Internal
    })?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_ingredient(
    State(state): State<Arc<AppState>>,
    Json(req): Json<IngredientInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.name.trim().is_empty() || req.unit.trim().is_empty() {
        return Err(ApiError::BadRequest("Name and unit required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "Ingredient" (id,name,"nameTa",unit,"minStock","costPerUnit","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6,NOW())"#,
    )
    .bind(&id)
    .bind(req.name.trim())
    .bind(req.name_ta)
    .bind(req.unit.trim())
    .bind(req.min_stock)
    .bind(req.cost_per_unit)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": id, "name": req.name, "unit": req.unit,
            "minStock": req.min_stock, "costPerUnit": req.cost_per_unit,
        })),
    ))
}

async fn reorder_alerts(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('ingredientId', inv."ingredientId", 'ingredient',
               json_build_object('id', i.id, 'name', i.name, 'unit', i.unit, 'minStock', i."minStock"),
               'quantity', inv.quantity::float8, 'minStock', i."minStock"::float8,
               'suggestedQty', GREATEST(i."minStock" - inv.quantity, 0)::float8) AS value
           FROM "Inventory" inv JOIN "Ingredient" i ON i.id = inv."ingredientId"
           WHERE inv.quantity < i."minStock" ORDER BY i.name"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn write_stock(state: &AppState, req: &StockInput, mode: &str) -> Result<Value, ApiError> {
    if !req.quantity.is_finite() || (mode == "SET" && req.quantity < 0.0) {
        return Err(ApiError::BadRequest("Invalid quantity".to_string()));
    }
    let adjustment_type = req
        .adjustment_type
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or(mode);
    let hash = adjustment_hash(req);
    let scope = if mode == "SET" {
        "inventory.set"
    } else {
        "inventory.adjust"
    };
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    if let Some(key) = &req.idempotency_key {
        let inserted = sqlx::query(
            r#"INSERT INTO "IdempotencyKey" (id,scope,key,"requestHash",status,"expiresAt")
               VALUES ($1,$2,$3,$4,'PENDING',NOW() + INTERVAL '24 hours')
               ON CONFLICT ("scope","key") DO NOTHING"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(scope)
        .bind(key)
        .bind(&hash)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        if inserted.rows_affected() == 0 {
            return Err(ApiError::Conflict("Duplicate stock request".to_string()));
        }
    }
    sqlx::query(
        r#"INSERT INTO "StockAdjustment" (id,"branchId","ingredientId",type,quantity,reason,"createdAt")
           VALUES ($1,$2,$3,$4,$5,$6,NOW())"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&req.branch_id)
    .bind(&req.ingredient_id)
    .bind(adjustment_type)
    .bind(req.quantity)
    .bind(&req.reason)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    if mode == "SET" {
        sqlx::query(r#"UPDATE "Inventory" SET quantity = $1, "updatedAt" = NOW() WHERE "branchId" = $2 AND "ingredientId" = $3"#)
            .bind(req.quantity).bind(&req.branch_id).bind(&req.ingredient_id).execute(&mut *tx).await
    } else {
        sqlx::query(r#"UPDATE "Inventory" SET quantity = quantity + $1, "updatedAt" = NOW() WHERE "branchId" = $2 AND "ingredientId" = $3"#)
            .bind(req.quantity).bind(&req.branch_id).bind(&req.ingredient_id).execute(&mut *tx).await
    }
    .map_err(|error| {
        tracing::error!(error = %error, "stock update failed");
        ApiError::Internal
    })?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    if let Some(key) = &req.idempotency_key {
        let value = json!({
            "ingredientId": req.ingredient_id,
            "branchId": req.branch_id,
            "quantity": req.quantity,
        });
        sqlx::query(
            r#"UPDATE "IdempotencyKey" SET status = 'COMPLETED', response = $1
               WHERE scope = $2 AND key = $3"#,
        )
        .bind(value.to_string())
        .bind(scope)
        .bind(key)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
        return Ok(value);
    }
    let quantity: f64 = sqlx::query_scalar(
        r#"SELECT quantity::float8 FROM "Inventory" WHERE "branchId" = $1 AND "ingredientId" = $2"#,
    )
    .bind(&req.branch_id)
    .bind(&req.ingredient_id)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(
        json!({ "ingredientId": req.ingredient_id, "branchId": req.branch_id, "quantity": quantity }),
    )
}

async fn adjust(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<StockInput>,
) -> Result<Json<Value>, ApiError> {
    if let Some(owned) = caller_branch(&state.pool, &headers).await? {
        if owned != req.branch_id {
            return Err(ApiError::Forbidden);
        }
    }
    if let Some(key) = &req.idempotency_key {
        let existing: Option<(Option<String>, String)> = sqlx::query_as(
            r#"SELECT response, "requestHash" FROM "IdempotencyKey"
               WHERE scope = 'inventory.adjust' AND key = $1"#,
        )
        .bind(key)
        .fetch_optional(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
        if let Some((response, hash)) = existing {
            if hash != adjustment_hash(&req) {
                return Err(ApiError::Conflict(
                    "Idempotency key used with a different payload".to_string(),
                ));
            }
            return match response {
                Some(body) => Ok(Json(
                    serde_json::from_str(&body).unwrap_or_else(|_| json!({})),
                )),
                None => Err(ApiError::Conflict("Adjustment in progress".to_string())),
            };
        }
    }
    Ok(Json(write_stock(&state, &req, "ADJUSTMENT").await?))
}

async fn set_stock(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<StockInput>,
) -> Result<Json<Value>, ApiError> {
    if let Some(owned) = caller_branch(&state.pool, &headers).await? {
        if owned != req.branch_id {
            return Err(ApiError::Forbidden);
        }
    }
    Ok(Json(write_stock(&state, &req, "SET").await?))
}

async fn list_suppliers(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'name',name,'contact',contact,'phone',phone) AS value FROM "Supplier" ORDER BY name"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_supplier(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SupplierInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.name.trim().is_empty() {
        return Err(ApiError::BadRequest("Supplier name required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "Supplier" (id,name,contact,phone,"updatedAt") VALUES ($1,$2,$3,$4,NOW())"#,
    )
    .bind(&id)
    .bind(req.name.trim())
    .bind(req.contact)
    .bind(req.phone)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "name": req.name })),
    ))
}

async fn delete_supplier(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let result = sqlx::query(r#"DELETE FROM "Supplier" WHERE id = $1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_purchase_orders(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let branch = query.get("branchId").cloned().unwrap_or_default();
    let rows = sqlx::query(
        r#"SELECT json_build_object(
               'id',po.id,'supplierId',po."supplierId",'branchId',po."branchId",
               'status',po.status,'total',po.total::float8,'createdAt',po."createdAt",
               'items',COALESCE((SELECT json_agg(json_build_object(
                   'id',i.id,'ingredientId',i."ingredientId",
                   'quantity',i.quantity::float8,'unitCost',i."unitCost"::float8,
                   'receivedQty',i."receivedQty"::float8))
                   FROM "PurchaseOrderItem" i WHERE i."purchaseOrderId" = po.id),'[]'::json)) AS value
           FROM "PurchaseOrder" po
           WHERE ($1 = '' OR po."branchId" = $1)
           ORDER BY po."updatedAt" DESC LIMIT 100"#,
    )
    .bind(&branch)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_purchase_order(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PurchaseInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let total = if req.items.is_empty() {
        req.total
    } else {
        req.items
            .iter()
            .map(|item| item.quantity * item.unit_cost)
            .sum::<f64>()
    };
    if !total.is_finite() || total < 0.0 {
        return Err(ApiError::BadRequest(
            "Invalid purchase order total".to_string(),
        ));
    }
    let status = req
        .status
        .as_deref()
        .filter(|value| !value.trim().is_empty())
        .unwrap_or("PENDING");
    let id = Uuid::new_v4().to_string();
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"INSERT INTO "PurchaseOrder" (id,"supplierId","branchId",status,total,"updatedAt") VALUES ($1,$2,$3,$4,$5,NOW())"#)
        .bind(&id).bind(&req.supplier_id).bind(&req.branch_id).bind(status).bind(total)
        .execute(&mut *tx).await.map_err(|_| ApiError::Internal)?;
    let mut items = Vec::with_capacity(req.items.len());
    for item in &req.items {
        if !item.quantity.is_finite() || item.quantity <= 0.0 || !item.unit_cost.is_finite() {
            return Err(ApiError::BadRequest(
                "Invalid purchase order item".to_string(),
            ));
        }
        let item_id = Uuid::new_v4().to_string();
        sqlx::query(
            r#"INSERT INTO "PurchaseOrderItem"
               (id,"purchaseOrderId","ingredientId",quantity,"unitCost","receivedQty")
               VALUES ($1,$2,$3,$4,$5,0)"#,
        )
        .bind(&item_id)
        .bind(&id)
        .bind(&item.ingredient_id)
        .bind(item.quantity)
        .bind(item.unit_cost)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        items.push(json!({
            "id": item_id,
            "ingredientId": item.ingredient_id,
            "quantity": item.quantity,
            "unitCost": item.unit_cost,
            "receivedQty": 0,
        }));
    }
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": id,
            "supplierId": req.supplier_id,
            "branchId": req.branch_id,
            "status": status,
            "total": total,
            "items": items,
        })),
    ))
}

async fn receive_purchase_order(
    State(state): State<Arc<AppState>>,
    Path(order_id): Path<String>,
    Json(req): Json<ReceiveInput>,
) -> Result<Json<Value>, ApiError> {
    if req.lines.is_empty() {
        return Err(ApiError::BadRequest("No lines to receive".to_string()));
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let order: Option<(String, String, String)> = sqlx::query_as(
        r#"SELECT "supplierId","branchId",status FROM "PurchaseOrder" WHERE id = $1 FOR UPDATE"#,
    )
    .bind(&order_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    let (supplier_id, po_branch, status) = order.ok_or(ApiError::NotFound)?;
    if status == "RECEIVED" {
        return Err(ApiError::Conflict(
            "Purchase order already received".to_string(),
        ));
    }
    if !req.branch_id.is_empty() && req.branch_id != po_branch {
        return Err(ApiError::Forbidden);
    }
    let mut received = 0.0_f64;
    for line in &req.lines {
        let quantity = line.quantity.0;
        if !quantity.is_finite() || quantity <= 0.0 {
            return Err(ApiError::BadRequest(
                "Invalid received quantity".to_string(),
            ));
        }
        let item: Option<(String, f64, f64, f64)> = sqlx::query_as(
            r#"SELECT "ingredientId",quantity,"receivedQty","unitCost"
               FROM "PurchaseOrderItem" WHERE id = $1 AND "purchaseOrderId" = $2 FOR UPDATE"#,
        )
        .bind(&line.purchase_order_item_id)
        .bind(&order_id)
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        let (ingredient_id, ordered, already, unit_cost) = item.ok_or(ApiError::NotFound)?;
        if already + quantity > ordered + 1e-6 {
            return Err(ApiError::BadRequest(
                "Received quantity exceeds ordered quantity".to_string(),
            ));
        }
        sqlx::query(
            r#"UPDATE "PurchaseOrderItem" SET "receivedQty" = "receivedQty" + $1 WHERE id = $2"#,
        )
        .bind(quantity)
        .bind(&line.purchase_order_item_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        sqlx::query(
            r#"INSERT INTO "Inventory" (id,"branchId","ingredientId",quantity,"updatedAt")
               VALUES ($1,$2,$3,$4,NOW())
               ON CONFLICT ("branchId","ingredientId")
               DO UPDATE SET quantity = "Inventory".quantity + EXCLUDED.quantity, "updatedAt" = NOW()"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&po_branch)
        .bind(&ingredient_id)
        .bind(quantity)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        sqlx::query(
            r#"INSERT INTO "StockAdjustment"
               (id,"branchId","ingredientId",type,quantity,reason,"createdAt")
               VALUES ($1,$2,$3,'RECEIPT',$4,$5,NOW())"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&po_branch)
        .bind(&ingredient_id)
        .bind(quantity)
        .bind(&req.source_ref)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        let expiry = line
            .expiry_date
            .as_deref()
            .map(|value| {
                NaiveDate::parse_from_str(value, "%Y-%m-%d")
                    .map(|date| date.format("%Y-%m-%dT00:00:00").to_string())
                    .map_err(|_| ApiError::BadRequest("Invalid expiryDate".to_string()))
            })
            .transpose()?;
        sqlx::query(
            r#"INSERT INTO "IngredientBatch"
               (id,"batchCode","branchId","ingredientId",quantity,"expiryDate",
                "supplierId","purchaseOrderId","purchaseOrderItemId","unitCost","receivedAt","updatedAt")
               VALUES ($1,COALESCE($2,'PO-' || LEFT($3,8) || '-' || LEFT($4,8)),$5,$6,$7,
                       COALESCE($8::timestamp,NOW() + INTERVAL '365 days'),$9,$3,$4,$10,NOW(),NOW())
               ON CONFLICT ("branchId","ingredientId","batchCode") DO UPDATE
               SET quantity = "IngredientBatch".quantity + EXCLUDED.quantity, "updatedAt" = NOW()"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(line.batch_code.as_deref().or(req.source_ref.as_deref()))
        .bind(&order_id)
        .bind(&line.purchase_order_item_id)
        .bind(&po_branch)
        .bind(&ingredient_id)
        .bind(quantity)
        .bind(expiry)
        .bind(&supplier_id)
        .bind(unit_cost)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        received += quantity;
    }
    let remaining: i64 = sqlx::query_scalar(
        r#"SELECT COUNT(*)::int8 FROM "PurchaseOrderItem"
           WHERE "purchaseOrderId" = $1 AND "receivedQty" < quantity"#,
    )
    .bind(&order_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    let new_status = if remaining == 0 {
        "RECEIVED"
    } else {
        "PARTIALLY_RECEIVED"
    };
    sqlx::query(r#"UPDATE "PurchaseOrder" SET status = $1, "updatedAt" = NOW() WHERE id = $2"#)
        .bind(new_status)
        .bind(&order_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({
        "id": order_id,
        "branchId": po_branch,
        "status": new_status,
        "lines": req.lines.len(),
        "quantity": received,
    })))
}

async fn list_waste(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let branch = query.get("branchId").cloned().unwrap_or_default();
    let ingredient = query.get("ingredientId").cloned().unwrap_or_default();
    let from = date_filter(&query, "from")?;
    let to = date_filter(&query, "to")?;
    let rows = sqlx::query(
        r#"SELECT json_build_object(
               'id',id,'branchId',"branchId",'ingredientId',"ingredientId",'batchId',"batchId",
               'quantity',quantity::float8,'reason',reason,'createdAt',"createdAt") AS value
           FROM "WasteRecord"
           WHERE ($1 = '' OR "branchId" = $1)
             AND ($2 = '' OR "ingredientId" = $2)
             AND ($3::date IS NULL OR "createdAt"::date >= $3::date)
             AND ($4::date IS NULL OR "createdAt"::date <= $4::date)
           ORDER BY "createdAt" DESC LIMIT 100"#,
    )
    .bind(branch)
    .bind(ingredient)
    .bind(from)
    .bind(to)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_waste(
    State(state): State<Arc<AppState>>,
    Json(req): Json<WasteInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.quantity <= 0.0 || !req.quantity.is_finite() {
        return Err(ApiError::BadRequest(
            "Waste quantity must be positive".to_string(),
        ));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "WasteRecord" (id,"branchId","ingredientId","batchId",quantity,reason,"createdAt") VALUES ($1,$2,$3,$4,$5,$6,NOW())"#)
        .bind(&id).bind(&req.branch_id).bind(&req.ingredient_id).bind(&req.batch_id).bind(req.quantity).bind(req.reason)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "quantity": req.quantity })),
    ))
}

async fn list_batches(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let branch = query.get("branchId").cloned().unwrap_or_default();
    let ingredient = query.get("ingredientId").cloned().unwrap_or_default();
    let from = date_filter(&query, "from")?;
    let to = date_filter(&query, "to")?;
    let rows = sqlx::query(
        r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (
               SELECT * FROM "IngredientBatch" b
               WHERE ($1 = '' OR b."branchId" = $1)
                 AND ($2 = '' OR b."ingredientId" = $2)
                 AND ($3::date IS NULL OR b."expiryDate"::date >= $3::date)
                 AND ($4::date IS NULL OR b."expiryDate"::date <= $4::date)
               ORDER BY b."createdAt" DESC LIMIT 100) t"#,
    )
    .bind(branch)
    .bind(ingredient)
    .bind(from)
    .bind(to)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

async fn expiring_batches(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let branch = query.get("branchId").cloned().unwrap_or_default();
    let days = query
        .get("days")
        .and_then(|value| value.parse::<i64>().ok())
        .unwrap_or(7)
        .clamp(1, 365);
    let rows = sqlx::query(
        r#"SELECT (row_to_json(b)::jsonb || jsonb_build_object(
               'daysUntilExpiry',(DATE(b."expiryDate") - CURRENT_DATE)::integer,
               'expiryStatus',CASE WHEN b."expiryDate"::date < CURRENT_DATE THEN 'expired'
                                   WHEN b."expiryDate"::date = CURRENT_DATE THEN 'today'
                                   ELSE 'soon' END))::json AS value
           FROM "IngredientBatch" b
           WHERE ($1 = '' OR b."branchId" = $1)
             AND b."expiryDate" <= NOW() + make_interval(days => $2::integer)
             AND b.quantity > 0
           ORDER BY b."expiryDate" LIMIT 200"#,
    )
    .bind(branch)
    .bind(days)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_batch(
    State(state): State<Arc<AppState>>,
    Json(req): Json<BatchInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let quantity = req.quantity.0;
    if !quantity.is_finite() || quantity <= 0.0 || req.batch_code.trim().is_empty() {
        return Err(ApiError::BadRequest("Invalid batch".to_string()));
    }
    let expiry = NaiveDate::parse_from_str(&req.expiry_date, "%Y-%m-%d")
        .map_err(|_| ApiError::BadRequest("Invalid expiryDate".to_string()))?
        .format("%Y-%m-%dT00:00:00")
        .to_string();
    let unit_cost = req.unit_cost.map(|value| value.0);
    if unit_cost.is_some_and(|value| !value.is_finite()) {
        return Err(ApiError::BadRequest("Invalid unitCost".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(
        r#"INSERT INTO "IngredientBatch"
           (id,"batchCode","branchId","ingredientId",quantity,"expiryDate",
            "supplierId","purchaseOrderId","unitCost","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6::timestamp,$7,$8,$9,NOW())
           ON CONFLICT ("branchId","ingredientId","batchCode") DO UPDATE
           SET quantity = "IngredientBatch".quantity + EXCLUDED.quantity, "updatedAt" = NOW()"#,
    )
    .bind(&id)
    .bind(req.batch_code.trim())
    .bind(&req.branch_id)
    .bind(&req.ingredient_id)
    .bind(quantity)
    .bind(&expiry)
    .bind(&req.supplier_id)
    .bind(&req.purchase_order_id)
    .bind(unit_cost)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    sqlx::query(
        r#"INSERT INTO "Inventory" (id,"branchId","ingredientId",quantity,"updatedAt")
           VALUES ($1,$2,$3,$4,NOW())
           ON CONFLICT ("branchId","ingredientId")
           DO UPDATE SET quantity = "Inventory".quantity + EXCLUDED.quantity, "updatedAt" = NOW()"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&req.branch_id)
    .bind(&req.ingredient_id)
    .bind(quantity)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id": id,
            "branchId": req.branch_id,
            "ingredientId": req.ingredient_id,
            "batchCode": req.batch_code,
            "expiryDate": req.expiry_date,
            "quantity": quantity,
        })),
    ))
}

async fn record_batch_usage(
    State(state): State<Arc<AppState>>,
    Path(batch_id): Path<String>,
    Json(req): Json<BatchUsageInput>,
) -> Result<Json<Value>, ApiError> {
    let quantity = req.quantity.0;
    if !quantity.is_finite() || quantity <= 0.0 {
        return Err(ApiError::BadRequest("Invalid usage quantity".to_string()));
    }
    let usage_type = if req.usage_type.trim().is_empty() {
        "USAGE"
    } else {
        req.usage_type.trim()
    };
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let batch: Option<(String, String, f64)> = sqlx::query_as(
        r#"SELECT "branchId","ingredientId",quantity::float8
           FROM "IngredientBatch" WHERE id = $1 FOR UPDATE"#,
    )
    .bind(&batch_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    let (branch_id, ingredient_id, available) = batch.ok_or(ApiError::NotFound)?;
    if quantity > available + 1e-6 {
        return Err(ApiError::BadRequest(
            "Usage exceeds batch quantity".to_string(),
        ));
    }
    let usage_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "BatchUsage" (id,"batchId",quantity,"usageType",reason,"createdAt")
           VALUES ($1,$2,$3,$4,$5,NOW())"#,
    )
    .bind(&usage_id)
    .bind(&batch_id)
    .bind(quantity)
    .bind(usage_type)
    .bind(&req.reason)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"UPDATE "IngredientBatch" SET quantity = quantity - $1, "updatedAt" = NOW() WHERE id = $2"#)
        .bind(quantity).bind(&batch_id)
        .execute(&mut *tx).await.map_err(|_| ApiError::Internal)?;
    sqlx::query(
        r#"UPDATE "Inventory" SET quantity = GREATEST(quantity - $1,0), "updatedAt" = NOW()
           WHERE "branchId" = $2 AND "ingredientId" = $3"#,
    )
    .bind(quantity)
    .bind(&branch_id)
    .bind(&ingredient_id)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({
        "batch": json!({
            "id": batch_id,
            "branchId": branch_id,
            "ingredientId": ingredient_id,
            "quantity": available - quantity,
        }),
        "usage": json!({
            "id": usage_id,
            "batchId": batch_id,
            "quantity": quantity,
            "usageType": usage_type,
            "reason": req.reason,
        }),
    })))
}

fn app(state: Arc<AppState>) -> Router {
    Router::new()
        .route(
            "/health",
            get(|| async { Json(json!({"status":"ok","service":"inventory"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route("/api/v1/inventory", get(list_inventory))
        .route("/api/v1/inventory/adjust", axum::routing::post(adjust))
        .route("/api/v1/inventory/set", axum::routing::put(set_stock))
        .route("/api/v1/inventory/reorder/alerts", get(reorder_alerts))
        .route(
            "/api/v1/ingredients",
            get(list_ingredients).post(create_ingredient),
        )
        .route(
            "/api/v1/ingredients/batches",
            get(list_batches).post(create_batch),
        )
        .route(
            "/api/v1/ingredients/batches/expiring",
            get(expiring_batches),
        )
        .route(
            "/api/v1/ingredients/batches/:id/usage",
            axum::routing::post(record_batch_usage),
        )
        .route("/api/v1/ingredients/inventory", get(list_inventory))
        .route(
            "/api/v1/ingredients/inventory/adjust",
            axum::routing::post(adjust),
        )
        .route(
            "/api/v1/ingredients/inventory/set",
            axum::routing::put(set_stock),
        )
        .route("/api/v1/ingredients/reorder/alerts", get(reorder_alerts))
        .route(
            "/api/v1/ingredients/suppliers",
            get(list_suppliers).post(create_supplier),
        )
        .route(
            "/api/v1/ingredients/suppliers/:id",
            axum::routing::delete(delete_supplier),
        )
        .route(
            "/api/v1/ingredients/purchase-orders",
            get(list_purchase_orders).post(create_purchase_order),
        )
        .route(
            "/api/v1/ingredients/purchase-orders/:orderId/receive",
            axum::routing::post(receive_purchase_order),
        )
        .route(
            "/api/v1/suppliers",
            get(list_suppliers).post(create_supplier),
        )
        .route(
            "/api/v1/suppliers/:id",
            axum::routing::delete(delete_supplier),
        )
        .route(
            "/api/v1/purchase-orders",
            get(list_purchase_orders).post(create_purchase_order),
        )
        .route("/api/v1/waste", get(list_waste).post(create_waste))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    skyview_observability::init("inventory-service");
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
        .unwrap_or(8007);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind inventory service");
    tracing::info!(port, "inventory service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("inventory service failed");
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn stock_input_accepts_web_alias_keys() {
        let req: StockInput = serde_json::from_value(json!({
            "branchId": "b1",
            "ingredientId": "i1",
            "quantity": 2.5,
            "type": "ADJUSTMENT",
            "reason": "spillage",
            "sourceRef": "manual-adjust-1",
            "idempotencyKey": "manual-adjust-1",
        }))
        .unwrap();
        assert_eq!(req.branch_id, "b1");
        assert_eq!(req.ingredient_id, "i1");
        assert_eq!(req.quantity, 2.5);
        assert_eq!(req.adjustment_type.as_deref(), Some("ADJUSTMENT"));
        assert_eq!(req.reason.as_deref(), Some("spillage"));
        assert_eq!(req.source_ref.as_deref(), Some("manual-adjust-1"));
        assert_eq!(req.idempotency_key.as_deref(), Some("manual-adjust-1"));
    }

    #[test]
    fn purchase_input_accepts_items_and_status() {
        let req: PurchaseInput = serde_json::from_value(json!({
            "supplierId": "s1",
            "branchId": "b1",
            "status": "DRAFT",
            "total": 600,
            "items": [{"ingredientId": "i1", "quantity": 10, "unitCost": 60}],
        }))
        .unwrap();
        assert_eq!(req.status.as_deref(), Some("DRAFT"));
        assert_eq!(req.items.len(), 1);
        assert_eq!(req.items[0].ingredient_id, "i1");
        assert_eq!(req.items[0].quantity, 10.0);
        assert_eq!(req.items[0].unit_cost, 60.0);
    }

    #[test]
    fn batch_inputs_accept_string_decimals() {
        let batch: BatchInput = serde_json::from_value(json!({
            "branchId": "b1",
            "ingredientId": "i1",
            "batchCode": "BATCH-1",
            "expiryDate": "2026-12-01",
            "quantity": "10.5",
            "unitCost": "60.25",
            "supplierId": "s1",
            "purchaseOrderId": "po1",
        }))
        .unwrap();
        assert_eq!(batch.quantity.0, 10.5);
        assert_eq!(batch.unit_cost.map(|v| v.0), Some(60.25));
        assert_eq!(batch.supplier_id.as_deref(), Some("s1"));

        let usage: BatchUsageInput = serde_json::from_value(json!({
            "quantity": "1.25", "usageType": "WASTAGE", "reason": "spoiled",
        }))
        .unwrap();
        assert_eq!(usage.quantity.0, 1.25);
        assert_eq!(usage.usage_type, "WASTAGE");
    }

    #[test]
    fn receive_and_waste_inputs_accept_web_keys() {
        let receive: ReceiveInput = serde_json::from_value(json!({
            "branchId": "b1",
            "sourceRef": "receipt-1",
            "lines": [{"purchaseOrderItemId": "poi1", "quantity": 3}],
        }))
        .unwrap();
        assert_eq!(receive.source_ref.as_deref(), Some("receipt-1"));
        assert_eq!(receive.lines[0].purchase_order_item_id, "poi1");
        assert_eq!(receive.lines[0].quantity.0, 3.0);

        let waste: WasteInput = serde_json::from_value(json!({
            "branchId": "b1",
            "ingredientId": "i1",
            "batchId": "batch1",
            "quantity": 2,
            "reason": "spoiled",
        }))
        .unwrap();
        assert_eq!(waste.batch_id.as_deref(), Some("batch1"));
    }

    #[test]
    fn loose_number_rejects_non_numeric_text() {
        assert!(serde_json::from_value::<LooseNumber>(json!("not-a-number")).is_err());
    }
}

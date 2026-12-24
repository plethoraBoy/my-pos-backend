use axum::{
    extract::{Path, Query, State},
    http::HeaderMap,
    routing::get,
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use skyview_common::ApiError;
use sqlx::{PgPool, Row};
use std::{net::SocketAddr, sync::Arc, time::Duration};

#[derive(Clone)]
struct AppState {
    pool: PgPool,
}

#[derive(Default, Deserialize)]
struct Filters {
    #[serde(default)]
    from: String,
    #[serde(default)]
    to: String,
    #[serde(default, alias = "branchId")]
    branch_id: String,
    #[serde(default = "default_page")]
    page: i64,
    #[serde(
        default = "default_page_size",
        rename = "pageSize",
        alias = "page_size"
    )]
    page_size: i64,
    #[serde(default)]
    search: String,
    #[serde(default, rename = "sortBy", alias = "sort_by")]
    sort_by: String,
    #[serde(default, rename = "sortDir", alias = "sort_dir")]
    sort_dir: String,
    #[serde(default, rename = "categoryId", alias = "category_id")]
    category_id: String,
}

fn default_page() -> i64 {
    1
}
fn default_page_size() -> i64 {
    50
}

const ORDER_WINDOW: &str = r#"
    ($3 = '' OR o."branchId" = $3)
    AND ($1 = '' OR o."createdAt" >= NULLIF($1, '')::date)
    AND ($2 = '' OR o."createdAt" < (NULLIF($2, '')::date + INTERVAL '1 day'))
    AND o."deletedAt" IS NULL
"#;

async fn caller_branch(pool: &PgPool, headers: &HeaderMap) -> Result<Option<String>, ApiError> {
    let id = headers
        .get("x-user-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_string);
    if let Some(id) = id {
        sqlx::query_scalar(r#"SELECT "branchId" FROM "User" WHERE id=$1"#)
            .bind(id)
            .fetch_optional(pool)
            .await
            .map_err(|_| ApiError::Internal)
    } else {
        Ok(None)
    }
}

async fn scalar(state: &AppState, sql: &str, f: &Filters, branch: &str) -> Result<Value, ApiError> {
    let row = sqlx::query(sql)
        .bind(&f.from)
        .bind(&f.to)
        .bind(branch)
        .fetch_one(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "report query failed");
            ApiError::Internal
        })?;
    Ok(row.get(0))
}

async fn dashboard(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(mut f): Query<Filters>,
) -> Result<Json<Value>, ApiError> {
    if f.branch_id.is_empty() {
        f.branch_id = caller_branch(&state.pool, &headers)
            .await?
            .unwrap_or_default();
    }
    let branch = f.branch_id.clone();
    let sql = format!(
        r#"SELECT json_build_object(
            'totalSales', COALESCE((SELECT SUM(o.total)::float8 FROM "Order" o WHERE {ORDER_WINDOW}),0),
            'totalOrders', (SELECT COUNT(*) FROM "Order" o WHERE {ORDER_WINDOW}),
            'avgOrderValue', COALESCE((SELECT AVG(o.total)::float8 FROM "Order" o WHERE {ORDER_WINDOW}),0),
            'pending', (SELECT COUNT(*) FROM "Order" o WHERE {ORDER_WINDOW} AND o.status='PENDING'),
            'completed', (SELECT COUNT(*) FROM "Order" o WHERE {ORDER_WINDOW} AND o.status='COMPLETED'),
            'cancelled', (SELECT COUNT(*) FROM "Order" o WHERE {ORDER_WINDOW} AND o.status='CANCELLED'),
            'lowStock', COALESCE((SELECT json_agg(json_build_object('id',inv."ingredientId",'ingredientId',inv."ingredientId",
                'ingredient',json_build_object('name',i.name),'quantity',inv.quantity::float8,
                'minStock',i."minStock"::float8)) FROM "Inventory" inv JOIN "Ingredient" i ON i.id=inv."ingredientId"
                WHERE inv.quantity < i."minStock"), '[]'::json),
            'bestSellers', COALESCE((SELECT json_agg(json_build_object('name',name,'quantity',qty)) FROM
                (SELECT mi.name, SUM(oi.quantity)::bigint AS qty FROM "OrderItem" oi JOIN "MenuItem" mi ON mi.id=oi."menuItemId"
                 GROUP BY mi.name ORDER BY qty DESC LIMIT 5) top), '[]'::json),
            'recent', COALESCE((SELECT json_agg(json_build_object('id',recent.id,'orderNumber',recent."orderNumber",'status',recent.status,'total',recent.total::float8))
                FROM (SELECT id,"orderNumber",status,total,"createdAt" FROM "Order" o WHERE {ORDER_WINDOW} ORDER BY "createdAt" DESC LIMIT 5) recent), '[]'::json)
        ) AS value"#
    );
    Ok(Json(scalar(&state, &sql, &f, &branch).await?))
}

async fn sales(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(mut f): Query<Filters>,
) -> Result<Json<Value>, ApiError> {
    if f.branch_id.is_empty() {
        f.branch_id = caller_branch(&state.pool, &headers)
            .await?
            .unwrap_or_default();
    }
    let branch = f.branch_id.clone();
    let sql = format!(
        r#"SELECT json_build_object(
            'totalSales', COALESCE((SELECT SUM(o.total)::float8 FROM "Order" o WHERE {ORDER_WINDOW}),0),
            'totalOrders', (SELECT COUNT(*) FROM "Order" o WHERE {ORDER_WINDOW}),
            'byDay', COALESCE((SELECT json_object_agg(day,total) FROM
                (SELECT o."createdAt"::date::text AS day, SUM(o.total)::float8 AS total
                 FROM "Order" o WHERE {ORDER_WINDOW} GROUP BY day ORDER BY day) days), '{{}}'::json),
            'paymentBreakdown', COALESCE((SELECT json_object_agg(method,total) FROM
                (SELECT p.method, SUM(p.amount)::float8 AS total FROM "Payment" p GROUP BY p.method) methods), '{{}}'::json),
            'topItems', COALESCE((SELECT json_agg(json_build_object('name',name,'qty',qty,'revenue',revenue)) FROM
                (SELECT mi.name, SUM(oi.quantity)::bigint AS qty, SUM(oi.total)::float8 AS revenue
                 FROM "OrderItem" oi JOIN "MenuItem" mi ON mi.id=oi."menuItemId"
                 GROUP BY mi.name ORDER BY qty DESC LIMIT 10) top), '[]'::json)
        ) AS value"#
    );
    Ok(Json(scalar(&state, &sql, &f, &branch).await?))
}

async fn sales_paged(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(mut f): Query<Filters>,
) -> Result<Json<Value>, ApiError> {
    if f.branch_id.is_empty() {
        f.branch_id = caller_branch(&state.pool, &headers)
            .await?
            .unwrap_or_default();
    }
    let branch = f.branch_id.clone();
    let limit = f.page_size.clamp(1, 200);
    let offset = (f.page.max(1) - 1) * limit;
    let direction = if f.sort_dir.eq_ignore_ascii_case("asc") {
        "ASC"
    } else {
        "DESC"
    };
    let order_column = match f.sort_by.to_ascii_lowercase().as_str() {
        "ordernumber" => "o.\"orderNumber\"",
        "total" => "o.total",
        "status" => "o.status",
        _ => "o.\"createdAt\"",
    };
    let rows = sqlx::query(&format!(
        r#"SELECT {ORDER_JSON} AS value FROM "Order" o
           WHERE {ORDER_WINDOW} AND ($6 = '' OR o."orderNumber" ILIKE '%' || $6 || '%')
             AND ($7 = '' OR EXISTS (SELECT 1 FROM "OrderItem" oi JOIN "MenuItem" mi ON mi.id=oi."menuItemId"
                  WHERE oi."orderId"=o.id AND mi."categoryId"=$7))
           ORDER BY {order_column} {direction} LIMIT $4 OFFSET $5"#
    ))
    .bind(&f.from)
    .bind(&f.to)
    .bind(&branch)
    .bind(limit)
    .bind(offset)
    .bind(&f.search)
    .bind(&f.category_id)
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error=%error,"sales paged failed");
        ApiError::Internal
    })?;
    let total: i64 = sqlx::query_scalar(&format!(
        r#"SELECT COUNT(*) FROM "Order" o WHERE {ORDER_WINDOW}
           AND ($4 = '' OR o."orderNumber" ILIKE '%' || $4 || '%')
           AND ($5 = '' OR EXISTS (SELECT 1 FROM "OrderItem" oi JOIN "MenuItem" mi ON mi.id=oi."menuItemId"
                WHERE oi."orderId"=o.id AND mi."categoryId"=$5))"#
    ))
    .bind(&f.from)
    .bind(&f.to)
    .bind(&branch)
    .bind(&f.search)
    .bind(&f.category_id)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let values: Vec<Value> = rows.into_iter().map(|r| r.get("value")).collect();
    let total_pages = if total == 0 {
        0
    } else {
        (total + limit - 1) / limit
    };
    Ok(Json(json!({
        "data": values,
        "total": total,
        "page": f.page.max(1),
        "pageSize": limit,
        "totalPages": total_pages
    })))
}

const ORDER_JSON: &str = r#"json_build_object(
    'id', o.id, 'orderNumber', o."orderNumber", 'status', o.status,
    'total', o.total::float8, 'createdAt', o."createdAt",
    'branch', (SELECT json_build_object('id',b.id,'name',b.name) FROM "Branch" b WHERE b.id=o."branchId"),
    'customer', (SELECT json_build_object('id',c.id,'name',c.name) FROM "Customer" c WHERE c.id=o."customerId"),
    'table', (SELECT json_build_object('id',t.id,'number',t.number) FROM "DiningTable" t WHERE t.id=o."tableId"),
    'items', (SELECT COALESCE(json_agg(json_build_object('id',oi.id,'quantity',oi.quantity,'total',oi.total::float8,
        'menuItem', (SELECT json_build_object('id',mi.id,'name',mi.name,'nameTa',mi."nameTa") FROM "MenuItem" mi WHERE mi.id=oi."menuItemId"))),'[]'::json)
              FROM "OrderItem" oi WHERE oi."orderId"=o.id)
)"#;

async fn inventory_report(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(mut f): Query<Filters>,
) -> Result<Json<Value>, ApiError> {
    if f.branch_id.is_empty() {
        f.branch_id = caller_branch(&state.pool, &headers)
            .await?
            .unwrap_or_default();
    }
    let branch = f.branch_id.clone();
    let row = sqlx::query(
        r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (
               SELECT inv."branchId", i.name AS ingredient, inv.quantity::float8 AS quantity,
                      i."minStock"::float8 AS "minStock", i.unit
               FROM "Inventory" inv JOIN "Ingredient" i ON i.id=inv."ingredientId"
               WHERE ($1 = '' OR inv."branchId"=$1) ORDER BY inv."branchId", i.name
           ) t"#,
    )
    .bind(&branch)
    .fetch_one(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error=%error,"inventory report failed");
        ApiError::Internal
    })?;
    Ok(Json(row.get("value")))
}

async fn staff_report(State(state): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(
        r#"SELECT COALESCE(json_agg(json_build_object('id',u.id,'name',u.name,'role',json_build_object('id',r.id,'name',r.name),'active',u.active,
               'orders',(SELECT COUNT(*) FROM "Order" o WHERE o."createdById"=u.id))),'[]'::json) AS value
           FROM "User" u JOIN "Role" r ON r.id=u."roleId""#,
    )
    .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

async fn analytics(State(state): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(
        r#"SELECT json_build_object(
            'customerLifetimeValue', COALESCE((SELECT json_agg(json_build_object('customerId',c.id,'name',c.name,
                'revenue',COALESCE((SELECT SUM(o.total)::float8 FROM "Order" o WHERE o."customerId"=c.id),0))) FROM "Customer" c),'[]'::json),
            'productPerformance', COALESCE((SELECT json_agg(json_build_object('name',name,'qty',qty,'revenue',revenue)) FROM
                (SELECT mi.name, SUM(oi.quantity)::bigint qty, SUM(oi.total)::float8 revenue FROM "OrderItem" oi
                 JOIN "MenuItem" mi ON mi.id=oi."menuItemId" GROUP BY mi.name ORDER BY revenue DESC LIMIT 10) p),'[]'::json)
        ) AS value"#,
    )
    .fetch_one(&state.pool).await.map_err(|error| {
        tracing::error!(error=%error,"analytics failed");
        ApiError::Internal
    })?;
    Ok(Json(row.get("value")))
}

async fn reorder_alerts(State(state): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(
        r#"SELECT COALESCE(json_agg(json_build_object('id',inv."ingredientId",'ingredientId',inv."ingredientId",
               'ingredient',json_build_object('id',i.id,'name',i.name,'unit',i.unit),
               'quantity',inv.quantity::float8,'minStock',i."minStock"::float8)),'[]'::json) AS value
           FROM "Inventory" inv JOIN "Ingredient" i ON i.id=inv."ingredientId" WHERE inv.quantity < i."minStock""#,
    )
    .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

async fn summary(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(mut f): Query<Filters>,
) -> Result<Json<Value>, ApiError> {
    if f.branch_id.is_empty() {
        f.branch_id = caller_branch(&state.pool, &headers)
            .await?
            .unwrap_or_default();
    }
    let branch = f.branch_id.clone();
    let row = sqlx::query(
        r#"SELECT json_build_object('revenue',COALESCE(SUM(total)::float8,0),'orders',COUNT(*)) AS value
           FROM "Order" o WHERE ($1='' OR o."branchId"=$1) AND o."deletedAt" IS NULL"#,
    )
    .bind(&branch)
    .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

fn csv_cell(value: &Value) -> String {
    match value {
        Value::Null => String::new(),
        Value::String(text) => format!("\"{}\"", text.replace('"', "\"\"")),
        other => other.to_string(),
    }
}

async fn export_report(
    State(state): State<Arc<AppState>>,
    Path(kind): Path<String>,
    Query(f): Query<Filters>,
) -> Result<
    (
        [(axum::http::HeaderName, axum::http::HeaderValue); 1],
        String,
    ),
    ApiError,
> {
    let branch = if f.branch_id.is_empty() {
        String::new()
    } else {
        f.branch_id.clone()
    };
    let (columns, sql): (&[&str], String) = match kind.as_str() {
        "sales" => (
            &["id", "orderNumber", "status", "total", "createdAt"],
            format!(r#"SELECT json_build_object('id',o.id,'orderNumber',o."orderNumber",'status',o.status,
                       'total',o.total::float8,'createdAt',o."createdAt") AS value FROM "Order" o WHERE {ORDER_WINDOW}"#),
        ),
        "inventory" => (
            &["ingredientId", "quantity", "updatedAt"],
            r#"SELECT json_build_object('ingredientId',i."ingredientId",'quantity',i.quantity::float8,'updatedAt',i."updatedAt") AS value FROM "Inventory" i WHERE ($1='' OR $2='' OR $3='' OR TRUE)"#.to_string(),
        ),
        "staff" => (
            &["userId", "clockIn", "clockOut", "date"],
            r#"SELECT json_build_object('userId',a."userId",'clockIn',a."clockIn",'clockOut',a."clockOut",'date',a.date) AS value FROM "Attendance" a WHERE ($1='' OR $2='' OR $3='' OR TRUE) ORDER BY a.date DESC LIMIT 500"#.to_string(),
        ),
        _ => (
            &["metric", "value"],
            format!(r#"SELECT json_build_object('metric','totalSales','value',COALESCE(SUM(o.total)::float8,0)) AS value FROM "Order" o WHERE {ORDER_WINDOW}"#),
        ),
    };
    let rows = sqlx::query(&sql)
        .bind(&f.from)
        .bind(&f.to)
        .bind(&branch)
        .fetch_all(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "report export failed");
            ApiError::Internal
        })?;
    let mut csv = format!("{}\n", columns.join(","));
    for row in rows {
        let value: Value = row.get("value");
        let line = columns
            .iter()
            .map(|column| csv_cell(value.get(column).unwrap_or(&Value::Null)))
            .collect::<Vec<_>>()
            .join(",");
        csv.push_str(&line);
        csv.push('\n');
    }
    Ok((
        [(
            axum::http::header::CONTENT_TYPE,
            axum::http::HeaderValue::from_static("text/csv"),
        )],
        csv,
    ))
}

fn app(state: Arc<AppState>) -> Router {
    Router::new()
        .route(
            "/health",
            get(|| async { Json(json!({"status":"ok","service":"reporting"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route("/api/v1/reports/dashboard", get(dashboard))
        .route("/api/v1/reports/sales", get(sales))
        .route("/api/v1/reports/sales/paged", get(sales_paged))
        .route("/api/v1/reports/summary", get(summary))
        .route("/api/v1/reports/inventory", get(inventory_report))
        .route("/api/v1/reports/staff", get(staff_report))
        .route("/api/v1/reports/analytics", get(analytics))
        .route("/api/v1/reports/reorder/alerts", get(reorder_alerts))
        .route("/api/v1/reports/:kind/export", get(export_report))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    skyview_observability::init("reporting-service");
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
        .unwrap_or(8010);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind");
    tracing::info!(port, "reporting service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("reporting service failed");
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

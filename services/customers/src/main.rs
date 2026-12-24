use axum::{
    extract::{Path, Query, State},
    http::StatusCode,
    routing::get,
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use skyview_common::ApiError;
use sqlx::{PgPool, Row};
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    pool: PgPool,
}

#[derive(Deserialize)]
struct CustomerInput {
    name: String,
    #[serde(default)]
    phone: Option<String>,
    #[serde(default)]
    email: Option<String>,
    #[serde(default)]
    address: Option<String>,
}

#[derive(Deserialize)]
struct LoyaltyInput {
    points: f64,
    #[serde(rename = "type", alias = "kind", default)]
    loyalty_type: Option<String>,
}

#[derive(Deserialize, Default)]
struct LoyaltyConfigInput {
    #[serde(rename = "earnRate", alias = "earn_rate")]
    earn_rate: Option<f64>,
    #[serde(rename = "redeemRate", alias = "redeem_rate")]
    redeem_rate: Option<f64>,
    #[serde(rename = "minRedeemPoints", alias = "min_redeem_points")]
    min_redeem_points: Option<i32>,
    #[serde(rename = "expiryDays", alias = "expiry_days")]
    expiry_days: Option<i32>,
    active: Option<bool>,
}

#[derive(Deserialize)]
struct FeedbackInput {
    #[serde(alias = "customerId", alias = "customer_id")]
    customer_id: Option<String>,
    rating: i32,
    #[serde(default)]
    comment: Option<String>,
}

#[derive(Deserialize)]
struct DiscountInput {
    name: String,
    #[serde(alias = "type", default)]
    kind: Option<String>,
    value: f64,
    #[serde(default)]
    active: bool,
}

async fn list_customers(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let search = query.get("search").cloned().unwrap_or_default();
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'name',name,'phone',phone,'email',email,'address',address,
               'loyaltyPoints',"loyaltyPoints"::float8,'createdAt',"createdAt") AS value
           FROM "Customer" WHERE "deletedAt" IS NULL
             AND ($1 = '' OR name ILIKE '%' || $1 || '%' OR phone ILIKE '%' || $1 || '%')
           ORDER BY name LIMIT 200"#,
    )
    .bind(&search)
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "customer list failed");
        ApiError::Internal
    })?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_customer(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CustomerInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.name.trim().is_empty() {
        return Err(ApiError::BadRequest("Customer name required".to_string()));
    }
    if let Some(phone) = &req.phone {
        let duplicate: bool =
            sqlx::query_scalar(r#"SELECT EXISTS(SELECT 1 FROM "Customer" WHERE phone=$1)"#)
                .bind(phone)
                .fetch_one(&state.pool)
                .await
                .map_err(|_| ApiError::Internal)?;
        if duplicate {
            return Err(ApiError::Conflict(
                "Customer phone already exists".to_string(),
            ));
        }
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Customer" (id,name,phone,email,address,"createdAt","updatedAt") VALUES ($1,$2,$3,$4,$5,NOW(),NOW())"#)
        .bind(&id).bind(req.name.trim()).bind(req.phone).bind(req.email).bind(req.address)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "name": req.name })),
    ))
}

async fn update_customer(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<CustomerInput>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(r#"UPDATE "Customer" SET name=COALESCE($1,name), phone=COALESCE($2,phone), email=COALESCE($3,email), address=COALESCE($4,address), "updatedAt"=NOW() WHERE id=$5"#)
        .bind(if req.name.trim().is_empty() { None } else { Some(req.name.trim()) })
        .bind(req.phone).bind(req.email).bind(req.address).bind(&id)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id, "name": req.name })))
}

async fn delete_customer(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "Customer" WHERE id=$1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn loyalty(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<LoyaltyInput>,
) -> Result<Json<Value>, ApiError> {
    let redeem = req
        .loyalty_type
        .as_deref()
        .map(|v| v.eq_ignore_ascii_case("REDEEM"))
        .unwrap_or(false);
    if !req.points.is_finite() || req.points <= 0.0 {
        return Err(ApiError::BadRequest("Points must be positive".to_string()));
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let kind = if redeem { "REDEEM" } else { "EARN" };
    if redeem {
        let current: f64 =
            sqlx::query_scalar(r#"SELECT "loyaltyPoints"::float8 FROM "Customer" WHERE id=$1"#)
                .bind(&id)
                .fetch_optional(&mut *tx)
                .await
                .map_err(|_| ApiError::Internal)?
                .ok_or(ApiError::NotFound)?;
        if current + f64::EPSILON < req.points {
            return Err(ApiError::BadRequest(
                "Not enough loyalty points".to_string(),
            ));
        }
    }
    sqlx::query(
        r#"INSERT INTO "LoyaltyTransaction" (id,"customerId",points,type) VALUES ($1,$2,$3,$4)"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&id)
    .bind(req.points)
    .bind(kind)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    let delta = if redeem { -req.points } else { req.points };
    sqlx::query(r#"UPDATE "Customer" SET "loyaltyPoints"=GREATEST("loyaltyPoints"+$1,0),"updatedAt"=NOW() WHERE id=$2"#)
        .bind(delta).bind(&id).execute(&mut *tx).await.map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    let points: f64 =
        sqlx::query_scalar(r#"SELECT "loyaltyPoints"::float8 FROM "Customer" WHERE id=$1"#)
            .bind(&id)
            .fetch_one(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "loyaltyPoints": points })))
}

async fn feedback(
    State(state): State<Arc<AppState>>,
    Json(req): Json<FeedbackInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if !(1..=5).contains(&req.rating) {
        return Err(ApiError::BadRequest("Rating must be 1-5".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Feedback" (id,"customerId",rating,comment,"createdAt") VALUES ($1,$2,$3,$4,NOW())"#)
        .bind(&id).bind(req.customer_id).bind(req.rating).bind(req.comment)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

async fn loyalty_config(State(state): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(r#"SELECT json_build_object('id',id,'earnRate',"earnRate"::float8,'redeemRate',"redeemRate"::float8,'minRedeemPoints',"minRedeemPoints",'expiryDays',"expiryDays",'active',active) AS value FROM "LoyaltyConfig" LIMIT 1"#)
        .fetch_optional(&state.pool).await.map_err(|_| ApiError::Internal)?
        .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn put_loyalty_config(
    State(state): State<Arc<AppState>>,
    Json(req): Json<LoyaltyConfigInput>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(
        r#"UPDATE "LoyaltyConfig" SET "earnRate"=COALESCE($1,"earnRate"),
               "redeemRate"=COALESCE($2,"redeemRate"),"minRedeemPoints"=COALESCE($3,"minRedeemPoints"),
               "expiryDays"=COALESCE($4,"expiryDays"),active=COALESCE($5,active),"updatedAt"=NOW()"#,
    )
    .bind(req.earn_rate).bind(req.redeem_rate).bind(req.min_redeem_points)
    .bind(req.expiry_days).bind(req.active)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        sqlx::query(r#"INSERT INTO "LoyaltyConfig" (id,"earnRate","redeemRate","minRedeemPoints","expiryDays",active,"updatedAt")
            VALUES ($1,COALESCE($2,1),COALESCE($3,1),COALESCE($4,0),COALESCE($5,365),COALESCE($6,true),NOW())"#)
            .bind(Uuid::new_v4().to_string()).bind(req.earn_rate).bind(req.redeem_rate)
            .bind(req.min_redeem_points).bind(req.expiry_days).bind(req.active)
            .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    }
    Ok(Json(json!({ "success": true })))
}

async fn list_discounts(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',id,'name',name,'type',type,'value',value::float8,'active',active) AS value FROM "Discount" ORDER BY name"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_discount(
    State(state): State<Arc<AppState>>,
    Json(req): Json<DiscountInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.name.trim().is_empty() || req.value < 0.0 {
        return Err(ApiError::BadRequest("Invalid discount".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Discount" (id,name,type,value,active) VALUES ($1,$2,$3,$4,$5)"#)
        .bind(&id)
        .bind(req.name.trim())
        .bind(req.kind.as_deref().unwrap_or("PERCENT"))
        .bind(req.value)
        .bind(req.active)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "name": req.name })),
    ))
}

async fn delete_discount(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "Discount" WHERE id=$1"#)
        .bind(&id)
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
            get(|| async { Json(json!({"status":"ok","service":"customers"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route(
            "/api/v1/customers",
            get(list_customers).post(create_customer),
        )
        .route(
            "/api/v1/customers/:id",
            axum::routing::put(update_customer).delete(delete_customer),
        )
        .route(
            "/api/v1/customers/:id/loyalty",
            axum::routing::post(loyalty),
        )
        .route("/api/v1/customers/feedback", axum::routing::post(feedback))
        .route(
            "/api/v1/loyalty/config",
            get(loyalty_config).put(put_loyalty_config),
        )
        .route(
            "/api/v1/discounts",
            get(list_discounts).post(create_discount),
        )
        .route(
            "/api/v1/discounts/:id",
            axum::routing::delete(delete_discount),
        )
        .with_state(state)
}

#[tokio::main]
async fn main() {
    skyview_observability::init("customers-service");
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
        .unwrap_or(8009);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind");
    tracing::info!(port, "customers service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("customers service failed");
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn web_loyalty_and_customer_fields_are_accepted() {
        let loyalty: LoyaltyInput =
            serde_json::from_value(json!({ "points": 10, "type": "REDEEM" })).unwrap();
        assert_eq!(loyalty.loyalty_type.as_deref(), Some("REDEEM"));
        let customer: CustomerInput = serde_json::from_value(json!({
            "name": "A", "phone": "1", "email": "a@b.c", "address": "Street 1"
        }))
        .unwrap();
        assert_eq!(customer.address.as_deref(), Some("Street 1"));
    }

    #[test]
    fn web_discount_type_field_is_accepted() {
        let input: DiscountInput = serde_json::from_value(json!({
            "name": "Sunday flat",
            "type": "FLAT",
            "value": 50,
            "active": true
        }))
        .unwrap();
        assert_eq!(input.kind.as_deref(), Some("FLAT"));
    }
}

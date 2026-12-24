use axum::{
    extract::{Path, Query, State},
    http::{HeaderMap, StatusCode},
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
struct RestaurantInput {
    name: String,
    #[serde(default)]
    address: Option<String>,
    #[serde(default)]
    phone: Option<String>,
    #[serde(default)]
    gstin: Option<String>,
}

#[derive(Deserialize)]
struct BranchInput {
    name: String,
    code: String,
    #[serde(alias = "restaurantId", alias = "restaurant_id")]
    restaurant_id: String,
    #[serde(default)]
    address: Option<String>,
    #[serde(default)]
    phone: Option<String>,
}

#[derive(Deserialize)]
struct FloorInput {
    name: String,
    #[serde(alias = "branchId", alias = "branch_id")]
    branch_id: String,
    #[serde(default, alias = "sortOrder")]
    sort_order: i32,
}

#[derive(Deserialize)]
struct TableInput {
    #[serde(default)]
    number: Option<String>,
    #[serde(default, alias = "floorId", alias = "floor_id")]
    floor_id: Option<String>,
    #[serde(default)]
    capacity: Option<i32>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default, alias = "posX")]
    pos_x: Option<i32>,
    #[serde(default, alias = "posY")]
    pos_y: Option<i32>,
    #[serde(default)]
    shape: Option<String>,
}

#[derive(Deserialize)]
struct ReservationInput {
    #[serde(alias = "tableId", alias = "table_id")]
    table_id: Option<String>,
    #[serde(rename = "customerName", alias = "customer_name")]
    customer_name: String,
    #[serde(default)]
    phone: Option<String>,
    #[serde(rename = "partySize", alias = "party_size")]
    party_size: i32,
    time: String,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    notes: Option<String>,
}

#[derive(Deserialize)]
struct SettingInput {
    value: Value,
}

#[derive(Deserialize)]
struct MergeInput {
    #[serde(alias = "tableIds", alias = "table_ids")]
    table_ids: Vec<String>,
    #[serde(alias = "primaryTableId", alias = "primary_table_id")]
    primary_table_id: String,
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

async fn list_restaurants(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',id,'name',name,'address',address,'phone',phone,'gstin',gstin) AS value FROM "Restaurant" WHERE "deletedAt" IS NULL ORDER BY name"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_restaurant(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RestaurantInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.name.trim().is_empty() {
        return Err(ApiError::BadRequest("Name required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Restaurant" (id,name,address,phone,gstin,"createdAt","updatedAt") VALUES ($1,$2,$3,$4,$5,NOW(),NOW())"#)
        .bind(&id).bind(req.name.trim()).bind(req.address).bind(req.phone).bind(req.gstin)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "name": req.name })),
    ))
}

async fn list_branches(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',id,'name',name,'code',code,'restaurantId',"restaurantId",'address',address,'phone',phone) AS value FROM "Branch" WHERE "deletedAt" IS NULL ORDER BY name"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_branch(
    State(state): State<Arc<AppState>>,
    Json(req): Json<BranchInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.name.trim().is_empty() || req.code.trim().is_empty() {
        return Err(ApiError::BadRequest("Name and code required".to_string()));
    }
    let duplicate: bool =
        sqlx::query_scalar(r#"SELECT EXISTS(SELECT 1 FROM "Branch" WHERE code = $1)"#)
            .bind(req.code.trim())
            .fetch_one(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if duplicate {
        return Err(ApiError::Conflict("Branch code already exists".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Branch" (id,"restaurantId",name,code,address,phone,"createdAt","updatedAt") VALUES ($1,$2,$3,$4,$5,$6,NOW(),NOW())"#)
        .bind(&id).bind(&req.restaurant_id).bind(req.name.trim()).bind(req.code.trim()).bind(req.address).bind(req.phone)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "name": req.name, "code": req.code })),
    ))
}

async fn update_branch(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<BranchInput>,
) -> Result<Json<Value>, ApiError> {
    if req.name.trim().is_empty() || req.code.trim().is_empty() {
        return Err(ApiError::BadRequest("Name and code required".to_string()));
    }
    let duplicate: bool = sqlx::query_scalar(
        r#"SELECT EXISTS(SELECT 1 FROM "Branch" WHERE code=$1 AND id<>$2 AND "deletedAt" IS NULL)"#,
    )
    .bind(req.code.trim())
    .bind(&id)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if duplicate {
        return Err(ApiError::Conflict("Branch code already exists".to_string()));
    }
    let r = sqlx::query(
        r#"UPDATE "Branch" SET name=$1,code=$2,address=$3,phone=$4,"updatedAt"=NOW()
           WHERE id=$5 AND "deletedAt" IS NULL"#,
    )
    .bind(req.name.trim())
    .bind(req.code.trim())
    .bind(req.address)
    .bind(req.phone)
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(
        json!({ "id": id, "name": req.name, "code": req.code }),
    ))
}

async fn delete_branch(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"UPDATE "Branch" SET "deletedAt"=NOW(),"updatedAt"=NOW() WHERE id=$1 AND "deletedAt" IS NULL"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_floors(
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
        r#"SELECT json_build_object('id', f.id, 'branchId', f."branchId", 'name', f.name, 'sortOrder', f."sortOrder",
               'tables', (SELECT COALESCE(json_agg(json_build_object(
                   'id', t.id, 'floorId', t."floorId", 'number', t.number, 'capacity', t.capacity,
                   'status', t.status, 'posX', t."posX", 'posY', t."posY", 'shape', t.shape
               ) ORDER BY t.number), '[]'::json) FROM "DiningTable" t WHERE t."floorId" = f.id)) AS value
           FROM "Floor" f WHERE ($1 = '' OR f."branchId" = $1) ORDER BY f."sortOrder", f.name"#,
    )
    .bind(&branch)
    .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_floor(
    State(state): State<Arc<AppState>>,
    Json(req): Json<FloorInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.name.trim().is_empty() {
        return Err(ApiError::BadRequest("Floor name required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Floor" (id,"branchId",name,"sortOrder") VALUES ($1,$2,$3,$4)"#)
        .bind(&id)
        .bind(&req.branch_id)
        .bind(req.name.trim())
        .bind(req.sort_order)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "name": req.name })),
    ))
}

async fn update_floor(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<FloorInput>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(r#"UPDATE "Floor" SET name=$1, "sortOrder"=$2 WHERE id=$3"#)
        .bind(req.name.trim())
        .bind(req.sort_order)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id, "name": req.name })))
}

async fn delete_floor(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "Floor" WHERE id=$1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn table_json(pool: &PgPool, id: &str) -> Result<Value, ApiError> {
    let row = sqlx::query(r#"SELECT json_build_object('id',id,'floorId',"floorId",'number',number,'capacity',capacity,'status',status,'posX',"posX",'posY',"posY",'shape',shape) AS value FROM "DiningTable" WHERE id=$1"#)
        .bind(id).fetch_optional(pool).await.map_err(|_| ApiError::Internal)?.ok_or(ApiError::NotFound)?;
    Ok(row.get("value"))
}

async fn create_table(
    State(state): State<Arc<AppState>>,
    Json(req): Json<TableInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let number = req.number.as_deref().unwrap_or("").trim();
    if number.is_empty() {
        return Err(ApiError::BadRequest("Table number required".to_string()));
    }
    let floor_id = req
        .floor_id
        .filter(|v| !v.is_empty())
        .ok_or_else(|| ApiError::BadRequest("Floor required".to_string()))?;
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "DiningTable" (id,"floorId",number,capacity,status,"posX","posY",shape) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)"#)
        .bind(&id).bind(floor_id).bind(number).bind(req.capacity.unwrap_or(4))
        .bind(req.status.as_deref().unwrap_or("AVAILABLE")).bind(req.pos_x.unwrap_or(0)).bind(req.pos_y.unwrap_or(0))
        .bind(req.shape.as_deref().unwrap_or("square"))
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(table_json(&state.pool, &id).await?),
    ))
}

async fn update_table(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<TableInput>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(r#"UPDATE "DiningTable" SET status=COALESCE($1,status),capacity=COALESCE($2,capacity),"posX"=COALESCE($3,"posX"),"posY"=COALESCE($4,"posY"),shape=COALESCE($5,shape) WHERE id=$6"#)
        .bind(req.status).bind(req.capacity).bind(req.pos_x).bind(req.pos_y)
        .bind(req.shape.as_deref()).bind(&id)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(table_json(&state.pool, &id).await?))
}

#[derive(Deserialize)]
struct PositionInput {
    #[serde(alias = "posX")]
    pos_x: i32,
    #[serde(alias = "posY")]
    pos_y: i32,
}
#[derive(Deserialize)]
struct FloorRef {
    #[serde(alias = "floorId")]
    floor_id: String,
}

async fn table_position(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<PositionInput>,
) -> Result<Json<Value>, ApiError> {
    sqlx::query(r#"UPDATE "DiningTable" SET "posX"=$1,"posY"=$2 WHERE id=$3"#)
        .bind(req.pos_x)
        .bind(req.pos_y)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(Json(table_json(&state.pool, &id).await?))
}

async fn move_table(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<FloorRef>,
) -> Result<Json<Value>, ApiError> {
    sqlx::query(r#"UPDATE "DiningTable" SET "floorId"=$1 WHERE id=$2"#)
        .bind(&req.floor_id)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(Json(table_json(&state.pool, &id).await?))
}

async fn delete_table(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "DiningTable" WHERE id=$1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_merge_groups(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',id,'branchId',"branchId",'floorId',"floorId",'tableIds',"tableIds",'primaryTableId',"primaryTableId",'createdAt',"createdAt") AS value FROM "TableMergeGroup" ORDER BY "createdAt" DESC"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn merge_tables(
    State(state): State<Arc<AppState>>,
    Json(req): Json<MergeInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.table_ids.len() < 2 {
        return Err(ApiError::BadRequest("Two tables required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"INSERT INTO "TableMergeGroup" (id,"branchId","floorId","tableIds","primaryTableId","createdAt") SELECT $1,b."branchId",t."floorId",$2,$3,NOW() FROM "DiningTable" t JOIN "Floor" b ON b.id=t."floorId" WHERE t.id=$4"#)
        .bind(&id).bind(json!(req.table_ids)).bind(&req.primary_table_id).bind(&req.primary_table_id)
        .execute(&mut *tx).await.map_err(|_| ApiError::Internal)?;
    for table in &req.table_ids {
        sqlx::query(r#"UPDATE "DiningTable" SET status='MERGED' WHERE id=$1"#)
            .bind(table)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "tableIds": req.table_ids })),
    ))
}

#[derive(Deserialize)]
struct GroupRef {
    #[serde(alias = "groupId")]
    group_id: String,
}
async fn unmerge_tables(
    State(state): State<Arc<AppState>>,
    Json(req): Json<GroupRef>,
) -> Result<Json<Value>, ApiError> {
    let ids: Option<Value> =
        sqlx::query_scalar(r#"SELECT "tableIds" FROM "TableMergeGroup" WHERE id=$1"#)
            .bind(&req.group_id)
            .fetch_optional(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    let ids = ids.ok_or(ApiError::NotFound)?;
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    if let Some(list) = ids.as_array() {
        for id in list.iter().filter_map(Value::as_str) {
            sqlx::query(r#"UPDATE "DiningTable" SET status='AVAILABLE' WHERE id=$1"#)
                .bind(id)
                .execute(&mut *tx)
                .await
                .map_err(|_| ApiError::Internal)?;
        }
    }
    sqlx::query(r#"DELETE FROM "TableMergeGroup" WHERE id=$1"#)
        .bind(&req.group_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "id": req.group_id, "removed": true })))
}

async fn list_reservations(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',id,'tableId',"tableId",'customerName',"customerName",'phone',phone,'partySize',"partySize",'time',"time",'status',status,'notes',notes) AS value FROM "Reservation" ORDER BY "time" DESC LIMIT 100"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_reservation(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ReservationInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Reservation" (id,"tableId","customerName",phone,"partySize","time",status,notes,"createdAt") VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NOW())"#)
        .bind(&id).bind(req.table_id).bind(req.customer_name.trim()).bind(req.phone).bind(req.party_size)
        .bind(req.time).bind(req.status.as_deref().unwrap_or("PENDING")).bind(req.notes)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

#[derive(Deserialize, Default)]
struct ReservationUpdate {
    #[serde(rename = "tableId", alias = "table_id")]
    table_id: Option<String>,
    #[serde(rename = "customerName", alias = "customer_name")]
    customer_name: Option<String>,
    phone: Option<String>,
    #[serde(rename = "partySize", alias = "party_size")]
    party_size: Option<i32>,
    time: Option<String>,
    status: Option<String>,
    notes: Option<String>,
}

async fn update_reservation(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ReservationUpdate>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(
        r#"UPDATE "Reservation" SET "tableId"=COALESCE($1,"tableId"),
               "customerName"=COALESCE($2,"customerName"), phone=COALESCE($3,phone),
               "partySize"=COALESCE($4,"partySize"), "time"=COALESCE($5::timestamp,"time"),
               status=COALESCE($6,status), notes=COALESCE($7,notes) WHERE id=$8"#,
    )
    .bind(req.table_id)
    .bind(req.customer_name.as_deref().map(str::trim))
    .bind(req.phone)
    .bind(req.party_size)
    .bind(req.time)
    .bind(req.status)
    .bind(req.notes)
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id })))
}

async fn delete_reservation(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "Reservation" WHERE id=$1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_settings(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('key',key,'value',value) AS value FROM "Setting" ORDER BY key"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn put_setting(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    Json(req): Json<SettingInput>,
) -> Result<Json<Value>, ApiError> {
    sqlx::query(r#"INSERT INTO "Setting" (id,key,value,"createdAt","updatedAt") VALUES ($1,$2,$3,NOW(),NOW()) ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value,"updatedAt"=NOW()"#)
        .bind(Uuid::new_v4().to_string())
        .bind(&key)
        .bind(req.value.to_string())
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "key": key, "value": req.value })))
}

async fn list_all_tables(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'floorId',"floorId",'number',number,'capacity',capacity,'status',status,'posX',"posX",'posY',"posY",'shape',shape) AS value FROM "DiningTable" ORDER BY number LIMIT 200"#,
    )
    .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

fn theme_key(
    scope: &str,
    module_id: Option<&str>,
    page_key: Option<&str>,
    component_id: Option<&str>,
) -> String {
    match scope {
        "module" => format!("theme:module:{}", module_id.unwrap_or("")),
        "page" => format!("theme:page:{}", page_key.unwrap_or("")),
        "component" => format!(
            "theme:component:{}:{}",
            page_key.unwrap_or(""),
            component_id.unwrap_or("")
        ),
        _ => "theme:global".to_string(),
    }
}

fn merge_json(base: &mut Value, patch: &Value) {
    match (base, patch) {
        (Value::Object(target), Value::Object(source)) => {
            for (key, value) in source {
                if value.is_null() {
                    target.remove(key);
                } else if let Some(existing) = target.get_mut(key) {
                    merge_json(existing, value);
                } else {
                    target.insert(key.clone(), value.clone());
                }
            }
        }
        (base, patch) => *base = patch.clone(),
    }
}

async fn theme_envelope(pool: &PgPool, key: &str) -> Result<Option<Value>, ApiError> {
    let raw: Option<String> = sqlx::query_scalar(r#"SELECT value FROM "Setting" WHERE key=$1"#)
        .bind(key)
        .fetch_optional(pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(raw.and_then(|text| serde_json::from_str(&text).ok()))
}

async fn theme_config(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    let scope = query.get("scope").map(String::as_str).unwrap_or("global");
    let module_id = query.get("moduleId").map(String::as_str);
    let page_key = query.get("pageKey").map(String::as_str);
    let component_id = query.get("componentId").map(String::as_str);
    let keys = json!({
        "global": theme_key("global", None, None, None),
        "module": theme_key("module", module_id, None, None),
        "page": theme_key("page", None, page_key, None),
        "component": theme_key("component", None, page_key, component_id),
    });
    let mut effective = json!({});
    let mut layers = json!({});
    for name in ["global", "module", "page", "component"] {
        let key = keys.get(name).and_then(Value::as_str).unwrap_or_default();
        let envelope = theme_envelope(&state.pool, key).await?;
        if let Some(value) = envelope.as_ref().and_then(|e| e.get("value")) {
            merge_json(&mut effective, value);
        }
        layers[name] = envelope.unwrap_or(Value::Null);
    }
    if let Some(selected) = keys.get(scope).and_then(Value::as_str) {
        if let Some(envelope) = theme_envelope(&state.pool, selected).await? {
            if let Some(value) = envelope.get("value") {
                let mut baseline = json!({});
                for name in ["global", "module", "page", "component"] {
                    let key = keys.get(name).and_then(Value::as_str).unwrap_or_default();
                    if key == selected {
                        continue;
                    }
                    if let Some(envelope) = theme_envelope(&state.pool, key).await? {
                        if let Some(value) = envelope.get("value") {
                            merge_json(&mut baseline, value);
                        }
                    }
                }
                let _ = value;
                layers["inherited"] = baseline;
            }
        }
    }
    layers["keys"] = keys;
    layers["sources"] = json!({});
    Ok(Json(json!({ "effective": effective, "layers": layers })))
}

#[derive(Deserialize)]
struct ThemeWriteInput {
    scope: String,
    #[serde(rename = "moduleId", alias = "module_id")]
    module_id: Option<String>,
    #[serde(rename = "pageKey", alias = "page_key")]
    page_key: Option<String>,
    #[serde(rename = "componentId", alias = "component_id")]
    component_id: Option<String>,
    value: Value,
    #[serde(rename = "expectedVersion", alias = "expected_version")]
    expected_version: Option<u64>,
}

async fn put_theme_config(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ThemeWriteInput>,
) -> Result<Json<Value>, ApiError> {
    let key = theme_key(
        &req.scope,
        req.module_id.as_deref(),
        req.page_key.as_deref(),
        req.component_id.as_deref(),
    );
    let mut envelope = theme_envelope(&state.pool, &key).await?.unwrap_or_else(|| {
        json!({
            "key": key.clone(), "scope": req.scope, "value": {}, "version": 0,
            "updatedAt": chrono::Utc::now().to_rfc3339()
        })
    });
    let version = envelope.get("version").and_then(Value::as_u64).unwrap_or(0);
    if let Some(expected) = req.expected_version {
        if expected != version {
            return Err(ApiError::Conflict(
                "Theme config version changed".to_string(),
            ));
        }
    }
    if let Some(value) = envelope.get_mut("value") {
        merge_json(value, &req.value);
    }
    envelope["version"] = json!(version + 1);
    envelope["updatedAt"] = json!(chrono::Utc::now().to_rfc3339());
    let payload = envelope.to_string();
    sqlx::query(r#"INSERT INTO "Setting" (id,key,value,"createdAt","updatedAt") VALUES ($1,$2,$3,NOW(),NOW())
        ON CONFLICT (key) DO UPDATE SET value=EXCLUDED.value,"updatedAt"=NOW()"#)
        .bind(Uuid::new_v4().to_string()).bind(&key).bind(payload)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(envelope))
}

async fn delete_theme_config(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Value>, ApiError> {
    let scope = query.get("scope").map(String::as_str).unwrap_or("global");
    let key = theme_key(
        scope,
        query.get("moduleId").map(String::as_str),
        query.get("pageKey").map(String::as_str),
        query.get("componentId").map(String::as_str),
    );
    let r = sqlx::query(r#"DELETE FROM "Setting" WHERE key=$1"#)
        .bind(&key)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(Json(
        json!({ "key": key, "removed": r.rows_affected() > 0 }),
    ))
}

fn app(state: Arc<AppState>) -> Router {
    Router::new()
        .route(
            "/health",
            get(|| async { Json(json!({"status":"ok","service":"restaurant"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route(
            "/api/v1/restaurants",
            get(list_restaurants).post(create_restaurant),
        )
        .route("/api/v1/branches", get(list_branches).post(create_branch))
        .route(
            "/api/v1/branches/:id",
            axum::routing::put(update_branch).delete(delete_branch),
        )
        .route("/api/v1/floors", get(list_floors).post(create_floor))
        .route(
            "/api/v1/floors/:id",
            axum::routing::put(update_floor).delete(delete_floor),
        )
        .route("/api/v1/tables", get(list_all_tables))
        .route("/api/v1/floors/tables", axum::routing::post(create_table))
        .route(
            "/api/v1/floors/tables/:id",
            axum::routing::put(update_table).delete(delete_table),
        )
        .route(
            "/api/v1/floors/tables/:id/position",
            axum::routing::patch(table_position),
        )
        .route(
            "/api/v1/floors/tables/:id/floor",
            axum::routing::patch(move_table),
        )
        .route("/api/v1/floors/merge-groups", get(list_merge_groups))
        .route(
            "/api/v1/floors/tables/merge",
            axum::routing::post(merge_tables),
        )
        .route(
            "/api/v1/floors/tables/unmerge",
            axum::routing::post(unmerge_tables),
        )
        .route(
            "/api/v1/reservations",
            get(list_reservations).post(create_reservation),
        )
        .route(
            "/api/v1/reservations/:id",
            axum::routing::put(update_reservation).delete(delete_reservation),
        )
        .route("/api/v1/settings", get(list_settings))
        .route(
            "/api/v1/settings/theme-config",
            get(theme_config)
                .put(put_theme_config)
                .delete(delete_theme_config),
        )
        .route("/api/v1/settings/:key", axum::routing::put(put_setting))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    skyview_observability::init("restaurant-service");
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
        .unwrap_or(8008);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind");
    tracing::info!(port, "restaurant service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("restaurant service failed");
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

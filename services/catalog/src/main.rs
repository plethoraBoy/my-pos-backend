use axum::{
    extract::{Path, State},
    http::{header, HeaderValue, StatusCode},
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
struct CreateCategory {
    name: String,
    #[serde(default)]
    name_ta: Option<String>,
    #[serde(default)]
    sort_order: i32,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct BranchPriceInput {
    price: f64,
    active: bool,
}

// Nested Option keeps a missing branchId distinct from an explicit null on PUT.
// serde maps JSON null to the outer None by default; keep it distinct from a missing key
// so a PUT can explicitly clear branchId.
fn deserialize_nullable_field<'de, D>(deserializer: D) -> Result<Option<Option<String>>, D::Error>
where
    D: serde::Deserializer<'de>,
{
    Ok(match Value::deserialize(deserializer)? {
        Value::Null => Some(None),
        Value::String(value) => Some(Some(value)),
        _ => None,
    })
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ScheduleInput {
    #[serde(default, deserialize_with = "deserialize_nullable_field")]
    branch_id: Option<Option<String>>,
    day_of_week: Option<i32>,
    start_minute: Option<i32>,
    end_minute: Option<i32>,
    enabled: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ImageInput {
    #[serde(default)]
    image_url: Option<String>,
    #[serde(default)]
    image_alt: Option<String>,
    #[serde(default)]
    image_credit: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct VariantInput {
    name: String,
    #[serde(default)]
    price_delta: f64,
    #[serde(default)]
    sku: Option<String>,
    #[serde(default = "default_true")]
    available: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct AddonInput {
    name: String,
    #[serde(default)]
    price: f64,
    #[serde(default = "default_true")]
    available: bool,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecipeItemInput {
    ingredient_id: String,
    quantity: f64,
    unit: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct RecipeInput {
    menu_item_id: String,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    items: Vec<RecipeItemInput>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct CsvImportInput {
    csv: String,
    #[serde(default)]
    dry_run: bool,
}

fn default_true() -> bool {
    true
}

const RECIPE_VALUE_SQL: &str = r#"SELECT json_build_object(
    'id', r.id, 'menuItemId', r."menuItemId", 'name', r.name,
    'menuItem', CASE WHEN mi.id IS NULL THEN NULL ELSE
      json_build_object('id', mi.id, 'name', mi.name, 'price', mi.price::float8) END,
    'items', COALESCE((
      SELECT json_agg(json_build_object(
        'id', ri.id, 'ingredientId', ri."ingredientId", 'quantity', ri.quantity::float8,
        'unit', ri.unit,
        'ingredient', json_build_object('id', i.id, 'name', i.name, 'unit', i.unit,
          'costPerUnit', i."costPerUnit"::float8)
      ) ORDER BY ri.id)
      FROM "RecipeItem" ri LEFT JOIN "Ingredient" i ON i.id = ri."ingredientId"
      WHERE ri."recipeId" = r.id
    ), '[]'::json)
  ) AS value
  FROM "Recipe" r
  LEFT JOIN "MenuItem" mi ON mi.id = r."menuItemId" AND mi."deletedAt" IS NULL"#;

async fn recipe_json(pool: &PgPool, id: &str) -> Result<Value, ApiError> {
    let sql = format!("{RECIPE_VALUE_SQL} WHERE r.id=$1");
    let row = sqlx::query(&sql)
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "recipe fetch failed");
            ApiError::Internal
        })?
        .ok_or(ApiError::NotFound)?;
    Ok(row.get("value"))
}

fn csv_escape(value: &str) -> String {
    if value.chars().any(|c| matches!(c, ',' | '"' | '\r' | '\n')) {
        format!("\"{}\"", value.replace('"', "\"\""))
    } else {
        value.to_string()
    }
}

fn parse_csv(input: &str) -> Result<Vec<Vec<String>>, ApiError> {
    let source = input.strip_prefix('\u{feff}').unwrap_or(input);
    let chars: Vec<char> = source.chars().collect();
    let mut rows = Vec::new();
    let mut row = Vec::new();
    let mut field = String::new();
    let mut quoted = false;
    let mut index = 0;
    while index < chars.len() {
        let ch = chars[index];
        if quoted {
            if ch == '"' {
                if chars.get(index + 1) == Some(&'"') {
                    field.push('"');
                    index += 1;
                } else {
                    quoted = false;
                }
            } else {
                field.push(ch);
            }
        } else if ch == '"' {
            quoted = true;
        } else if ch == ',' {
            row.push(std::mem::take(&mut field));
        } else if ch == '\n' {
            row.push(std::mem::take(&mut field));
            rows.push(std::mem::take(&mut row));
        } else if ch == '\r' {
            if chars.get(index + 1) != Some(&'\n') {
                row.push(std::mem::take(&mut field));
                rows.push(std::mem::take(&mut row));
            }
        } else {
            field.push(ch);
        }
        index += 1;
    }
    if quoted {
        return Err(ApiError::BadRequest(
            "Unterminated quoted field".to_string(),
        ));
    }
    if !field.is_empty() || !row.is_empty() {
        row.push(field);
        rows.push(row);
    }
    rows.retain(|cells| cells.iter().any(|cell| !cell.trim().is_empty()));
    Ok(rows)
}

fn csv_number(raw: &str, label: &str) -> Result<f64, ApiError> {
    if raw.is_empty() {
        return Ok(0.0);
    }
    raw.parse::<f64>()
        .map_err(|_| ApiError::BadRequest(format!("{label} must be a number")))
}

fn csv_bool(raw: &str) -> bool {
    matches!(
        raw.trim().to_lowercase().as_str(),
        "true" | "1" | "yes" | "y"
    )
}

fn csv_field<'a>(positions: &HashMap<String, usize>, cells: &'a [String], key: &str) -> &'a str {
    positions
        .get(key)
        .and_then(|index| cells.get(*index))
        .map(|cell| cell.trim())
        .unwrap_or("")
}

fn pool() -> PgPool {
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL must be set for catalog service");
    sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(30))
        .connect_lazy(&url)
        .expect("invalid DATABASE_URL")
}

async fn health() -> Json<Value> {
    Json(json!({ "status": "ok", "service": "catalog" }))
}

async fn ready(State(state): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    sqlx::query("SELECT 1")
        .execute(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "catalog database check failed");
            ApiError::Upstream("Database unavailable".to_string())
        })?;
    Ok(Json(json!({ "ready": true, "service": "catalog" })))
}

async fn list_categories(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id', id, 'name', name, 'nameTa', "nameTa", 'sortOrder', "sortOrder") AS value
           FROM "MenuCategory" WHERE "deletedAt" IS NULL ORDER BY "sortOrder", name"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "category list failed");
        ApiError::Internal
    })?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_category(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CreateCategory>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest(
            "Category name is required".to_string(),
        ));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "MenuCategory" (id, name, "nameTa", "sortOrder", "updatedAt")
           VALUES ($1,$2,$3,$4,NOW())"#,
    )
    .bind(&id)
    .bind(name)
    .bind(req.name_ta)
    .bind(req.sort_order)
    .execute(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "category create failed");
        ApiError::Internal
    })?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id, "name": name }))))
}

async fn list_items(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object(
                'id', id, 'categoryId', "categoryId", 'name', name, 'nameTa', "nameTa",
                'description', description, 'imageUrl', "imageUrl", 'price', price::float8,
                'cost', cost::float8, 'taxRate', "taxRate"::float8, 'station', station,
                'available', available, 'isVeg', "isVeg", 'createdAt', "createdAt"
           ) AS value
           FROM "MenuItem" WHERE "deletedAt" IS NULL ORDER BY name LIMIT 200"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "menu item list failed");
        ApiError::Internal
    })?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn get_item(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(
        r#"SELECT json_build_object('id', id, 'name', name, 'price', price::float8, 'available', available) AS value
           FROM "MenuItem" WHERE id = $1 AND "deletedAt" IS NULL"#,
    )
    .bind(&id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "menu item fetch failed");
        ApiError::Internal
    })?
    .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn delete_item(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let result = sqlx::query(r#"UPDATE "MenuItem" SET "deletedAt" = NOW() WHERE id = $1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "menu item delete failed");
            ApiError::Internal
        })?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn table_columns(pool: &PgPool, table: &str) -> Result<HashMap<String, String>, ApiError> {
    let rows = sqlx::query("SELECT column_name::text, data_type::text FROM information_schema.columns WHERE table_schema='public' AND table_name=$1")
        .bind(table)
        .fetch_all(pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(rows.into_iter().map(|r| (r.get(0), r.get(1))).collect())
}

fn bind_by_type<'b>(
    mut statement: sqlx::query::Query<'b, sqlx::Postgres, sqlx::postgres::PgArguments>,
    value: &Value,
    data_type: &str,
) -> sqlx::query::Query<'b, sqlx::Postgres, sqlx::postgres::PgArguments> {
    match data_type {
        "integer" | "bigint" | "smallint" => statement = statement.bind(value.as_i64()),
        "numeric" | "decimal" | "real" | "double precision" => {
            statement = statement.bind(value.as_f64())
        }
        "boolean" => statement = statement.bind(value.as_bool()),
        "json" | "jsonb" => statement = statement.bind(sqlx::types::Json(value.clone())),
        _ => statement = statement.bind(value.as_str().map(str::to_string)),
    }
    statement
}

async fn generic_list(
    State(state): State<Arc<AppState>>,
    table: &'static str,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(&format!(r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (SELECT * FROM "{table}" ORDER BY "createdAt" DESC LIMIT 200) t"#))
        .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

async fn generic_create(
    State(state): State<Arc<AppState>>,
    table: &'static str,
    body: Value,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let types = table_columns(&state.pool, table).await?;
    let mut object = body.as_object().cloned().unwrap_or_default();
    object.insert("id".to_string(), json!(Uuid::new_v4().to_string()));
    let pairs: Vec<(String, Value)> = object
        .into_iter()
        .filter(|(key, _)| types.contains_key(key))
        .collect();
    if pairs.is_empty() {
        return Err(ApiError::BadRequest("No valid fields".to_string()));
    }
    let names: Vec<String> = pairs.iter().map(|(key, _)| format!("\"{key}\"")).collect();
    let placeholders: Vec<String> = (1..=pairs.len()).map(|n| format!("${n}")).collect();
    let sql = format!(
        "INSERT INTO \"{table}\" ({}) VALUES ({}) RETURNING *",
        names.join(", "),
        placeholders.join(", ")
    );
    let mut statement = sqlx::query(&sql);
    for (key, value) in &pairs {
        statement = bind_by_type(statement, value, &types[key]);
    }
    let row = statement.fetch_one(&state.pool).await.map_err(|error| {
        tracing::error!(error = %error, table = table, "catalog create failed");
        ApiError::Internal
    })?;
    Ok((
        StatusCode::CREATED,
        Json(sqlx::Row::get::<Value, _>(&row, "id")),
    ))
}

async fn generic_update(
    State(state): State<Arc<AppState>>,
    table: &'static str,
    id: String,
    body: Value,
) -> Result<Json<Value>, ApiError> {
    let types = table_columns(&state.pool, table).await?;
    let object = body.as_object().cloned().unwrap_or_default();
    let pairs: Vec<(String, Value)> = object
        .into_iter()
        .filter(|(key, _)| types.contains_key(key) && key != "id")
        .collect();
    if pairs.is_empty() {
        return Err(ApiError::BadRequest("No valid fields".to_string()));
    }
    let assignments: Vec<String> = pairs
        .iter()
        .enumerate()
        .map(|(i, (key, _))| format!("\"{key}\"=${}", i + 1))
        .collect();
    let sql = format!(
        "UPDATE \"{table}\" SET {} WHERE id=${}",
        assignments.join(", "),
        pairs.len() + 1
    );
    let mut statement = sqlx::query(&sql);
    for (key, value) in &pairs {
        statement = bind_by_type(statement, value, &types[key]);
    }
    statement = statement.bind(id.clone());
    let result = statement
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id })))
}

async fn generic_delete(
    State(state): State<Arc<AppState>>,
    table: &'static str,
    id: String,
) -> Result<StatusCode, ApiError> {
    let types = table_columns(&state.pool, table).await?;
    let sql = if types.contains_key("deletedAt") {
        format!("UPDATE \"{table}\" SET \"deletedAt\"=NOW() WHERE id=$1")
    } else {
        format!("DELETE FROM \"{table}\" WHERE id=$1")
    };
    let result = sqlx::query(&sql)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

macro_rules! list_handler {
    ($name:ident, $table:literal) => {
        async fn $name(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
            generic_list(State(state), $table).await
        }
    };
}
macro_rules! create_handler {
    ($name:ident, $table:literal) => {
        async fn $name(
            State(state): State<Arc<AppState>>,
            Json(body): Json<Value>,
        ) -> Result<(StatusCode, Json<Value>), ApiError> {
            generic_create(State(state), $table, body).await
        }
    };
}
macro_rules! update_handler {
    ($name:ident, $table:literal) => {
        async fn $name(
            State(state): State<Arc<AppState>>,
            Path(id): Path<String>,
            Json(body): Json<Value>,
        ) -> Result<Json<Value>, ApiError> {
            generic_update(State(state), $table, id, body).await
        }
    };
}
macro_rules! delete_handler {
    ($name:ident, $table:literal) => {
        async fn $name(
            State(state): State<Arc<AppState>>,
            Path(id): Path<String>,
        ) -> Result<StatusCode, ApiError> {
            generic_delete(State(state), $table, id).await
        }
    };
}

create_handler!(create_generic_item, "MenuItem");
update_handler!(update_generic_item, "MenuItem");
list_handler!(list_variants, "MenuVariant");
create_handler!(create_variant, "MenuVariant");
update_handler!(update_variant, "MenuVariant");
delete_handler!(delete_variant, "MenuVariant");
list_handler!(list_modifiers, "Addon");
create_handler!(create_modifier, "Addon");
update_handler!(update_modifier, "Addon");
delete_handler!(delete_modifier, "Addon");
list_handler!(list_addon_groups, "AddonGroup");
create_handler!(create_addon_group, "AddonGroup");
update_handler!(update_addon_group, "AddonGroup");
delete_handler!(delete_addon_group, "AddonGroup");

async fn delete_recipe(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "Recipe" WHERE id=$1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_schedules(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (SELECT * FROM "MenuAvailabilitySchedule" WHERE "menuItemId"=$1) t"#)
        .bind(&id).fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

async fn delete_schedule(
    State(state): State<Arc<AppState>>,
    Path((_item, schedule)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "MenuAvailabilitySchedule" WHERE id=$1"#)
        .bind(&schedule)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_branch_price(
    State(state): State<Arc<AppState>>,
    Path((_item, branch)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "BranchMenuPrice" WHERE "menuItemId"=$1 AND "branchId"=$2"#)
        .bind(&_item)
        .bind(&branch)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_branch_prices(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object(
             'id', bp.id, 'menuItemId', bp."menuItemId", 'branchId', bp."branchId",
             'price', bp.price::float8, 'active', bp.active,
             'branch', CASE WHEN b.id IS NULL THEN NULL ELSE
               json_build_object('id', b.id, 'name', b.name, 'code', b.code) END
           ) AS value
           FROM "BranchMenuPrice" bp
           LEFT JOIN "Branch" b ON b.id = bp."branchId" AND b."deletedAt" IS NULL
           WHERE bp."menuItemId" = $1 ORDER BY b.name, bp.id"#,
    )
    .bind(&id)
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "branch price list failed");
        ApiError::Internal
    })?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn save_branch_price(
    State(state): State<Arc<AppState>>,
    Path((item, branch)): Path<(String, String)>,
    Json(req): Json<BranchPriceInput>,
) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(
        r#"INSERT INTO "BranchMenuPrice" (id,"branchId","menuItemId",price,active,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4::numeric,$5,NOW(),NOW())
           ON CONFLICT ("branchId","menuItemId") DO UPDATE
             SET price=EXCLUDED.price, active=EXCLUDED.active, "updatedAt"=NOW()
           RETURNING json_build_object('id', id, 'menuItemId', "menuItemId",
             'branchId', "branchId", 'price', price::float8, 'active', active) AS value"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&branch)
    .bind(&item)
    .bind(req.price)
    .bind(req.active)
    .fetch_one(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "branch price save failed");
        ApiError::Internal
    })?;
    Ok(Json(row.get("value")))
}

async fn create_schedule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ScheduleInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let day = req
        .day_of_week
        .ok_or_else(|| ApiError::BadRequest("dayOfWeek is required".to_string()))?;
    let start = req
        .start_minute
        .ok_or_else(|| ApiError::BadRequest("startMinute is required".to_string()))?;
    let end = req
        .end_minute
        .ok_or_else(|| ApiError::BadRequest("endMinute is required".to_string()))?;
    let enabled = req
        .enabled
        .ok_or_else(|| ApiError::BadRequest("enabled is required".to_string()))?;
    let row = sqlx::query(
        r#"INSERT INTO "MenuAvailabilitySchedule"
             (id,"menuItemId","branchId","dayOfWeek","startMinute","endMinute",enabled,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6,$7,NOW(),NOW())
           RETURNING json_build_object('id', id, 'menuItemId', "menuItemId",
             'branchId', "branchId", 'dayOfWeek', "dayOfWeek",
             'startMinute', "startMinute", 'endMinute', "endMinute", 'enabled', enabled) AS value"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&id)
    .bind(req.branch_id.flatten())
    .bind(day)
    .bind(start)
    .bind(end)
    .bind(enabled)
    .fetch_one(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "schedule create failed");
        ApiError::Internal
    })?;
    Ok((StatusCode::CREATED, Json(row.get("value"))))
}

async fn update_schedule(
    State(state): State<Arc<AppState>>,
    Path((item, schedule)): Path<(String, String)>,
    Json(req): Json<ScheduleInput>,
) -> Result<Json<Value>, ApiError> {
    let set_branch = req.branch_id.is_some();
    let row = sqlx::query(
        r#"UPDATE "MenuAvailabilitySchedule" SET
             "branchId"=CASE WHEN $2 THEN $3 ELSE "branchId" END,
             "dayOfWeek"=COALESCE($4,"dayOfWeek"),
             "startMinute"=COALESCE($5,"startMinute"),
             "endMinute"=COALESCE($6,"endMinute"),
             enabled=COALESCE($7,enabled), "updatedAt"=NOW()
           WHERE id=$1 AND "menuItemId"=$8
           RETURNING json_build_object('id', id, 'menuItemId', "menuItemId",
             'branchId', "branchId", 'dayOfWeek', "dayOfWeek",
             'startMinute', "startMinute", 'endMinute', "endMinute", 'enabled', enabled) AS value"#,
    )
    .bind(&schedule)
    .bind(set_branch)
    .bind(req.branch_id.flatten())
    .bind(req.day_of_week)
    .bind(req.start_minute)
    .bind(req.end_minute)
    .bind(req.enabled)
    .bind(&item)
    .fetch_optional(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "schedule update failed");
        ApiError::Internal
    })?
    .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn save_item_image(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ImageInput>,
) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(
        r#"UPDATE "MenuItem" SET "imageUrl"=$2, "imageAlt"=$3, "imageCredit"=$4,
             "updatedAt"=NOW()
           WHERE id=$1 AND "deletedAt" IS NULL
           RETURNING json_build_object('imageUrl', "imageUrl", 'imageAlt', "imageAlt",
             'imageCredit', "imageCredit") AS value"#,
    )
    .bind(&id)
    .bind(req.image_url)
    .bind(req.image_alt)
    .bind(req.image_credit)
    .fetch_optional(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "image metadata save failed");
        ApiError::Internal
    })?
    .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn create_item_variant(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<VariantInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest("Variant name is required".to_string()));
    }
    let row = sqlx::query(
        r#"INSERT INTO "MenuVariant" (id,"menuItemId",name,"priceDelta",sku,available)
           VALUES ($1,$2,$3,$4::numeric,$5,$6)
           RETURNING json_build_object('id', id, 'name', name,
             'priceDelta', "priceDelta"::float8, 'available', available, 'sku', sku) AS value"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&id)
    .bind(name)
    .bind(req.price_delta)
    .bind(req.sku)
    .bind(req.available)
    .fetch_one(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "variant create failed");
        ApiError::Internal
    })?;
    Ok((StatusCode::CREATED, Json(row.get("value"))))
}

async fn update_item_variant(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<VariantInput>,
) -> Result<Json<Value>, ApiError> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest("Variant name is required".to_string()));
    }
    let row = sqlx::query(
        r#"UPDATE "MenuVariant" SET name=$2, "priceDelta"=$3::numeric,
             sku=$4, available=$5
           WHERE id=$1
           RETURNING json_build_object('id', id, 'name', name,
             'priceDelta', "priceDelta"::float8, 'available', available, 'sku', sku) AS value"#,
    )
    .bind(&id)
    .bind(name)
    .bind(req.price_delta)
    .bind(req.sku)
    .bind(req.available)
    .fetch_optional(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "variant update failed");
        ApiError::Internal
    })?
    .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn create_addon(
    State(state): State<Arc<AppState>>,
    Path(group): Path<String>,
    Json(req): Json<AddonInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest("Addon name is required".to_string()));
    }
    let row = sqlx::query(
        r#"INSERT INTO "Addon" (id,"groupId",name,price,available)
           VALUES ($1,$2,$3,$4::numeric,$5)
           RETURNING json_build_object('id', id, 'name', name,
             'price', price::float8, 'available', available) AS value"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&group)
    .bind(name)
    .bind(req.price)
    .bind(req.available)
    .fetch_one(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "addon create failed");
        ApiError::Internal
    })?;
    Ok((StatusCode::CREATED, Json(row.get("value"))))
}

async fn update_addon(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<AddonInput>,
) -> Result<Json<Value>, ApiError> {
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest("Addon name is required".to_string()));
    }
    let row = sqlx::query(
        r#"UPDATE "Addon" SET name=$2, price=$3::numeric, available=$4
           WHERE id=$1
           RETURNING json_build_object('id', id, 'name', name,
             'price', price::float8, 'available', available) AS value"#,
    )
    .bind(&id)
    .bind(name)
    .bind(req.price)
    .bind(req.available)
    .fetch_optional(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "addon update failed");
        ApiError::Internal
    })?
    .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn attach_addon_group(
    State(state): State<Arc<AppState>>,
    Path((item, group)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let result = sqlx::query(
        r#"INSERT INTO "MenuItemAddonGroup" ("menuItemId","addonGroupId")
           VALUES ($1,$2) ON CONFLICT DO NOTHING"#,
    )
    .bind(&item)
    .bind(&group)
    .execute(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "addon group attach failed");
        ApiError::Internal
    })?;
    if result.rows_affected() == 0 {
        return Err(ApiError::Conflict(
            "Addon group already attached".to_string(),
        ));
    }
    Ok(StatusCode::CREATED)
}

async fn detach_addon_group(
    State(state): State<Arc<AppState>>,
    Path((item, group)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let result = sqlx::query(
        r#"DELETE FROM "MenuItemAddonGroup" WHERE "menuItemId"=$1 AND "addonGroupId"=$2"#,
    )
    .bind(&item)
    .bind(&group)
    .execute(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "addon group detach failed");
        ApiError::Internal
    })?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_recipes(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let sql = format!("{RECIPE_VALUE_SQL} ORDER BY r.name, r.id LIMIT 200");
    let rows = sqlx::query(&sql)
        .fetch_all(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "recipe list failed");
            ApiError::Internal
        })?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn get_recipe(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(recipe_json(&state.pool, &id).await?))
}

async fn create_recipe(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RecipeInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.menu_item_id.trim().is_empty() {
        return Err(ApiError::BadRequest("menuItemId is required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    let mut tx = state.pool.begin().await.map_err(|error| {
        tracing::error!(error = %error, "recipe transaction failed");
        ApiError::Internal
    })?;
    sqlx::query(r#"INSERT INTO "Recipe" (id,"menuItemId",name) VALUES ($1,$2,$3)"#)
        .bind(&id)
        .bind(req.menu_item_id.trim())
        .bind(req.name.as_deref())
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "recipe create failed");
            ApiError::Internal
        })?;
    for item in &req.items {
        sqlx::query(
            r#"INSERT INTO "RecipeItem" (id,"recipeId","ingredientId",quantity,unit)
               VALUES ($1,$2,$3,$4::numeric,$5)"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&id)
        .bind(item.ingredient_id.trim())
        .bind(item.quantity)
        .bind(item.unit.trim())
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "recipe item create failed");
            ApiError::Internal
        })?;
    }
    tx.commit().await.map_err(|error| {
        tracing::error!(error = %error, "recipe commit failed");
        ApiError::Internal
    })?;
    Ok((
        StatusCode::CREATED,
        Json(recipe_json(&state.pool, &id).await?),
    ))
}

async fn update_recipe(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<RecipeInput>,
) -> Result<Json<Value>, ApiError> {
    if req.menu_item_id.trim().is_empty() {
        return Err(ApiError::BadRequest("menuItemId is required".to_string()));
    }
    let mut tx = state.pool.begin().await.map_err(|error| {
        tracing::error!(error = %error, "recipe transaction failed");
        ApiError::Internal
    })?;
    let result = sqlx::query(r#"UPDATE "Recipe" SET "menuItemId"=$2, name=$3 WHERE id=$1"#)
        .bind(&id)
        .bind(req.menu_item_id.trim())
        .bind(req.name.as_deref())
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "recipe update failed");
            ApiError::Internal
        })?;
    if result.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    sqlx::query(r#"DELETE FROM "RecipeItem" WHERE "recipeId"=$1"#)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "recipe item clear failed");
            ApiError::Internal
        })?;
    for item in &req.items {
        sqlx::query(
            r#"INSERT INTO "RecipeItem" (id,"recipeId","ingredientId",quantity,unit)
               VALUES ($1,$2,$3,$4::numeric,$5)"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&id)
        .bind(item.ingredient_id.trim())
        .bind(item.quantity)
        .bind(item.unit.trim())
        .execute(&mut *tx)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "recipe item create failed");
            ApiError::Internal
        })?;
    }
    tx.commit().await.map_err(|error| {
        tracing::error!(error = %error, "recipe commit failed");
        ApiError::Internal
    })?;
    Ok(Json(recipe_json(&state.pool, &id).await?))
}

async fn export_menu_csv(
    State(state): State<Arc<AppState>>,
) -> Result<impl axum::response::IntoResponse, ApiError> {
    let rows = sqlx::query(
        r#"SELECT mi.id,
             COALESCE(c.name,'') AS category, mi.name,
             COALESCE(mi.description,'') AS description,
             mi.price::float8 AS price, mi.cost::float8 AS cost,
             mi."taxRate"::float8 AS "taxRate", mi.station,
             mi.available, mi."isVeg" AS "isVeg",
             COALESCE(mi."imageUrl",'') AS "imageUrl",
             COALESCE(mi."imageAlt",'') AS "imageAlt",
             COALESCE(mi."imageCredit",'') AS "imageCredit"
           FROM "MenuItem" mi
           LEFT JOIN "MenuCategory" c ON c.id = mi."categoryId" AND c."deletedAt" IS NULL
           WHERE mi."deletedAt" IS NULL ORDER BY category, mi.name LIMIT 1000"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "menu csv export failed");
        ApiError::Internal
    })?;
    let mut csv =
        "id,category,name,description,price,cost,taxRate,station,available,veg,imageUrl,imageAlt,imageCredit\r\n"
            .to_string();
    for row in rows {
        let values = [
            row.get::<String, _>("id"),
            row.get::<String, _>("category"),
            row.get::<String, _>("name"),
            row.get::<String, _>("description"),
            row.get::<f64, _>("price").to_string(),
            row.get::<f64, _>("cost").to_string(),
            row.get::<f64, _>("taxRate").to_string(),
            row.get::<String, _>("station"),
            row.get::<bool, _>("available").to_string(),
            row.get::<bool, _>("isVeg").to_string(),
            row.get::<String, _>("imageUrl"),
            row.get::<String, _>("imageAlt"),
            row.get::<String, _>("imageCredit"),
        ];
        let line: Vec<String> = values.iter().map(|value| csv_escape(value)).collect();
        csv.push_str(&line.join(","));
        csv.push_str("\r\n");
    }
    Ok((
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/csv; charset=utf-8"),
        )],
        csv,
    ))
}

async fn import_menu_csv(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CsvImportInput>,
) -> Result<Json<Value>, ApiError> {
    let rows = parse_csv(&req.csv)?;
    let Some(header) = rows.first() else {
        return Ok(Json(
            json!({ "dryRun": req.dry_run, "total": 0, "created": 0, "updated": 0 }),
        ));
    };
    let mut positions = HashMap::new();
    for (index, name) in header.iter().enumerate() {
        positions.insert(name.trim().to_lowercase(), index);
    }
    for key in ["category", "name", "price"] {
        if !positions.contains_key(key) {
            return Err(ApiError::BadRequest(format!(
                "Missing required column: {key}"
            )));
        }
    }
    let mut created = 0;
    let mut updated = 0;
    let mut category_ids: HashMap<String, String> = HashMap::new();
    for cells in rows.iter().skip(1) {
        let category = csv_field(&positions, cells, "category");
        let name = csv_field(&positions, cells, "name");
        if category.is_empty() {
            return Err(ApiError::BadRequest("category is required".to_string()));
        }
        if name.is_empty() {
            return Err(ApiError::BadRequest("name is required".to_string()));
        }
        let price = csv_number(csv_field(&positions, cells, "price"), "price")?;
        let cost = csv_number(csv_field(&positions, cells, "cost"), "cost")?;
        let tax_rate = csv_number(csv_field(&positions, cells, "taxRate"), "taxRate")?;
        let station = match csv_field(&positions, cells, "station") {
            "" => "MAIN",
            value => value,
        };
        let available = match csv_field(&positions, cells, "available") {
            "" => true,
            value => csv_bool(value),
        };
        let veg = match csv_field(&positions, cells, "veg") {
            "" => true,
            value => csv_bool(value),
        };
        let description = csv_field(&positions, cells, "description");
        let image_url = csv_field(&positions, cells, "imageUrl");
        let image_alt = csv_field(&positions, cells, "imageAlt");
        let image_credit = csv_field(&positions, cells, "imageCredit");

        let category_id = if let Some(id) = category_ids.get(category) {
            id.clone()
        } else {
            let existing: Option<String> = sqlx::query_scalar(
                r#"SELECT id FROM "MenuCategory" WHERE name=$1 AND "deletedAt" IS NULL
                   ORDER BY "sortOrder", id LIMIT 1"#,
            )
            .bind(category)
            .fetch_optional(&state.pool)
            .await
            .map_err(|error| {
                tracing::error!(error = %error, "category lookup failed");
                ApiError::Internal
            })?;
            let is_new = existing.is_none();
            let id = existing.unwrap_or_else(|| Uuid::new_v4().to_string());
            if is_new && !req.dry_run {
                sqlx::query(
                    r#"INSERT INTO "MenuCategory" (id,name,"sortOrder",active,"createdAt","updatedAt")
                       VALUES ($1,$2,0,true,NOW(),NOW())"#,
                )
                .bind(&id)
                .bind(category)
                .execute(&state.pool)
                .await
                .map_err(|error| {
                    tracing::error!(error = %error, "category create failed");
                    ApiError::Internal
                })?;
            }
            category_ids.insert(category.to_string(), id.clone());
            id
        };

        let existing_item: Option<String> = match csv_field(&positions, cells, "id") {
            "" => None,
            item_id => sqlx::query_scalar(
                r#"SELECT id FROM "MenuItem" WHERE id=$1 AND "deletedAt" IS NULL"#,
            )
            .bind(item_id)
            .fetch_optional(&state.pool)
            .await
            .map_err(|error| {
                tracing::error!(error = %error, "menu item lookup failed");
                ApiError::Internal
            })?,
        };
        if let Some(item_id) = existing_item {
            if !req.dry_run {
                sqlx::query(
                    r#"UPDATE "MenuItem" SET "categoryId"=$2, name=$3, description=$4,
                         price=$5::numeric, cost=$6::numeric, "taxRate"=$7::numeric,
                         station=$8, available=$9, "isVeg"=$10, "imageUrl"=$11,
                         "imageAlt"=$12, "imageCredit"=$13, "updatedAt"=NOW()
                       WHERE id=$1"#,
                )
                .bind(&item_id)
                .bind(&category_id)
                .bind(name)
                .bind(description)
                .bind(price)
                .bind(cost)
                .bind(tax_rate)
                .bind(station)
                .bind(available)
                .bind(veg)
                .bind(image_url)
                .bind(image_alt)
                .bind(image_credit)
                .execute(&state.pool)
                .await
                .map_err(|error| {
                    tracing::error!(error = %error, "menu item update failed");
                    ApiError::Internal
                })?;
            }
            updated += 1;
        } else {
            if !req.dry_run {
                sqlx::query(
                    r#"INSERT INTO "MenuItem"
                         (id,"categoryId",name,description,price,cost,"taxRate",station,
                          available,"isVeg","imageUrl","imageAlt","imageCredit","createdAt","updatedAt")
                       VALUES ($1,$2,$3,$4,$5::numeric,$6::numeric,$7::numeric,$8,$9,$10,$11,$12,$13,NOW(),NOW())"#,
                )
                .bind(Uuid::new_v4().to_string())
                .bind(&category_id)
                .bind(name)
                .bind(description)
                .bind(price)
                .bind(cost)
                .bind(tax_rate)
                .bind(station)
                .bind(available)
                .bind(veg)
                .bind(image_url)
                .bind(image_alt)
                .bind(image_credit)
                .execute(&state.pool)
                .await
                .map_err(|error| {
                    tracing::error!(error = %error, "menu item create failed");
                    ApiError::Internal
                })?;
            }
            created += 1;
        }
    }
    Ok(Json(json!({
        "dryRun": req.dry_run,
        "total": rows.len() - 1,
        "created": created,
        "updated": updated,
    })))
}

fn app(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .route(
            "/api/v1/categories",
            get(list_categories).post(create_category),
        )
        .route(
            "/api/v1/menu-items",
            get(list_items).post(create_generic_item),
        )
        .route(
            "/api/v1/menu-items/:id",
            get(get_item).put(update_generic_item).delete(delete_item),
        )
        .route("/api/v1/recipes", get(list_recipes).post(create_recipe))
        .route(
            "/api/v1/recipes/:id",
            get(get_recipe).put(update_recipe).delete(delete_recipe),
        )
        .route(
            "/api/v1/menu-items/:id/schedules",
            get(list_schedules).post(create_schedule),
        )
        .route(
            "/api/v1/menu-items/:id/schedules/:sid",
            axum::routing::put(update_schedule).delete(delete_schedule),
        )
        .route(
            "/api/v1/menu-items/:id/branch-prices",
            get(list_branch_prices),
        )
        .route(
            "/api/v1/menu-items/:id/branch-prices/:bid",
            axum::routing::put(save_branch_price).delete(delete_branch_price),
        )
        .route(
            "/api/v1/menu-items/:id/image",
            axum::routing::put(save_item_image),
        )
        .route(
            "/api/v1/menu-items/:id/variants",
            axum::routing::post(create_item_variant),
        )
        .route(
            "/api/v1/menu-items/variants/:vid",
            axum::routing::put(update_item_variant).delete(delete_variant),
        )
        .route(
            "/api/v1/menu-items/addons/:aid",
            axum::routing::put(update_addon).delete(delete_modifier),
        )
        .route("/api/v1/variants", get(list_variants).post(create_variant))
        .route(
            "/api/v1/variants/:id",
            axum::routing::put(update_variant).delete(delete_variant),
        )
        .route(
            "/api/v1/modifiers",
            get(list_modifiers).post(create_modifier),
        )
        .route(
            "/api/v1/modifiers/:id",
            axum::routing::put(update_modifier).delete(delete_modifier),
        )
        .route(
            "/api/v1/menu-items/addon-groups",
            get(list_addon_groups).post(create_addon_group),
        )
        .route(
            "/api/v1/menu-items/addon-groups/:gid",
            axum::routing::put(update_addon_group).delete(delete_addon_group),
        )
        .route(
            "/api/v1/menu-items/addon-groups/:gid/addons",
            axum::routing::post(create_addon),
        )
        .route(
            "/api/v1/menu-items/:id/addon-groups/:gid",
            axum::routing::post(attach_addon_group).delete(detach_addon_group),
        )
        .route("/api/v1/menu-csv/export", get(export_menu_csv))
        .route(
            "/api/v1/menu-csv/import",
            axum::routing::post(import_menu_csv),
        )
        .route("/api/v1/menu/csv/export", get(export_menu_csv))
        .route(
            "/api/v1/menu/csv/import",
            axum::routing::post(import_menu_csv),
        )
        .with_state(state)
}

#[tokio::main]
async fn main() {
    skyview_observability::init("catalog-service");
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8003);
    let state = Arc::new(AppState { pool: pool() });
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind catalog service");
    tracing::info!(port, "catalog service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("catalog service failed");
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn camel_case_payloads_map_to_dtos() {
        let price: BranchPriceInput =
            serde_json::from_value(json!({ "price": 199.5, "active": true })).unwrap();
        assert_eq!(price.price, 199.5);
        assert!(price.active);

        let image: ImageInput =
            serde_json::from_value(json!({ "imageUrl": "u", "imageAlt": "a", "imageCredit": "c" }))
                .unwrap();
        assert_eq!(image.image_url.as_deref(), Some("u"));
        assert_eq!(image.image_alt.as_deref(), Some("a"));
        assert_eq!(image.image_credit.as_deref(), Some("c"));

        let variant: VariantInput = serde_json::from_value(
            json!({ "name": "Large", "priceDelta": 50, "sku": "L", "available": false }),
        )
        .unwrap();
        assert_eq!(variant.name, "Large");
        assert_eq!(variant.price_delta, 50.0);
        assert_eq!(variant.sku.as_deref(), Some("L"));
        assert!(!variant.available);

        let addon: AddonInput =
            serde_json::from_value(json!({ "name": "Extra", "price": 10 })).unwrap();
        assert_eq!(addon.name, "Extra");
        assert_eq!(addon.price, 10.0);
        assert!(addon.available);

        let recipe: RecipeInput = serde_json::from_value(json!({
            "menuItemId": "item-1",
            "name": "R",
            "items": [{ "ingredientId": "ing-1", "quantity": 2.5, "unit": "kg" }],
        }))
        .unwrap();
        assert_eq!(recipe.menu_item_id, "item-1");
        assert_eq!(recipe.name.as_deref(), Some("R"));
        assert_eq!(recipe.items[0].ingredient_id, "ing-1");
        assert_eq!(recipe.items[0].quantity, 2.5);
        assert_eq!(recipe.items[0].unit, "kg");
    }

    #[test]
    fn schedule_distinguishes_missing_and_null_branch() {
        let missing: ScheduleInput = serde_json::from_value(json!({
            "dayOfWeek": 1, "startMinute": 600, "endMinute": 1200, "enabled": true,
        }))
        .unwrap();
        assert!(missing.branch_id.is_none());
        assert_eq!(missing.day_of_week, Some(1));

        let cleared: ScheduleInput = serde_json::from_value(json!({ "branchId": null })).unwrap();
        assert_eq!(cleared.branch_id, Some(None));

        let set: ScheduleInput = serde_json::from_value(json!({ "branchId": "b-1" })).unwrap();
        assert_eq!(set.branch_id, Some(Some("b-1".to_string())));
    }

    #[tokio::test]
    async fn routes_register_without_conflict() {
        let pool = sqlx::postgres::PgPoolOptions::new()
            .connect_lazy("postgres://catalog:catalog@localhost/catalog")
            .unwrap();
        let _ = app(Arc::new(AppState { pool }));
    }

    #[test]
    fn csv_import_payload_and_quoting() {
        let input: CsvImportInput =
            serde_json::from_value(json!({ "csv": "a,b\n1,2", "dryRun": true })).unwrap();
        assert_eq!(input.csv, "a,b\n1,2");
        assert!(input.dry_run);
        assert_eq!(csv_escape("plain"), "plain");
        assert_eq!(csv_escape("a,\"b\""), "\"a,\"\"b\"\"\"");
    }
}

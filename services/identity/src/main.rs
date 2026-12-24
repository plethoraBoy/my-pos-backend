use axum::{
    extract::{Extension, Path, Query, Request, State},
    http::{header, HeaderMap, StatusCode},
    middleware::{self, Next},
    routing::get,
    Json, Router,
};
use jsonwebtoken::{decode, encode, DecodingKey, EncodingKey, Header as JwtHeader, Validation};
use serde::{Deserialize, Serialize};
use serde_json::{json, Value};
use skyview_auth::{verify_access, Claims};
use skyview_common::ApiError;
use sqlx::{PgPool, Row};
use std::{net::SocketAddr, sync::Arc, time::Duration};
use uuid::Uuid;

const ACCESS_TTL: i64 = 15 * 60;
const REFRESH_TTL: i64 = 7 * 24 * 60 * 60;

#[derive(Clone)]
struct AppState {
    pool: PgPool,
    jwt_secret: String,
    refresh_secret: String,
}

#[derive(Deserialize)]
struct LoginRequest {
    #[serde(alias = "email")]
    identifier: String,
    password: String,
}

#[derive(Deserialize)]
struct RefreshRequest {
    #[serde(rename = "refreshToken", alias = "refresh_token")]
    refresh_token: String,
}

#[derive(Serialize)]
struct TokenPair {
    #[serde(rename = "accessToken")]
    access_token: String,
    #[serde(rename = "refreshToken")]
    refresh_token: String,
}

struct UserAccount {
    id: String,
    email: String,
    name: String,
    password_hash: String,
    role_id: String,
    role: String,
}

const USER_COLUMNS: &str = r#"SELECT u.id, u.email, u.name, u."passwordHash", u."roleId",
        r.name AS role_name
    FROM "User" u JOIN "Role" r ON r.id = u."roleId""#;

async fn fetch_user(
    pool: &PgPool,
    by_id: bool,
    value: &str,
) -> Result<Option<UserAccount>, ApiError> {
    let where_clause = if by_id {
        r#" WHERE u.id = $1 AND u.active = true AND u."deletedAt" IS NULL"#
    } else {
        r#" WHERE (lower(u.email) = lower($1) OR lower(u.username) = lower($1))
            AND u.active = true AND u."deletedAt" IS NULL"#
    };
    let row = sqlx::query(&format!("{USER_COLUMNS}{where_clause}"))
        .bind(value)
        .fetch_optional(pool)
        .await
        .map_err(|error| {
            tracing::error!(error = %error, "identity user lookup failed");
            ApiError::Internal
        })?;
    Ok(row.map(|row| UserAccount {
        id: row.get("id"),
        email: row.get("email"),
        name: row.get("name"),
        password_hash: row.get("passwordHash"),
        role_id: row.get("roleId"),
        role: row.get("role_name"),
    }))
}

async fn user_payload(pool: &PgPool, user: &UserAccount) -> Result<Value, ApiError> {
    let rows = sqlx::query(
        r#"SELECT p.key FROM "Permission" p
           JOIN "RolePermission" rp ON rp."permissionId" = p.id
           WHERE rp."roleId" = $1 ORDER BY p.key"#,
    )
    .bind(&user.role_id)
    .fetch_all(pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "permission lookup failed");
        ApiError::Internal
    })?;
    let permissions: Vec<String> = rows.iter().map(|row| row.get("key")).collect();
    let branch: Option<(Option<String>, Option<String>)> = sqlx::query_as(
        r#"SELECT u."branchId", b.name FROM "User" u
           LEFT JOIN "Branch" b ON b.id = u."branchId" WHERE u.id = $1"#,
    )
    .bind(&user.id)
    .fetch_optional(pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(json!({
        "id": user.id,
        "name": user.name,
        "email": user.email,
        "username": user.email,
        "role": user.role,
        "roleId": user.role_id,
        "branchId": branch.as_ref().map(|b| b.0.clone()),
        "branchName": branch.as_ref().map(|b| b.1.clone()),
        "permissions": permissions,
    }))
}

fn make_claims(user: &UserAccount, typ: &str, ttl: i64) -> Claims {
    Claims {
        sub: user.id.clone(),
        email: user.email.clone(),
        role_id: user.role_id.clone(),
        role: user.role.clone(),
        typ: typ.to_string(),
        jti: Uuid::new_v4().to_string(),
        exp: (chrono::Utc::now() + chrono::Duration::seconds(ttl)).timestamp() as usize,
    }
}

fn encode_token(claims: &Claims, secret: &str) -> Result<String, ApiError> {
    encode(
        &JwtHeader::default(),
        claims,
        &EncodingKey::from_secret(secret.as_bytes()),
    )
    .map_err(|_| ApiError::Internal)
}

async fn issue_tokens(
    state: &AppState,
    user: &UserAccount,
    headers: &HeaderMap,
) -> Result<TokenPair, ApiError> {
    let access = make_claims(user, "access", ACCESS_TTL);
    let refresh = make_claims(user, "refresh", REFRESH_TTL);
    let family_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "RefreshToken" (id, "userId", jti, "tokenHash", "familyId", "expiresAt", ip, "userAgent", "createdAt")
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,NOW())"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&user.id)
    .bind(&refresh.jti)
    .bind(sha256(&refresh.jti).iter().map(|byte| format!("{byte:02x}")).collect::<String>())
    .bind(&family_id)
    .bind(chrono::Utc::now().naive_utc() + chrono::Duration::seconds(REFRESH_TTL))
    .bind(headers.get("x-forwarded-for").and_then(|v| v.to_str().ok()).map(str::to_string))
    .bind(headers.get(header::USER_AGENT).and_then(|v| v.to_str().ok()).map(str::to_string))
    .execute(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "refresh token insert failed");
        ApiError::Internal
    })?;
    Ok(TokenPair {
        access_token: encode_token(&access, &state.jwt_secret)?,
        refresh_token: encode_token(&refresh, &state.refresh_secret)?,
    })
}

fn sha256(value: &str) -> [u8; 32] {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(value.as_bytes());
    let result = hasher.finalize();
    let mut bytes = [0u8; 32];
    bytes.copy_from_slice(&result);
    bytes
}

async fn login(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<LoginRequest>,
) -> Result<Json<Value>, ApiError> {
    let user = fetch_user(&state.pool, false, &req.identifier)
        .await?
        .ok_or(ApiError::Unauthorized)?;
    let valid = bcrypt::verify(&req.password, &user.password_hash).unwrap_or(false);
    if !valid {
        return Err(ApiError::Unauthorized);
    }
    let tokens = issue_tokens(&state, &user, &headers).await?;
    Ok(Json(
        json!({ "user": user_payload(&state.pool, &user).await?, "accessToken": tokens.access_token, "refreshToken": tokens.refresh_token }),
    ))
}

async fn refresh(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RefreshRequest>,
) -> Result<Json<Value>, ApiError> {
    let data = decode::<Claims>(
        &req.refresh_token,
        &DecodingKey::from_secret(state.refresh_secret.as_bytes()),
        &Validation::default(),
    )
    .map_err(|_| ApiError::Unauthorized)?;
    if data.claims.typ != "refresh" {
        return Err(ApiError::Unauthorized);
    }
    let row = sqlx::query(
        r#"SELECT "userId" FROM "RefreshToken" WHERE jti = $1 AND "revokedAt" IS NULL"#,
    )
    .bind(&data.claims.jti)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::Unauthorized)?;
    let user_id: String = row.get("userId");
    let user = fetch_user(&state.pool, true, &user_id)
        .await?
        .ok_or(ApiError::Unauthorized)?;
    sqlx::query(r#"UPDATE "RefreshToken" SET "revokedAt" = NOW() WHERE jti = $1"#)
        .bind(&data.claims.jti)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    let tokens = issue_tokens(&state, &user, &HeaderMap::new()).await?;
    Ok(Json(
        json!({ "accessToken": tokens.access_token, "refreshToken": tokens.refresh_token }),
    ))
}

async fn logout(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RefreshRequest>,
) -> Result<Json<Value>, ApiError> {
    if let Ok(data) = decode::<Claims>(
        &req.refresh_token,
        &DecodingKey::from_secret(state.refresh_secret.as_bytes()),
        &Validation::default(),
    ) {
        sqlx::query(r#"UPDATE "RefreshToken" SET "revokedAt" = NOW() WHERE jti = $1"#)
            .bind(&data.claims.jti)
            .execute(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    Ok(Json(json!({ "success": true })))
}

async fn me(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    let user = fetch_user(&state.pool, true, &claims.sub)
        .await?
        .ok_or(ApiError::Unauthorized)?;
    Ok(Json(
        json!({ "user": user_payload(&state.pool, &user).await? }),
    ))
}

const USER_JSON: &str = r#"SELECT json_build_object('id', u.id, 'name', u.name, 'email', u.email,
        'username', u.username, 'roleId', u."roleId",
        'role', json_build_object('id', r.id, 'name', r.name),
        'branchId', u."branchId", 'active', u.active,
        'monthlySalary', u."monthlySalary") AS value
    FROM "User" u JOIN "Role" r ON r.id = u."roleId""#;

async fn fetch_user_json(pool: &PgPool, id: &str) -> Result<Value, ApiError> {
    let row = sqlx::query(&format!("{USER_JSON} WHERE u.id = $1"))
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(|_| ApiError::Internal)?
        .ok_or(ApiError::NotFound)?;
    Ok(row.get("value"))
}

async fn list_users(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(&format!("{USER_JSON} ORDER BY u.name LIMIT 200"))
        .fetch_all(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

const ROLE_JSON: &str = r#"SELECT json_build_object('id', r.id, 'name', r.name, 'description', r.description,
        'rolePerms', (SELECT COALESCE(json_agg(json_build_object('permission', json_build_object('key', p.key))), '[]'::json)
            FROM "RolePermission" rp JOIN "Permission" p ON p.id = rp."permissionId" WHERE rp."roleId" = r.id)) AS value
        FROM "Role" r"#;

async fn list_roles(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(&format!("{ROLE_JSON} ORDER BY r.name"))
        .fetch_all(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn fetch_role(pool: &PgPool, id: &str) -> Result<Value, ApiError> {
    let row = sqlx::query(&format!("{ROLE_JSON} WHERE r.id = $1"))
        .bind(id)
        .fetch_optional(pool)
        .await
        .map_err(|_| ApiError::Internal)?
        .ok_or(ApiError::NotFound)?;
    Ok(row.get("value"))
}

async fn get_role(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    Ok(Json(fetch_role(&state.pool, &id).await?))
}

async fn list_permissions(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id', id, 'key', "key", 'label', label) AS value FROM "Permission" ORDER BY "key""#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn auth_middleware(
    State(state): State<Arc<AppState>>,
    mut req: Request,
    next: Next,
) -> Result<axum::response::Response, ApiError> {
    let path = req.uri().path().to_string();
    if path == "/health"
        || path == "/ready"
        || (path.starts_with("/api/v1/auth/") && !path.ends_with("/me"))
    {
        return Ok(next.run(req).await);
    }
    let token = req
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or(ApiError::Unauthorized)?;
    let claims = verify_access(token, &state.jwt_secret).map_err(|_| ApiError::Unauthorized)?;
    req.extensions_mut().insert(claims.claims);
    Ok(next.run(req).await)
}

async fn attendance(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (
               SELECT * FROM "Attendance" ORDER BY "date" DESC LIMIT 200) t"#,
    )
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

#[derive(Deserialize)]
struct ShiftQuery {
    #[serde(rename = "branchId", alias = "branch_id")]
    branch_id: Option<String>,
}

async fn shifts(
    State(state): State<Arc<AppState>>,
    Query(query): Query<ShiftQuery>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (
               SELECT * FROM "Shift" WHERE ($1::text IS NULL OR "branchId" = $1)
               ORDER BY "startTime" DESC LIMIT 200) t"#,
    )
    .bind(query.branch_id.as_deref())
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

#[derive(Deserialize)]
struct ShiftInput {
    #[serde(rename = "userId", alias = "user_id")]
    user_id: String,
    #[serde(rename = "branchId", alias = "branch_id")]
    branch_id: String,
    #[serde(rename = "startTime", alias = "start_time")]
    start_time: Option<String>,
    #[serde(rename = "endTime", alias = "end_time")]
    end_time: Option<String>,
    #[serde(rename = "openingCash", alias = "opening_cash")]
    opening_cash: Option<f64>,
    #[serde(rename = "closingCash", alias = "closing_cash")]
    closing_cash: Option<f64>,
    status: Option<String>,
}

async fn create_shift(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ShiftInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.user_id.trim().is_empty() || req.branch_id.trim().is_empty() {
        return Err(ApiError::BadRequest("User and branch required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    let opening = req.opening_cash.map(|v| format!("{v:.2}"));
    sqlx::query(
        r#"INSERT INTO "Shift" (id,"userId","branchId","startTime","endTime","openingCash","closingCash",status,"createdAt")
           VALUES ($1,$2,$3,COALESCE($4::timestamp,NOW()),$5::timestamp,$6::numeric,$7::numeric,COALESCE($8,'OPEN'),NOW())"#,
    )
    .bind(&id)
    .bind(req.user_id.trim())
    .bind(req.branch_id.trim())
    .bind(req.start_time.as_deref())
    .bind(req.end_time.as_deref())
    .bind(opening.as_deref())
    .bind(req.closing_cash.map(|v| format!("{v:.2}")))
    .bind(req.status.as_deref())
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

async fn update_shift(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ShiftInput>,
) -> Result<Json<Value>, ApiError> {
    let closing = req.closing_cash.map(|v| format!("{v:.2}"));
    let r = sqlx::query(
        r#"UPDATE "Shift" SET "userId"=$1,"branchId"=$2,
               "endTime"=COALESCE($3::timestamp,"endTime"),
               "closingCash"=COALESCE($4::numeric,"closingCash"),status=COALESCE($5,status)
           WHERE id=$6"#,
    )
    .bind(req.user_id.trim())
    .bind(req.branch_id.trim())
    .bind(req.end_time.as_deref())
    .bind(closing.as_deref())
    .bind(req.status.as_deref())
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id })))
}

#[derive(Deserialize)]
struct ClockInInput {
    #[serde(rename = "userId", alias = "user_id")]
    user_id: String,
}

async fn clock_in(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ClockInInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let open: bool = sqlx::query_scalar(
        r#"SELECT EXISTS(SELECT 1 FROM "Attendance" WHERE "userId"=$1 AND "clockOut" IS NULL)"#,
    )
    .bind(req.user_id.trim())
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if open {
        return Err(ApiError::Conflict("Attendance already open".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Attendance" (id,"userId","clockIn","date") VALUES ($1,$2,NOW(),CURRENT_DATE)"#)
        .bind(&id)
        .bind(req.user_id.trim())
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

async fn clock_out(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(
        r#"UPDATE "Attendance" SET "clockOut"=NOW() WHERE id=$1 AND "clockOut" IS NULL"#,
    )
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id })))
}

#[derive(Deserialize, Default)]
struct UserInput {
    name: Option<String>,
    email: Option<String>,
    username: Option<String>,
    password: Option<String>,
    #[serde(rename = "roleId", alias = "role_id")]
    role_id: Option<String>,
    #[serde(rename = "branchId", alias = "branch_id")]
    branch_id: Option<String>,
    #[serde(rename = "monthlySalary", alias = "monthly_salary")]
    monthly_salary: Option<f64>,
}

fn clean(value: Option<String>) -> Option<String> {
    value
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
}

async fn email_taken(pool: &PgPool, email: &str, id: Option<&str>) -> Result<bool, ApiError> {
    let taken: bool = sqlx::query_scalar(
        r#"SELECT EXISTS(SELECT 1 FROM "User" WHERE lower(email)=lower($1) AND ($2::text IS NULL OR id<>$2))"#,
    )
    .bind(email)
    .bind(id)
    .fetch_one(pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(taken)
}

async fn create_user(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<UserInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    require_role_manager(&claims)?;
    let name = clean(req.name).ok_or_else(|| ApiError::BadRequest("Name required".into()))?;
    let email = clean(req.email).ok_or_else(|| ApiError::BadRequest("Email required".into()))?;
    let password =
        clean(req.password).ok_or_else(|| ApiError::BadRequest("Password required".into()))?;
    let role_id = clean(req.role_id).ok_or_else(|| ApiError::BadRequest("Role required".into()))?;
    if email_taken(&state.pool, &email, None).await? {
        return Err(ApiError::Conflict(format!(
            "Email '{email}' already exists"
        )));
    }
    let hash = bcrypt::hash(&password, bcrypt::DEFAULT_COST).map_err(|_| ApiError::Internal)?;
    let id = Uuid::new_v4().to_string();
    let salary = req.monthly_salary.map(|value| format!("{value:.2}"));
    sqlx::query(
        r#"INSERT INTO "User" (id,name,email,username,"passwordHash","roleId","branchId","monthlySalary",active,"createdAt","updatedAt")
           VALUES ($1,$2,lower($3),$4,$5,$6,$7,$8::numeric,true,NOW(),NOW())"#,
    )
    .bind(&id)
    .bind(&name)
    .bind(&email)
    .bind(clean(req.username))
    .bind(hash)
    .bind(&role_id)
    .bind(clean(req.branch_id))
    .bind(salary.as_deref())
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    record_audit(&state.pool, &claims, "User", "CREATE", &id, &email).await;
    Ok((
        StatusCode::CREATED,
        Json(fetch_user_json(&state.pool, &id).await?),
    ))
}

async fn update_user(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(req): Json<UserInput>,
) -> Result<Json<Value>, ApiError> {
    require_role_manager(&claims)?;
    let email = clean(req.email);
    if let Some(value) = &email {
        if email_taken(&state.pool, value, Some(&id)).await? {
            return Err(ApiError::Conflict(format!(
                "Email '{value}' already exists"
            )));
        }
    }
    let hash = match clean(req.password) {
        Some(password) => {
            Some(bcrypt::hash(&password, bcrypt::DEFAULT_COST).map_err(|_| ApiError::Internal)?)
        }
        None => None,
    };
    let salary = req.monthly_salary.map(|value| format!("{value:.2}"));
    let r = sqlx::query(
        r#"UPDATE "User" SET name=COALESCE($1,name), email=COALESCE(lower($2),email),
               username=COALESCE($3,username), "roleId"=COALESCE($4,"roleId"),
               "branchId"=COALESCE($5,"branchId"), "passwordHash"=COALESCE($6,"passwordHash"),
               "monthlySalary"=COALESCE($7::numeric,"monthlySalary"), "updatedAt"=NOW()
           WHERE id=$8 AND "deletedAt" IS NULL"#,
    )
    .bind(clean(req.name))
    .bind(email.as_deref())
    .bind(clean(req.username))
    .bind(clean(req.role_id))
    .bind(clean(req.branch_id))
    .bind(hash.as_deref())
    .bind(salary.as_deref())
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    record_audit(&state.pool, &claims, "User", "UPDATE", &id, &id).await;
    Ok(Json(fetch_user_json(&state.pool, &id).await?))
}

async fn delete_user(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    require_role_manager(&claims)?;
    let r = sqlx::query(
        r#"UPDATE "User" SET "deletedAt"=NOW(), active=false, "updatedAt"=NOW() WHERE id=$1"#,
    )
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    record_audit(&state.pool, &claims, "User", "DELETE", &id, &id).await;
    Ok(StatusCode::NO_CONTENT)
}

fn can_manage_roles(claims: &Claims) -> bool {
    let name = claims.role.trim().to_ascii_lowercase();
    matches!(
        claims.role_id.as_str(),
        "role-super-admin" | "role-superadmin" | "role_superadmin_001" | "1000"
    ) || matches!(
        name.as_str(),
        "super admin" | "superadmin" | "admin" | "owner"
    )
}

fn require_role_manager(claims: &Claims) -> Result<(), ApiError> {
    if can_manage_roles(claims) {
        Ok(())
    } else {
        Err(ApiError::Forbidden)
    }
}

fn is_protected_role(name: &str) -> bool {
    matches!(
        name.trim().to_ascii_lowercase().as_str(),
        "super admin" | "superadmin"
    )
}

async fn record_audit(
    pool: &PgPool,
    claims: &Claims,
    entity: &str,
    action: &str,
    id: &str,
    label: &str,
) {
    let details = json!({ "label": label }).to_string();
    if let Err(error) = sqlx::query(
        r#"INSERT INTO "AuditLog" (id,"userId",action,entity,"entityId",details,"createdAt")
           VALUES ($1,$2,$3,$4,$5,$6,NOW())"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&claims.sub)
    .bind(action)
    .bind(entity)
    .bind(id)
    .bind(details)
    .execute(pool)
    .await
    {
        tracing::error!(%error, action, id, "audit write failed");
    }
}

#[derive(Deserialize)]
struct RoleInput {
    name: String,
    description: Option<String>,
}

async fn role_name_taken(pool: &PgPool, name: &str, id: Option<&str>) -> Result<bool, ApiError> {
    let taken: bool = sqlx::query_scalar(
        r#"SELECT EXISTS(SELECT 1 FROM "Role" WHERE lower(name)=lower($1) AND ($2::text IS NULL OR id<>$2))"#,
    )
    .bind(name)
    .bind(id)
    .fetch_one(pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(taken)
}

async fn create_role(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<RoleInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    require_role_manager(&claims)?;
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest("Role name required".to_string()));
    }
    if role_name_taken(&state.pool, name, None).await? {
        return Err(ApiError::Conflict(format!("Role '{name}' already exists")));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "Role" (id,name,description,"createdAt","updatedAt") VALUES ($1,$2,$3,NOW(),NOW())"#,
    )
    .bind(&id)
    .bind(name)
    .bind(req.description.as_deref().map(str::trim))
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    record_audit(&state.pool, &claims, "Role", "CREATE", &id, name).await;
    Ok((
        StatusCode::CREATED,
        Json(fetch_role(&state.pool, &id).await?),
    ))
}

async fn update_role(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(req): Json<RoleInput>,
) -> Result<Json<Value>, ApiError> {
    require_role_manager(&claims)?;
    let name = req.name.trim();
    if name.is_empty() {
        return Err(ApiError::BadRequest("Role name required".to_string()));
    }
    let current = fetch_role(&state.pool, &id).await?;
    let current_name = current
        .get("name")
        .and_then(Value::as_str)
        .unwrap_or_default();
    if is_protected_role(current_name) && !is_protected_role(name) {
        return Err(ApiError::Forbidden);
    }
    if role_name_taken(&state.pool, name, Some(&id)).await? {
        return Err(ApiError::Conflict(format!("Role '{name}' already exists")));
    }
    let r =
        sqlx::query(r#"UPDATE "Role" SET name=$1,description=$2,"updatedAt"=NOW() WHERE id=$3"#)
            .bind(name)
            .bind(req.description.as_deref().map(str::trim))
            .bind(&id)
            .execute(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    record_audit(&state.pool, &claims, "Role", "UPDATE", &id, name).await;
    Ok(Json(fetch_role(&state.pool, &id).await?))
}

async fn delete_role(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    require_role_manager(&claims)?;
    let role = fetch_role(&state.pool, &id).await?;
    let name = role.get("name").and_then(Value::as_str).unwrap_or_default();
    if is_protected_role(name) {
        return Err(ApiError::Forbidden);
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    // Soft-deleted users keep the FK, so they must be counted too.
    let assigned: i64 = sqlx::query_scalar(r#"SELECT COUNT(*) FROM "User" WHERE "roleId"=$1"#)
        .bind(&id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    if assigned > 0 {
        return Err(ApiError::Conflict(format!(
            "Role is assigned to {assigned} user(s); reassign them before deleting."
        )));
    }
    sqlx::query(r#"DELETE FROM "RolePermission" WHERE "roleId"=$1"#)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    let r = sqlx::query(r#"DELETE FROM "Role" WHERE id=$1"#)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    record_audit(&state.pool, &claims, "Role", "DELETE", &id, name).await;
    Ok(StatusCode::NO_CONTENT)
}

#[derive(Deserialize)]
struct PermissionKeys {
    #[serde(alias = "permissionKeys")]
    keys: Vec<String>,
}

async fn role_permissions_get(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Vec<String>>, ApiError> {
    let rows = sqlx::query(r#"SELECT p.key FROM "Permission" p JOIN "RolePermission" rp ON rp."permissionId"=p.id WHERE rp."roleId"=$1 ORDER BY p.key"#)
        .bind(&id).fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("key")).collect()))
}

async fn role_permissions_put(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Path(id): Path<String>,
    Json(req): Json<PermissionKeys>,
) -> Result<Json<Value>, ApiError> {
    require_role_manager(&claims)?;
    fetch_role(&state.pool, &id).await?;
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"DELETE FROM "RolePermission" WHERE "roleId"=$1"#)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    for key in &req.keys {
        let pid: Option<String> = sqlx::query_scalar(r#"SELECT id FROM "Permission" WHERE key=$1"#)
            .bind(key)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
        let pid = pid.ok_or_else(|| ApiError::BadRequest(format!("Unknown permission {key}")))?;
        sqlx::query(r#"INSERT INTO "RolePermission" ("roleId","permissionId") VALUES ($1,$2)"#)
            .bind(&id)
            .bind(&pid)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "roleId": id, "keys": req.keys })))
}

#[derive(Deserialize)]
struct PasswordResetRequest {
    email: String,
}

async fn password_reset_request(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PasswordResetRequest>,
) -> Result<Json<Value>, ApiError> {
    let user = fetch_user(&state.pool, false, req.email.trim())
        .await?
        .ok_or(ApiError::NotFound)?;
    let code = format!("{:06}", rand_u32() % 1_000_000);
    let hash = sha256(&code)
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    sqlx::query(
        r#"INSERT INTO "PasswordResetOtp" (id,"userId",email,"codeHash","expiresAt",attempts,"createdAt")
           VALUES ($1,$2,lower($3),$4,NOW() + INTERVAL '15 minutes',0,NOW())"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&user.id)
    .bind(req.email.trim())
    .bind(hash)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    // No email provider is configured. In development, surface the code so the
    // flow can be exercised; production deployments must add a real sender.
    let dev_code = if std::env::var("APP_ENV").as_deref() == Ok("development") {
        json!({ "devOtp": code })
    } else {
        json!({})
    };
    Ok(Json(json!({ "success": true, "dev": dev_code })))
}

fn rand_u32() -> u32 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.subsec_nanos())
        .unwrap_or(0);
    std::process::id()
        .wrapping_mul(2654435761)
        .wrapping_add(nanos)
}

#[derive(Deserialize)]
struct PasswordResetConfirm {
    email: String,
    otp: String,
    #[serde(rename = "newPassword", alias = "new_password")]
    new_password: String,
}

async fn password_reset_confirm(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PasswordResetConfirm>,
) -> Result<Json<Value>, ApiError> {
    let hash = sha256(req.otp.trim())
        .iter()
        .map(|byte| format!("{byte:02x}"))
        .collect::<String>();
    let row = sqlx::query(
        r#"SELECT id,"userId" FROM "PasswordResetOtp"
           WHERE lower(email)=lower($1) AND "codeHash"=$2 AND "usedAt" IS NULL
             AND "expiresAt" > NOW() AND attempts < 5 ORDER BY "createdAt" DESC LIMIT 1"#,
    )
    .bind(req.email.trim())
    .bind(hash)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::BadRequest("Invalid or expired code".to_string()))?;
    let otp_id: String = row.get("id");
    let user_id: String = row.get("userId");
    sqlx::query(r#"UPDATE "PasswordResetOtp" SET attempts=attempts+1 WHERE id=$1"#)
        .bind(&otp_id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    let password_hash =
        bcrypt::hash(&req.new_password, bcrypt::DEFAULT_COST).map_err(|_| ApiError::Internal)?;
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"UPDATE "User" SET "passwordHash"=$1,"updatedAt"=NOW() WHERE id=$2"#)
        .bind(password_hash)
        .bind(&user_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"UPDATE "PasswordResetOtp" SET "usedAt"=NOW() WHERE id=$1"#)
        .bind(&otp_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "success": true })))
}

fn app(state: Arc<AppState>) -> Router {
    let public = Router::new()
        .route(
            "/health",
            get(|| async { Json(json!({"status":"ok","service":"identity"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route("/api/v1/auth/login", axum::routing::post(login))
        .route("/api/v1/auth/refresh", axum::routing::post(refresh))
        .route("/api/v1/auth/logout", axum::routing::post(logout))
        .route(
            "/api/v1/auth/password-reset/request",
            axum::routing::post(password_reset_request),
        )
        .route(
            "/api/v1/auth/password-reset/confirm",
            axum::routing::post(password_reset_confirm),
        );

    let protected = Router::new()
        .route("/api/v1/auth/me", get(me))
        .route("/api/v1/users/attendance", get(attendance))
        .route(
            "/api/v1/users/attendance/clock-in",
            axum::routing::post(clock_in),
        )
        .route(
            "/api/v1/users/attendance/:id/clock-out",
            axum::routing::post(clock_out),
        )
        .route("/api/v1/users/shifts", get(shifts).post(create_shift))
        .route("/api/v1/users/shifts/:id", axum::routing::put(update_shift))
        .route("/api/v1/users/roles", get(list_roles))
        .route("/api/v1/users", get(list_users).post(create_user))
        .route(
            "/api/v1/users/:id",
            axum::routing::put(update_user).delete(delete_user),
        )
        .route("/api/v1/roles", get(list_roles).post(create_role))
        .route(
            "/api/v1/roles/:id",
            get(get_role).put(update_role).delete(delete_role),
        )
        .route(
            "/api/v1/roles/:id/permissions",
            get(role_permissions_get).put(role_permissions_put),
        )
        .route("/api/v1/permissions", get(list_permissions))
        .layer(middleware::from_fn_with_state(
            state.clone(),
            auth_middleware,
        ));

    public.merge(protected).with_state(state)
}

/// Build the identity API router for an in-process host.
///
/// This uses the PostgreSQL-backed service state and is not suitable for a
/// distributable desktop host until its data access is moved behind the local
/// SQLite store.
pub fn embedded_router(pool: PgPool, jwt_secret: String, refresh_secret: String) -> Router {
    app(Arc::new(AppState {
        pool,
        jwt_secret,
        refresh_secret,
    }))
}

#[tokio::main]
#[allow(dead_code)]
async fn main() {
    skyview_observability::init("identity-service");
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(30))
        .connect_lazy(&url)
        .expect("invalid DATABASE_URL");
    let state = Arc::new(AppState {
        pool,
        jwt_secret: std::env::var("JWT_SECRET").expect("JWT_SECRET required"),
        refresh_secret: std::env::var("JWT_REFRESH_SECRET").expect("JWT_REFRESH_SECRET required"),
    });
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8001);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind identity service");
    tracing::info!(port, "identity service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("identity service failed");
}

#[allow(dead_code)]
async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    fn claims(role: &str, role_id: &str) -> Claims {
        Claims {
            sub: "u".into(),
            email: "u@example.test".into(),
            role_id: role_id.into(),
            role: role.into(),
            typ: "access".into(),
            jti: "j".into(),
            exp: 9_999_999_999,
        }
    }

    #[test]
    fn role_management_requires_an_admin_role() {
        assert!(can_manage_roles(&claims("Super Admin", "r1")));
        assert!(can_manage_roles(&claims("Admin", "1000")));
        assert!(can_manage_roles(&claims("Owner", "r2")));
        assert!(!can_manage_roles(&claims("Cashier", "r3")));
    }

    #[test]
    fn built_in_super_admin_is_protected() {
        assert!(is_protected_role("Super Admin"));
        assert!(is_protected_role("superadmin"));
        assert!(!is_protected_role("Cashier"));
    }

    #[test]
    fn staff_form_fields_map_to_the_backend_dto() {
        let input: UserInput = serde_json::from_value(json!({
            "name": "Cashier One",
            "email": "cashier@example.test",
            "password": "secret",
            "roleId": "r1",
            "branchId": "",
            "monthlySalary": 25000
        }))
        .unwrap();
        assert_eq!(input.role_id.as_deref(), Some("r1"));
        assert_eq!(input.monthly_salary, Some(25_000.0));
        assert_eq!(clean(input.branch_id), None);
    }
}

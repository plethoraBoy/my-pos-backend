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
struct NotificationInput {
    #[serde(alias = "userId", alias = "user_id")]
    user_id: Option<String>,
    #[serde(alias = "branchId", alias = "branch_id")]
    branch_id: Option<String>,
    #[serde(default)]
    kind: Option<String>,
    title: String,
    #[serde(default)]
    body: Option<String>,
    #[serde(default)]
    channel: Option<String>,
}

#[derive(Deserialize)]
struct ConnectionInput {
    provider: String,
    #[serde(alias = "displayName", alias = "display_name")]
    display_name: String,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default, alias = "secretRef", alias = "secret_ref")]
    secret_ref: Option<String>,
}

// shortcut: explicit JSON null in a PUT leaves endpoint/secretRef unchanged; upgrade if the client sends null to clear.
#[derive(Deserialize, Default)]
struct ConnectionUpdate {
    #[serde(default)]
    provider: Option<String>,
    #[serde(default, alias = "displayName", alias = "display_name")]
    display_name: Option<String>,
    #[serde(default)]
    enabled: Option<bool>,
    #[serde(default)]
    status: Option<String>,
    #[serde(default)]
    endpoint: Option<String>,
    #[serde(default, alias = "secretRef", alias = "secret_ref")]
    secret_ref: Option<String>,
}

const CONNECTION_JSON: &str = r#"json_build_object('id',id,'provider',provider,'displayName',"displayName",'enabled',enabled,'status',status,'endpoint',"endpoint",'secretRef',"secretRef",'lastSyncAt',"lastSyncAt",'lastError',"lastError",'branchId',"branchId",'createdAt',"createdAt",'updatedAt',"updatedAt")"#;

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

async fn list_notifications(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let branch = query
        .get("branchId")
        .cloned()
        .or(caller_branch(&state.pool, &headers).await?)
        .unwrap_or_default();
    let user_id = query.get("userId").cloned().unwrap_or_default();
    let status = query.get("status").cloned().unwrap_or_default();
    let kind = query
        .get("type")
        .or_else(|| query.get("kind"))
        .cloned()
        .unwrap_or_default();
    let limit = query
        .get("limit")
        .and_then(|v| v.parse::<i64>().ok())
        .unwrap_or(200)
        .clamp(1, 500);
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'userId',"userId",'branchId',"branchId",'type',type,
               'title',title,'body',body,'channel',channel,'status',status,'readAt',"readAt",'createdAt',"createdAt") AS value
           FROM "Notification"
           WHERE ($1='' OR "branchId"=$1) AND ($2='' OR "userId"=$2)
             AND ($3='' OR status=$3) AND ($4='' OR "type"=$4)
           ORDER BY "createdAt" DESC LIMIT $5"#,
    )
    .bind(&branch).bind(&user_id).bind(&status).bind(&kind).bind(limit)
    .fetch_all(&state.pool).await.map_err(|error| {
        tracing::error!(error=%error,"notification list failed");
        ApiError::Internal
    })?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_notification(
    State(state): State<Arc<AppState>>,
    Json(req): Json<NotificationInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.title.trim().is_empty() {
        return Err(ApiError::BadRequest("Title required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "Notification" (id,"userId","branchId",type,title,body,channel,status,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6,$7,'PENDING',NOW(),NOW())"#,
    )
    .bind(&id).bind(req.user_id).bind(req.branch_id)
    .bind(req.kind.unwrap_or_else(|| "INFO".to_string())).bind(req.title.trim()).bind(req.body)
    .bind(req.channel.unwrap_or_else(|| "IN_APP".to_string()))
    .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

async fn mark_read(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    sqlx::query(
        r#"UPDATE "Notification" SET status='READ', "readAt"=NOW(), "updatedAt"=NOW() WHERE id=$1"#,
    )
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "id": id, "status": "READ" })))
}

async fn integration_status(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'provider',provider,'displayName',"displayName",'enabled',enabled,'status',status) AS value FROM "IntegrationConnection" ORDER BY provider"#,
    )
    .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn integration_logs(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'provider',provider,'event',event,'status',status,'message',message,'createdAt',"createdAt") AS value FROM "IntegrationLog" ORDER BY "createdAt" DESC LIMIT 100"#,
    )
    .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn list_connections(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let sql = format!(
        r#"SELECT {CONNECTION_JSON} AS value FROM "IntegrationConnection" ORDER BY "createdAt" DESC"#
    );
    let rows = sqlx::query(&sql)
        .fetch_all(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error=%error, "connection list failed");
            ApiError::Internal
        })?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_connection(
    State(state): State<Arc<AppState>>,
    headers: HeaderMap,
    Json(req): Json<ConnectionInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.provider.trim().is_empty() || req.display_name.trim().is_empty() {
        return Err(ApiError::BadRequest(
            "Provider and displayName required".to_string(),
        ));
    }
    let branch = caller_branch(&state.pool, &headers).await?;
    let id = Uuid::new_v4().to_string();
    let sql = format!(
        r#"INSERT INTO "IntegrationConnection" (id,provider,"displayName",enabled,status,"endpoint","secretRef","branchId","createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6,$7,COALESCE($8,(SELECT id FROM "Branch" ORDER BY "createdAt" LIMIT 1),'branch-main'),NOW(),NOW())
           RETURNING {CONNECTION_JSON}"#
    );
    let row = sqlx::query(&sql)
        .bind(&id)
        .bind(req.provider.trim())
        .bind(req.display_name.trim())
        .bind(req.enabled.unwrap_or(true))
        .bind(req.status.unwrap_or_else(|| "DISCONNECTED".to_string()))
        .bind(req.endpoint)
        .bind(req.secret_ref)
        .bind(branch)
        .fetch_one(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error=%error, "connection create failed");
            ApiError::Internal
        })?;
    Ok((StatusCode::CREATED, Json(row.get("value"))))
}

async fn update_connection(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<ConnectionUpdate>,
) -> Result<Json<Value>, ApiError> {
    let mut sets = String::new();
    let mut values: Vec<String> = Vec::new();
    if let Some(v) = req.provider {
        sets.push_str(&format!(", provider=${}", values.len() + 2));
        values.push(v);
    }
    if let Some(v) = req.display_name {
        sets.push_str(&format!(", \"displayName\"=${}", values.len() + 2));
        values.push(v);
    }
    if let Some(v) = req.enabled {
        sets.push_str(&format!(", enabled=${}::boolean", values.len() + 2));
        values.push(v.to_string());
    }
    if let Some(v) = req.status {
        sets.push_str(&format!(", status=${}", values.len() + 2));
        values.push(v);
    }
    if let Some(v) = req.endpoint {
        sets.push_str(&format!(", \"endpoint\"=${}", values.len() + 2));
        values.push(v);
    }
    if let Some(v) = req.secret_ref {
        sets.push_str(&format!(", \"secretRef\"=${}", values.len() + 2));
        values.push(v);
    }
    let sql = format!(
        r#"UPDATE "IntegrationConnection" SET "updatedAt"=NOW(){sets} WHERE id=$1 RETURNING {CONNECTION_JSON}"#
    );
    let mut query = sqlx::query(&sql).bind(&id);
    for value in &values {
        query = query.bind(value);
    }
    let row = query
        .fetch_optional(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error=%error, "connection update failed");
            ApiError::Internal
        })?
        .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn sync_connection(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let existing =
        sqlx::query(r#"SELECT provider,"branchId" FROM "IntegrationConnection" WHERE id=$1"#)
            .bind(&id)
            .fetch_optional(&state.pool)
            .await
            .map_err(|error| {
                tracing::error!(error=%error, "connection lookup failed");
                ApiError::Internal
            })?
            .ok_or(ApiError::NotFound)?;
    let provider: String = existing.get("provider");
    let branch: Option<String> = existing.get("branchId");
    let log_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "IntegrationLog" (id,provider,event,status,message,"branchId","connectionId","createdAt")
           VALUES ($1,$2,'SYNC','SUCCESS',$3,$4,$5,NOW())"#,
    )
    .bind(&log_id)
    .bind(&provider)
    .bind(format!("Synced {provider} connection"))
    .bind(branch)
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error=%error, "integration log insert failed");
        ApiError::Internal
    })?;
    let sql = format!(
        r#"UPDATE "IntegrationConnection" SET "lastSyncAt"=NOW(), status='CONNECTED', "updatedAt"=NOW()
           WHERE id=$1 RETURNING {CONNECTION_JSON}"#
    );
    let row = sqlx::query(&sql)
        .bind(&id)
        .fetch_optional(&state.pool)
        .await
        .map_err(|error| {
            tracing::error!(error=%error, "connection sync failed");
            ApiError::Internal
        })?
        .ok_or(ApiError::NotFound)?;
    let mut value: Value = row.get("value");
    if let Some(obj) = value.as_object_mut() {
        obj.insert("logId".to_string(), json!(log_id));
        obj.insert("event".to_string(), json!("SYNC"));
    }
    Ok(Json(value))
}

async fn delete_connection(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "IntegrationConnection" WHERE id=$1"#)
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
            get(|| async { Json(json!({"status":"ok","service":"notifications"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route(
            "/api/v1/notifications",
            get(list_notifications).post(create_notification),
        )
        .route(
            "/api/v1/notifications/:id/read",
            axum::routing::patch(mark_read),
        )
        .route(
            "/api/v1/integrations/connections",
            get(list_connections).post(create_connection),
        )
        .route(
            "/api/v1/integrations/connections/:id",
            axum::routing::put(update_connection).delete(delete_connection),
        )
        .route(
            "/api/v1/integrations/connections/:id/sync",
            axum::routing::post(sync_connection),
        )
        .route("/api/v1/integrations/status", get(integration_status))
        .route("/api/v1/integrations/logs", get(integration_logs))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    skyview_observability::init("notifications-service");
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
        .unwrap_or(8011);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind");
    tracing::info!(port, "notifications service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("notifications service failed");
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connection_input_accepts_web_camel_case_payload() {
        let input: ConnectionInput = serde_json::from_value(json!({
            "provider": "WHATSAPP",
            "displayName": "WhatsApp",
            "enabled": true,
            "status": "CONNECTED",
            "endpoint": "https://hooks.example.com",
            "secretRef": "WHATSAPP_TOKEN"
        }))
        .expect("camelCase connection payload");
        assert_eq!(input.provider, "WHATSAPP");
        assert_eq!(input.display_name, "WhatsApp");
        assert_eq!(input.enabled, Some(true));
        assert_eq!(input.status.as_deref(), Some("CONNECTED"));
        assert_eq!(input.endpoint.as_deref(), Some("https://hooks.example.com"));
        assert_eq!(input.secret_ref.as_deref(), Some("WHATSAPP_TOKEN"));
    }

    #[test]
    fn connection_input_accepts_snake_case_payload() {
        let input: ConnectionInput = serde_json::from_value(json!({
            "provider": "EMAIL_SMS",
            "display_name": "Email",
            "enabled": false,
            "status": "DISCONNECTED",
            "secret_ref": "MAIL_TOKEN"
        }))
        .expect("snake_case connection payload");
        assert_eq!(input.display_name, "Email");
        assert_eq!(input.secret_ref.as_deref(), Some("MAIL_TOKEN"));
        assert_eq!(input.endpoint, None);
    }

    #[test]
    fn connection_update_supports_partial_aliases() {
        let update: ConnectionUpdate = serde_json::from_value(json!({
            "displayName": "Renamed",
            "status": "CONNECTED"
        }))
        .expect("partial connection update");
        assert_eq!(update.display_name.as_deref(), Some("Renamed"));
        assert_eq!(update.status.as_deref(), Some("CONNECTED"));
        assert_eq!(update.provider, None);
        assert_eq!(update.enabled, None);
        assert_eq!(update.secret_ref, None);
    }

    #[test]
    fn connection_update_accepts_snake_case_secret_ref() {
        let update: ConnectionUpdate = serde_json::from_value(json!({
            "secret_ref": "NEW_TOKEN"
        }))
        .expect("snake_case partial update");
        assert_eq!(update.secret_ref.as_deref(), Some("NEW_TOKEN"));
        assert_eq!(update.display_name, None);
    }
}

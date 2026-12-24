use axum::{
    extract::{Extension, Path, Query, Request, State},
    http::{header, Method, StatusCode},
    middleware::{self, Next},
    response::Response,
    routing::get,
    Json, Router,
};
use serde::Deserialize;
use serde_json::{json, Value};
use skyview_auth::{verify_access, Claims};
use skyview_common::ApiError;
use sqlx::{PgPool, Postgres, Row, Transaction};
use std::{collections::HashMap, net::SocketAddr, sync::Arc, time::Duration};
use uuid::Uuid;

#[derive(Clone)]
struct AppState {
    pool: PgPool,
    jwt_secret: String,
}

#[derive(Deserialize)]
struct Entry {
    #[serde(alias = "pageKey", alias = "page_key")]
    page_key: String,
    #[serde(alias = "permissionKey", alias = "permission_key")]
    permission_key: String,
    #[serde(alias = "subjectType", alias = "subject_type")]
    subject_type: String,
    #[serde(alias = "subjectId", alias = "subject_id")]
    subject_id: String,
    effect: String,
}
#[derive(Deserialize)]
struct Entries {
    entries: Vec<Entry>,
}
#[derive(Deserialize)]
struct SubjectRef {
    #[serde(rename = "subjectType", alias = "subject_type")]
    subject_type: String,
    #[serde(rename = "subjectId", alias = "subject_id")]
    subject_id: String,
}
#[derive(Deserialize)]
struct CopyBody {
    from: SubjectRef,
    to: SubjectRef,
    #[serde(rename = "pageKey", alias = "page_key")]
    page_key: Option<String>,
}
#[derive(Deserialize)]
struct PlanInput {
    code: String,
    name: String,
    #[serde(rename = "priceMinor", alias = "price_minor", default)]
    price_minor: Option<i64>,
    #[serde(default)]
    description: Option<String>,
    #[serde(default)]
    interval: Option<String>,
}
#[derive(Deserialize)]
struct TenantInput {
    slug: String,
    name: String,
    #[serde(rename = "billingEmail", alias = "billing_email", default)]
    billing_email: Option<String>,
    #[serde(rename = "restaurantId", alias = "restaurant_id", default)]
    restaurant_id: Option<String>,
    #[serde(rename = "ownerUserId", alias = "owner_user_id", default)]
    owner_user_id: Option<String>,
    #[serde(rename = "branchIds", alias = "branch_ids", default)]
    branch_ids: Vec<String>,
}
#[derive(Deserialize)]
struct PlanFeaturesInput {
    features: Vec<PlanFeatureInput>,
}
#[derive(Deserialize)]
struct PlanFeatureInput {
    #[serde(rename = "featureKey", alias = "feature_key")]
    feature_key: String,
    #[serde(rename = "limitValue", alias = "limit_value")]
    limit_value: Option<i64>,
}
#[derive(Deserialize)]
struct SubscriptionInput {
    #[serde(alias = "planId")]
    plan_id: String,
}
#[derive(Deserialize)]
struct DeviceInput {
    #[serde(alias = "deviceId")]
    device_id: String,
    label: Option<String>,
}
#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct FeatureFlagInput {
    key: String,
    description: Option<String>,
    enabled: bool,
    kill_switch: Option<bool>,
    rollout_percentage: Option<i32>,
    scheduled_at: Option<String>,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct FeatureFlagPatch {
    description: Option<String>,
    enabled: Option<bool>,
    kill_switch: Option<bool>,
    rollout_percentage: Option<i32>,
    scheduled_at: Option<String>,
    clear_schedule: bool,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct FeatureEvaluationQuery {
    subject_id: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TenantFeatureOverrideInput {
    features: Vec<TenantFeatureOverride>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TenantFeatureOverride {
    feature_key: String,
    effect: String,
    limit_value: Option<i64>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PlatformAdminInput {
    user_id: String,
    role: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TenantMemberInput {
    user_id: String,
    role: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct TenantProfilePatch {
    name: Option<String>,
    billing_email: Option<String>,
    address: Option<String>,
    phone: Option<String>,
    email: Option<String>,
    gstin: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TenantStatusInput {
    status: String,
}
#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TenantBranchInput {
    name: String,
    code: String,
    address: Option<String>,
    phone: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TenantStaffInput {
    user_id: String,
    branch_id: String,
    role: String,
}

#[derive(Deserialize, Default)]
#[serde(rename_all = "camelCase")]
struct TenantStaffPatch {
    branch_id: Option<String>,
    role: Option<String>,
    active: Option<bool>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct TenantDeviceInput {
    device_id: String,
    label: Option<String>,
}

async fn audit_logs(
    State(state): State<Arc<AppState>>,
    Query(query): Query<HashMap<String, String>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let action = query.get("action").cloned().unwrap_or_default();
    let entity = query.get("entity").cloned().unwrap_or_default();
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'userId',"userId",'action',action,'entity',entity,
               'entityId',"entityId",'details',details,'createdAt',"createdAt") AS value
           FROM "AuditLog" WHERE ($1='' OR action=$1) AND ($2='' OR entity=$2)
           ORDER BY "createdAt" DESC LIMIT 200"#,
    )
    .bind(&action)
    .bind(&entity)
    .fetch_all(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error=%error,"audit list failed");
        ApiError::Internal
    })?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn page_access_matrix(State(state): State<Arc<AppState>>) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(
        r#"SELECT json_build_object(
            'permissions', (SELECT COALESCE(json_agg(json_build_object('key',"key",'label',label)),'[]'::json) FROM "Permission"),
            'subjects', json_build_object(
                'users', (SELECT COALESCE(json_agg(json_build_object('id',id,'name',name,'detail',COALESCE(email,''))),'[]'::json) FROM "User"),
                'roles', (SELECT COALESCE(json_agg(json_build_object('id',id,'name',name,'detail','')),'[]'::json) FROM "Role"),
                'branches', (SELECT COALESCE(json_agg(json_build_object('id',id,'name',name,'detail',COALESCE(code,''))),'[]'::json) FROM "Branch")
            ),
            'grants', (SELECT COALESCE(json_agg(json_build_object('id',id,'pageKey',"pageKey",'permissionKey',"permissionKey",'subjectType',"subjectType",'subjectId',"subjectId",'effect',effect)),'[]'::json) FROM "PageAccessGrant")
        ) AS value"#,
    )
    .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

async fn page_access_upsert(
    State(state): State<Arc<AppState>>,
    Json(req): Json<Entries>,
) -> Result<Json<Value>, ApiError> {
    for entry in &req.entries {
        if !matches!(entry.effect.as_str(), "ALLOW" | "DENY") {
            return Err(ApiError::BadRequest(
                "Effect must be ALLOW or DENY".to_string(),
            ));
        }
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    for entry in &req.entries {
        sqlx::query(r#"INSERT INTO "PageAccessGrant" (id,"pageKey","permissionKey","subjectType","subjectId",effect,"createdAt","updatedAt")
            VALUES ($1,$2,$3,$4,$5,$6,NOW(),NOW())
            ON CONFLICT ("pageKey","permissionKey","subjectType","subjectId") DO UPDATE SET effect=EXCLUDED.effect,"updatedAt"=NOW()"#)
            .bind(Uuid::new_v4().to_string()).bind(&entry.page_key).bind(&entry.permission_key)
            .bind(&entry.subject_type).bind(&entry.subject_id).bind(&entry.effect)
            .execute(&mut *tx).await.map_err(|_| ApiError::Internal)?;
    }
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "saved": req.entries.len() })))
}

async fn page_access_reset(
    State(state): State<Arc<AppState>>,
    Json(req): Json<SubjectRef>,
) -> Result<Json<Value>, ApiError> {
    let r =
        sqlx::query(r#"DELETE FROM "PageAccessGrant" WHERE "subjectType"=$1 AND "subjectId"=$2"#)
            .bind(&req.subject_type)
            .bind(&req.subject_id)
            .execute(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "removed": r.rows_affected() })))
}

async fn page_access_copy(
    State(state): State<Arc<AppState>>,
    Json(req): Json<CopyBody>,
) -> Result<Json<Value>, ApiError> {
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let rows = sqlx::query(r#"SELECT "pageKey","permissionKey",effect FROM "PageAccessGrant" WHERE "subjectType"=$1 AND "subjectId"=$2 AND ($3='' OR "pageKey"=$3)"#)
        .bind(&req.from.subject_type).bind(&req.from.subject_id).bind(req.page_key.as_deref().unwrap_or(""))
        .fetch_all(&mut *tx).await.map_err(|_| ApiError::Internal)?;
    let mut copied = 0;
    for row in rows {
        let page: String = row.get("pageKey");
        let permission: String = row.get("permissionKey");
        let effect: String = row.get("effect");
        sqlx::query(r#"INSERT INTO "PageAccessGrant" (id,"pageKey","permissionKey","subjectType","subjectId",effect,"createdAt","updatedAt")
            VALUES ($1,$2,$3,$4,$5,$6,NOW(),NOW())
            ON CONFLICT ("pageKey","permissionKey","subjectType","subjectId") DO UPDATE SET effect=EXCLUDED.effect,"updatedAt"=NOW()"#)
            .bind(Uuid::new_v4().to_string()).bind(&page).bind(&permission)
            .bind(&req.to.subject_type).bind(&req.to.subject_id).bind(&effect)
            .execute(&mut *tx).await.map_err(|_| ApiError::Internal)?;
        copied += 1;
    }
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "copied": copied })))
}

async fn page_access_delete(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "PageAccessGrant" WHERE id=$1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn list_plans(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',id,'code',code,'name',name,
            'description',description,'priceMinor',"priceMinor",'interval',"interval",'active',active,
            'features', (SELECT COALESCE(json_agg(json_build_object('featureKey',"featureKey",'limitValue',"limitValue")),'[]'::json)
                FROM "PlanFeature" pf WHERE pf."planId"=p.id)) AS value
        FROM "Plan" p ORDER BY name"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_plan(
    State(state): State<Arc<AppState>>,
    Json(req): Json<PlanInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.code.trim().is_empty() || req.name.trim().is_empty() {
        return Err(ApiError::BadRequest("Code and name required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Plan" (id,code,name,description,"priceMinor","interval",active,"createdAt","updatedAt")
        VALUES ($1,$2,$3,$4,$5,$6,true,NOW(),NOW())"#)
        .bind(&id)
        .bind(req.code.trim().to_uppercase())
        .bind(req.name.trim())
        .bind(req.description)
        .bind(req.price_minor.unwrap_or(0))
        .bind(req.interval.unwrap_or_else(|| "MONTHLY".to_string()))
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "code": req.code })),
    ))
}

async fn update_plan_features(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<PlanFeaturesInput>,
) -> Result<Json<Value>, ApiError> {
    let plan_exists =
        sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS(SELECT 1 FROM "Plan" WHERE id=$1)"#)
            .bind(&id)
            .fetch_one(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if !plan_exists {
        return Err(ApiError::NotFound);
    }

    let mut seen = std::collections::HashSet::new();
    for feature in &req.features {
        let key = feature.feature_key.trim().to_ascii_lowercase();
        if !valid_feature_key(&key) || feature.limit_value.is_some_and(|value| value < 0) {
            return Err(ApiError::BadRequest(
                "Each plan feature requires a valid feature key and non-negative limit".to_string(),
            ));
        }
        if !seen.insert(key) {
            return Err(ApiError::BadRequest(
                "Feature keys must be unique within a subscription plan".to_string(),
            ));
        }
    }

    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"DELETE FROM "PlanFeature" WHERE "planId"=$1"#)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    for feature in &req.features {
        sqlx::query(r#"INSERT INTO "PlanFeature" (id,"planId","featureKey","limitValue","createdAt","updatedAt")
            VALUES ($1,$2,$3,$4,NOW(),NOW())"#)
            .bind(Uuid::new_v4().to_string())
            .bind(&id)
            .bind(feature.feature_key.trim().to_ascii_lowercase())
            .bind(feature.limit_value)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "PLAN_FEATURES_REPLACED",
        "Plan",
        &id,
        &json!({"count": req.features.len()}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "planId": id, "saved": req.features.len() })))
}

async fn list_tenants(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',t.id,'slug',t.slug,'name',t.name,
            'status',t.status,'billingEmail',t."billingEmail",
            'subscriptions', (SELECT COALESCE(json_agg(json_build_object('id',s.id,'status',s.status,'planId',s."planId",'plan',json_build_object('id',p.id,'name',p.name))),'[]'::json)
                FROM "Subscription" s LEFT JOIN "Plan" p ON p.id=s."planId" WHERE s."tenantId"=t.id),
            'devices', (SELECT COALESCE(json_agg(json_build_object('id',d.id,'deviceId',d."deviceId",'label',d.label,'active',d.active)),'[]'::json)
                FROM "RegisteredDevice" d WHERE d."tenantId"=t.id)) AS value
        FROM "Tenant" t ORDER BY name"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn create_tenant(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<TenantInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let slug = req.slug.trim().to_ascii_lowercase();
    let name = req.name.trim();
    if slug.is_empty()
        || slug.len() > 80
        || !slug
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
        || name.is_empty()
    {
        return Err(ApiError::BadRequest(
            "A valid slug and non-empty tenant name are required".to_string(),
        ));
    }
    if req.restaurant_id.is_none() && req.branch_ids.is_empty() {
        return Err(ApiError::BadRequest(
            "A restaurant tenant must be linked to an existing restaurant or branch".to_string(),
        ));
    }
    if req
        .branch_ids
        .iter()
        .collect::<std::collections::HashSet<_>>()
        .len()
        != req.branch_ids.len()
    {
        return Err(ApiError::BadRequest(
            "branchIds must not contain duplicates".to_string(),
        ));
    }

    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let tenant_id = Uuid::new_v4().to_string();

    let restaurant_id = if let Some(restaurant_id) = req.restaurant_id.as_deref() {
        let exists = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS(SELECT 1 FROM "Restaurant" WHERE id=$1 AND "deletedAt" IS NULL)"#,
        )
        .bind(restaurant_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        if !exists {
            return Err(ApiError::BadRequest(
                "Restaurant does not exist".to_string(),
            ));
        }
        Some(restaurant_id.to_string())
    } else if !req.branch_ids.is_empty() {
        let found = sqlx::query_scalar::<_, Option<String>>(
            r#"SELECT "restaurantId" FROM "Branch" WHERE id=$1"#,
        )
        .bind(&req.branch_ids[0])
        .fetch_optional(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?
        .flatten()
        .ok_or_else(|| ApiError::BadRequest("Branch does not exist".to_string()))?;
        Some(found)
    } else {
        None
    };

    if !req.branch_ids.is_empty() {
        let count = sqlx::query_scalar::<_, i64>(
            r#"SELECT COUNT(*) FROM "Branch"
               WHERE id = ANY($1) AND ($2::text IS NULL OR "restaurantId"=$2)"#,
        )
        .bind(&req.branch_ids)
        .bind(restaurant_id.as_deref())
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        if count != req.branch_ids.len() as i64 {
            return Err(ApiError::BadRequest(
                "Every branch must belong to the selected restaurant".to_string(),
            ));
        }
    }

    if let Some(owner_id) = req.owner_user_id.as_deref() {
        let owner_exists = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS(SELECT 1 FROM "User" WHERE id=$1 AND active=true AND "deletedAt" IS NULL)"#,
        )
        .bind(owner_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        if !owner_exists {
            return Err(ApiError::BadRequest(
                "Tenant owner account is not active".to_string(),
            ));
        }
        let owner_role = sqlx::query_scalar::<_, String>(
            r#"SELECT r.name FROM "User" u JOIN "Role" r ON r.id=u."roleId" WHERE u.id=$1"#,
        )
        .bind(owner_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        if is_platform_admin(&owner_role) || is_support_admin(&owner_role) {
            return Err(ApiError::BadRequest(
                "Platform administrator accounts must remain separate from restaurant tenant owners".to_string(),
            ));
        }
    }

    sqlx::query(
        r#"INSERT INTO "Tenant" (id,slug,name,status,"billingEmail","restaurantId","ownerUserId","createdAt","updatedAt")
           VALUES ($1,$2,$3,'ACTIVE',$4,$5,$6,NOW(),NOW())"#,
    )
    .bind(&tenant_id)
    .bind(&slug)
    .bind(name)
    .bind(req.billing_email.as_deref().map(str::trim))
    .bind(&restaurant_id)
    .bind(req.owner_user_id.as_deref())
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        tracing::warn!(error=%error, slug, "tenant create failed");
        ApiError::Conflict("Tenant slug already exists".to_string())
    })?;

    let branch_ids = if req.branch_ids.is_empty() {
        if let Some(restaurant_id) = restaurant_id.as_deref() {
            sqlx::query_scalar::<_, String>(r#"SELECT id FROM "Branch" WHERE "restaurantId"=$1"#)
                .bind(restaurant_id)
                .fetch_all(&mut *tx)
                .await
                .map_err(|_| ApiError::Internal)?
        } else {
            Vec::new()
        }
    } else {
        req.branch_ids.clone()
    };

    let branch_count = branch_ids.len();
    for branch_id in &branch_ids {
        sqlx::query(
            r#"INSERT INTO "TenantBranch" (id,"tenantId","branchId","createdAt")
               VALUES ($1,$2,$3,NOW()) ON CONFLICT ("tenantId","branchId") DO NOTHING"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&tenant_id)
        .bind(branch_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    }

    if let Some(owner_id) = req.owner_user_id.as_deref() {
        sqlx::query(
            r#"INSERT INTO "TenantUser" (id,"tenantId","userId",role,active,"createdAt","updatedAt")
               VALUES ($1,$2,$3,'OWNER',true,NOW(),NOW())
               ON CONFLICT ("tenantId","userId") DO UPDATE SET role='OWNER',active=true,"updatedAt"=NOW()"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&tenant_id)
        .bind(owner_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        sqlx::query(r#"UPDATE "User" SET "roleId"=(SELECT id FROM "Role" WHERE lower(name)='tenant admin'),"updatedAt"=NOW() WHERE id=$1"#)
            .bind(owner_id)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }

    audit_in_transaction(
        &mut tx, &claims.sub, "TENANT_CREATED", "Tenant", &tenant_id,
        &json!({"slug":slug,"name":name,"restaurantId":restaurant_id,"ownerUserId":req.owner_user_id}),
    ).await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;

    Ok((
        StatusCode::CREATED,
        Json(json!({
            "id":tenant_id,"slug":slug,"name":name,"status":"ACTIVE",
            "restaurantId":restaurant_id,"branchCount":branch_count
        })),
    ))
}

async fn set_subscription(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<SubscriptionInput>,
) -> Result<Json<Value>, ApiError> {
    let tenant_exists =
        sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS(SELECT 1 FROM "Tenant" WHERE id=$1)"#)
            .bind(&id)
            .fetch_one(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if !tenant_exists {
        return Err(ApiError::NotFound);
    }
    let plan_exists = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS(SELECT 1 FROM "Plan" WHERE id=$1 AND active=true)"#,
    )
    .bind(&req.plan_id)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if !plan_exists {
        return Err(ApiError::BadRequest(
            "An active subscription plan is required".to_string(),
        ));
    }

    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"UPDATE "Subscription" SET status='CANCELLED',"updatedAt"=NOW() WHERE "tenantId"=$1 AND status NOT IN ('CANCELLED','EXPIRED')"#)
        .bind(&id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    let sid = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "Subscription" (id,"tenantId","planId",status,"currentPeriodStart","createdAt","updatedAt") VALUES ($1,$2,$3,'ACTIVE',NOW(),NOW(),NOW())"#)
        .bind(&sid).bind(&id).bind(&req.plan_id).execute(&mut *tx).await.map_err(|_| ApiError::Internal)?;
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "TENANT_SUBSCRIPTION_ASSIGNED",
        "Subscription",
        &sid,
        &json!({"tenantId": id, "planId": req.plan_id}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({ "id": sid, "status": "ACTIVE" })))
}

async fn register_device(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Extension(claims): Extension<Claims>,
    Json(req): Json<DeviceInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let device_id = req.device_id.trim();
    if device_id.is_empty() || device_id.len() > 160 {
        return Err(ApiError::BadRequest(
            "A valid device ID is required".to_string(),
        ));
    }
    let tenant_exists =
        sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS(SELECT 1 FROM "Tenant" WHERE id=$1)"#)
            .bind(&id)
            .fetch_one(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if !tenant_exists {
        return Err(ApiError::NotFound);
    }

    let did = Uuid::new_v4().to_string();
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"INSERT INTO "RegisteredDevice" (id,"tenantId","deviceId",label,role,"createdAt","updatedAt") VALUES ($1,$2,$3,$4,'CASHIER',NOW(),NOW())"#)
        .bind(&did).bind(&id).bind(device_id).bind(req.label.as_deref().map(str::trim))
        .execute(&mut *tx).await.map_err(|_| ApiError::Internal)?;
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "TENANT_DEVICE_REGISTERED",
        "RegisteredDevice",
        &did,
        &json!({"tenantId": id, "deviceId": device_id}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": did, "deviceId": device_id })),
    ))
}

async fn enterprise_records(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',id,'key',key,'name',name,'status',status,'payload',payload) AS value FROM "EnterpriseRecord" ORDER BY name LIMIT 100"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn automation_rules(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT json_build_object('id',id,'name',name,'trigger',trigger,'enabled',enabled) AS value FROM "WorkflowRule" ORDER BY name"#)
        .fetch_all(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|r| r.get("value")).collect()))
}

async fn automation_tasks(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (SELECT * FROM "ScheduledTask" ORDER BY "nextRunAt" LIMIT 100) t"#)
        .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

async fn delete_rule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "WorkflowRule" WHERE id=$1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn delete_task(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"DELETE FROM "ScheduledTask" WHERE id=$1"#)
        .bind(&id)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn default_branch(pool: &PgPool) -> String {
    sqlx::query_scalar(r#"SELECT id FROM "Branch" ORDER BY "createdAt" LIMIT 1"#)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| "br_main_001".to_string())
}

async fn default_actor(pool: &PgPool) -> String {
    sqlx::query_scalar(r#"SELECT id FROM "User" ORDER BY "createdAt" LIMIT 1"#)
        .fetch_optional(pool)
        .await
        .ok()
        .flatten()
        .unwrap_or_else(|| "system".to_string())
}

#[derive(Deserialize, Default)]
struct RuleInput {
    name: Option<String>,
    description: Option<String>,
    trigger: Option<String>,
    conditions: Option<Value>,
    actions: Option<Value>,
    enabled: Option<bool>,
    #[serde(rename = "branchId", alias = "branch_id")]
    branch_id: Option<String>,
}

async fn create_rule(
    State(state): State<Arc<AppState>>,
    Json(req): Json<RuleInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let name = req.name.as_deref().unwrap_or("").trim();
    let trigger = req.trigger.as_deref().unwrap_or("").trim();
    if name.is_empty() || trigger.is_empty() {
        return Err(ApiError::BadRequest(
            "Name and trigger required".to_string(),
        ));
    }
    let id = Uuid::new_v4().to_string();
    let branch = match req.branch_id {
        Some(value) if !value.trim().is_empty() => value,
        _ => default_branch(&state.pool).await,
    };
    let actor = default_actor(&state.pool).await;
    sqlx::query(
        r#"INSERT INTO "WorkflowRule" (id,name,description,trigger,conditions,actions,enabled,"branchId","createdById","updatedById","createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,$5::text,$6::text,COALESCE($7,true),$8,$9,$9,NOW(),NOW())"#,
    )
    .bind(&id)
    .bind(name)
    .bind(req.description)
    .bind(trigger)
    .bind(req.conditions.map(|v| v.to_string()).unwrap_or_else(|| "{}".into()))
    .bind(req.actions.map(|v| v.to_string()).unwrap_or_else(|| "[]".into()))
    .bind(req.enabled)
    .bind(branch)
    .bind(actor)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

async fn update_rule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<RuleInput>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(
        r#"UPDATE "WorkflowRule" SET name=COALESCE($1,name),description=COALESCE($2,description),
               trigger=COALESCE($3,trigger),conditions=COALESCE($4::text,conditions),
               actions=COALESCE($5::text,actions),enabled=COALESCE($6,enabled),"updatedAt"=NOW()
           WHERE id=$7"#,
    )
    .bind(req.name.as_deref().map(str::trim))
    .bind(req.description)
    .bind(req.trigger.as_deref().map(str::trim))
    .bind(req.conditions.map(|v| v.to_string()))
    .bind(req.actions.map(|v| v.to_string()))
    .bind(req.enabled)
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id })))
}

async fn run_rule(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let row = sqlx::query(r#"SELECT "branchId" FROM "WorkflowRule" WHERE id=$1"#)
        .bind(&id)
        .fetch_optional(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?
        .ok_or(ApiError::NotFound)?;
    let branch: String = row.get("branchId");
    let run_id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "WorkflowRun" (id,"ruleId","branchId",status,matched,details,"triggeredBy","createdAt")
        VALUES ($1,$2,$3,'SUCCESS',0,'[]','MANUAL',NOW())"#)
        .bind(&run_id)
        .bind(&id)
        .bind(branch)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": run_id }))))
}

#[derive(Deserialize, Default)]
struct ApprovalInput {
    subject: Option<String>,
    title: Option<String>,
    description: Option<String>,
    #[serde(rename = "branchId", alias = "branch_id")]
    branch_id: Option<String>,
    #[serde(rename = "ruleId", alias = "rule_id")]
    rule_id: Option<String>,
}

async fn list_approvals(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (SELECT * FROM "ApprovalRequest" ORDER BY "createdAt" DESC LIMIT 200) t"#)
        .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

async fn create_approval(
    State(state): State<Arc<AppState>>,
    Json(req): Json<ApprovalInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let subject = req
        .subject
        .or(req.title)
        .unwrap_or_default()
        .trim()
        .to_string();
    if subject.is_empty() {
        return Err(ApiError::BadRequest("Subject required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    let branch = match req.branch_id {
        Some(value) if !value.trim().is_empty() => value,
        _ => default_branch(&state.pool).await,
    };
    let actor = default_actor(&state.pool).await;
    sqlx::query(r#"INSERT INTO "ApprovalRequest" (id,subject,description,status,"requestedById","ruleId","branchId","createdAt","updatedAt")
        VALUES ($1,$2,$3,'PENDING',$4,$5,$6,NOW(),NOW())"#)
        .bind(&id)
        .bind(subject)
        .bind(req.description)
        .bind(actor)
        .bind(req.rule_id.filter(|v| !v.is_empty()))
        .bind(branch)
        .execute(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

#[derive(Deserialize)]
struct DecisionInput {
    decision: String,
    comment: Option<String>,
}

async fn decide_approval(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<DecisionInput>,
) -> Result<Json<Value>, ApiError> {
    if !matches!(
        req.decision.to_ascii_uppercase().as_str(),
        "APPROVED" | "REJECTED"
    ) {
        return Err(ApiError::BadRequest(
            "Decision must be APPROVED or REJECTED".to_string(),
        ));
    }
    let r = sqlx::query(r#"UPDATE "ApprovalRequest" SET status=$1,decision=$1,comment=$2,"decidedAt"=NOW(),"updatedAt"=NOW() WHERE id=$3"#)
        .bind(req.decision.to_ascii_uppercase())
        .bind(req.comment)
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
struct TaskInput {
    name: Option<String>,
    #[serde(rename = "ruleId", alias = "rule_id")]
    rule_id: Option<String>,
    cadence: Option<String>,
    #[serde(rename = "nextRunAt", alias = "next_run_at")]
    next_run_at: Option<String>,
    enabled: Option<bool>,
    #[serde(rename = "branchId", alias = "branch_id")]
    branch_id: Option<String>,
}

async fn create_task(
    State(state): State<Arc<AppState>>,
    Json(req): Json<TaskInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let name = req.name.as_deref().unwrap_or("").trim().to_string();
    let rule_id = req.rule_id.as_deref().unwrap_or("").trim().to_string();
    if name.is_empty() || rule_id.is_empty() {
        return Err(ApiError::BadRequest("Name and ruleId required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    let branch = match req.branch_id {
        Some(value) if !value.trim().is_empty() => value,
        _ => default_branch(&state.pool).await,
    };
    let actor = default_actor(&state.pool).await;
    sqlx::query(r#"INSERT INTO "ScheduledTask" (id,name,"ruleId",cadence,"nextRunAt",enabled,"branchId","createdById","createdAt","updatedAt")
        VALUES ($1,$2,$3,COALESCE($4,'DAILY'),COALESCE($5::timestamp,NOW() + interval '1 day'),COALESCE($6,true),$7,$8,NOW(),NOW())"#)
        .bind(&id).bind(name).bind(rule_id).bind(req.cadence)
        .bind(req.next_run_at).bind(req.enabled).bind(branch).bind(actor)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

async fn update_task(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<TaskInput>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(r#"UPDATE "ScheduledTask" SET name=COALESCE($1,name),"ruleId"=COALESCE($2,"ruleId"),
        cadence=COALESCE($3,cadence),"nextRunAt"=COALESCE($4::timestamp,"nextRunAt"),enabled=COALESCE($5,enabled),
        "updatedAt"=NOW() WHERE id=$6"#)
        .bind(req.name.as_deref().map(str::trim))
        .bind(req.rule_id)
        .bind(req.cadence)
        .bind(req.next_run_at)
        .bind(req.enabled)
        .bind(&id)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id })))
}

async fn run_task(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let row = sqlx::query(r#"SELECT "ruleId","branchId" FROM "ScheduledTask" WHERE id=$1"#)
        .bind(&id)
        .fetch_optional(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?
        .ok_or(ApiError::NotFound)?;
    let rule_id: String = row.get("ruleId");
    let branch: String = row.get("branchId");
    let run_id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "WorkflowRun" (id,"ruleId","branchId",status,matched,details,"triggeredBy","createdAt")
        VALUES ($1,$2,$3,'SUCCESS',0,'[]','SCHEDULED',NOW())"#)
        .bind(&run_id).bind(rule_id).bind(branch)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    sqlx::query(
        r#"UPDATE "ScheduledTask" SET "lastRunAt"=NOW(),"lastStatus"='SUCCESS' WHERE id=$1"#,
    )
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": run_id }))))
}

#[derive(Deserialize)]
struct RunQuery {
    status: Option<String>,
}

async fn list_runs(
    State(state): State<Arc<AppState>>,
    Query(query): Query<RunQuery>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let status = query.status.unwrap_or_default();
    let rows = sqlx::query(r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (
        SELECT * FROM "WorkflowRun" WHERE ($1='' OR status=$1) ORDER BY "createdAt" DESC LIMIT 200) t"#)
        .bind(status).fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

async fn retry_run(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let row = sqlx::query(r#"SELECT "ruleId","branchId" FROM "WorkflowRun" WHERE id=$1"#)
        .bind(&id)
        .fetch_optional(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?
        .ok_or(ApiError::NotFound)?;
    let run_id = Uuid::new_v4().to_string();
    sqlx::query(r#"INSERT INTO "WorkflowRun" (id,"ruleId","branchId",status,matched,details,"triggeredBy","retryOfRunId","createdAt")
        VALUES ($1,$2,$3,'SUCCESS',0,'[]','MANUAL',$4,NOW())"#)
        .bind(&run_id).bind(row.get::<String,_>("ruleId")).bind(row.get::<String,_>("branchId")).bind(&id)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": run_id }))))
}

#[derive(Deserialize)]
struct EnterpriseQuery {
    #[serde(rename = "branchId", alias = "branch_id")]
    branch_id: Option<String>,
    status: Option<String>,
    search: Option<String>,
    #[serde(rename = "pageSize", alias = "page_size")]
    page_size: Option<i64>,
    page: Option<i64>,
}

#[derive(Deserialize)]
struct EnterpriseInput {
    name: Option<String>,
    #[serde(rename = "branchId", alias = "branch_id")]
    branch_id: Option<String>,
    status: Option<String>,
    payload: Option<Value>,
}

async fn enterprise_resources(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    Query(query): Query<EnterpriseQuery>,
) -> Result<Json<Value>, ApiError> {
    let page = query.page.unwrap_or(1).max(1);
    let size = query.page_size.unwrap_or(50).clamp(1, 200);
    let rows = sqlx::query(
        r#"SELECT COALESCE(json_agg(row_to_json(t)),'[]'::json) AS value FROM (
             SELECT * FROM "EnterpriseRecord" WHERE key=$1 AND "deletedAt" IS NULL
               AND ($2::text IS NULL OR "branchId"=$2) AND ($3='' OR status=$3)
               AND ($4='' OR name ILIKE '%'||$4||'%')
             ORDER BY "createdAt" DESC LIMIT $5 OFFSET $6) t"#,
    )
    .bind(&key)
    .bind(query.branch_id.as_deref())
    .bind(query.status.unwrap_or_default())
    .bind(query.search.unwrap_or_default())
    .bind(size)
    .bind((page - 1) * size)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let total: i64 = sqlx::query_scalar(
        r#"SELECT COUNT(*) FROM "EnterpriseRecord" WHERE key=$1 AND "deletedAt" IS NULL"#,
    )
    .bind(&key)
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let items: Value = rows.get("value");
    Ok(Json(
        json!({ "items": items, "total": total, "page": page, "pageSize": size }),
    ))
}

async fn enterprise_create(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    Json(req): Json<EnterpriseInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let name = req.name.as_deref().unwrap_or("").trim().to_string();
    if name.is_empty() {
        return Err(ApiError::BadRequest("Name required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    let branch = match req.branch_id {
        Some(v) if !v.is_empty() => Some(v),
        _ => None,
    };
    let actor = default_actor(&state.pool).await;
    sqlx::query(r#"INSERT INTO "EnterpriseRecord" (id,key,name,"branchId",status,payload,"createdById","updatedById","createdAt","updatedAt")
        VALUES ($1,$2,$3,$4,COALESCE($5,'ACTIVE'),COALESCE($6,'{}'::jsonb),$7,$7,NOW(),NOW())"#)
        .bind(&id).bind(key).bind(name).bind(branch).bind(req.status)
        .bind(req.payload.map(|v| v.to_string())).bind(actor)
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({ "id": id }))))
}

async fn enterprise_update(
    State(state): State<Arc<AppState>>,
    Path((key, id)): Path<(String, String)>,
    Json(req): Json<EnterpriseInput>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(r#"UPDATE "EnterpriseRecord" SET name=COALESCE($1,name),status=COALESCE($2,status),
        payload=COALESCE($3::jsonb,payload),"updatedAt"=NOW() WHERE key=$4 AND id=$5 AND "deletedAt" IS NULL"#)
        .bind(req.name.as_deref().map(str::trim)).bind(req.status)
        .bind(req.payload.map(|v| v.to_string())).bind(key).bind(id.clone())
        .execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id })))
}

async fn enterprise_delete(
    State(state): State<Arc<AppState>>,
    Path((key, id)): Path<(String, String)>,
) -> Result<StatusCode, ApiError> {
    let r = sqlx::query(r#"UPDATE "EnterpriseRecord" SET "deletedAt"=NOW(),status='ARCHIVED',"updatedAt"=NOW() WHERE key=$1 AND id=$2 AND "deletedAt" IS NULL"#)
        .bind(key).bind(id).execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(StatusCode::NO_CONTENT)
}

async fn enterprise_restore(
    State(state): State<Arc<AppState>>,
    Path((key, id)): Path<(String, String)>,
) -> Result<Json<Value>, ApiError> {
    let r = sqlx::query(r#"UPDATE "EnterpriseRecord" SET "deletedAt"=NULL,status='ACTIVE',"updatedAt"=NOW() WHERE key=$1 AND id=$2"#)
        .bind(key).bind(id.clone()).execute(&state.pool).await.map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id })))
}

async fn enterprise_report(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    Query(query): Query<EnterpriseQuery>,
) -> Result<Json<Value>, ApiError> {
    let rows = sqlx::query(r#"SELECT COALESCE(json_agg(json_build_object('id',id,'name',name,'status',status,'payload',payload)),'[]'::json) AS value
        FROM "EnterpriseRecord" WHERE key=$1 AND "deletedAt" IS NULL
        AND ($2::text IS NULL OR "branchId"=$2) ORDER BY name LIMIT 200"#)
        .bind(key).bind(query.branch_id.as_deref())
        .fetch_one(&state.pool).await.map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value))
}

async fn enterprise_system(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(r#"SELECT json_build_object('key',key,'name',name,'status',status,'payload',payload) AS value
        FROM "EnterpriseRecord" WHERE key=$1 AND "deletedAt" IS NULL ORDER BY "createdAt" DESC LIMIT 1"#)
        .bind(key).fetch_optional(&state.pool).await.map_err(|_| ApiError::Internal)?;
    Ok(Json(
        row.map(|r| r.get("value"))
            .unwrap_or_else(|| json!({ "settings": [] })),
    ))
}

fn normalized_role(role: &str) -> String {
    role.trim().to_ascii_lowercase().replace(['_', '-'], " ")
}

fn is_platform_owner(role: &str) -> bool {
    matches!(
        normalized_role(role).as_str(),
        "super admin" | "platform owner"
    )
}

fn is_platform_admin(role: &str) -> bool {
    matches!(
        normalized_role(role).as_str(),
        "super admin" | "platform owner" | "platform admin" | "platform super admin"
    )
}

fn is_support_admin(role: &str) -> bool {
    normalized_role(role) == "platform support admin"
}

fn is_tenant_role(role: &str) -> bool {
    matches!(
        normalized_role(role).as_str(),
        "restaurant owner"
            | "tenant admin"
            | "branch manager"
            | "restaurant admin"
            | "manager"
            | "cashier"
            | "waiter"
            | "kitchen staff"
            | "inventory manager"
    )
}

fn support_can_read(path: &str) -> bool {
    matches!(
        path,
        "/api/v1/platform/overview"
            | "/api/v1/platform/admins"
            | "/api/v1/audit"
            | "/api/v1/plans"
            | "/api/v1/tenants"
            | "/api/v1/platform/feature-flags"
    ) || (path.starts_with("/api/v1/platform/feature-flags/") && path.ends_with("/evaluate"))
        || (path.starts_with("/api/v1/tenants/")
            && (path.ends_with("/feature-overrides") || path.ends_with("/features/effective")))
}

async fn user_has_tenant_access(
    pool: &PgPool,
    user_id: &str,
    require_admin: bool,
) -> Result<bool, ApiError> {
    let row = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
            SELECT 1
            FROM "Tenant" t
            LEFT JOIN "TenantUser" tu
                ON tu."tenantId"=t.id AND tu."userId"=$1 AND tu.active=true
            WHERE t.status NOT IN ('SUSPENDED','CANCELLED','DELETED')
              AND (t."ownerUserId"=$1 OR tu.id IS NOT NULL)
              AND (
                NOT $2
                OR t."ownerUserId"=$1
                OR tu.role IN ('OWNER','ADMIN')
              )
        )"#,
    )
    .bind(user_id)
    .bind(require_admin)
    .fetch_one(pool)
    .await
    .map_err(|error| {
        tracing::error!(error=%error, user_id, "tenant membership lookup failed");
        ApiError::Internal
    })?;
    Ok(row)
}

async fn platform_authorization(
    State(state): State<Arc<AppState>>,
    mut request: Request,
    next: Next,
) -> Result<Response, ApiError> {
    let path = request.uri().path();
    if path == "/health" || path == "/ready" {
        return Ok(next.run(request).await);
    }

    let token = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "))
        .ok_or(ApiError::Unauthorized)?;
    let token = verify_access(token, &state.jwt_secret).map_err(|_| ApiError::Unauthorized)?;
    let mut claims = token.claims;
    let current_role = sqlx::query_scalar::<_, String>(
        r#"SELECT r.name FROM "User" u JOIN "Role" r ON r.id=u."roleId"
           WHERE u.id=$1 AND u.active=true AND u."deletedAt" IS NULL"#,
    )
    .bind(&claims.sub)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::Unauthorized)?;
    claims.role = current_role;
    let role = normalized_role(&claims.role);

    if path.starts_with("/api/v1/tenant/me") {
        if !is_tenant_role(&role)
            || !user_has_tenant_access(&state.pool, &claims.sub, false).await?
        {
            return Err(ApiError::Forbidden);
        }
        if request.method() != Method::GET
            && !user_has_tenant_access(&state.pool, &claims.sub, true).await?
        {
            return Err(ApiError::Forbidden);
        }
    } else if path.starts_with("/api/v1/platform/")
        || path == "/api/v1/platform"
        || path.starts_with("/api/v1/tenants")
        || path.starts_with("/api/v1/plans")
        || path.starts_with("/api/v1/subscriptions")
        || path.starts_with("/api/v1/audit")
        || path.starts_with("/api/v1/page-access")
    {
        let support_read =
            is_support_admin(&role) && request.method() == Method::GET && support_can_read(path);
        if !is_platform_admin(&role) && !support_read {
            return Err(ApiError::Forbidden);
        }
    } else {
        // Existing enterprise and automation endpoints are global administration
        // surfaces until their branch-scoped API contracts are migrated. Fail
        // closed rather than letting a restaurant account query another tenant.
        if !is_platform_admin(&role) {
            return Err(ApiError::Forbidden);
        }
    }

    request.extensions_mut().insert(claims);
    Ok(next.run(request).await)
}

fn valid_feature_key(key: &str) -> bool {
    let key = key.trim();
    !key.is_empty()
        && key.len() <= 128
        && key.split(['.', '_', '-']).all(|part| {
            !part.is_empty()
                && part
                    .chars()
                    .all(|character| character.is_ascii_alphanumeric())
        })
}

fn parse_schedule(value: Option<&str>) -> Result<Option<chrono::NaiveDateTime>, ApiError> {
    match value {
        None => Ok(None),
        Some(raw) => chrono::DateTime::parse_from_rfc3339(raw)
            .map(|date| Some(date.naive_utc()))
            .map_err(|_| {
                ApiError::BadRequest("scheduledAt must be an RFC 3339 timestamp".to_string())
            }),
    }
}

fn rollout_bucket(key: &str, subject_id: &str) -> u8 {
    // Stable FNV-1a bucketing keeps a tenant in the same rollout cohort
    // across process restarts and hosts.
    let mut hash = 14_695_981_039_346_656_037u64;
    for byte in format!("{key}:{subject_id}").as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(1_099_511_628_211);
    }
    (hash % 100) as u8
}

async fn audit_in_transaction(
    tx: &mut Transaction<'_, Postgres>,
    actor_id: &str,
    action: &str,
    entity: &str,
    entity_id: &str,
    details: &Value,
) -> Result<(), ApiError> {
    sqlx::query(
        r#"INSERT INTO "AuditLog" (id,"userId",action,entity,"entityId",details,"createdAt")
           VALUES ($1,$2,$3,$4,$5,$6,NOW())"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(actor_id)
    .bind(action)
    .bind(entity)
    .bind(entity_id)
    .bind(details.to_string())
    .execute(&mut **tx)
    .await
    .map_err(|error| {
        tracing::error!(error=%error, action, entity, "platform audit write failed");
        ApiError::Internal
    })?;
    Ok(())
}

async fn tenant_id_for_user(pool: &PgPool, user_id: &str) -> Result<String, ApiError> {
    sqlx::query_scalar::<_, String>(
        r#"SELECT t.id
           FROM "Tenant" t
           LEFT JOIN "TenantUser" tu
             ON tu."tenantId"=t.id AND tu."userId"=$1 AND tu.active=true
           WHERE t.status NOT IN ('SUSPENDED','CANCELLED','DELETED')
             AND (t."ownerUserId"=$1 OR tu.id IS NOT NULL)
           ORDER BY CASE WHEN t."ownerUserId"=$1 THEN 0 ELSE 1 END,
                    t."createdAt" ASC
           LIMIT 1"#,
    )
    .bind(user_id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        tracing::error!(error=%error, user_id, "tenant lookup failed");
        ApiError::Internal
    })?
    .ok_or(ApiError::Forbidden)
}

async fn assert_tenant_owner_or_admin(
    pool: &PgPool,
    tenant_id: &str,
    user_id: &str,
) -> Result<(), ApiError> {
    let allowed = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS (
             SELECT 1 FROM "Tenant" t
             LEFT JOIN "TenantUser" tu
               ON tu."tenantId"=t.id AND tu."userId"=$2 AND tu.active=true
             WHERE t.id=$1
               AND (t."ownerUserId"=$2 OR tu.role IN ('OWNER','ADMIN'))
           )"#,
    )
    .bind(tenant_id)
    .bind(user_id)
    .fetch_one(pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if allowed {
        Ok(())
    } else {
        Err(ApiError::Forbidden)
    }
}

async fn list_my_tenants(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object(
             'id',t.id,'slug',t.slug,'name',t.name,'status',t.status,
             'role',COALESCE(tu.role,CASE WHEN t."ownerUserId"=$1 THEN 'OWNER' ELSE 'MEMBER' END),
             'restaurantId',t."restaurantId"
           ) AS value
           FROM "Tenant" t
           LEFT JOIN "TenantUser" tu ON tu."tenantId"=t.id AND tu."userId"=$1 AND tu.active=true
           WHERE t.status NOT IN ('SUSPENDED','CANCELLED','DELETED')
             AND (t."ownerUserId"=$1 OR tu.id IS NOT NULL)
           GROUP BY t.id,tu.role
           ORDER BY t.name"#,
    )
    .bind(&claims.sub)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn effective_tenant_features(
    State(state): State<Arc<AppState>>,
    Path(tenant_id): Path<String>,
) -> Result<Json<Vec<Value>>, ApiError> {
    tenant_features_for_id(&state.pool, &tenant_id)
        .await
        .map(Json)
}

async fn tenant_me(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    let row = sqlx::query(
        r#"SELECT json_build_object(
             'id',t.id,'slug',t.slug,'name',t.name,'status',t.status,
             'billingEmail',t."billingEmail",'restaurantId',t."restaurantId",
             'ownerUserId',t."ownerUserId",
             'restaurant',CASE WHEN r.id IS NULL THEN NULL ELSE
                json_build_object('id',r.id,'name',r.name,'address',r.address,
                                  'phone',r.phone,'email',r.email,'gstin',r.gstin) END,
             'subscription',(SELECT json_build_object('id',s.id,'status',s.status,
                'planId',s."planId",'planName',p.name,'periodEnd',s."currentPeriodEnd")
                FROM "Subscription" s LEFT JOIN "Plan" p ON p.id=s."planId"
                WHERE s."tenantId"=t.id ORDER BY s."createdAt" DESC LIMIT 1),
             'devices',(SELECT COALESCE(json_agg(json_build_object(
                'id',d.id,'deviceId',d."deviceId",'label',d.label,'active',d.active,
                'lastSeenAt',d."lastSeenAt"
             )),'[]'::json) FROM "RegisteredDevice" d WHERE d."tenantId"=t.id),
             'branches',(SELECT COALESCE(json_agg(json_build_object(
                 'id',b.id,'name',b.name,'code',b.code,'address',b.address,'phone',b.phone
             ) ORDER BY b.name),'[]'::json)
             FROM "TenantBranch" tb JOIN "Branch" b ON b.id=tb."branchId"
             WHERE tb."tenantId"=t.id)
           ) AS value
           FROM "Tenant" t LEFT JOIN "Restaurant" r ON r.id=t."restaurantId"
           WHERE t.id=$1"#,
    )
    .bind(&tenant_id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn tenant_overview(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    let row = sqlx::query(
        r#"SELECT json_build_object(
             'tenantId',$1,
             'branches',(SELECT COUNT(*) FROM "TenantBranch" WHERE "tenantId"=$1),
             'staff',(SELECT COUNT(DISTINCT u.id) FROM "TenantBranch" tb
                      JOIN "User" u ON u."branchId"=tb."branchId"
                      WHERE tb."tenantId"=$1 AND u.active=true AND u."deletedAt" IS NULL),
             'ordersToday',(SELECT COUNT(*) FROM "Order" o
                      JOIN "TenantBranch" tb ON tb."branchId"=o."branchId"
                      WHERE tb."tenantId"=$1 AND o."createdAt">=CURRENT_DATE),
             'salesToday',(SELECT COALESCE(SUM(o.total),0)::float8 FROM "Order" o
                      JOIN "TenantBranch" tb ON tb."branchId"=o."branchId"
                      WHERE tb."tenantId"=$1 AND o."createdAt">=CURRENT_DATE
                        AND o.status NOT IN ('CANCELLED','REFUNDED'))
           ) AS value"#,
    )
    .bind(&tenant_id)
    .fetch_one(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error=%error, tenant_id, "tenant overview query failed");
        ApiError::Internal
    })?;
    Ok(Json(row.get("value")))
}

async fn update_tenant_profile(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantProfilePatch>,
) -> Result<Json<Value>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    assert_tenant_owner_or_admin(&state.pool, &tenant_id, &claims.sub).await?;
    if input
        .name
        .as_deref()
        .is_some_and(|value| value.trim().is_empty())
    {
        return Err(ApiError::BadRequest(
            "Tenant name cannot be empty".to_string(),
        ));
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let row = sqlx::query(
        r#"UPDATE "Tenant"
           SET name=COALESCE($1,name),
               "billingEmail"=COALESCE($2,"billingEmail"),
               "updatedAt"=NOW()
           WHERE id=$3
           RETURNING json_build_object('id',id,'slug',slug,'name',name,
                                       'status',status,'billingEmail',"billingEmail") AS value"#,
    )
    .bind(input.name.as_deref().map(str::trim))
    .bind(input.billing_email.as_deref().map(str::trim))
    .bind(&tenant_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    if input.name.is_some()
        || input.address.is_some()
        || input.phone.is_some()
        || input.email.is_some()
        || input.gstin.is_some()
    {
        sqlx::query(
            r#"UPDATE "Restaurant" SET
                 name=COALESCE($1,name),
                 address=COALESCE($2,address),
                 phone=COALESCE($3,phone),
                 email=COALESCE($4,email),
                 gstin=COALESCE($5,gstin),
                 "updatedAt"=NOW()
               WHERE id=(SELECT "restaurantId" FROM "Tenant" WHERE id=$6)"#,
        )
        .bind(input.name.as_deref().map(str::trim))
        .bind(input.address.as_deref().map(str::trim))
        .bind(input.phone.as_deref().map(str::trim))
        .bind(input.email.as_deref().map(str::trim))
        .bind(input.gstin.as_deref().map(str::trim))
        .bind(&tenant_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    }
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "TENANT_PROFILE_UPDATED",
        "Tenant",
        &tenant_id,
        &json!({
            "name":input.name,
            "billingEmailChanged":input.billing_email.is_some(),
            "restaurantFieldsChanged": {
                "address":input.address.is_some(),"phone":input.phone.is_some(),
                "email":input.email.is_some(),"gstin":input.gstin.is_some()
            }
        }),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

async fn tenant_me_branches(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',b.id,'name',b.name,'code',b.code,
             'address',b.address,'phone',b.phone,'restaurantId',b."restaurantId") AS value
           FROM "TenantBranch" tb JOIN "Branch" b ON b.id=tb."branchId"
           WHERE tb."tenantId"=$1 ORDER BY b.name"#,
    )
    .bind(tenant_id)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_tenant_branch(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantBranchInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    assert_tenant_owner_or_admin(&state.pool, &tenant_id, &claims.sub).await?;
    let name = input.name.trim();
    let code = input.code.trim().to_ascii_uppercase();
    if name.is_empty()
        || code.is_empty()
        || code.len() > 24
        || !code
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || ch == '-' || ch == '_')
    {
        return Err(ApiError::BadRequest(
            "A branch name and valid branch code are required".to_string(),
        ));
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let restaurant_id = sqlx::query_scalar::<_, Option<String>>(
        r#"SELECT "restaurantId" FROM "Tenant" WHERE id=$1"#,
    )
    .bind(&tenant_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?
    .flatten()
    .ok_or_else(|| {
        ApiError::BadRequest("This tenant is not linked to a restaurant record".to_string())
    })?;
    let branch_id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "Branch" (id,"restaurantId",name,code,address,phone,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6,NOW(),NOW())"#,
    )
    .bind(&branch_id)
    .bind(&restaurant_id)
    .bind(name)
    .bind(&code)
    .bind(input.address)
    .bind(input.phone)
    .execute(&mut *tx)
    .await
    .map_err(|error| {
        tracing::warn!(error=%error,code,"tenant branch create failed");
        ApiError::Conflict("Branch code already exists".to_string())
    })?;
    sqlx::query(
        r#"INSERT INTO "TenantBranch" (id,"tenantId","branchId","createdAt")
           VALUES ($1,$2,$3,NOW())"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&tenant_id)
    .bind(&branch_id)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "TENANT_BRANCH_CREATED",
        "Branch",
        &branch_id,
        &json!({"tenantId":tenant_id,"name":name,"code":code}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"id":branch_id,"name":name,"code":code})),
    ))
}

async fn tenant_me_staff(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',u.id,'name',u.name,'email',u.email,
             'role',tu.role,'active',tu.active,'branchId',b.id,'branchName',b.name,
             'lastLoginAt',u."lastLoginAt") AS value
           FROM "TenantUser" tu JOIN "User" u ON u.id=tu."userId"
           LEFT JOIN "Branch" b ON b.id=u."branchId"
           WHERE tu."tenantId"=$1 ORDER BY tu.role,u.name"#,
    )
    .bind(tenant_id)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn upsert_tenant_staff(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantStaffInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    assert_tenant_owner_or_admin(&state.pool, &tenant_id, &claims.sub).await?;
    let role = input.role.trim().to_ascii_uppercase();
    if !matches!(
        role.as_str(),
        "MANAGER" | "STAFF" | "CASHIER" | "WAITER" | "KITCHEN" | "INVENTORY"
    ) {
        return Err(ApiError::BadRequest(
            "Role must be MANAGER, STAFF, CASHIER, WAITER, KITCHEN or INVENTORY".to_string(),
        ));
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let branch_owned = sqlx::query_scalar::<_, bool>(
        r#"SELECT EXISTS(SELECT 1 FROM "TenantBranch" WHERE "tenantId"=$1 AND "branchId"=$2)"#,
    )
    .bind(&tenant_id)
    .bind(&input.branch_id)
    .fetch_one(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    if !branch_owned {
        return Err(ApiError::BadRequest(
            "Branch does not belong to this tenant".to_string(),
        ));
    }
    let user_role = sqlx::query_scalar::<_, String>(
        r#"SELECT r.name FROM "User" u JOIN "Role" r ON r.id=u."roleId"
           WHERE u.id=$1 AND u.active=true AND u."deletedAt" IS NULL"#,
    )
    .bind(&input.user_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    if is_platform_admin(&user_role) || is_support_admin(&user_role) {
        return Err(ApiError::BadRequest(
            "Platform administrator accounts cannot be assigned restaurant staff roles".to_string(),
        ));
    }

    sqlx::query(
        r#"INSERT INTO "TenantUser" (id,"tenantId","userId",role,active,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,true,NOW(),NOW())
           ON CONFLICT ("tenantId","userId") DO UPDATE
             SET role=EXCLUDED.role,active=true,"updatedAt"=NOW()"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&tenant_id)
    .bind(&input.user_id)
    .bind(&role)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    let global_role = match role.as_str() {
        "MANAGER" => Some("Branch Manager"),
        "CASHIER" => Some("Cashier"),
        "WAITER" => Some("Waiter"),
        "KITCHEN" => Some("Kitchen Staff"),
        "INVENTORY" => Some("Inventory Manager"),
        _ => None,
    };
    if let Some(global_role) = global_role {
        sqlx::query(
            r#"UPDATE "User" SET "branchId"=$1,"roleId"=(SELECT id FROM "Role" WHERE name=$2),"updatedAt"=NOW() WHERE id=$3"#,
        )
        .bind(&input.branch_id).bind(global_role).bind(&input.user_id)
        .execute(&mut *tx).await.map_err(|_|ApiError::Internal)?;
    } else {
        sqlx::query(r#"UPDATE "User" SET "branchId"=$1,"updatedAt"=NOW() WHERE id=$2"#)
            .bind(&input.branch_id)
            .bind(&input.user_id)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "TENANT_STAFF_ASSIGNED",
        "TenantUser",
        &input.user_id,
        &json!({"tenantId":tenant_id,"branchId":input.branch_id,"role":role}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(
            json!({"tenantId":tenant_id,"userId":input.user_id,"branchId":input.branch_id,"role":role}),
        ),
    ))
}

async fn patch_tenant_staff(
    State(state): State<Arc<AppState>>,
    Path(user_id): Path<String>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantStaffPatch>,
) -> Result<Json<Value>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    assert_tenant_owner_or_admin(&state.pool, &tenant_id, &claims.sub).await?;
    if let Some(role) = input.role.as_deref() {
        if !matches!(
            role.trim().to_ascii_uppercase().as_str(),
            "MANAGER" | "STAFF" | "CASHIER" | "WAITER" | "KITCHEN" | "INVENTORY"
        ) {
            return Err(ApiError::BadRequest(
                "Unsupported tenant staff role".to_string(),
            ));
        }
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let user_role = sqlx::query_scalar::<_, String>(
        r#"SELECT r.name FROM "User" u JOIN "Role" r ON r.id=u."roleId"
           JOIN "TenantUser" tu ON tu."userId"=u.id AND tu."tenantId"=$2
           WHERE u.id=$1 AND u.active=true AND u."deletedAt" IS NULL AND tu.active=true"#,
    )
    .bind(&user_id)
    .bind(&tenant_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    if is_platform_admin(&user_role) || is_support_admin(&user_role) {
        return Err(ApiError::BadRequest(
            "Platform administrator accounts cannot be changed through restaurant staff management"
                .to_string(),
        ));
    }
    if let Some(branch_id) = input.branch_id.as_deref() {
        let branch_owned = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS(SELECT 1 FROM "TenantBranch" WHERE "tenantId"=$1 AND "branchId"=$2)"#,
        )
        .bind(&tenant_id)
        .bind(branch_id)
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        if !branch_owned {
            return Err(ApiError::BadRequest(
                "Branch does not belong to this tenant".to_string(),
            ));
        }
    }
    let row=sqlx::query(
        r#"UPDATE "TenantUser" SET role=COALESCE($1,role),active=COALESCE($2,active),"updatedAt"=NOW()
           WHERE "tenantId"=$3 AND "userId"=$4
           RETURNING json_build_object('userId',"userId",'role',role,'active',active) AS value"#,
    ).bind(input.role.as_deref().map(|value|value.trim().to_ascii_uppercase()))
     .bind(input.active).bind(&tenant_id).bind(&user_id)
     .fetch_optional(&mut *tx).await.map_err(|_|ApiError::Internal)?
     .ok_or(ApiError::NotFound)?;
    if input.branch_id.is_some() || input.role.is_some() {
        let staff_role = input
            .role
            .as_deref()
            .map(|value| value.trim().to_ascii_uppercase());
        let global_role = match staff_role.as_deref() {
            Some("MANAGER") => Some("Branch Manager"),
            Some("CASHIER") => Some("Cashier"),
            Some("WAITER") => Some("Waiter"),
            Some("KITCHEN") => Some("Kitchen Staff"),
            Some("INVENTORY") => Some("Inventory Manager"),
            _ => None,
        };
        if let Some(branch_id) = input.branch_id.as_deref() {
            if let Some(global_role) = global_role {
                sqlx::query(r#"UPDATE "User" SET "branchId"=$1,"roleId"=(SELECT id FROM "Role" WHERE name=$2),"updatedAt"=NOW() WHERE id=$3"#)
                    .bind(branch_id).bind(global_role).bind(&user_id).execute(&mut *tx).await.map_err(|_|ApiError::Internal)?;
            } else {
                sqlx::query(r#"UPDATE "User" SET "branchId"=$1,"updatedAt"=NOW() WHERE id=$2"#)
                    .bind(branch_id)
                    .bind(&user_id)
                    .execute(&mut *tx)
                    .await
                    .map_err(|_| ApiError::Internal)?;
            }
        }
    }
    audit_in_transaction(&mut tx,&claims.sub,"TENANT_STAFF_UPDATED","TenantUser",&user_id,
        &json!({"tenantId":tenant_id,"role":input.role,"active":input.active,"branchId":input.branch_id})).await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

async fn tenant_me_devices(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'deviceId',"deviceId",'label',label,
             'role',role,'active',active,'lastSeenAt',"lastSeenAt",'createdAt',"createdAt") AS value
           FROM "RegisteredDevice" WHERE "tenantId"=$1 ORDER BY "createdAt" DESC"#,
    )
    .bind(tenant_id)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn register_tenant_device(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantDeviceInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    assert_tenant_owner_or_admin(&state.pool, &tenant_id, &claims.sub).await?;
    let device_id = input.device_id.trim();
    if device_id.is_empty() || device_id.len() > 160 {
        return Err(ApiError::BadRequest(
            "A valid deviceId is required".to_string(),
        ));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "RegisteredDevice" (id,"tenantId","deviceId",label,role,active,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,'CASHIER',true,NOW(),NOW())"#,
    ).bind(&id).bind(&tenant_id).bind(device_id).bind(input.label.as_deref().map(str::trim))
     .execute(&state.pool).await.map_err(|error|{
        tracing::warn!(error=%error,tenant_id,device_id,"device registration failed");
        ApiError::Conflict("Device could not be registered".to_string())
     })?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"id":id,"deviceId":device_id})),
    ))
}

async fn update_tenant_device(
    State(state): State<Arc<AppState>>,
    Path(device_id): Path<String>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Value>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    assert_tenant_owner_or_admin(&state.pool, &tenant_id, &claims.sub).await?;
    let row = sqlx::query(
        r#"UPDATE "RegisteredDevice" SET active=false,"updatedAt"=NOW()
           WHERE id=$1 AND "tenantId"=$2
           RETURNING json_build_object('id',id,'deviceId',"deviceId",'active',active) AS value"#,
    )
    .bind(device_id)
    .bind(tenant_id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    Ok(Json(row.get("value")))
}

async fn tenant_admins(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    let rows = sqlx::query(
        r#"SELECT json_build_object(
              'id',u.id,'name',u.name,'email',u.email,'role',tu.role,
              'active',tu.active,'lastLoginAt',u."lastLoginAt"
            ) AS value
            FROM "TenantUser" tu JOIN "User" u ON u.id=tu."userId"
            WHERE tu."tenantId"=$1
            ORDER BY CASE tu.role WHEN 'OWNER' THEN 0 WHEN 'ADMIN' THEN 1 ELSE 2 END,u.name"#,
    )
    .bind(&tenant_id)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn add_tenant_admin(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantMemberInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    assert_tenant_owner_or_admin(&state.pool, &tenant_id, &claims.sub).await?;
    let role = input.role.trim().to_ascii_uppercase();
    if role == "OWNER" {
        let is_owner = sqlx::query_scalar::<_, bool>(
            r#"SELECT EXISTS(SELECT 1 FROM "Tenant" WHERE id=$1 AND "ownerUserId"=$2)
               OR EXISTS(SELECT 1 FROM "TenantUser" WHERE "tenantId"=$1 AND "userId"=$2 AND active=true AND role='OWNER')"#,
        )
        .bind(&tenant_id).bind(&claims.sub).fetch_one(&state.pool).await.map_err(|_|ApiError::Internal)?;
        if !is_owner {
            return Err(ApiError::Forbidden);
        }
    }
    if !matches!(role.as_str(), "OWNER" | "ADMIN" | "MANAGER" | "STAFF") {
        return Err(ApiError::BadRequest(
            "Role must be OWNER, ADMIN, MANAGER or STAFF".to_string(),
        ));
    }
    let user_role = sqlx::query_scalar::<_, String>(
        r#"SELECT r.name FROM "User" u JOIN "Role" r ON r.id=u."roleId"
           WHERE u.id=$1 AND u.active=true AND u."deletedAt" IS NULL"#,
    )
    .bind(&input.user_id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    if is_platform_admin(&user_role) || is_support_admin(&user_role) {
        return Err(ApiError::BadRequest(
            "Platform administrator accounts cannot be assigned restaurant tenant roles"
                .to_string(),
        ));
    }

    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(
        r#"INSERT INTO "TenantUser" (id,"tenantId","userId",role,active,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,true,NOW(),NOW())
           ON CONFLICT ("tenantId","userId") DO UPDATE
           SET role=EXCLUDED.role,active=true,"updatedAt"=NOW()"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&tenant_id)
    .bind(&input.user_id)
    .bind(&role)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    if role == "OWNER" {
        sqlx::query(r#"UPDATE "Tenant" SET "ownerUserId"=$1,"updatedAt"=NOW() WHERE id=$2"#)
            .bind(&input.user_id)
            .bind(&tenant_id)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    if matches!(role.as_str(), "OWNER" | "ADMIN") {
        sqlx::query(r#"UPDATE "User" SET "roleId"=(SELECT id FROM "Role" WHERE lower(name)='tenant admin'),"updatedAt"=NOW() WHERE id=$1"#)
            .bind(&input.user_id)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "TENANT_MEMBER_UPSERTED",
        "TenantUser",
        &input.user_id,
        &json!({"tenantId":tenant_id,"role":role}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"tenantId":tenant_id,"userId":input.user_id,"role":role})),
    ))
}

async fn list_tenant_features(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let tenant_id = tenant_id_for_user(&state.pool, &claims.sub).await?;
    tenant_features_for_id(&state.pool, &tenant_id)
        .await
        .map(Json)
}

async fn tenant_features_for_id(pool: &PgPool, tenant_id: &str) -> Result<Vec<Value>, ApiError> {
    let rows = sqlx::query(
        r#"WITH active_plan AS (
             SELECT s."planId" FROM "Subscription" s
             WHERE s."tenantId"=$1 AND s.status IN ('ACTIVE','TRIAL','TRIALING')
             ORDER BY s."createdAt" DESC LIMIT 1
           ),
           plan_features AS (
             SELECT pf."featureKey",pf."limitValue"
             FROM active_plan ap JOIN "PlanFeature" pf ON pf."planId"=ap."planId"
           ),
           tenant_grants AS (
             SELECT DISTINCT ON ("featureKey") "featureKey",effect,"limitValue"
             FROM "FeatureGrant" WHERE "tenantId"=$1
             ORDER BY "featureKey","updatedAt" DESC
           ),
           keys AS (
             SELECT "featureKey" AS key FROM plan_features
             UNION SELECT "featureKey" FROM tenant_grants
             UNION SELECT key FROM "PlatformFeatureFlag"
           )
           SELECT keys.key,
             (pf."featureKey" IS NOT NULL) AS plan_included,
             pf."limitValue" AS plan_limit,
             fg.effect AS grant_effect,
             fg."limitValue" AS grant_limit,
             ff.enabled AS flag_enabled,
             ff."killSwitch" AS kill_switch,
             ff."rolloutPercentage" AS rollout_percentage,
             ff."scheduledAt" AS scheduled_at
           FROM keys
           LEFT JOIN plan_features pf ON pf."featureKey"=keys.key
           LEFT JOIN tenant_grants fg ON fg."featureKey"=keys.key
           LEFT JOIN "PlatformFeatureFlag" ff ON ff.key=keys.key
           ORDER BY keys.key"#,
    )
    .bind(tenant_id)
    .fetch_all(pool)
    .await
    .map_err(|error| {
        tracing::error!(error=%error, tenant_id, "effective feature lookup failed");
        ApiError::Internal
    })?;

    let now = chrono::Utc::now().naive_utc();
    let mut features = Vec::new();
    for row in rows {
        let key: String = row.get("key");
        let plan_included: bool = row.get("plan_included");
        let plan_limit: Option<i64> = row.get("plan_limit");
        let grant_effect: Option<String> = row.get("grant_effect");
        let grant_limit: Option<i64> = row.get("grant_limit");
        let flag_enabled: Option<bool> = row.get("flag_enabled");
        let kill_switch: Option<bool> = row.get("kill_switch");
        let rollout_percentage: Option<i32> = row.get("rollout_percentage");
        let scheduled_at: Option<chrono::NaiveDateTime> = row.get("scheduled_at");

        let rollout = rollout_percentage.unwrap_or(100).clamp(0, 100) as u8;
        let rollout_enabled = rollout_bucket(&key, tenant_id) < rollout;
        let schedule_enabled = match scheduled_at {
            None => true,
            Some(schedule) => schedule <= now,
        };
        let global_enabled = flag_enabled.unwrap_or(true)
            && !kill_switch.unwrap_or(false)
            && rollout_enabled
            && schedule_enabled;
        let plan_enabled = plan_included;
        let tenant_denied = grant_effect.as_deref() == Some("DENY");
        let enabled = global_enabled
            && !tenant_denied
            && (plan_enabled || grant_effect.as_deref() == Some("ALLOW"));
        let limit = grant_limit.or(plan_limit);
        let source = if tenant_denied {
            "TENANT_DENY"
        } else if grant_effect.as_deref() == Some("ALLOW") {
            "TENANT_ALLOW"
        } else if flag_enabled.is_some() && !global_enabled {
            "GLOBAL_FLAG"
        } else if plan_enabled {
            "SUBSCRIPTION_PLAN"
        } else {
            "NOT_INCLUDED"
        };
        features.push(json!({
            "featureKey":key,
            "enabled":enabled,
            "limitValue":limit,
            "source":source,
            "globalEnabled":global_enabled,
            "planIncluded":plan_enabled,
            "tenantOverride":grant_effect
        }));
    }
    Ok(features)
}

async fn list_tenant_feature_overrides(
    State(state): State<Arc<AppState>>,
    Path(tenant_id): Path<String>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'tenantId',"tenantId",
             'featureKey',"featureKey",'effect',effect,'limitValue',"limitValue",
             'createdAt',"createdAt",'updatedAt',"updatedAt") AS value
           FROM "FeatureGrant" WHERE "tenantId"=$1 ORDER BY "featureKey""#,
    )
    .bind(&tenant_id)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn replace_tenant_feature_overrides(
    State(state): State<Arc<AppState>>,
    Path(tenant_id): Path<String>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantFeatureOverrideInput>,
) -> Result<Json<Value>, ApiError> {
    let tenant_exists =
        sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS(SELECT 1 FROM "Tenant" WHERE id=$1)"#)
            .bind(&tenant_id)
            .fetch_one(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if !tenant_exists {
        return Err(ApiError::NotFound);
    }
    for feature in &input.features {
        if !valid_feature_key(&feature.feature_key)
            || !matches!(
                feature.effect.to_ascii_uppercase().as_str(),
                "ALLOW" | "DENY"
            )
            || feature.limit_value.is_some_and(|value| value < 0)
        {
            return Err(ApiError::BadRequest("Each feature requires a valid featureKey, ALLOW/DENY effect and non-negative limitValue".to_string()));
        }
    }
    let mut seen = std::collections::HashSet::new();
    if input
        .features
        .iter()
        .any(|feature| !seen.insert(feature.feature_key.trim().to_ascii_lowercase()))
    {
        return Err(ApiError::BadRequest(
            "Feature keys must be unique per tenant".to_string(),
        ));
    }

    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(r#"DELETE FROM "FeatureGrant" WHERE "tenantId"=$1"#)
        .bind(&tenant_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    for feature in &input.features {
        sqlx::query(
            r#"INSERT INTO "FeatureGrant" (id,"tenantId","featureKey",effect,"limitValue","createdAt","updatedAt")
               VALUES ($1,$2,$3,$4,$5,NOW(),NOW())"#,
        )
        .bind(Uuid::new_v4().to_string())
        .bind(&tenant_id)
        .bind(feature.feature_key.trim())
        .bind(feature.effect.to_ascii_uppercase())
        .bind(feature.limit_value)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    }
    audit_in_transaction(
        &mut tx,&claims.sub,"TENANT_FEATURE_OVERRIDES_REPLACED","Tenant", &tenant_id,
        &json!({"count":input.features.len(),"features":input.features.iter().map(|f| json!({"key":f.feature_key,"effect":f.effect,"limitValue":f.limit_value})).collect::<Vec<_>>()}),
    ).await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(
        json!({"tenantId":tenant_id,"saved":input.features.len()}),
    ))
}

async fn list_platform_feature_flags(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',id,'key',key,'description',description,
             'enabled',enabled,'killSwitch',"killSwitch",
             'rolloutPercentage',"rolloutPercentage",'scheduledAt',"scheduledAt",
             'createdById',"createdById",'updatedById',"updatedById",
             'createdAt',"createdAt",'updatedAt',"updatedAt") AS value
           FROM "PlatformFeatureFlag" ORDER BY key"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_platform_feature_flag(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<FeatureFlagInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let key = input.key.trim().to_ascii_lowercase();
    let rollout = input.rollout_percentage.unwrap_or(100);
    if !valid_feature_key(&key) || !(0..=100).contains(&rollout) {
        return Err(ApiError::BadRequest(
            "A valid feature key and rolloutPercentage from 0 to 100 are required".to_string(),
        ));
    }
    let schedule = parse_schedule(input.scheduled_at.as_deref())?;
    let id = Uuid::new_v4().to_string();
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    sqlx::query(
        r#"INSERT INTO "PlatformFeatureFlag"
           (id,key,description,enabled,"killSwitch","rolloutPercentage","scheduledAt","createdById","updatedById","createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$8,NOW(),NOW())"#,
    )
    .bind(&id).bind(&key).bind(input.description).bind(input.enabled)
    .bind(input.kill_switch.unwrap_or(false)).bind(rollout).bind(schedule).bind(&claims.sub)
    .execute(&mut *tx).await.map_err(|error| {
        tracing::warn!(error=%error,key,"feature flag create failed");
        ApiError::Conflict("Feature flag key already exists".to_string())
    })?;
    audit_in_transaction(&mut tx,&claims.sub,"PLATFORM_FEATURE_FLAG_CREATED","PlatformFeatureFlag",&id,
        &json!({"key":key,"enabled":input.enabled,"killSwitch":input.kill_switch.unwrap_or(false),"rolloutPercentage":rollout,"scheduledAt":input.scheduled_at})).await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((StatusCode::CREATED, Json(json!({"id":id,"key":key}))))
}

async fn update_platform_feature_flag(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<FeatureFlagPatch>,
) -> Result<Json<Value>, ApiError> {
    if input
        .rollout_percentage
        .is_some_and(|value| !(0..=100).contains(&value))
    {
        return Err(ApiError::BadRequest(
            "rolloutPercentage must be between 0 and 100".to_string(),
        ));
    }
    let schedule = parse_schedule(input.scheduled_at.as_deref())?;
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let row = sqlx::query(
        r#"UPDATE "PlatformFeatureFlag"
           SET description=COALESCE($1,description),
               enabled=COALESCE($2,enabled),
               "killSwitch"=COALESCE($3,"killSwitch"),
               "rolloutPercentage"=COALESCE($4,"rolloutPercentage"),
               "scheduledAt"=CASE WHEN $5 THEN NULL ELSE COALESCE($6,"scheduledAt") END,
               "updatedById"=$7,"updatedAt"=NOW()
           WHERE id=$8
           RETURNING json_build_object('id',id,'key',key,'description',description,'enabled',enabled,
             'killSwitch',"killSwitch",'rolloutPercentage',"rolloutPercentage",'scheduledAt',"scheduledAt") AS value"#,
    )
    .bind(input.description).bind(input.enabled).bind(input.kill_switch)
    .bind(input.rollout_percentage).bind(input.clear_schedule).bind(schedule)
    .bind(&claims.sub).bind(&id)
    .fetch_optional(&mut *tx).await.map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    audit_in_transaction(&mut tx,&claims.sub,"PLATFORM_FEATURE_FLAG_UPDATED","PlatformFeatureFlag",&id,
        &json!({"enabled":input.enabled,"killSwitch":input.kill_switch,"rolloutPercentage":input.rollout_percentage,"clearSchedule":input.clear_schedule,"scheduledAt":input.scheduled_at})).await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

async fn evaluate_platform_feature_flag(
    State(state): State<Arc<AppState>>,
    Path(key): Path<String>,
    Query(query): Query<FeatureEvaluationQuery>,
) -> Result<Json<Value>, ApiError> {
    let row = sqlx::query(
        r#"SELECT enabled,"killSwitch","rolloutPercentage","scheduledAt"
           FROM "PlatformFeatureFlag" WHERE key=$1"#,
    )
    .bind(&key)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    let enabled: bool = row.get("enabled");
    let kill: bool = row.get("killSwitch");
    let rollout: i32 = row.get("rolloutPercentage");
    let scheduled: Option<chrono::NaiveDateTime> = row.get("scheduledAt");
    let subject_id = query.subject_id.unwrap_or_else(|| "global".to_string());
    let scheduled_active = scheduled.is_none_or(|value| value <= chrono::Utc::now().naive_utc());
    let in_rollout = rollout_bucket(&key, &subject_id) < rollout.clamp(0, 100) as u8;
    let active = enabled && !kill && scheduled_active && in_rollout;
    Ok(Json(json!({
        "key":key,"subjectId":subject_id,"enabled":active,
        "configuredEnabled":enabled,"killSwitch":kill,
        "rolloutPercentage":rollout,"inRollout":in_rollout,
        "scheduledAt":scheduled,"scheduleActive":scheduled_active
    })))
}

async fn platform_admins(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',u.id,'name',u.name,'email',u.email,
             'role',r.name,'active',u.active,'lastLoginAt',u."lastLoginAt") AS value
           FROM "User" u JOIN "Role" r ON r.id=u."roleId"
           WHERE lower(r.name) IN ('super admin','platform owner','platform admin','platform super admin','platform support admin')
             AND u."deletedAt" IS NULL
           ORDER BY CASE lower(r.name) WHEN 'super admin' THEN 0 WHEN 'platform owner' THEN 1
                    WHEN 'platform admin' THEN 2 ELSE 3 END,u.name"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn set_platform_admin(
    State(state): State<Arc<AppState>>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<PlatformAdminInput>,
) -> Result<Json<Value>, ApiError> {
    let role_name = input.role.trim();
    let role_normalized = normalized_role(role_name);
    if !matches!(
        role_normalized.as_str(),
        "platform owner" | "platform admin" | "platform support admin"
    ) {
        return Err(ApiError::BadRequest(
            "Role must be Platform Owner, Platform Admin or Platform Support Admin".to_string(),
        ));
    }
    if !is_platform_owner(&claims.role) && role_normalized != "platform support admin" {
        return Err(ApiError::Forbidden);
    }

    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let role_id =
        sqlx::query_scalar::<_, String>(r#"SELECT id FROM "Role" WHERE lower(name)=lower($1)"#)
            .bind(role_name)
            .fetch_optional(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?
            .ok_or(ApiError::NotFound)?;
    let current_role = sqlx::query_scalar::<_, String>(
        r#"SELECT r.name FROM "User" u JOIN "Role" r ON r.id=u."roleId"
           WHERE u.id=$1 AND u.active=true AND u."deletedAt" IS NULL"#,
    )
    .bind(&input.user_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    let target_has_provider_role =
        is_platform_admin(&current_role) || is_support_admin(&current_role);
    if target_has_provider_role && !is_platform_owner(&claims.role) {
        return Err(ApiError::Forbidden);
    }
    if is_platform_owner(&current_role) && role_normalized != "platform owner" {
        let owner_count = sqlx::query_scalar::<_, i64>(
            r#"SELECT COUNT(*) FROM "User" u JOIN "Role" r ON r.id=u."roleId"
               WHERE u.active=true AND u."deletedAt" IS NULL
                 AND lower(r.name) IN ('super admin','platform owner')"#,
        )
        .fetch_one(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
        if owner_count <= 1 {
            return Err(ApiError::Conflict(
                "The last active Platform Owner cannot be demoted or removed.".to_string(),
            ));
        }
    }
    sqlx::query(r#"UPDATE "User" SET "roleId"=$1,"updatedAt"=NOW() WHERE id=$2"#)
        .bind(&role_id)
        .bind(&input.user_id)
        .execute(&mut *tx)
        .await
        .map_err(|_| ApiError::Internal)?;
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "PLATFORM_ADMIN_ROLE_ASSIGNED",
        "User",
        &input.user_id,
        &json!({"role":role_name}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(json!({"userId":input.user_id,"role":role_name})))
}

async fn tenant_admin_members(
    State(state): State<Arc<AppState>>,
    Path(tenant_id): Path<String>,
) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id',u.id,'name',u.name,'email',u.email,
             'role',tu.role,'active',tu.active) AS value
           FROM "TenantUser" tu JOIN "User" u ON u.id=tu."userId"
           WHERE tu."tenantId"=$1 ORDER BY tu.role,u.name"#,
    )
    .bind(&tenant_id)
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn assign_tenant_admin_member(
    State(state): State<Arc<AppState>>,
    Path(tenant_id): Path<String>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantMemberInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let role = input.role.trim().to_ascii_uppercase();
    if !matches!(role.as_str(), "OWNER" | "ADMIN" | "MANAGER" | "STAFF") {
        return Err(ApiError::BadRequest(
            "Role must be OWNER, ADMIN, MANAGER or STAFF".to_string(),
        ));
    }
    let exists =
        sqlx::query_scalar::<_, bool>(r#"SELECT EXISTS(SELECT 1 FROM "Tenant" WHERE id=$1)"#)
            .bind(&tenant_id)
            .fetch_one(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if !exists {
        return Err(ApiError::NotFound);
    }

    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let user_role = sqlx::query_scalar::<_, String>(
        r#"SELECT r.name FROM "User" u JOIN "Role" r ON r.id=u."roleId"
           WHERE u.id=$1 AND u.active=true AND u."deletedAt" IS NULL"#,
    )
    .bind(&input.user_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    if is_platform_admin(&user_role) || is_support_admin(&user_role) {
        return Err(ApiError::BadRequest(
            "Platform administrator accounts cannot be assigned restaurant tenant roles"
                .to_string(),
        ));
    }
    sqlx::query(
        r#"INSERT INTO "TenantUser" (id,"tenantId","userId",role,active,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,true,NOW(),NOW())
           ON CONFLICT ("tenantId","userId") DO UPDATE
             SET role=EXCLUDED.role,active=true,"updatedAt"=NOW()"#,
    )
    .bind(Uuid::new_v4().to_string())
    .bind(&tenant_id)
    .bind(&input.user_id)
    .bind(&role)
    .execute(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?;
    if role == "OWNER" {
        sqlx::query(r#"UPDATE "Tenant" SET "ownerUserId"=$1,"updatedAt"=NOW() WHERE id=$2"#)
            .bind(&input.user_id)
            .bind(&tenant_id)
            .execute(&mut *tx)
            .await
            .map_err(|_| ApiError::Internal)?;
    }
    if matches!(role.as_str(), "OWNER" | "ADMIN") {
        sqlx::query(r#"UPDATE "User" SET "roleId"=(SELECT id FROM "Role" WHERE lower(name)='tenant admin'),"updatedAt"=NOW() WHERE id=$1"#)
            .bind(&input.user_id).execute(&mut *tx).await.map_err(|_|ApiError::Internal)?;
    }
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "TENANT_MEMBER_ASSIGNED",
        "TenantUser",
        &input.user_id,
        &json!({"tenantId":tenant_id,"role":role}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({"tenantId":tenant_id,"userId":input.user_id,"role":role})),
    ))
}

async fn update_tenant_status(
    State(state): State<Arc<AppState>>,
    Path(tenant_id): Path<String>,
    Extension(claims): Extension<Claims>,
    Json(input): Json<TenantStatusInput>,
) -> Result<Json<Value>, ApiError> {
    let status = input.status.trim().to_ascii_uppercase();
    if !matches!(status.as_str(), "ACTIVE" | "SUSPENDED" | "CANCELLED") {
        return Err(ApiError::BadRequest(
            "Status must be ACTIVE, SUSPENDED or CANCELLED".to_string(),
        ));
    }
    let mut tx = state.pool.begin().await.map_err(|_| ApiError::Internal)?;
    let row = sqlx::query(
        r#"UPDATE "Tenant" SET status=$1,"updatedAt"=NOW()
           WHERE id=$2
           RETURNING json_build_object('id',id,'slug',slug,'name',name,'status',status) AS value"#,
    )
    .bind(&status)
    .bind(&tenant_id)
    .fetch_optional(&mut *tx)
    .await
    .map_err(|_| ApiError::Internal)?
    .ok_or(ApiError::NotFound)?;
    audit_in_transaction(
        &mut tx,
        &claims.sub,
        "TENANT_STATUS_CHANGED",
        "Tenant",
        &tenant_id,
        &json!({"status":status}),
    )
    .await?;
    tx.commit().await.map_err(|_| ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

async fn list_platform_overview(
    State(state): State<Arc<AppState>>,
) -> Result<Json<Value>, ApiError> {
    let row=sqlx::query(
        r#"SELECT json_build_object(
            'tenants',(SELECT COUNT(*) FROM "Tenant"),
            'activeTenants',(SELECT COUNT(*) FROM "Tenant" WHERE status IN ('ACTIVE','TRIAL')),
            'suspendedTenants',(SELECT COUNT(*) FROM "Tenant" WHERE status='SUSPENDED'),
            'plans',(SELECT COUNT(*) FROM "Plan" WHERE active=true),
            'devices',(SELECT COUNT(*) FROM "RegisteredDevice" WHERE active=true),
            'platformAdmins',(SELECT COUNT(*) FROM "User" u JOIN "Role" r ON r.id=u."roleId"
                WHERE lower(r.name) IN ('super admin','platform owner','platform admin','platform super admin','platform support admin')
                  AND u.active=true AND u."deletedAt" IS NULL)
        ) AS value"#,
    ).fetch_one(&state.pool).await.map_err(|_|ApiError::Internal)?;
    Ok(Json(row.get("value")))
}

fn app(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/v1/platform/overview", get(list_platform_overview))
        .route(
            "/api/v1/platform/admins",
            get(platform_admins).post(set_platform_admin),
        )
        .route(
            "/api/v1/platform/feature-flags",
            get(list_platform_feature_flags).post(create_platform_feature_flag),
        )
        .route(
            "/api/v1/platform/feature-flags/:id",
            axum::routing::patch(update_platform_feature_flag),
        )
        .route(
            "/api/v1/platform/feature-flags/:key/evaluate",
            get(evaluate_platform_feature_flag),
        )
        .route(
            "/api/v1/tenant/me",
            get(tenant_me).patch(update_tenant_profile),
        )
        .route("/api/v1/tenant/me/tenants", get(list_my_tenants))
        .route("/api/v1/tenant/me/overview", get(tenant_overview))
        .route(
            "/api/v1/tenant/me/branches",
            get(tenant_me_branches).post(create_tenant_branch),
        )
        .route(
            "/api/v1/tenant/me/admins",
            get(tenant_admins).post(add_tenant_admin),
        )
        .route(
            "/api/v1/tenant/me/staff",
            get(tenant_me_staff).post(upsert_tenant_staff),
        )
        .route(
            "/api/v1/tenant/me/staff/:user_id",
            axum::routing::patch(patch_tenant_staff),
        )
        .route(
            "/api/v1/tenant/me/devices",
            get(tenant_me_devices).post(register_tenant_device),
        )
        .route(
            "/api/v1/tenant/me/devices/:device_id",
            axum::routing::delete(update_tenant_device),
        )
        .route("/api/v1/tenant/me/features", get(list_tenant_features))
        .route(
            "/api/v1/tenants/:id/admins",
            get(tenant_admin_members).post(assign_tenant_admin_member),
        )
        .route(
            "/api/v1/tenants/:id/status",
            axum::routing::patch(update_tenant_status),
        )
        .route(
            "/api/v1/tenants/:id/feature-overrides",
            get(list_tenant_feature_overrides).put(replace_tenant_feature_overrides),
        )
        .route(
            "/api/v1/tenants/:id/features/effective",
            get(effective_tenant_features),
        )
        .route(
            "/health",
            get(|| async { Json(json!({"status":"ok","service":"platform"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route("/api/v1/audit", get(audit_logs))
        .route(
            "/api/v1/page-access",
            get(page_access_matrix).put(page_access_upsert),
        )
        .route(
            "/api/v1/page-access/reset",
            axum::routing::post(page_access_reset),
        )
        .route(
            "/api/v1/page-access/copy",
            axum::routing::post(page_access_copy),
        )
        .route(
            "/api/v1/page-access/:id",
            axum::routing::delete(page_access_delete),
        )
        .route("/api/v1/plans", get(list_plans).post(create_plan))
        .route(
            "/api/v1/plans/:id/features",
            axum::routing::put(update_plan_features),
        )
        .route("/api/v1/tenants", get(list_tenants).post(create_tenant))
        .route(
            "/api/v1/tenants/:id/subscription",
            axum::routing::put(set_subscription),
        )
        .route(
            "/api/v1/tenants/:id/devices",
            axum::routing::post(register_device),
        )
        .route("/api/v1/subscriptions/tenants", get(list_tenants))
        .route("/api/v1/enterprise/records", get(enterprise_records))
        .route(
            "/api/v1/enterprise/resources/:key",
            get(enterprise_resources).post(enterprise_create),
        )
        .route(
            "/api/v1/enterprise/resources/:key/:id",
            axum::routing::patch(enterprise_update).delete(enterprise_delete),
        )
        .route(
            "/api/v1/enterprise/resources/:key/:id/restore",
            axum::routing::post(enterprise_restore),
        )
        .route("/api/v1/enterprise/reports/:key", get(enterprise_report))
        .route("/api/v1/enterprise/system/:key", get(enterprise_system))
        .route(
            "/api/v1/automation/rules",
            get(automation_rules).post(create_rule),
        )
        .route(
            "/api/v1/automation/rules/:id",
            axum::routing::put(update_rule).delete(delete_rule),
        )
        .route(
            "/api/v1/automation/rules/:id/run",
            axum::routing::post(run_rule),
        )
        .route(
            "/api/v1/automation/approvals",
            get(list_approvals).post(create_approval),
        )
        .route(
            "/api/v1/automation/approvals/:id/decide",
            axum::routing::post(decide_approval),
        )
        .route(
            "/api/v1/automation/scheduled-tasks",
            get(automation_tasks).post(create_task),
        )
        .route(
            "/api/v1/automation/scheduled-tasks/:id",
            axum::routing::put(update_task).delete(delete_task),
        )
        .route(
            "/api/v1/automation/scheduled-tasks/:id/run",
            axum::routing::post(run_task),
        )
        .route("/api/v1/automation/runs", get(list_runs))
        .route(
            "/api/v1/automation/runs/:id/retry",
            axum::routing::post(retry_run),
        )
        .layer(middleware::from_fn_with_state(
            state.clone(),
            platform_authorization,
        ))
        .with_state(state)
}

#[tokio::main]
async fn main() {
    skyview_observability::init("platform-service");
    let url = std::env::var("DATABASE_URL").expect("DATABASE_URL required");
    let pool = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(30))
        .connect_lazy(&url)
        .expect("invalid DATABASE_URL");
    let jwt_secret = std::env::var("JWT_SECRET").expect("JWT_SECRET required");
    let state = Arc::new(AppState { pool, jwt_secret });
    let port: u16 = std::env::var("PORT")
        .ok()
        .and_then(|v| v.parse().ok())
        .unwrap_or(8012);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind");
    tracing::info!(port, "platform service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("platform service failed");
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod governance_tests {
    use super::*;

    #[test]
    fn provider_roles_are_distinct_from_tenant_roles() {
        assert!(is_platform_owner("Platform Owner"));
        assert!(is_platform_owner("Super Admin"));
        assert!(is_platform_admin("Platform Admin"));
        assert!(is_support_admin("Platform Support Admin"));
        assert!(!is_platform_admin("Restaurant Owner"));
        assert!(!is_platform_admin("Branch Manager"));
        assert!(is_support_admin("Platform Support Admin"));
        assert!(is_tenant_role("Tenant Admin"));
        assert!(!is_tenant_role("Platform Support Admin"));
    }

    #[test]
    fn only_platform_owners_can_change_existing_provider_roles() {
        assert!(is_platform_admin("Platform Owner"));
        assert!(is_platform_admin("Platform Admin"));
        assert!(is_support_admin("Platform Support Admin"));
        assert!(!is_platform_admin("Restaurant Owner"));
        assert!(!is_support_admin("Branch Manager"));
    }

    #[test]
    fn rollout_assignment_is_stable_and_bounded() {
        let first = rollout_bucket("orders.new-flow", "tenant-skyview");
        assert_eq!(first, rollout_bucket("orders.new-flow", "tenant-skyview"));
        assert!(first < 100);
        assert_ne!(
            rollout_bucket("orders.new-flow", "tenant-skyview"),
            rollout_bucket("reports.export", "tenant-skyview")
        );
    }

    #[test]
    fn feature_key_validation_rejects_empty_segments() {
        assert!(valid_feature_key("orders.create"));
        assert!(valid_feature_key("reports_export"));
        assert!(!valid_feature_key("orders..create"));
        assert!(!valid_feature_key("../secret"));
        assert!(!valid_feature_key(""));
    }
}

use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderValue, StatusCode},
    routing::get,
    Json, Router,
};
use serde::Deserialize;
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
struct TaxInput {
    name: String,
    cgst: f64,
    sgst: f64,
    #[serde(default)]
    igst: f64,
    #[serde(alias = "serviceCharge", default)]
    service_charge: f64,
    #[serde(default = "default_tax_active")]
    active: bool,
}

fn default_tax_active() -> bool {
    true
}

fn escape_pdf(value: &str) -> String {
    value
        .replace('\\', "\\\\")
        .replace('(', "\\(")
        .replace(')', "\\)")
}

fn build_pdf(lines: &[String]) -> Vec<u8> {
    let mut content = String::from("BT /F1 12 Tf 50 790 Td 16 TL\n");
    for line in lines {
        content.push('(');
        content.push_str(&escape_pdf(line));
        content.push_str(") Tj T*\n");
    }
    content.push_str("ET\n");
    let objects = [
        "<< /Type /Catalog /Pages 2 0 R >>".to_string(),
        "<< /Type /Pages /Kids [3 0 R] /Count 1 >>".to_string(),
        "<< /Type /Page /Parent 2 0 R /MediaBox [0 0 595 842] /Resources << /Font << /F1 4 0 R >> >> /Contents 5 0 R >>".to_string(),
        "<< /Type /Font /Subtype /Type1 /BaseFont /Helvetica >>".to_string(),
        format!("<< /Length {} >>\nstream\n{}endstream", content.len(), content),
    ];
    let mut pdf = String::from("%PDF-1.4\n");
    let mut offsets = Vec::new();
    for (index, object) in objects.iter().enumerate() {
        offsets.push(pdf.len());
        pdf.push_str(&format!("{} 0 obj\n{}\nendobj\n", index + 1, object));
    }
    let xref = pdf.len();
    pdf.push_str(&format!(
        "xref\n0 {}\n0000000000 65535 f \n",
        objects.len() + 1
    ));
    for offset in offsets {
        pdf.push_str(&format!("{:010} 00000 n \n", offset));
    }
    pdf.push_str(&format!(
        "trailer\n<< /Size {} /Root 1 0 R >>\nstartxref\n{}\n%%EOF\n",
        objects.len() + 1,
        xref
    ));
    pdf.into_bytes()
}

async fn invoice_json(pool: &PgPool, id: &str) -> Result<Value, ApiError> {
    let row = sqlx::query(
        r#"SELECT json_build_object(
               'id', id, 'orderId', "orderId", 'invoiceNumber', "invoiceNumber",
               'subtotal', subtotal::float8, 'cgst', cgst::float8, 'sgst', sgst::float8,
               'total', total::float8, 'createdAt', "createdAt",
               'order', (SELECT json_build_object('subtotal', o.subtotal::float8, 'tax', o.tax::float8, 'total', o.total::float8)
                         FROM "Order" o WHERE o.id = inv."orderId")
           ) AS value FROM "Invoice" inv WHERE id = $1"#,
    )
    .bind(id)
    .fetch_optional(pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "invoice lookup failed");
        ApiError::Internal
    })?
    .ok_or(ApiError::NotFound)?;
    Ok(row.get("value"))
}

async fn list_invoices(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT COALESCE(json_agg(row_to_json(t)), '[]'::json) AS value FROM (
               SELECT * FROM "Invoice" ORDER BY "createdAt" DESC LIMIT 100
           ) t"#,
    )
    .fetch_one(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let value: Value = rows.get("value");
    Ok(Json(value.as_array().cloned().unwrap_or_default()))
}

async fn by_order(
    State(state): State<Arc<AppState>>,
    Path(order_id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let id: Option<String> = sqlx::query_scalar(r#"SELECT id FROM "Invoice" WHERE "orderId" = $1"#)
        .bind(&order_id)
        .fetch_optional(&state.pool)
        .await
        .map_err(|_| ApiError::Internal)?;
    Ok(Json(
        invoice_json(&state.pool, &id.ok_or(ApiError::NotFound)?).await?,
    ))
}

async fn create_invoice(
    State(state): State<Arc<AppState>>,
    Path(order_id): Path<String>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    let order: Option<(String, f64, f64, f64)> = sqlx::query_as(
        r#"SELECT "orderNumber", subtotal::float8, tax::float8, total::float8 FROM "Order" WHERE id = $1 AND "deletedAt" IS NULL"#,
    )
    .bind(&order_id)
    .fetch_optional(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    let (number, subtotal, tax, total) = order.ok_or(ApiError::NotFound)?;
    let existing: Option<String> =
        sqlx::query_scalar(r#"SELECT id FROM "Invoice" WHERE "orderId" = $1"#)
            .bind(&order_id)
            .fetch_optional(&state.pool)
            .await
            .map_err(|_| ApiError::Internal)?;
    if let Some(id) = existing {
        return Ok((StatusCode::OK, Json(invoice_json(&state.pool, &id).await?)));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "Invoice" (id,"orderId","invoiceNumber",cgst,sgst,subtotal,total,"createdAt")
           VALUES ($1,$2,$3,$4,$5,$6,$7,NOW()) ON CONFLICT ("orderId") DO NOTHING"#,
    )
    .bind(&id)
    .bind(&order_id)
    .bind(format!("INV-{number}"))
    .bind(tax / 2.0)
    .bind(tax / 2.0)
    .bind(subtotal)
    .bind(total)
    .execute(&state.pool)
    .await
    .map_err(|error| {
        tracing::error!(error = %error, "invoice create failed");
        ApiError::Internal
    })?;
    Ok((
        StatusCode::CREATED,
        Json(invoice_json(&state.pool, &id).await?),
    ))
}

async fn receipt(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<impl axum::response::IntoResponse, ApiError> {
    let invoice = invoice_json(&state.pool, &id).await?;
    let total = invoice.get("total").and_then(Value::as_f64).unwrap_or(0.0);
    let text = format!(
        "INVOICE {}\n{}\nTOTAL {:.2}\n",
        invoice
            .get("invoiceNumber")
            .and_then(Value::as_str)
            .unwrap_or(""),
        "-".repeat(24),
        total
    );
    Ok((
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("text/plain; charset=utf-8"),
        )],
        text,
    ))
}

async fn pdf(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<impl axum::response::IntoResponse, ApiError> {
    let invoice = invoice_json(&state.pool, &id).await?;
    let lines = vec![
        format!(
            "Invoice {}",
            invoice
                .get("invoiceNumber")
                .and_then(Value::as_str)
                .unwrap_or("")
        ),
        format!(
            "Subtotal {:.2}",
            invoice
                .get("subtotal")
                .and_then(Value::as_f64)
                .unwrap_or(0.0)
        ),
        format!(
            "Total {:.2}",
            invoice.get("total").and_then(Value::as_f64).unwrap_or(0.0)
        ),
    ];
    Ok((
        StatusCode::OK,
        [(
            header::CONTENT_TYPE,
            HeaderValue::from_static("application/pdf"),
        )],
        Body::from(build_pdf(&lines)),
    ))
}

async fn list_taxes(State(state): State<Arc<AppState>>) -> Result<Json<Vec<Value>>, ApiError> {
    let rows = sqlx::query(
        r#"SELECT json_build_object('id', id, 'name', name, 'cgst', cgst::float8, 'sgst', sgst::float8,
               'igst', igst::float8, 'serviceCharge', "serviceCharge"::float8, 'active', active) AS value
           FROM "TaxConfig" ORDER BY name"#,
    )
    .fetch_all(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok(Json(rows.into_iter().map(|row| row.get("value")).collect()))
}

async fn create_tax(
    State(state): State<Arc<AppState>>,
    Json(req): Json<TaxInput>,
) -> Result<(StatusCode, Json<Value>), ApiError> {
    if req.name.trim().is_empty() {
        return Err(ApiError::BadRequest("Tax name required".to_string()));
    }
    let id = Uuid::new_v4().to_string();
    sqlx::query(
        r#"INSERT INTO "TaxConfig" (id,name,cgst,sgst,igst,"serviceCharge",active,"createdAt","updatedAt")
           VALUES ($1,$2,$3,$4,$5,$6,$7,NOW(),NOW())"#,
    )
    .bind(&id)
    .bind(req.name.trim())
    .bind(req.cgst)
    .bind(req.sgst)
    .bind(req.igst)
    .bind(req.service_charge)
    .bind(req.active)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    Ok((
        StatusCode::CREATED,
        Json(json!({ "id": id, "name": req.name })),
    ))
}

async fn update_tax(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
    Json(req): Json<TaxInput>,
) -> Result<Json<Value>, ApiError> {
    if req.name.trim().is_empty() {
        return Err(ApiError::BadRequest("Tax name required".to_string()));
    }
    let r = sqlx::query(
        r#"UPDATE "TaxConfig" SET name=$1,cgst=$2,sgst=$3,igst=$4,"serviceCharge"=$5,active=$6,"updatedAt"=NOW() WHERE id=$7"#,
    )
    .bind(req.name.trim())
    .bind(req.cgst)
    .bind(req.sgst)
    .bind(req.igst)
    .bind(req.service_charge)
    .bind(req.active)
    .bind(&id)
    .execute(&state.pool)
    .await
    .map_err(|_| ApiError::Internal)?;
    if r.rows_affected() == 0 {
        return Err(ApiError::NotFound);
    }
    Ok(Json(json!({ "id": id, "name": req.name })))
}

async fn whatsapp_share(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Result<Json<Value>, ApiError> {
    let invoice = invoice_json(&state.pool, &id).await?;
    let number = invoice
        .get("invoiceNumber")
        .and_then(Value::as_str)
        .unwrap_or(&id);
    let total = invoice.get("total").and_then(Value::as_f64).unwrap_or(0.0);
    let text = format!("Invoice {number} - total {total:.2}");
    let encoded = text
        .bytes()
        .map(|byte| match byte {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                (byte as char).to_string()
            }
            _ => format!("%{byte:02X}"),
        })
        .collect::<String>();
    Ok(Json(
        json!({ "url": format!("https://wa.me/?text={encoded}") }),
    ))
}

fn app(state: Arc<AppState>) -> Router {
    Router::new()
        .route(
            "/health",
            get(|| async { Json(json!({"status":"ok","service":"billing"})) }),
        )
        .route("/ready", get(|| async { Json(json!({"ready":true})) }))
        .route("/api/v1/invoices", get(list_invoices))
        .route("/api/v1/invoices/order/:orderId", get(by_order))
        .route(
            "/api/v1/invoices/orders/:orderId",
            axum::routing::post(create_invoice),
        )
        .route("/api/v1/invoices/:id/share/whatsapp", get(whatsapp_share))
        .route("/api/v1/invoices/:id/receipt", get(receipt))
        .route("/api/v1/invoices/:id/pdf", get(pdf))
        .route(
            "/api/v1/payments/tax-configs",
            get(list_taxes).post(create_tax),
        )
        .route(
            "/api/v1/payments/tax-configs/:id",
            axum::routing::put(update_tax),
        )
        .with_state(state)
}

#[tokio::main]
async fn main() {
    skyview_observability::init("billing-service");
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
        .unwrap_or(8006);
    let listener = tokio::net::TcpListener::bind(SocketAddr::from(([0, 0, 0, 0], port)))
        .await
        .expect("failed to bind billing service");
    tracing::info!(port, "billing service listening");
    axum::serve(listener, app(state))
        .with_graceful_shutdown(shutdown())
        .await
        .expect("billing service failed");
}

async fn shutdown() {
    let _ = tokio::signal::ctrl_c().await;
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn web_tax_form_fields_are_accepted() {
        let input: TaxInput = serde_json::from_value(json!({
            "name": "GST 18",
            "cgst": 9,
            "sgst": 9,
            "igst": 18,
            "serviceCharge": 5
        }))
        .unwrap();
        assert_eq!(input.service_charge, 5.0);
    }
}

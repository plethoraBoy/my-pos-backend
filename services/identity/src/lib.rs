#[path = "main.rs"]
mod service;

pub use service::embedded_router;

#[cfg(test)]
mod tests {
    use super::embedded_router;
    use axum::{body::Body, http::Request};
    use sqlx::postgres::PgPoolOptions;
    use tower::ServiceExt;

    #[tokio::test]
    async fn embedded_router_serves_health_without_connecting_to_postgres() {
        let pool = PgPoolOptions::new()
            .connect_lazy("postgres://test:test@127.0.0.1/skyview_test")
            .expect("valid lazy test pool");
        let response = embedded_router(pool, "access-test".into(), "refresh-test".into())
            .oneshot(
                Request::builder()
                    .uri("/health")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();

        assert_eq!(response.status(), axum::http::StatusCode::OK);
    }
}

//! 헬스체크 + 메트릭 핸들러

use axum::extract::State;
use axum::http::StatusCode;
use axum::Json;
use serde::Serialize;

use crate::state::AppState;
use crate::store::EventStore;

#[derive(Debug, Serialize)]
pub struct HealthResponse {
    pub status: &'static str,
    pub version: &'static str,
}

/// GET /v1/health
pub async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        status: "ok",
        version: env!("CARGO_PKG_VERSION"),
    })
}

#[derive(Debug, Serialize)]
pub struct MetricsResponse {
    pub active_paths: usize,
    pub total_events: u64,
}

/// GET /v1/metrics — JSON 메트릭
pub async fn metrics(State(state): State<AppState>) -> Json<MetricsResponse> {
    let paths = state.registry.list_paths().await;
    let stats = state.event_store.stats().await;

    Json(MetricsResponse {
        active_paths: paths.len(),
        total_events: stats.total,
    })
}

/// GET /v1/metrics/prometheus — Prometheus exposition format
///
/// Prometheus가 scrape할 수 있는 text/plain 형식으로 메트릭을 내보낸다.
pub async fn prometheus(
    State(state): State<AppState>,
) -> (StatusCode, [(axum::http::header::HeaderName, &'static str); 1], String) {
    let body = state.metrics.to_prometheus();
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "text/plain; version=0.0.4; charset=utf-8")],
        body,
    )
}

//! 헬스체크 + 메트릭 핸들러

use axum::extract::State;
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

/// GET /v1/metrics — 간이 메트릭 (Prometheus 형식은 추후 확장)
pub async fn metrics(State(state): State<AppState>) -> Json<MetricsResponse> {
    let paths = state.registry.list_paths().await;
    let stats = state.event_store.stats().await;

    Json(MetricsResponse {
        active_paths: paths.len(),
        total_events: stats.total,
    })
}

//! Axum 라우터 구성

use axum::routing::{get, post};
use axum::Router;
use tower_http::cors::CorsLayer;

use crate::handler;
use crate::state::AppState;

/// 전체 API 라우터 생성
pub fn api_router(state: AppState) -> Router {
    let v1 = Router::new()
        // 헬스체크 + 메트릭
        .route("/health", get(handler::health::health))
        .route("/metrics", get(handler::health::metrics))
        // 경로 관리
        .route("/paths", get(handler::paths::list))
        .route("/paths/:name", get(handler::paths::get_by_name))
        .route("/paths/:name/kick", post(handler::paths::kick))
        // 이벤트
        .route("/events", get(handler::events::list))
        .route("/events/stream", get(handler::events::stream))
        .route("/events/stats", get(handler::events::stats))
        // 설정
        .route("/config", get(handler::config::get_config).patch(handler::config::patch_config))
        .route(
            "/config/paths/:name",
            get(handler::config::get_path_config).patch(handler::config::patch_path_config),
        );

    Router::new()
        .nest("/v1", v1)
        .layer(CorsLayer::permissive())
        .with_state(state)
}

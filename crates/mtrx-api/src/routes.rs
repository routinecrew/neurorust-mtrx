//! Axum 라우터 구성
//!
//! 3-tier 인증:
//! - Open: /health, /metrics, /metrics/prometheus
//! - Read (require_read): GET 엔드포인트
//! - Write (require_write): POST, PATCH 엔드포인트

use std::time::Duration;

use axum::middleware as axum_mw;
use axum::routing::{get, patch, post};
use axum::Router;
use tower_http::cors::{Any, CorsLayer};

use crate::contracts::CorsConfig;
use crate::handler;
use crate::middleware;
use crate::state::AppState;

/// 전체 API 라우터 생성
pub fn api_router(state: AppState) -> Router {
    let cors_config = {
        let config_ref = state.config.try_read();
        config_ref.ok().and_then(|c| c.api.as_ref().and_then(|a| a.cors.clone()))
    };

    // Open 엔드포인트 (인증 불요)
    let open = Router::new()
        .route("/health", get(handler::health::health))
        .route("/metrics", get(handler::health::metrics))
        .route("/metrics/prometheus", get(handler::health::prometheus));

    // Read 엔드포인트 (Read 이상 권한)
    let read = Router::new()
        .route("/paths", get(handler::paths::list))
        .route("/paths/:name", get(handler::paths::get_by_name))
        .route("/events", get(handler::events::list))
        .route("/events/stream", get(handler::events::stream))
        .route("/events/stats", get(handler::events::stats))
        .route("/config", get(handler::config::get_config))
        .route("/config/paths/:name", get(handler::config::get_path_config))
        .route("/recordings", get(handler::recordings::list))
        .route("/live/pipelines", get(handler::live::list_pipelines))
        .route("/live/subtitles/:path/:lang", get(handler::live::get_subtitles))
        .route("/live/subtitles/:path/:lang/latest", get(handler::live::get_latest_subtitle))
        .route("/live/subtitles/languages", get(handler::live::list_subtitle_languages))
        .route("/live/transcriptions/stream", get(handler::live::transcription_stream))
        .route("/live/outputs/stream", get(handler::live::output_stream))
        .route("/global-live/sessions", get(handler::global_live::list_global_live_sessions))
        .route("/global-live/:path/status", get(handler::global_live::get_global_live_status))
        .route("/global-live/:path/subtitles/:lang", get(handler::global_live::get_subtitles))
        .route("/global-live/:path/subtitles/:lang/stream", get(handler::global_live::stream_subtitles))
        .route_layer(axum_mw::from_fn_with_state(state.clone(), middleware::require_read));

    // Write 엔드포인트 (Admin 권한)
    let write = Router::new()
        .route("/paths/:name/kick", post(handler::paths::kick))
        .route("/config", patch(handler::config::patch_config))
        .route("/config/paths/:name", patch(handler::config::patch_path_config))
        .route("/recordings/:path/start", post(handler::recordings::start))
        .route("/recordings/:path/stop", post(handler::recordings::stop))
        .route("/live/pipelines/:path/start", post(handler::live::start_pipeline))
        .route("/live/pipelines/:path/stop", post(handler::live::stop_pipeline))
        .route("/global-live/:path/start", post(handler::global_live::start_global_live))
        .route("/global-live/:path/start-from-casti", post(handler::global_live::start_global_live_from_casti))
        .route("/global-live/:path/go-live", post(handler::global_live::go_live))
        .route("/global-live/:path/stop", post(handler::global_live::stop_global_live))
        .route_layer(axum_mw::from_fn_with_state(state.clone(), middleware::require_write));

    // WebSocket 엔드포인트 (별도 인증 — WS 핸드셰이크 전 처리)
    // Note: exact routes MUST come before parameterized routes
    let ws_routes = Router::new()
        .route("/live/chat/rooms", get(handler::chat::list_rooms))
        .route("/live/chat/:path", get(handler::chat::chat_ws));

    let v1 = Router::new()
        .merge(open)
        .merge(read)
        .merge(write)
        .merge(ws_routes)
        .route_layer(axum_mw::from_fn_with_state(state.clone(), middleware::rate_limit));

    Router::new()
        .nest("/v1", v1)
        .layer(build_cors_layer(&cors_config))
        .with_state(state)
}

/// CORS 레이어 구성
fn build_cors_layer(config: &Option<CorsConfig>) -> CorsLayer {
    match config {
        None => CorsLayer::permissive(),
        Some(c) if c.allowed_origins.iter().any(|o| o == "*") => CorsLayer::permissive(),
        Some(c) => {
            let origins: Vec<_> = c
                .allowed_origins
                .iter()
                .filter_map(|o| o.parse().ok())
                .collect();

            CorsLayer::new()
                .allow_origin(origins)
                .allow_methods(Any)
                .allow_headers(Any)
                .max_age(Duration::from_secs(c.max_age_secs))
        }
    }
}

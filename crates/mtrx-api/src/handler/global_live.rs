//! Global Live 핸들러 — 다국어 번역 + 멀티 플랫폼 스트리밍 오케스트레이션

use std::convert::Infallible;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, Sse};
use axum::Json;

use mtrx_core::contracts::GlobalLiveConfig;
use mtrx_platform::CastiLiveRequest;

use crate::state::AppState;

fn err_no_orchestrator() -> (StatusCode, Json<serde_json::Value>) {
    (
        StatusCode::SERVICE_UNAVAILABLE,
        Json(serde_json::json!({
            "result": false,
            "message": "global live orchestrator not available"
        })),
    )
}

/// POST /v1/global-live/:path/start — Start a global live session.
pub async fn start_global_live(
    State(state): State<AppState>,
    Path(path): Path<String>,
    Json(config): Json<GlobalLiveConfig>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let orch = state.global_live_orchestrator.as_ref().ok_or_else(err_no_orchestrator)?;

    orch.start_session(&path, config).await.map_err(|e| {
        (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "result": false,
                "message": format!("{e}")
            })),
        )
    })?;

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({
            "result": true,
            "message": format!("global live session started for {path}")
        })),
    ))
}

/// POST /v1/global-live/:path/stop — Stop a global live session.
pub async fn stop_global_live(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let orch = state.global_live_orchestrator.as_ref().ok_or_else(err_no_orchestrator)?;

    orch.stop_session(&path).await.map_err(|e| {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "result": false,
                "message": format!("{e}")
            })),
        )
    })?;

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({
            "result": true,
            "message": format!("global live session stopped for {path}")
        })),
    ))
}

/// GET /v1/global-live/:path/status — Get global live session status.
pub async fn get_global_live_status(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let orch = state.global_live_orchestrator.as_ref().ok_or_else(err_no_orchestrator)?;

    let status = orch.get_session_status(&path).map_err(|e| {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "result": false,
                "message": format!("{e}")
            })),
        )
    })?;

    serde_json::to_value(&status)
        .map(Json)
        .map_err(|e| {
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({
                    "result": false,
                    "message": format!("serialization error: {e}")
                })),
            )
        })
}

/// GET /v1/global-live/sessions — List all active global live sessions.
pub async fn list_global_live_sessions(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let orch = state.global_live_orchestrator.as_ref().ok_or_else(err_no_orchestrator)?;

    let sessions = orch.list_sessions();

    Ok(Json(serde_json::json!({
        "sessions": sessions,
        "count": sessions.len(),
    })))
}

/// POST /v1/global-live/:path/start-from-casti — Start a global live session with casti integration.
///
/// Automatically resolves RTMP keys by fetching YouTube OAuth tokens from casti,
/// creating YouTube Live broadcasts, and wiring up the relay pipeline.
pub async fn start_global_live_from_casti(
    State(state): State<AppState>,
    Path(path): Path<String>,
    Json(request): Json<CastiLiveRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let orch = state.global_live_orchestrator.as_ref().ok_or_else(err_no_orchestrator)?;

    let result = orch.start_session_from_casti(&path, request).await.map_err(|e| {
        (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "result": false,
                "message": format!("{e}")
            })),
        )
    })?;

    let result_json = serde_json::to_value(&result).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(serde_json::json!({
                "result": false,
                "message": format!("serialization error: {e}")
            })),
        )
    })?;

    Ok((
        StatusCode::CREATED,
        Json(serde_json::json!({
            "result": true,
            "data": result_json
        })),
    ))
}

/// POST /v1/global-live/:path/go-live — Transition YouTube broadcasts to live.
///
/// Call this after the RTMP relay has established a connection and YouTube
/// streams are actively receiving data.
pub async fn go_live(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let orch = state.global_live_orchestrator.as_ref().ok_or_else(err_no_orchestrator)?;

    orch.go_live(&path).await.map_err(|e| {
        (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "result": false,
                "message": format!("{e}")
            })),
        )
    })?;

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({
            "result": true,
            "message": format!("YouTube broadcasts transitioned to live for {path}")
        })),
    ))
}

/// GET /v1/global-live/:path/subtitles/:lang — Get WebVTT subtitles for a language.
pub async fn get_subtitles(
    State(state): State<AppState>,
    Path((path, lang)): Path<(String, String)>,
) -> Result<(StatusCode, String), (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.live_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "live manager not available"
            })),
        )
    })?;

    let buffers = mgr.subtitle_buffers();
    let key = format!("{path}:{lang}");

    match mtrx_live::get_subtitles_webvtt(&buffers, &key) {
        Some(vtt) => Ok((StatusCode::OK, vtt)),
        None => {
            match mtrx_live::get_subtitles_webvtt(&buffers, &lang) {
                Some(vtt) => Ok((StatusCode::OK, vtt)),
                None => Err((
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({
                        "result": false,
                        "message": format!("no subtitles for {path}/{lang}")
                    })),
                )),
            }
        }
    }
}

/// GET /v1/global-live/:path/subtitles/:lang/stream — SSE for real-time subtitles.
pub async fn stream_subtitles(
    State(state): State<AppState>,
    Path((path, lang)): Path<(String, String)>,
) -> Sse<impl futures_core::Stream<Item = Result<Event, Infallible>>> {
    let mgr = state.live_manager.clone();

    let stream = async_stream::stream! {
        let Some(mgr) = mgr else {
            yield Ok(Event::default().event("error").data("live manager not available"));
            return;
        };

        let mut rx = mgr.subscribe_outputs();
        let target_lang = lang.clone();

        loop {
            match rx.recv().await {
                Ok((evt_path, output)) => {
                    if evt_path != path {
                        continue;
                    }
                    if let mtrx_live::LiveOutput::Translation(ref t) = output {
                        if t.target_language != target_lang {
                            continue;
                        }
                        let data = serde_json::json!({
                            "path": evt_path,
                            "language": t.target_language,
                            "text": t.translated_text,
                            "source_text": t.source_text,
                            "segment_index": t.segment_index,
                        });
                        match serde_json::to_string(&data) {
                            Ok(json) => yield Ok(Event::default().event("subtitle").data(json)),
                            Err(e) => {
                                tracing::warn!(error = %e, "failed to serialize subtitle for SSE");
                            }
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "subtitle SSE client lagged");
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    Sse::new(stream)
}

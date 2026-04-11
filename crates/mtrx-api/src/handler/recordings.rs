//! 녹화 관리 핸들러

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Serialize;

use crate::state::AppState;

/// 활성 녹화 목록 응답
#[derive(Debug, Serialize)]
pub struct RecordingListResponse {
    pub active: Vec<mtrx_record::manager::RecordingStatus>,
    pub history: Vec<mtrx_record::manager::RecordingRecord>,
}

/// GET /v1/recordings — 녹화 목록 (활성 + 이력)
pub async fn list(State(state): State<AppState>) -> Json<RecordingListResponse> {
    let (active, history) = match &state.recording_manager {
        Some(mgr) => {
            let active = mgr.list_active().await;
            let history = mgr.list_history(20).await;
            (active, history)
        }
        None => (vec![], vec![]),
    };

    Json(RecordingListResponse { active, history })
}

/// POST /v1/recordings/:path/start — 녹화 시작
pub async fn start(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.recording_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "recording manager not available"
            })),
        )
    })?;

    mgr.start_recording(&path).await.map_err(|e| {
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
            "message": format!("recording started for {path}")
        })),
    ))
}

/// POST /v1/recordings/:path/stop — 녹화 중지
pub async fn stop(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.recording_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "recording manager not available"
            })),
        )
    })?;

    mgr.stop_recording(&path).await.map_err(|e| {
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
            "message": format!("recording stopped for {path}")
        })),
    ))
}

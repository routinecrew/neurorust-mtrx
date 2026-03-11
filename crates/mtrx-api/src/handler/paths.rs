//! 경로(Path) 관리 핸들러

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Serialize;

use crate::contracts::{PathId, TrackInfo};
use crate::state::AppState;
use crate::store::EventStore;

/// 경로 목록 응답
#[derive(Debug, Serialize)]
pub struct PathListResponse {
    pub items: Vec<PathSummary>,
}

/// 경로 요약 정보
#[derive(Debug, Serialize)]
pub struct PathSummary {
    pub name: String,
}

/// 경로 상세 정보
#[derive(Debug, Serialize)]
pub struct PathDetail {
    pub name: String,
    pub tracks: Vec<TrackInfo>,
    pub reader_count: usize,
    pub event_count: u64,
}

/// 에러 응답
#[derive(Debug, Serialize)]
pub struct ErrorResponse {
    pub result: bool,
    pub message: String,
}

/// GET /v1/paths — 활성 경로 목록
pub async fn list(State(state): State<AppState>) -> Json<PathListResponse> {
    let path_ids = state.registry.list_paths().await;
    let items = path_ids
        .into_iter()
        .map(|PathId(name)| PathSummary { name })
        .collect();

    Json(PathListResponse { items })
}

/// GET /v1/paths/:name — 경로 상세
pub async fn get_by_name(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<PathDetail>, (StatusCode, Json<ErrorResponse>)> {
    // subscribe를 시도하여 경로 존재 여부 + 트랙 정보 확인
    let (_, tracks) = state.registry.subscribe(&name).await.map_err(|_| {
        (
            StatusCode::NOT_FOUND,
            Json(ErrorResponse {
                result: false,
                message: format!("path not found: {name}"),
            }),
        )
    })?;

    // 이벤트 저장소에서 해당 경로의 이벤트 통계 조회
    let stats = state.event_store.stats().await;
    let event_count = stats.by_path.get(&name).copied().unwrap_or(0);

    Ok(Json(PathDetail {
        name,
        tracks,
        reader_count: 0, // PathRegistry에 reader count가 없으므로 0
        event_count,
    }))
}

/// POST /v1/paths/:name/kick — publisher 강제 종료
pub async fn kick(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<ErrorResponse>)> {
    state.registry.unpublish(&name).await.map_err(|e| {
        (
            StatusCode::NOT_FOUND,
            Json(ErrorResponse {
                result: false,
                message: format!("failed to kick path: {e}"),
            }),
        )
    })?;

    tracing::info!(path = %name, "publisher kicked");

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({ "result": true, "message": "publisher kicked" })),
    ))
}

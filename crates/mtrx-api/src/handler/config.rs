//! 설정 관리 핸들러

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::Json;
use serde::Serialize;

use crate::contracts::{MtrxConfig, PathConfig};
use crate::state::AppState;

/// GET /v1/config — 현재 설정 반환
pub async fn get_config(State(state): State<AppState>) -> Json<MtrxConfig> {
    let config = state.config.read().await;
    Json(config.clone())
}

/// API PATCH로 변경 불가한 필드
const BLOCKED_FIELDS: &[&str] = &["auth", "api_auth"];

/// PATCH /v1/config — 설정 부분 업데이트
///
/// JSON merge patch: 전달된 필드만 덮어쓴다.
/// `auth`, `api_auth` 필드는 보안상 API로 변경할 수 없다.
pub async fn patch_config(
    State(state): State<AppState>,
    Json(patch): Json<serde_json::Value>,
) -> Result<Json<MtrxConfig>, (StatusCode, Json<ConfigErrorResponse>)> {
    // 차단 필드 확인
    if let Some(obj) = patch.as_object() {
        for field in BLOCKED_FIELDS {
            if obj.contains_key(*field) {
                return Err((
                    StatusCode::FORBIDDEN,
                    Json(ConfigErrorResponse {
                        result: false,
                        message: format!("field '{field}' cannot be modified via API"),
                    }),
                ));
            }
        }
    }

    let mut config = state.config.write().await;

    // 현재 설정을 JSON으로 변환 → merge → 역직렬화
    let mut current = serde_json::to_value(&*config).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ConfigErrorResponse {
                result: false,
                message: format!("failed to serialize config: {e}"),
            }),
        )
    })?;

    json_merge_patch(&mut current, &patch);

    let updated: MtrxConfig = serde_json::from_value(current).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ConfigErrorResponse {
                result: false,
                message: format!("invalid config: {e}"),
            }),
        )
    })?;

    *config = updated.clone();
    tracing::info!("config updated via PATCH");

    Ok(Json(updated))
}

/// GET /v1/config/paths/:name — 특정 경로 설정
pub async fn get_path_config(
    State(state): State<AppState>,
    Path(name): Path<String>,
) -> Result<Json<PathConfig>, (StatusCode, Json<ConfigErrorResponse>)> {
    let config = state.config.read().await;
    let path_config = config.paths.get(&name).cloned().ok_or_else(|| {
        (
            StatusCode::NOT_FOUND,
            Json(ConfigErrorResponse {
                result: false,
                message: format!("path config not found: {name}"),
            }),
        )
    })?;

    Ok(Json(path_config))
}

/// PATCH /v1/config/paths/:name — 특정 경로 설정 변경
pub async fn patch_path_config(
    State(state): State<AppState>,
    Path(name): Path<String>,
    Json(patch): Json<serde_json::Value>,
) -> Result<Json<PathConfig>, (StatusCode, Json<ConfigErrorResponse>)> {
    let mut config = state.config.write().await;

    let path_config = config.paths.entry(name.clone()).or_insert_with(|| PathConfig {
        source: None,
        fallback_source: None,
        record: None,
        agent: None,
        hooks: None,
        relay: None,
        live: None,
        global_live: None,
    });

    let mut current = serde_json::to_value(&*path_config).map_err(|e| {
        (
            StatusCode::INTERNAL_SERVER_ERROR,
            Json(ConfigErrorResponse {
                result: false,
                message: format!("failed to serialize path config: {e}"),
            }),
        )
    })?;

    json_merge_patch(&mut current, &patch);

    let updated: PathConfig = serde_json::from_value(current).map_err(|e| {
        (
            StatusCode::BAD_REQUEST,
            Json(ConfigErrorResponse {
                result: false,
                message: format!("invalid path config: {e}"),
            }),
        )
    })?;

    // ExternalCommand 차단: agent.rules에 ExternalCommand가 있으면 거부
    if let Some(agent) = &updated.agent {
        for rule in &agent.rules {
            if matches!(rule.action, crate::contracts::ActionType::ExternalCommand { .. }) {
                return Err((
                    StatusCode::FORBIDDEN,
                    Json(ConfigErrorResponse {
                        result: false,
                        message: "ExternalCommand actions cannot be set via API".to_string(),
                    }),
                ));
            }
        }
    }

    *path_config = updated.clone();
    tracing::info!(path = %name, "path config updated");

    Ok(Json(updated))
}

#[derive(Debug, Serialize)]
pub struct ConfigErrorResponse {
    pub result: bool,
    pub message: String,
}

/// RFC 7396 JSON Merge Patch
fn json_merge_patch(target: &mut serde_json::Value, patch: &serde_json::Value) {
    if let serde_json::Value::Object(patch_obj) = patch {
        if let serde_json::Value::Object(target_obj) = target {
            for (key, value) in patch_obj {
                if value.is_null() {
                    target_obj.remove(key);
                } else if value.is_object() {
                    let entry = target_obj
                        .entry(key.clone())
                        .or_insert(serde_json::Value::Object(serde_json::Map::new()));
                    json_merge_patch(entry, value);
                } else {
                    target_obj.insert(key.clone(), value.clone());
                }
            }
        } else {
            *target = patch.clone();
        }
    } else {
        *target = patch.clone();
    }
}

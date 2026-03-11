//! AI 이벤트 핸들러 — 목록 조회 + SSE 스트림

use std::convert::Infallible;

use axum::extract::{Query, State};
use axum::response::sse::{Event, Sse};
use axum::Json;
use serde::Deserialize;

use crate::state::AppState;
use crate::store::{EventStore, EventStats, StoredEvent};

/// 이벤트 목록 쿼리 파라미터
#[derive(Debug, Deserialize)]
pub struct EventListQuery {
    pub cursor: Option<u64>,
    pub limit: Option<usize>,
    pub path: Option<String>,
}

/// 이벤트 목록 응답
#[derive(Debug, serde::Serialize)]
pub struct EventListResponse {
    pub items: Vec<StoredEvent>,
    pub next_cursor: Option<u64>,
}

/// GET /v1/events — 최근 이벤트 목록 (cursor 기반 페이지네이션)
pub async fn list(
    State(state): State<AppState>,
    Query(query): Query<EventListQuery>,
) -> Json<EventListResponse> {
    let limit = query.limit.unwrap_or(20).min(100);

    let (items, next_cursor) = match &query.path {
        Some(path) => state.event_store.list_by_path(path, query.cursor, limit).await,
        None => state.event_store.list(query.cursor, limit).await,
    };

    Json(EventListResponse { items, next_cursor })
}

/// GET /v1/events/stream — SSE 실시간 이벤트 스트림
pub async fn stream(
    State(state): State<AppState>,
) -> Sse<impl futures_core::Stream<Item = Result<Event, Infallible>>> {
    let mut rx = state.event_tx.subscribe();

    let stream = async_stream::stream! {
        loop {
            match rx.recv().await {
                Ok(event) => {
                    match serde_json::to_string(&event) {
                        Ok(json) => yield Ok(Event::default().data(json)),
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to serialize event for SSE");
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "SSE client lagged behind");
                    // 계속 진행
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    break;
                }
            }
        }
    };

    Sse::new(stream)
}

/// GET /v1/events/stats — 이벤트 통계
pub async fn stats(State(state): State<AppState>) -> Json<EventStats> {
    let stats = state.event_store.stats().await;
    Json(stats)
}

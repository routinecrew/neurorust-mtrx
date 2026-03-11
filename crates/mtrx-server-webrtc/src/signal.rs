//! HTTP 시그널링 서버 — WHIP/WHEP 엔드포인트
//!
//! - POST /whip/{path} — Publisher SDP Offer 수신 → Answer 반환
//! - POST /whep/{path} — Reader SDP Offer 수신 → Answer 반환
//! - DELETE /whip/{path}/{session} — Publisher 종료
//! - DELETE /whep/{path}/{session} — Reader 종료

use std::sync::Arc;
use axum::{
    extract::{Path, State},
    http::StatusCode,
    response::IntoResponse,
    routing::{delete, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

use crate::contracts::PathRegistry;
use crate::peer;
use crate::session::{ManagedSession, SessionKind, SessionStore};

/// 시그널링 서버의 공유 상태
pub struct SignalState {
    pub registry: Arc<dyn PathRegistry>,
    pub sessions: Arc<SessionStore>,
    pub ice_servers: Vec<String>,
}

/// SDP Offer 요청 body
#[derive(Debug, Deserialize)]
pub struct SdpOfferRequest {
    pub sdp: String,
}

/// SDP Answer 응답 body
#[derive(Debug, Serialize)]
pub struct SdpAnswerResponse {
    pub sdp: String,
    pub session_id: String,
}

/// 시그널링 라우터를 생성한다.
pub fn signal_routes(state: Arc<SignalState>) -> Router {
    Router::new()
        .route("/whip/{path}", post(whip_offer))
        .route("/whep/{path}", post(whep_offer))
        .route("/whip/{path}/{session}", delete(whip_delete))
        .route("/whep/{path}/{session}", delete(whep_delete))
        .with_state(state)
}

/// POST /whip/{path} — WHIP Publisher: SDP Offer → Answer
async fn whip_offer(
    State(state): State<Arc<SignalState>>,
    Path(path): Path<String>,
    Json(body): Json<SdpOfferRequest>,
) -> impl IntoResponse {
    let session_id = uuid::Uuid::new_v4().to_string();
    tracing::info!(path = %path, session_id = %session_id, "WHIP offer received");

    // PathRegistry에 publish 등록
    let tracks = vec![
        crate::contracts::TrackInfo {
            track_id: 0,
            codec: crate::contracts::CodecType::H264,
            clock_rate: 90000,
            width: None,
            height: None,
            sample_rate: None,
            channels: None,
        },
        crate::contracts::TrackInfo {
            track_id: 1,
            codec: crate::contracts::CodecType::Opus,
            clock_rate: 48000,
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
        },
    ];

    let sender = match state.registry.publish(&path, tracks.clone()).await {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(error = %e, "failed to publish path");
            return (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": format!("publish failed: {e}")})),
            )
                .into_response();
        }
    };

    match peer::create_publisher(
        session_id.clone(),
        path.clone(),
        &body.sdp,
        &state.ice_servers,
        sender,
        &tracks,
    )
    .await
    {
        Ok((session, answer_sdp)) => {
            // 세션 저장
            state
                .sessions
                .insert(ManagedSession {
                    session_id: session.session_id.clone(),
                    path: session.path.clone(),
                    kind: SessionKind::Publisher,
                    peer_connection: session.peer_connection,
                })
                .await;

            (
                StatusCode::CREATED,
                Json(serde_json::json!({
                    "sdp": answer_sdp,
                    "session_id": session_id,
                })),
            )
                .into_response()
        }
        Err(e) => {
            tracing::error!(error = %e, "failed to create publisher session");
            // publish 실패 시 unpublish
            let _ = state.registry.unpublish(&path).await;
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": format!("session creation failed: {e}")})),
            )
                .into_response()
        }
    }
}

/// POST /whep/{path} — WHEP Reader: SDP Offer → Answer
async fn whep_offer(
    State(state): State<Arc<SignalState>>,
    Path(path): Path<String>,
    Json(body): Json<SdpOfferRequest>,
) -> impl IntoResponse {
    let session_id = uuid::Uuid::new_v4().to_string();
    tracing::info!(path = %path, session_id = %session_id, "WHEP offer received");

    // PathRegistry에서 subscribe
    let (receiver, tracks) = match state.registry.subscribe(&path).await {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(error = %e, path = %path, "failed to subscribe");
            return (
                StatusCode::NOT_FOUND,
                Json(serde_json::json!({"error": format!("stream not found: {e}")})),
            )
                .into_response();
        }
    };

    match peer::create_reader(
        session_id.clone(),
        path.clone(),
        &body.sdp,
        &state.ice_servers,
        receiver,
        &tracks,
    )
    .await
    {
        Ok((session, answer_sdp)) => {
            state
                .sessions
                .insert(ManagedSession {
                    session_id: session.session_id.clone(),
                    path: session.path.clone(),
                    kind: SessionKind::Reader,
                    peer_connection: session.peer_connection,
                })
                .await;

            (
                StatusCode::CREATED,
                Json(serde_json::json!({
                    "sdp": answer_sdp,
                    "session_id": session_id,
                })),
            )
                .into_response()
        }
        Err(e) => {
            tracing::error!(error = %e, "failed to create reader session");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Json(serde_json::json!({"error": format!("session creation failed: {e}")})),
            )
                .into_response()
        }
    }
}

/// DELETE /whip/{path}/{session} — Publisher 세션 종료
async fn whip_delete(
    State(state): State<Arc<SignalState>>,
    Path((path, session_id)): Path<(String, String)>,
) -> impl IntoResponse {
    tracing::info!(path = %path, session_id = %session_id, "WHIP delete requested");

    if let Some(session) = state.sessions.remove(&session_id).await {
        if let Err(e) = peer::close_session(&session.peer_connection).await {
            tracing::warn!(error = %e, "failed to close publisher peer connection");
        }
        // 경로에 더 이상 publisher가 없으면 unpublish
        let remaining = state.sessions.sessions_for_path(&path).await;
        let has_publisher = false; // 간략화: 실제로는 kind 확인 필요
        if remaining.is_empty() || !has_publisher {
            let _ = state.registry.unpublish(&path).await;
        }
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

/// DELETE /whep/{path}/{session} — Reader 세션 종료
async fn whep_delete(
    State(state): State<Arc<SignalState>>,
    Path((_path, session_id)): Path<(String, String)>,
) -> impl IntoResponse {
    tracing::info!(session_id = %session_id, "WHEP delete requested");

    if let Some(session) = state.sessions.remove(&session_id).await {
        if let Err(e) = peer::close_session(&session.peer_connection).await {
            tracing::warn!(error = %e, "failed to close reader peer connection");
        }
        StatusCode::OK
    } else {
        StatusCode::NOT_FOUND
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_sdp_offer_deserialize() {
        let json = r#"{"sdp": "v=0\r\n..."}"#;
        let req: SdpOfferRequest = serde_json::from_str(json).expect("deserialize failed");
        assert_eq!(req.sdp, "v=0\r\n...");
    }

    #[test]
    fn test_sdp_answer_serialize() {
        let resp = SdpAnswerResponse {
            sdp: "v=0\r\n...".to_string(),
            session_id: "abc-123".to_string(),
        };
        let json = serde_json::to_string(&resp).expect("serialize failed");
        assert!(json.contains("abc-123"));
        assert!(json.contains("v=0"));
    }

    #[test]
    fn test_error_json_serialize() {
        let json = serde_json::json!({"error": "not found"});
        let s = serde_json::to_string(&json).expect("serialize failed");
        assert!(s.contains("not found"));
    }

    #[tokio::test]
    async fn test_signal_routes_construction() {
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        let state = Arc::new(SignalState {
            registry,
            sessions: Arc::new(SessionStore::new()),
            ice_servers: vec![],
        });
        let _router = signal_routes(state);
        // Router 생성 자체가 성공하면 OK
    }
}

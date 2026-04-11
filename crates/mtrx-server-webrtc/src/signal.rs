//! HTTP 시그널링 서버 — WHIP/WHEP 엔드포인트 (RFC 8858 준수)
//!
//! - POST /whip/{path} — Publisher SDP Offer 수신 → Answer 반환
//! - POST /whep/{path} — Reader SDP Offer 수신 → Answer 반환
//! - DELETE /whip/{path}/{session} — Publisher 종료
//! - DELETE /whep/{path}/{session} — Reader 종료
//!
//! WHIP/WHEP 프로토콜에 따라:
//! - Request Content-Type: application/sdp (raw SDP body)
//! - Response Content-Type: application/sdp
//! - 201 Created + Location header (세션 리소스 URL)
//! - JSON fallback도 지원 (하위 호환)

use std::sync::Arc;
use axum::{
    body::Body,
    extract::{Path, State},
    http::{header, HeaderMap, StatusCode},
    response::{IntoResponse, Response},
    routing::{delete, post},
    Json, Router,
};
use serde::{Deserialize, Serialize};

use crate::codec;
use crate::contracts::PathRegistry;
use crate::peer;
use crate::session::{ManagedSession, SessionKind, SessionStore};

/// 시그널링 서버의 공유 상태
pub struct SignalState {
    pub registry: Arc<dyn PathRegistry>,
    pub sessions: Arc<SessionStore>,
    pub ice_servers: Vec<String>,
}

/// SDP Offer 요청 body (JSON fallback용)
#[derive(Debug, Deserialize)]
pub struct SdpOfferRequest {
    pub sdp: String,
}

/// SDP Answer 응답 body (JSON fallback용)
#[derive(Debug, Serialize)]
pub struct SdpAnswerResponse {
    pub sdp: String,
    pub session_id: String,
}

/// SDP Answer를 RFC 8858 형식으로 응답한다.
fn sdp_response(status: StatusCode, sdp: &str, session_id: &str, resource_url: &str) -> Response {
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/sdp")
        .header(header::LOCATION, resource_url)
        .header(header::ACCEPT, "application/sdp")
        // ETag for PATCH-based ICE trickle (RFC 8858 Section 4.5)
        .header(header::ETAG, format!("\"{}\"", session_id))
        .body(Body::from(sdp.to_string()))
        .expect("failed to build SDP response")
}

/// 에러 응답을 생성한다.
fn error_response(status: StatusCode, message: &str) -> Response {
    (status, Json(serde_json::json!({"error": message}))).into_response()
}

/// Request body에서 SDP를 추출한다.
/// application/sdp → raw body, application/json → JSON {"sdp": "..."}
async fn extract_sdp(headers: &HeaderMap, body: axum::body::Bytes) -> Result<String, Response> {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or("");

    if content_type.starts_with("application/sdp") {
        String::from_utf8(body.to_vec()).map_err(|_| {
            error_response(StatusCode::BAD_REQUEST, "invalid UTF-8 in SDP body")
        })
    } else if content_type.starts_with("application/json") || content_type.is_empty() {
        // JSON fallback for backwards compatibility
        let parsed: SdpOfferRequest = serde_json::from_slice(&body).map_err(|e| {
            error_response(
                StatusCode::BAD_REQUEST,
                &format!("invalid JSON body: {e}"),
            )
        })?;
        Ok(parsed.sdp)
    } else {
        Err(error_response(
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            &format!("unsupported Content-Type: {content_type}, expected application/sdp"),
        ))
    }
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
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let session_id = uuid::Uuid::new_v4().to_string();
    tracing::info!(path = %path, session_id = %session_id, "WHIP offer received");

    // SDP 추출 (application/sdp 또는 JSON fallback)
    let sdp = match extract_sdp(&headers, body).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };

    // SDP offer에서 코덱 감지 → negotiate
    let offered_tracks = codec::parse_tracks_from_sdp(&sdp);
    let tracks = codec::negotiate_tracks(
        &offered_tracks,
        &codec::default_video_codecs(),
        &codec::default_audio_codecs(),
    );

    if tracks.is_empty() {
        return error_response(
            StatusCode::NOT_ACCEPTABLE,
            "no supported codecs found in SDP offer",
        );
    }

    tracing::debug!(
        tracks = ?tracks.iter().map(|t| format!("{:?}", t.codec)).collect::<Vec<_>>(),
        "negotiated tracks"
    );

    // PathRegistry에 publish 등록
    let sender = match state.registry.publish(&path, tracks.clone()).await {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(error = %e, "failed to publish path");
            return error_response(
                StatusCode::CONFLICT,
                &format!("publish failed (path may already be in use): {e}"),
            );
        }
    };

    match peer::create_publisher(
        session_id.clone(),
        path.clone(),
        &sdp,
        &state.ice_servers,
        sender,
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
                    kind: SessionKind::Publisher,
                    peer_connection: session.peer_connection,
                })
                .await;

            let resource_url = format!("/whip/{}/{}", path, session_id);
            sdp_response(StatusCode::CREATED, &answer_sdp, &session_id, &resource_url)
        }
        Err(e) => {
            tracing::error!(error = %e, "failed to create publisher session");
            let _ = state.registry.unpublish(&path).await;
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("session creation failed: {e}"),
            )
        }
    }
}

/// POST /whep/{path} — WHEP Reader: SDP Offer → Answer
async fn whep_offer(
    State(state): State<Arc<SignalState>>,
    Path(path): Path<String>,
    headers: HeaderMap,
    body: axum::body::Bytes,
) -> Response {
    let session_id = uuid::Uuid::new_v4().to_string();
    tracing::info!(path = %path, session_id = %session_id, "WHEP offer received");

    // SDP 추출
    let sdp = match extract_sdp(&headers, body).await {
        Ok(s) => s,
        Err(resp) => return resp,
    };

    // PathRegistry에서 subscribe
    let (receiver, tracks) = match state.registry.subscribe(&path).await {
        Ok(r) => r,
        Err(e) => {
            tracing::error!(error = %e, path = %path, "failed to subscribe");
            return error_response(
                StatusCode::NOT_FOUND,
                &format!("stream not found: {e}"),
            );
        }
    };

    if tracks.is_empty() {
        return error_response(
            StatusCode::NOT_FOUND,
            "stream has no tracks",
        );
    }

    match peer::create_reader(
        session_id.clone(),
        path.clone(),
        &sdp,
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

            let resource_url = format!("/whep/{}/{}", path, session_id);
            sdp_response(StatusCode::CREATED, &answer_sdp, &session_id, &resource_url)
        }
        Err(e) => {
            tracing::error!(error = %e, "failed to create reader session");
            error_response(
                StatusCode::INTERNAL_SERVER_ERROR,
                &format!("session creation failed: {e}"),
            )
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
        if session.kind != SessionKind::Publisher {
            // 세션을 다시 넣고 거부
            state.sessions.insert(session).await;
            return StatusCode::BAD_REQUEST;
        }

        if let Err(e) = peer::close_session(&session.peer_connection).await {
            tracing::warn!(error = %e, "failed to close publisher peer connection");
        }

        // 경로에 더 이상 publisher가 없으면 unpublish
        if !state.sessions.has_publisher_for_path(&path).await {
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
        if session.kind != SessionKind::Reader {
            state.sessions.insert(session).await;
            return StatusCode::BAD_REQUEST;
        }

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
    }

    #[test]
    fn test_sdp_response_headers() {
        let resp = sdp_response(StatusCode::CREATED, "v=0\r\n", "sess-1", "/whip/cam/sess-1");
        assert_eq!(resp.status(), StatusCode::CREATED);
        assert_eq!(
            resp.headers().get(header::CONTENT_TYPE).map(|v| v.to_str().ok()),
            Some(Some("application/sdp"))
        );
        assert_eq!(
            resp.headers().get(header::LOCATION).map(|v| v.to_str().ok()),
            Some(Some("/whip/cam/sess-1"))
        );
        assert!(resp.headers().get(header::ETAG).is_some());
    }

    #[tokio::test]
    async fn test_extract_sdp_raw() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, "application/sdp".parse().expect("parse"));
        let body = axum::body::Bytes::from("v=0\r\no=- 0 0 IN IP4 0.0.0.0\r\n");
        let result = extract_sdp(&headers, body).await;
        assert!(result.is_ok());
        assert!(result.as_ref().expect("ok").starts_with("v=0"));
    }

    #[tokio::test]
    async fn test_extract_sdp_json() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, "application/json".parse().expect("parse"));
        let body = axum::body::Bytes::from(r#"{"sdp":"v=0\r\n"}"#);
        let result = extract_sdp(&headers, body).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_extract_sdp_unsupported() {
        let mut headers = HeaderMap::new();
        headers.insert(header::CONTENT_TYPE, "text/plain".parse().expect("parse"));
        let body = axum::body::Bytes::from("hello");
        let result = extract_sdp(&headers, body).await;
        assert!(result.is_err());
    }

    #[test]
    fn test_error_response_format() {
        let resp = error_response(StatusCode::NOT_FOUND, "stream not found");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
}

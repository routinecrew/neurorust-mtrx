//! mtrx-api — REST API 서버 + SSE 실시간 이벤트
//!
//! 운영자가 스트림 상태를 조회하고, AI 이벤트를 모니터링하고,
//! 설정을 변경할 수 있는 HTTP API를 제공한다.

pub mod contracts;
pub mod handler;
pub mod middleware;
pub mod mock;
pub mod routes;
pub mod state;
pub mod store;

use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};

use contracts::{AgentEvent, MtrxConfig, PathRegistry};
use mtrx_core::metrics::Metrics;
use state::AppState;
use store::{EventStore, InMemoryEventStore};

/// API 서버 빌더
pub struct ApiServer {
    registry: Arc<dyn PathRegistry>,
    event_tx: broadcast::Sender<AgentEvent>,
    config: MtrxConfig,
    event_store_capacity: usize,
    metrics: Arc<Metrics>,
}

impl ApiServer {
    /// 새 API 서버 빌더 생성
    pub fn new(
        registry: Arc<dyn PathRegistry>,
        event_tx: broadcast::Sender<AgentEvent>,
        config: MtrxConfig,
    ) -> Self {
        Self {
            registry,
            event_tx,
            config,
            event_store_capacity: 10_000,
            metrics: Metrics::new(),
        }
    }

    /// 외부에서 생성한 Metrics를 공유하는 API 서버 빌더
    pub fn with_metrics(
        registry: Arc<dyn PathRegistry>,
        event_tx: broadcast::Sender<AgentEvent>,
        config: MtrxConfig,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            registry,
            event_tx,
            config,
            event_store_capacity: 10_000,
            metrics,
        }
    }

    /// 이벤트 저장소 용량 설정 (기본 10,000)
    pub fn with_event_store_capacity(mut self, capacity: usize) -> Self {
        self.event_store_capacity = capacity;
        self
    }

    /// 공유 Metrics 인스턴스 반환
    pub fn metrics(&self) -> Arc<Metrics> {
        self.metrics.clone()
    }

    /// AppState 생성
    pub fn build_state(&self) -> AppState {
        let api_auth = self.config.api_auth.clone().map(Arc::new);
        let rate_limiter = self.config.api.as_ref()
            .and_then(|a| a.rate_limit.as_ref())
            .map(|rl| Arc::new(middleware::RateLimiter::new(rl.requests_per_second, rl.burst)));

        AppState {
            registry: self.registry.clone(),
            event_tx: self.event_tx.clone(),
            event_store: InMemoryEventStore::new(self.event_store_capacity),
            config: Arc::new(RwLock::new(self.config.clone())),
            metrics: self.metrics.clone(),
            recording_manager: None,
            live_manager: None,
            global_live_orchestrator: None,
            chat_rooms: Some(Arc::new(handler::chat::ChatRoomManager::new())),
            api_auth,
            rate_limiter,
        }
    }

    /// RecordingManager가 연동된 AppState 생성
    pub fn build_state_with_recording(
        &self,
        recording_manager: Arc<mtrx_record::RecordingManager>,
    ) -> AppState {
        let api_auth = self.config.api_auth.clone().map(Arc::new);
        let rate_limiter = self.config.api.as_ref()
            .and_then(|a| a.rate_limit.as_ref())
            .map(|rl| Arc::new(middleware::RateLimiter::new(rl.requests_per_second, rl.burst)));

        AppState {
            registry: self.registry.clone(),
            event_tx: self.event_tx.clone(),
            event_store: InMemoryEventStore::new(self.event_store_capacity),
            config: Arc::new(RwLock::new(self.config.clone())),
            metrics: self.metrics.clone(),
            recording_manager: Some(recording_manager),
            live_manager: None,
            global_live_orchestrator: None,
            chat_rooms: Some(Arc::new(handler::chat::ChatRoomManager::new())),
            api_auth,
            rate_limiter,
        }
    }

    /// RecordingManager + LiveManager가 연동된 AppState 생성
    pub fn build_state_full(
        &self,
        recording_manager: Arc<mtrx_record::RecordingManager>,
        live_manager: Arc<mtrx_live::LiveManager>,
    ) -> AppState {
        let api_auth = self.config.api_auth.clone().map(Arc::new);
        let rate_limiter = self.config.api.as_ref()
            .and_then(|a| a.rate_limit.as_ref())
            .map(|rl| Arc::new(middleware::RateLimiter::new(rl.requests_per_second, rl.burst)));

        AppState {
            registry: self.registry.clone(),
            event_tx: self.event_tx.clone(),
            event_store: InMemoryEventStore::new(self.event_store_capacity),
            config: Arc::new(RwLock::new(self.config.clone())),
            metrics: self.metrics.clone(),
            recording_manager: Some(recording_manager),
            live_manager: Some(live_manager),
            global_live_orchestrator: None,
            chat_rooms: Some(Arc::new(handler::chat::ChatRoomManager::new())),
            api_auth,
            rate_limiter,
        }
    }

    /// RecordingManager + LiveManager + GlobalLiveOrchestrator가 연동된 AppState 생성
    pub fn build_state_with_global_live(
        &self,
        recording_manager: Arc<mtrx_record::RecordingManager>,
        live_manager: Arc<mtrx_live::LiveManager>,
        orchestrator: Arc<mtrx_live::GlobalLiveOrchestrator>,
    ) -> AppState {
        let api_auth = self.config.api_auth.clone().map(Arc::new);
        let rate_limiter = self.config.api.as_ref()
            .and_then(|a| a.rate_limit.as_ref())
            .map(|rl| Arc::new(middleware::RateLimiter::new(rl.requests_per_second, rl.burst)));

        AppState {
            registry: self.registry.clone(),
            event_tx: self.event_tx.clone(),
            event_store: InMemoryEventStore::new(self.event_store_capacity),
            config: Arc::new(RwLock::new(self.config.clone())),
            metrics: self.metrics.clone(),
            recording_manager: Some(recording_manager),
            live_manager: Some(live_manager),
            global_live_orchestrator: Some(orchestrator),
            chat_rooms: Some(Arc::new(handler::chat::ChatRoomManager::new())),
            api_auth,
            rate_limiter,
        }
    }

    /// event_bus에서 이벤트를 수신하여 저장소에 기록하는 background task 시작
    pub fn spawn_event_collector(state: &AppState) {
        let mut rx = state.event_tx.subscribe();
        let store = state.event_store.clone();

        tokio::spawn(async move {
            loop {
                match rx.recv().await {
                    Ok(event) => {
                        store.push(event).await;
                    }
                    Err(broadcast::error::RecvError::Lagged(n)) => {
                        tracing::warn!(skipped = n, "event collector lagged");
                    }
                    Err(broadcast::error::RecvError::Closed) => {
                        tracing::info!("event bus closed, stopping collector");
                        break;
                    }
                }
            }
        });
    }

    /// Axum 라우터 빌드 (테스트용)
    pub fn build_router(&self) -> axum::Router {
        let state = self.build_state();
        Self::spawn_event_collector(&state);
        routes::api_router(state)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockPathRegistry;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use tower::ServiceExt;
    use http_body_util::BodyExt;

    fn test_app() -> axum::Router {
        let registry = Arc::new(MockPathRegistry::new());
        let (event_tx, _) = broadcast::channel::<AgentEvent>(256);
        let config = MtrxConfig::default();

        let server = ApiServer::new(registry, event_tx, config);
        let state = server.build_state();
        routes::api_router(state)
    }

    async fn test_app_with_streams() -> (axum::Router, AppState) {
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;
        registry.add_test_stream("cam-02").await;

        let (event_tx, _) = broadcast::channel::<AgentEvent>(256);
        let config = MtrxConfig::default();

        let server = ApiServer::new(registry, event_tx, config);
        let state = server.build_state();
        let router = routes::api_router(state.clone());
        (router, state)
    }

    #[tokio::test]
    async fn test_prometheus_metrics() {
        let app = test_app();
        let req = Request::get("/v1/metrics/prometheus")
            .body(Body::empty())
            .expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let text = String::from_utf8(body.to_vec()).expect("utf8");
        assert!(text.contains("mtrx_streams_active"));
        assert!(text.contains("mtrx_detections_total"));
        assert!(text.contains("# TYPE"));
    }

    #[tokio::test]
    async fn test_health() {
        let app = test_app();
        let req = Request::get("/v1/health").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["status"], "ok");
    }

    #[tokio::test]
    async fn test_paths_empty() {
        let app = test_app();
        let req = Request::get("/v1/paths").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert!(json["items"].as_array().expect("items array").is_empty());
    }

    #[tokio::test]
    async fn test_paths_with_streams() {
        let (app, _state) = test_app_with_streams().await;
        let req = Request::get("/v1/paths").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["items"].as_array().expect("items array").len(), 2);
    }

    #[tokio::test]
    async fn test_path_detail() {
        let (app, _state) = test_app_with_streams().await;
        let req = Request::get("/v1/paths/cam-01").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["name"], "cam-01");
        assert!(json["tracks"].as_array().expect("tracks").len() > 0);
    }

    #[tokio::test]
    async fn test_path_not_found() {
        let app = test_app();
        let req = Request::get("/v1/paths/nonexistent").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_events_empty() {
        let app = test_app();
        let req = Request::get("/v1/events").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert!(json["items"].as_array().expect("items").is_empty());
    }

    #[tokio::test]
    async fn test_events_with_data() {
        let (app, state) = test_app_with_streams().await;

        // 이벤트 직접 추가
        let event = contracts::AgentEvent {
            path: contracts::PathId("cam-01".to_string()),
            timestamp_ms: 1000,
            event_type: "person_detected".to_string(),
            detections: vec![contracts::Detection {
                label: "person".to_string(),
                confidence: 0.9,
                bbox: contracts::BoundingBox {
                    x: 0.1, y: 0.2, width: 0.3, height: 0.4,
                },
                zone: None,
            }],
            action: contracts::ActionType::Log,
        };
        state.event_store.push(event).await;

        let req = Request::get("/v1/events").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["items"].as_array().expect("items").len(), 1);
    }

    #[tokio::test]
    async fn test_events_stats() {
        let (app, state) = test_app_with_streams().await;

        let event = contracts::AgentEvent {
            path: contracts::PathId("cam-01".to_string()),
            timestamp_ms: 1000,
            event_type: "person_detected".to_string(),
            detections: vec![contracts::Detection {
                label: "person".to_string(),
                confidence: 0.9,
                bbox: contracts::BoundingBox {
                    x: 0.1, y: 0.2, width: 0.3, height: 0.4,
                },
                zone: None,
            }],
            action: contracts::ActionType::Log,
        };
        state.event_store.push(event).await;

        let req = Request::get("/v1/events/stats").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["total"], 1);
    }

    #[tokio::test]
    async fn test_config_get() {
        let app = test_app();
        let req = Request::get("/v1/config").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_config_patch() {
        let app = test_app();
        let body = serde_json::json!({
            "log": { "level": "debug" }
        });
        let req = Request::builder()
            .method("PATCH")
            .uri("/v1/config")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_string(&body).expect("json")))
            .expect("request");

        let res = app.oneshot(req).await.expect("response");
        assert_eq!(res.status(), StatusCode::OK);

        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["log"]["level"], "debug");
    }

    #[tokio::test]
    async fn test_config_path_get_not_found() {
        let app = test_app();
        let req = Request::get("/v1/config/paths/nonexistent")
            .body(Body::empty())
            .expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_config_path_patch_creates_new() {
        let app = test_app();
        let body = serde_json::json!({
            "source": "rtsp://example.com/cam1"
        });
        let req = Request::builder()
            .method("PATCH")
            .uri("/v1/config/paths/cam-01")
            .header("content-type", "application/json")
            .body(Body::from(serde_json::to_string(&body).expect("json")))
            .expect("request");

        let res = app.oneshot(req).await.expect("response");
        assert_eq!(res.status(), StatusCode::OK);

        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["source"], "rtsp://example.com/cam1");
    }

    #[tokio::test]
    async fn test_kick_path() {
        let (app, _state) = test_app_with_streams().await;
        let req = Request::post("/v1/paths/cam-01/kick")
            .body(Body::empty())
            .expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_metrics() {
        let (app, _state) = test_app_with_streams().await;
        let req = Request::get("/v1/metrics").body(Body::empty()).expect("request");
        let res = app.oneshot(req).await.expect("response");

        assert_eq!(res.status(), StatusCode::OK);
        let body = res.into_body().collect().await.expect("body").to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&body).expect("json");
        assert_eq!(json["active_paths"], 2);
    }
}

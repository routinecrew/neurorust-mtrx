//! 애플리케이션 상태 — 핸들러에서 공유하는 전역 상태.

use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};

use crate::contracts::{AgentEvent, ApiAuthConfig, MtrxConfig, PathRegistry};
use crate::middleware::RateLimiter;
use crate::store::InMemoryEventStore;
use mtrx_core::metrics::Metrics;

/// Axum 핸들러에서 `State(state)`로 주입받는 전역 상태
#[derive(Clone)]
pub struct AppState {
    /// 스트림 경로 레지스트리
    pub registry: Arc<dyn PathRegistry>,
    /// AI 이벤트 broadcast 채널
    pub event_tx: broadcast::Sender<AgentEvent>,
    /// 이벤트 저장소 (인메모리 링 버퍼)
    pub event_store: Arc<InMemoryEventStore>,
    /// 현재 설정 (핫 리로드 대상)
    pub config: Arc<RwLock<MtrxConfig>>,
    /// 시스템 메트릭 (Prometheus 호환)
    pub metrics: Arc<Metrics>,
    /// 녹화 관리자 (옵션 — 녹화 비활성 시 None)
    pub recording_manager: Option<Arc<mtrx_record::RecordingManager>>,
    /// 라이브 파이프라인 관리자 (옵션 — 라이브 비활성 시 None)
    pub live_manager: Option<Arc<mtrx_live::LiveManager>>,
    /// Global Live 오케스트레이터 (옵션 — global_live 비활성 시 None)
    pub global_live_orchestrator: Option<Arc<mtrx_live::GlobalLiveOrchestrator>>,
    /// 채팅방 관리자 (옵션)
    pub chat_rooms: Option<Arc<crate::handler::chat::ChatRoomManager>>,
    /// API 전용 인증 설정
    pub api_auth: Option<Arc<ApiAuthConfig>>,
    /// Rate limiter (None이면 제한 없음)
    pub rate_limiter: Option<Arc<RateLimiter>>,
}

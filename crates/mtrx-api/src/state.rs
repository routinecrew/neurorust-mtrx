//! 애플리케이션 상태 — 핸들러에서 공유하는 전역 상태.

use std::sync::Arc;
use tokio::sync::{broadcast, RwLock};

use crate::contracts::{AgentEvent, MtrxConfig, PathRegistry};
use crate::store::InMemoryEventStore;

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
}

//! mtrx-core: agentic-mtrx 프로젝트의 코어 엔진.
//!
//! 다른 모든 크레이트(RTSP, WebRTC, Agent, API)가 의존하는 기반 계층.
//! - `contracts` — 공유 타입 및 trait
//! - `config` — YAML 설정 로딩 및 핫 리로드
//! - `stream` — broadcast 기반 미디어 pub/sub
//! - `path` — 개별 스트림 경로 관리
//! - `path_manager` — PathRegistry trait 구현체
//! - `auth` — 인증 (Internal / HTTP / JWT)

pub mod contracts;
pub mod config;
pub mod stream;
pub mod path;
pub mod path_manager;
pub mod auth;
pub mod metrics;
pub mod source_puller;
pub mod hooks;

// 자주 사용되는 타입 re-export
pub use contracts::{
    // 미디어 타입
    MediaUnit, CodecType, TrackInfo,
    // 식별자
    StreamId, PathId,
    // 채널 타입
    StreamSender, StreamReceiver, new_stream_bus,
    // trait
    PathRegistry, ProtocolServer,
    // 설정
    MtrxConfig, PathConfig,
    // AI 타입
    Detection, BoundingBox, AgentEvent, ActionType,
    // API 인증/설정 타입
    ApiAuthConfig, ApiAuthUser, ApiRole, CorsConfig, RateLimitConfig,
};

pub use config::ConfigManager;
pub use stream::Stream;
pub use path::Path;
pub use path_manager::PathManager;
pub use auth::{AuthManager, AuthAction, verify_password};
pub use metrics::Metrics;

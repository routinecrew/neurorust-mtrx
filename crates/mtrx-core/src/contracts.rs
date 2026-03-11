// ============================================================
// agentic-mtrx 공유 계약 (Shared Contracts)
// ============================================================
// 모든 에이전트는 이 파일의 타입과 trait을 기준으로 개발한다.
// 이 파일을 수정하려면 반드시 모든 에이전트에게 알려야 한다.
// ============================================================

use bytes::Bytes;
use std::sync::Arc;
use tokio::sync::broadcast;
use serde::{Serialize, Deserialize};
use async_trait::async_trait;

// ============================================================
// 1. MediaUnit — 프로토콜 독립 미디어 데이터 단위
// ============================================================

/// 프로토콜 독립적 미디어 데이터 단위.
/// zero-copy `Bytes`를 사용하여 페이로드 복사를 방지한다.
#[derive(Clone, Debug)]
pub struct MediaUnit {
    /// Presentation Timestamp (90kHz 기준)
    pub pts: u64,
    /// 트랙 식별: 0=video, 1=audio, 2+=data
    pub track_id: u8,
    /// 코덱 종류
    pub codec: CodecType,
    /// 키프레임 여부 (비디오만 의미 있음)
    pub keyframe: bool,
    /// 실제 미디어 페이로드 (zero-copy 참조 카운팅)
    pub payload: Bytes,
}

/// 지원 코덱 종류
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum CodecType {
    H264,
    H265,
    VP8,
    VP9,
    AV1,
    AAC,
    Opus,
    MP3,
    G711Alaw,
    G711Ulaw,
}

// ============================================================
// 2. TrackInfo — 스트림 트랙 메타데이터
// ============================================================

/// 스트림 트랙의 메타데이터 (코덱, 해상도, 샘플레이트 등)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TrackInfo {
    pub track_id: u8,
    pub codec: CodecType,
    pub clock_rate: u32,
    /// 비디오 전용
    pub width: Option<u32>,
    pub height: Option<u32>,
    /// 오디오 전용
    pub sample_rate: Option<u32>,
    pub channels: Option<u8>,
}

// ============================================================
// 3. StreamId / PathId — 식별자
// ============================================================

/// 스트림 고유 식별자
#[derive(Clone, Debug, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct StreamId(pub String);

/// 경로 고유 식별자
#[derive(Clone, Debug, Hash, PartialEq, Eq, Serialize, Deserialize)]
pub struct PathId(pub String);

impl std::fmt::Display for StreamId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::fmt::Display for PathId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

// ============================================================
// 4. StreamBus — broadcast 채널 타입 별칭
// ============================================================

/// 미디어 데이터를 브로드캐스트하는 송신 채널
pub type StreamSender = broadcast::Sender<Arc<MediaUnit>>;
/// 미디어 데이터를 수신하는 채널
pub type StreamReceiver = broadcast::Receiver<Arc<MediaUnit>>;

/// 스트림 버스 생성 (기본 버퍼 크기: 256)
pub fn new_stream_bus() -> (StreamSender, StreamReceiver) {
    broadcast::channel(256)
}

// ============================================================
// 5. ProtocolServer trait — 모든 프로토콜 서버의 공통 인터페이스
// ============================================================

/// 프로토콜 서버의 공통 인터페이스.
/// RTSP, WebRTC, HLS 등 모든 프로토콜 서버가 구현한다.
#[async_trait]
pub trait ProtocolServer: Send + Sync + 'static {
    /// 서버 시작. PathRegistry를 통해 스트림에 접근한다.
    async fn start(&self, registry: Arc<dyn PathRegistry>) -> anyhow::Result<()>;

    /// 서버 정지. 모든 연결을 정리한다.
    async fn stop(&self) -> anyhow::Result<()>;

    /// 사람이 읽을 수 있는 서버 이름 (로그용)
    fn name(&self) -> &'static str;
}

// ============================================================
// 6. PathRegistry trait — PathManager의 외부 인터페이스
// ============================================================

/// PathManager의 외부 인터페이스.
/// 프로토콜 서버들은 이 trait만 사용하여 스트림에 접근한다.
#[async_trait]
pub trait PathRegistry: Send + Sync {
    /// Publisher가 스트림을 등록한다.
    /// 반환: 데이터를 보낼 StreamSender
    async fn publish(
        &self,
        path: &str,
        tracks: Vec<TrackInfo>,
    ) -> anyhow::Result<StreamSender>;

    /// Reader가 스트림을 구독한다.
    /// 반환: 데이터를 받을 StreamReceiver + 트랙 정보
    async fn subscribe(
        &self,
        path: &str,
    ) -> anyhow::Result<(StreamReceiver, Vec<TrackInfo>)>;

    /// Publisher가 연결을 끊었을 때 호출
    async fn unpublish(&self, path: &str) -> anyhow::Result<()>;

    /// 현재 활성 경로 목록
    async fn list_paths(&self) -> Vec<PathId>;
}

// ============================================================
// 7. Detection / Event — AI 에이전트 출력 타입
// ============================================================

/// 바운딩 박스 (정규화 좌표: 0.0 ~ 1.0)
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct BoundingBox {
    pub x: f32,
    pub y: f32,
    pub width: f32,
    pub height: f32,
}

impl BoundingBox {
    /// bbox 중심점 좌표 반환
    pub fn center(&self) -> (f32, f32) {
        (self.x + self.width / 2.0, self.y + self.height / 2.0)
    }
}

/// 비전 모델이 프레임에서 감지한 객체 정보
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Detection {
    pub label: String,
    pub confidence: f32,
    pub bbox: BoundingBox,
    pub zone: Option<String>,
}

/// AI 에이전트가 발생시킨 이벤트
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct AgentEvent {
    pub path: PathId,
    pub timestamp_ms: u64,
    pub event_type: String,
    pub detections: Vec<Detection>,
    pub action: ActionType,
}

/// 룰 엔진이 트리거할 수 있는 액션 종류
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ActionType {
    Webhook { url: String, method: String },
    Slack { channel: String, message: String },
    RecordStart,
    RecordStop,
    ExternalCommand { cmd: String },
    Log,
}

// ============================================================
// 8. Config 타입 — 설정 파일 구조
// ============================================================

/// 최상위 설정 구조체
#[derive(Clone, Debug, Default, Deserialize, Serialize)]
pub struct MtrxConfig {
    pub log: Option<LogConfig>,
    pub api: Option<ApiConfig>,
    pub rtsp: Option<RtspConfig>,
    pub rtmp: Option<RtmpConfig>,
    pub hls: Option<HlsConfig>,
    pub webrtc: Option<WebRtcConfig>,
    pub srt: Option<SrtConfig>,
    #[serde(default)]
    pub paths: std::collections::HashMap<String, PathConfig>,
}

/// 로그 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct LogConfig {
    pub level: String,
    pub format: Option<String>,
}

/// API 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ApiConfig {
    pub address: String,
    pub enabled: bool,
}

/// RTSP 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RtspConfig {
    pub address: String,
    pub encryption: Option<bool>,
}

/// RTMP 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RtmpConfig {
    pub address: String,
}

/// HLS 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HlsConfig {
    pub address: String,
    pub segment_duration: Option<String>,
}

/// WebRTC 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct WebRtcConfig {
    pub address: String,
    pub ice_servers: Option<Vec<String>>,
}

/// SRT 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct SrtConfig {
    pub address: String,
}

/// 개별 경로(Path) 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PathConfig {
    pub source: Option<String>,
    pub record: Option<RecordConfig>,
    pub agent: Option<AgentConfig>,
}

/// 녹화 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RecordConfig {
    pub enabled: bool,
    pub path: String,
    pub format: Option<String>,
}

/// AI 에이전트 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AgentConfig {
    pub enabled: bool,
    pub sample_rate: u32,
    pub model: String,
    pub confidence_threshold: f32,
    pub rules: Vec<RuleConfig>,
}

/// 룰 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RuleConfig {
    pub condition: String,
    pub action: ActionType,
    pub cooldown_sec: Option<u32>,
}

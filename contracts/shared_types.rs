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
    /// Decode Timestamp (B-frame 순서 보정용, None이면 pts와 동일)
    pub dts: Option<u64>,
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
    /// 코덱별 추가 데이터 (SPS/PPS for H.264, VPS/SPS/PPS for H.265 등)
    #[serde(skip)]
    pub extra_data: Option<Bytes>,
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
    pub auth: Option<AuthConfig>,
    /// API 전용 인증 (스트림 인증과 별도)
    pub api_auth: Option<ApiAuthConfig>,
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
    /// CORS 설정 (None이면 permissive)
    pub cors: Option<CorsConfig>,
    /// Rate limit 설정 (None이면 제한 없음)
    pub rate_limit: Option<RateLimitConfig>,
}

/// RTSP 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RtspConfig {
    pub address: String,
    pub encryption: Option<bool>,
    /// 허용 전송 프로토콜 ("tcp", "udp", "both"). 기본: "both"
    #[serde(default = "default_rtsp_protocols")]
    pub protocols: String,
    /// UDP RTP 포트 범위 (e.g., [8000, 8100])
    pub port_range: Option<(u16, u16)>,
    /// 최대 동시 연결 수
    pub max_connections: Option<u32>,
}

/// RTMP 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RtmpConfig {
    pub address: String,
    /// TLS 설정 (RTMPS)
    pub tls: Option<TlsConfig>,
}

/// HLS 서버 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HlsConfig {
    pub address: String,
    pub segment_duration: Option<String>,
    /// 세그먼트 포맷 ("mpegts" 또는 "fmp4"). 기본: "mpegts"
    #[serde(default = "default_hls_segment_format")]
    pub segment_format: String,
    /// LL-HLS 부분 세그먼트 duration (초). None이면 LL-HLS 비활성
    pub part_duration: Option<f64>,
    /// 플레이리스트 윈도우 내 세그먼트 수. 기본: 5
    pub segment_count: Option<u32>,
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
    /// SRT latency (ms). 기본: 120
    pub latency_ms: Option<u32>,
    /// AES 암호화용 passphrase. None이면 암호화 없음
    pub passphrase: Option<String>,
}

/// 개별 경로(Path) 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PathConfig {
    pub source: Option<String>,
    /// 소스 연결 실패 시 전환할 대체 소스 URL
    pub fallback_source: Option<String>,
    pub record: Option<RecordConfig>,
    pub agent: Option<AgentConfig>,
    /// 이벤트 후킹 설정
    pub hooks: Option<HookConfig>,
    /// RTMP relay 설정 (외부 서버로 스트림 전달)
    pub relay: Option<RelayConfig>,
    /// Live STT 설정 (음성 인식)
    pub live: Option<LiveSttConfig>,
    /// Global live translation + multi-platform streaming 설정
    pub global_live: Option<GlobalLiveConfig>,
}

// ============================================================
// Global Live — 다국어 번역 + 멀티 플랫폼 스트리밍
// ============================================================

/// Configuration for global live translation + multi-platform streaming.
///
/// Combines live translation (STT -> translate -> TTS) with relay
/// (push to YouTube/TikTok) into a single orchestrated workflow.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GlobalLiveConfig {
    /// Enable global live translation for this path.
    #[serde(default)]
    pub enabled: bool,
    /// Source language (ISO 639-1). e.g., "ko"
    pub source_language: String,
    /// STT API key (Whisper).
    pub stt_api_key: String,
    /// STT API URL override.
    pub stt_api_url: Option<String>,
    /// Translation API key.
    pub translate_api_key: String,
    /// Translation backend: "deepl" or "openai". Default: "deepl"
    #[serde(default = "default_translate_backend")]
    pub translate_backend: String,
    /// TTS API key (not required for edge_tts backend).
    #[serde(default)]
    pub tts_api_key: String,
    /// TTS backend: "openai" or "edge_tts". Default: "edge_tts"
    #[serde(default = "default_tts_backend")]
    pub tts_backend: String,
    /// TTS API URL override.
    /// For edge_tts: casti video-generator URL (e.g., "http://localhost:8001")
    pub tts_api_url: Option<String>,
    /// Audio segment duration in seconds. Default: 5
    #[serde(default = "default_segment_duration")]
    pub segment_duration_secs: u32,
    /// Target language configurations.
    pub targets: Vec<GlobalLiveTarget>,
}

/// Per-language target configuration for global live.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GlobalLiveTarget {
    /// Target language (ISO 639-1). e.g., "en", "ja", "zh"
    pub language: String,
    /// TTS voice override for this language (OpenAI voice name).
    pub tts_voice: Option<String>,
    /// Relay destinations for this language's stream.
    #[serde(default)]
    pub relays: Vec<GlobalLiveRelayTarget>,
}

/// A single relay destination (RTMP endpoint) for global live.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct GlobalLiveRelayTarget {
    /// Human-readable name. e.g., "YouTube EN", "TikTok JP"
    pub name: String,
    /// RTMP/RTMPS URL. e.g., "rtmps://a.rtmp.youtube.com/live2/stream-key"
    pub url: String,
    /// Whether this relay target is enabled.
    #[serde(default = "default_true")]
    pub enabled: bool,
}

/// Live STT (Speech-to-Text) 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct LiveSttConfig {
    pub enabled: bool,
    /// Whisper API URL
    #[serde(default = "default_stt_api_url")]
    pub api_url: String,
    /// API key
    pub api_key: String,
    /// Whisper model. Default: "whisper-1"
    #[serde(default = "default_stt_model")]
    pub model: String,
    /// Source language hint (ISO 639-1)
    pub language: Option<String>,
    /// Audio segment duration in seconds. Default: 5
    #[serde(default = "default_segment_duration")]
    pub segment_duration_secs: u32,
    /// Translation configuration (optional).
    pub translate: Option<LiveTranslateConfig>,
    /// TTS configuration (optional).
    pub tts: Option<LiveTtsConfig>,
}

/// Translation configuration for live pipeline.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct LiveTranslateConfig {
    /// Backend: "deepl" or "openai"
    #[serde(default = "default_translate_backend")]
    pub backend: String,
    /// API key for translation service.
    pub api_key: String,
    /// Target languages (ISO 639-1). e.g., ["en", "ja"]
    pub target_languages: Vec<String>,
    /// API endpoint override.
    pub api_url: Option<String>,
    /// OpenAI model (only for openai backend). Default: "gpt-4o-mini"
    #[serde(default = "default_translate_model")]
    pub model: String,
}

/// TTS configuration for live pipeline.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct LiveTtsConfig {
    /// API key for TTS service.
    pub api_key: String,
    /// API endpoint override.
    pub api_url: Option<String>,
    /// TTS model. Default: "tts-1"
    #[serde(default = "default_tts_model")]
    pub model: String,
    /// Voice selection. Default: "alloy"
    #[serde(default = "default_tts_voice")]
    pub voice: String,
    /// Speech speed (0.25 to 4.0). Default: 1.0
    #[serde(default = "default_tts_speed")]
    pub speed: f32,
    /// Audio output format. Default: "aac"
    #[serde(default = "default_tts_response_format")]
    pub response_format: String,
}

fn default_stt_api_url() -> String {
    "https://api.openai.com/v1/audio/transcriptions".to_string()
}

fn default_stt_model() -> String {
    "whisper-1".to_string()
}

fn default_segment_duration() -> u32 {
    5
}

fn default_translate_backend() -> String {
    "deepl".to_string()
}

fn default_tts_backend() -> String {
    "edge_tts".to_string()
}

fn default_translate_model() -> String {
    "gpt-4o-mini".to_string()
}

fn default_tts_model() -> String {
    "tts-1".to_string()
}

fn default_tts_voice() -> String {
    "alloy".to_string()
}

fn default_tts_speed() -> f32 {
    1.0
}

fn default_tts_response_format() -> String {
    "aac".to_string()
}

/// RTMP relay 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RelayConfig {
    pub enabled: bool,
    /// 릴레이 대상 URL 목록 (e.g., "rtmp://a.rtmp.youtube.com/live2/stream-key")
    pub targets: Vec<RelayTarget>,
    /// 재연결 간격 (ms). 기본: 5000
    #[serde(default = "default_relay_reconnect_ms")]
    pub reconnect_interval_ms: u64,
}

/// 개별 릴레이 대상
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RelayTarget {
    /// 대상 이름 (로그, API 표시용)
    pub name: String,
    /// RTMP URL (e.g., "rtmp://a.rtmp.youtube.com/live2/stream-key")
    pub url: String,
    /// 이 대상 활성화 여부
    #[serde(default = "default_true")]
    pub enabled: bool,
}

fn default_relay_reconnect_ms() -> u64 {
    5000
}

/// 녹화 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RecordConfig {
    pub enabled: bool,
    pub path: String,
    pub format: Option<String>,
    /// 보존 정책
    pub retention: Option<RetentionConfig>,
}

/// TLS 설정 (RTMPS, RTSPS 등)
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct TlsConfig {
    /// 인증서 파일 경로
    pub cert_file: String,
    /// 키 파일 경로
    pub key_file: String,
}

/// 이벤트 후킹 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct HookConfig {
    /// 연결 수립 시 실행할 명령
    pub on_connect: Option<String>,
    /// 스트림 준비 시 실행할 명령
    pub on_ready: Option<String>,
    /// 스트림 읽기 시 실행할 명령
    pub on_read: Option<String>,
    /// 연결 종료 시 실행할 명령
    pub on_disconnect: Option<String>,
}

/// 녹화 보존 정책 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RetentionConfig {
    /// 최대 보존 기간 (초)
    pub max_age_secs: Option<u64>,
    /// 최대 저장 크기 (바이트)
    pub max_size_bytes: Option<u64>,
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

// ============================================================
// 9. AuthConfig — 인증 설정
// ============================================================

/// 인증 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum AuthConfig {
    /// 설정 파일 내 사용자/비밀번호 인증
    Internal {
        users: Vec<AuthUserConfig>,
    },
    /// HTTP 외부 인증 서버로 위임
    Http {
        url: String,
        #[serde(default = "default_auth_timeout_ms")]
        timeout_ms: u64,
    },
    /// JWT 토큰 검증
    Jwt {
        secret: String,
        /// 허용 알고리즘 (기본: HS256)
        #[serde(default = "default_jwt_algorithm")]
        algorithm: String,
    },
}

/// 인증 사용자 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct AuthUserConfig {
    pub username: String,
    pub password: String,
    /// 접근 허용 경로 패턴 (glob: "cam-*", "factory-??"). None이면 모든 경로 허용.
    pub allowed_paths: Option<Vec<String>>,
    /// 읽기/쓰기 권한
    #[serde(default)]
    pub permissions: PermissionConfig,
}

/// 사용자 권한 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct PermissionConfig {
    #[serde(default = "default_true")]
    pub publish: bool,
    #[serde(default = "default_true")]
    pub subscribe: bool,
}

impl Default for PermissionConfig {
    fn default() -> Self {
        Self {
            publish: true,
            subscribe: true,
        }
    }
}

fn default_true() -> bool {
    true
}

fn default_auth_timeout_ms() -> u64 {
    3000
}

fn default_rtsp_protocols() -> String {
    "both".to_string()
}

fn default_hls_segment_format() -> String {
    "mpegts".to_string()
}

fn default_jwt_algorithm() -> String {
    "HS256".to_string()
}

// ============================================================
// 10. API 인증 설정
// ============================================================

/// API 전용 인증 설정 (스트림 인증 AuthConfig와 별도)
#[derive(Clone, Debug, Deserialize, Serialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub enum ApiAuthConfig {
    /// 설정 파일 내 사용자/비밀번호 인증
    Internal { users: Vec<ApiAuthUser> },
    /// JWT 토큰 검증
    Jwt {
        secret: String,
        #[serde(default = "default_jwt_algorithm")]
        algorithm: String,
    },
    /// 외부 HTTP 인증 서버로 위임
    Http {
        url: String,
        #[serde(default = "default_auth_timeout_ms")]
        timeout_ms: u64,
    },
}

/// API 인증 사용자
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct ApiAuthUser {
    pub username: String,
    /// bcrypt 해시 또는 평문 (평문 사용 시 경고 로그)
    pub password: String,
    /// API 역할
    #[serde(default)]
    pub role: ApiRole,
}

/// API 접근 역할
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ApiRole {
    /// 읽기 전용
    Read,
    /// 읽기 + 쓰기
    Admin,
}

impl Default for ApiRole {
    fn default() -> Self {
        Self::Read
    }
}

/// CORS 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct CorsConfig {
    /// 허용할 origin 목록 (["*"]이면 전체 허용)
    pub allowed_origins: Vec<String>,
    /// Access-Control-Max-Age (초)
    #[serde(default = "default_cors_max_age")]
    pub max_age_secs: u64,
}

fn default_cors_max_age() -> u64 {
    3600
}

/// Rate limit 설정
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RateLimitConfig {
    /// 초당 허용 요청 수
    #[serde(default = "default_rps")]
    pub requests_per_second: u32,
    /// 버스트 허용량
    #[serde(default = "default_burst")]
    pub burst: u32,
}

fn default_rps() -> u32 {
    10
}

fn default_burst() -> u32 {
    30
}

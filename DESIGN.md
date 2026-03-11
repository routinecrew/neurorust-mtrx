# Agentic MTRX — 시스템 설계서

> MediaMTX → Rust 리팩토링 + AI 통합 아키텍처

---

## 1. 현재 MediaMTX 구조 분석

MediaMTX(Go)의 핵심 구조를 먼저 정리한다. Rust로 옮길 때 1:1 대응이 아니라
Rust의 강점을 살려 재설계해야 하는 부분을 식별하기 위함이다.

### 1.1 Go 원본의 핵심 컴포넌트

```
main.go
  └─ Core (internal/core/core.go)
       ├─ conf.Conf          ← YAML 설정 로딩 + 핫 리로드
       ├─ confWatcher         ← 설정 파일 변경 감지
       ├─ authManager         ← 인증 (내부/HTTP/JWT)
       ├─ pathManager         ← 스트림 라우팅의 핵심
       │    └─ Path           ← 개별 스트림 경로 (publisher ↔ reader)
       ├─ Protocol Servers
       │    ├─ rtspServer     ← gortsplib 기반
       │    ├─ rtmpServer     ← gortmplib 기반
       │    ├─ hlsServer      ← gohlslib 기반
       │    ├─ webrtcServer   ← pion/webrtc 기반
       │    └─ srtServer      ← gosrt 기반
       ├─ recorder            ← fMP4/MPEG-TS 녹화
       ├─ playbackServer      ← 녹화 재생
       ├─ api (REST)          ← 관리 API
       ├─ metrics             ← Prometheus 메트릭
       └─ externalCmdPool     ← 외부 명령 훅 (RunOnReady 등)
```

### 1.2 데이터 흐름 (현재)

```
[Publisher] ──(RTSP/RTMP/WebRTC/SRT)──▶ [Protocol Server]
                                              │
                                              ▼
                                        [pathManager]
                                         ┌────┴────┐
                                         │  Path   │  ← 프로토콜 독립적 내부 표현
                                         └────┬────┘
                                              │
                              ┌───────────────┼───────────────┐
                              ▼               ▼               ▼
                        [Reader A]      [Reader B]      [Recorder]
                        (WebRTC)        (HLS)           (fMP4)
```

핵심: Path 내부에서 스트림이 프로토콜 독립적 포맷으로 변환된다.
이 지점이 AI가 개입할 수 있는 최적의 위치다.

---

## 2. Rust 리팩토링 아키텍처

### 2.1 전체 구조

```
agentic-mtrx (binary)
  └─ Engine
       ├─ config::Config              ← serde + YAML 설정
       ├─ config::Watcher             ← notify crate 기반 핫 리로드
       ├─ auth::AuthManager           ← 인증
       ├─ path::PathManager           ← 스트림 라우팅
       │    └─ path::Path
       │         └─ stream::Stream    ← 프로토콜 독립 미디어 버퍼
       │              └─ 🧠 agent::AgentTap  ← [신규] AI 개입 지점
       ├─ server::                    ← 프로토콜 서버들
       │    ├─ rtsp::RtspServer
       │    ├─ rtmp::RtmpServer
       │    ├─ hls::HlsServer
       │    ├─ webrtc::WebRtcServer
       │    └─ srt::SrtServer
       ├─ record::Recorder            ← 녹화 (이벤트 기반으로 확장)
       ├─ api::ApiServer              ← REST/gRPC 관리
       ├─ metrics::MetricsCollector   ← Prometheus
       └─ 🧠 agent::AgentRuntime     ← [신규] AI 에이전트 런타임
```

### 2.2 Rust 크레이트 의존성 매핑

| MediaMTX (Go)         | Agentic MTRX (Rust)              | 용도                    |
|------------------------|-----------------------------------|-------------------------|
| `net/http`             | `axum` / `hyper`                  | HTTP 서버, API          |
| `gortsplib`            | `retina` (or custom)              | RTSP 프로토콜           |
| `gortmplib`            | `rtmp-rs` (or custom)             | RTMP 프로토콜           |
| `gohlslib`             | custom (HLS segment writer)       | HLS 생성               |
| `pion/webrtc`          | `webrtc-rs`                       | WebRTC                  |
| `gosrt`                | `srt-rs`                          | SRT 프로토콜            |
| `gopkg.in/yaml`        | `serde_yaml`                      | 설정 파싱               |
| goroutine + channel    | `tokio` + `mpsc`/`broadcast`      | 비동기 런타임           |
| `sync.Mutex`           | `tokio::sync::RwLock`             | 동시성 제어             |
| `os/exec`              | `tokio::process::Command`         | 외부 명령 실행          |
| -                      | `ort` (ONNX Runtime)              | [신규] AI 모델 추론     |
| -                      | `image` + `ffmpeg-next`           | [신규] 프레임 디코딩    |

### 2.3 디렉토리 구조

```
agentic-mtrx/
├── Cargo.toml
├── crates/
│   ├── mtrx-core/           ← Engine, PathManager, Stream
│   │   └── src/
│   │       ├── engine.rs
│   │       ├── config.rs
│   │       ├── path.rs
│   │       ├── stream.rs
│   │       └── auth.rs
│   ├── mtrx-server-rtsp/    ← RTSP 프로토콜 서버
│   ├── mtrx-server-rtmp/    ← RTMP 프로토콜 서버
│   ├── mtrx-server-hls/     ← HLS 프로토콜 서버
│   ├── mtrx-server-webrtc/  ← WebRTC 프로토콜 서버
│   ├── mtrx-server-srt/     ← SRT 프로토콜 서버
│   ├── mtrx-record/         ← 녹화/재생
│   ├── mtrx-api/            ← REST API + gRPC
│   ├── mtrx-agent/          ← 🧠 AI 에이전트 런타임
│   │   └── src/
│   │       ├── runtime.rs       ← 에이전트 스케줄러
│   │       ├── tap.rs           ← 스트림 탭 (프레임 샘플링)
│   │       ├── detector.rs      ← 비전 모델 래퍼
│   │       ├── rule_engine.rs   ← 조건 → 액션 매핑
│   │       └── action.rs        ← 웹훅, 알림, 녹화 제어
│   └── mtrx-dashboard/      ← 모니터링 웹 UI
├── config/
│   └── mtrx.yml             ← 기본 설정 파일
└── models/                  ← ONNX 모델 파일 디렉토리
```

---

## 3. 핵심 컴포넌트 상세 설계

### 3.1 Stream — 프로토콜 독립 미디어 버퍼

MediaMTX에서 Path 내부의 스트림은 프로토콜 독립적이다.
Rust에서는 이것을 zero-copy 가능한 구조로 재설계한다.

```rust
/// 프로토콜 독립적 미디어 유닛
pub struct MediaUnit {
    pub timestamp: u64,           // PTS (presentation timestamp)
    pub track_id: u8,             // 0=video, 1=audio, 2+=data
    pub codec: CodecType,         // H264, H265, AAC, Opus 등
    pub keyframe: bool,
    pub payload: Bytes,           // bytes crate — zero-copy 참조 카운팅
}

pub enum CodecType {
    H264, H265, VP8, VP9, AV1,
    AAC, Opus, MP3, G711,
}

/// 스트림: publisher → 여러 reader + agent tap으로 브로드캐스트
pub struct Stream {
    id: StreamId,
    tracks: Vec<TrackInfo>,
    bus: broadcast::Sender<Arc<MediaUnit>>,  // tokio broadcast
    agent_tap: Option<AgentTap>,             // 🧠 AI 탭
}
```

**Go 대비 개선점:**
- `Bytes` 크레이트로 payload 복사 제거 (Go는 슬라이스 복사 발생)
- `Arc<MediaUnit>` + `broadcast` 채널로 reader마다 별도 복사 없이 공유
- `agent_tap`이 스트림 내부에 존재하여 별도 프록시 없이 프레임 접근

### 3.2 PathManager — 스트림 라우팅

```rust
pub struct PathManager {
    paths: RwLock<HashMap<String, Arc<Path>>>,
    config: Arc<Config>,
}

pub struct Path {
    name: String,
    config: PathConfig,
    stream: Option<Arc<Stream>>,         // publisher가 연결되면 생성
    publisher: Option<PublisherHandle>,
    readers: RwLock<Vec<ReaderHandle>>,
    recorder: Option<RecorderHandle>,
    agent_config: Option<AgentConfig>,   // 🧠 이 경로의 AI 설정
}
```

**Path 생명주기:**
1. Reader 접근 → PathManager가 Path 조회/생성
2. Publisher 연결 → Stream 생성 + broadcast 채널 오픈
3. `agent_config`가 있으면 → AgentTap 자동 활성화
4. Publisher 종료 → Stream 정리, always-available이면 대기 영상 재생

### 3.3 프로토콜 서버 — Trait 기반 추상화

```rust
/// 모든 프로토콜 서버가 구현하는 trait
#[async_trait]
pub trait ProtocolServer: Send + Sync {
    async fn start(&self, path_manager: Arc<PathManager>) -> Result<()>;
    async fn stop(&self) -> Result<()>;
    fn name(&self) -> &str;
}

/// Publisher가 데이터를 보내는 인터페이스
#[async_trait]
pub trait Publisher: Send + Sync {
    async fn write_unit(&self, unit: MediaUnit) -> Result<()>;
}

/// Reader가 데이터를 받는 인터페이스
#[async_trait]
pub trait Reader: Send + Sync {
    async fn read_unit(&mut self) -> Result<Arc<MediaUnit>>;
}
```

Go 원본에서는 각 프로토콜 서버가 Core에 직접 의존하지만,
Rust에서는 trait으로 분리하여 프로토콜별 크레이트가 독립 컴파일 가능하게 한다.

### 3.4 Config — 핫 리로드

```rust
#[derive(Deserialize, Clone)]
pub struct Config {
    pub log: LogConfig,
    pub api: ApiConfig,
    pub rtsp: Option<RtspConfig>,
    pub rtmp: Option<RtmpConfig>,
    pub hls: Option<HlsConfig>,
    pub webrtc: Option<WebRtcConfig>,
    pub srt: Option<SrtConfig>,
    pub paths: HashMap<String, PathConfig>,
}

#[derive(Deserialize, Clone)]
pub struct PathConfig {
    pub source: SourceType,
    pub auth: Option<AuthConfig>,
    pub record: Option<RecordConfig>,
    pub on_demand: bool,

    // 🧠 AI 에이전트 설정
    pub agent: Option<AgentConfig>,
}

#[derive(Deserialize, Clone)]
pub struct AgentConfig {
    pub enabled: bool,
    pub sample_rate: u32,              // 프레임 샘플링 주기 (ms)
    pub model: String,                 // ONNX 모델 경로 또는 이름
    pub confidence_threshold: f32,     // 감지 신뢰도 임계치
    pub rules: Vec<RuleConfig>,        // 조건 → 액션 규칙
}

#[derive(Deserialize, Clone)]
pub struct RuleConfig {
    pub condition: ConditionExpr,      // "person_detected && count > 3"
    pub action: ActionType,            // Webhook, Slack, RecordStart 등
    pub cooldown_sec: u32,             // 중복 발동 방지 쿨다운
}
```

**설정 파일 예시 (mtrx.yml):**

```yaml
rtsp:
  address: ":8554"
  encryption: false

webrtc:
  address: ":8889"

paths:
  factory-cam-01:
    source: "rtsp://192.168.1.100:554/stream"
    record:
      enabled: true
      path: "./recordings/%path/%Y-%m-%d_%H-%M-%S"
      format: fmp4
    agent:
      enabled: true
      sample_rate: 1000       # 1초마다 1프레임 분석
      model: "yolov8n.onnx"
      confidence_threshold: 0.6
      rules:
        - condition: "label == 'fire' && confidence > 0.8"
          action:
            type: webhook
            url: "https://alert.company.com/fire"
            method: POST
          cooldown_sec: 30
        - condition: "label == 'person' && zone == 'restricted'"
          action:
            type: record_start
          cooldown_sec: 0
        - condition: "no_detection_sec > 300"
          action:
            type: record_stop

  live-commerce:
    source: publisher
    agent:
      enabled: true
      sample_rate: 2000
      model: "scene-classifier.onnx"
      confidence_threshold: 0.5
      rules:
        - condition: "label == 'empty_frame'"
          action:
            type: slack
            channel: "#live-ops"
            message: "방송 화면이 비어있습니다"
          cooldown_sec: 60
```

---

## 4. 🧠 AI 에이전트 레이어 설계

이것이 MediaMTX에 없는, agentic-mtrx의 핵심 차별점이다.

### 4.1 AgentTap — 스트림에서 프레임 추출

```rust
/// Stream 내부에 삽입되는 AI 분석 탭
pub struct AgentTap {
    config: AgentConfig,
    detector: Arc<Detector>,
    rule_engine: RuleEngine,
    last_sample: Instant,
}

impl AgentTap {
    /// broadcast에서 받은 MediaUnit 중 비디오 키프레임/일반프레임을
    /// sample_rate 간격으로 필터링하여 detector에 전달
    pub async fn process(&mut self, unit: &Arc<MediaUnit>) -> Vec<Event> {
        // 비디오가 아니면 무시
        if unit.track_id != 0 { return vec![]; }

        // 샘플링 간격 체크
        if self.last_sample.elapsed() < self.config.sample_interval() {
            return vec![];
        }
        self.last_sample = Instant::now();

        // H264/H265 → raw frame 디코딩 (ffmpeg-next)
        let frame = decode_frame(&unit.payload, &unit.codec);

        // ONNX 모델 추론
        let detections = self.detector.infer(&frame).await;

        // 룰 엔진에 감지 결과 전달 → 이벤트 생성
        self.rule_engine.evaluate(&detections)
    }
}
```

**핵심 설계 결정:**
- AgentTap은 Stream의 broadcast 채널을 subscribe하는 또 하나의 reader
- 원본 스트림 데이터에 영향을 주지 않음 (읽기 전용)
- 샘플링으로 CPU 부하 제어 (매 프레임 분석하지 않음)
- 디코딩과 추론은 별도 tokio 태스크에서 실행 (스트림 지연 방지)

### 4.2 Detector — 비전 모델 래퍼

```rust
pub struct Detector {
    session: ort::Session,    // ONNX Runtime 세션
    input_size: (u32, u32),   // 모델 입력 크기 (예: 640x640)
}

pub struct Detection {
    pub label: String,        // "person", "fire", "vehicle" 등
    pub confidence: f32,      // 0.0 ~ 1.0
    pub bbox: BoundingBox,    // x, y, width, height (정규화)
    pub zone: Option<String>, // 사용자 정의 영역에 속하는지
}

impl Detector {
    pub async fn infer(&self, frame: &RgbFrame) -> Vec<Detection> {
        // 1. 프레임 리사이즈 → 모델 입력 텐서 변환
        // 2. ONNX Runtime 추론 (CPU or GPU)
        // 3. 후처리: NMS, confidence 필터링, 라벨 매핑
        // 4. 바운딩박스가 사용자 정의 zone과 교차하는지 계산
    }
}
```

**모델 지원 전략:**
- 기본 내장: YOLOv8n (경량, CPU에서 ~30ms/frame)
- 사용자 교체 가능: 설정에서 ONNX 파일 경로 지정
- GPU 가속: ONNX Runtime의 CUDA/TensorRT EP 선택 가능

### 4.3 RuleEngine — 조건 → 액션 매핑

```rust
pub struct RuleEngine {
    rules: Vec<Rule>,
    state: RuleState,       // 쿨다운 타이머, 연속 감지 카운트 등
}

pub struct Rule {
    condition: CompiledCondition,
    action: ActionType,
    cooldown: Duration,
    last_fired: Option<Instant>,
}

pub enum ActionType {
    Webhook { url: String, method: String, headers: HashMap<String, String> },
    Slack { channel: String, message: String },
    RecordStart,
    RecordStop,
    StreamMute,             // 스트림 일시 중단
    ExternalCommand(String),
    EmitEvent(String),      // 다른 룰이 참조할 수 있는 내부 이벤트
}

pub struct Event {
    pub path: String,       // 어떤 스트림에서 발생했는지
    pub timestamp: u64,
    pub event_type: String, // "fire_detected", "person_in_zone" 등
    pub detections: Vec<Detection>,
    pub action_taken: ActionType,
}
```

**조건 표현식 예시:**
```
label == 'fire' && confidence > 0.8
label == 'person' && zone == 'restricted' && count > 2
no_detection_sec > 300
fps_drop > 0.5
```

간단한 표현식 파서(pest 또는 nom 크레이트)로 구현.
복잡한 CEP(Complex Event Processing)는 v1.0 이후에 고려.

### 4.4 ActionDispatcher — 액션 실행

```rust
pub struct ActionDispatcher {
    http_client: reqwest::Client,
    event_bus: broadcast::Sender<Event>,
}

impl ActionDispatcher {
    pub async fn dispatch(&self, event: Event) {
        match &event.action_taken {
            ActionType::Webhook { url, method, .. } => {
                // 비동기 HTTP 요청
                self.http_client.request(method, url)
                    .json(&event)
                    .send().await;
            }
            ActionType::RecordStart => {
                // pathManager에게 녹화 시작 시그널
            }
            ActionType::RecordStop => {
                // pathManager에게 녹화 중지 시그널
            }
            ActionType::Slack { channel, message } => {
                // Slack Incoming Webhook 호출
            }
            _ => {}
        }

        // 모든 이벤트를 event_bus로 브로드캐스트 (대시보드, 로그용)
        let _ = self.event_bus.send(event);
    }
}
```

---

## 5. 데이터 흐름 — AI 통합 후

```
[Publisher] ──(RTSP)──▶ [RtspServer]
                              │
                              ▼
                        [PathManager]
                         ┌────┴────┐
                         │  Path   │
                         │         │
                         │ Stream ─┼──▶ broadcast::Sender<Arc<MediaUnit>>
                         └─────────┘         │
                              │              ├──▶ [Reader A] (WebRTC)
                              │              ├──▶ [Reader B] (HLS)
                              │              ├──▶ [Recorder] (fMP4)
                              │              │
                              │              └──▶ 🧠 [AgentTap]
                              │                       │
                              │              sample (1fps) + decode
                              │                       │
                              │                       ▼
                              │               [Detector] (ONNX)
                              │                       │
                              │                 detections[]
                              │                       │
                              │                       ▼
                              │               [RuleEngine]
                              │                       │
                              │                   events[]
                              │                       │
                              │                       ▼
                              │             [ActionDispatcher]
                              │               ┌───┬───┬───┐
                              │               │   │   │   │
                              │            Webhook Slack Record Event Bus
                              │                              │
                              │                              ▼
                              │                        [Dashboard]
                              │                        [API /events]
```

---

## 6. Go → Rust 리팩토링 전략

한 번에 전체를 다시 쓰는 것은 리스크가 크다.
단계별로 Go 컴포넌트를 Rust로 교체한다.

### Phase 1: mtrx-core (2개월)

**목표:** Path + Stream + Config가 동작하는 최소 코어

작업 항목:
- Config 파싱 (serde_yaml)
- PathManager + Path + Stream 구조체
- broadcast 채널 기반 pub/sub
- 단위 테스트: Stream에 MediaUnit 쓰고 여러 subscriber가 받는지

검증 방법:
- 하드코딩된 테스트 데이터로 Stream throughput 벤치마크
- Go 원본과 동일 조건에서 메모리 사용량 비교

### Phase 2: RTSP 서버 (2개월)

**목표:** RTSP publish/read가 동작하는 최초 프로토콜

작업 항목:
- retina 또는 자체 RTSP 구현
- RTSP → MediaUnit 변환 (H264/AAC 파싱)
- RTSP reader: MediaUnit → RTP 패킷 재조립

검증 방법:
- ffmpeg으로 RTSP publish → VLC로 RTSP read
- 동시 reader 수 늘려가며 CPU/메모리 측정

### Phase 3: AgentTap + Detector (2개월)

**목표:** RTSP 스트림에서 실시간 객체 감지 동작

작업 항목:
- ffmpeg-next로 H264 디코딩
- ort (ONNX Runtime) 통합
- YOLOv8n 모델로 Detection 생성
- AgentTap이 Stream에 subscribe하여 동작

검증 방법:
- CCTV 테스트 영상 RTSP 송출 → 사람/차량 감지 로그 확인
- 분석 지연 시간 측정 (목표: 프레임당 50ms 이하 on CPU)

### Phase 4: RuleEngine + ActionDispatcher (1개월)

**목표:** 감지 결과 → 웹훅 발송, 녹화 제어 동작

작업 항목:
- 조건 표현식 파서
- 웹훅 HTTP 발송
- 녹화 시작/중지 시그널
- Event 구조체 + event_bus

### Phase 5: 나머지 프로토콜 (3개월)

**목표:** RTMP, HLS, WebRTC, SRT 순차 추가

각 프로토콜은 독립 크레이트이므로 병렬 작업 가능.
우선순위: WebRTC > HLS > RTMP > SRT (사용 빈도 기준)

### Phase 6: Dashboard + API (1개월)

**목표:** 웹 UI에서 스트림 상태와 이벤트 모니터링

작업 항목:
- axum 기반 REST API (/paths, /events, /config)
- SSE(Server-Sent Events)로 실시간 이벤트 푸시
- React 대시보드 (별도 프론트엔드)

---

## 7. Go vs Rust — 예상 성능 차이 포인트

| 영역                   | Go (MediaMTX)                    | Rust (Agentic MTRX)                    |
|------------------------|----------------------------------|-----------------------------------------|
| 메모리 할당            | GC 기반, 일시 정지 발생 가능      | 소유권 기반, GC 없음                     |
| 스트림 버퍼 복사       | slice copy 빈번                  | Bytes + Arc로 zero-copy 공유            |
| 동시 연결 처리         | goroutine (스택 8KB~)            | tokio task (스택 없음, poll 기반)        |
| 프로토콜 파싱          | reflect 기반 직렬화              | zero-copy 파싱 (nom/winnow)             |
| AI 추론 통합           | cgo로 C 라이브러리 호출 필요      | ort 크레이트로 네이티브 바인딩           |

**주의:** 언어를 바꾸는 것만으로 "40% 절감" 같은 숫자를 주장하면 안 된다.
실제 벤치마크 수치가 나온 뒤에만 성능 차이를 언급할 것.

---

## 8. 특허 출원 대상 기술 포인트

설계 중 특허성이 있는 부분을 별도 표시한다.

1. **AgentTap 아키텍처**: 미디어 스트리밍 파이프라인 내부에 AI 분석 탭을
   zero-copy로 삽입하여, 스트림 지연 없이 실시간 분석하는 구조

2. **이벤트 기반 녹화 제어**: AI 감지 결과에 따라 녹화 시작/중지를
   자동으로 전환하여 스토리지를 절감하는 방법

3. **룰 엔진 + 미디어 스트림 결합**: 미디어 서버 내장 룰 엔진이
   감지 이벤트 조합 조건에 따라 외부 시스템을 자동 호출하는 프로세스

→ 가출원 시 위 3개를 각각 독립 청구항으로 구성 가능

---

## 9. 의사결정 기록

| 결정 사항                           | 선택              | 이유                                              |
|--------------------------------------|-------------------|---------------------------------------------------|
| 비동기 런타임                        | tokio             | Rust 생태계 사실상 표준                            |
| RTSP 라이브러리                      | retina (후보)     | 순수 Rust, 활발한 유지보수                         |
| AI 추론 엔진                         | ort (ONNX)        | 모델 포맷 범용성, CPU/GPU 모두 지원                |
| 프레임 디코딩                        | ffmpeg-next       | 코덱 커버리지 최대, 성능 검증됨                    |
| 설정 포맷                            | YAML              | MediaMTX 호환성 유지, 사용자 익숙함                |
| 프로토콜 서버 구조                   | 크레이트 분리      | 독립 컴파일, 선택적 기능 포함 가능                 |
| 조건 표현식 파서                     | pest (후보)       | PEG 기반, 에러 메시지 양호                         |
| HTTP 프레임워크                      | axum              | tokio 네이티브, tower 미들웨어 호환                |

---

## 부록: 용어 정리

- **Publisher**: 미디어 스트림을 서버에 보내는 쪽 (카메라, OBS 등)
- **Reader**: 미디어 스트림을 서버에서 받아가는 쪽 (브라우저, VLC 등)
- **Path**: 하나의 스트림 경로 (예: `factory-cam-01`)
- **MediaUnit**: 프로토콜 독립적 미디어 데이터 단위 (타임스탬프 + 코덱 + 페이로드)
- **AgentTap**: 스트림에 읽기 전용으로 연결되는 AI 분석 모듈
- **Detection**: 비전 모델이 프레임에서 찾아낸 객체 정보
- **Event**: 룰 엔진이 Detection을 평가한 결과 발생시킨 비즈니스 이벤트

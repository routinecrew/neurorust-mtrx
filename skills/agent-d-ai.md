# Agent D: mtrx-agent 개발 스킬

## 너의 역할
agentic-mtrx 프로젝트의 **AI 에이전트 런타임**을 만든다.
스트림에서 프레임을 추출하고, 비전 모델로 분석하고,
룰 엔진으로 판단해서 자동 액션을 실행하는 전체 파이프라인이다.
이것이 일반 미디어 서버와 차별화되는 핵심 기능이다.

## 반드시 지킬 것
- `contracts/shared_types.rs`의 Detection, AgentEvent, ActionType 타입을 그대로 사용
- `PathRegistry::subscribe()`로 스트림을 구독하여 프레임을 받을 것
- 원본 스트림에 절대 영향을 주지 말 것 (읽기 전용 subscriber)
- 추론 작업은 별도 tokio task에서 실행 (스트림 지연 방지)

## mtrx-core와의 인터페이스
```rust
// AgentTap은 Stream의 subscriber로 동작
let (receiver, tracks) = registry.subscribe(path).await?;

// receiver에서 MediaUnit 수신 → sample_rate 간격으로 필터링
// → 비디오 프레임 디코딩 → ONNX 추론 → Detection 생성
// → RuleEngine 평가 → AgentEvent 발생 → ActionDispatcher 실행
```

## 구현 대상

### 1. AgentTap (tap.rs)
```rust
pub struct AgentTap {
    config: AgentConfig,
    receiver: StreamReceiver,
    detector: Arc<Detector>,
    rule_engine: RuleEngine,
    dispatcher: ActionDispatcher,
    last_sample: Instant,
}

impl AgentTap {
    /// 메인 루프: 스트림에서 프레임 수신 → 분석 → 액션
    pub async fn run(&mut self) {
        while let Ok(unit) = self.receiver.recv().await {
            if unit.track_id != 0 { continue; }  // 비디오만
            if self.last_sample.elapsed() < sample_interval { continue; }
            self.last_sample = Instant::now();

            // 별도 task에서 추론 실행
            let detector = self.detector.clone();
            let payload = unit.payload.clone();
            let codec = unit.codec.clone();

            tokio::spawn(async move {
                let frame = decode_frame(&payload, &codec);
                let detections = detector.infer(&frame).await;
                // ... rule engine + dispatch
            });
        }
    }
}
```

### 2. Detector (detector.rs)
- ONNX Runtime (`ort` 크레이트) 기반
- 입력: RGB 이미지 → 리사이즈 → f32 텐서
- 출력: Vec<Detection> (NMS 후처리 포함)
- 기본 모델: YOLOv8n (models/yolov8n.onnx)
- GPU 지원: ONNX Runtime CUDA ExecutionProvider (선택적)

### 3. 프레임 디코더 (decoder.rs)
- H264 NAL unit → RGB 프레임 변환
- `ffmpeg-next` 크레이트 사용
- 디코더 인스턴스 풀링 (path당 1개)

### 4. RuleEngine (rule_engine.rs)
```rust
pub struct RuleEngine {
    rules: Vec<CompiledRule>,
    state: RuleState,  // 쿨다운, 연속감지 카운트 등
}

// 조건 표현식 파싱: "label == 'fire' && confidence > 0.8"
// pest 또는 nom 크레이트로 간단한 표현식 파서 구현
```

지원할 조건:
- `label == 'xxx'` — 감지 라벨 매칭
- `confidence > 0.x` — 신뢰도 임계치
- `zone == 'xxx'` — 사용자 정의 영역
- `count > N` — 동일 라벨 N개 이상 동시 감지
- `no_detection_sec > N` — N초간 아무것도 감지 안 됨
- `&&`, `||` 조합

### 5. ActionDispatcher (action.rs)
- Webhook: reqwest로 HTTP POST/GET
- Slack: Incoming Webhook URL 호출
- RecordStart/Stop: PathManager에게 시그널 (채널 or method)
- ExternalCommand: tokio::process::Command
- Log: tracing 로그 출력
- 모든 이벤트를 event_bus(broadcast)로 발행 → API/Dashboard에서 소비

### 6. Zone 정의 (zone.rs)
- 설정 파일에서 영역(polygon) 정의
- Detection의 bbox 중심점이 영역 내에 있는지 판정
- point-in-polygon 알고리즘 (ray casting)

## 의존성 (Cargo.toml)
```toml
[package]
name = "mtrx-agent"
version = "0.1.0"
edition = "2021"

[dependencies]
mtrx-core = { path = "../mtrx-core" }
tokio = { version = "1", features = ["full"] }
bytes = "1"
ort = "2"              # ONNX Runtime
image = "0.25"         # 이미지 처리
ffmpeg-next = "7"      # 비디오 프레임 디코딩
pest = "2"             # 표현식 파서 (또는 nom)
pest_derive = "2"
reqwest = { version = "0.12", features = ["json"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
anyhow = "1"
tracing = "0.1"
async-trait = "0.1"
```

## mtrx-core 없이 먼저 개발하는 방법
Agent A(core)가 아직 완성되지 않았을 때, mock을 만들어서 독립 개발 가능:
```rust
// test_utils.rs
pub fn mock_stream_receiver(video_file: &str) -> StreamReceiver {
    let (sender, receiver) = new_stream_bus();
    tokio::spawn(async move {
        // 테스트 영상을 읽어서 MediaUnit으로 변환, sender로 전송
    });
    receiver
}
```

## 테스트 시나리오
1. 테스트 영상 (사람 걸어가는 10초) → Detector → person 감지 확인
2. "label == 'person' && confidence > 0.5" 룰 → 웹훅 발송 확인
3. "no_detection_sec > 5" → 빈 영상 5초 후 이벤트 발생 확인
4. 쿨다운: 동일 룰 30초 내 재발동 안 됨 확인
5. 추론 지연: 프레임당 < 100ms (CPU, YOLOv8n)

## 완료 기준
- 테스트 영상에서 사람/차량 감지 성공
- 룰 매칭 → 웹훅 HTTP 요청 발송 확인
- `cargo test -p mtrx-agent` 전부 통과
- mtrx-core 없이 mock으로 독립 실행 가능

# Agent A: mtrx-core 개발 스킬

## 너의 역할
agentic-mtrx 프로젝트의 **코어 엔진**을 만든다.
PathManager, Stream, Config, Auth — 다른 모든 크레이트가 의존하는 기반 계층이다.
너는 가장 먼저 시작하고, 다른 에이전트들에게 인터페이스를 제공하는 역할이다.

## 반드시 지킬 것
- `contracts/shared_types.rs`의 타입과 trait을 정확히 구현할 것
- `PathRegistry` trait의 구현체인 `PathManager`를 만들 것
- 다른 에이전트가 `Arc<dyn PathRegistry>`로 접근하므로 trait 시그니처 변경 금지
- 변경이 필요하면 반드시 다른 에이전트에게 알리고 contracts를 먼저 업데이트

## 구현 대상

### 1. Config (config.rs)
- `serde_yaml`로 `MtrxConfig` 로딩
- `notify` crate로 파일 변경 감지 → 핫 리로드
- 리로드 시 변경된 필드만 감지하여 해당 컴포넌트만 재시작

### 2. Stream (stream.rs)
```rust
pub struct Stream {
    pub id: StreamId,
    pub tracks: Vec<TrackInfo>,
    sender: StreamSender,
}

impl Stream {
    pub fn new(id: StreamId, tracks: Vec<TrackInfo>) -> Self;
    pub fn publish(&self, unit: MediaUnit);           // sender.send()
    pub fn subscribe(&self) -> StreamReceiver;        // sender.subscribe()
    pub fn track_info(&self) -> &[TrackInfo];
}
```

### 3. Path (path.rs)
```rust
pub struct Path {
    pub id: PathId,
    pub config: PathConfig,
    stream: RwLock<Option<Arc<Stream>>>,
}

impl Path {
    pub async fn set_publisher(&self, tracks: Vec<TrackInfo>) -> StreamSender;
    pub async fn get_stream(&self) -> Option<Arc<Stream>>;
    pub async fn remove_publisher(&self);
}
```

### 4. PathManager (path_manager.rs)
- `PathRegistry` trait 구현
- `HashMap<String, Arc<Path>>` 관리
- 정규식 패턴 매칭 지원 (MediaMTX의 "all", "all_others" 패턴)
- on-demand: reader 접근 시 source 자동 시작

### 5. Auth (auth.rs)
- Internal (설정 파일 내 user/pass)
- HTTP 외부 인증 (webhook)
- JWT 토큰 검증
- 초기에는 Internal만 구현, 나머지는 stub

## 의존성 (Cargo.toml)
```toml
[package]
name = "mtrx-core"
version = "0.1.0"
edition = "2021"

[dependencies]
tokio = { version = "1", features = ["full"] }
bytes = "1"
serde = { version = "1", features = ["derive"] }
serde_yaml = "0.9"
notify = "7"
async-trait = "0.1"
anyhow = "1"
tracing = "0.1"
tracing-subscriber = "0.3"
regex = "1"
```

## 테스트 시나리오
1. Config 로딩: YAML 파싱 → MtrxConfig 구조체
2. Stream pub/sub: 1 publisher + 10 subscriber → 모든 subscriber가 동일 데이터 수신
3. PathManager: publish("cam-01") → subscribe("cam-01") → 데이터 흐름 확인
4. 핫 리로드: YAML 수정 → Config 변경 감지 이벤트 발생

## 완료 기준
- `cargo test -p mtrx-core` 전부 통과
- `cargo bench -p mtrx-core` — Stream throughput: 100K units/sec 이상
- 다른 에이전트가 `use mtrx_core::*;`로 PathRegistry를 사용할 수 있을 것

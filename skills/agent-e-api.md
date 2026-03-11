# Agent E: mtrx-api + mtrx-dashboard 개발 스킬

## 너의 역할
agentic-mtrx 프로젝트의 **REST API 서버**와 **모니터링 대시보드**를 만든다.
운영자가 스트림 상태를 보고, AI 이벤트를 모니터링하고, 설정을 변경할 수 있게 한다.

## 반드시 지킬 것
- `contracts/shared_types.rs`의 타입을 API 응답에 그대로 사용
- `PathRegistry`를 통해 스트림 정보 조회
- AgentEvent는 event_bus(broadcast)에서 수신
- API는 `axum`, 실시간 이벤트는 SSE(Server-Sent Events)

## 구현 대상

### 1. REST API (mtrx-api/src/lib.rs)

#### 경로 관리
```
GET    /v1/paths              → 활성 경로 목록
GET    /v1/paths/{name}       → 경로 상세 (tracks, readers 수, agent 상태)
POST   /v1/paths/{name}/kick  → 특정 경로의 publisher 강제 종료
```

#### 설정 관리
```
GET    /v1/config             → 현재 설정 반환
PATCH  /v1/config             → 설정 부분 업데이트 → 핫 리로드 트리거
GET    /v1/config/paths/{name}  → 특정 경로 설정
PATCH  /v1/config/paths/{name}  → 특정 경로 설정 변경
```

#### AI 이벤트
```
GET    /v1/events             → 최근 이벤트 목록 (페이지네이션)
GET    /v1/events/stream      → SSE 실시간 이벤트 스트림
GET    /v1/events/stats       → 이벤트 통계 (경로별, 라벨별 카운트)
```

#### 시스템
```
GET    /v1/health             → 헬스체크
GET    /v1/metrics            → Prometheus 형식 메트릭
```

### 2. SSE 실시간 이벤트 (sse.rs)
```rust
async fn event_stream(
    State(state): State<AppState>,
) -> Sse<impl Stream<Item = Result<Event, Infallible>>> {
    let mut rx = state.event_bus.subscribe();
    let stream = async_stream::stream! {
        while let Ok(event) = rx.recv().await {
            let json = serde_json::to_string(&event).unwrap();
            yield Ok(Event::default().data(json));
        }
    };
    Sse::new(stream)
}
```

### 3. 이벤트 저장소 (store.rs)
- 인메모리 링 버퍼 (최근 10,000건)
- 경로별, 라벨별 인덱스
- 페이지네이션: cursor 기반
- 나중에 SQLite/PostgreSQL로 교체 가능하도록 trait 추상화

### 4. 대시보드 (mtrx-dashboard/)
- React + Tailwind 단일 페이지 앱
- 또는 초기에는 axum에서 정적 HTML 서빙 (의존성 최소화)

#### 화면 구성
- **Overview**: 활성 스트림 수, 총 reader 수, AI 이벤트 수 (실시간)
- **Paths**: 경로별 상태 카드 (publisher 연결 여부, reader 수, agent 상태)
- **Events**: 실시간 이벤트 피드 (SSE 연결) + 필터링 (경로, 라벨)
- **Config**: YAML 에디터 (수정 → PATCH /v1/config)

## 의존성 (Cargo.toml)
```toml
[package]
name = "mtrx-api"
version = "0.1.0"
edition = "2021"

[dependencies]
mtrx-core = { path = "../mtrx-core" }
tokio = { version = "1", features = ["full"] }
axum = "0.7"
axum-extra = { version = "0.9", features = ["typed-header"] }
tower = "0.4"
tower-http = { version = "0.5", features = ["cors", "fs"] }
serde = { version = "1", features = ["derive"] }
serde_json = "1"
async-stream = "0.3"
anyhow = "1"
tracing = "0.1"
async-trait = "0.1"
```

## mtrx-core 없이 먼저 개발하는 방법
```rust
// mock_state.rs
pub fn mock_app_state() -> AppState {
    let (event_tx, _) = broadcast::channel(256);
    // 가짜 이벤트를 주기적으로 발행하는 task
    let tx = event_tx.clone();
    tokio::spawn(async move {
        loop {
            let fake_event = AgentEvent { /* ... */ };
            let _ = tx.send(fake_event);
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    });
    AppState { event_bus: event_tx, registry: Arc::new(MockRegistry) }
}
```

## 테스트 시나리오
1. GET /v1/health → 200 OK
2. GET /v1/paths → 빈 배열 (스트림 없을 때)
3. 가짜 이벤트 발행 → GET /v1/events → 이벤트 목록 반환
4. SSE 연결 → 가짜 이벤트 수신 확인
5. PATCH /v1/config → 설정 변경 반영 확인

## 완료 기준
- 모든 API 엔드포인트 정상 응답
- SSE로 실시간 이벤트 수신 동작
- 대시보드에서 이벤트 피드 표시
- `cargo test -p mtrx-api` 전부 통과

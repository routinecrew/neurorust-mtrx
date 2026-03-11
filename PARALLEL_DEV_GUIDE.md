# Agentic MTRX — 병렬 개발 가이드

> 5개 에이전트가 동시에 개발하기 위한 운영 매뉴얼

---

## 1. 전체 구조 요약

```
                    ┌─────────────────────────────────────┐
                    │        contracts/shared_types.rs     │
                    │  (모든 에이전트가 공유하는 타입/trait)  │
                    └──────────────┬──────────────────────┘
                                   │
           ┌───────────────────────┼───────────────────────┐
           │                       │                       │
     ┌─────▼─────┐          ┌─────▼─────┐          ┌──────▼─────┐
     │  Agent A   │          │  Agent D  │          │  Agent E   │
     │ mtrx-core  │          │ mtrx-agent│          │ mtrx-api   │
     │ (기반 계층) │          │ (AI 런타임)│          │ (API+대시보드)│
     └─────┬─────┘          └───────────┘          └────────────┘
           │
     ┌─────┼─────────────────┐
     │     │                 │
┌────▼───┐ ┌────▼────┐  (이후 HLS, RTMP, SRT)
│Agent B │ │Agent C  │
│ RTSP   │ │ WebRTC  │
└────────┘ └─────────┘
```

---

## 2. 에이전트 역할 배정

| 에이전트 | 크레이트 | 핵심 역할 | 스킬 파일 |
|----------|----------|----------|-----------|
| **Agent A** | `mtrx-core` | Config, PathManager, Stream, Auth | `skills/agent-a-core.md` |
| **Agent B** | `mtrx-server-rtsp` | RTSP publish/read | `skills/agent-b-rtsp.md` |
| **Agent C** | `mtrx-server-webrtc` | WebRTC WHIP/WHEP | `skills/agent-c-webrtc.md` |
| **Agent D** | `mtrx-agent` | AI 감지 + 룰 엔진 + 액션 | `skills/agent-d-ai.md` |
| **Agent E** | `mtrx-api` | REST API + 대시보드 + SSE | `skills/agent-e-api.md` |

---

## 3. 의존성 그래프와 병렬화 전략

```
Week 1-2:  [A: core 기본]  [D: detector 단독]  [E: API 목업]
               │
Week 3-4:  [A: core 완성] ──▶ [B: RTSP 시작]  [C: WebRTC 시작]
               │                    │               │
Week 5-6:     [B: RTSP 완성]  [C: WebRTC 완성]  [D: 통합]  [E: 통합]
               │                    │               │           │
Week 7-8:  ◀──────── 전체 통합 테스트 + 버그 수정 ────────────▶
```

### 핵심 원칙: Mock으로 독립 개발

Agent A(core)가 완성되기 전에도 B, C, D, E는 **mock**을 써서 동시 개발한다.

```rust
// 모든 에이전트가 사용하는 공통 mock (contracts/mock.rs)

pub struct MockPathRegistry {
    streams: HashMap<String, (StreamSender, Vec<TrackInfo>)>,
}

#[async_trait]
impl PathRegistry for MockPathRegistry {
    async fn publish(&self, path: &str, tracks: Vec<TrackInfo>) -> Result<StreamSender> {
        let (tx, _) = new_stream_bus();
        Ok(tx)
    }
    async fn subscribe(&self, path: &str) -> Result<(StreamReceiver, Vec<TrackInfo>)> {
        let (tx, rx) = new_stream_bus();
        // 테스트 데이터를 주기적으로 보내는 task 생성
        Ok((rx, vec![/* mock tracks */]))
    }
    async fn unpublish(&self, _path: &str) -> Result<()> { Ok(()) }
    async fn list_paths(&self) -> Vec<PathId> { vec![] }
}
```

**이것이 `PathRegistry` trait으로 인터페이스를 분리한 이유다.**
mock만 교체하면 실제 core 없이 각 크레이트를 독립 실행할 수 있다.

---

## 4. Claude Code 에이전트 실행 방법

### 4.1 사전 준비

```bash
# 1. 레포 클론
git clone https://github.com/yourname/agentic-mtrx.git
cd agentic-mtrx

# 2. 워크스페이스 구조 생성
mkdir -p crates/{mtrx-core,mtrx-server-rtsp,mtrx-server-webrtc,mtrx-agent,mtrx-api}
cp contracts/shared_types.rs crates/mtrx-core/src/contracts.rs

# 3. 루트 Cargo.toml (workspace)
cat > Cargo.toml << 'EOF'
[workspace]
resolver = "2"
members = [
    "crates/mtrx-core",
    "crates/mtrx-server-rtsp",
    "crates/mtrx-server-webrtc",
    "crates/mtrx-agent",
    "crates/mtrx-api",
]

[workspace.dependencies]
tokio = { version = "1", features = ["full"] }
bytes = "1"
serde = { version = "1", features = ["derive"] }
anyhow = "1"
tracing = "0.1"
async-trait = "0.1"
EOF
```

### 4.2 Claude Code에서 서브 에이전트 실행

Claude Code CLI에서 각 에이전트를 별도 세션으로 실행한다.

```bash
# 터미널 1 — Agent A: Core
claude -p "
당신은 Agent A입니다.
$(cat skills/agent-a-core.md)
$(cat contracts/shared_types.rs)
crates/mtrx-core/ 디렉토리에서 작업하세요.
시작하세요.
"

# 터미널 2 — Agent B: RTSP
claude -p "
당신은 Agent B입니다.
$(cat skills/agent-b-rtsp.md)
$(cat contracts/shared_types.rs)
crates/mtrx-server-rtsp/ 디렉토리에서 작업하세요.
MockPathRegistry를 만들어서 독립 개발하세요.
시작하세요.
"

# 터미널 3 — Agent C: WebRTC
claude -p "
당신은 Agent C입니다.
$(cat skills/agent-c-webrtc.md)
$(cat contracts/shared_types.rs)
crates/mtrx-server-webrtc/ 디렉토리에서 작업하세요.
MockPathRegistry를 만들어서 독립 개발하세요.
시작하세요.
"

# 터미널 4 — Agent D: AI
claude -p "
당신은 Agent D입니다.
$(cat skills/agent-d-ai.md)
$(cat contracts/shared_types.rs)
crates/mtrx-agent/ 디렉토리에서 작업하세요.
mock StreamReceiver를 만들어서 독립 개발하세요.
시작하세요.
"

# 터미널 5 — Agent E: API
claude -p "
당신은 Agent E입니다.
$(cat skills/agent-e-api.md)
$(cat contracts/shared_types.rs)
crates/mtrx-api/ 디렉토리에서 작업하세요.
MockPathRegistry와 fake event_bus로 독립 개발하세요.
시작하세요.
"
```

### 4.3 CLAUDE.md (프로젝트 루트에 배치)

Claude Code가 프로젝트를 이해하도록 루트에 `CLAUDE.md`를 둔다.

```markdown
# Agentic MTRX — Claude Code 지침

## 프로젝트 개요
MediaMTX를 Rust로 리팩토링하고 AI 에이전트 기능을 추가하는 프로젝트.

## 반드시 읽어야 할 파일
1. `DESIGN.md` — 전체 설계서
2. `contracts/shared_types.rs` — 공유 타입/trait (절대 임의 변경 금지)
3. `skills/agent-*.md` — 본인 에이전트의 스킬 파일

## 규칙
- contracts의 trait 시그니처를 변경하려면 모든 에이전트에 영향을 준다. PR로 제안할 것.
- 각 크레이트는 `cargo test -p {크레이트명}`으로 독립 테스트 가능해야 한다.
- mock 없이는 다른 크레이트에 의존하지 말 것.
- `unwrap()` 금지. 모든 에러는 `anyhow::Result`로 전파.
- 로그는 `tracing` 크레이트 사용. `println!` 금지.

## 빌드/테스트
cargo build --workspace
cargo test --workspace
cargo test -p mtrx-core
cargo test -p mtrx-server-rtsp
cargo test -p mtrx-agent
cargo test -p mtrx-api

## 브랜치 전략
- main: 항상 컴파일 가능
- feat/core, feat/rtsp, feat/webrtc, feat/agent, feat/api: 에이전트별 브랜치
- 통합: feat/* → main PR, cargo test --workspace 통과 필수
```

---

## 5. 통합 순서

### Phase 1: Core + RTSP (가장 먼저 통합)
```bash
# Agent A의 mtrx-core가 준비되면
# Agent B가 MockPathRegistry → 실제 PathManager로 교체

# 검증:
ffmpeg -f lavfi -i testsrc=duration=10 -f rtsp rtsp://localhost:8554/test
ffplay rtsp://localhost:8554/test
```

### Phase 2: Core + Agent (AI 파이프라인 연결)
```bash
# Agent D가 mock receiver → 실제 Stream subscriber로 교체
# RTSP로 영상 들어오면 → AgentTap이 프레임 추출 → 감지 결과 로그

# 검증:
# RTSP로 사람 걸어가는 영상 송출 → 로그에 "person detected" 출력
```

### Phase 3: Core + API (관리 인터페이스 연결)
```bash
# Agent E가 mock → 실제 PathRegistry + event_bus 연결

# 검증:
curl http://localhost:9090/v1/paths
curl http://localhost:9090/v1/events/stream  # SSE
```

### Phase 4: 전체 통합
```
RTSP publish → PathManager → Stream
                               ├──▶ WebRTC reader (브라우저)
                               ├──▶ AgentTap → Detection → Webhook
                               └──▶ API /events/stream (SSE)
```

---

## 6. 충돌 방지 규칙

### 6.1 파일 소유권

| 디렉토리 | 소유 에이전트 | 다른 에이전트 접근 |
|----------|-------------|-----------------|
| `crates/mtrx-core/` | Agent A | 읽기만 |
| `crates/mtrx-server-rtsp/` | Agent B | 읽기만 |
| `crates/mtrx-server-webrtc/` | Agent C | 읽기만 |
| `crates/mtrx-agent/` | Agent D | 읽기만 |
| `crates/mtrx-api/` | Agent E | 읽기만 |
| `contracts/` | **공동 소유** | 변경 시 PR 필수 |
| `DESIGN.md` | **공동 소유** | 변경 시 전체 공유 |

### 6.2 contracts 변경 프로토콜

1. 변경이 필요한 에이전트가 `contracts/shared_types.rs` 수정 PR 생성
2. PR 설명에 "영향받는 에이전트: B, D" 등 명시
3. 다른 에이전트가 확인 후 자기 크레이트 업데이트
4. 모든 크레이트 `cargo test` 통과 확인 후 merge

### 6.3 Git 브랜치 전략

```
main ─────────────────────────────────────────▶
  │
  ├── feat/core ────── Agent A 작업 ──────── PR → main
  ├── feat/rtsp ────── Agent B 작업 ──────── PR → main
  ├── feat/webrtc ──── Agent C 작업 ──────── PR → main
  ├── feat/agent ───── Agent D 작업 ──────── PR → main
  └── feat/api ─────── Agent E 작업 ──────── PR → main
```

각 에이전트는 자기 브랜치에서만 커밋한다.
main으로 merge할 때 `cargo test --workspace` 통과 필수.

---

## 7. 체크리스트

### Week 1-2 체크리스트
- [ ] contracts/shared_types.rs 확정
- [ ] Cargo workspace 구조 생성
- [ ] Agent A: Config 파싱 + Stream pub/sub 동작
- [ ] Agent D: ONNX 모델 로딩 + 테스트 이미지 추론
- [ ] Agent E: axum 서버 + mock 이벤트 SSE 동작

### Week 3-4 체크리스트
- [ ] Agent A: PathManager 완성 + 핫 리로드
- [ ] Agent B: RTSP publish/read 기본 동작
- [ ] Agent C: WHEP read 기본 동작
- [ ] Agent D: 프레임 디코딩 + 룰 엔진 기본 동작
- [ ] Agent E: 모든 API 엔드포인트 구현

### Week 5-6 체크리스트
- [ ] Core + RTSP 통합 성공
- [ ] Core + Agent 통합 (RTSP 영상 → AI 감지)
- [ ] Core + API 통합 (실시간 이벤트 SSE)
- [ ] Core + WebRTC 통합 (브라우저 재생)

### Week 7-8 체크리스트
- [ ] 전체 통합 테스트 통과
- [ ] 성능 벤치마크 (동시 스트림 수, 추론 지연)
- [ ] 설정 파일 문서화
- [ ] Docker 이미지 빌드

---

## 8. 트러블슈팅

### "다른 에이전트의 크레이트가 컴파일 안 돼요"
→ 자기 크레이트만 빌드: `cargo build -p mtrx-server-rtsp`
→ 다른 크레이트 의존은 mock으로 대체

### "contracts 타입이 부족해요"
→ contracts 변경 PR 생성 → 다른 에이전트에게 리뷰 요청
→ 임시로 자기 크레이트 내부에 확장 타입 정의 (나중에 contracts로 이동)

### "통합 시 trait 구현이 안 맞아요"
→ contracts/shared_types.rs가 single source of truth
→ mock이 실제 구현과 동일한 시그니처인지 확인
→ `#[async_trait]` 빠뜨리지 않았는지 확인

### "ffmpeg-next 빌드가 안 돼요" (Agent D)
→ 시스템에 ffmpeg 개발 라이브러리 설치 필요:
```bash
# Ubuntu
sudo apt install libavcodec-dev libavformat-dev libavutil-dev libswscale-dev
# macOS
brew install ffmpeg
```

### "ONNX Runtime GPU가 안 돼요" (Agent D)
→ 처음에는 CPU로 개발. GPU는 통합 이후에 추가.
→ `ort` 크레이트의 features에서 `cuda` 활성화는 나중에.

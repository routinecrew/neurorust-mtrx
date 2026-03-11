#!/bin/bash
# =============================================================
# Agentic-MTRX 에이전트 실행 스크립트
# =============================================================
# 사용법:
#   ./run-agents.sh a    → Agent A (core) 실행
#   ./run-agents.sh d    → Agent D (AI) 실행
#   ./run-agents.sh e    → Agent E (API) 실행
#   ./run-agents.sh b    → Agent B (RTSP) 실행
#   ./run-agents.sh c    → Agent C (WebRTC) 실행
#
# 실행 순서:
#   1단계: 터미널 1에서 → ./run-agents.sh a    (완료 대기)
#   2단계: 터미널 2에서 → ./run-agents.sh d
#          터미널 3에서 → ./run-agents.sh e
#   3단계: 터미널 4에서 → ./run-agents.sh b
#          터미널 5에서 → ./run-agents.sh c
# =============================================================

set -e
cd "$(dirname "$0")"

AGENT="$1"

CLAUDE_CMD="claude --dangerously-skip-permissions -p"

if [ -z "$AGENT" ]; then
  echo "사용법: ./run-agents.sh [a|b|c|d|e]"
  echo ""
  echo "  a  →  Agent A: mtrx-core (Config, PathManager, Stream)"
  echo "  b  →  Agent B: mtrx-server-rtsp (RTSP 프로토콜)"
  echo "  c  →  Agent C: mtrx-server-webrtc (WebRTC WHIP/WHEP)"
  echo "  d  →  Agent D: mtrx-agent (AI 감지 + 룰 엔진)"
  echo "  e  →  Agent E: mtrx-api (REST API + SSE)"
  echo ""
  echo "권장 순서: a → (d, e 동시) → (b, c 동시)"
  exit 1
fi

case "$AGENT" in
  a)
    echo "🚀 Agent A (mtrx-core) 시작..."
    $CLAUDE_CMD "
당신은 Agent A입니다. agentic-mtrx 프로젝트의 코어 엔진을 만듭니다.

먼저 다음 파일들을 읽으세요:
- skills/agent-a-core.md (당신의 스킬)
- contracts/shared_types.rs (공유 타입 계약)
- DESIGN.md (시스템 설계서)
- RUST_CONVENTION.md (Rust 컨벤션)
- CLAUDE.md (프로젝트 규칙)

crates/mtrx-core/ 디렉토리에 소스코드를 만들어주세요.
Cargo.toml은 이미 존재합니다. 수정이 필요하면 수정하세요.

구현 순서:
1. contracts/shared_types.rs의 타입들을 mtrx-core/src/contracts.rs로 옮겨서 re-export
2. Config 파싱 (config.rs) — serde_yaml로 MtrxConfig 로딩 + 핫 리로드
3. Stream (stream.rs) — broadcast 기반 pub/sub
4. Path + PathManager (path.rs, path_manager.rs) — PathRegistry trait 구현
5. Auth (auth.rs) — Internal 인증만 우선 구현

각 단계마다 cargo test -p mtrx-core가 통과하게 해주세요.
unwrap() 금지, println! 금지, tracing 사용.
"
    ;;

  b)
    echo "🚀 Agent B (mtrx-server-rtsp) 시작..."
    $CLAUDE_CMD "
당신은 Agent B입니다. agentic-mtrx 프로젝트의 RTSP 프로토콜 서버를 만듭니다.

먼저 다음 파일들을 읽으세요:
- skills/agent-b-rtsp.md (당신의 스킬)
- contracts/shared_types.rs (공유 타입 계약)
- contracts/mock.rs (Mock 구현)
- RUST_CONVENTION.md (Rust 컨벤션)
- CLAUDE.md (프로젝트 규칙)

crates/mtrx-server-rtsp/ 디렉토리에서 작업하세요.
Cargo.toml은 이미 존재합니다. 수정이 필요하면 수정하세요.

mtrx-core 의존성을 제거하고 독립 빌드하세요.
contracts/shared_types.rs의 타입과 contracts/mock.rs의 MockPathRegistry를
크레이트 내부에 복사하여 사용하세요.

구현 순서:
1. 공유 타입/mock을 src/contracts.rs, src/mock.rs로 복사
2. RTSP 파서 (rtsp.rs) — OPTIONS/DESCRIBE/SETUP/PLAY/ANNOUNCE/RECORD/TEARDOWN
3. SDP 생성/파싱 (sdp.rs)
4. RTP 패킷화/디패킷화 (rtp.rs) — H264 NAL unit 처리
5. RTSP 세션 관리 (session.rs)
6. TCP 서버 (server.rs) — ProtocolServer trait 구현
7. 단위 테스트

cargo test -p mtrx-server-rtsp가 통과해야 합니다.
unwrap() 금지, println! 금지, tracing 사용.
"
    ;;

  c)
    echo "🚀 Agent C (mtrx-server-webrtc) 시작..."
    $CLAUDE_CMD "
당신은 Agent C입니다. agentic-mtrx 프로젝트의 WebRTC 서버를 만듭니다.

먼저 다음 파일들을 읽으세요:
- skills/agent-c-webrtc.md (당신의 스킬)
- contracts/shared_types.rs (공유 타입 계약)
- contracts/mock.rs (Mock 구현)
- RUST_CONVENTION.md (Rust 컨벤션)
- CLAUDE.md (프로젝트 규칙)

crates/mtrx-server-webrtc/ 디렉토리에서 작업하세요.
Cargo.toml은 이미 존재합니다. 수정이 필요하면 수정하세요.

mtrx-core 의존성을 제거하고 독립 빌드하세요.
contracts/shared_types.rs의 타입과 contracts/mock.rs의 MockPathRegistry를
크레이트 내부에 복사하여 사용하세요.

구현 순서:
1. 공유 타입/mock을 src/contracts.rs, src/mock.rs로 복사
2. HTTP 시그널링 서버 (signal.rs) — WHIP/WHEP 엔드포인트
3. WebRTC PeerConnection 관리 (peer.rs) — webrtc-rs 사용
4. 코덱 협상 (codec.rs)
5. ProtocolServer trait 구현
6. 단위 테스트

cargo test -p mtrx-server-webrtc가 통과해야 합니다.
unwrap() 금지, println! 금지, tracing 사용.
"
    ;;

  d)
    echo "🚀 Agent D (mtrx-agent) 시작..."
    $CLAUDE_CMD "
당신은 Agent D입니다. agentic-mtrx 프로젝트의 AI 에이전트 런타임을 만듭니다.

먼저 다음 파일들을 읽으세요:
- skills/agent-d-ai.md (당신의 스킬)
- contracts/shared_types.rs (공유 타입 계약)
- contracts/mock.rs (Mock 구현)
- RUST_CONVENTION.md (Rust 컨벤션)
- CLAUDE.md (프로젝트 규칙)

crates/mtrx-agent/ 디렉토리에서 작업하세요.
Cargo.toml은 이미 존재합니다. 수정이 필요하면 수정하세요.

mtrx-core 의존성을 제거하고 독립 빌드하세요.
contracts/shared_types.rs의 타입과 contracts/mock.rs의 MockPathRegistry를
크레이트 내부에 복사하여 사용하세요.

중요: ort(ONNX Runtime)과 ffmpeg-next는 시스템 라이브러리 의존성이 있어
빌드가 어려울 수 있습니다. 먼저 mock/stub으로 인터페이스만 만들고,
RuleEngine과 ActionDispatcher를 완전히 구현한 후,
Detector는 trait으로 추상화하여 MockDetector로 테스트하세요.

구현 순서:
1. 공유 타입/mock을 src/contracts.rs, src/mock.rs로 복사
2. Detector trait 정의 + MockDetector (detector.rs)
3. RuleEngine — 조건 표현식 파서 + 평가 (rule_engine.rs)
4. ActionDispatcher — 웹훅, 로그, 이벤트 발행 (action.rs)
5. AgentTap — 스트림 구독 + 샘플링 + 파이프라인 연결 (tap.rs)
6. 단위 테스트

cargo test -p mtrx-agent가 통과해야 합니다.
unwrap() 금지, println! 금지, tracing 사용.
"
    ;;

  e)
    echo "🚀 Agent E (mtrx-api) 시작..."
    $CLAUDE_CMD "
당신은 Agent E입니다. agentic-mtrx 프로젝트의 REST API 서버를 만듭니다.

먼저 다음 파일들을 읽으세요:
- skills/agent-e-api.md (당신의 스킬)
- contracts/shared_types.rs (공유 타입 계약)
- contracts/mock.rs (Mock 구현)
- RUST_CONVENTION.md (Rust 컨벤션)
- CLAUDE.md (프로젝트 규칙)

crates/mtrx-api/ 디렉토리에서 작업하세요.
Cargo.toml은 이미 존재합니다. 수정이 필요하면 수정하세요.

mtrx-core 의존성을 제거하고 독립 빌드하세요.
contracts/shared_types.rs의 타입과 contracts/mock.rs의 MockPathRegistry를
크레이트 내부에 복사하여 사용하세요.

구현 순서:
1. 공유 타입/mock을 src/contracts.rs, src/mock.rs로 복사
2. AppState 정의 (state.rs) — PathRegistry + event_bus
3. axum 라우터 구성 (routes.rs)
4. Path 관련 핸들러 (handler/paths.rs) — GET /v1/paths, GET /v1/paths/:name
5. 이벤트 관련 핸들러 (handler/events.rs) — GET /v1/events, GET /v1/events/stream (SSE)
6. 설정 핸들러 (handler/config.rs) — GET/PATCH /v1/config
7. 헬스체크 (handler/health.rs)
8. 이벤트 저장소 (store.rs) — 인메모리 링 버퍼
9. 단위 테스트

cargo test -p mtrx-api가 통과해야 합니다.
unwrap() 금지, println! 금지, tracing 사용.
"
    ;;

  *)
    echo "❌ 알 수 없는 에이전트: $AGENT"
    echo "사용법: ./run-agents.sh [a|b|c|d|e]"
    exit 1
    ;;
esac

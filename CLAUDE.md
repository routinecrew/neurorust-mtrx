# Agentic MTRX — Claude Code 지침

## 프로젝트 개요
MediaMTX(Go 기반 미디어 서버)를 Rust로 리팩토링하고,
AI 에이전트 기능(실시간 객체 감지 → 자동 액션)을 추가하는 프로젝트.

## 반드시 읽어야 할 파일 (우선순위 순)
1. `contracts/shared_types.rs` — 공유 타입/trait. **절대 임의 변경 금지.**
2. `contracts/mock.rs` — 독립 개발용 mock 구현
3. `DESIGN.md` — 전체 아키텍처 설계서
4. `PARALLEL_DEV_GUIDE.md` — 병렬 개발 운영 가이드
5. `skills/agent-*.md` — 본인 담당 에이전트의 상세 스킬

## 에이전트 배정
| 에이전트 | 크레이트 | 역할 |
|----------|----------|------|
| Agent A | `crates/mtrx-core/` | Config, PathManager, Stream, Auth |
| Agent B | `crates/mtrx-server-rtsp/` | RTSP 프로토콜 서버 |
| Agent C | `crates/mtrx-server-webrtc/` | WebRTC WHIP/WHEP 서버 |
| Agent D | `crates/mtrx-agent/` | AI 감지 + 룰 엔진 + 액션 |
| Agent E | `crates/mtrx-api/` | REST API + 대시보드 |

## 코딩 규칙
- `unwrap()` 금지. 모든 에러는 `anyhow::Result`로 전파
- `println!` 금지. 로그는 `tracing` 크레이트 사용
- `unsafe` 사용 시 반드시 주석으로 안전성 근거 명시
- public API에는 doc comment 필수
- 테스트: 각 public 함수에 최소 1개 단위 테스트

## 빌드/테스트
```bash
# 전체 빌드
cargo build --workspace

# 전체 테스트
cargo test --workspace

# 특정 크레이트만 테스트
cargo test -p mtrx-core
cargo test -p mtrx-server-rtsp
cargo test -p mtrx-agent
cargo test -p mtrx-api

# 벤치마크 (core만)
cargo bench -p mtrx-core
```

## contracts 변경 절차
1. 변경 필요성 설명과 함께 PR 생성
2. 영향받는 에이전트 목록 명시
3. 모든 크레이트 `cargo test --workspace` 통과 확인 후 merge

## 독립 개발 방법
core가 아직 없어도 `contracts/mock.rs`의 `MockPathRegistry`를 사용하면
각 크레이트를 독립적으로 빌드하고 테스트할 수 있다.
통합 시에만 mock → 실제 PathManager로 교체.

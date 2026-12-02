# NeuroRust MTRX (Agentic MTRX)

> Part of the **NeuroRust** family by RoutineCrew — [neurorust-gate](https://github.com/routinecrew/neurorust-gate) · [neurorust-guardian](https://github.com/routinecrew/neurorust-guardian) · [neurorust-entangle](https://github.com/routinecrew/neurorust-entangle) · [neurorust-rox](https://github.com/routinecrew/neurorust-rox) · [neurorust-mtrx](https://github.com/routinecrew/neurorust-mtrx)

> AI-native media streaming engine — 미디어 스트림을 관찰하고, 판단하고, 행동하는 지능형 미디어 서버

---

## What is this?

RTSP · RTMP · HLS · WebRTC 스트림을 수신·릴레이하는 미디어 서버에 AI 분석과 자동 액션 레이어를 결합한 엔진.
기존 MediaMTX가 하는 "영상 파이프라인" 위에, "두뇌"를 얹는 프로젝트.

---

## Goals

### Layer 1 — Stream Observation (스트림 감시)
- 스트림별 프레임 샘플링 → 비전 모델 추론 → 이벤트 태깅
- 감지 대상: 객체(사람, 차량, 화염 등), 이상 행동, 품질 저하
- 이벤트 메타데이터를 스트림에 인라인 또는 별도 채널로 출력

### Layer 2 — Conditional Action (조건부 자동 액션)
- 룰 엔진: 이벤트 조합 → 자동 액션 매핑 (if-then)
- 액션 예시: 웹훅 발송, Slack/SMS 알림, 녹화 시작·중지, 비트레이트 조정
- 이벤트 발생 구간만 저장하여 스토리지 절감

### Layer 3 — Autonomous Reasoning (자율 판단) `beta`
- LLM 기반 상황 판단 및 도구 선택
- 과거 로그 조회 → 심각도 평가 → 외부 API 자율 호출
- 신뢰성·지연·비용 문제로 실험적 기능으로 분리 제공

---

## Core Components

| 컴포넌트 | 설명 |
|---|---|
| **Media Engine** | RTSP/RTMP/HLS/WebRTC 수신·릴레이·트랜스코딩 |
| **AI Pipeline** | 프레임 샘플링 → 모델 추론 → 이벤트 태깅 |
| **Rule Engine** | 이벤트 조건 → 액션 매핑 |
| **Action Dispatcher** | 웹훅, 알림, 녹화 제어, 외부 API 호출 |
| **Dashboard** | 스트림별 이벤트 모니터링 및 룰 관리 UI |

---

## Milestone

- [ ] **v0.1** — MediaMTX 포크 + 프레임 샘플링 파이프라인 연결
- [ ] **v0.2** — YOLO 기반 객체 감지 + 이벤트 태깅 API
- [ ] **v0.3** — 룰 엔진 + 웹훅/알림 액션
- [ ] **v0.4** — 이벤트 기반 녹화 관리 + 대시보드
- [ ] **v0.5** — LLM 자율 판단 베타

---

## License

[Functional Source License 1.1, Apache 2.0 Future License (FSL-1.1-ALv2)](LICENSE.md)

- You may use, copy, modify and redistribute this software for any purpose **other than a Competing Use** — internal use, non-commercial education and research, and professional services to licensees are all permitted.
- A **Competing Use** is making the software available to others in a commercial product or service that substitutes for it or offers substantially similar functionality.
- Each version automatically becomes available under the Apache License 2.0 two years after it is released.
- Code published before this license change remains under the license it was published with.
- Licensor: RoutineCrew Co., Ltd. (루틴크루 주식회사). For commercial licensing, contact hello@routinecrew.com.

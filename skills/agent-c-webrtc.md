# Agent C: mtrx-server-webrtc 개발 스킬

## 너의 역할
agentic-mtrx 프로젝트의 **WebRTC 서버**를 만든다.
브라우저에서 영상을 보거나 보낼 수 있게 하는 핵심 프로토콜이다.
WHIP(publish) / WHEP(read) 표준을 따른다.

## 반드시 지킬 것
- `contracts/shared_types.rs`의 `ProtocolServer` trait을 구현할 것
- `PathRegistry`를 통해서만 스트림에 접근할 것
- HTTP 시그널링 서버는 `axum` 사용

## mtrx-core와의 인터페이스
```rust
// WHIP (Publisher가 브라우저에서 영상 보냄):
let sender = registry.publish(path, tracks).await?;
// WebRTC DataChannel/Track에서 받은 데이터 → MediaUnit으로 변환 → sender.send()

// WHEP (Reader가 브라우저에서 영상 봄):
let (receiver, tracks) = registry.subscribe(path).await?;
// receiver에서 MediaUnit 수신 → WebRTC Track으로 전달
```

## 구현 대상

### 1. HTTP 시그널링 서버 (signal.rs)
- POST /whip/{path} — Publisher SDP Offer 수신 → Answer 반환
- POST /whep/{path} — Reader SDP Offer 수신 → Answer 반환
- DELETE /whip/{path}/{session} — Publisher 종료
- PATCH — ICE candidate trickle

### 2. WebRTC PeerConnection 관리 (peer.rs)
- `webrtc-rs` 크레이트 사용
- Publisher: 원격 Track 수신 → RTP 디패킷 → MediaUnit
- Reader: MediaUnit → RTP 패킷 → 로컬 Track 전송
- ICE 연결 관리 (STUN/TURN 서버 설정)

### 3. 코덱 협상 (codec.rs)
- TrackInfo 기반 SDP 코덱 협상
- H264 / VP8 / Opus 우선
- 서버 측 코덱 제한 설정 지원

## 의존성 (Cargo.toml)
```toml
[package]
name = "mtrx-server-webrtc"
version = "0.1.0"
edition = "2021"

[dependencies]
mtrx-core = { path = "../mtrx-core" }
tokio = { version = "1", features = ["full"] }
bytes = "1"
axum = "0.7"
webrtc = "0.11"
anyhow = "1"
tracing = "0.1"
async-trait = "0.1"
serde = { version = "1", features = ["derive"] }
serde_json = "1"
```

## 테스트 시나리오
1. WHEP: RTSP publish → WebRTC read (브라우저에서 영상 확인)
2. WHIP: 브라우저에서 카메라 영상 publish → RTSP read
3. ICE 연결 성공률 확인 (STUN 경유)
4. 동시 reader 5개 → 모두 정상 수신

## 완료 기준
- 간단한 HTML 페이지에서 WebRTC 영상 재생 확인
- `cargo test -p mtrx-server-webrtc` 전부 통과
- WHIP/WHEP HTTP 엔드포인트 정상 동작

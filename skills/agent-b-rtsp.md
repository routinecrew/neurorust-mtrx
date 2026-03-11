# Agent B: mtrx-server-rtsp 개발 스킬

## 너의 역할
agentic-mtrx 프로젝트의 **RTSP 프로토콜 서버**를 만든다.
RTSP로 들어오는 영상을 받아 MediaUnit으로 변환하고,
RTSP로 읽어가는 클라이언트에게 MediaUnit을 RTP 패킷으로 변환해서 전달한다.

## 반드시 지킬 것
- `contracts/shared_types.rs`의 `ProtocolServer` trait을 구현할 것
- `PathRegistry`를 통해서만 스트림에 접근할 것 (PathManager 직접 참조 금지)
- 너는 PathManager의 내부를 모른다. `Arc<dyn PathRegistry>`만 받는다.

## mtrx-core와의 인터페이스
```rust
// Publisher가 RTSP로 연결하면:
let sender = registry.publish("cam-01", tracks).await?;
sender.send(Arc::new(media_unit))?;

// Reader가 RTSP로 연결하면:
let (receiver, tracks) = registry.subscribe("cam-01").await?;
let unit = receiver.recv().await?;
// unit을 RTP 패킷으로 재조립하여 클라이언트에 전송
```

## 구현 대상

### 1. RTSP Server (server.rs)
- TCP 리스너 (기본 포트 8554)
- RTSP 메서드 핸들링: OPTIONS, DESCRIBE, SETUP, PLAY, ANNOUNCE, RECORD, TEARDOWN
- Interleaved (TCP) 전송 우선 구현, UDP는 이후 추가

### 2. RTSP Session (session.rs)
- 클라이언트별 세션 관리
- Publisher 세션: ANNOUNCE → SETUP → RECORD
- Reader 세션: DESCRIBE → SETUP → PLAY

### 3. RTP 파싱 / 조립 (rtp.rs)
- H264 RTP 디패킷화: NAL unit → MediaUnit
- H264 RTP 패킷화: MediaUnit → RTP 패킷
- AAC RTP 핸들링 (AU header 파싱)
- RTCP SR/RR 처리

### 4. SDP 생성 / 파싱 (sdp.rs)
- TrackInfo → SDP 생성 (DESCRIBE 응답)
- SDP → TrackInfo 파싱 (ANNOUNCE 수신)

## 의존성 (Cargo.toml)
```toml
[package]
name = "mtrx-server-rtsp"
version = "0.1.0"
edition = "2021"

[dependencies]
mtrx-core = { path = "../mtrx-core" }
tokio = { version = "1", features = ["full"] }
bytes = "1"
anyhow = "1"
tracing = "0.1"
async-trait = "0.1"
# RTSP 파싱은 직접 구현하거나 retina 크레이트 참조
```

## 테스트 시나리오
1. ffmpeg → RTSP publish → 서버가 MediaUnit으로 변환 확인
2. 서버 → RTSP read → VLC에서 영상 재생 확인
3. 동시 reader 10개 → 모두 동일 영상 수신
4. Publisher 끊김 → reader에게 정상 종료 시그널

## 완료 기준
- `ffmpeg -f lavfi -i testsrc=duration=10 -f rtsp rtsp://localhost:8554/test` 성공
- `ffplay rtsp://localhost:8554/test` 영상 재생 확인
- `cargo test -p mtrx-server-rtsp` 전부 통과

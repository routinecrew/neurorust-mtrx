//! mtrx-server-webrtc — WebRTC WHIP/WHEP 서버
//!
//! 브라우저에서 영상을 보거나 보낼 수 있게 하는 WebRTC 시그널링 서버.
//! WHIP(publish) / WHEP(read) 표준을 따른다.
//!
//! # 아키텍처
//! - `signal` — HTTP 시그널링 엔드포인트 (Axum)
//! - `peer` — WebRTC PeerConnection 관리 (webrtc-rs)
//! - `codec` — 코덱 협상 (TrackInfo ↔ RTP capability)
//! - `session` — 활성 세션 추적
//! - `contracts` — 공유 타입 (mtrx-core 통합 전 복사본)
//! - `mock` — 독립 개발용 MockPathRegistry

pub mod contracts;
pub mod mock;
pub mod codec;
pub mod peer;
pub mod rtp_packetizer;
pub mod session;
pub mod signal;

use std::sync::Arc;
use async_trait::async_trait;
use tokio::sync::Mutex;

use contracts::{PathRegistry, ProtocolServer, WebRtcConfig};
use session::SessionStore;
use signal::SignalState;

/// WebRTC WHIP/WHEP 서버
pub struct WebRtcServer {
    config: WebRtcConfig,
    shutdown_handle: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl WebRtcServer {
    /// 새 WebRTC 서버 인스턴스를 생성한다.
    pub fn new(config: WebRtcConfig) -> Self {
        Self {
            config,
            shutdown_handle: Mutex::new(None),
        }
    }
}

#[async_trait]
impl ProtocolServer for WebRtcServer {
    /// HTTP 시그널링 서버를 시작한다.
    async fn start(&self, registry: Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let ice_servers = self.config.ice_servers.clone().unwrap_or_default();

        let signal_state = Arc::new(SignalState {
            registry,
            sessions: Arc::new(SessionStore::new()),
            ice_servers,
        });

        let app = signal::signal_routes(signal_state);

        let addr: std::net::SocketAddr = self
            .config
            .address
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid address '{}': {}", self.config.address, e))?;

        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| anyhow::anyhow!("failed to bind {}: {}", addr, e))?;

        tracing::info!(address = %addr, "WebRTC signaling server started");

        let (tx, rx) = tokio::sync::oneshot::channel::<()>();
        *self.shutdown_handle.lock().await = Some(tx);

        tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(async {
                    let _ = rx.await;
                })
                .await
                .ok();
        });

        Ok(())
    }

    /// 서버를 정지한다.
    async fn stop(&self) -> anyhow::Result<()> {
        if let Some(handle) = self.shutdown_handle.lock().await.take() {
            let _ = handle.send(());
            tracing::info!("WebRTC signaling server stopped");
        }
        Ok(())
    }

    /// 서버 이름
    fn name(&self) -> &'static str {
        "webrtc-whip-whep"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockPathRegistry;

    #[test]
    fn test_webrtc_server_name() {
        let server = WebRtcServer::new(WebRtcConfig {
            address: "0.0.0.0:8889".to_string(),
            ice_servers: None,
        });
        assert_eq!(server.name(), "webrtc-whip-whep");
    }

    #[tokio::test]
    async fn test_webrtc_server_start_stop() {
        let server = WebRtcServer::new(WebRtcConfig {
            address: "127.0.0.1:0".to_string(),
            ice_servers: Some(vec!["stun:stun.l.google.com:19302".to_string()]),
        });

        let registry = Arc::new(MockPathRegistry::new());

        // 포트 0을 사용하므로 OS가 자동 할당 — 하지만 start 내부에서 직접 bind하므로
        // 실제로는 포트 0이 유효한 주소로 바인딩됨
        let result = server.start(registry).await;
        assert!(result.is_ok());

        let result = server.stop().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_webrtc_server_stop_without_start() {
        let server = WebRtcServer::new(WebRtcConfig {
            address: "127.0.0.1:0".to_string(),
            ice_servers: None,
        });

        // start 없이 stop 호출해도 에러 없어야 함
        let result = server.stop().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_mock_registry_publish_subscribe() {
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        let (mut rx, tracks) = registry.subscribe("cam-01").await.expect("subscribe failed");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].codec, contracts::CodecType::H264);

        let unit = rx.recv().await.expect("recv failed");
        assert_eq!(unit.track_id, 0);
        assert_eq!(unit.codec, contracts::CodecType::H264);
    }

    #[tokio::test]
    async fn test_mock_registry_publish_unpublish() {
        let registry = Arc::new(MockPathRegistry::new());

        let tracks = vec![contracts::TrackInfo {
            track_id: 0,
            codec: contracts::CodecType::VP8,
            clock_rate: 90000,
            width: Some(640),
            height: Some(480),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }];

        let sender = registry.publish("test-path", tracks).await.expect("publish failed");
        assert!(sender.receiver_count() == 0);

        let paths = registry.list_paths().await;
        assert_eq!(paths.len(), 1);

        registry.unpublish("test-path").await.expect("unpublish failed");
        let paths = registry.list_paths().await;
        assert!(paths.is_empty());
    }

    #[tokio::test]
    async fn test_mock_registry_subscribe_nonexistent() {
        let registry = Arc::new(MockPathRegistry::new());
        let result = registry.subscribe("nonexistent").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_multiple_readers() {
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("multi-cam").await;

        // 5개 reader 동시 구독
        let mut receivers = Vec::new();
        for _ in 0..5 {
            let (rx, tracks) = registry
                .subscribe("multi-cam")
                .await
                .expect("subscribe failed");
            assert_eq!(tracks.len(), 1);
            receivers.push(rx);
        }

        // 모든 reader가 데이터를 수신할 수 있어야 함
        for rx in &mut receivers {
            let unit = rx.recv().await.expect("recv failed");
            assert_eq!(unit.codec, contracts::CodecType::H264);
        }
    }
}

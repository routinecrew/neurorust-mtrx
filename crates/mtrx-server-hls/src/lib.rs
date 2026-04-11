//! mtrx-server-hls — HLS (HTTP Live Streaming) server
//!
//! Serves live streams as HLS playlists and segments, allowing
//! browser-based playback via hls.js or native Safari support.
//!
//! # Architecture
//! - `segment` — MPEG-TS and fMP4 segment generation (PAT/PMT/PES/TS packets, ftyp/moov/moof/mdat boxes)
//! - `playlist` — M3U8 playlist management (media + master playlists, LL-HLS, fMP4)
//! - `muxer` — Stream-to-segment pipeline (subscribes to PathRegistry, audio+video muxing)
//! - `handler` — Axum HTTP handlers for serving playlists, segments, and init segments
//! - `mock` — Test-only MockPathRegistry

pub mod segment;
pub mod playlist;
pub mod muxer;
pub mod handler;
pub mod mock;

use std::sync::Arc;
use async_trait::async_trait;
use tokio::sync::Mutex;

use mtrx_core::{PathRegistry, ProtocolServer};
use mtrx_core::contracts::HlsConfig;
use muxer::MuxerManager;
use playlist::SegmentFormat;
use handler::HlsState;

/// HLS protocol server.
///
/// Implements `ProtocolServer` to integrate with the agentic-mtrx runtime.
/// On start, it launches an Axum HTTP server and a background muxer manager
/// that subscribes to active paths and produces segments.
///
/// Supports:
/// - MPEG-TS and fMP4 segment formats
/// - LL-HLS (Low Latency HLS) with partial segments
/// - Audio (AAC) alongside video (H.264)
/// - PCR insertion for demuxer synchronization
pub struct HlsServer {
    config: HlsConfig,
    shutdown_handle: Mutex<Option<tokio::sync::oneshot::Sender<()>>>,
}

impl HlsServer {
    /// Create a new HLS server with the given configuration.
    pub fn new(config: HlsConfig) -> Self {
        Self {
            config,
            shutdown_handle: Mutex::new(None),
        }
    }

    /// Parse the configured segment duration, defaulting to 6 seconds.
    fn segment_duration_secs(&self) -> f64 {
        self.config
            .segment_duration
            .as_deref()
            .and_then(|s| s.trim_end_matches('s').parse::<f64>().ok())
            .unwrap_or(6.0)
    }

    /// Parse the configured segment format.
    fn segment_format(&self) -> SegmentFormat {
        SegmentFormat::parse(&self.config.segment_format)
    }

    /// Get the LL-HLS part target duration (None if LL-HLS is disabled).
    fn part_duration(&self) -> Option<f64> {
        self.config.part_duration
    }
}

#[async_trait]
impl ProtocolServer for HlsServer {
    /// Start the HLS HTTP server and background muxer manager.
    async fn start(&self, registry: Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let segment_duration = self.segment_duration_secs();
        let segment_format = self.segment_format();
        let part_duration = self.part_duration();

        let muxer_manager = Arc::new(MuxerManager::with_config(
            segment_duration,
            segment_format.clone(),
            part_duration,
        ));

        let hls_state = Arc::new(HlsState {
            registry: registry.clone(),
            muxer_manager: muxer_manager.clone(),
        });

        let app = handler::hls_routes(hls_state);

        let addr: std::net::SocketAddr = self
            .config
            .address
            .parse()
            .map_err(|e| anyhow::anyhow!("invalid HLS address '{}': {}", self.config.address, e))?;

        let listener = tokio::net::TcpListener::bind(addr)
            .await
            .map_err(|e| anyhow::anyhow!("failed to bind HLS server to {}: {}", addr, e))?;

        tracing::info!(
            address = %addr,
            segment_duration_s = segment_duration,
            format = ?segment_format,
            part_duration = ?part_duration,
            "HLS server started"
        );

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

    /// Stop the HLS server gracefully.
    async fn stop(&self) -> anyhow::Result<()> {
        if let Some(handle) = self.shutdown_handle.lock().await.take() {
            let _ = handle.send(());
            tracing::info!("HLS server stopped");
        }
        Ok(())
    }

    /// Human-readable server name for logging.
    fn name(&self) -> &'static str {
        "hls"
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockPathRegistry;

    #[test]
    fn test_hls_server_name() {
        let server = HlsServer::new(HlsConfig {
            address: "0.0.0.0:8888".to_string(),
            segment_duration: None,
            segment_format: "mpegts".to_string(),
            part_duration: None,
            segment_count: None,
        });
        assert_eq!(server.name(), "hls");
    }

    #[test]
    fn test_segment_duration_default() {
        let server = HlsServer::new(HlsConfig {
            address: "0.0.0.0:8888".to_string(),
            segment_duration: None,
            segment_format: "mpegts".to_string(),
            part_duration: None,
            segment_count: None,
        });
        assert!((server.segment_duration_secs() - 6.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_segment_duration_custom() {
        let server = HlsServer::new(HlsConfig {
            address: "0.0.0.0:8888".to_string(),
            segment_duration: Some("4s".to_string()),
            segment_format: "mpegts".to_string(),
            part_duration: None,
            segment_count: None,
        });
        assert!((server.segment_duration_secs() - 4.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_segment_duration_numeric() {
        let server = HlsServer::new(HlsConfig {
            address: "0.0.0.0:8888".to_string(),
            segment_duration: Some("10".to_string()),
            segment_format: "mpegts".to_string(),
            part_duration: None,
            segment_count: None,
        });
        assert!((server.segment_duration_secs() - 10.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_segment_format_mpegts() {
        let server = HlsServer::new(HlsConfig {
            address: "0.0.0.0:8888".to_string(),
            segment_duration: None,
            segment_format: "mpegts".to_string(),
            part_duration: None,
            segment_count: None,
        });
        assert_eq!(server.segment_format(), SegmentFormat::MpegTs);
    }

    #[test]
    fn test_segment_format_fmp4() {
        let server = HlsServer::new(HlsConfig {
            address: "0.0.0.0:8888".to_string(),
            segment_duration: None,
            segment_format: "fmp4".to_string(),
            part_duration: None,
            segment_count: None,
        });
        assert_eq!(server.segment_format(), SegmentFormat::Fmp4);
    }

    #[test]
    fn test_part_duration() {
        let server = HlsServer::new(HlsConfig {
            address: "0.0.0.0:8888".to_string(),
            segment_duration: None,
            segment_format: "mpegts".to_string(),
            part_duration: Some(0.5),
            segment_count: None,
        });
        assert_eq!(server.part_duration(), Some(0.5));
    }

    #[test]
    fn test_part_duration_none() {
        let server = HlsServer::new(HlsConfig {
            address: "0.0.0.0:8888".to_string(),
            segment_duration: None,
            segment_format: "mpegts".to_string(),
            part_duration: None,
            segment_count: None,
        });
        assert_eq!(server.part_duration(), None);
    }

    #[tokio::test]
    async fn test_hls_server_start_stop() {
        let server = HlsServer::new(HlsConfig {
            address: "127.0.0.1:0".to_string(),
            segment_duration: None,
            segment_format: "mpegts".to_string(),
            part_duration: None,
            segment_count: None,
        });

        let registry = Arc::new(MockPathRegistry::new());
        let result = server.start(registry).await;
        assert!(result.is_ok());

        let result = server.stop().await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_hls_server_stop_without_start() {
        let server = HlsServer::new(HlsConfig {
            address: "127.0.0.1:0".to_string(),
            segment_duration: None,
            segment_format: "mpegts".to_string(),
            part_duration: None,
            segment_count: None,
        });

        let result = server.stop().await;
        assert!(result.is_ok());
    }
}

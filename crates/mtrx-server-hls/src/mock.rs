//! Mock PathRegistry for independent development and testing.
//!
//! Provides a `MockPathRegistry` that can be used without `mtrx-core`'s
//! `PathManager`. Generates fake H.264 video frames for testing the
//! HLS muxer and playlist pipeline.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::RwLock;
use async_trait::async_trait;
use bytes::Bytes;
use anyhow::Result;

use mtrx_core::{
    CodecType, MediaUnit, PathId, PathRegistry, StreamReceiver, StreamSender, TrackInfo,
    new_stream_bus,
};

/// Internal state for a mock path.
struct MockPath {
    sender: StreamSender,
    tracks: Vec<TrackInfo>,
}

/// Test-only PathRegistry implementation.
///
/// Supports publish/subscribe/unpublish operations and can generate
/// a continuous stream of fake H.264 keyframes for muxer testing.
pub struct MockPathRegistry {
    paths: RwLock<HashMap<String, MockPath>>,
}

impl MockPathRegistry {
    /// Create a new empty mock registry.
    pub fn new() -> Self {
        Self {
            paths: RwLock::new(HashMap::new()),
        }
    }

    /// Add a test stream that automatically generates fake H.264 frames.
    ///
    /// Frames are sent at ~30fps with keyframes every 30 frames.
    /// PTS increments at 90kHz (3000 ticks per frame at 30fps).
    pub async fn add_test_stream(&self, path: &str) {
        let (sender, _) = new_stream_bus();
        let tracks = vec![TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }];

        let tx = sender.clone();
        tokio::spawn(async move {
            let mut pts = 0u64;
            loop {
                let unit = MediaUnit {
                    pts,
                    dts: None,
                    track_id: 0,
                    codec: CodecType::H264,
                    keyframe: pts.is_multiple_of(30 * 3000), // keyframe every 30 frames
                    payload: Bytes::from(vec![0x65; 1024]), // fake IDR NAL
                };
                if tx.send(Arc::new(unit)).is_err() {
                    break;
                }
                pts += 3000; // 90000 / 30fps = 3000 ticks per frame
                tokio::time::sleep(Duration::from_millis(33)).await;
            }
        });

        self.paths.write().await.insert(
            path.to_string(),
            MockPath { sender, tracks },
        );
    }
}

impl Default for MockPathRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl PathRegistry for MockPathRegistry {
    /// Publish a new stream path.
    async fn publish(
        &self,
        path: &str,
        tracks: Vec<TrackInfo>,
    ) -> Result<StreamSender> {
        let (sender, _) = new_stream_bus();
        self.paths.write().await.insert(
            path.to_string(),
            MockPath {
                sender: sender.clone(),
                tracks,
            },
        );
        Ok(sender)
    }

    /// Subscribe to an existing stream path.
    async fn subscribe(
        &self,
        path: &str,
    ) -> Result<(StreamReceiver, Vec<TrackInfo>)> {
        let paths = self.paths.read().await;
        let mock_path = paths
            .get(path)
            .ok_or_else(|| anyhow::anyhow!("path not found: {}", path))?;
        let receiver = mock_path.sender.subscribe();
        let tracks = mock_path.tracks.clone();
        Ok((receiver, tracks))
    }

    /// Remove a published stream path.
    async fn unpublish(&self, path: &str) -> Result<()> {
        self.paths.write().await.remove(path);
        Ok(())
    }

    /// List all active paths.
    async fn list_paths(&self) -> Vec<PathId> {
        self.paths
            .read()
            .await
            .keys()
            .map(|k| PathId(k.clone()))
            .collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn test_mock_registry_subscribe_nonexistent() {
        let registry = MockPathRegistry::new();
        let result = registry.subscribe("nonexistent").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_mock_registry_publish_and_list() {
        let registry = MockPathRegistry::new();
        let tracks = vec![TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: Some(1280),
            height: Some(720),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }];

        let _sender = registry.publish("test-path", tracks).await.expect("publish failed");
        let paths = registry.list_paths().await;
        assert_eq!(paths.len(), 1);
        assert_eq!(paths[0].0, "test-path");
    }

    #[tokio::test]
    async fn test_mock_registry_unpublish() {
        let registry = MockPathRegistry::new();
        registry.add_test_stream("cam-01").await;

        assert_eq!(registry.list_paths().await.len(), 1);
        registry.unpublish("cam-01").await.expect("unpublish failed");
        assert!(registry.list_paths().await.is_empty());
    }

    #[tokio::test]
    async fn test_mock_registry_subscribe_receives_data() {
        let registry = MockPathRegistry::new();
        registry.add_test_stream("cam-01").await;

        let (mut rx, tracks) = registry.subscribe("cam-01").await.expect("subscribe failed");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].codec, CodecType::H264);

        let unit = rx.recv().await.expect("recv failed");
        assert_eq!(unit.track_id, 0);
        assert_eq!(unit.codec, CodecType::H264);
    }
}

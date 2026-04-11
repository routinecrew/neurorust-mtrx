//! Mock PathRegistry for independent development and testing

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::RwLock;

use mtrx_core::contracts::*;

struct MockPath {
    sender: StreamSender,
    tracks: Vec<TrackInfo>,
}

/// 독립 개발/테스트용 가짜 PathRegistry
///
/// SRT 서버 단독 테스트 시 실제 PathManager 대신 사용한다.
pub struct MockPathRegistry {
    paths: RwLock<HashMap<String, MockPath>>,
}

impl MockPathRegistry {
    /// 새 MockPathRegistry 생성
    pub fn new() -> Self {
        Self {
            paths: RwLock::new(HashMap::new()),
        }
    }

    /// 테스트용: 가짜 비디오 스트림을 자동 생성하는 경로 추가
    ///
    /// H264 30fps 스트림을 시뮬레이션하며, subscriber가 없어지면 자동 종료된다.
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
                    keyframe: pts.is_multiple_of(30),
                    payload: Bytes::from(vec![0u8; 1024]),
                };
                if tx.send(Arc::new(unit)).is_err() {
                    break;
                }
                pts += 3000; // 30fps @ 90kHz
                tokio::time::sleep(Duration::from_millis(33)).await;
            }
        });

        self.paths
            .write()
            .await
            .insert(path.to_string(), MockPath { sender, tracks });
    }
}

impl Default for MockPathRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl PathRegistry for MockPathRegistry {
    async fn publish(&self, path: &str, tracks: Vec<TrackInfo>) -> anyhow::Result<StreamSender> {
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

    async fn subscribe(
        &self,
        path: &str,
    ) -> anyhow::Result<(StreamReceiver, Vec<TrackInfo>)> {
        let paths = self.paths.read().await;
        let mock_path = paths
            .get(path)
            .ok_or_else(|| anyhow::anyhow!("path not found: {}", path))?;
        let receiver = mock_path.sender.subscribe();
        let tracks = mock_path.tracks.clone();
        Ok((receiver, tracks))
    }

    async fn unpublish(&self, path: &str) -> anyhow::Result<()> {
        self.paths.write().await.remove(path);
        Ok(())
    }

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
    async fn test_mock_publish_subscribe() {
        let registry = MockPathRegistry::new();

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

        let sender = registry.publish("test-cam", tracks).await.expect("publish ok");

        let (mut receiver, tracks) = registry.subscribe("test-cam").await.expect("subscribe ok");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].codec, CodecType::H264);

        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from_static(&[0xAA, 0xBB]),
        };
        sender.send(Arc::new(unit)).expect("send ok");

        let received = receiver.recv().await.expect("recv ok");
        assert_eq!(received.pts, 0);
        assert!(received.keyframe);
    }

    #[tokio::test]
    async fn test_mock_unpublish() {
        let registry = MockPathRegistry::new();
        registry
            .publish(
                "test",
                vec![TrackInfo {
                    track_id: 0,
                    codec: CodecType::H264,
                    clock_rate: 90000,
                    width: None,
                    height: None,
                    sample_rate: None,
                    channels: None,
                    extra_data: None,
                }],
            )
            .await
            .expect("publish ok");

        registry.unpublish("test").await.expect("unpublish ok");
        assert!(registry.subscribe("test").await.is_err());
    }

    #[tokio::test]
    async fn test_mock_list_paths() {
        let registry = MockPathRegistry::new();
        assert!(registry.list_paths().await.is_empty());

        registry
            .publish(
                "cam-01",
                vec![TrackInfo {
                    track_id: 0,
                    codec: CodecType::H264,
                    clock_rate: 90000,
                    width: None,
                    height: None,
                    sample_rate: None,
                    channels: None,
                    extra_data: None,
                }],
            )
            .await
            .expect("publish ok");

        let paths = registry.list_paths().await;
        assert_eq!(paths.len(), 1);
        assert_eq!(paths[0].0, "cam-01");
    }

    #[tokio::test]
    async fn test_mock_subscribe_not_found() {
        let registry = MockPathRegistry::new();
        let result = registry.subscribe("nonexistent").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_mock_add_test_stream() {
        let registry = MockPathRegistry::new();
        registry.add_test_stream("live-cam").await;

        let (mut receiver, tracks) = registry.subscribe("live-cam").await.expect("subscribe ok");
        assert_eq!(tracks.len(), 1);

        let unit = receiver.recv().await.expect("recv ok");
        assert_eq!(unit.track_id, 0);
    }
}

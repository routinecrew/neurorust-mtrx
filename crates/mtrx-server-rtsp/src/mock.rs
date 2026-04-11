//! Mock PathRegistry for independent development (contracts/mock.rs에서 복사)

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::RwLock;

use crate::contracts::*;

struct MockPath {
    sender: StreamSender,
    tracks: Vec<TrackInfo>,
}

/// 독립 개발/테스트용 가짜 PathRegistry
pub struct MockPathRegistry {
    paths: RwLock<HashMap<String, MockPath>>,
}

impl Default for MockPathRegistry {
    fn default() -> Self {
        Self {
            paths: RwLock::new(HashMap::new()),
        }
    }
}

impl MockPathRegistry {
    pub fn new() -> Self {
        Self::default()
    }

    /// 테스트용: 가짜 비디오 스트림을 자동 생성하는 경로 추가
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

//! Mock 구현 — mtrx-core 완성 전 독립 개발용.
//! 통합 시 이 파일을 제거하고 실제 PathManager로 교체한다.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, RwLock};
use async_trait::async_trait;
use bytes::Bytes;
use anyhow::Result;

use crate::contracts::*;

struct MockPath {
    sender: StreamSender,
    tracks: Vec<TrackInfo>,
}

/// 테스트/개발용 PathRegistry 구현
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

    /// 가짜 비디오 스트림을 등록한다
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
                pts += 3000;
                tokio::time::sleep(Duration::from_millis(33)).await;
            }
        });

        self.paths.write().await.insert(
            path.to_string(),
            MockPath { sender, tracks },
        );
    }
}

#[async_trait]
impl PathRegistry for MockPathRegistry {
    async fn publish(&self, path: &str, tracks: Vec<TrackInfo>) -> Result<StreamSender> {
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

    async fn subscribe(&self, path: &str) -> Result<(StreamReceiver, Vec<TrackInfo>)> {
        let paths = self.paths.read().await;
        let mock_path = paths
            .get(path)
            .ok_or_else(|| anyhow::anyhow!("path not found: {}", path))?;
        let receiver = mock_path.sender.subscribe();
        let tracks = mock_path.tracks.clone();
        Ok((receiver, tracks))
    }

    async fn unpublish(&self, path: &str) -> Result<()> {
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

/// 테스트/개발용 가짜 이벤트 발행기
pub fn mock_event_bus() -> broadcast::Sender<AgentEvent> {
    let (tx, _) = broadcast::channel::<AgentEvent>(256);
    let sender = tx.clone();

    tokio::spawn(async move {
        let mut seq = 0u64;
        loop {
            let ts = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .map(|d| d.as_millis() as u64)
                .unwrap_or(0);

            let event = AgentEvent {
                path: PathId("test-cam-01".to_string()),
                timestamp_ms: ts,
                event_type: if seq.is_multiple_of(3) {
                    "person_detected".to_string()
                } else {
                    "vehicle_detected".to_string()
                },
                detections: vec![Detection {
                    label: "person".to_string(),
                    confidence: 0.87,
                    bbox: BoundingBox {
                        x: 0.2,
                        y: 0.3,
                        width: 0.15,
                        height: 0.4,
                    },
                    zone: Some("entrance".to_string()),
                }],
                action: ActionType::Log,
            };
            if sender.send(event).is_err() {
                break;
            }
            seq += 1;
            tokio::time::sleep(Duration::from_secs(3)).await;
        }
    });

    tx
}

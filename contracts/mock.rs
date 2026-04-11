// ============================================================
// 공용 Mock — 모든 에이전트가 독립 개발 시 사용
// ============================================================
// Agent A(core)가 완성되기 전에 B, C, D, E가 사용하는 가짜 구현.
// 실제 통합 시에는 이 파일을 제거하고 mtrx-core의 PathManager를 사용한다.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::{broadcast, RwLock};
use async_trait::async_trait;
use bytes::Bytes;
use anyhow::Result;

// contracts에서 import (실제로는 mtrx_core::contracts)
use crate::contracts::*;

// ============================================================
// MockPathRegistry
// ============================================================

pub struct MockPathRegistry {
    paths: RwLock<HashMap<String, MockPath>>,
}

struct MockPath {
    sender: StreamSender,
    tracks: Vec<TrackInfo>,
}

impl MockPathRegistry {
    pub fn new() -> Self {
        Self {
            paths: RwLock::new(HashMap::new()),
        }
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

        // 주기적으로 가짜 MediaUnit 발행
        let tx = sender.clone();
        tokio::spawn(async move {
            let mut pts = 0u64;
            loop {
                let unit = MediaUnit {
                    pts,
                    dts: None,
                    track_id: 0,
                    codec: CodecType::H264,
                    keyframe: pts % 30 == 0,
                    payload: Bytes::from(vec![0u8; 1024]), // 가짜 페이로드
                };
                if tx.send(Arc::new(unit)).is_err() {
                    break; // subscriber 없으면 종료
                }
                pts += 3000; // 30fps 기준 90kHz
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

// ============================================================
// MockEventBus — Agent E(API)용 가짜 이벤트 발행기
// ============================================================

pub fn mock_event_bus() -> broadcast::Sender<AgentEvent> {
    let (tx, _) = broadcast::channel::<AgentEvent>(256);
    let sender = tx.clone();

    tokio::spawn(async move {
        let mut seq = 0u64;
        loop {
            let event = AgentEvent {
                path: PathId("test-cam-01".to_string()),
                timestamp_ms: std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap()
                    .as_millis() as u64,
                event_type: if seq % 3 == 0 {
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

// ============================================================
// 사용 예시
// ============================================================
//
// #[tokio::test]
// async fn test_with_mock() {
//     let registry = Arc::new(MockPathRegistry::new());
//     registry.add_test_stream("cam-01").await;
//
//     let (mut rx, tracks) = registry.subscribe("cam-01").await.unwrap();
//     let unit = rx.recv().await.unwrap();
//     assert_eq!(unit.track_id, 0);
//     assert_eq!(unit.codec, CodecType::H264);
// }

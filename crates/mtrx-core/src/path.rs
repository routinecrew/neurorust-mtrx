//! 개별 스트림 경로 관리.
//!
//! `Path`는 하나의 스트림 경로를 나타내며,
//! publisher가 연결되면 `Stream`을 생성하고 subscriber에게 제공한다.

use std::sync::Arc;
use tokio::sync::RwLock;

use crate::contracts::{PathConfig, PathId, StreamSender, TrackInfo};
use crate::stream::Stream;

/// 개별 스트림 경로.
///
/// publisher가 연결되면 `Stream`을 생성하고,
/// subscriber가 해당 스트림을 구독할 수 있다.
pub struct Path {
    id: PathId,
    config: PathConfig,
    stream: RwLock<Option<Arc<Stream>>>,
}

impl Path {
    /// 새 경로를 생성한다.
    pub fn new(id: PathId, config: PathConfig) -> Self {
        Self {
            id,
            config,
            stream: RwLock::new(None),
        }
    }

    /// 경로 ID를 반환한다.
    pub fn id(&self) -> &PathId {
        &self.id
    }

    /// 경로 설정을 반환한다.
    pub fn config(&self) -> &PathConfig {
        &self.config
    }

    /// publisher가 스트림을 등록한다.
    ///
    /// 이미 publisher가 존재하면 기존 스트림을 교체한다.
    /// 반환: 데이터를 보낼 `StreamSender`
    pub async fn set_publisher(&self, tracks: Vec<TrackInfo>) -> StreamSender {
        let stream = Arc::new(Stream::new(
            crate::contracts::StreamId(self.id.0.clone()),
            tracks,
        ));
        let sender = stream.sender().clone();
        *self.stream.write().await = Some(stream);
        tracing::info!(path = %self.id, "publisher connected");
        sender
    }

    /// 현재 활성 스트림을 반환한다.
    pub async fn stream(&self) -> Option<Arc<Stream>> {
        self.stream.read().await.clone()
    }

    /// publisher가 연결을 끊었을 때 스트림을 제거한다.
    pub async fn remove_publisher(&self) {
        *self.stream.write().await = None;
        tracing::info!(path = %self.id, "publisher disconnected");
    }

    /// 스트림이 활성 상태인지 반환한다.
    pub async fn is_active(&self) -> bool {
        self.stream.read().await.is_some()
    }
}

impl std::fmt::Debug for Path {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Path")
            .field("id", &self.id)
            .field("source", &self.config.source)
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::{CodecType, TrackInfo};

    fn test_path_config() -> PathConfig {
        PathConfig {
            source: Some("publisher".to_string()),
            fallback_source: None,
            record: None,
            agent: None,
            hooks: None,
            relay: None,
            live: None,
            global_live: None,
        }
    }

    fn test_tracks() -> Vec<TrackInfo> {
        vec![TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }]
    }

    #[tokio::test]
    async fn test_path_creation() {
        let path = Path::new(PathId("cam-01".to_string()), test_path_config());
        assert_eq!(path.id().0, "cam-01");
        assert!(!path.is_active().await);
        assert!(path.stream().await.is_none());
    }

    #[tokio::test]
    async fn test_set_publisher() {
        let path = Path::new(PathId("cam-01".to_string()), test_path_config());

        let _sender = path.set_publisher(test_tracks()).await;

        assert!(path.is_active().await);
        let stream = path.stream().await.expect("stream should exist");
        assert_eq!(stream.track_info().len(), 1);
    }

    #[tokio::test]
    async fn test_remove_publisher() {
        let path = Path::new(PathId("cam-01".to_string()), test_path_config());

        let _sender = path.set_publisher(test_tracks()).await;
        assert!(path.is_active().await);

        path.remove_publisher().await;
        assert!(!path.is_active().await);
        assert!(path.stream().await.is_none());
    }

    #[tokio::test]
    async fn test_publisher_replacement() {
        let path = Path::new(PathId("cam-01".to_string()), test_path_config());

        let _sender1 = path.set_publisher(test_tracks()).await;
        let stream1 = path.stream().await.expect("stream should exist");

        // 새 publisher로 교체
        let tracks2 = vec![TrackInfo {
            track_id: 0,
            codec: CodecType::H265,
            clock_rate: 90000,
            width: Some(3840),
            height: Some(2160),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }];
        let _sender2 = path.set_publisher(tracks2).await;
        let stream2 = path.stream().await.expect("stream should exist");

        // 다른 스트림이어야 함
        assert!(!Arc::ptr_eq(&stream1, &stream2));
        assert_eq!(stream2.track_info()[0].codec, CodecType::H265);
    }
}

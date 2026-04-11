//! 프로토콜 독립적 미디어 스트림.
//!
//! `broadcast` 채널 기반으로 1 publisher → N subscriber 패턴을 구현한다.
//! `Arc<MediaUnit>`으로 zero-copy 공유를 달성한다.

use std::sync::Arc;

use crate::contracts::{
    MediaUnit, StreamId, StreamReceiver, StreamSender, TrackInfo, new_stream_bus,
};

/// 프로토콜 독립적 미디어 스트림.
///
/// 하나의 publisher가 데이터를 보내고, 여러 subscriber가 수신한다.
/// 내부적으로 `tokio::sync::broadcast` 채널을 사용한다.
pub struct Stream {
    id: StreamId,
    tracks: Vec<TrackInfo>,
    sender: StreamSender,
}

impl Stream {
    /// 새 스트림을 생성한다.
    pub fn new(id: StreamId, tracks: Vec<TrackInfo>) -> Self {
        let (sender, _) = new_stream_bus();
        Self { id, tracks, sender }
    }

    /// 커스텀 버퍼 크기로 스트림을 생성한다.
    pub fn with_capacity(id: StreamId, tracks: Vec<TrackInfo>, capacity: usize) -> Self {
        let (sender, _) = tokio::sync::broadcast::channel(capacity);
        Self { id, tracks, sender }
    }

    /// 스트림 ID를 반환한다.
    pub fn id(&self) -> &StreamId {
        &self.id
    }

    /// 트랙 정보를 반환한다.
    pub fn track_info(&self) -> &[TrackInfo] {
        &self.tracks
    }

    /// 미디어 유닛을 발행한다.
    ///
    /// subscriber가 없으면 데이터는 드랍된다 (에러가 아님).
    pub fn publish(&self, unit: MediaUnit) {
        let unit = Arc::new(unit);
        // subscriber가 없으면 SendError 발생하지만 정상 동작
        let _ = self.sender.send(unit);
    }

    /// 스트림을 구독한다. 새 `StreamReceiver`를 반환한다.
    pub fn subscribe(&self) -> StreamReceiver {
        self.sender.subscribe()
    }

    /// 내부 sender 참조를 반환한다 (publisher가 직접 사용할 때).
    pub fn sender(&self) -> &StreamSender {
        &self.sender
    }

    /// 현재 subscriber 수를 반환한다.
    pub fn subscriber_count(&self) -> usize {
        self.sender.receiver_count()
    }
}

impl std::fmt::Debug for Stream {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Stream")
            .field("id", &self.id)
            .field("tracks", &self.tracks.len())
            .field("subscribers", &self.subscriber_count())
            .finish()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::CodecType;
    use bytes::Bytes;

    fn test_tracks() -> Vec<TrackInfo> {
        vec![
            TrackInfo {
                track_id: 0,
                codec: CodecType::H264,
                clock_rate: 90000,
                width: Some(1920),
                height: Some(1080),
                sample_rate: None,
                channels: None,
                extra_data: None,
            },
            TrackInfo {
                track_id: 1,
                codec: CodecType::AAC,
                clock_rate: 48000,
                width: None,
                height: None,
                sample_rate: Some(48000),
                channels: Some(2),
                extra_data: None,
            },
        ]
    }

    fn test_unit(pts: u64) -> MediaUnit {
        MediaUnit {
            pts,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: pts == 0,
            payload: Bytes::from(vec![0u8; 128]),
        }
    }

    #[test]
    fn test_stream_creation() {
        let stream = Stream::new(StreamId("test".to_string()), test_tracks());
        assert_eq!(stream.id().0, "test");
        assert_eq!(stream.track_info().len(), 2);
        assert_eq!(stream.subscriber_count(), 0);
    }

    #[tokio::test]
    async fn test_single_subscriber() {
        let stream = Stream::new(StreamId("cam-01".to_string()), test_tracks());
        let mut rx = stream.subscribe();

        stream.publish(test_unit(0));
        stream.publish(test_unit(3000));

        let unit1 = rx.recv().await.expect("recv failed");
        assert_eq!(unit1.pts, 0);
        assert!(unit1.keyframe);

        let unit2 = rx.recv().await.expect("recv failed");
        assert_eq!(unit2.pts, 3000);
        assert!(!unit2.keyframe);
    }

    #[tokio::test]
    async fn test_multiple_subscribers() {
        let stream = Stream::new(StreamId("cam-02".to_string()), test_tracks());

        let mut rx1 = stream.subscribe();
        let mut rx2 = stream.subscribe();
        let mut rx3 = stream.subscribe();

        assert_eq!(stream.subscriber_count(), 3);

        stream.publish(test_unit(0));

        let u1 = rx1.recv().await.expect("rx1 recv failed");
        let u2 = rx2.recv().await.expect("rx2 recv failed");
        let u3 = rx3.recv().await.expect("rx3 recv failed");

        // 모든 subscriber가 동일 데이터 수신
        assert_eq!(u1.pts, 0);
        assert_eq!(u2.pts, 0);
        assert_eq!(u3.pts, 0);

        // Arc 참조 카운팅으로 zero-copy 확인 (동일 포인터)
        assert!(Arc::ptr_eq(&u1, &u2));
        assert!(Arc::ptr_eq(&u2, &u3));
    }

    #[tokio::test]
    async fn test_publish_without_subscribers() {
        let stream = Stream::new(StreamId("no-sub".to_string()), test_tracks());
        // subscriber가 없어도 panic하지 않아야 함
        stream.publish(test_unit(0));
        stream.publish(test_unit(3000));
        assert_eq!(stream.subscriber_count(), 0);
    }

    #[tokio::test]
    async fn test_high_throughput() {
        let stream = Stream::with_capacity(
            StreamId("bench".to_string()),
            test_tracks(),
            1024,
        );
        let mut rx = stream.subscribe();

        let count = 1000;
        for i in 0..count {
            stream.publish(test_unit(i * 3000));
        }

        for i in 0..count {
            let unit = rx.recv().await.expect("recv failed");
            assert_eq!(unit.pts, i * 3000);
        }
    }

    #[test]
    fn test_stream_debug() {
        let stream = Stream::new(StreamId("debug-test".to_string()), test_tracks());
        let debug = format!("{:?}", stream);
        assert!(debug.contains("debug-test"));
        assert!(debug.contains("tracks: 2"));
    }
}

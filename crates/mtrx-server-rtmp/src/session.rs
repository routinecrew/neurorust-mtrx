//! RTMP session management
//!
//! Publisher session: Connect -> CreateStream -> Publish
//! Reader session: Connect -> CreateStream -> Play

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

use bytes::Bytes;
use tokio::sync::RwLock;

use mtrx_core::{CodecType, PathRegistry, StreamReceiver, StreamSender, TrackInfo};

use crate::rtmp::{self, Amf0Value};

/// Global connection counter for generating collision-resistant session IDs.
static CONNECTION_COUNTER: AtomicU64 = AtomicU64::new(0);

/// Session role
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionRole {
    /// Stream publisher (RTMP publish command)
    Publisher,
    /// Stream reader (RTMP play command)
    Reader,
}

/// Session state in the RTMP lifecycle.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionState {
    /// Handshake in progress
    Handshake,
    /// Connected (connect command completed)
    Connected,
    /// Stream created (createStream completed)
    StreamCreated,
    /// Actively publishing or playing
    Active,
}

/// An RTMP session representing a single client connection.
pub struct RtmpSession {
    /// Session unique ID
    pub id: String,
    /// Session role (Publisher/Reader)
    pub role: SessionRole,
    /// Current state
    pub state: SessionState,
    /// Stream path (e.g., "live/stream1")
    pub path: String,
    /// Track information for this session
    pub tracks: Vec<TrackInfo>,
    /// Publisher: data send channel
    pub sender: Option<StreamSender>,
    /// Reader: data receive channel
    pub receiver: Option<StreamReceiver>,
    /// RTMP message stream ID assigned by createStream
    pub message_stream_id: u32,
    /// Current chunk size for receiving
    pub chunk_size: u32,
    /// Stored video sequence header (AVC decoder configuration)
    pub video_seq_header: Option<Bytes>,
    /// Stored audio sequence header (AAC audio specific config)
    pub audio_seq_header: Option<Bytes>,
    /// Detected video codec from incoming FLV tags (None until first video frame)
    pub detected_video_codec: Option<CodecType>,
    /// Detected audio codec (None until first audio frame)
    pub detected_audio_codec: Option<CodecType>,
    /// onMetaData from publisher (extracted from @setDataFrame)
    pub metadata: Option<HashMap<String, Amf0Value>>,
    /// Raw onMetaData message bytes for forwarding to readers
    pub metadata_raw: Option<Bytes>,
}

impl RtmpSession {
    /// Create a new RTMP session.
    pub fn new(id: String, role: SessionRole, path: String) -> Self {
        Self {
            id,
            role,
            state: SessionState::Handshake,
            path,
            tracks: Vec::new(),
            sender: None,
            receiver: None,
            message_stream_id: 1,
            chunk_size: crate::rtmp::DEFAULT_CHUNK_SIZE,
            video_seq_header: None,
            audio_seq_header: None,
            detected_video_codec: None,
            detected_audio_codec: None,
            metadata: None,
            metadata_raw: None,
        }
    }

    /// Generate a unique session ID using timestamp XOR counter.
    ///
    /// Combines nanosecond timestamp with an atomic counter to avoid
    /// collisions under high connection rates.
    pub fn generate_id() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos() as u64)
            .unwrap_or(0);
        let count = CONNECTION_COUNTER.fetch_add(1, Ordering::Relaxed);
        let id = ts ^ count.wrapping_mul(0x517CC1B727220A95); // mixing constant
        format!("{:016X}", id)
    }

    /// Set the stream path (from connect or publish/play command).
    pub fn set_path(&mut self, path: String) {
        self.path = path;
    }

    /// Set track information for this session.
    pub fn set_tracks(&mut self, tracks: Vec<TrackInfo>) {
        self.tracks = tracks;
    }

    /// Build track info from detected codecs and metadata.
    ///
    /// Called before `publish()` if codecs have been detected from
    /// incoming FLV tags or onMetaData.
    pub fn build_tracks_from_detection(&mut self) {
        let mut tracks = Vec::new();

        let video_codec = self.detected_video_codec.clone().unwrap_or(CodecType::H264);
        let (width, height) = self.resolution_from_metadata();

        tracks.push(TrackInfo {
            track_id: 0,
            codec: video_codec,
            clock_rate: 90000,
            width,
            height,
            sample_rate: None,
            channels: None,
            extra_data: None,
        });

        let audio_codec = self.detected_audio_codec.clone().unwrap_or(CodecType::AAC);
        tracks.push(TrackInfo {
            track_id: 1,
            codec: audio_codec,
            clock_rate: 44100,
            width: None,
            height: None,
            sample_rate: Some(44100),
            channels: Some(2),
            extra_data: None,
        });

        self.tracks = tracks;
    }

    /// Extract resolution from stored metadata, if available.
    fn resolution_from_metadata(&self) -> (Option<u32>, Option<u32>) {
        if let Some(ref meta) = self.metadata {
            let width = meta.get("width").and_then(|v| v.as_number()).map(|n| n as u32);
            let height = meta.get("height").and_then(|v| v.as_number()).map(|n| n as u32);
            if width.is_some() || height.is_some() {
                return (width, height);
            }
        }
        (Some(1920), Some(1080))
    }

    /// Store onMetaData from a parsed AMF0 data message.
    ///
    /// Extracts known keys (width, height, framerate, videocodecid, etc.)
    /// into the metadata map. Also detects codec from `videocodecid` if
    /// not already detected from FLV tags.
    pub fn store_metadata(&mut self, values: &[Amf0Value], raw_bytes: Bytes) {
        let mut meta = HashMap::new();

        // The metadata object can be at different positions:
        // [@setDataFrame, onMetaData, {object}] or [onMetaData, {object}]
        let obj = values.iter().find(|v| v.as_object().is_some());

        if let Some(obj) = obj {
            if let Some(pairs) = obj.as_object() {
                for (key, val) in pairs {
                    meta.insert(key.clone(), val.clone());
                }
            }
        }

        // Detect codec from videocodecid if not already detected
        if self.detected_video_codec.is_none() {
            if let Some(codec_val) = meta.get("videocodecid") {
                match codec_val {
                    Amf0Value::Number(n) => {
                        let id = *n as u8;
                        if id == rtmp::FLV_VIDEO_CODEC_AVC {
                            self.detected_video_codec = Some(CodecType::H264);
                        }
                    }
                    Amf0Value::String(s) => {
                        match s.as_str() {
                            "avc1" | "h264" => {
                                self.detected_video_codec = Some(CodecType::H264);
                            }
                            "hvc1" | "h265" | "hevc" => {
                                self.detected_video_codec = Some(CodecType::H265);
                            }
                            "vp09" | "vp9" => {
                                self.detected_video_codec = Some(CodecType::VP9);
                            }
                            "av01" | "av1" => {
                                self.detected_video_codec = Some(CodecType::AV1);
                            }
                            _ => {}
                        }
                    }
                    _ => {}
                }
            }
        }

        self.metadata = Some(meta);
        self.metadata_raw = Some(raw_bytes);
    }

    /// Register as a publisher with the PathRegistry.
    pub async fn publish(&mut self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        if self.tracks.is_empty() {
            self.build_tracks_from_detection();
        }

        let sender = registry.publish(&self.path, self.tracks.clone()).await?;
        self.sender = Some(sender);
        self.state = SessionState::Active;

        tracing::info!(session_id = %self.id, path = %self.path, "RTMP publisher started");
        Ok(())
    }

    /// Subscribe to a stream via the PathRegistry.
    pub async fn subscribe(&mut self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let (receiver, tracks) = registry.subscribe(&self.path).await?;
        self.receiver = Some(receiver);
        self.tracks = tracks;
        self.state = SessionState::Active;

        tracing::info!(session_id = %self.id, path = %self.path, "RTMP reader started");
        Ok(())
    }

    /// Unpublish from the PathRegistry.
    pub async fn unpublish(&self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        registry.unpublish(&self.path).await?;
        tracing::info!(session_id = %self.id, path = %self.path, "RTMP publisher stopped");
        Ok(())
    }
}

/// Manages all active RTMP sessions.
pub struct SessionManager {
    sessions: RwLock<HashMap<String, RtmpSession>>,
}

impl Default for SessionManager {
    fn default() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
        }
    }
}

impl SessionManager {
    /// Create a new session manager.
    pub fn new() -> Self {
        Self::default()
    }

    /// Create and register a new session.
    pub async fn create(&self, role: SessionRole, path: String) -> String {
        let id = RtmpSession::generate_id();
        let session = RtmpSession::new(id.clone(), role, path);
        self.sessions.write().await.insert(id.clone(), session);
        id
    }

    /// Check if a session exists.
    pub async fn contains(&self, session_id: &str) -> bool {
        self.sessions.read().await.contains_key(session_id)
    }

    /// Execute a mutable operation on a session.
    pub async fn with_session<F, R>(&self, session_id: &str, f: F) -> anyhow::Result<R>
    where
        F: FnOnce(&mut RtmpSession) -> R,
    {
        let mut sessions = self.sessions.write().await;
        let session = sessions
            .get_mut(session_id)
            .ok_or_else(|| anyhow::anyhow!("RTMP session not found: {}", session_id))?;
        Ok(f(session))
    }

    /// Remove a session.
    pub async fn remove(&self, session_id: &str) -> Option<RtmpSession> {
        self.sessions.write().await.remove(session_id)
    }

    /// Get the number of active sessions.
    pub async fn count(&self) -> usize {
        self.sessions.read().await.len()
    }

    /// Find sequence headers from any publisher session on the given path.
    pub async fn find_seq_headers(&self, path: &str) -> (Option<Bytes>, Option<Bytes>) {
        let sessions = self.sessions.read().await;
        for session in sessions.values() {
            if session.role == SessionRole::Publisher && session.path == path {
                return (
                    session.video_seq_header.clone(),
                    session.audio_seq_header.clone(),
                );
            }
        }
        (None, None)
    }

    /// Find raw onMetaData bytes from a publisher on the given path.
    pub async fn find_metadata_raw(&self, path: &str) -> Option<Bytes> {
        let sessions = self.sessions.read().await;
        for session in sessions.values() {
            if session.role == SessionRole::Publisher && session.path == path {
                return session.metadata_raw.clone();
            }
        }
        None
    }

    /// Acquire write lock on sessions map (needed for async operations in server.rs).
    pub async fn sessions_write(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, HashMap<String, RtmpSession>> {
        self.sessions.write().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_tracks() -> Vec<TrackInfo> {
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
                clock_rate: 44100,
                width: None,
                height: None,
                sample_rate: Some(44100),
                channels: Some(2),
                extra_data: None,
            },
        ]
    }

    #[test]
    fn test_session_initial_state() {
        let session = RtmpSession::new(
            "test-session".to_string(),
            SessionRole::Publisher,
            "live/stream1".to_string(),
        );
        assert_eq!(session.state, SessionState::Handshake);
        assert_eq!(session.role, SessionRole::Publisher);
        assert_eq!(session.path, "live/stream1");
        assert!(session.sender.is_none());
        assert!(session.receiver.is_none());
        assert_eq!(session.chunk_size, crate::rtmp::DEFAULT_CHUNK_SIZE);
        assert!(session.detected_video_codec.is_none());
        assert!(session.detected_audio_codec.is_none());
        assert!(session.metadata.is_none());
    }

    #[test]
    fn test_session_generate_id() {
        let id1 = RtmpSession::generate_id();
        let id2 = RtmpSession::generate_id();
        assert!(!id1.is_empty());
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_session_generate_id_no_collision() {
        // Generate many IDs rapidly and verify no collisions
        let mut ids = std::collections::HashSet::new();
        for _ in 0..1000 {
            let id = RtmpSession::generate_id();
            assert!(ids.insert(id), "collision detected");
        }
    }

    #[test]
    fn test_session_set_path() {
        let mut session = RtmpSession::new(
            "s1".to_string(),
            SessionRole::Reader,
            String::new(),
        );
        session.set_path("live/cam-01".to_string());
        assert_eq!(session.path, "live/cam-01");
    }

    #[test]
    fn test_session_set_tracks() {
        let mut session = RtmpSession::new(
            "s1".to_string(),
            SessionRole::Publisher,
            "test".to_string(),
        );
        let tracks = make_tracks();
        session.set_tracks(tracks);
        assert_eq!(session.tracks.len(), 2);
        assert_eq!(session.tracks[0].codec, CodecType::H264);
        assert_eq!(session.tracks[1].codec, CodecType::AAC);
    }

    #[test]
    fn test_build_tracks_from_detection_default() {
        let mut session = RtmpSession::new(
            "s1".to_string(),
            SessionRole::Publisher,
            "test".to_string(),
        );
        session.build_tracks_from_detection();
        assert_eq!(session.tracks.len(), 2);
        assert_eq!(session.tracks[0].codec, CodecType::H264); // default
        assert_eq!(session.tracks[1].codec, CodecType::AAC); // default
    }

    #[test]
    fn test_build_tracks_from_detection_hevc() {
        let mut session = RtmpSession::new(
            "s1".to_string(),
            SessionRole::Publisher,
            "test".to_string(),
        );
        session.detected_video_codec = Some(CodecType::H265);
        session.build_tracks_from_detection();
        assert_eq!(session.tracks[0].codec, CodecType::H265);
    }

    #[test]
    fn test_build_tracks_with_metadata_resolution() {
        let mut session = RtmpSession::new(
            "s1".to_string(),
            SessionRole::Publisher,
            "test".to_string(),
        );
        let mut meta = HashMap::new();
        meta.insert("width".to_string(), Amf0Value::Number(3840.0));
        meta.insert("height".to_string(), Amf0Value::Number(2160.0));
        session.metadata = Some(meta);

        session.build_tracks_from_detection();
        assert_eq!(session.tracks[0].width, Some(3840));
        assert_eq!(session.tracks[0].height, Some(2160));
    }

    #[test]
    fn test_store_metadata_extracts_values() {
        let mut session = RtmpSession::new(
            "s1".to_string(),
            SessionRole::Publisher,
            "test".to_string(),
        );

        let values = vec![
            Amf0Value::String("@setDataFrame".to_string()),
            Amf0Value::String("onMetaData".to_string()),
            Amf0Value::Object(vec![
                ("width".to_string(), Amf0Value::Number(1920.0)),
                ("height".to_string(), Amf0Value::Number(1080.0)),
                ("videocodecid".to_string(), Amf0Value::Number(7.0)),
                ("framerate".to_string(), Amf0Value::Number(30.0)),
            ]),
        ];

        session.store_metadata(&values, Bytes::new());
        assert!(session.metadata.is_some());
        let meta = session.metadata.as_ref().expect("metadata");
        assert_eq!(
            meta.get("width").and_then(|v| v.as_number()),
            Some(1920.0)
        );
        assert_eq!(session.detected_video_codec, Some(CodecType::H264));
    }

    #[test]
    fn test_store_metadata_detects_hevc_string() {
        let mut session = RtmpSession::new(
            "s1".to_string(),
            SessionRole::Publisher,
            "test".to_string(),
        );

        let values = vec![
            Amf0Value::String("onMetaData".to_string()),
            Amf0Value::Object(vec![
                ("videocodecid".to_string(), Amf0Value::String("hvc1".to_string())),
            ]),
        ];

        session.store_metadata(&values, Bytes::new());
        assert_eq!(session.detected_video_codec, Some(CodecType::H265));
    }

    #[test]
    fn test_store_metadata_does_not_override_detected_codec() {
        let mut session = RtmpSession::new(
            "s1".to_string(),
            SessionRole::Publisher,
            "test".to_string(),
        );
        // Pre-detected from FLV tag
        session.detected_video_codec = Some(CodecType::H265);

        let values = vec![
            Amf0Value::String("onMetaData".to_string()),
            Amf0Value::Object(vec![
                ("videocodecid".to_string(), Amf0Value::Number(7.0)),
            ]),
        ];

        session.store_metadata(&values, Bytes::new());
        // Should NOT override to H264
        assert_eq!(session.detected_video_codec, Some(CodecType::H265));
    }

    #[tokio::test]
    async fn test_session_manager_create_and_remove() {
        let mgr = SessionManager::new();

        let id = mgr.create(SessionRole::Reader, "cam-01".to_string()).await;
        assert!(mgr.contains(&id).await);
        assert_eq!(mgr.count().await, 1);

        let removed = mgr.remove(&id).await;
        assert!(removed.is_some());
        assert!(!mgr.contains(&id).await);
        assert_eq!(mgr.count().await, 0);
    }

    #[tokio::test]
    async fn test_session_manager_with_session() {
        let mgr = SessionManager::new();
        let id = mgr.create(SessionRole::Publisher, "test".to_string()).await;

        let path = mgr
            .with_session(&id, |s| s.path.clone())
            .await
            .expect("session should exist");
        assert_eq!(path, "test");
    }

    #[tokio::test]
    async fn test_session_manager_with_session_not_found() {
        let mgr = SessionManager::new();
        let result = mgr.with_session("nonexistent", |_| ()).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_session_publish() {
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        let mut session = RtmpSession::new(
            "pub-test".to_string(),
            SessionRole::Publisher,
            "cam-01".to_string(),
        );
        session.set_tracks(make_tracks());

        session
            .publish(&(registry.clone() as Arc<dyn PathRegistry>))
            .await
            .expect("publish ok");
        assert_eq!(session.state, SessionState::Active);
        assert!(session.sender.is_some());

        session
            .unpublish(&(registry as Arc<dyn PathRegistry>))
            .await
            .expect("unpublish ok");
    }

    #[tokio::test]
    async fn test_session_subscribe() {
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        let mut session = RtmpSession::new(
            "sub-test".to_string(),
            SessionRole::Reader,
            "cam-01".to_string(),
        );

        session
            .subscribe(&(registry as Arc<dyn PathRegistry>))
            .await
            .expect("subscribe ok");
        assert_eq!(session.state, SessionState::Active);
        assert!(session.receiver.is_some());
        assert!(!session.tracks.is_empty());
    }

    #[test]
    fn test_session_seq_headers_initially_none() {
        let session = RtmpSession::new(
            "test-seq".to_string(),
            SessionRole::Publisher,
            "live/stream1".to_string(),
        );
        assert!(session.video_seq_header.is_none());
        assert!(session.audio_seq_header.is_none());
    }

    #[test]
    fn test_session_seq_headers_can_be_set() {
        let mut session = RtmpSession::new(
            "test-seq-set".to_string(),
            SessionRole::Publisher,
            "live/stream1".to_string(),
        );
        let video_data = Bytes::from_static(&[0x17, 0x00, 0x00, 0x00, 0x00]);
        let audio_data = Bytes::from_static(&[0xAF, 0x00, 0x12, 0x10]);
        session.video_seq_header = Some(video_data.clone());
        session.audio_seq_header = Some(audio_data.clone());
        assert_eq!(session.video_seq_header.as_ref().map(|b| b.len()), Some(5));
        assert_eq!(session.audio_seq_header.as_ref().map(|b| b.len()), Some(4));
    }

    #[tokio::test]
    async fn test_find_seq_headers_returns_publisher_headers() {
        let mgr = SessionManager::new();
        let id = mgr.create(SessionRole::Publisher, "live/cam".to_string()).await;
        let video_data = Bytes::from_static(&[0x17, 0x00, 0x00, 0x00, 0x00]);
        let audio_data = Bytes::from_static(&[0xAF, 0x00, 0x12, 0x10]);
        mgr.with_session(&id, |s| {
            s.video_seq_header = Some(video_data.clone());
            s.audio_seq_header = Some(audio_data.clone());
        })
        .await
        .expect("session should exist");

        let (video, audio) = mgr.find_seq_headers("live/cam").await;
        assert!(video.is_some());
        assert!(audio.is_some());
        assert_eq!(video.as_ref().map(|b| b.len()), Some(5));
        assert_eq!(audio.as_ref().map(|b| b.len()), Some(4));
    }

    #[tokio::test]
    async fn test_find_seq_headers_returns_none_for_unknown_path() {
        let mgr = SessionManager::new();
        let _id = mgr.create(SessionRole::Publisher, "live/cam".to_string()).await;
        let (video, audio) = mgr.find_seq_headers("live/unknown").await;
        assert!(video.is_none());
        assert!(audio.is_none());
    }

    #[tokio::test]
    async fn test_find_seq_headers_ignores_reader_sessions() {
        let mgr = SessionManager::new();
        let id = mgr.create(SessionRole::Reader, "live/cam".to_string()).await;
        mgr.with_session(&id, |s| {
            s.video_seq_header = Some(Bytes::from_static(&[0x17]));
        })
        .await
        .expect("session should exist");

        let (video, audio) = mgr.find_seq_headers("live/cam").await;
        assert!(video.is_none());
        assert!(audio.is_none());
    }

    #[tokio::test]
    async fn test_session_publish_default_tracks() {
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        let mut session = RtmpSession::new(
            "pub-default".to_string(),
            SessionRole::Publisher,
            "stream1".to_string(),
        );
        // No tracks set — should use defaults
        assert!(session.tracks.is_empty());

        session
            .publish(&(registry.clone() as Arc<dyn PathRegistry>))
            .await
            .expect("publish ok");

        assert_eq!(session.tracks.len(), 2);
        assert_eq!(session.tracks[0].codec, CodecType::H264);
        assert_eq!(session.tracks[1].codec, CodecType::AAC);
    }

    #[tokio::test]
    async fn test_find_metadata_raw() {
        let mgr = SessionManager::new();
        let id = mgr.create(SessionRole::Publisher, "live/cam".to_string()).await;
        let raw = Bytes::from_static(&[0x01, 0x02, 0x03]);
        mgr.with_session(&id, |s| {
            s.metadata_raw = Some(raw.clone());
        })
        .await
        .expect("session");

        let found = mgr.find_metadata_raw("live/cam").await;
        assert!(found.is_some());
        assert_eq!(found.as_ref().map(|b| b.len()), Some(3));
    }

    #[tokio::test]
    async fn test_find_metadata_raw_returns_none() {
        let mgr = SessionManager::new();
        let found = mgr.find_metadata_raw("live/nonexistent").await;
        assert!(found.is_none());
    }
}

//! RTSP 세션 관리
//!
//! Publisher 세션: ANNOUNCE → SETUP → RECORD
//! Reader 세션: DESCRIBE → SETUP → PLAY

use std::collections::HashMap;
use std::net::IpAddr;
use std::sync::Arc;
use std::time::Instant;

use tokio::net::UdpSocket;
use tokio::sync::RwLock;

use crate::contracts::{CodecType, MediaUnit, PathRegistry, StreamReceiver, StreamSender, TrackInfo};
use crate::rtp::{H264Depacketizer, H264Packetizer, H265Depacketizer, H265Packetizer, RtpPacket};

/// 세션 역할
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionRole {
    /// 스트림을 발행하는 Publisher (ANNOUNCE → SETUP → RECORD)
    Publisher,
    /// 스트림을 구독하는 Reader (DESCRIBE → SETUP → PLAY)
    Reader,
}

/// 세션 상태
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionState {
    /// 초기 상태 (ANNOUNCE/DESCRIBE 완료)
    Init,
    /// SETUP 완료, 트랙 구성됨
    Ready,
    /// PLAY/RECORD 진행 중
    Playing,
}

/// Transport mode for a track
#[derive(Clone, Debug)]
pub enum TrackTransportMode {
    /// RTP/RTCP over TCP interleaved
    TcpInterleaved {
        rtp_channel: u8,
        rtcp_channel: u8,
    },
    /// RTP/RTCP over UDP unicast
    UdpUnicast {
        client_addr: IpAddr,
        client_rtp_port: u16,
        client_rtcp_port: u16,
        server_rtp_socket: Arc<UdpSocket>,
        server_rtcp_socket: Arc<UdpSocket>,
        server_rtp_port: u16,
        server_rtcp_port: u16,
    },
}

/// Per-track transport mapping
#[derive(Clone, Debug)]
pub struct TrackChannel {
    /// Track ID
    pub track_id: u8,
    /// RTP channel number (for TCP interleaved, used as lookup key)
    pub rtp_channel: u8,
    /// RTCP channel number (for TCP interleaved)
    pub rtcp_channel: u8,
    /// Transport mode for this track
    pub transport: TrackTransportMode,
}

/// Codec-generic RTP depacketizer
pub enum VideoDepacketizer {
    H264(H264Depacketizer),
    H265(H265Depacketizer),
}

impl VideoDepacketizer {
    /// Create a depacketizer for the given codec
    pub fn for_codec(codec: &CodecType) -> Option<Self> {
        match codec {
            CodecType::H264 => Some(Self::H264(H264Depacketizer::new())),
            CodecType::H265 => Some(Self::H265(H265Depacketizer::new())),
            _ => None,
        }
    }

    /// Depacketize an RTP payload into NAL units
    pub fn depacketize(&mut self, payload: &[u8]) -> anyhow::Result<Vec<bytes::Bytes>> {
        match self {
            Self::H264(d) => d.depacketize(payload),
            Self::H265(d) => d.depacketize(payload),
        }
    }
}

/// Codec-generic RTP packetizer
pub enum VideoPacketizer {
    H264(H264Packetizer),
    H265(H265Packetizer),
}

impl VideoPacketizer {
    /// Create a packetizer for the given codec
    pub fn for_codec(codec: &CodecType, ssrc: u32, payload_type: u8) -> Option<Self> {
        match codec {
            CodecType::H264 => Some(Self::H264(H264Packetizer::new(ssrc, payload_type))),
            CodecType::H265 => Some(Self::H265(H265Packetizer::new(ssrc, payload_type))),
            _ => None,
        }
    }

    /// Packetize a MediaUnit into RTP packets
    pub fn packetize(&mut self, unit: &MediaUnit) -> Vec<RtpPacket> {
        match self {
            Self::H264(p) => p.packetize(unit),
            Self::H265(p) => p.packetize(unit),
        }
    }
}

/// RTSP 세션
pub struct Session {
    /// 세션 고유 ID
    pub id: String,
    /// 세션 역할 (Publisher/Reader)
    pub role: SessionRole,
    /// 현재 상태
    pub state: SessionState,
    /// 스트림 경로 (e.g., "cam-01")
    pub path: String,
    /// 트랙 정보 목록
    pub tracks: Vec<TrackInfo>,
    /// 트랙별 채널 매핑
    pub channels: Vec<TrackChannel>,
    /// Publisher용: 데이터 전송 채널
    pub sender: Option<StreamSender>,
    /// Reader용: 데이터 수신 채널
    pub receiver: Option<StreamReceiver>,
    /// Publisher: per-track RTP depacketizers (video codecs)
    pub depacketizers: HashMap<u8, VideoDepacketizer>,
    /// Reader: per-track RTP packetizers (video codecs)
    pub packetizers: HashMap<u8, VideoPacketizer>,
    /// 다음 할당할 interleaved 채널 번호
    next_channel: u8,
    /// Last activity timestamp for timeout tracking
    pub last_activity: Instant,
}

impl Session {
    /// 새 세션 생성
    pub fn new(id: String, role: SessionRole, path: String) -> Self {
        Self {
            id,
            role,
            state: SessionState::Init,
            path,
            tracks: Vec::new(),
            channels: Vec::new(),
            sender: None,
            receiver: None,
            depacketizers: HashMap::new(),
            packetizers: HashMap::new(),
            next_channel: 0,
            last_activity: Instant::now(),
        }
    }

    /// 세션 ID 생성 (간단한 랜덤 hex)
    pub fn generate_id() -> String {
        use std::time::{SystemTime, UNIX_EPOCH};
        let ts = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0);
        format!("{:016X}", ts)
    }

    /// Update last activity timestamp (called on any client interaction)
    pub fn touch(&mut self) {
        self.last_activity = Instant::now();
    }

    /// Check if session has timed out
    pub fn is_timed_out(&self, timeout_secs: u64) -> bool {
        self.last_activity.elapsed().as_secs() > timeout_secs
    }

    /// SETUP: allocate TCP interleaved channels for a track
    ///
    /// Returns (rtp_channel, rtcp_channel)
    pub fn setup_track(&mut self, track_id: u8) -> (u8, u8) {
        let rtp_channel = self.next_channel;
        let rtcp_channel = self.next_channel + 1;
        self.next_channel += 2;

        self.channels.push(TrackChannel {
            track_id,
            rtp_channel,
            rtcp_channel,
            transport: TrackTransportMode::TcpInterleaved {
                rtp_channel,
                rtcp_channel,
            },
        });

        self.state = SessionState::Ready;
        (rtp_channel, rtcp_channel)
    }

    /// SETUP: allocate UDP unicast transport for a track
    ///
    /// Returns (server_rtp_port, server_rtcp_port)
    #[allow(clippy::too_many_arguments)]
    pub fn setup_track_udp(
        &mut self,
        track_id: u8,
        client_addr: IpAddr,
        client_rtp_port: u16,
        client_rtcp_port: u16,
        server_rtp_socket: Arc<UdpSocket>,
        server_rtcp_socket: Arc<UdpSocket>,
        server_rtp_port: u16,
        server_rtcp_port: u16,
    ) -> (u16, u16) {
        // Use sequential channel numbers as track identifiers (not used for actual transport)
        let rtp_channel = self.next_channel;
        let rtcp_channel = self.next_channel + 1;
        self.next_channel += 2;

        self.channels.push(TrackChannel {
            track_id,
            rtp_channel,
            rtcp_channel,
            transport: TrackTransportMode::UdpUnicast {
                client_addr,
                client_rtp_port,
                client_rtcp_port,
                server_rtp_socket,
                server_rtcp_socket,
                server_rtp_port,
                server_rtcp_port,
            },
        });

        self.state = SessionState::Ready;
        (server_rtp_port, server_rtcp_port)
    }

    /// Check if this session uses UDP transport for any track
    pub fn has_udp_transport(&self) -> bool {
        self.channels.iter().any(|c| matches!(c.transport, TrackTransportMode::UdpUnicast { .. }))
    }

    /// 채널 번호로 트랙 ID 조회
    pub fn track_for_channel(&self, channel: u8) -> Option<u8> {
        self.channels
            .iter()
            .find(|tc| tc.rtp_channel == channel)
            .map(|tc| tc.track_id)
    }

    /// Publisher용: 트랙 정보 설정 (ANNOUNCE에서 SDP 파싱 후)
    pub fn set_tracks(&mut self, tracks: Vec<TrackInfo>) {
        self.tracks = tracks;
    }

    /// Publisher: PathRegistry에 publish 등록
    pub async fn publish(&mut self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let sender = registry.publish(&self.path, self.tracks.clone()).await?;
        self.sender = Some(sender);
        self.state = SessionState::Playing;

        // Initialize depacketizer per video track
        for track in &self.tracks {
            if let Some(depkt) = VideoDepacketizer::for_codec(&track.codec) {
                self.depacketizers.insert(track.track_id, depkt);
            }
        }

        tracing::info!(session_id = %self.id, path = %self.path, "publisher started");
        Ok(())
    }

    /// Reader: PathRegistry에서 subscribe
    pub async fn subscribe(&mut self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let (receiver, tracks) = registry.subscribe(&self.path).await?;
        self.receiver = Some(receiver);
        self.tracks = tracks;
        self.state = SessionState::Playing;

        // Initialize packetizer per video track
        for track in &self.tracks {
            let pt = match track.codec {
                CodecType::H264 => 96,
                CodecType::H265 => 97,
                CodecType::VP8 => 98,
                CodecType::VP9 => 99,
                CodecType::AV1 => 100,
                _ => continue, // audio tracks don't need video packetizer
            };
            if let Some(pkt) = VideoPacketizer::for_codec(&track.codec, 1, pt) {
                self.packetizers.insert(track.track_id, pkt);
            }
        }

        tracing::info!(session_id = %self.id, path = %self.path, "reader started");
        Ok(())
    }

    /// Publisher: unpublish
    pub async fn unpublish(&self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        registry.unpublish(&self.path).await?;
        tracing::info!(session_id = %self.id, path = %self.path, "publisher stopped");
        Ok(())
    }
}

/// 세션 매니저 — 모든 활성 세션을 관리
pub struct SessionManager {
    sessions: RwLock<HashMap<String, Session>>,
}

impl Default for SessionManager {
    fn default() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
        }
    }
}

impl SessionManager {
    /// 새 세션 매니저 생성
    pub fn new() -> Self {
        Self::default()
    }

    /// 세션 생성 및 등록
    pub async fn create(&self, role: SessionRole, path: String) -> String {
        let id = Session::generate_id();
        let session = Session::new(id.clone(), role, path);
        self.sessions.write().await.insert(id.clone(), session);
        id
    }

    /// 세션 조회 (읽기 전용)
    pub async fn contains(&self, session_id: &str) -> bool {
        self.sessions.read().await.contains_key(session_id)
    }

    /// 세션에 대해 mutable 작업 수행
    pub async fn with_session<F, R>(&self, session_id: &str, f: F) -> anyhow::Result<R>
    where
        F: FnOnce(&mut Session) -> R,
    {
        let mut sessions = self.sessions.write().await;
        let session = sessions
            .get_mut(session_id)
            .ok_or_else(|| anyhow::anyhow!("session not found: {}", session_id))?;
        Ok(f(session))
    }

    /// 세션 제거
    pub async fn remove(&self, session_id: &str) -> Option<Session> {
        self.sessions.write().await.remove(session_id)
    }

    /// 활성 세션 수
    pub async fn count(&self) -> usize {
        self.sessions.read().await.len()
    }

    /// Remove all sessions that have timed out
    pub async fn cleanup_expired(&self, timeout_secs: u64) -> Vec<Session> {
        let mut sessions = self.sessions.write().await;
        let expired_ids: Vec<String> = sessions
            .iter()
            .filter(|(_, s)| s.is_timed_out(timeout_secs))
            .map(|(id, _)| id.clone())
            .collect();

        let mut expired = Vec::new();
        for id in expired_ids {
            if let Some(session) = sessions.remove(&id) {
                tracing::info!(session_id = %session.id, "session timed out");
                expired.push(session);
            }
        }
        expired
    }

    /// 세션 맵에 대한 쓰기 잠금 획득 (server.rs에서 async 작업 시 필요)
    pub async fn sessions_write(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, HashMap<String, Session>> {
        self.sessions.write().await
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::CodecType;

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
    fn test_session_setup_track() {
        let mut session = Session::new(
            "test-session".to_string(),
            SessionRole::Reader,
            "cam-01".to_string(),
        );

        let (rtp0, rtcp0) = session.setup_track(0);
        assert_eq!(rtp0, 0);
        assert_eq!(rtcp0, 1);

        let (rtp1, rtcp1) = session.setup_track(1);
        assert_eq!(rtp1, 2);
        assert_eq!(rtcp1, 3);

        assert_eq!(session.state, SessionState::Ready);
    }

    #[test]
    fn test_session_track_for_channel() {
        let mut session = Session::new(
            "test".to_string(),
            SessionRole::Reader,
            "test".to_string(),
        );
        session.setup_track(0);
        session.setup_track(1);

        assert_eq!(session.track_for_channel(0), Some(0));
        assert_eq!(session.track_for_channel(2), Some(1));
        assert_eq!(session.track_for_channel(5), None);
    }

    #[test]
    fn test_session_set_tracks() {
        let mut session = Session::new(
            "test".to_string(),
            SessionRole::Publisher,
            "cam-01".to_string(),
        );
        let tracks = make_tracks();
        session.set_tracks(tracks.clone());
        assert_eq!(session.tracks.len(), 2);
        assert_eq!(session.tracks[0].codec, CodecType::H264);
        assert_eq!(session.tracks[1].codec, CodecType::AAC);
    }

    #[test]
    fn test_session_generate_id() {
        let id1 = Session::generate_id();
        let id2 = Session::generate_id();
        assert!(!id1.is_empty());
        assert_ne!(id1, id2);
    }

    #[test]
    fn test_session_initial_state() {
        let session = Session::new(
            "s1".to_string(),
            SessionRole::Publisher,
            "path".to_string(),
        );
        assert_eq!(session.state, SessionState::Init);
        assert_eq!(session.role, SessionRole::Publisher);
        assert!(session.sender.is_none());
        assert!(session.receiver.is_none());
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
        let id = mgr
            .create(SessionRole::Publisher, "test".to_string())
            .await;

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
    async fn test_session_publish_and_unpublish() {
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        let mut session = Session::new(
            "pub-test".to_string(),
            SessionRole::Publisher,
            "cam-01".to_string(),
        );
        session.set_tracks(make_tracks());

        session.publish(&(registry.clone() as Arc<dyn PathRegistry>)).await.expect("publish ok");
        assert_eq!(session.state, SessionState::Playing);
        assert!(session.sender.is_some());
        assert!(session.depacketizers.contains_key(&0)); // H264 track

        session
            .unpublish(&(registry as Arc<dyn PathRegistry>))
            .await
            .expect("unpublish ok");
    }

    #[tokio::test]
    async fn test_session_subscribe() {
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        let mut session = Session::new(
            "sub-test".to_string(),
            SessionRole::Reader,
            "cam-01".to_string(),
        );

        session.subscribe(&(registry as Arc<dyn PathRegistry>)).await.expect("subscribe ok");
        assert_eq!(session.state, SessionState::Playing);
        assert!(session.receiver.is_some());
        assert!(!session.tracks.is_empty());
    }
}

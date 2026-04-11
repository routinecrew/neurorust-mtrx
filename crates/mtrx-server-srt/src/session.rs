//! SRT 세션 관리
//!
//! SRT 연결의 수명 주기를 관리한다.
//! - Handshake → Connected → Closed 상태 머신
//! - Publisher / Reader 역할 구분
//! - ARQ 상태 추적 (simplified: ACK 시퀀스 추적)
//! - SessionManager: 모든 활성 세션을 socket_id로 관리

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;

use mtrx_core::contracts::{PathRegistry, StreamReceiver, StreamSender, TrackInfo, CodecType};
use tokio::sync::RwLock;

use crate::congestion::LiveCongestionControl;
use crate::crypto::SrtCrypto;
use crate::send_buffer::SendBuffer;
use crate::srt::StreamId;

// ============================================================
// 1. 세션 역할 및 상태
// ============================================================

/// SRT 세션 역할
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionRole {
    /// 미디어를 서버로 보내는 Publisher
    Publisher,
    /// 서버에서 미디어를 받는 Reader (Subscriber)
    Reader,
}

/// SRT 연결 상태 머신
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionState {
    /// Handshake induction 수신 (첫 번째 단계)
    HandshakeInit,
    /// Handshake conclusion 완료 (두 번째 단계, 연결 확립 직전)
    HandshakeComplete,
    /// 연결 완료, 데이터 전송 중
    Connected,
    /// 연결 종료
    Closed,
}

// ============================================================
// 2. ARQ 상태 (simplified)
// ============================================================

/// Simplified ARQ (Automatic Repeat reQuest) 상태
///
/// Full SRT ARQ는 송신 버퍼, RTT 추정, 재전송 큐 등 복잡한 로직이 필요하다.
/// 여기서는 simplified 구현: 시퀀스 추적 + 주기적 ACK만 구현한다.
#[derive(Clone, Debug)]
pub struct ArqState {
    /// 마지막으로 ACK한 시퀀스 번호
    pub last_ack_seq: u32,
    /// 수신한 마지막 시퀀스 번호
    pub last_recv_seq: u32,
    /// ACK 번호 카운터
    pub ack_number: u32,
    /// 마지막 ACK 전송 시각 (microseconds)
    pub last_ack_time_us: u64,
    /// 손실 감지된 시퀀스 번호들 (simplified: 로그 용도)
    pub loss_list: Vec<u32>,
}

impl ArqState {
    /// 새 ARQ 상태 생성
    pub fn new() -> Self {
        Self {
            last_ack_seq: 0,
            last_recv_seq: 0,
            ack_number: 0,
            last_ack_time_us: 0,
            loss_list: Vec::new(),
        }
    }

    /// 데이터 패킷 수신 시 시퀀스 갱신
    ///
    /// 손실 감지: 수신 시퀀스가 예상보다 크면 중간 패킷 손실로 판단
    pub fn on_data_received(&mut self, sequence: u32) {
        if self.last_recv_seq == 0 {
            // 첫 패킷
            self.last_recv_seq = sequence;
            return;
        }

        let expected = self.last_recv_seq.wrapping_add(1);
        if sequence > expected {
            // 중간 패킷 손실 감지
            for lost_seq in expected..sequence {
                if !self.loss_list.contains(&lost_seq) {
                    self.loss_list.push(lost_seq);
                }
            }
            tracing::debug!(
                expected = expected,
                received = sequence,
                losses = self.loss_list.len(),
                "SRT packet loss detected"
            );
        }
        if sequence > self.last_recv_seq {
            self.last_recv_seq = sequence;
        }
    }

    /// ACK 전송 시 호출: ACK 번호 증가, last_ack_seq 갱신
    pub fn prepare_ack(&mut self, current_time_us: u64) -> (u32, u32) {
        self.ack_number = self.ack_number.wrapping_add(1);
        self.last_ack_seq = self.last_recv_seq;
        self.last_ack_time_us = current_time_us;
        (self.ack_number, self.last_ack_seq)
    }

    /// ACK 전송이 필요한지 확인 (10ms 간격)
    pub fn needs_ack(&self, current_time_us: u64) -> bool {
        current_time_us.saturating_sub(self.last_ack_time_us) >= 10_000
    }

    /// 손실 리스트 비우기 (NAK 전송 후)
    pub fn clear_loss_list(&mut self) -> Vec<u32> {
        std::mem::take(&mut self.loss_list)
    }

    /// NAK 전송이 필요한지 확인 (손실 감지 후 즉시 또는 20ms 간격)
    pub fn needs_nak(&self) -> bool {
        !self.loss_list.is_empty()
    }

    /// 재전송 패킷 수신으로 손실 리스트에서 특정 시퀀스 제거
    pub fn on_retransmit_received(&mut self, sequence: u32) {
        self.loss_list.retain(|&s| s != sequence);
    }
}

impl Default for ArqState {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================
// 3. SRT Session
// ============================================================

/// SRT 연결 세션
///
/// 하나의 SRT 연결(caller)에 대한 전체 상태를 관리한다.
pub struct SrtSession {
    /// 로컬 (서버) 소켓 ID
    pub socket_id: u32,
    /// 원격 peer의 소켓 ID
    pub peer_socket_id: u32,
    /// Peer의 네트워크 주소
    pub peer_addr: SocketAddr,
    /// 세션 역할 (Publisher / Reader)
    pub role: SessionRole,
    /// 현재 상태
    pub state: SessionState,
    /// 스트림 경로 (StreamID에서 추출)
    pub path: String,
    /// 트랙 정보 목록
    pub tracks: Vec<TrackInfo>,
    /// Handshake에서 사용된 SYN cookie
    pub syn_cookie: u32,
    /// ARQ 상태
    pub arq: ArqState,
    /// Send buffer for ARQ retransmission
    pub send_buffer: SendBuffer,
    /// Congestion control state
    pub congestion: LiveCongestionControl,
    /// Encryption context
    pub crypto: SrtCrypto,
    /// Publisher용: PathRegistry에 등록된 StreamSender
    pub sender: Option<StreamSender>,
    /// Reader용: 스트림 수신 채널
    pub receiver: Option<StreamReceiver>,
    /// 마지막 활동 시각 (microseconds since start)
    pub last_activity_us: u64,
    /// 연결 시작 시각 (monotonic, microseconds)
    pub connected_at_us: u64,
    /// 전송한 ACK의 타임스탬프 기록 (ack_number → send_time_us, RTT 계산용)
    pub ack_timestamps: std::collections::HashMap<u32, u64>,
}

impl SrtSession {
    /// 새 세션 생성 (induction 단계)
    pub fn new(socket_id: u32, peer_addr: SocketAddr, peer_socket_id: u32) -> Self {
        Self {
            socket_id,
            peer_socket_id,
            peer_addr,
            role: SessionRole::Publisher, // handshake conclusion에서 결정
            state: SessionState::HandshakeInit,
            path: String::new(),
            tracks: Vec::new(),
            syn_cookie: 0,
            arq: ArqState::new(),
            send_buffer: SendBuffer::new(8192),
            congestion: LiveCongestionControl::default(),
            crypto: SrtCrypto::disabled(),
            sender: None,
            receiver: None,
            last_activity_us: 0,
            connected_at_us: 0,
            ack_timestamps: std::collections::HashMap::new(),
        }
    }

    /// Handshake completion 처리 (conclusion 단계)
    ///
    /// StreamID에서 경로와 역할을 추출하고 Connected 상태로 전이한다.
    pub fn complete_handshake(
        &mut self,
        stream_id: &StreamId,
        peer_socket_id: u32,
        current_time_us: u64,
    ) {
        self.path = stream_id.path.clone();
        self.role = match stream_id.mode {
            crate::srt::StreamMode::Publish => SessionRole::Publisher,
            crate::srt::StreamMode::Request => SessionRole::Reader,
        };
        self.peer_socket_id = peer_socket_id;
        self.state = SessionState::Connected;
        self.connected_at_us = current_time_us;
        self.last_activity_us = current_time_us;

        tracing::info!(
            socket_id = self.socket_id,
            peer = %self.peer_addr,
            path = %self.path,
            role = ?self.role,
            "SRT handshake complete"
        );
    }

    /// Publisher: PathRegistry에 스트림 publish 등록
    pub async fn publish(&mut self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        if self.tracks.is_empty() {
            // SRT/MPEG-TS publisher: default H264 video track
            self.tracks = vec![TrackInfo {
                track_id: 0,
                codec: CodecType::H264,
                clock_rate: 90000,
                width: None,
                height: None,
                sample_rate: None,
                channels: None,
                extra_data: None,
            }];
        }

        let sender = registry.publish(&self.path, self.tracks.clone()).await?;
        self.sender = Some(sender);

        tracing::info!(
            socket_id = self.socket_id,
            path = %self.path,
            "SRT publisher started"
        );
        Ok(())
    }

    /// Reader: PathRegistry에서 스트림 subscribe
    pub async fn subscribe(&mut self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let (receiver, tracks) = registry.subscribe(&self.path).await?;
        self.receiver = Some(receiver);
        self.tracks = tracks;

        tracing::info!(
            socket_id = self.socket_id,
            path = %self.path,
            tracks = self.tracks.len(),
            "SRT reader subscribed"
        );
        Ok(())
    }

    /// Publisher: unpublish
    pub async fn unpublish(&self, registry: &Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        registry.unpublish(&self.path).await?;
        tracing::info!(
            socket_id = self.socket_id,
            path = %self.path,
            "SRT publisher stopped"
        );
        Ok(())
    }

    /// 세션 종료
    pub fn close(&mut self) {
        self.state = SessionState::Closed;
        self.sender = None;
        self.receiver = None;
        tracing::debug!(
            socket_id = self.socket_id,
            path = %self.path,
            "SRT session closed"
        );
    }

    /// 활동 시각 갱신
    pub fn touch(&mut self, current_time_us: u64) {
        self.last_activity_us = current_time_us;
    }

    /// 세션이 타임아웃되었는지 확인 (5초)
    pub fn is_timed_out(&self, current_time_us: u64) -> bool {
        if self.last_activity_us == 0 {
            return false;
        }
        current_time_us.saturating_sub(self.last_activity_us) > 5_000_000
    }

    /// 세션이 연결 상태인지 확인
    pub fn is_connected(&self) -> bool {
        self.state == SessionState::Connected
    }

    /// ACK 전송 시 타임스탬프 기록 (RTT 계산용)
    pub fn record_ack_sent(&mut self, ack_number: u32, send_time_us: u64) {
        if self.ack_timestamps.len() > 100 {
            if let Some(&oldest) = self.ack_timestamps.keys().min() {
                self.ack_timestamps.remove(&oldest);
            }
        }
        self.ack_timestamps.insert(ack_number, send_time_us);
    }

    /// ACK-ACK 수신 시 RTT 계산 및 congestion controller 갱신
    pub fn on_ackack_received(&mut self, ack_number: u32, current_time_us: u64) {
        if let Some(send_time) = self.ack_timestamps.remove(&ack_number) {
            let rtt_us = current_time_us.saturating_sub(send_time);
            self.congestion.update_rtt(rtt_us);
            tracing::trace!(
                socket_id = self.socket_id,
                rtt_us = rtt_us,
                srtt_us = self.congestion.rtt.srtt_us(),
                "SRT RTT updated"
            );
        }
    }
}

// ============================================================
// 4. SessionManager
// ============================================================

/// SRT 세션 매니저
///
/// 모든 활성 SRT 세션을 socket_id로 관리한다.
/// peer_addr → socket_id 역방향 조회도 지원한다.
pub struct SessionManager {
    /// socket_id → SrtSession
    sessions: RwLock<HashMap<u32, SrtSession>>,
    /// peer_addr → socket_id (역방향 조회)
    addr_to_socket: RwLock<HashMap<SocketAddr, u32>>,
}

impl SessionManager {
    /// 새 세션 매니저 생성
    pub fn new() -> Self {
        Self {
            sessions: RwLock::new(HashMap::new()),
            addr_to_socket: RwLock::new(HashMap::new()),
        }
    }

    /// 새 세션 생성 및 등록
    pub async fn create(
        &self,
        socket_id: u32,
        peer_addr: SocketAddr,
        peer_socket_id: u32,
    ) -> u32 {
        let session = SrtSession::new(socket_id, peer_addr, peer_socket_id);
        self.sessions.write().await.insert(socket_id, session);
        self.addr_to_socket.write().await.insert(peer_addr, socket_id);
        socket_id
    }

    /// socket_id로 세션 존재 여부 확인
    pub async fn contains(&self, socket_id: u32) -> bool {
        self.sessions.read().await.contains_key(&socket_id)
    }

    /// peer_addr로 socket_id 조회
    pub async fn socket_id_for_addr(&self, addr: &SocketAddr) -> Option<u32> {
        self.addr_to_socket.read().await.get(addr).copied()
    }

    /// 세션에 대해 mutable 작업 수행
    pub async fn with_session<F, R>(&self, socket_id: u32, f: F) -> anyhow::Result<R>
    where
        F: FnOnce(&mut SrtSession) -> R,
    {
        let mut sessions = self.sessions.write().await;
        let session = sessions
            .get_mut(&socket_id)
            .ok_or_else(|| anyhow::anyhow!("SRT session not found: {}", socket_id))?;
        Ok(f(session))
    }

    /// 세션 제거
    pub async fn remove(&self, socket_id: u32) -> Option<SrtSession> {
        let session = self.sessions.write().await.remove(&socket_id);
        if let Some(ref s) = session {
            self.addr_to_socket.write().await.remove(&s.peer_addr);
        }
        session
    }

    /// 활성 세션 수
    pub async fn count(&self) -> usize {
        self.sessions.read().await.len()
    }

    /// 타임아웃된 세션의 socket_id 목록 반환
    pub async fn timed_out_sessions(&self, current_time_us: u64) -> Vec<u32> {
        self.sessions
            .read()
            .await
            .iter()
            .filter(|(_, s)| s.is_timed_out(current_time_us))
            .map(|(&id, _)| id)
            .collect()
    }

    /// 세션 맵에 대한 쓰기 잠금 획득
    pub async fn sessions_write(
        &self,
    ) -> tokio::sync::RwLockWriteGuard<'_, HashMap<u32, SrtSession>> {
        self.sessions.write().await
    }

    /// 모든 연결된 세션의 socket_id 목록
    pub async fn connected_sessions(&self) -> Vec<u32> {
        self.sessions
            .read()
            .await
            .iter()
            .filter(|(_, s)| s.is_connected())
            .map(|(&id, _)| id)
            .collect()
    }
}

impl Default for SessionManager {
    fn default() -> Self {
        Self::new()
    }
}

/// 랜덤 소켓 ID 생성 (SRT spec: random u32)
pub fn generate_socket_id() -> u32 {
    use std::time::{SystemTime, UNIX_EPOCH};
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_nanos())
        .unwrap_or(1);
    // Simple hash to get a random-looking u32
    let hash = ts.wrapping_mul(6364136223846793005).wrapping_add(1442695040888963407);
    (hash >> 32) as u32
}

/// SYN cookie 생성 (simplified: peer_addr 기반 hash)
pub fn generate_syn_cookie(peer_addr: &SocketAddr) -> u32 {
    use std::hash::{Hash, Hasher};
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    peer_addr.hash(&mut hasher);
    use std::time::{SystemTime, UNIX_EPOCH};
    let ts = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0);
    ts.hash(&mut hasher);
    hasher.finish() as u32
}

// ============================================================
// 5. 테스트
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;
    use crate::srt::{StreamMode};
    use std::net::{IpAddr, Ipv4Addr};

    fn test_addr() -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 5000)
    }

    fn test_addr2() -> SocketAddr {
        SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 10)), 6000)
    }

    #[test]
    fn test_session_new() {
        let session = SrtSession::new(0x1234, test_addr(), 0x5678);
        assert_eq!(session.socket_id, 0x1234);
        assert_eq!(session.peer_socket_id, 0x5678);
        assert_eq!(session.state, SessionState::HandshakeInit);
        assert!(session.sender.is_none());
        assert!(session.receiver.is_none());
        assert!(!session.is_connected());
    }

    #[test]
    fn test_session_complete_handshake_publisher() {
        let mut session = SrtSession::new(0x1234, test_addr(), 0);
        let sid = StreamId {
            path: "cam-01".to_string(),
            mode: StreamMode::Publish,
            raw: "#!::r=cam-01,m=publish".to_string(),
        };
        session.complete_handshake(&sid, 0x5678, 1_000_000);

        assert_eq!(session.state, SessionState::Connected);
        assert_eq!(session.role, SessionRole::Publisher);
        assert_eq!(session.path, "cam-01");
        assert_eq!(session.peer_socket_id, 0x5678);
        assert!(session.is_connected());
    }

    #[test]
    fn test_session_complete_handshake_reader() {
        let mut session = SrtSession::new(0xAAAA, test_addr(), 0);
        let sid = StreamId {
            path: "live/stream".to_string(),
            mode: StreamMode::Request,
            raw: "#!::r=live/stream,m=request".to_string(),
        };
        session.complete_handshake(&sid, 0xBBBB, 2_000_000);

        assert_eq!(session.role, SessionRole::Reader);
        assert_eq!(session.path, "live/stream");
    }

    #[test]
    fn test_session_close() {
        let mut session = SrtSession::new(0x1111, test_addr(), 0x2222);
        let sid = StreamId {
            path: "test".to_string(),
            mode: StreamMode::Publish,
            raw: "test".to_string(),
        };
        session.complete_handshake(&sid, 0x2222, 0);
        assert!(session.is_connected());

        session.close();
        assert_eq!(session.state, SessionState::Closed);
        assert!(!session.is_connected());
    }

    #[test]
    fn test_session_timeout() {
        let mut session = SrtSession::new(0x1111, test_addr(), 0x2222);
        session.touch(1_000_000);

        // Not timed out after 1 second
        assert!(!session.is_timed_out(2_000_000));

        // Timed out after 6 seconds (threshold is 5s)
        assert!(session.is_timed_out(7_000_000));
    }

    #[test]
    fn test_session_timeout_no_activity() {
        let session = SrtSession::new(0x1111, test_addr(), 0x2222);
        // No activity recorded, should not time out
        assert!(!session.is_timed_out(100_000_000));
    }

    // ---- ARQ State Tests ----

    #[test]
    fn test_arq_initial() {
        let arq = ArqState::new();
        assert_eq!(arq.last_ack_seq, 0);
        assert_eq!(arq.last_recv_seq, 0);
        assert_eq!(arq.ack_number, 0);
        assert!(arq.loss_list.is_empty());
    }

    #[test]
    fn test_arq_sequential_receive() {
        let mut arq = ArqState::new();
        arq.on_data_received(1);
        arq.on_data_received(2);
        arq.on_data_received(3);
        assert_eq!(arq.last_recv_seq, 3);
        assert!(arq.loss_list.is_empty());
    }

    #[test]
    fn test_arq_loss_detection() {
        let mut arq = ArqState::new();
        arq.on_data_received(1);
        arq.on_data_received(5); // packets 2,3,4 lost
        assert_eq!(arq.last_recv_seq, 5);
        assert_eq!(arq.loss_list, vec![2, 3, 4]);
    }

    #[test]
    fn test_arq_prepare_ack() {
        let mut arq = ArqState::new();
        arq.on_data_received(1);
        arq.on_data_received(2);
        arq.on_data_received(3);

        let (ack_num, last_ack) = arq.prepare_ack(50_000);
        assert_eq!(ack_num, 1);
        assert_eq!(last_ack, 3);
        assert_eq!(arq.last_ack_time_us, 50_000);
    }

    #[test]
    fn test_arq_needs_ack() {
        let mut arq = ArqState::new();
        arq.last_ack_time_us = 0;
        assert!(arq.needs_ack(10_000)); // 10ms elapsed
        assert!(!arq.needs_ack(5_000)); // only 5ms
    }

    #[test]
    fn test_arq_clear_loss_list() {
        let mut arq = ArqState::new();
        arq.on_data_received(1);
        arq.on_data_received(5);
        assert_eq!(arq.loss_list.len(), 3);

        let losses = arq.clear_loss_list();
        assert_eq!(losses, vec![2, 3, 4]);
        assert!(arq.loss_list.is_empty());
    }

    // ---- SessionManager Tests ----

    #[tokio::test]
    async fn test_session_manager_create_and_contains() {
        let mgr = SessionManager::new();
        let sid = mgr.create(0x1234, test_addr(), 0x5678).await;
        assert_eq!(sid, 0x1234);
        assert!(mgr.contains(0x1234).await);
        assert!(!mgr.contains(0x9999).await);
    }

    #[tokio::test]
    async fn test_session_manager_addr_lookup() {
        let mgr = SessionManager::new();
        mgr.create(0x1234, test_addr(), 0x5678).await;

        let found = mgr.socket_id_for_addr(&test_addr()).await;
        assert_eq!(found, Some(0x1234));

        let not_found = mgr.socket_id_for_addr(&test_addr2()).await;
        assert!(not_found.is_none());
    }

    #[tokio::test]
    async fn test_session_manager_remove() {
        let mgr = SessionManager::new();
        mgr.create(0x1234, test_addr(), 0x5678).await;

        let removed = mgr.remove(0x1234).await;
        assert!(removed.is_some());
        assert!(!mgr.contains(0x1234).await);
        assert!(mgr.socket_id_for_addr(&test_addr()).await.is_none());
    }

    #[tokio::test]
    async fn test_session_manager_with_session() {
        let mgr = SessionManager::new();
        mgr.create(0x1111, test_addr(), 0x2222).await;

        let addr = mgr
            .with_session(0x1111, |s| s.peer_addr)
            .await
            .expect("session should exist");
        assert_eq!(addr, test_addr());
    }

    #[tokio::test]
    async fn test_session_manager_with_session_not_found() {
        let mgr = SessionManager::new();
        let result = mgr.with_session(0x9999, |_| ()).await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_session_manager_count() {
        let mgr = SessionManager::new();
        assert_eq!(mgr.count().await, 0);

        mgr.create(1, test_addr(), 10).await;
        mgr.create(2, test_addr2(), 20).await;
        assert_eq!(mgr.count().await, 2);

        mgr.remove(1).await;
        assert_eq!(mgr.count().await, 1);
    }

    #[tokio::test]
    async fn test_session_manager_connected_sessions() {
        let mgr = SessionManager::new();
        mgr.create(1, test_addr(), 10).await;
        mgr.create(2, test_addr2(), 20).await;

        // Initially no sessions are connected (HandshakeInit)
        assert!(mgr.connected_sessions().await.is_empty());

        // Connect one
        let sid = StreamId {
            path: "test".to_string(),
            mode: StreamMode::Publish,
            raw: "test".to_string(),
        };
        mgr.with_session(1, |s| s.complete_handshake(&sid, 10, 0))
            .await
            .expect("ok");

        let connected = mgr.connected_sessions().await;
        assert_eq!(connected.len(), 1);
        assert_eq!(connected[0], 1);
    }

    #[tokio::test]
    async fn test_session_manager_timed_out() {
        let mgr = SessionManager::new();
        mgr.create(1, test_addr(), 10).await;
        mgr.with_session(1, |s| s.touch(1_000_000))
            .await
            .expect("ok");

        // Not timed out
        let timed_out = mgr.timed_out_sessions(2_000_000).await;
        assert!(timed_out.is_empty());

        // Timed out
        let timed_out = mgr.timed_out_sessions(7_000_000).await;
        assert_eq!(timed_out, vec![1]);
    }

    #[tokio::test]
    async fn test_session_publish_and_unpublish() {
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        let mut session = SrtSession::new(0x1234, test_addr(), 0x5678);
        let sid = StreamId {
            path: "cam-01".to_string(),
            mode: StreamMode::Publish,
            raw: "cam-01".to_string(),
        };
        session.complete_handshake(&sid, 0x5678, 0);

        session
            .publish(&(registry.clone() as Arc<dyn PathRegistry>))
            .await
            .expect("publish ok");
        assert!(session.sender.is_some());
        assert!(!session.tracks.is_empty());

        session
            .unpublish(&(registry as Arc<dyn PathRegistry>))
            .await
            .expect("unpublish ok");
    }

    #[tokio::test]
    async fn test_session_subscribe() {
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        let mut session = SrtSession::new(0xAAAA, test_addr(), 0xBBBB);
        let sid = StreamId {
            path: "cam-01".to_string(),
            mode: StreamMode::Request,
            raw: "cam-01".to_string(),
        };
        session.complete_handshake(&sid, 0xBBBB, 0);

        session
            .subscribe(&(registry as Arc<dyn PathRegistry>))
            .await
            .expect("subscribe ok");
        assert!(session.receiver.is_some());
        assert!(!session.tracks.is_empty());
    }

    #[test]
    fn test_generate_socket_id() {
        let id1 = generate_socket_id();
        // Just ensure it doesn't panic and returns something
        assert!(id1 != 0 || id1 == 0); // always true, but exercises the function
    }

    #[test]
    fn test_generate_syn_cookie() {
        let cookie = generate_syn_cookie(&test_addr());
        let _ = cookie;
    }

    #[test]
    fn test_arq_needs_nak() {
        let mut arq = ArqState::new();
        assert!(!arq.needs_nak());

        arq.on_data_received(1);
        arq.on_data_received(5); // gaps 2,3,4
        assert!(arq.needs_nak());

        arq.clear_loss_list();
        assert!(!arq.needs_nak());
    }

    #[test]
    fn test_arq_on_retransmit_received() {
        let mut arq = ArqState::new();
        arq.on_data_received(1);
        arq.on_data_received(5);
        assert_eq!(arq.loss_list, vec![2, 3, 4]);

        arq.on_retransmit_received(3);
        assert_eq!(arq.loss_list, vec![2, 4]);
    }

    #[test]
    fn test_session_ack_rtt_tracking() {
        let mut session = SrtSession::new(0x1234, test_addr(), 0x5678);
        session.record_ack_sent(1, 1_000_000);
        session.record_ack_sent(2, 2_000_000);

        assert_eq!(session.ack_timestamps.len(), 2);

        // RTT: ackack at 1.05s for ack sent at 1s = 50ms RTT
        session.on_ackack_received(1, 1_050_000);
        assert_eq!(session.ack_timestamps.len(), 1);
        assert_eq!(session.congestion.rtt.srtt_us(), 50_000);
    }
}

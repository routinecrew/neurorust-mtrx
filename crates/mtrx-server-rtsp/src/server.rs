//! RTSP TCP 서버
//!
//! `ProtocolServer` trait 구현. Interleaved (TCP) 전송 모드.

use std::sync::Arc;

use async_trait::async_trait;
use bytes::BytesMut;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Notify;

use crate::contracts::{CodecType, PathRegistry, ProtocolServer, RtspConfig};
use crate::rtp::{self, RtpPacket};
use crate::rtsp::{InterleavedFrame, Method, Request, Response, TransportHeader};
use crate::sdp;
use crate::session::{SessionManager, SessionRole, TrackTransportMode};
use crate::transport::TransportManager;

/// RTSP 서버 구현체
pub struct RtspServer {
    config: RtspConfig,
    session_manager: Arc<SessionManager>,
    transport_manager: Arc<TransportManager>,
    shutdown: Arc<Notify>,
}

impl RtspServer {
    /// 새 RTSP 서버 생성
    pub fn new(config: RtspConfig) -> Self {
        let port_range = config.port_range.unwrap_or((8000, 8100));

        Self {
            config,
            session_manager: Arc::new(SessionManager::new()),
            transport_manager: Arc::new(TransportManager::new(port_range)),
            shutdown: Arc::new(Notify::new()),
        }
    }

    /// 기본 설정으로 생성 (0.0.0.0:8554)
    pub fn default_config() -> Self {
        Self::new(RtspConfig {
            address: "0.0.0.0:8554".to_string(),
            encryption: None,
            protocols: "both".to_string(),
            port_range: None,
            max_connections: None,
        })
    }
}

#[async_trait]
impl ProtocolServer for RtspServer {
    async fn start(&self, registry: Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let listener = TcpListener::bind(&self.config.address).await?;
        tracing::info!(address = %self.config.address, "RTSP server started");

        let shutdown = self.shutdown.clone();
        let session_manager = self.session_manager.clone();

        // Spawn session timeout cleanup task
        let session_mgr_cleanup = session_manager.clone();
        let registry_cleanup = registry.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(30));
            loop {
                interval.tick().await;
                let expired = session_mgr_cleanup.cleanup_expired(60).await;
                for session in expired {
                    if session.role == SessionRole::Publisher {
                        if let Err(e) = session.unpublish(&registry_cleanup).await {
                            tracing::warn!(error = %e, "failed to unpublish expired session");
                        }
                    }
                }
            }
        });

        loop {
            tokio::select! {
                accept_result = listener.accept() => {
                    let (stream, addr) = accept_result?;
                    tracing::info!(%addr, "new RTSP connection");

                    let registry = registry.clone();
                    let mgr = session_manager.clone();
                    let tmgr = self.transport_manager.clone();
                    tokio::spawn(async move {
                        if let Err(e) = handle_connection(stream, registry, mgr, tmgr).await {
                            tracing::warn!(%addr, error = %e, "connection error");
                        }
                        tracing::debug!(%addr, "connection closed");
                    });
                }
                _ = shutdown.notified() => {
                    tracing::info!("RTSP server shutting down");
                    break;
                }
            }
        }

        Ok(())
    }

    async fn stop(&self) -> anyhow::Result<()> {
        self.shutdown.notify_one();
        tracing::info!("RTSP server stop requested");
        Ok(())
    }

    fn name(&self) -> &'static str {
        "RTSP"
    }
}

/// 개별 클라이언트 연결 처리
async fn handle_connection(
    mut stream: TcpStream,
    registry: Arc<dyn PathRegistry>,
    session_manager: Arc<SessionManager>,
    transport_manager: Arc<TransportManager>,
) -> anyhow::Result<()> {
    let client_addr = stream.peer_addr()?.ip();
    let mut buf = BytesMut::with_capacity(8192);
    let mut session_id: Option<String> = None;

    loop {
        // 데이터 읽기
        let n = stream.read_buf(&mut buf).await?;
        if n == 0 {
            // 연결 종료
            break;
        }

        // Interleaved 프레임 처리 ($로 시작)
        while !buf.is_empty() && buf[0] == b'$' {
            match InterleavedFrame::parse(&buf)? {
                Some((frame, consumed)) => {
                    buf.advance_read(consumed);
                    if let Some(ref sid) = session_id {
                        handle_interleaved_frame(&frame, sid, &session_manager, &registry).await?;
                    }
                }
                None => break, // 불완전한 프레임
            }
        }

        // RTSP 요청 처리
        while !buf.is_empty() && buf[0] != b'$' {
            match Request::parse(&buf)? {
                Some((req, consumed)) => {
                    buf.advance_read(consumed);
                    let (resp, new_session_id) = handle_request(
                        &req,
                        &session_id,
                        &registry,
                        &session_manager,
                        &transport_manager,
                        client_addr,
                    )
                    .await?;

                    if let Some(new_id) = new_session_id {
                        session_id = Some(new_id);
                    }

                    stream.write_all(&resp.serialize()).await?;

                    // PLAY → reader에게 미디어 스트리밍 시작
                    if req.method == Method::Play {
                        if let Some(ref sid) = session_id {
                            let has_udp = session_manager
                                .with_session(sid, |s| s.has_udp_transport())
                                .await
                                .unwrap_or(false);

                            if has_udp {
                                // UDP: spawn background task, keep TCP for RTSP signaling
                                stream_to_reader_udp(sid, &session_manager).await?;
                                // Stay in loop for GET_PARAMETER keepalive and TEARDOWN
                            } else {
                                // TCP interleaved: block on streaming
                                stream_to_reader(&mut stream, sid, &session_manager).await?;
                                break;
                            }
                        }
                    }
                }
                None => break, // 불완전한 요청
            }
        }
    }

    // 세션 정리
    if let Some(sid) = session_id {
        if let Some(session) = session_manager.remove(&sid).await {
            if session.role == SessionRole::Publisher {
                if let Err(e) = session.unpublish(&registry).await {
                    tracing::warn!(error = %e, "unpublish failed during cleanup");
                }
            }
        }
    }

    Ok(())
}

/// BytesMut에서 소비된 바이트 제거
trait AdvanceRead {
    fn advance_read(&mut self, n: usize);
}

impl AdvanceRead for BytesMut {
    fn advance_read(&mut self, n: usize) {
        let _ = self.split_to(n);
    }
}

/// RTSP 요청 처리
///
/// 반환: (응답, 새 세션 ID(있을 경우))
async fn handle_request(
    req: &Request,
    current_session: &Option<String>,
    registry: &Arc<dyn PathRegistry>,
    session_manager: &Arc<SessionManager>,
    transport_manager: &Arc<TransportManager>,
    client_addr: std::net::IpAddr,
) -> anyhow::Result<(Response, Option<String>)> {
    let cseq = req.cseq().unwrap_or(0);

    match req.method {
        Method::Options => {
            let resp = Response::ok()
                .with_cseq(cseq)
                .with_header(
                    "Public",
                    "OPTIONS, DESCRIBE, ANNOUNCE, SETUP, PLAY, RECORD, TEARDOWN, GET_PARAMETER, PAUSE",
                );
            Ok((resp, None))
        }

        Method::Describe => {
            let path = req.path().to_string();
            match registry.subscribe(&path).await {
                Ok((_, tracks)) => {
                    let sdp_body = sdp::generate(&path, &tracks);
                    let resp = Response::ok()
                        .with_cseq(cseq)
                        .with_body("application/sdp", sdp_body);
                    Ok((resp, None))
                }
                Err(_) => {
                    let resp = Response::not_found().with_cseq(cseq);
                    Ok((resp, None))
                }
            }
        }

        Method::Announce => {
            let path = req.path().to_string();
            let tracks = match req.body.as_deref() {
                Some(body) => sdp::parse(body)?,
                None => anyhow::bail!("ANNOUNCE requires SDP body"),
            };

            let session_id = session_manager
                .create(SessionRole::Publisher, path)
                .await;

            session_manager
                .with_session(&session_id, |s| {
                    s.set_tracks(tracks);
                })
                .await?;

            let resp = Response::ok()
                .with_cseq(cseq)
                .with_session(&session_id);
            Ok((resp, Some(session_id)))
        }

        Method::Setup => {
            let sid = match current_session.as_deref().or(req.session_id()) {
                Some(id) => id.to_string(),
                None => {
                    // Reader: DESCRIBE 후 바로 SETUP하면 세션이 없을 수 있다
                    let path = req.path().to_string();
                    // trackID= 부분 제거
                    let clean_path = path.split('/').next().unwrap_or(&path).to_string();
                    session_manager
                        .create(SessionRole::Reader, clean_path)
                        .await
                }
            };

            // 요청 URI에서 trackID 파싱
            let track_id = extract_track_id(&req.uri);

            // Parse transport header
            let transport = req.transport();

            // Decide transport mode based on client request
            let transport_resp = if let Some(ref t) = transport {
                if let Some((client_rtp, client_rtcp)) = t.client_port {
                    // Client requests UDP transport
                    match transport_manager.allocate_udp_pair().await {
                        Ok((rtp_sock, rtcp_sock, srv_rtp_port, srv_rtcp_port)) => {
                            session_manager
                                .with_session(&sid, |s| {
                                    s.touch();
                                    s.setup_track_udp(
                                        track_id,
                                        client_addr,
                                        client_rtp,
                                        client_rtcp,
                                        rtp_sock,
                                        rtcp_sock,
                                        srv_rtp_port,
                                        srv_rtcp_port,
                                    );
                                })
                                .await?;
                            tracing::info!(
                                track_id,
                                client_rtp, client_rtcp,
                                srv_rtp_port, srv_rtcp_port,
                                "UDP transport allocated"
                            );
                            TransportHeader::serialize_udp(
                                client_rtp,
                                client_rtcp,
                                srv_rtp_port,
                                srv_rtcp_port,
                            )
                        }
                        Err(e) => {
                            // UDP allocation failed, fall back to TCP
                            tracing::warn!(error = %e, "UDP port allocation failed, falling back to TCP");
                            let (rtp_ch, _) = session_manager
                                .with_session(&sid, |s| {
                                    s.touch();
                                    s.setup_track(track_id)
                                })
                                .await?;
                            TransportHeader::serialize_interleaved(rtp_ch)
                        }
                    }
                } else {
                    // TCP interleaved
                    let (rtp_ch, _) = session_manager
                        .with_session(&sid, |s| {
                            s.touch();
                            s.setup_track(track_id)
                        })
                        .await?;
                    TransportHeader::serialize_interleaved(rtp_ch)
                }
            } else {
                // No transport header — default TCP
                let (rtp_ch, _) = session_manager
                    .with_session(&sid, |s| {
                        s.touch();
                        s.setup_track(track_id)
                    })
                    .await?;
                TransportHeader::serialize_interleaved(rtp_ch)
            };

            let resp = Response::ok()
                .with_cseq(cseq)
                .with_session(&sid)
                .with_header("Transport", &transport_resp);

            Ok((resp, Some(sid)))
        }

        Method::Play => {
            let sid = match current_session.as_deref().or(req.session_id()) {
                Some(id) => id.to_string(),
                None => return Ok((Response::session_not_found().with_cseq(cseq), None)),
            };

            // subscribe 실행
            {
                let mut sessions = session_manager.sessions_write().await;
                if let Some(session) = sessions.get_mut(&sid) {
                    session.subscribe(registry).await?;
                }
            }

            let resp = Response::ok()
                .with_cseq(cseq)
                .with_session(&sid)
                .with_header("Range", "npt=0.000-");
            Ok((resp, None))
        }

        Method::Record => {
            let sid = match current_session.as_deref().or(req.session_id()) {
                Some(id) => id.to_string(),
                None => return Ok((Response::session_not_found().with_cseq(cseq), None)),
            };

            // publish 실행
            {
                let mut sessions = session_manager.sessions_write().await;
                if let Some(session) = sessions.get_mut(&sid) {
                    session.publish(registry).await?;
                }
            }

            let resp = Response::ok()
                .with_cseq(cseq)
                .with_session(&sid);
            Ok((resp, None))
        }

        Method::Teardown => {
            let sid = match current_session.as_deref().or(req.session_id()) {
                Some(id) => id.to_string(),
                None => return Ok((Response::session_not_found().with_cseq(cseq), None)),
            };

            if let Some(session) = session_manager.remove(&sid).await {
                if session.role == SessionRole::Publisher {
                    session.unpublish(registry).await?;
                }
            }

            let resp = Response::ok().with_cseq(cseq);
            Ok((resp, None))
        }

        Method::GetParameter => {
            // GET_PARAMETER is used as a keepalive
            if let Some(sid) = current_session.as_deref().or(req.session_id()) {
                session_manager
                    .with_session(sid, |s| s.touch())
                    .await
                    .ok();
            }
            let resp = Response::ok().with_cseq(cseq);
            Ok((resp, None))
        }

        Method::Pause => {
            let resp = Response::ok().with_cseq(cseq);
            Ok((resp, None))
        }
    }
}

/// Interleaved 프레임 처리 (Publisher에서 수신한 RTP 데이터)
async fn handle_interleaved_frame(
    frame: &InterleavedFrame,
    session_id: &str,
    session_manager: &Arc<SessionManager>,
    _registry: &Arc<dyn PathRegistry>,
) -> anyhow::Result<()> {
    // RTCP 채널은 홀수 (1, 3, 5, ...) → 무시 (간단 처리)
    if frame.channel % 2 == 1 {
        return Ok(());
    }

    let rtp_packet = RtpPacket::parse(&frame.payload)?;

    session_manager
        .with_session(session_id, |session| {
            if let Some(ref sender) = session.sender {
                let track_id = session.track_for_channel(frame.channel).unwrap_or(0);

                // Detect codec for this track
                let codec = session
                    .tracks
                    .iter()
                    .find(|t| t.track_id == track_id)
                    .map(|t| t.codec.clone())
                    .unwrap_or(CodecType::H264);

                // Depacketize based on codec
                if let Some(depkt) = session.depacketizers.get_mut(&track_id) {
                    match depkt.depacketize(&rtp_packet.payload) {
                        Ok(nals) => {
                            for nal_data in nals {
                                let keyframe = rtp::is_keyframe(&nal_data, &codec);
                                let unit = rtp::rtp_to_media_unit(
                                    nal_data,
                                    rtp_packet.header.timestamp as u64,
                                    track_id,
                                    codec.clone(),
                                    keyframe,
                                );
                                let _ = sender.send(Arc::new(unit));
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "depacketize error");
                        }
                    }
                }
            }
        })
        .await?;

    Ok(())
}

/// Reader에게 미디어 스트리밍 (interleaved TCP)
async fn stream_to_reader(
    stream: &mut TcpStream,
    session_id: &str,
    session_manager: &Arc<SessionManager>,
) -> anyhow::Result<()> {
    // receiver를 세션에서 꺼낸다
    let mut receiver = session_manager
        .with_session(session_id, |s| s.receiver.take())
        .await?
        .ok_or_else(|| anyhow::anyhow!("no receiver in session"))?;

    let channels: Vec<_> = session_manager
        .with_session(session_id, |s| s.channels.clone())
        .await?;

    loop {
        match receiver.recv().await {
            Ok(unit) => {
                // 해당 트랙의 채널 찾기
                let channel_info = channels
                    .iter()
                    .find(|c| c.track_id == unit.track_id);

                let rtp_channel = match channel_info {
                    Some(c) => c.rtp_channel,
                    None => continue, // 매핑 없는 트랙 무시
                };

                // 패킷화
                let packets = session_manager
                    .with_session(session_id, |s| {
                        if let Some(pkt) = s.packetizers.get_mut(&unit.track_id) {
                            pkt.packetize(&unit)
                        } else {
                            vec![]
                        }
                    })
                    .await?;

                for packet in packets {
                    let rtp_data = packet.serialize();
                    let frame = InterleavedFrame {
                        channel: rtp_channel,
                        payload: rtp_data,
                    };
                    if stream.write_all(&frame.serialize()).await.is_err() {
                        return Ok(()); // 클라이언트 연결 끊김
                    }
                }
            }
            Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                tracing::warn!(skipped = n, "reader lagged, skipping frames");
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                tracing::info!("stream ended");
                break;
            }
        }
    }

    Ok(())
}

/// Reader에게 UDP로 미디어 스트리밍
///
/// Background task를 spawn하여 broadcast channel에서 받은 MediaUnit을
/// RTP 패킷으로 변환해 client의 UDP 주소로 전송한다.
async fn stream_to_reader_udp(
    session_id: &str,
    session_manager: &Arc<SessionManager>,
) -> anyhow::Result<()> {
    let mut receiver = session_manager
        .with_session(session_id, |s| s.receiver.take())
        .await?
        .ok_or_else(|| anyhow::anyhow!("no receiver in session"))?;

    // Collect UDP transport info for each track
    let channels: Vec<_> = session_manager
        .with_session(session_id, |s| s.channels.clone())
        .await?;

    let session_mgr = session_manager.clone();
    let sid = session_id.to_string();

    tokio::spawn(async move {
        loop {
            match receiver.recv().await {
                Ok(unit) => {
                    let track_channel = channels
                        .iter()
                        .find(|c| c.track_id == unit.track_id);

                    let channel = match track_channel {
                        Some(c) => c,
                        None => continue,
                    };

                    // Get UDP socket and client address
                    let (socket, dest_addr) = match &channel.transport {
                        TrackTransportMode::UdpUnicast {
                            client_addr,
                            client_rtp_port,
                            server_rtp_socket,
                            ..
                        } => {
                            let dest = std::net::SocketAddr::new(*client_addr, *client_rtp_port);
                            (server_rtp_socket.clone(), dest)
                        }
                        _ => continue, // Skip non-UDP tracks
                    };

                    // Packetize
                    let packets = session_mgr
                        .with_session(&sid, |s| {
                            if let Some(pkt) = s.packetizers.get_mut(&unit.track_id) {
                                pkt.packetize(&unit)
                            } else {
                                vec![]
                            }
                        })
                        .await;

                    let packets = match packets {
                        Ok(p) => p,
                        Err(_) => break, // Session gone
                    };

                    for packet in packets {
                        let rtp_data = packet.serialize();
                        if let Err(e) = socket.send_to(&rtp_data, dest_addr).await {
                            tracing::debug!(error = %e, "UDP send failed");
                            return;
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "UDP reader lagged");
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    tracing::info!("UDP stream ended");
                    break;
                }
            }
        }
    });

    Ok(())
}

/// URI에서 trackID 추출
///
/// `rtsp://host/path/trackID=0` → 0
fn extract_track_id(uri: &str) -> u8 {
    if let Some(pos) = uri.find("trackID=") {
        let after = &uri[pos + 8..];
        after
            .chars()
            .take_while(|c| c.is_ascii_digit())
            .collect::<String>()
            .parse()
            .unwrap_or(0)
    } else {
        0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_track_id() {
        assert_eq!(
            extract_track_id("rtsp://localhost:8554/test/trackID=0"),
            0
        );
        assert_eq!(
            extract_track_id("rtsp://localhost:8554/test/trackID=1"),
            1
        );
        assert_eq!(
            extract_track_id("rtsp://localhost:8554/test/trackID=12"),
            12
        );
        assert_eq!(extract_track_id("rtsp://localhost:8554/test"), 0);
    }

    #[test]
    fn test_rtsp_server_name() {
        let server = RtspServer::default_config();
        assert_eq!(server.name(), "RTSP");
    }

    #[tokio::test]
    async fn test_handle_options_request() {
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());
        let session_manager = Arc::new(SessionManager::new());

        let raw = b"OPTIONS rtsp://localhost:8554/test RTSP/1.0\r\nCSeq: 1\r\n\r\n";
        let buf = BytesMut::from(&raw[..]);
        let (req, _) = Request::parse(&buf)
            .expect("parse ok")
            .expect("complete");

        let transport_manager = Arc::new(TransportManager::with_defaults());
        let client_addr = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let (resp, new_session) =
            handle_request(&req, &None, &registry, &session_manager, &transport_manager, client_addr)
                .await
                .expect("handle ok");

        assert_eq!(resp.status_code, 200);
        assert!(resp.headers.contains_key("Public"));
        assert!(new_session.is_none());
    }

    #[tokio::test]
    async fn test_handle_announce_creates_session() {
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());
        let session_manager = Arc::new(SessionManager::new());

        let sdp_body = "v=0\r\no=- 0 0 IN IP4 0.0.0.0\r\ns=test\r\nm=video 0 RTP/AVP 96\r\na=rtpmap:96 H264/90000\r\na=control:trackID=0\r\n";
        let raw = format!(
            "ANNOUNCE rtsp://localhost:8554/test RTSP/1.0\r\n\
             CSeq: 2\r\n\
             Content-Type: application/sdp\r\n\
             Content-Length: {}\r\n\
             \r\n\
             {}",
            sdp_body.len(),
            sdp_body
        );
        let buf = BytesMut::from(raw.as_bytes());
        let (req, _) = Request::parse(&buf)
            .expect("parse ok")
            .expect("complete");

        let transport_manager = Arc::new(TransportManager::with_defaults());
        let client_addr = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
        let (resp, new_session) =
            handle_request(&req, &None, &registry, &session_manager, &transport_manager, client_addr)
                .await
                .expect("handle ok");

        assert_eq!(resp.status_code, 200);
        assert!(new_session.is_some());

        let sid = new_session.expect("should have session");
        assert!(session_manager.contains(&sid).await);
    }

    #[tokio::test]
    async fn test_handle_setup_allocates_channels() {
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());
        let session_manager = Arc::new(SessionManager::new());

        // 먼저 ANNOUNCE로 세션 생성
        let sid = session_manager
            .create(SessionRole::Publisher, "test".to_string())
            .await;

        let raw = format!(
            "SETUP rtsp://localhost:8554/test/trackID=0 RTSP/1.0\r\n\
             CSeq: 3\r\n\
             Transport: RTP/AVP/TCP;unicast;interleaved=0-1\r\n\
             Session: {}\r\n\
             \r\n",
            sid
        );
        let buf = BytesMut::from(raw.as_bytes());
        let (req, _) = Request::parse(&buf)
            .expect("parse ok")
            .expect("complete");

        let (resp, _) =
            {
                let transport_manager = Arc::new(TransportManager::with_defaults());
                let client_addr = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
                handle_request(&req, &Some(sid.clone()), &registry, &session_manager, &transport_manager, client_addr)
                    .await
                    .expect("handle ok")
            };

        assert_eq!(resp.status_code, 200);
        assert!(resp.headers.contains_key("Transport"));
    }

    #[tokio::test]
    async fn test_handle_teardown() {
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());
        let session_manager = Arc::new(SessionManager::new());

        let sid = session_manager
            .create(SessionRole::Reader, "test".to_string())
            .await;

        let raw = format!(
            "TEARDOWN rtsp://localhost:8554/test RTSP/1.0\r\n\
             CSeq: 5\r\n\
             Session: {}\r\n\
             \r\n",
            sid
        );
        let buf = BytesMut::from(raw.as_bytes());
        let (req, _) = Request::parse(&buf)
            .expect("parse ok")
            .expect("complete");

        let (resp, _) =
            {
                let transport_manager = Arc::new(TransportManager::with_defaults());
                let client_addr = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
                handle_request(&req, &Some(sid.clone()), &registry, &session_manager, &transport_manager, client_addr)
                    .await
                    .expect("handle ok")
            };

        assert_eq!(resp.status_code, 200);
        assert!(!session_manager.contains(&sid).await);
    }

    #[tokio::test]
    async fn test_handle_describe_not_found() {
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());
        let session_manager = Arc::new(SessionManager::new());

        let raw = b"DESCRIBE rtsp://localhost:8554/nonexistent RTSP/1.0\r\nCSeq: 1\r\n\r\n";
        let buf = BytesMut::from(&raw[..]);
        let (req, _) = Request::parse(&buf)
            .expect("parse ok")
            .expect("complete");

        let (resp, _) =
            {
                let transport_manager = Arc::new(TransportManager::with_defaults());
                let client_addr = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
                handle_request(&req, &None, &registry, &session_manager, &transport_manager, client_addr)
                    .await
                    .expect("handle ok")
            };

        assert_eq!(resp.status_code, 404);
    }

    #[tokio::test]
    async fn test_handle_describe_with_stream() {
        let mock = Arc::new(crate::mock::MockPathRegistry::new());
        mock.add_test_stream("cam-01").await;
        let registry: Arc<dyn PathRegistry> = mock;
        let session_manager = Arc::new(SessionManager::new());

        let raw = b"DESCRIBE rtsp://localhost:8554/cam-01 RTSP/1.0\r\nCSeq: 1\r\n\r\n";
        let buf = BytesMut::from(&raw[..]);
        let (req, _) = Request::parse(&buf)
            .expect("parse ok")
            .expect("complete");

        let (resp, _) =
            {
                let transport_manager = Arc::new(TransportManager::with_defaults());
                let client_addr = std::net::IpAddr::V4(std::net::Ipv4Addr::LOCALHOST);
                handle_request(&req, &None, &registry, &session_manager, &transport_manager, client_addr)
                    .await
                    .expect("handle ok")
            };

        assert_eq!(resp.status_code, 200);
        assert!(resp.body.is_some());
        let body = resp.body.expect("should have SDP body");
        assert!(body.contains("m=video"));
    }
}

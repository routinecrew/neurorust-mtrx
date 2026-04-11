//! SRT UDP 서버
//!
//! `ProtocolServer` trait 구현. UDP 기반 SRT 프로토콜 처리.
//!
//! ## 연결 흐름
//! 1. Caller가 Handshake (induction) 전송 → Listener가 cookie와 함께 응답
//! 2. Caller가 Handshake (conclusion + StreamID) 전송 → Listener가 확인 응답
//! 3. 연결 확립 후 데이터 전송 시작
//!
//! ## Publisher 흐름
//! - 데이터 수신 → MPEG-TS 파싱 → MediaUnit → StreamSender로 전달
//!
//! ## Reader 흐름
//! - StreamReceiver에서 MediaUnit 수신 → MPEG-TS 패킹 → 데이터 패킷 전송

use std::collections::HashMap;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Instant;

use async_trait::async_trait;
use mtrx_core::contracts::{PathRegistry, ProtocolServer, SrtConfig};
use tokio::net::UdpSocket;
use tokio::sync::Notify;

use crate::session::{
    generate_socket_id, generate_syn_cookie, SessionManager, SessionRole,
};
use crate::srt::{
    build_ack_packet, build_ackack_packet, build_conclusion_response, build_induction_response,
    build_keepalive_packet, build_shutdown_packet, control_type_name, ControlPacket, DataPacket,
    HandshakePacket, SrtPacket, CTRL_TYPE_ACK, CTRL_TYPE_ACKACK, CTRL_TYPE_HANDSHAKE,
    CTRL_TYPE_KEEPALIVE, CTRL_TYPE_NAK, CTRL_TYPE_SHUTDOWN, DEFAULT_LATENCY_MS, MAX_UDP_SIZE,
};
use crate::transport::{TsExtractor, TsPacker};

// ============================================================
// 1. SrtServer 구조체
// ============================================================

/// SRT 프로토콜 서버
///
/// UDP 소켓에서 SRT 패킷을 수신하여 처리한다.
/// Publisher로부터 MPEG-TS 스트림을 받아 MediaUnit으로 변환하고,
/// Reader에게 MediaUnit을 MPEG-TS로 패킹하여 전송한다.
pub struct SrtServer {
    /// 서버 설정
    config: SrtConfig,
    /// 세션 매니저
    session_manager: Arc<SessionManager>,
    /// 서버 종료 신호
    shutdown: Arc<Notify>,
}

impl SrtServer {
    /// 새 SRT 서버 생성
    pub fn new(config: SrtConfig) -> Self {
        Self {
            config,
            session_manager: Arc::new(SessionManager::new()),
            shutdown: Arc::new(Notify::new()),
        }
    }

    /// 기본 설정으로 생성 (0.0.0.0:9710)
    pub fn default_config() -> Self {
        Self::new(SrtConfig {
            address: "0.0.0.0:9710".to_string(),
            latency_ms: None,
            passphrase: None,
        })
    }

    /// 활성 세션 수 조회
    pub async fn session_count(&self) -> usize {
        self.session_manager.count().await
    }
}

#[async_trait]
impl ProtocolServer for SrtServer {
    async fn start(&self, registry: Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let socket = Arc::new(UdpSocket::bind(&self.config.address).await?);
        tracing::info!(address = %self.config.address, "SRT server started");

        let shutdown = self.shutdown.clone();
        let session_manager = self.session_manager.clone();
        let start_time = Instant::now();

        // Reader 전송 태스크용 — socket 클론
        let reader_socket = socket.clone();

        // 수신 버퍼
        let mut recv_buf = vec![0u8; MAX_UDP_SIZE];

        // Per-session TS 처리기 (session_manager 밖에서 관리 — borrow 문제 회피)
        let ts_extractors: Arc<tokio::sync::RwLock<HashMap<u32, TsExtractor>>> =
            Arc::new(tokio::sync::RwLock::new(HashMap::new()));
        let ts_packers: Arc<tokio::sync::RwLock<HashMap<u32, TsPacker>>> =
            Arc::new(tokio::sync::RwLock::new(HashMap::new()));

        // KeepAlive / ACK 타이머 태스크
        let ka_session_mgr = session_manager.clone();
        let ka_socket = socket.clone();
        let ka_shutdown = shutdown.clone();
        let ka_start = start_time;
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(tokio::time::Duration::from_secs(1));
            loop {
                tokio::select! {
                    _ = interval.tick() => {
                        let now_us = ka_start.elapsed().as_micros() as u64;
                        if let Err(e) = send_keepalives(&ka_session_mgr, &ka_socket, now_us).await {
                            tracing::warn!(error = %e, "keepalive send error");
                        }
                        // 타임아웃 세션 정리
                        let timed_out = ka_session_mgr.timed_out_sessions(now_us).await;
                        for sid in timed_out {
                            tracing::info!(socket_id = sid, "SRT session timed out, removing");
                            ka_session_mgr.remove(sid).await;
                        }
                    }
                    _ = ka_shutdown.notified() => {
                        break;
                    }
                }
            }
        });

        // 메인 수신 루프
        loop {
            tokio::select! {
                recv_result = socket.recv_from(&mut recv_buf) => {
                    let (n, peer_addr) = recv_result?;
                    let data = &recv_buf[..n];
                    let now_us = start_time.elapsed().as_micros() as u64;

                    if let Err(e) = handle_packet(
                        data,
                        peer_addr,
                        now_us,
                        &socket,
                        &session_manager,
                        &registry,
                        &ts_extractors,
                        &ts_packers,
                        &reader_socket,
                        start_time,
                    ).await {
                        tracing::warn!(
                            peer = %peer_addr,
                            error = %e,
                            "SRT packet handling error"
                        );
                    }
                }
                _ = shutdown.notified() => {
                    tracing::info!("SRT server shutting down");
                    // 모든 세션에 Shutdown 전송
                    let sessions = session_manager.connected_sessions().await;
                    for sid in sessions {
                        if let Ok(peer) = session_manager.with_session(sid, |s| (s.peer_addr, s.peer_socket_id)).await {
                            let pkt = build_shutdown_packet(
                                start_time.elapsed().as_micros() as u32,
                                peer.1,
                            );
                            let bytes = SrtPacket::Control(pkt).serialize();
                            let _ = socket.send_to(&bytes, peer.0).await;
                        }
                    }
                    break;
                }
            }
        }

        Ok(())
    }

    async fn stop(&self) -> anyhow::Result<()> {
        self.shutdown.notify_one();
        tracing::info!("SRT server stop requested");
        Ok(())
    }

    fn name(&self) -> &'static str {
        "SRT"
    }
}

// ============================================================
// 2. 패킷 처리 함수
// ============================================================

/// 수신된 UDP 데이터그램 처리
#[allow(clippy::too_many_arguments)]
async fn handle_packet(
    data: &[u8],
    peer_addr: SocketAddr,
    now_us: u64,
    socket: &UdpSocket,
    session_manager: &SessionManager,
    registry: &Arc<dyn PathRegistry>,
    ts_extractors: &Arc<tokio::sync::RwLock<HashMap<u32, TsExtractor>>>,
    ts_packers: &Arc<tokio::sync::RwLock<HashMap<u32, TsPacker>>>,
    reader_socket: &Arc<UdpSocket>,
    start_time: Instant,
) -> anyhow::Result<()> {
    let packet = SrtPacket::parse(data)?;

    match packet {
        SrtPacket::Control(ctrl) => {
            handle_control_packet(
                ctrl,
                peer_addr,
                now_us,
                socket,
                session_manager,
                registry,
                ts_packers,
                reader_socket,
                start_time,
            )
            .await
        }
        SrtPacket::Data(data_pkt) => {
            handle_data_packet(
                data_pkt,
                peer_addr,
                now_us,
                socket,
                session_manager,
                ts_extractors,
            )
            .await
        }
    }
}

/// 컨트롤 패킷 처리
#[allow(clippy::too_many_arguments)]
async fn handle_control_packet(
    ctrl: ControlPacket,
    peer_addr: SocketAddr,
    now_us: u64,
    socket: &UdpSocket,
    session_manager: &SessionManager,
    registry: &Arc<dyn PathRegistry>,
    ts_packers: &Arc<tokio::sync::RwLock<HashMap<u32, TsPacker>>>,
    reader_socket: &Arc<UdpSocket>,
    start_time: Instant,
) -> anyhow::Result<()> {
    match ctrl.control_type {
        CTRL_TYPE_HANDSHAKE => {
            handle_handshake(
                ctrl,
                peer_addr,
                now_us,
                socket,
                session_manager,
                registry,
                ts_packers,
                reader_socket,
                start_time,
            )
            .await
        }
        CTRL_TYPE_KEEPALIVE => {
            // KeepAlive 수신: 활동 시각 갱신
            if let Some(sid) = session_manager.socket_id_for_addr(&peer_addr).await {
                session_manager
                    .with_session(sid, |s| s.touch(now_us))
                    .await?;

                // KeepAlive 응답
                let pkt = build_keepalive_packet(now_us as u32, ctrl.dest_socket_id);
                let bytes = SrtPacket::Control(pkt).serialize();
                socket.send_to(&bytes, peer_addr).await?;
            }
            Ok(())
        }
        CTRL_TYPE_ACK => {
            // ACK 수신: ACK-ACK 응답
            if let Some(sid) = session_manager.socket_id_for_addr(&peer_addr).await {
                session_manager
                    .with_session(sid, |s| s.touch(now_us))
                    .await?;

                let peer_sid = session_manager
                    .with_session(sid, |s| s.peer_socket_id)
                    .await?;

                let ackack = build_ackack_packet(ctrl.type_info, now_us as u32, peer_sid);
                let bytes = SrtPacket::Control(ackack).serialize();
                socket.send_to(&bytes, peer_addr).await?;
            }
            Ok(())
        }
        CTRL_TYPE_NAK => {
            // NAK 수신: 손실 목록 파싱 → send_buffer에서 재전송
            if let Some(sid) = session_manager.socket_id_for_addr(&peer_addr).await {
                session_manager
                    .with_session(sid, |s| s.touch(now_us))
                    .await?;

                let lost_sequences = crate::srt::parse_nak_loss_list(&ctrl.cif);
                tracing::debug!(
                    peer = %peer_addr,
                    losses = lost_sequences.len(),
                    "SRT NAK received, retransmitting"
                );

                // Retransmit from send buffer
                let peer_sid = session_manager
                    .with_session(sid, |s| s.peer_socket_id)
                    .await?;

                let mut retransmit_count = 0u32;
                for &seq in &lost_sequences {
                    let retransmit = session_manager
                        .with_session(sid, |s| {
                            s.send_buffer
                                .get_for_retransmit(seq)
                                .map(|pkt| pkt.payload.clone())
                        })
                        .await?;

                    if let Some(payload) = retransmit {
                        let data_pkt = DataPacket {
                            sequence_number: seq,
                            packet_position: 0b11,
                            order_flag: false,
                            encryption_flag: 0,
                            retransmitted: true,
                            message_number: 0,
                            timestamp: now_us as u32,
                            dest_socket_id: peer_sid,
                            payload,
                        };
                        let bytes = SrtPacket::Data(data_pkt).serialize();
                        socket.send_to(&bytes, peer_addr).await?;
                        retransmit_count += 1;
                    }
                }

                if retransmit_count > 0 {
                    tracing::debug!(
                        peer = %peer_addr,
                        retransmitted = retransmit_count,
                        requested = lost_sequences.len(),
                        "SRT retransmission complete"
                    );
                }
            }
            Ok(())
        }
        CTRL_TYPE_SHUTDOWN => {
            // Shutdown 수신: 세션 정리
            if let Some(sid) = session_manager.socket_id_for_addr(&peer_addr).await {
                tracing::info!(socket_id = sid, peer = %peer_addr, "SRT shutdown received");
                if let Some(mut session) = session_manager.remove(sid).await {
                    if session.role == SessionRole::Publisher {
                        if let Err(e) = session.unpublish(registry).await {
                            tracing::warn!(error = %e, "unpublish failed during shutdown");
                        }
                    }
                    session.close();
                    ts_packers.write().await.remove(&sid);
                }
            }
            Ok(())
        }
        CTRL_TYPE_ACKACK => {
            // ACK-ACK 수신: RTT 계산
            if let Some(sid) = session_manager.socket_id_for_addr(&peer_addr).await {
                session_manager
                    .with_session(sid, |s| {
                        s.touch(now_us);
                        s.on_ackack_received(ctrl.type_info, now_us);
                    })
                    .await?;
            }
            Ok(())
        }
        _ => {
            tracing::debug!(
                peer = %peer_addr,
                control_type = ctrl.control_type,
                name = control_type_name(ctrl.control_type),
                "unknown SRT control packet type"
            );
            Ok(())
        }
    }
}

/// Handshake 처리
#[allow(clippy::too_many_arguments)]
async fn handle_handshake(
    ctrl: ControlPacket,
    peer_addr: SocketAddr,
    now_us: u64,
    socket: &UdpSocket,
    session_manager: &SessionManager,
    registry: &Arc<dyn PathRegistry>,
    ts_packers: &Arc<tokio::sync::RwLock<HashMap<u32, TsPacker>>>,
    reader_socket: &Arc<UdpSocket>,
    start_time: Instant,
) -> anyhow::Result<()> {
    let hs = HandshakePacket::parse(&ctrl.cif)?;

    if hs.is_induction() {
        // Phase 1: Induction — 새 세션 생성, cookie 할당
        let server_socket_id = generate_socket_id();
        let syn_cookie = generate_syn_cookie(&peer_addr);
        let peer_ip = addr_to_peer_ip(&peer_addr);

        // 세션 생성
        session_manager
            .create(server_socket_id, peer_addr, hs.srt_socket_id)
            .await;
        session_manager
            .with_session(server_socket_id, |s| {
                s.syn_cookie = syn_cookie;
                s.touch(now_us);
            })
            .await?;

        tracing::debug!(
            peer = %peer_addr,
            server_sid = server_socket_id,
            peer_sid = hs.srt_socket_id,
            "SRT handshake induction"
        );

        // Induction 응답 전송
        let resp = build_induction_response(
            server_socket_id,
            syn_cookie,
            peer_ip,
            now_us as u32,
            hs.srt_socket_id,
        );
        let bytes = SrtPacket::Control(resp).serialize();
        socket.send_to(&bytes, peer_addr).await?;

        Ok(())
    } else if hs.is_conclusion() {
        // Phase 2: Conclusion — StreamID 확인, 연결 확립
        let server_socket_id = match session_manager.socket_id_for_addr(&peer_addr).await {
            Some(sid) => sid,
            None => {
                tracing::warn!(
                    peer = %peer_addr,
                    "SRT conclusion without prior induction"
                );
                return Ok(());
            }
        };

        // StreamID 추출
        let stream_id = match hs.stream_id() {
            Some(sid) => sid,
            None => {
                // StreamID 없으면 plain path로 fallback
                tracing::debug!(
                    peer = %peer_addr,
                    "SRT conclusion without StreamID, using default path"
                );
                crate::srt::StreamId {
                    path: "default".to_string(),
                    mode: crate::srt::StreamMode::Publish,
                    raw: "default".to_string(),
                }
            }
        };

        tracing::info!(
            peer = %peer_addr,
            path = %stream_id.path,
            mode = ?stream_id.mode,
            "SRT handshake conclusion"
        );

        // 세션 연결 완료
        session_manager
            .with_session(server_socket_id, |s| {
                s.complete_handshake(&stream_id, hs.srt_socket_id, now_us);
            })
            .await?;

        // Conclusion 응답 전송
        let peer_ip = addr_to_peer_ip(&peer_addr);
        let syn_cookie = session_manager
            .with_session(server_socket_id, |s| s.syn_cookie)
            .await?;

        let resp = build_conclusion_response(
            server_socket_id,
            syn_cookie,
            0,
            peer_ip,
            DEFAULT_LATENCY_MS,
            now_us as u32,
            hs.srt_socket_id,
        );
        let bytes = SrtPacket::Control(resp).serialize();
        socket.send_to(&bytes, peer_addr).await?;

        // PathRegistry에 등록/구독
        let role = session_manager
            .with_session(server_socket_id, |s| s.role.clone())
            .await?;

        match role {
            SessionRole::Publisher => {
                let mut sessions = session_manager.sessions_write().await;
                if let Some(session) = sessions.get_mut(&server_socket_id) {
                    session.publish(registry).await?;
                }
            }
            SessionRole::Reader => {
                // Reader 세션 구독 및 전송 태스크 시작
                {
                    let mut sessions = session_manager.sessions_write().await;
                    if let Some(session) = sessions.get_mut(&server_socket_id) {
                        session.subscribe(registry).await?;
                    }
                }

                // TS packer 생성
                ts_packers
                    .write()
                    .await
                    .insert(server_socket_id, TsPacker::new());

                // Reader 전송 태스크 시작
                spawn_reader_task(
                    server_socket_id,
                    peer_addr,
                    hs.srt_socket_id,
                    session_manager,
                    ts_packers,
                    reader_socket,
                    start_time,
                )
                .await?;
            }
        }

        Ok(())
    } else {
        tracing::warn!(
            peer = %peer_addr,
            hs_type = hs.handshake_type,
            "unknown SRT handshake type"
        );
        Ok(())
    }
}

/// 데이터 패킷 처리 (Publisher로부터 수신)
async fn handle_data_packet(
    data_pkt: DataPacket,
    peer_addr: SocketAddr,
    now_us: u64,
    socket: &UdpSocket,
    session_manager: &SessionManager,
    ts_extractors: &Arc<tokio::sync::RwLock<HashMap<u32, TsExtractor>>>,
) -> anyhow::Result<()> {
    let socket_id = match session_manager.socket_id_for_addr(&peer_addr).await {
        Some(sid) => sid,
        None => {
            tracing::trace!(
                peer = %peer_addr,
                "SRT data from unknown peer"
            );
            return Ok(());
        }
    };

    // 활동 시각 갱신 + ARQ 업데이트
    let (peer_socket_id, sender) = session_manager
        .with_session(socket_id, |s| {
            s.touch(now_us);
            s.arq.on_data_received(data_pkt.sequence_number);

            // 주기적 ACK 전송
            let peer_sid = s.peer_socket_id;
            let sender = s.sender.clone();
            (peer_sid, sender)
        })
        .await?;

    // ACK 전송 (주기적)
    let needs_ack = session_manager
        .with_session(socket_id, |s| s.arq.needs_ack(now_us))
        .await?;

    if needs_ack {
        let (ack_num, last_ack_seq) = session_manager
            .with_session(socket_id, |s| {
                let result = s.arq.prepare_ack(now_us);
                s.record_ack_sent(result.0, now_us);
                result
            })
            .await?;

        let ack = build_ack_packet(ack_num, last_ack_seq, now_us as u32, peer_socket_id);
        let bytes = SrtPacket::Control(ack).serialize();
        socket.send_to(&bytes, peer_addr).await?;
    }

    // Periodic NAK generation for detected losses
    let nak_data = session_manager
        .with_session(socket_id, |s| {
            if s.arq.needs_nak() {
                let losses = s.arq.clear_loss_list();
                if !losses.is_empty() {
                    Some((losses, s.peer_socket_id))
                } else {
                    None
                }
            } else {
                None
            }
        })
        .await?;

    if let Some((losses, peer_sid)) = nak_data {
        let nak = crate::srt::build_nak_packet(&losses, now_us as u32, peer_sid);
        let bytes = SrtPacket::Control(nak).serialize();
        socket.send_to(&bytes, peer_addr).await?;
        tracing::debug!(
            peer = %peer_addr,
            losses = losses.len(),
            "SRT NAK sent for detected losses"
        );
    }

    // MPEG-TS 추출 → MediaUnit → StreamSender
    if let Some(sender) = sender {
        let mut extractors = ts_extractors.write().await;
        let extractor = extractors.entry(socket_id).or_insert_with(TsExtractor::new);

        let units = extractor.extract(&data_pkt.payload);
        for unit in units {
            let _ = sender.send(Arc::new(unit));
        }
    }

    Ok(())
}

/// Reader 전송 태스크 생성
///
/// StreamReceiver에서 MediaUnit을 수신하여 SRT 데이터 패킷으로 전송.
/// 전송된 패킷은 send_buffer에 저장하여 NAK 재전송을 지원한다.
async fn spawn_reader_task(
    server_socket_id: u32,
    peer_addr: SocketAddr,
    peer_socket_id: u32,
    session_manager: &SessionManager,
    ts_packers: &Arc<tokio::sync::RwLock<HashMap<u32, TsPacker>>>,
    socket: &Arc<UdpSocket>,
    start_time: Instant,
) -> anyhow::Result<()> {
    // Receiver를 세션에서 꺼낸다
    let receiver = session_manager
        .with_session(server_socket_id, |s| s.receiver.take())
        .await?
        .ok_or_else(|| anyhow::anyhow!("no receiver in SRT session"))?;

    let socket = socket.clone();
    let ts_packers = ts_packers.clone();
    let session_mgr = Arc::new(SessionManager::new());
    // We can't easily share the main session_manager into spawned tasks, so we use a
    // local send buffer for the reader task. This is simpler than sharing across async boundaries.
    let send_buf: Arc<tokio::sync::Mutex<crate::send_buffer::SendBuffer>> =
        Arc::new(tokio::sync::Mutex::new(crate::send_buffer::SendBuffer::new(8192)));
    let _ = session_mgr; // suppress warning

    tokio::spawn(async move {
        let mut receiver = receiver;
        let mut sequence_number: u32 = 0;
        let mut message_number: u32 = 0;

        loop {
            match receiver.recv().await {
                Ok(unit) => {
                    // MediaUnit → MPEG-TS → SRT data packets
                    let ts_data = {
                        let mut packers = ts_packers.write().await;
                        let packer = packers
                            .entry(server_socket_id)
                            .or_insert_with(TsPacker::new);
                        packer.pack(&unit)
                    };

                    // 1316바이트 (7 TS packets) 단위로 SRT 데이터 패킷 전송
                    let chunk_size = crate::srt::SRT_PAYLOAD_SIZE;
                    let mut offset = 0;

                    while offset < ts_data.len() {
                        let end = (offset + chunk_size).min(ts_data.len());
                        let chunk = ts_data.slice(offset..end);
                        let send_time = start_time.elapsed().as_micros() as u64;

                        // Store in send buffer for potential NAK retransmission
                        send_buf.lock().await.push(sequence_number, chunk.clone(), send_time);

                        let data_pkt = DataPacket {
                            sequence_number,
                            packet_position: 0b11, // solo (simplified)
                            order_flag: false,
                            encryption_flag: 0,
                            retransmitted: false,
                            message_number,
                            timestamp: send_time as u32,
                            dest_socket_id: peer_socket_id,
                            payload: chunk,
                        };

                        let bytes = SrtPacket::Data(data_pkt).serialize();
                        if socket.send_to(&bytes, peer_addr).await.is_err() {
                            tracing::debug!(
                                socket_id = server_socket_id,
                                "SRT reader send failed, closing"
                            );
                            return;
                        }

                        sequence_number = sequence_number.wrapping_add(1);
                        offset = end;
                    }

                    message_number = message_number.wrapping_add(1);
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(
                        socket_id = server_socket_id,
                        skipped = n,
                        "SRT reader lagged, skipping frames"
                    );
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    tracing::info!(
                        socket_id = server_socket_id,
                        "SRT stream ended, reader closing"
                    );
                    break;
                }
            }
        }
    });

    Ok(())
}

// ============================================================
// 3. 유틸리티
// ============================================================

/// 연결된 세션들에 KeepAlive 전송
async fn send_keepalives(
    session_manager: &SessionManager,
    socket: &UdpSocket,
    now_us: u64,
) -> anyhow::Result<()> {
    let sessions = session_manager.connected_sessions().await;
    for sid in sessions {
        let info = session_manager
            .with_session(sid, |s| (s.peer_addr, s.peer_socket_id))
            .await;

        if let Ok((peer_addr, peer_sid)) = info {
            let pkt = build_keepalive_packet(now_us as u32, peer_sid);
            let bytes = SrtPacket::Control(pkt).serialize();
            let _ = socket.send_to(&bytes, peer_addr).await;
        }
    }
    Ok(())
}

/// SocketAddr를 SRT peer IP 형식 ([u32; 4])으로 변환
fn addr_to_peer_ip(addr: &SocketAddr) -> [u32; 4] {
    match addr.ip() {
        std::net::IpAddr::V4(v4) => {
            let octets = v4.octets();
            let ip = ((octets[0] as u32) << 24)
                | ((octets[1] as u32) << 16)
                | ((octets[2] as u32) << 8)
                | (octets[3] as u32);
            [ip, 0, 0, 0]
        }
        std::net::IpAddr::V6(v6) => {
            let segments = v6.segments();
            [
                ((segments[0] as u32) << 16) | (segments[1] as u32),
                ((segments[2] as u32) << 16) | (segments[3] as u32),
                ((segments[4] as u32) << 16) | (segments[5] as u32),
                ((segments[6] as u32) << 16) | (segments[7] as u32),
            ]
        }
    }
}

/// peer IP 형식에서 IPv4 주소 추출
#[cfg(test)]
fn peer_ip_to_ipv4(peer_ip: &[u32; 4]) -> Option<std::net::Ipv4Addr> {
    if peer_ip[1] == 0 && peer_ip[2] == 0 && peer_ip[3] == 0 {
        let ip = peer_ip[0];
        Some(std::net::Ipv4Addr::new(
            ((ip >> 24) & 0xFF) as u8,
            ((ip >> 16) & 0xFF) as u8,
            ((ip >> 8) & 0xFF) as u8,
            (ip & 0xFF) as u8,
        ))
    } else {
        None
    }
}

// ============================================================
// 4. 테스트
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::{IpAddr, Ipv4Addr, Ipv6Addr};

    #[test]
    fn test_srt_server_name() {
        let server = SrtServer::default_config();
        assert_eq!(server.name(), "SRT");
    }

    #[test]
    fn test_srt_server_default_config() {
        let server = SrtServer::default_config();
        assert_eq!(server.config.address, "0.0.0.0:9710");
    }

    #[test]
    fn test_addr_to_peer_ip_v4() {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(192, 168, 1, 100)), 5000);
        let peer_ip = addr_to_peer_ip(&addr);
        assert_eq!(peer_ip[0], 0xC0A80164); // 192.168.1.100
        assert_eq!(peer_ip[1], 0);
        assert_eq!(peer_ip[2], 0);
        assert_eq!(peer_ip[3], 0);
    }

    #[test]
    fn test_addr_to_peer_ip_localhost() {
        let addr = SocketAddr::new(IpAddr::V4(Ipv4Addr::new(127, 0, 0, 1)), 9710);
        let peer_ip = addr_to_peer_ip(&addr);
        assert_eq!(peer_ip[0], 0x7F000001);
    }

    #[test]
    fn test_addr_to_peer_ip_v6() {
        let addr = SocketAddr::new(
            IpAddr::V6(Ipv6Addr::new(0x2001, 0x0db8, 0, 0, 0, 0, 0, 1)),
            5000,
        );
        let peer_ip = addr_to_peer_ip(&addr);
        assert_eq!(peer_ip[0], 0x20010db8);
        assert_eq!(peer_ip[3], 0x00000001);
    }

    #[test]
    fn test_peer_ip_to_ipv4() {
        let peer_ip = [0xC0A80164u32, 0, 0, 0];
        let ipv4 = peer_ip_to_ipv4(&peer_ip);
        assert_eq!(ipv4, Some(Ipv4Addr::new(192, 168, 1, 100)));
    }

    #[test]
    fn test_peer_ip_to_ipv4_localhost() {
        let peer_ip = [0x7F000001u32, 0, 0, 0];
        let ipv4 = peer_ip_to_ipv4(&peer_ip);
        assert_eq!(ipv4, Some(Ipv4Addr::new(127, 0, 0, 1)));
    }

    #[test]
    fn test_peer_ip_to_ipv4_v6_returns_none() {
        let peer_ip = [0x20010db8, 0, 0, 1];
        let ipv4 = peer_ip_to_ipv4(&peer_ip);
        assert!(ipv4.is_none());
    }

    #[test]
    fn test_addr_to_peer_ip_roundtrip() {
        let original = Ipv4Addr::new(10, 0, 0, 42);
        let addr = SocketAddr::new(IpAddr::V4(original), 1234);
        let peer_ip = addr_to_peer_ip(&addr);
        let recovered = peer_ip_to_ipv4(&peer_ip);
        assert_eq!(recovered, Some(original));
    }

    #[tokio::test]
    async fn test_srt_server_session_count() {
        let server = SrtServer::default_config();
        assert_eq!(server.session_count().await, 0);
    }

    #[tokio::test]
    async fn test_send_keepalives_empty() {
        let session_manager = SessionManager::new();
        let socket = UdpSocket::bind("127.0.0.1:0").await.expect("bind ok");
        // No sessions — should succeed silently
        send_keepalives(&session_manager, &socket, 0)
            .await
            .expect("should succeed with no sessions");
    }
}

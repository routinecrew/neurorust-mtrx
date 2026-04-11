//! WebRTC PeerConnection 관리
//!
//! Publisher: 원격 Track 수신 → RTP 디패킷 → MediaUnit
//! Reader: MediaUnit → RTP 패킷 → 로컬 Track 전송

use std::sync::Arc;
use tokio::sync::Mutex;
use anyhow::{Context, Result};

use webrtc::api::media_engine::MediaEngine;
use webrtc::api::APIBuilder;
use webrtc::api::interceptor_registry::register_default_interceptors;
use webrtc::ice_transport::ice_server::RTCIceServer;
use webrtc::interceptor::registry::Registry;
use webrtc::peer_connection::configuration::RTCConfiguration;
use webrtc::peer_connection::peer_connection_state::RTCPeerConnectionState;
use webrtc::peer_connection::sdp::session_description::RTCSessionDescription;
use webrtc::peer_connection::RTCPeerConnection;
use webrtc::rtp_transceiver::rtp_codec::RTPCodecType;
use webrtc::track::track_local::track_local_static_rtp::TrackLocalStaticRTP;
use webrtc::track::track_local::{TrackLocal, TrackLocalWriter};

use crate::contracts::{
    CodecType, MediaUnit, StreamReceiver, StreamSender, TrackInfo,
};
use crate::codec;

/// WebRTC 세션 상태
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SessionState {
    /// SDP 교환 중
    Negotiating,
    /// ICE 연결 완료, 미디어 전송 중
    Connected,
    /// 연결 해제됨
    Disconnected,
}

/// WHIP Publisher 세션
pub struct PublisherSession {
    pub session_id: String,
    pub path: String,
    pub peer_connection: Arc<RTCPeerConnection>,
    pub state: Arc<Mutex<SessionState>>,
}

/// WHEP Reader 세션
pub struct ReaderSession {
    pub session_id: String,
    pub path: String,
    pub peer_connection: Arc<RTCPeerConnection>,
    pub state: Arc<Mutex<SessionState>>,
}

/// ICE 서버 설정으로 RTCConfiguration 생성
fn build_rtc_config(ice_servers: &[String]) -> RTCConfiguration {
    let servers = if ice_servers.is_empty() {
        vec![RTCIceServer {
            urls: vec!["stun:stun.l.google.com:19302".to_string()],
            ..Default::default()
        }]
    } else {
        ice_servers
            .iter()
            .map(|url| RTCIceServer {
                urls: vec![url.clone()],
                ..Default::default()
            })
            .collect()
    };

    RTCConfiguration {
        ice_servers: servers,
        ..Default::default()
    }
}

/// MediaEngine에 트랙 코덱 등록
fn register_codecs_for_tracks(
    media_engine: &mut MediaEngine,
    tracks: &[TrackInfo],
) -> Result<()> {
    for track in tracks {
        let capability = codec::track_to_capability(track);
        let rtp_type = codec::codec_rtp_type(&track.codec);

        media_engine
            .register_codec(
                webrtc::rtp_transceiver::rtp_codec::RTCRtpCodecParameters {
                    capability,
                    payload_type: 0, // 자동 할당
                    stats_id: String::new(),
                },
                rtp_type,
            )
            .context("failed to register codec")?;
    }
    Ok(())
}

/// 새 PeerConnection을 생성한다.
async fn create_peer_connection(
    ice_servers: &[String],
    tracks: &[TrackInfo],
) -> Result<Arc<RTCPeerConnection>> {
    let mut media_engine = MediaEngine::default();
    register_codecs_for_tracks(&mut media_engine, tracks)?;

    let mut registry = Registry::new();
    registry = register_default_interceptors(registry, &mut media_engine)
        .context("failed to register interceptors")?;

    let api = APIBuilder::new()
        .with_media_engine(media_engine)
        .with_interceptor_registry(registry)
        .build();

    let config = build_rtc_config(ice_servers);
    let pc = api
        .new_peer_connection(config)
        .await
        .context("failed to create peer connection")?;

    Ok(Arc::new(pc))
}

/// WHIP: Publisher용 PeerConnection을 생성하고 SDP answer를 반환한다.
///
/// 브라우저가 보낸 SDP offer를 받아서:
/// 1. PeerConnection 생성
/// 2. Remote Description 설정
/// 3. Answer 생성 및 반환
/// 4. 원격 트랙 수신 시 MediaUnit으로 변환하여 StreamSender에 전달
pub async fn create_publisher(
    session_id: String,
    path: String,
    offer_sdp: &str,
    ice_servers: &[String],
    sender: StreamSender,
    tracks: &[TrackInfo],
) -> Result<(PublisherSession, String)> {
    let pc = create_peer_connection(ice_servers, tracks).await?;
    let state = Arc::new(Mutex::new(SessionState::Negotiating));

    // 연결 상태 변화 콜백
    let state_clone = state.clone();
    let path_clone = path.clone();
    pc.on_peer_connection_state_change(Box::new(move |s: RTCPeerConnectionState| {
        let state_inner = state_clone.clone();
        let path_inner = path_clone.clone();
        Box::pin(async move {
            match s {
                RTCPeerConnectionState::Connected => {
                    tracing::info!(path = %path_inner, "publisher connected");
                    *state_inner.lock().await = SessionState::Connected;
                }
                RTCPeerConnectionState::Disconnected
                | RTCPeerConnectionState::Failed
                | RTCPeerConnectionState::Closed => {
                    tracing::info!(path = %path_inner, state = ?s, "publisher disconnected");
                    *state_inner.lock().await = SessionState::Disconnected;
                }
                _ => {}
            }
        })
    }));

    // 원격 트랙 수신 콜백 — 수신된 RTP를 MediaUnit으로 변환
    let sender_clone = sender.clone();
    pc.on_track(Box::new(move |track, _receiver, _transceiver| {
        let tx = sender_clone.clone();
        Box::pin(async move {
            let codec_type = codec::mime_to_codec(&track.codec().capability.mime_type)
                .unwrap_or(CodecType::H264);
            let track_id = if track.kind() == RTPCodecType::Video {
                0u8
            } else {
                1u8
            };

            tracing::info!(
                codec = ?codec_type,
                track_id = track_id,
                "receiving remote track"
            );

            let mut buf = vec![0u8; 1500];
            loop {
                match track.read(&mut buf).await {
                    Ok((pkt, _attributes)) => {
                        // Use RTP timestamp from packet header
                        let rtp_timestamp = pkt.header.timestamp as u64;

                        // Detect keyframe from payload NAL type
                        let is_keyframe =
                            crate::rtp_packetizer::detect_keyframe(&pkt.payload, &codec_type);

                        let unit = MediaUnit {
                            pts: rtp_timestamp,
                            dts: None,
                            track_id,
                            codec: codec_type.clone(),
                            keyframe: is_keyframe,
                            payload: bytes::Bytes::from(pkt.payload.to_vec()),
                        };
                        if tx.send(Arc::new(unit)).is_err() {
                            tracing::debug!("no subscribers, stopping track read");
                            break;
                        }
                    }
                    Err(e) => {
                        tracing::debug!(error = %e, "track read ended");
                        break;
                    }
                }
            }
        })
    }));

    // SDP 교환
    let offer = RTCSessionDescription::offer(offer_sdp.to_string())
        .context("invalid SDP offer")?;
    pc.set_remote_description(offer)
        .await
        .context("failed to set remote description")?;

    let answer = pc
        .create_answer(None)
        .await
        .context("failed to create answer")?;

    pc.set_local_description(answer.clone())
        .await
        .context("failed to set local description")?;

    let answer_sdp = answer.sdp;

    let session = PublisherSession {
        session_id,
        path,
        peer_connection: pc,
        state,
    };

    Ok((session, answer_sdp))
}

/// WHEP: Reader용 PeerConnection을 생성하고 SDP answer를 반환한다.
///
/// 1. PeerConnection 생성
/// 2. 로컬 트랙 추가 (TrackInfo 기반)
/// 3. SDP offer 설정 → answer 생성
/// 4. StreamReceiver에서 MediaUnit을 받아 로컬 트랙으로 전달
pub async fn create_reader(
    session_id: String,
    path: String,
    offer_sdp: &str,
    ice_servers: &[String],
    mut receiver: StreamReceiver,
    tracks: &[TrackInfo],
) -> Result<(ReaderSession, String)> {
    let pc = create_peer_connection(ice_servers, tracks).await?;
    let state = Arc::new(Mutex::new(SessionState::Negotiating));

    // 연결 상태 콜백
    let state_clone = state.clone();
    let path_clone = path.clone();
    pc.on_peer_connection_state_change(Box::new(move |s: RTCPeerConnectionState| {
        let state_inner = state_clone.clone();
        let path_inner = path_clone.clone();
        Box::pin(async move {
            match s {
                RTCPeerConnectionState::Connected => {
                    tracing::info!(path = %path_inner, "reader connected");
                    *state_inner.lock().await = SessionState::Connected;
                }
                RTCPeerConnectionState::Disconnected
                | RTCPeerConnectionState::Failed
                | RTCPeerConnectionState::Closed => {
                    tracing::info!(path = %path_inner, state = ?s, "reader disconnected");
                    *state_inner.lock().await = SessionState::Disconnected;
                }
                _ => {}
            }
        })
    }));

    // 로컬 트랙 생성 및 추가
    let mut local_tracks: Vec<Arc<TrackLocalStaticRTP>> = Vec::new();
    for track_info in tracks {
        let id = format!("track-{}", track_info.track_id);
        let stream_id = format!("stream-{}", path);

        let capability = codec::track_to_capability(track_info);

        let local_track = Arc::new(TrackLocalStaticRTP::new(
            capability,
            id,
            stream_id,
        ));

        let rtp_sender = pc
            .add_track(Arc::clone(&local_track) as Arc<dyn TrackLocal + Send + Sync>)
            .await
            .context("failed to add local track")?;

        // Read and process RTCP feedback (PLI, NACK, FIR)
        let track_path = path.clone();
        tokio::spawn(async move {
            let mut buf = vec![0u8; 1500];
            while let Ok((pkts, _)) = rtp_sender.read(&mut buf).await {
                for pkt in &pkts {
                    // Use Debug formatting to identify RTCP packet types
                    let debug_str = format!("{:?}", pkt);
                    if debug_str.contains("PictureLossIndication") {
                        tracing::debug!(path = %track_path, "RTCP PLI received");
                    } else if debug_str.contains("FullIntraRequest") {
                        tracing::debug!(path = %track_path, "RTCP FIR received");
                    } else if debug_str.contains("TransportLayerNack") {
                        tracing::debug!(path = %track_path, "RTCP NACK received");
                    } else if debug_str.contains("ReceiverReport") {
                        tracing::trace!(path = %track_path, "RTCP RR received");
                    } else {
                        tracing::trace!(path = %track_path, pkt = ?pkt, "RTCP packet received");
                    }
                }
            }
        });

        local_tracks.push(local_track);
    }

    // SDP 교환
    let offer = RTCSessionDescription::offer(offer_sdp.to_string())
        .context("invalid SDP offer")?;
    pc.set_remote_description(offer)
        .await
        .context("failed to set remote description")?;

    let answer = pc
        .create_answer(None)
        .await
        .context("failed to create answer")?;

    pc.set_local_description(answer.clone())
        .await
        .context("failed to set local description")?;

    let answer_sdp = answer.sdp;

    // MediaUnit → 로컬 트랙으로 포워딩하는 태스크
    let pc_clone = pc.clone();
    let tracks_for_forward = tracks.to_vec();
    tokio::spawn(async move {
        loop {
            match receiver.recv().await {
                Ok(unit) => {
                    let track_idx = unit.track_id as usize;
                    if track_idx < local_tracks.len() {
                        // Packetize MediaUnit payload for RTP transmission
                        let codec = if track_idx < tracks_for_forward.len() {
                            &tracks_for_forward[track_idx].codec
                        } else {
                            &crate::contracts::CodecType::H264
                        };
                        let rtp_payloads = crate::rtp_packetizer::packetize(&unit.payload, codec);

                        for rtp_payload in rtp_payloads {
                            if let Err(e) = local_tracks[track_idx]
                                .write(&rtp_payload)
                                .await
                            {
                                tracing::debug!(error = %e, "failed to write to local track");
                                break;
                            }
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    tracing::info!("stream closed, stopping reader forwarding");
                    break;
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "reader lagged, skipping frames");
                }
            }

            // PeerConnection이 닫혔으면 중단
            if pc_clone.connection_state() == RTCPeerConnectionState::Closed
                || pc_clone.connection_state() == RTCPeerConnectionState::Failed
            {
                break;
            }
        }
    });

    let session = ReaderSession {
        session_id,
        path,
        peer_connection: pc,
        state,
    };

    Ok((session, answer_sdp))
}

/// PeerConnection을 정리한다.
pub async fn close_session(pc: &RTCPeerConnection) -> Result<()> {
    pc.close().await.context("failed to close peer connection")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_rtc_config_default() {
        let config = build_rtc_config(&[]);
        assert_eq!(config.ice_servers.len(), 1);
        assert_eq!(
            config.ice_servers[0].urls[0],
            "stun:stun.l.google.com:19302"
        );
    }

    #[test]
    fn test_build_rtc_config_custom() {
        let servers = vec![
            "stun:stun1.example.com:3478".to_string(),
            "turn:turn.example.com:3478".to_string(),
        ];
        let config = build_rtc_config(&servers);
        assert_eq!(config.ice_servers.len(), 2);
    }

    #[test]
    fn test_session_state() {
        assert_eq!(SessionState::Negotiating, SessionState::Negotiating);
        assert_ne!(SessionState::Connected, SessionState::Disconnected);
    }

    #[tokio::test]
    async fn test_register_codecs() {
        let tracks = vec![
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
                codec: CodecType::Opus,
                clock_rate: 48000,
                width: None,
                height: None,
                sample_rate: Some(48000),
                channels: Some(2),
                extra_data: None,
            },
        ];

        let mut me = MediaEngine::default();
        let result = register_codecs_for_tracks(&mut me, &tracks);
        assert!(result.is_ok());
    }
}

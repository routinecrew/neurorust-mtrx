//! RTMP TCP server
//!
//! `ProtocolServer` trait implementation. Handles RTMP connections for both
//! publishing (ingest) and playing (egress) of media streams.
//! Includes connection timeouts, bandwidth metering, onMetaData handling,
//! and Enhanced RTMP codec detection.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use bytes::{Buf, Bytes, BytesMut};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Notify;

use mtrx_core::{CodecType, MediaUnit, PathRegistry, ProtocolServer};
use mtrx_core::contracts::RtmpConfig;

use crate::rtmp::{
    self, Amf0Value, ChunkBasicHeader, ChunkMessageHeader, Handshake,
    RtmpMessage,
};
use crate::session::{SessionManager, SessionRole, SessionState};

/// Handshake timeout per phase (C0+C1 or C2).
const HANDSHAKE_TIMEOUT: Duration = Duration::from_secs(10);

/// Read timeout for message processing (clients should send keepalive or data).
const MESSAGE_READ_TIMEOUT: Duration = Duration::from_secs(30);

/// Idle timeout: teardown if no data for this duration.
const IDLE_TIMEOUT: Duration = Duration::from_secs(60);

/// Default Window Acknowledgement Size (2.5 MB, same as MediaMTX).
const DEFAULT_WINDOW_ACK_SIZE: u32 = 2_500_000;

/// RTMP server implementation.
pub struct RtmpServer {
    config: RtmpConfig,
    session_manager: Arc<SessionManager>,
    shutdown: Arc<Notify>,
}

impl RtmpServer {
    /// Create a new RTMP server with the given configuration.
    pub fn new(config: RtmpConfig) -> Self {
        Self {
            config,
            session_manager: Arc::new(SessionManager::new()),
            shutdown: Arc::new(Notify::new()),
        }
    }

    /// Create with default configuration (0.0.0.0:1935).
    pub fn default_config() -> Self {
        Self::new(RtmpConfig {
            address: "0.0.0.0:1935".to_string(),
            tls: None,
        })
    }
}

#[async_trait]
impl ProtocolServer for RtmpServer {
    async fn start(&self, registry: Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let listener = tokio::net::TcpListener::bind(&self.config.address).await?;
        tracing::info!(address = %self.config.address, "RTMP server started");

        let shutdown = self.shutdown.clone();
        let session_manager = self.session_manager.clone();

        tokio::spawn(async move {
            loop {
                tokio::select! {
                    accept_result = listener.accept() => {
                        match accept_result {
                            Ok((stream, addr)) => {
                                tracing::info!(%addr, "new RTMP connection");
                                let registry = registry.clone();
                                let mgr = session_manager.clone();
                                tokio::spawn(async move {
                                    if let Err(e) = handle_connection(stream, registry, mgr).await {
                                        tracing::warn!(%addr, error = %e, "RTMP connection error");
                                    }
                                    tracing::debug!(%addr, "RTMP connection closed");
                                });
                            }
                            Err(e) => {
                                tracing::warn!(error = %e, "RTMP accept error");
                            }
                        }
                    }
                    _ = shutdown.notified() => {
                        tracing::info!("RTMP server shutting down");
                        break;
                    }
                }
            }
        });

        Ok(())
    }

    async fn stop(&self) -> anyhow::Result<()> {
        self.shutdown.notify_one();
        tracing::info!("RTMP server stop requested");
        Ok(())
    }

    fn name(&self) -> &'static str {
        "RTMP"
    }
}

/// Per-chunk-stream state for reassembling multi-chunk messages.
#[derive(Clone, Debug, Default)]
struct ChunkStreamState {
    /// Last received message header for this chunk stream
    header: ChunkMessageHeader,
    /// Buffer for assembling a complete message from multiple chunks
    payload_buf: Vec<u8>,
}

/// Per-connection bandwidth acknowledgement state.
struct AckState {
    /// Total bytes received on this connection
    bytes_received: u64,
    /// Byte count when last Acknowledgement was sent
    last_ack_sent_at: u64,
    /// Window ack size for this connection
    window_ack_size: u32,
}

impl AckState {
    fn new() -> Self {
        Self {
            bytes_received: 0,
            last_ack_sent_at: 0,
            window_ack_size: DEFAULT_WINDOW_ACK_SIZE,
        }
    }

    /// Record bytes received and return whether an Ack should be sent.
    fn record_received(&mut self, n: u64) -> bool {
        self.bytes_received = self.bytes_received.wrapping_add(n);
        self.bytes_received - self.last_ack_sent_at >= self.window_ack_size as u64
    }

    /// Build and return an Acknowledgement message, updating internal state.
    fn build_ack_message(&mut self) -> anyhow::Result<Bytes> {
        self.last_ack_sent_at = self.bytes_received;
        let seq = self.bytes_received as u32; // wraps at 4GB, per RTMP spec
        let msg = RtmpMessage::Ack(seq);
        let (type_id, payload) = msg.serialize()?;
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: payload.len() as u32,
            message_type_id: type_id,
            message_stream_id: 0,
        };
        let chunk = rtmp::serialize_chunk(2, &header, &payload, 4096);
        Ok(chunk.freeze())
    }
}

/// Handle a single RTMP client connection.
async fn handle_connection(
    mut stream: TcpStream,
    registry: Arc<dyn PathRegistry>,
    session_manager: Arc<SessionManager>,
) -> anyhow::Result<()> {
    let mut buf = BytesMut::with_capacity(8192);
    let mut handshake = Handshake::new();

    // Track per-chunk-stream state for message reassembly
    let mut chunk_streams: HashMap<u32, ChunkStreamState> = HashMap::new();
    let mut chunk_size: u32 = rtmp::DEFAULT_CHUNK_SIZE;
    let mut ack_state = AckState::new();

    let session_id = session_manager
        .create(SessionRole::Publisher, String::new())
        .await;
    let mut app_name = String::new();
    let mut stream_key = String::new();

    // --- Handshake Phase ---
    loop {
        let read_result = tokio::time::timeout(
            HANDSHAKE_TIMEOUT,
            stream.read_buf(&mut buf),
        )
        .await;

        let n = match read_result {
            Ok(Ok(n)) => n,
            Ok(Err(e)) => {
                session_manager.remove(&session_id).await;
                return Err(e.into());
            }
            Err(_) => {
                tracing::warn!(session_id = %session_id, "handshake timeout");
                session_manager.remove(&session_id).await;
                return Ok(());
            }
        };

        if n == 0 {
            break;
        }

        ack_state.record_received(n as u64);

        if let Some(response) = handshake.process(&mut buf)? {
            if !response.is_empty() {
                stream.write_all(&response).await?;
            }
            if handshake.is_done() {
                session_manager
                    .with_session(&session_id, |s| {
                        s.state = SessionState::Connected;
                    })
                    .await?;
                break;
            }
        }
    }

    if !handshake.is_done() {
        // Connection closed during handshake
        session_manager.remove(&session_id).await;
        return Ok(());
    }

    // --- Message Processing Phase ---
    let idle_sleep = tokio::time::sleep(IDLE_TIMEOUT);
    tokio::pin!(idle_sleep);

    loop {
        // Read more data if buffer is empty
        if buf.is_empty() {
            let read_result = tokio::select! {
                biased;
                result = tokio::time::timeout(MESSAGE_READ_TIMEOUT, stream.read_buf(&mut buf)) => {
                    match result {
                        Ok(Ok(n)) => {
                            if n == 0 {
                                break; // Connection closed
                            }
                            // Reset idle timer on data received
                            idle_sleep.as_mut().reset(tokio::time::Instant::now() + IDLE_TIMEOUT);
                            ack_state.record_received(n as u64);
                            // Check if we need to send an ack
                            if ack_state.record_received(0) {
                                if let Ok(ack_data) = ack_state.build_ack_message() {
                                    let _ = stream.write_all(&ack_data).await;
                                }
                            }
                            Ok(n)
                        }
                        Ok(Err(e)) => Err(e),
                        Err(_) => {
                            tracing::debug!(session_id = %session_id, "message read timeout");
                            break;
                        }
                    }
                }
                _ = &mut idle_sleep => {
                    tracing::warn!(session_id = %session_id, "idle timeout, closing connection");
                    break;
                }
            };

            if let Err(e) = read_result {
                tracing::warn!(session_id = %session_id, error = %e, "read error");
                break;
            }
        }

        // Try to parse a chunk
        let chunk_result = parse_chunk(&buf, chunk_size, &chunk_streams);

        match chunk_result {
            Ok(Some((chunk_stream_id, header, payload, consumed))) => {
                buf.advance(consumed);

                // Update chunk stream state
                let cs_state = chunk_streams.entry(chunk_stream_id).or_default();
                cs_state.header = header.clone();

                // Check if we have a complete message
                if let Some(complete_payload) = assemble_payload(
                    cs_state,
                    &header,
                    &payload,
                    chunk_size,
                ) {
                    let msg_payload = Bytes::from(complete_payload);

                    // Parse and handle the message
                    match RtmpMessage::parse(header.message_type_id, &msg_payload) {
                        Ok(msg) => {
                            let response = handle_message(
                                &msg,
                                &session_id,
                                &mut app_name,
                                &mut stream_key,
                                &mut chunk_size,
                                &mut ack_state,
                                &session_manager,
                                &registry,
                            )
                            .await?;

                            if let Some(resp_data) = response {
                                stream.write_all(&resp_data).await?;
                            }

                            // If this is a play command, start streaming to the reader
                            if is_play_active(&session_id, &session_manager).await {
                                let reader_path = session_manager
                                    .with_session(&session_id, |s| s.path.clone())
                                    .await?;
                                let (video_seq, audio_seq) =
                                    session_manager.find_seq_headers(&reader_path).await;
                                let metadata_raw =
                                    session_manager.find_metadata_raw(&reader_path).await;
                                stream_to_reader(
                                    &mut stream,
                                    &session_id,
                                    &session_manager,
                                    chunk_size,
                                    video_seq,
                                    audio_seq,
                                    metadata_raw,
                                )
                                .await?;
                                break;
                            }

                            // Handle audio/video data from publisher
                            match msg {
                                RtmpMessage::Audio(data) | RtmpMessage::Video(data) => {
                                    handle_media_data(
                                        header.message_type_id,
                                        &data,
                                        header.timestamp,
                                        &session_id,
                                        &session_manager,
                                    )
                                    .await?;
                                }
                                _ => {}
                            }
                        }
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to parse RTMP message");
                        }
                    }
                }
            }
            Ok(None) => {
                // Need more data
                let read_result = tokio::time::timeout(
                    MESSAGE_READ_TIMEOUT,
                    stream.read_buf(&mut buf),
                )
                .await;

                match read_result {
                    Ok(Ok(n)) => {
                        if n == 0 {
                            break;
                        }
                        idle_sleep.as_mut().reset(tokio::time::Instant::now() + IDLE_TIMEOUT);
                        ack_state.record_received(n as u64);
                    }
                    Ok(Err(e)) => {
                        tracing::warn!(error = %e, "read error");
                        break;
                    }
                    Err(_) => {
                        tracing::debug!(session_id = %session_id, "read timeout waiting for chunk data");
                        break;
                    }
                }
            }
            Err(e) => {
                tracing::warn!(error = %e, "chunk parse error");
                break;
            }
        }
    }

    // Cleanup session
    if let Some(session) = session_manager.remove(&session_id).await {
        if session.role == SessionRole::Publisher && session.state == SessionState::Active {
            if let Err(e) = session.unpublish(&registry).await {
                tracing::warn!(error = %e, "unpublish failed during cleanup");
            }
        }
    }

    Ok(())
}

/// Parse a single chunk from the buffer.
///
/// Returns `(chunk_stream_id, header, payload_fragment, bytes_consumed)`.
#[allow(clippy::type_complexity)]
fn parse_chunk(
    buf: &[u8],
    chunk_size: u32,
    chunk_streams: &HashMap<u32, ChunkStreamState>,
) -> anyhow::Result<Option<(u32, ChunkMessageHeader, Vec<u8>, usize)>> {
    if buf.is_empty() {
        return Ok(None);
    }

    // Parse chunk basic header
    let (basic_header, bh_consumed) = match ChunkBasicHeader::parse(buf)? {
        Some(result) => result,
        None => return Ok(None),
    };

    let rest = &buf[bh_consumed..];
    let prev_header = chunk_streams
        .get(&basic_header.chunk_stream_id)
        .map(|cs| &cs.header);

    // Parse message header
    let (msg_header, mh_consumed) =
        match ChunkMessageHeader::parse(rest, basic_header.chunk_type, prev_header)? {
            Some(result) => result,
            None => return Ok(None),
        };

    // Determine how much payload to read for this chunk.
    // For continuation chunks (fmt 3), we must account for bytes already buffered
    // so we only read the remaining portion, not a full chunk_size.
    let payload_start = bh_consumed + mh_consumed;
    let msg_len = msg_header.message_length as usize;
    let already_buffered = chunk_streams
        .get(&basic_header.chunk_stream_id)
        .map(|cs| cs.payload_buf.len())
        .unwrap_or(0);
    let remaining_msg_bytes = msg_len.saturating_sub(already_buffered);
    let chunk_payload_len = std::cmp::min(remaining_msg_bytes, chunk_size as usize);

    if buf.len() < payload_start + chunk_payload_len {
        return Ok(None); // need more data
    }

    let payload = buf[payload_start..payload_start + chunk_payload_len].to_vec();
    let total_consumed = payload_start + chunk_payload_len;

    Ok(Some((
        basic_header.chunk_stream_id,
        msg_header,
        payload,
        total_consumed,
    )))
}

/// Assemble payload fragments into a complete message.
///
/// For single-chunk messages, returns the payload directly.
/// For multi-chunk messages, accumulates fragments until complete.
fn assemble_payload(
    cs_state: &mut ChunkStreamState,
    header: &ChunkMessageHeader,
    fragment: &[u8],
    _chunk_size: u32,
) -> Option<Vec<u8>> {
    let msg_len = header.message_length as usize;

    if fragment.len() >= msg_len {
        // Single chunk contains the entire message
        cs_state.payload_buf.clear();
        return Some(fragment[..msg_len].to_vec());
    }

    // Multi-chunk: accumulate
    cs_state.payload_buf.extend_from_slice(fragment);

    if cs_state.payload_buf.len() >= msg_len {
        let complete = cs_state.payload_buf[..msg_len].to_vec();
        cs_state.payload_buf.clear();
        Some(complete)
    } else {
        None // Still waiting for more chunks
    }
}

/// Handle a parsed RTMP message. Returns optional response data to send.
#[allow(clippy::too_many_arguments)]
async fn handle_message(
    msg: &RtmpMessage,
    session_id: &str,
    app_name: &mut String,
    stream_key: &mut String,
    chunk_size: &mut u32,
    ack_state: &mut AckState,
    session_manager: &Arc<SessionManager>,
    registry: &Arc<dyn PathRegistry>,
) -> anyhow::Result<Option<Bytes>> {
    match msg {
        RtmpMessage::SetChunkSize(size) => {
            *chunk_size = *size;
            session_manager
                .with_session(session_id, |s| {
                    s.chunk_size = *size;
                })
                .await?;
            tracing::debug!(chunk_size = size, "client set chunk size");
            Ok(None)
        }

        RtmpMessage::WindowAckSize(size) => {
            ack_state.window_ack_size = *size;
            tracing::debug!(window_ack_size = size, "received window ack size");
            Ok(None)
        }

        RtmpMessage::Ack(seq) => {
            tracing::debug!(sequence_number = seq, "received acknowledgement from client");
            Ok(None)
        }

        RtmpMessage::DataMessage(values) => {
            handle_data_message(values, session_id, session_manager).await
        }

        RtmpMessage::Command(values) => {
            let cmd_name = values
                .first()
                .and_then(|v| v.as_str())
                .unwrap_or("");

            match cmd_name {
                "connect" => {
                    handle_connect(values, session_id, app_name, session_manager).await
                }
                "createStream" => {
                    handle_create_stream(values, session_id, session_manager).await
                }
                "publish" => {
                    handle_publish(values, session_id, app_name, stream_key, session_manager, registry).await
                }
                "play" => {
                    handle_play(values, session_id, app_name, stream_key, session_manager, registry).await
                }
                "deleteStream" | "closeStream" | "FCUnpublish" => {
                    tracing::debug!(command = cmd_name, "received stream control command");
                    Ok(None)
                }
                "releaseStream" | "FCPublish" => {
                    // Respond with _result
                    let txn_id = values.get(1).and_then(|v| v.as_number()).unwrap_or(0.0);
                    let response = build_command_response("_result", txn_id, None)?;
                    Ok(Some(response))
                }
                _ => {
                    tracing::debug!(command = cmd_name, "unhandled RTMP command");
                    Ok(None)
                }
            }
        }

        RtmpMessage::UserControl(_, _) => Ok(None),

        _ => Ok(None),
    }
}

/// Handle DataMessage (AMF0 type 18): @setDataFrame / onMetaData.
async fn handle_data_message(
    values: &[Amf0Value],
    session_id: &str,
    session_manager: &Arc<SessionManager>,
) -> anyhow::Result<Option<Bytes>> {
    let first_str = values.first().and_then(|v| v.as_str()).unwrap_or("");

    if first_str == "@setDataFrame" || first_str == "onMetaData" {
        tracing::info!(session_id = %session_id, "received onMetaData");

        // Serialize the raw data message for forwarding to readers
        let mut raw_buf = BytesMut::new();
        for v in values {
            v.encode(&mut raw_buf);
        }
        let raw_bytes = raw_buf.freeze();

        session_manager
            .with_session(session_id, |s| {
                s.store_metadata(values, raw_bytes);
            })
            .await?;

        // Log key metadata values
        session_manager
            .with_session(session_id, |s| {
                if let Some(ref meta) = s.metadata {
                    let width = meta.get("width").and_then(|v| v.as_number());
                    let height = meta.get("height").and_then(|v| v.as_number());
                    let fps = meta.get("framerate").and_then(|v| v.as_number());
                    tracing::info!(
                        width = ?width,
                        height = ?height,
                        framerate = ?fps,
                        video_codec = ?s.detected_video_codec,
                        "stream metadata"
                    );
                }
            })
            .await?;
    } else {
        tracing::debug!(first_str = first_str, "unhandled data message");
    }

    Ok(None)
}

/// Handle the "connect" RTMP command.
async fn handle_connect(
    values: &[Amf0Value],
    session_id: &str,
    app_name: &mut String,
    session_manager: &Arc<SessionManager>,
) -> anyhow::Result<Option<Bytes>> {
    // Extract app name from command object
    if let Some(obj) = values.get(2) {
        if let Some(app) = obj.get_property("app") {
            if let Some(name) = app.as_str() {
                *app_name = name.to_string();
            }
        }
    }

    let txn_id = values.get(1).and_then(|v| v.as_number()).unwrap_or(1.0);

    session_manager
        .with_session(session_id, |s| {
            s.state = SessionState::Connected;
        })
        .await?;

    tracing::info!(app = %app_name, "RTMP connect");

    // Build response: WindowAckSize + SetPeerBandwidth + SetChunkSize + _result
    let mut response = BytesMut::new();

    // Window Acknowledgement Size (5)
    let (type_id, payload) = RtmpMessage::WindowAckSize(DEFAULT_WINDOW_ACK_SIZE).serialize()?;
    let header = ChunkMessageHeader {
        timestamp: 0,
        message_length: payload.len() as u32,
        message_type_id: type_id,
        message_stream_id: 0,
    };
    response.extend_from_slice(&rtmp::serialize_chunk(2, &header, &payload, 4096));

    // Set Peer Bandwidth (6)
    let (type_id, payload) = RtmpMessage::SetPeerBandwidth(DEFAULT_WINDOW_ACK_SIZE, 2).serialize()?;
    let header = ChunkMessageHeader {
        timestamp: 0,
        message_length: payload.len() as u32,
        message_type_id: type_id,
        message_stream_id: 0,
    };
    response.extend_from_slice(&rtmp::serialize_chunk(2, &header, &payload, 4096));

    // Set Chunk Size (1)
    let (type_id, payload) = RtmpMessage::SetChunkSize(4096).serialize()?;
    let header = ChunkMessageHeader {
        timestamp: 0,
        message_length: payload.len() as u32,
        message_type_id: type_id,
        message_stream_id: 0,
    };
    response.extend_from_slice(&rtmp::serialize_chunk(2, &header, &payload, 4096));

    // _result command
    let result_values = vec![
        Amf0Value::String("_result".to_string()),
        Amf0Value::Number(txn_id),
        Amf0Value::Object(vec![
            ("fmsVer".to_string(), Amf0Value::String("FMS/5,0,17".to_string())),
            ("capabilities".to_string(), Amf0Value::Number(31.0)),
        ]),
        Amf0Value::Object(vec![
            ("level".to_string(), Amf0Value::String("status".to_string())),
            ("code".to_string(), Amf0Value::String("NetConnection.Connect.Success".to_string())),
            ("description".to_string(), Amf0Value::String("Connection succeeded".to_string())),
            ("objectEncoding".to_string(), Amf0Value::Number(0.0)),
        ]),
    ];

    let mut cmd_buf = BytesMut::new();
    for v in &result_values {
        v.encode(&mut cmd_buf);
    }
    let cmd_payload = cmd_buf.freeze();

    let header = ChunkMessageHeader {
        timestamp: 0,
        message_length: cmd_payload.len() as u32,
        message_type_id: 20, // Command
        message_stream_id: 0,
    };
    response.extend_from_slice(&rtmp::serialize_chunk(3, &header, &cmd_payload, 4096));

    Ok(Some(response.freeze()))
}

/// Handle the "createStream" RTMP command.
async fn handle_create_stream(
    values: &[Amf0Value],
    session_id: &str,
    session_manager: &Arc<SessionManager>,
) -> anyhow::Result<Option<Bytes>> {
    let txn_id = values.get(1).and_then(|v| v.as_number()).unwrap_or(2.0);

    session_manager
        .with_session(session_id, |s| {
            s.state = SessionState::StreamCreated;
        })
        .await?;

    // _result with stream ID = 1
    let result_values = vec![
        Amf0Value::String("_result".to_string()),
        Amf0Value::Number(txn_id),
        Amf0Value::Null,
        Amf0Value::Number(1.0), // stream ID
    ];

    let mut cmd_buf = BytesMut::new();
    for v in &result_values {
        v.encode(&mut cmd_buf);
    }
    let cmd_payload = cmd_buf.freeze();

    let header = ChunkMessageHeader {
        timestamp: 0,
        message_length: cmd_payload.len() as u32,
        message_type_id: 20,
        message_stream_id: 0,
    };
    let chunk = rtmp::serialize_chunk(3, &header, &cmd_payload, 4096);

    Ok(Some(chunk.freeze()))
}

/// Handle the "publish" RTMP command.
async fn handle_publish(
    values: &[Amf0Value],
    session_id: &str,
    app_name: &str,
    stream_key: &mut String,
    session_manager: &Arc<SessionManager>,
    registry: &Arc<dyn PathRegistry>,
) -> anyhow::Result<Option<Bytes>> {
    // Extract stream key (3rd argument after txn_id and null)
    if let Some(key) = values.get(3).and_then(|v| v.as_str()) {
        *stream_key = key.to_string();
    }

    let path = if app_name.is_empty() {
        stream_key.clone()
    } else {
        format!("{}/{}", app_name, stream_key)
    };

    tracing::info!(path = %path, "RTMP publish");

    // Update session
    {
        let mut sessions = session_manager.sessions_write().await;
        if let Some(session) = sessions.get_mut(session_id) {
            session.set_path(path.clone());
            session.role = SessionRole::Publisher;
            session.publish(registry).await?;
        }
    }

    // onStatus response
    let status = build_on_status(
        "NetStream.Publish.Start",
        &format!("{} is now published", path),
    )?;

    Ok(Some(status))
}

/// Handle the "play" RTMP command.
async fn handle_play(
    values: &[Amf0Value],
    session_id: &str,
    app_name: &str,
    stream_key: &mut String,
    session_manager: &Arc<SessionManager>,
    registry: &Arc<dyn PathRegistry>,
) -> anyhow::Result<Option<Bytes>> {
    // Extract stream name (3rd argument)
    if let Some(name) = values.get(3).and_then(|v| v.as_str()) {
        *stream_key = name.to_string();
    }

    let path = if app_name.is_empty() {
        stream_key.clone()
    } else {
        format!("{}/{}", app_name, stream_key)
    };

    tracing::info!(path = %path, "RTMP play");

    // Update session
    {
        let mut sessions = session_manager.sessions_write().await;
        if let Some(session) = sessions.get_mut(session_id) {
            session.set_path(path.clone());
            session.role = SessionRole::Reader;
            session.subscribe(registry).await?;
        }
    }

    // onStatus response
    let status = build_on_status(
        "NetStream.Play.Start",
        &format!("Started playing {}", path),
    )?;

    Ok(Some(status))
}

/// Build an onStatus command response.
fn build_on_status(code: &str, description: &str) -> anyhow::Result<Bytes> {
    let values = vec![
        Amf0Value::String("onStatus".to_string()),
        Amf0Value::Number(0.0),
        Amf0Value::Null,
        Amf0Value::Object(vec![
            ("level".to_string(), Amf0Value::String("status".to_string())),
            ("code".to_string(), Amf0Value::String(code.to_string())),
            ("description".to_string(), Amf0Value::String(description.to_string())),
        ]),
    ];

    let mut cmd_buf = BytesMut::new();
    for v in &values {
        v.encode(&mut cmd_buf);
    }
    let cmd_payload = cmd_buf.freeze();

    let header = ChunkMessageHeader {
        timestamp: 0,
        message_length: cmd_payload.len() as u32,
        message_type_id: 20,
        message_stream_id: 1,
    };

    let chunk = rtmp::serialize_chunk(5, &header, &cmd_payload, 4096);
    Ok(chunk.freeze())
}

/// Build a simple _result command response.
fn build_command_response(
    name: &str,
    txn_id: f64,
    extra: Option<Amf0Value>,
) -> anyhow::Result<Bytes> {
    let mut values = vec![
        Amf0Value::String(name.to_string()),
        Amf0Value::Number(txn_id),
        Amf0Value::Null,
    ];
    if let Some(v) = extra {
        values.push(v);
    }

    let mut cmd_buf = BytesMut::new();
    for v in &values {
        v.encode(&mut cmd_buf);
    }
    let cmd_payload = cmd_buf.freeze();

    let header = ChunkMessageHeader {
        timestamp: 0,
        message_length: cmd_payload.len() as u32,
        message_type_id: 20,
        message_stream_id: 0,
    };

    let chunk = rtmp::serialize_chunk(3, &header, &cmd_payload, 4096);
    Ok(chunk.freeze())
}

/// Check if a session is in active play (reader) mode.
async fn is_play_active(session_id: &str, session_manager: &Arc<SessionManager>) -> bool {
    session_manager
        .with_session(session_id, |s| {
            s.role == SessionRole::Reader && s.state == SessionState::Active
        })
        .await
        .unwrap_or(false)
}

/// Handle incoming media data from a publisher.
///
/// Detects codec from the first video frame (classic or Enhanced RTMP),
/// stores sequence headers, and dispatches media to broadcast channel.
async fn handle_media_data(
    msg_type: u8,
    data: &Bytes,
    timestamp: u32,
    session_id: &str,
    session_manager: &Arc<SessionManager>,
) -> anyhow::Result<()> {
    let (track_id, codec, keyframe, payload) = if msg_type == 9 {
        // Video — detect codec from the raw FLV tag
        let detected_codec = rtmp::detect_video_codec(data);

        // Store detected codec in session if this is the first detection
        if let Some(ref codec) = detected_codec {
            session_manager
                .with_session(session_id, |s| {
                    if s.detected_video_codec.is_none() {
                        tracing::info!(codec = ?codec, "detected video codec from FLV tag");
                        s.detected_video_codec = Some(codec.clone());
                    }
                })
                .await?;
        }

        // Check Enhanced RTMP first
        if rtmp::is_enhanced_flv(data) {
            let enhanced = rtmp::parse_enhanced_flv_video_tag(data)?;

            if enhanced.is_sequence_header {
                tracing::debug!(
                    codec = ?enhanced.codec,
                    "received enhanced sequence header ({} bytes)",
                    data.len()
                );
                session_manager
                    .with_session(session_id, |s| {
                        s.video_seq_header = Some(data.clone());
                    })
                    .await?;
                return Ok(());
            }

            if enhanced.is_sequence_end {
                tracing::debug!(codec = ?enhanced.codec, "received sequence end");
                return Ok(());
            }

            (0u8, enhanced.codec, enhanced.keyframe, enhanced.payload)
        } else {
            // Classic RTMP / AVC
            let video = rtmp::parse_flv_video_tag(data)?;
            if video.avc_packet_type == rtmp::AVC_PACKET_TYPE_SEQ_HEADER {
                tracing::debug!("received AVC sequence header ({} bytes)", data.len());
                session_manager
                    .with_session(session_id, |s| {
                        s.video_seq_header = Some(data.clone());
                    })
                    .await?;
                return Ok(());
            }
            (0u8, CodecType::H264, video.keyframe, video.nal_data)
        }
    } else {
        // Audio
        let audio = rtmp::parse_flv_audio_tag(data)?;
        if audio.aac_packet_type == rtmp::AAC_PACKET_TYPE_SEQ_HEADER {
            tracing::debug!("received AAC sequence header ({} bytes)", data.len());
            session_manager
                .with_session(session_id, |s| {
                    s.audio_seq_header = Some(data.clone());
                })
                .await?;
            return Ok(());
        }
        (1u8, CodecType::AAC, false, audio.audio_data)
    };

    let unit = MediaUnit {
        pts: timestamp as u64,
        dts: None,
        track_id,
        codec,
        keyframe,
        payload,
    };

    session_manager
        .with_session(session_id, |s| {
            if let Some(ref sender) = s.sender {
                let _ = sender.send(Arc::new(unit));
            }
        })
        .await?;

    Ok(())
}

/// Stream media data to a reader (play) client via RTMP chunks.
///
/// Sends any stored onMetaData and sequence headers first so the reader
/// can initialize its decoder, then forwards live media data from the
/// broadcast channel.
async fn stream_to_reader(
    stream: &mut TcpStream,
    session_id: &str,
    session_manager: &Arc<SessionManager>,
    chunk_size: u32,
    video_seq_header: Option<Bytes>,
    audio_seq_header: Option<Bytes>,
    metadata_raw: Option<Bytes>,
) -> anyhow::Result<()> {
    // Take the receiver from the session
    let mut receiver = session_manager
        .with_session(session_id, |s| s.receiver.take())
        .await?
        .ok_or_else(|| anyhow::anyhow!("no receiver in session"))?;

    // Send onMetaData to new reader (before sequence headers)
    if let Some(ref meta_data) = metadata_raw {
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: meta_data.len() as u32,
            message_type_id: 18, // DataMessage AMF0
            message_stream_id: 1,
        };
        let chunk = rtmp::serialize_chunk(5, &header, meta_data, chunk_size);
        stream.write_all(&chunk).await?;
    }

    // Send video sequence header to new reader
    if let Some(ref seq_header) = video_seq_header {
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: seq_header.len() as u32,
            message_type_id: 9, // Video
            message_stream_id: 1,
        };
        let chunk = rtmp::serialize_chunk(6, &header, seq_header, chunk_size);
        stream.write_all(&chunk).await?;
    }

    // Send audio sequence header to new reader
    if let Some(ref seq_header) = audio_seq_header {
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: seq_header.len() as u32,
            message_type_id: 8, // Audio
            message_stream_id: 1,
        };
        let chunk = rtmp::serialize_chunk(4, &header, seq_header, chunk_size);
        stream.write_all(&chunk).await?;
    }

    loop {
        match receiver.recv().await {
            Ok(unit) => {
                // Build FLV tag — use Enhanced FLV for non-H264 codecs
                let (msg_type, flv_data) = if unit.track_id == 0 {
                    // Video
                    let tag = match unit.codec {
                        CodecType::H264 => rtmp::build_flv_video_tag(&unit.payload, unit.keyframe),
                        CodecType::H265 | CodecType::VP9 | CodecType::AV1 => {
                            rtmp::build_enhanced_flv_video_tag(&unit.codec, &unit.payload, unit.keyframe)
                                .unwrap_or_else(|_| rtmp::build_flv_video_tag(&unit.payload, unit.keyframe))
                        }
                        _ => rtmp::build_flv_video_tag(&unit.payload, unit.keyframe),
                    };
                    (9u8, tag)
                } else {
                    // Audio
                    let tag = rtmp::build_flv_audio_tag(&unit.payload);
                    (8u8, tag)
                };

                // Build RTMP chunk
                let header = ChunkMessageHeader {
                    timestamp: unit.pts as u32,
                    message_length: flv_data.len() as u32,
                    message_type_id: msg_type,
                    message_stream_id: 1,
                };

                let cs_id = if msg_type == 9 { 6 } else { 4 };
                let chunk = rtmp::serialize_chunk(cs_id, &header, &flv_data, chunk_size);

                if stream.write_all(&chunk).await.is_err() {
                    return Ok(()); // Client disconnected
                }
            }
            Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                tracing::warn!(skipped = n, "RTMP reader lagged, skipping frames");
            }
            Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                tracing::info!("RTMP stream ended");
                break;
            }
        }
    }

    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::BufMut;

    #[test]
    fn test_rtmp_server_name() {
        let server = RtmpServer::default_config();
        assert_eq!(server.name(), "RTMP");
    }

    #[test]
    fn test_rtmp_server_default_config() {
        let server = RtmpServer::default_config();
        assert_eq!(server.config.address, "0.0.0.0:1935");
    }

    #[test]
    fn test_rtmp_server_custom_config() {
        let server = RtmpServer::new(RtmpConfig {
            address: "127.0.0.1:1936".to_string(),
            tls: None,
        });
        assert_eq!(server.config.address, "127.0.0.1:1936");
    }

    #[tokio::test]
    async fn test_handle_connect_values() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, String::new())
            .await;
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());

        let values = vec![
            Amf0Value::String("connect".to_string()),
            Amf0Value::Number(1.0),
            Amf0Value::Object(vec![
                ("app".to_string(), Amf0Value::String("live".to_string())),
            ]),
        ];

        let mut app_name = String::new();
        let mut stream_key = String::new();
        let mut chunk_size = rtmp::DEFAULT_CHUNK_SIZE;
        let mut ack_state = AckState::new();

        let result = handle_message(
            &RtmpMessage::Command(values),
            &session_id,
            &mut app_name,
            &mut stream_key,
            &mut chunk_size,
            &mut ack_state,
            &session_manager,
            &registry,
        )
        .await
        .expect("handle ok");

        assert!(result.is_some());
        assert_eq!(app_name, "live");
    }

    #[tokio::test]
    async fn test_handle_create_stream() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, String::new())
            .await;
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());

        let values = vec![
            Amf0Value::String("createStream".to_string()),
            Amf0Value::Number(2.0),
            Amf0Value::Null,
        ];

        let mut app_name = String::new();
        let mut stream_key = String::new();
        let mut chunk_size = rtmp::DEFAULT_CHUNK_SIZE;
        let mut ack_state = AckState::new();

        let result = handle_message(
            &RtmpMessage::Command(values),
            &session_id,
            &mut app_name,
            &mut stream_key,
            &mut chunk_size,
            &mut ack_state,
            &session_manager,
            &registry,
        )
        .await
        .expect("handle ok");

        assert!(result.is_some());

        let state = session_manager
            .with_session(&session_id, |s| s.state.clone())
            .await
            .expect("session exists");
        assert_eq!(state, SessionState::StreamCreated);
    }

    #[tokio::test]
    async fn test_handle_publish_command() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, String::new())
            .await;
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());

        let values = vec![
            Amf0Value::String("publish".to_string()),
            Amf0Value::Number(3.0),
            Amf0Value::Null,
            Amf0Value::String("stream1".to_string()),
            Amf0Value::String("live".to_string()),
        ];

        let mut app_name = "live".to_string();
        let mut stream_key = String::new();
        let mut chunk_size = rtmp::DEFAULT_CHUNK_SIZE;
        let mut ack_state = AckState::new();

        let result = handle_message(
            &RtmpMessage::Command(values),
            &session_id,
            &mut app_name,
            &mut stream_key,
            &mut chunk_size,
            &mut ack_state,
            &session_manager,
            &registry,
        )
        .await
        .expect("handle ok");

        assert!(result.is_some());
        assert_eq!(stream_key, "stream1");

        let (role, state) = session_manager
            .with_session(&session_id, |s| (s.role.clone(), s.state.clone()))
            .await
            .expect("session exists");
        assert_eq!(role, SessionRole::Publisher);
        assert_eq!(state, SessionState::Active);
    }

    #[tokio::test]
    async fn test_handle_play_command() {
        let mock = Arc::new(crate::mock::MockPathRegistry::new());
        mock.add_test_stream("live/cam-01").await;
        let registry: Arc<dyn PathRegistry> = mock;

        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Reader, String::new())
            .await;

        let values = vec![
            Amf0Value::String("play".to_string()),
            Amf0Value::Number(4.0),
            Amf0Value::Null,
            Amf0Value::String("cam-01".to_string()),
        ];

        let mut app_name = "live".to_string();
        let mut stream_key = String::new();
        let mut chunk_size = rtmp::DEFAULT_CHUNK_SIZE;
        let mut ack_state = AckState::new();

        let result = handle_message(
            &RtmpMessage::Command(values),
            &session_id,
            &mut app_name,
            &mut stream_key,
            &mut chunk_size,
            &mut ack_state,
            &session_manager,
            &registry,
        )
        .await
        .expect("handle ok");

        assert!(result.is_some());
        assert_eq!(stream_key, "cam-01");

        let (role, state) = session_manager
            .with_session(&session_id, |s| (s.role.clone(), s.state.clone()))
            .await
            .expect("session exists");
        assert_eq!(role, SessionRole::Reader);
        assert_eq!(state, SessionState::Active);
    }

    #[tokio::test]
    async fn test_handle_set_chunk_size() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, String::new())
            .await;
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());

        let mut app_name = String::new();
        let mut stream_key = String::new();
        let mut chunk_size = rtmp::DEFAULT_CHUNK_SIZE;
        let mut ack_state = AckState::new();

        let result = handle_message(
            &RtmpMessage::SetChunkSize(8192),
            &session_id,
            &mut app_name,
            &mut stream_key,
            &mut chunk_size,
            &mut ack_state,
            &session_manager,
            &registry,
        )
        .await
        .expect("handle ok");

        assert!(result.is_none());
        assert_eq!(chunk_size, 8192);

        let session_chunk_size = session_manager
            .with_session(&session_id, |s| s.chunk_size)
            .await
            .expect("session exists");
        assert_eq!(session_chunk_size, 8192);
    }

    #[tokio::test]
    async fn test_handle_window_ack_size_updates_state() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, String::new())
            .await;
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());

        let mut app_name = String::new();
        let mut stream_key = String::new();
        let mut chunk_size = rtmp::DEFAULT_CHUNK_SIZE;
        let mut ack_state = AckState::new();

        let result = handle_message(
            &RtmpMessage::WindowAckSize(5_000_000),
            &session_id,
            &mut app_name,
            &mut stream_key,
            &mut chunk_size,
            &mut ack_state,
            &session_manager,
            &registry,
        )
        .await
        .expect("handle ok");

        assert!(result.is_none());
        assert_eq!(ack_state.window_ack_size, 5_000_000);
    }

    #[tokio::test]
    async fn test_handle_on_metadata() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, String::new())
            .await;
        let registry: Arc<dyn PathRegistry> = Arc::new(crate::mock::MockPathRegistry::new());

        let values = vec![
            Amf0Value::String("@setDataFrame".to_string()),
            Amf0Value::String("onMetaData".to_string()),
            Amf0Value::Object(vec![
                ("width".to_string(), Amf0Value::Number(1920.0)),
                ("height".to_string(), Amf0Value::Number(1080.0)),
                ("framerate".to_string(), Amf0Value::Number(30.0)),
                ("videocodecid".to_string(), Amf0Value::Number(7.0)),
            ]),
        ];

        let mut app_name = String::new();
        let mut stream_key = String::new();
        let mut chunk_size = rtmp::DEFAULT_CHUNK_SIZE;
        let mut ack_state = AckState::new();

        let result = handle_message(
            &RtmpMessage::DataMessage(values),
            &session_id,
            &mut app_name,
            &mut stream_key,
            &mut chunk_size,
            &mut ack_state,
            &session_manager,
            &registry,
        )
        .await
        .expect("handle ok");

        // DataMessage returns None (no response sent)
        assert!(result.is_none());

        // Verify metadata was stored
        let has_meta = session_manager
            .with_session(&session_id, |s| s.metadata.is_some())
            .await
            .expect("session");
        assert!(has_meta);

        // Verify codec detection from metadata
        let codec = session_manager
            .with_session(&session_id, |s| s.detected_video_codec.clone())
            .await
            .expect("session");
        assert_eq!(codec, Some(CodecType::H264));
    }

    #[tokio::test]
    async fn test_handle_media_stores_video_seq_header() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, "live/test".to_string())
            .await;

        // AVC sequence header: keyframe (0x17) + avc_packet_type=0 + composition_time=0
        let video_seq_data = Bytes::from_static(&[0x17, 0x00, 0x00, 0x00, 0x00, 0x01, 0x64]);

        let result = handle_media_data(9, &video_seq_data, 0, &session_id, &session_manager).await;
        assert!(result.is_ok());

        let stored = session_manager
            .with_session(&session_id, |s| s.video_seq_header.clone())
            .await
            .expect("session should exist");
        assert!(stored.is_some());
        assert_eq!(stored.as_ref().map(|b| b.len()), Some(7));
    }

    #[tokio::test]
    async fn test_handle_media_stores_audio_seq_header() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, "live/test".to_string())
            .await;

        // AAC sequence header: sound_format=AAC (0xAF) + aac_packet_type=0 + config bytes
        let audio_seq_data = Bytes::from_static(&[0xAF, 0x00, 0x12, 0x10]);

        let result = handle_media_data(8, &audio_seq_data, 0, &session_id, &session_manager).await;
        assert!(result.is_ok());

        let stored = session_manager
            .with_session(&session_id, |s| s.audio_seq_header.clone())
            .await
            .expect("session should exist");
        assert!(stored.is_some());
        assert_eq!(stored.as_ref().map(|b| b.len()), Some(4));
    }

    #[tokio::test]
    async fn test_handle_enhanced_rtmp_video_seq_header() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, "live/hevc".to_string())
            .await;

        // Enhanced RTMP: HEVC sequence header
        let mut data = BytesMut::new();
        data.put_u8(rtmp::ENHANCED_FLAG_MASK | (1 << 4) | rtmp::ENHANCED_PACKET_SEQUENCE_START);
        data.extend_from_slice(b"hvc1");
        data.extend_from_slice(&[0x01, 0x02, 0x03, 0x04]); // HEVCDecoderConfigurationRecord

        let result = handle_media_data(9, &data.freeze(), 0, &session_id, &session_manager).await;
        assert!(result.is_ok());

        let (stored_header, detected_codec) = session_manager
            .with_session(&session_id, |s| {
                (s.video_seq_header.clone(), s.detected_video_codec.clone())
            })
            .await
            .expect("session");
        assert!(stored_header.is_some());
        assert_eq!(detected_codec, Some(CodecType::H265));
    }

    #[tokio::test]
    async fn test_handle_enhanced_rtmp_video_data() {
        let session_manager = Arc::new(SessionManager::new());
        let session_id = session_manager
            .create(SessionRole::Publisher, "live/hevc".to_string())
            .await;

        // Set up sender
        let registry = Arc::new(crate::mock::MockPathRegistry::new());
        {
            let mut sessions = session_manager.sessions_write().await;
            if let Some(session) = sessions.get_mut(&session_id) {
                session.publish(&(registry.clone() as Arc<dyn PathRegistry>)).await.expect("publish ok");
            }
        }

        // Enhanced RTMP: HEVC coded frame
        let mut data = BytesMut::new();
        data.put_u8(rtmp::ENHANCED_FLAG_MASK | (1 << 4) | rtmp::ENHANCED_PACKET_CODED_FRAMES_X);
        data.extend_from_slice(b"hvc1");
        data.extend_from_slice(&[0xAA, 0xBB, 0xCC]);

        let result = handle_media_data(9, &data.freeze(), 1000, &session_id, &session_manager).await;
        assert!(result.is_ok());
    }

    #[test]
    fn test_ack_state_tracks_bytes() {
        let mut ack = AckState::new();
        assert_eq!(ack.bytes_received, 0);
        assert_eq!(ack.window_ack_size, DEFAULT_WINDOW_ACK_SIZE);

        // Small amount: no ack needed
        let needs_ack = ack.record_received(1000);
        assert!(!needs_ack);
        assert_eq!(ack.bytes_received, 1000);

        // Enough for ack
        let needs_ack = ack.record_received(DEFAULT_WINDOW_ACK_SIZE as u64);
        assert!(needs_ack);
    }

    #[test]
    fn test_ack_state_build_message() {
        let mut ack = AckState::new();
        ack.bytes_received = 5_000_000;
        let msg = ack.build_ack_message().expect("build ack ok");
        assert!(!msg.is_empty());
        assert_eq!(ack.last_ack_sent_at, 5_000_000);
    }

    #[test]
    fn test_build_on_status() {
        let result = build_on_status("NetStream.Publish.Start", "Publishing started");
        assert!(result.is_ok());
        assert!(!result.expect("should have bytes").is_empty());
    }

    #[test]
    fn test_build_command_response() {
        let result = build_command_response("_result", 1.0, None);
        assert!(result.is_ok());
        assert!(!result.expect("should have bytes").is_empty());
    }

    #[test]
    fn test_build_command_response_with_extra() {
        let result = build_command_response(
            "_result",
            2.0,
            Some(Amf0Value::Number(1.0)),
        );
        assert!(result.is_ok());
    }

    #[test]
    fn test_chunk_stream_state_default() {
        let state = ChunkStreamState::default();
        assert_eq!(state.header.timestamp, 0);
        assert_eq!(state.header.message_length, 0);
        assert!(state.payload_buf.is_empty());
    }

    #[test]
    fn test_assemble_payload_single_chunk() {
        let mut state = ChunkStreamState::default();
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: 4,
            message_type_id: 1,
            message_stream_id: 0,
        };
        let fragment = vec![0x00, 0x00, 0x10, 0x00];
        let result = assemble_payload(&mut state, &header, &fragment, 128);
        assert!(result.is_some());
        assert_eq!(result.expect("payload").len(), 4);
    }

    #[test]
    fn test_assemble_payload_multi_chunk() {
        let mut state = ChunkStreamState::default();
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: 8,
            message_type_id: 20,
            message_stream_id: 0,
        };

        // First fragment (4 bytes of 8)
        let result = assemble_payload(&mut state, &header, &[1, 2, 3, 4], 4);
        assert!(result.is_none());

        // Second fragment (remaining 4 bytes)
        let result = assemble_payload(&mut state, &header, &[5, 6, 7, 8], 4);
        assert!(result.is_some());
        let payload = result.expect("complete payload");
        assert_eq!(payload, vec![1, 2, 3, 4, 5, 6, 7, 8]);
    }

    #[test]
    fn test_timeout_constants() {
        assert_eq!(HANDSHAKE_TIMEOUT, Duration::from_secs(10));
        assert_eq!(MESSAGE_READ_TIMEOUT, Duration::from_secs(30));
        assert_eq!(IDLE_TIMEOUT, Duration::from_secs(60));
    }

    #[test]
    fn test_default_window_ack_size() {
        assert_eq!(DEFAULT_WINDOW_ACK_SIZE, 2_500_000);
    }
}

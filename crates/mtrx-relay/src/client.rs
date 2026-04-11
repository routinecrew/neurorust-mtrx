//! RTMP/RTMPS Client — connects to a remote RTMP server and publishes a stream.
//!
//! Supports both plain `rtmp://` and TLS-encrypted `rtmps://` connections.
//! Implements the client side of the RTMP protocol:
//! C0+C1 → S0+S1+S2 → C2 → connect → createStream → publish → media data

use anyhow::{bail, Context, Result};
use bytes::{Buf, BufMut, Bytes, BytesMut};
use pin_project_lite::pin_project;
use std::pin::Pin;
use std::task::{Context as TaskContext, Poll};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt, ReadBuf};
use tokio::net::TcpStream;
use std::time::Duration;

const RTMP_VERSION: u8 = 3;
const HANDSHAKE_SIZE: usize = 1536;
const DEFAULT_CHUNK_SIZE: u32 = 4096;

// AMF0 type markers
const AMF0_NUMBER: u8 = 0x00;
const AMF0_STRING: u8 = 0x02;
const AMF0_OBJECT: u8 = 0x03;
const AMF0_NULL: u8 = 0x05;
const AMF0_OBJECT_END: &[u8] = &[0x00, 0x00, 0x09];

// RTMP message types
const MSG_SET_CHUNK_SIZE: u8 = 1;
const MSG_WINDOW_ACK_SIZE: u8 = 5;
const MSG_SET_PEER_BANDWIDTH: u8 = 6;
const MSG_COMMAND_AMF0: u8 = 20;

const CONNECT_TIMEOUT: Duration = Duration::from_secs(10);
const READ_TIMEOUT: Duration = Duration::from_secs(10);

pin_project! {
    /// A stream that may or may not be TLS-encrypted.
    #[project = MaybeTlsProj]
    enum MaybeTlsStream {
        Plain { #[pin] inner: TcpStream },
        Tls { #[pin] inner: tokio_native_tls::TlsStream<TcpStream> },
    }
}

impl AsyncRead for MaybeTlsStream {
    fn poll_read(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &mut ReadBuf<'_>,
    ) -> Poll<std::io::Result<()>> {
        match self.project() {
            MaybeTlsProj::Plain { inner } => inner.poll_read(cx, buf),
            MaybeTlsProj::Tls { inner } => inner.poll_read(cx, buf),
        }
    }
}

impl AsyncWrite for MaybeTlsStream {
    fn poll_write(
        self: Pin<&mut Self>,
        cx: &mut TaskContext<'_>,
        buf: &[u8],
    ) -> Poll<std::io::Result<usize>> {
        match self.project() {
            MaybeTlsProj::Plain { inner } => inner.poll_write(cx, buf),
            MaybeTlsProj::Tls { inner } => inner.poll_write(cx, buf),
        }
    }

    fn poll_flush(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.project() {
            MaybeTlsProj::Plain { inner } => inner.poll_flush(cx),
            MaybeTlsProj::Tls { inner } => inner.poll_flush(cx),
        }
    }

    fn poll_shutdown(self: Pin<&mut Self>, cx: &mut TaskContext<'_>) -> Poll<std::io::Result<()>> {
        match self.project() {
            MaybeTlsProj::Plain { inner } => inner.poll_shutdown(cx),
            MaybeTlsProj::Tls { inner } => inner.poll_shutdown(cx),
        }
    }
}

/// An RTMP client connection to a remote server.
///
/// Supports both plain TCP (`rtmp://`) and TLS (`rtmps://`) connections.
pub struct RtmpClient {
    stream: MaybeTlsStream,
    chunk_size: u32,
    txn_id: f64,
    stream_id: u32,
}

/// Parsed RTMP URL components.
struct RtmpUrl {
    host: String,
    port: u16,
    app: String,
    stream_key: String,
    use_tls: bool,
}

impl RtmpUrl {
    /// Build the `tcUrl` value for the RTMP connect command.
    ///
    /// Omits the port when it matches the protocol default (1935 for rtmp, 443 for rtmps).
    fn tc_url(&self) -> String {
        let scheme = if self.use_tls { "rtmps" } else { "rtmp" };
        let default_port: u16 = if self.use_tls { 443 } else { 1935 };
        if self.port == default_port {
            format!("{scheme}://{}/{}", self.host, self.app)
        } else {
            format!("{scheme}://{}:{}/{}", self.host, self.port, self.app)
        }
    }
}

impl RtmpClient {
    /// Connect to a remote RTMP/RTMPS server and prepare to publish.
    ///
    /// `url` format: `rtmp://host[:port]/app/stream-key` or `rtmps://host[:port]/app/stream-key`
    pub async fn connect(url: &str) -> Result<Self> {
        let parsed = Self::parse_url(url)?;

        let addr = format!("{}:{}", parsed.host, parsed.port);
        let tcp_stream = tokio::time::timeout(CONNECT_TIMEOUT, TcpStream::connect(&addr))
            .await
            .context("RTMP connect timeout")?
            .with_context(|| format!("failed to connect to {addr}"))?;

        let stream = if parsed.use_tls {
            let connector = native_tls::TlsConnector::new()
                .context("failed to create TLS connector")?;
            let connector = tokio_native_tls::TlsConnector::from(connector);
            let tls_stream = connector.connect(&parsed.host, tcp_stream)
                .await
                .with_context(|| format!("TLS handshake failed for {}", parsed.host))?;
            tracing::debug!(host = %parsed.host, "TLS connection established");
            MaybeTlsStream::Tls { inner: tls_stream }
        } else {
            MaybeTlsStream::Plain { inner: tcp_stream }
        };

        let mut client = Self {
            stream,
            chunk_size: DEFAULT_CHUNK_SIZE,
            txn_id: 1.0,
            stream_id: 0,
        };

        client.do_handshake().await.context("RTMP handshake failed")?;
        client.send_connect(&parsed).await.context("RTMP connect command failed")?;
        client.send_create_stream().await.context("RTMP createStream failed")?;
        client.send_publish(&parsed.stream_key).await.context("RTMP publish failed")?;

        tracing::info!(url = %url, "RTMP relay connected");
        Ok(client)
    }

    /// Send a sequence header (SPS/PPS for H.264 or AudioSpecificConfig for AAC).
    pub async fn send_sequence_header(&mut self, msg_type: u8, data: &[u8]) -> Result<()> {
        self.send_media_chunk(msg_type, 0, data).await
    }

    /// Send a media chunk (FLV video or audio tag payload).
    pub async fn send_media(&mut self, msg_type: u8, timestamp: u32, data: &[u8]) -> Result<()> {
        self.send_media_chunk(msg_type, timestamp, data).await
    }

    /// Close the connection gracefully.
    pub async fn close(mut self) -> Result<()> {
        self.stream.shutdown().await?;
        Ok(())
    }

    // ---- Internal methods ----

    fn parse_url(url: &str) -> Result<RtmpUrl> {
        let (use_tls, rest) = if let Some(rest) = url.strip_prefix("rtmps://") {
            (true, rest)
        } else if let Some(rest) = url.strip_prefix("rtmp://") {
            (false, rest)
        } else {
            bail!("URL must start with rtmp:// or rtmps://");
        };

        let default_port: u16 = if use_tls { 443 } else { 1935 };

        let (host_port, path) = rest.split_once('/').context("URL must contain /app/stream-key")?;

        let (host, port) = if host_port.contains(':') {
            let (h, p) = host_port.split_once(':')
                .context("invalid host:port format")?;
            (h.to_string(), p.parse::<u16>().context("invalid port")?)
        } else {
            (host_port.to_string(), default_port)
        };

        // path = "app/stream-key" or "app/extra/stream-key"
        let (app, stream_key) = path.split_once('/')
            .context("URL must contain /app/stream-key")?;

        Ok(RtmpUrl {
            host,
            port,
            app: app.to_string(),
            stream_key: stream_key.to_string(),
            use_tls,
        })
    }

    /// Perform RTMP handshake (client side).
    async fn do_handshake(&mut self) -> Result<()> {
        // Send C0 + C1
        let mut c0c1 = BytesMut::with_capacity(1 + HANDSHAKE_SIZE);
        c0c1.put_u8(RTMP_VERSION);
        c0c1.put_u32(0); // timestamp
        c0c1.put_u32(0); // zero
        c0c1.extend_from_slice(&[0xCD; HANDSHAKE_SIZE - 8]);
        self.stream.write_all(&c0c1).await?;
        self.stream.flush().await?;

        // Read S0 + S1 + S2 (1 + 1536 + 1536 = 3073 bytes)
        let mut s0s1s2 = vec![0u8; 1 + HANDSHAKE_SIZE * 2];
        tokio::time::timeout(READ_TIMEOUT, self.stream.read_exact(&mut s0s1s2))
            .await
            .context("handshake read timeout")?
            .context("handshake read error")?;

        if s0s1s2[0] != RTMP_VERSION {
            bail!("server RTMP version mismatch: {}", s0s1s2[0]);
        }

        // Send C2 (echo S1 back)
        let s1 = &s0s1s2[1..1 + HANDSHAKE_SIZE];
        self.stream.write_all(s1).await?;
        self.stream.flush().await?;

        Ok(())
    }

    /// Send RTMP connect command.
    ///
    /// Uses the parsed URL to set the correct `app` and `tcUrl` properties,
    /// which is required for platforms like YouTube and TikTok that validate these fields.
    async fn send_connect(&mut self, url: &RtmpUrl) -> Result<()> {
        let txn = self.next_txn();
        let tc_url = url.tc_url();

        let mut payload = BytesMut::new();
        amf0_encode_string(&mut payload, "connect");
        amf0_encode_number(&mut payload, txn);
        // Command object
        payload.put_u8(AMF0_OBJECT);
        amf0_encode_property(&mut payload, "app", &url.app);
        amf0_encode_property(&mut payload, "type", "nonprivate");
        amf0_encode_property_number(&mut payload, "flashVer", 0.0);
        amf0_encode_property(&mut payload, "tcUrl", &tc_url);
        payload.extend_from_slice(AMF0_OBJECT_END);

        self.send_chunk(3, MSG_COMMAND_AMF0, 0, &payload).await?;

        // Read server response (WindowAckSize + SetPeerBandwidth + SetChunkSize + _result)
        self.read_connect_response().await?;

        // Send WindowAckSize
        let mut wack = BytesMut::with_capacity(4);
        wack.put_u32(2500000);
        self.send_chunk(2, MSG_WINDOW_ACK_SIZE, 0, &wack).await?;

        Ok(())
    }

    /// Send createStream command.
    async fn send_create_stream(&mut self) -> Result<()> {
        let txn = self.next_txn();

        let mut payload = BytesMut::new();
        amf0_encode_string(&mut payload, "createStream");
        amf0_encode_number(&mut payload, txn);
        payload.put_u8(AMF0_NULL);

        self.send_chunk(3, MSG_COMMAND_AMF0, 0, &payload).await?;

        // Read _result with stream ID
        self.stream_id = self.read_create_stream_response().await?;

        Ok(())
    }

    /// Send publish command.
    async fn send_publish(&mut self, stream_key: &str) -> Result<()> {
        let txn = self.next_txn();

        let mut payload = BytesMut::new();
        amf0_encode_string(&mut payload, "publish");
        amf0_encode_number(&mut payload, txn);
        payload.put_u8(AMF0_NULL);
        amf0_encode_string(&mut payload, stream_key);
        amf0_encode_string(&mut payload, "live");

        self.send_chunk(8, MSG_COMMAND_AMF0, self.stream_id, &payload).await?;

        // Read onStatus response
        self.read_publish_response().await?;

        Ok(())
    }

    /// Read and process connect response messages.
    async fn read_connect_response(&mut self) -> Result<()> {
        // Server sends multiple messages. Read until we get _result.
        let mut buf = BytesMut::with_capacity(8192);
        let deadline = tokio::time::Instant::now() + READ_TIMEOUT;

        loop {
            if tokio::time::Instant::now() > deadline {
                bail!("timeout waiting for connect response");
            }

            tokio::time::timeout(READ_TIMEOUT, self.stream.read_buf(&mut buf))
                .await
                .context("read timeout")?
                .context("read error")?;

            // Simple parsing: look for _result in the data
            if buf.len() >= 20 {
                // Process protocol control messages
                while buf.len() >= 12 {
                    if let Some((msg_type, payload_bytes, consumed)) = try_parse_chunk(&buf) {
                        match msg_type {
                            MSG_SET_CHUNK_SIZE if payload_bytes.len() >= 4 => {
                                self.chunk_size = u32::from_be_bytes([
                                    payload_bytes[0], payload_bytes[1],
                                    payload_bytes[2], payload_bytes[3],
                                ]);
                                tracing::debug!(chunk_size = self.chunk_size, "server set chunk size");
                            }
                            MSG_WINDOW_ACK_SIZE | MSG_SET_PEER_BANDWIDTH => {
                                // Acknowledge but don't need to act
                            }
                            MSG_COMMAND_AMF0 => {
                                // Should contain _result
                                buf.advance(consumed);
                                return Ok(());
                            }
                            _ => {}
                        }
                        buf.advance(consumed);
                    } else {
                        break;
                    }
                }
            }
        }
    }

    /// Read createStream response and extract stream ID.
    async fn read_create_stream_response(&mut self) -> Result<u32> {
        let mut buf = BytesMut::with_capacity(4096);
        let deadline = tokio::time::Instant::now() + READ_TIMEOUT;

        loop {
            if tokio::time::Instant::now() > deadline {
                bail!("timeout waiting for createStream response");
            }

            tokio::time::timeout(READ_TIMEOUT, self.stream.read_buf(&mut buf))
                .await
                .context("read timeout")?
                .context("read error")?;

            while buf.len() >= 12 {
                if let Some((msg_type, payload_bytes, consumed)) = try_parse_chunk(&buf) {
                    if msg_type == MSG_COMMAND_AMF0 && payload_bytes.len() >= 16 {
                        // Parse _result: the 4th AMF0 value is the stream ID (number)
                        if let Some(id) = extract_stream_id_from_result(&payload_bytes) {
                            buf.advance(consumed);
                            return Ok(id);
                        }
                    }
                    buf.advance(consumed);
                } else {
                    break;
                }
            }
        }
    }

    /// Read publish response (onStatus).
    async fn read_publish_response(&mut self) -> Result<()> {
        let mut buf = BytesMut::with_capacity(4096);
        let deadline = tokio::time::Instant::now() + READ_TIMEOUT;

        loop {
            if tokio::time::Instant::now() > deadline {
                // Some servers don't send onStatus immediately; proceed anyway
                tracing::debug!("publish response timeout, proceeding");
                return Ok(());
            }

            let read = tokio::time::timeout(
                Duration::from_secs(3),
                self.stream.read_buf(&mut buf),
            ).await;

            match read {
                Ok(Ok(0)) => bail!("connection closed during publish"),
                Ok(Ok(_)) => {
                    // Check for onStatus
                    if buf.windows(8).any(|w| w == b"onStatus") {
                        return Ok(());
                    }
                    // Also check for _result (some servers send this instead)
                    if buf.windows(7).any(|w| w == b"_result") {
                        return Ok(());
                    }
                }
                Ok(Err(e)) => return Err(e.into()),
                Err(_) => {
                    // Timeout — proceed to send media
                    return Ok(());
                }
            }
        }
    }

    /// Send a full RTMP chunk (Type 0 header + payload, split by chunk_size).
    async fn send_chunk(
        &mut self,
        chunk_stream_id: u8,
        msg_type: u8,
        msg_stream_id: u32,
        payload: &[u8],
    ) -> Result<()> {
        let data = serialize_chunk(
            chunk_stream_id as u32,
            msg_type,
            msg_stream_id,
            0, // timestamp
            payload,
            self.chunk_size,
        );
        self.stream.write_all(&data).await?;
        self.stream.flush().await?;
        Ok(())
    }

    /// Send a media data chunk with timestamp.
    async fn send_media_chunk(
        &mut self,
        msg_type: u8,
        timestamp: u32,
        payload: &[u8],
    ) -> Result<()> {
        let chunk_stream_id: u32 = if msg_type == super::flv::MSG_TYPE_VIDEO { 6 } else { 4 };
        let data = serialize_chunk(
            chunk_stream_id,
            msg_type,
            self.stream_id,
            timestamp,
            payload,
            self.chunk_size,
        );
        self.stream.write_all(&data).await?;
        // Don't flush every media packet — let Nagle/TCP buffer
        Ok(())
    }

    fn next_txn(&mut self) -> f64 {
        let t = self.txn_id;
        self.txn_id += 1.0;
        t
    }
}

// ============================================================
// Chunk serialization (client-side, Type 0 headers)
// ============================================================

/// Serialize a full RTMP message into chunks.
fn serialize_chunk(
    chunk_stream_id: u32,
    msg_type: u8,
    msg_stream_id: u32,
    timestamp: u32,
    payload: &[u8],
    chunk_size: u32,
) -> Bytes {
    let msg_len = payload.len() as u32;
    let mut buf = BytesMut::with_capacity(12 + payload.len() + (payload.len() / chunk_size as usize) * 4);

    // First chunk: Type 0 header
    // Basic header (1 byte for csid 2-63)
    buf.put_u8(chunk_stream_id as u8); // fmt=0, csid

    // Message header (11 bytes)
    let (ts, ext_ts) = if timestamp >= 0xFFFFFF {
        (0xFFFFFFu32, Some(timestamp))
    } else {
        (timestamp, None)
    };
    buf.put_u8((ts >> 16) as u8);
    buf.put_u8((ts >> 8) as u8);
    buf.put_u8(ts as u8);
    buf.put_u8((msg_len >> 16) as u8);
    buf.put_u8((msg_len >> 8) as u8);
    buf.put_u8(msg_len as u8);
    buf.put_u8(msg_type);
    // Stream ID: little-endian 4 bytes
    buf.put_u32_le(msg_stream_id);

    if let Some(ext) = ext_ts {
        buf.put_u32(ext);
    }

    // First chunk payload
    let first_len = std::cmp::min(payload.len(), chunk_size as usize);
    buf.extend_from_slice(&payload[..first_len]);

    // Continuation chunks (Type 3)
    let mut offset = first_len;
    while offset < payload.len() {
        // Type 3 basic header
        buf.put_u8(0xC0 | chunk_stream_id as u8);
        if ext_ts.is_some() {
            buf.put_u32(timestamp);
        }
        let end = std::cmp::min(offset + chunk_size as usize, payload.len());
        buf.extend_from_slice(&payload[offset..end]);
        offset = end;
    }

    buf.freeze()
}

// ============================================================
// Simple chunk parsing (for reading server responses)
// ============================================================

/// Try to parse a single chunk from buffer. Returns (msg_type, payload, consumed).
fn try_parse_chunk(buf: &[u8]) -> Option<(u8, Vec<u8>, usize)> {
    if buf.len() < 12 {
        return None;
    }

    let fmt = (buf[0] >> 6) & 0x03;
    if fmt != 0 {
        // Only parse Type 0 chunks for simplicity
        // Skip non-Type0 by consuming 1 byte at a time
        return None;
    }

    let csid = buf[0] & 0x3F;
    if csid < 2 {
        return None; // Extended csid not handled in response parsing
    }

    // Type 0: 11-byte message header
    if buf.len() < 12 {
        return None;
    }

    let timestamp = ((buf[1] as u32) << 16) | ((buf[2] as u32) << 8) | (buf[3] as u32);
    let msg_len = ((buf[4] as u32) << 16) | ((buf[5] as u32) << 8) | (buf[6] as u32);
    let msg_type = buf[7];
    // stream_id at bytes 8-11 (little-endian)

    let header_size = if timestamp == 0xFFFFFF { 16 } else { 12 };

    let total = header_size + msg_len as usize;
    if buf.len() < total {
        return None;
    }

    let payload = buf[header_size..total].to_vec();
    Some((msg_type, payload, total))
}

/// Extract stream ID from a _result AMF0 response.
fn extract_stream_id_from_result(data: &[u8]) -> Option<u32> {
    // _result payload: string("_result") + number(txn) + null + number(stream_id)
    // Walk through AMF0 values
    let mut offset = 0;

    // 1. String "_result"
    if data.get(offset)? != &AMF0_STRING {
        return None;
    }
    offset += 1;
    let len = u16::from_be_bytes([*data.get(offset)?, *data.get(offset + 1)?]) as usize;
    offset += 2 + len;

    // 2. Number (transaction ID)
    if data.get(offset)? != &AMF0_NUMBER {
        return None;
    }
    offset += 9; // 1 type + 8 bytes f64

    // 3. Null (or object)
    match data.get(offset)? {
        &AMF0_NULL => offset += 1,
        &AMF0_OBJECT => {
            // Skip object: find object end marker
            offset += 1;
            while offset + 3 <= data.len() {
                if &data[offset..offset + 3] == AMF0_OBJECT_END {
                    offset += 3;
                    break;
                }
                // Skip property: string key + value
                let key_len = u16::from_be_bytes([data[offset], data[offset + 1]]) as usize;
                offset += 2 + key_len;
                // Skip value (simplified: just handle number and string)
                match data.get(offset) {
                    Some(&AMF0_NUMBER) => offset += 9,
                    Some(&AMF0_STRING) => {
                        offset += 1;
                        let slen = u16::from_be_bytes([data[offset], data[offset + 1]]) as usize;
                        offset += 2 + slen;
                    }
                    _ => return None,
                }
            }
        }
        _ => return None,
    }

    // 4. Number (stream ID)
    if data.get(offset)? != &AMF0_NUMBER {
        return None;
    }
    offset += 1;
    if offset + 8 > data.len() {
        return None;
    }
    let id_bytes: [u8; 8] = data[offset..offset + 8].try_into().ok()?;
    let id = f64::from_be_bytes(id_bytes) as u32;

    Some(id)
}

// ============================================================
// AMF0 encoding helpers
// ============================================================

fn amf0_encode_string(buf: &mut BytesMut, s: &str) {
    buf.put_u8(AMF0_STRING);
    buf.put_u16(s.len() as u16);
    buf.extend_from_slice(s.as_bytes());
}

fn amf0_encode_number(buf: &mut BytesMut, n: f64) {
    buf.put_u8(AMF0_NUMBER);
    buf.put_f64(n);
}

fn amf0_encode_property(buf: &mut BytesMut, key: &str, value: &str) {
    buf.put_u16(key.len() as u16);
    buf.extend_from_slice(key.as_bytes());
    buf.put_u8(AMF0_STRING);
    buf.put_u16(value.len() as u16);
    buf.extend_from_slice(value.as_bytes());
}

fn amf0_encode_property_number(buf: &mut BytesMut, key: &str, value: f64) {
    buf.put_u16(key.len() as u16);
    buf.extend_from_slice(key.as_bytes());
    buf.put_u8(AMF0_NUMBER);
    buf.put_f64(value);
}

// ============================================================
// Tests
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_parse_url_basic() {
        let url = RtmpClient::parse_url("rtmp://a.rtmp.youtube.com/live2/xxxx-xxxx-xxxx").unwrap();
        assert_eq!(url.host, "a.rtmp.youtube.com");
        assert_eq!(url.port, 1935);
        assert_eq!(url.app, "live2");
        assert_eq!(url.stream_key, "xxxx-xxxx-xxxx");
        assert!(!url.use_tls);
    }

    #[test]
    fn test_parse_url_with_port() {
        let url = RtmpClient::parse_url("rtmp://localhost:1936/app/key").unwrap();
        assert_eq!(url.host, "localhost");
        assert_eq!(url.port, 1936);
        assert_eq!(url.app, "app");
        assert_eq!(url.stream_key, "key");
        assert!(!url.use_tls);
    }

    #[test]
    fn test_parse_url_rtmps() {
        let url = RtmpClient::parse_url("rtmps://a.rtmp.youtube.com/live2/xxxx-xxxx-xxxx").unwrap();
        assert_eq!(url.host, "a.rtmp.youtube.com");
        assert_eq!(url.port, 443);
        assert_eq!(url.app, "live2");
        assert_eq!(url.stream_key, "xxxx-xxxx-xxxx");
        assert!(url.use_tls);
    }

    #[test]
    fn test_parse_url_rtmps_with_port() {
        let url = RtmpClient::parse_url("rtmps://live-push.tiktok.com:8443/app/key").unwrap();
        assert_eq!(url.host, "live-push.tiktok.com");
        assert_eq!(url.port, 8443);
        assert_eq!(url.app, "app");
        assert_eq!(url.stream_key, "key");
        assert!(url.use_tls);
    }

    #[test]
    fn test_tc_url_rtmp_default_port() {
        let url = RtmpClient::parse_url("rtmp://a.rtmp.youtube.com/live2/xxxx").unwrap();
        assert_eq!(url.tc_url(), "rtmp://a.rtmp.youtube.com/live2");
    }

    #[test]
    fn test_tc_url_rtmp_custom_port() {
        let url = RtmpClient::parse_url("rtmp://localhost:1936/app/key").unwrap();
        assert_eq!(url.tc_url(), "rtmp://localhost:1936/app");
    }

    #[test]
    fn test_tc_url_rtmps_default_port() {
        let url = RtmpClient::parse_url("rtmps://a.rtmp.youtube.com/live2/xxxx").unwrap();
        assert_eq!(url.tc_url(), "rtmps://a.rtmp.youtube.com/live2");
    }

    #[test]
    fn test_tc_url_rtmps_custom_port() {
        let url = RtmpClient::parse_url("rtmps://live-push.tiktok.com:8443/app/key").unwrap();
        assert_eq!(url.tc_url(), "rtmps://live-push.tiktok.com:8443/app");
    }

    #[test]
    fn test_parse_url_invalid() {
        assert!(RtmpClient::parse_url("http://example.com").is_err());
        assert!(RtmpClient::parse_url("rtmp://host").is_err());
        assert!(RtmpClient::parse_url("rtmps://host").is_err());
    }

    #[test]
    fn test_serialize_chunk_small() {
        let data = serialize_chunk(6, 9, 1, 100, &[0x17, 0x01, 0x00, 0x00, 0x00], 4096);
        // Basic header: csid=6 (fmt=0, csid=6) → 0x06
        assert_eq!(data[0], 0x06);
        // Timestamp: 100 → 0x00 0x00 0x64
        assert_eq!(data[3], 0x64);
        // Message length: 5 → 0x00 0x00 0x05
        assert_eq!(data[6], 0x05);
        // Message type: 9 (video)
        assert_eq!(data[7], 0x09);
    }

    #[test]
    fn test_serialize_chunk_multi() {
        let payload = vec![0xAA; 5000]; // Larger than default chunk_size
        let data = serialize_chunk(6, 9, 1, 0, &payload, 4096);
        // Should have Type 0 header + 4096 bytes + Type 3 header + 904 bytes
        // 12 + 4096 + 1 + 904 = 5013
        assert_eq!(data.len(), 5013);
        // Type 3 continuation header
        assert_eq!(data[12 + 4096], 0xC0 | 6);
    }

    #[test]
    fn test_extract_stream_id() {
        // Build a mock _result: string("_result") + number(2.0) + null + number(1.0)
        let mut buf = BytesMut::new();
        amf0_encode_string(&mut buf, "_result");
        amf0_encode_number(&mut buf, 2.0);
        buf.put_u8(AMF0_NULL);
        amf0_encode_number(&mut buf, 1.0);

        let id = extract_stream_id_from_result(&buf).unwrap();
        assert_eq!(id, 1);
    }
}

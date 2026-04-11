//! SRT 프로토콜 패킷 파서 및 타입 정의
//!
//! SRT (Secure Reliable Transport)는 UDP 기반 실시간 미디어 전송 프로토콜이다.
//! UDT (UDP-based Data Transfer) 위에 구축되며, ARQ 기반 신뢰성,
//! AES 암호화, caller/listener/rendezvous 연결 모드를 지원한다.
//!
//! 참조: <https://datatracker.ietf.org/doc/html/draft-sharabayko-srt>

use bytes::{Buf, BufMut, Bytes, BytesMut};

// ============================================================
// 1. SRT 패킷 타입 상수
// ============================================================

/// Control packet type: Handshake
pub const CTRL_TYPE_HANDSHAKE: u16 = 0x0000;

/// Control packet type: Keep-Alive
pub const CTRL_TYPE_KEEPALIVE: u16 = 0x0001;

/// Control packet type: ACK (Acknowledgement)
pub const CTRL_TYPE_ACK: u16 = 0x0002;

/// Control packet type: NAK (Negative Acknowledgement / Loss Report)
pub const CTRL_TYPE_NAK: u16 = 0x0003;

/// Control packet type: Shutdown
pub const CTRL_TYPE_SHUTDOWN: u16 = 0x0005;

/// Control packet type: ACK-ACK
pub const CTRL_TYPE_ACKACK: u16 = 0x0006;

/// SRT handshake extension type: HSREQ
pub const SRT_CMD_HSREQ: u16 = 0x0001;

/// SRT handshake extension type: HSRSP
pub const SRT_CMD_HSRSP: u16 = 0x0002;

/// SRT handshake extension type: KMREQ (key material request)
pub const SRT_CMD_KMREQ: u16 = 0x0003;

/// SRT handshake extension type: KMRSP (key material response)
pub const SRT_CMD_KMRSP: u16 = 0x0004;

/// SRT handshake extension type: StreamID
pub const SRT_CMD_SID: u16 = 0x0005;

/// Handshake type: Induction (caller → listener, initial)
pub const HS_TYPE_INDUCTION: u32 = 1;

/// Handshake type: Conclusion (second phase, completes connection)
pub const HS_TYPE_CONCLUSION: u32 = 0xFFFFFFFF;

/// SRT version 4 (legacy)
pub const SRT_VERSION_4: u32 = 4;

/// SRT version 5 (current, supports extensions)
pub const SRT_VERSION_5: u32 = 5;

/// SRT magic value in handshake (for version 5 induction response)
pub const SRT_MAGIC: u32 = 0x4A17;

/// Default TSBPD (Timestamp-Based Packet Delivery) latency in milliseconds
pub const DEFAULT_LATENCY_MS: u16 = 120;

/// Standard SRT payload size: 7 MPEG-TS packets (7 * 188 = 1316 bytes)
pub const SRT_PAYLOAD_SIZE: usize = 1316;

/// MPEG-TS packet size
pub const TS_PACKET_SIZE: usize = 188;

/// Maximum UDP datagram size for SRT
pub const MAX_UDP_SIZE: usize = 1500;

// ============================================================
// 2. SRT 패킷 구조체
// ============================================================

/// SRT 패킷 — 데이터 또는 컨트롤 패킷
#[derive(Clone, Debug)]
pub enum SrtPacket {
    /// 미디어 데이터 패킷 (flag bit = 0)
    Data(DataPacket),
    /// 프로토콜 컨트롤 패킷 (flag bit = 1)
    Control(ControlPacket),
}

/// SRT 데이터 패킷
///
/// ```text
/// 0                   1                   2                   3
/// 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |0|                    Sequence Number (31 bits)                |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |P P|O|K K|R|               Message Number (26 bits)           |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                         Timestamp                            |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                   Destination Socket ID                      |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                         Payload...                           |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// ```
#[derive(Clone, Debug)]
pub struct DataPacket {
    /// Packet sequence number (31 bits)
    pub sequence_number: u32,
    /// Packet position in message: 0b10=first, 0b01=last, 0b11=solo, 0b00=middle
    pub packet_position: u8,
    /// Order flag: whether in-order delivery is required
    pub order_flag: bool,
    /// Key-based encryption flag: 00=none, 01=even, 10=odd
    pub encryption_flag: u8,
    /// Retransmitted flag
    pub retransmitted: bool,
    /// Message number (26 bits)
    pub message_number: u32,
    /// Timestamp in microseconds
    pub timestamp: u32,
    /// Destination socket ID
    pub dest_socket_id: u32,
    /// Media payload (typically MPEG-TS data)
    pub payload: Bytes,
}

/// SRT 컨트롤 패킷
///
/// ```text
/// 0                   1                   2                   3
/// 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |1|            Type (15 bits)   |          Subtype (16 bits)    |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                Type-specific Information                     |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                         Timestamp                            |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                   Destination Socket ID                      |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                   Control Information Field (CIF)            |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// ```
#[derive(Clone, Debug)]
pub struct ControlPacket {
    /// Control packet type
    pub control_type: u16,
    /// Subtype (type-specific)
    pub subtype: u16,
    /// Type-specific information field
    pub type_info: u32,
    /// Timestamp in microseconds
    pub timestamp: u32,
    /// Destination socket ID
    pub dest_socket_id: u32,
    /// Control Information Field (CIF) — variable length payload
    pub cif: Bytes,
}

// ============================================================
// 3. Handshake 구조체
// ============================================================

/// SRT Handshake 패킷 (CIF 내용)
///
/// ```text
/// 0                   1                   2                   3
/// 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1 2 3 4 5 6 7 8 9 0 1
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                            Version                           |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |        Encryption Field       |     Extension Field           |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                   Initial Sequence Number                    |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                  Maximum Transmission Unit                   |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                    Maximum Flow Window Size                  |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                         Handshake Type                       |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                          SRT Socket ID                       |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                        SYN Cookie                            |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                   Peer IP Address (128 bits)                 |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |  (optional) Extension Type    |   Extension Length            |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// |                    Extension Content...                      |
/// +-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+-+
/// ```
#[derive(Clone, Debug)]
pub struct HandshakePacket {
    /// SRT version (4 or 5)
    pub version: u32,
    /// Encryption field: 0=none, 2=AES-128, 3=AES-192, 4=AES-256
    pub encryption_field: u16,
    /// Extension field (bitmask of extension types present)
    pub extension_field: u16,
    /// Initial packet sequence number
    pub initial_sequence_number: u32,
    /// Maximum Transmission Unit size
    pub mtu: u32,
    /// Maximum flow window size (packets)
    pub max_flow_window: u32,
    /// Handshake type: Induction (1) or Conclusion (0xFFFFFFFF)
    pub handshake_type: u32,
    /// SRT socket ID of the sender
    pub srt_socket_id: u32,
    /// SYN cookie (for connection establishment)
    pub syn_cookie: u32,
    /// Peer IP address as 4 × u32 (IPv4 is in first slot, rest zeroed)
    pub peer_ip: [u32; 4],
    /// Parsed SRT extensions
    pub extensions: Vec<HandshakeExtension>,
}

/// SRT handshake extension (appended after the base handshake in v5)
#[derive(Clone, Debug)]
pub struct HandshakeExtension {
    /// Extension type (SRT_CMD_HSREQ, SRT_CMD_SID, etc.)
    pub ext_type: u16,
    /// Extension content length in 4-byte words
    pub ext_length: u16,
    /// Extension content (raw bytes)
    pub content: Bytes,
}

/// Parsed SRT HSREQ/HSRSP extension content
#[derive(Clone, Debug)]
pub struct SrtHsReq {
    /// SRT version (e.g., 0x00010400 for 1.4.0)
    pub srt_version: u32,
    /// SRT flags (TSBPDSND, TSBPDRCV, etc.)
    pub srt_flags: u32,
    /// Receiver TSBPD delay (ms)
    pub recv_tsbpd_delay: u16,
    /// Sender TSBPD delay (ms)
    pub send_tsbpd_delay: u16,
}

/// Parsed StreamID from handshake extension
///
/// SRT StreamID format: `#!::r=<path>,m=<mode>`
/// - `r`: resource name (maps to stream path)
/// - `m`: mode — "publish" for publisher, "request" for subscriber
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StreamId {
    /// Stream path / resource name
    pub path: String,
    /// Access mode
    pub mode: StreamMode,
    /// Raw StreamID string
    pub raw: String,
}

/// SRT StreamID access mode
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StreamMode {
    /// Publisher mode — sending media to the server
    Publish,
    /// Request (subscribe) mode — receiving media from the server
    Request,
}

// ============================================================
// 4. 패킷 파싱
// ============================================================

impl SrtPacket {
    /// UDP 데이터그램에서 SRT 패킷 파싱
    ///
    /// 첫 번째 비트(flag bit)로 데이터(0)/컨트롤(1) 패킷을 구분한다.
    /// 최소 16바이트(헤더 크기) 이상의 데이터가 필요하다.
    pub fn parse(data: &[u8]) -> anyhow::Result<Self> {
        if data.len() < 16 {
            anyhow::bail!("SRT packet too short: {} bytes (minimum 16)", data.len());
        }

        let first_word = u32::from_be_bytes([data[0], data[1], data[2], data[3]]);
        let is_control = (first_word >> 31) & 1 == 1;

        if is_control {
            ControlPacket::parse(data).map(SrtPacket::Control)
        } else {
            DataPacket::parse(data).map(SrtPacket::Data)
        }
    }

    /// SRT 패킷을 바이트로 직렬화
    pub fn serialize(&self) -> Bytes {
        match self {
            SrtPacket::Data(d) => d.serialize(),
            SrtPacket::Control(c) => c.serialize(),
        }
    }
}

impl DataPacket {
    /// 바이트에서 데이터 패킷 파싱
    pub fn parse(data: &[u8]) -> anyhow::Result<Self> {
        if data.len() < 16 {
            anyhow::bail!(
                "SRT data packet too short: {} bytes (minimum 16)",
                data.len()
            );
        }

        let mut buf = data;

        let first_word = buf.get_u32();
        let sequence_number = first_word & 0x7FFF_FFFF;

        let second_word = buf.get_u32();
        let packet_position = ((second_word >> 30) & 0x03) as u8;
        let order_flag = ((second_word >> 29) & 0x01) == 1;
        let encryption_flag = ((second_word >> 27) & 0x03) as u8;
        let retransmitted = ((second_word >> 26) & 0x01) == 1;
        let message_number = second_word & 0x03FF_FFFF;

        let timestamp = buf.get_u32();
        let dest_socket_id = buf.get_u32();

        let payload = Bytes::copy_from_slice(buf);

        Ok(Self {
            sequence_number,
            packet_position,
            order_flag,
            encryption_flag,
            retransmitted,
            message_number,
            timestamp,
            dest_socket_id,
            payload,
        })
    }

    /// 데이터 패킷을 바이트로 직렬화
    pub fn serialize(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(16 + self.payload.len());

        // First word: flag=0 | sequence_number (31 bits)
        let first_word = self.sequence_number & 0x7FFF_FFFF;
        buf.put_u32(first_word);

        // Second word: PP|O|KK|R|message_number
        let second_word = ((self.packet_position as u32 & 0x03) << 30)
            | ((self.order_flag as u32) << 29)
            | ((self.encryption_flag as u32 & 0x03) << 27)
            | ((self.retransmitted as u32) << 26)
            | (self.message_number & 0x03FF_FFFF);
        buf.put_u32(second_word);

        buf.put_u32(self.timestamp);
        buf.put_u32(self.dest_socket_id);
        buf.extend_from_slice(&self.payload);

        buf.freeze()
    }
}

impl ControlPacket {
    /// 바이트에서 컨트롤 패킷 파싱
    pub fn parse(data: &[u8]) -> anyhow::Result<Self> {
        if data.len() < 16 {
            anyhow::bail!(
                "SRT control packet too short: {} bytes (minimum 16)",
                data.len()
            );
        }

        let mut buf = data;

        let first_word = buf.get_u32();
        let control_type = ((first_word >> 16) & 0x7FFF) as u16;
        let subtype = (first_word & 0xFFFF) as u16;

        let type_info = buf.get_u32();
        let timestamp = buf.get_u32();
        let dest_socket_id = buf.get_u32();

        let cif = Bytes::copy_from_slice(buf);

        Ok(Self {
            control_type,
            subtype,
            type_info,
            timestamp,
            dest_socket_id,
            cif,
        })
    }

    /// 컨트롤 패킷을 바이트로 직렬화
    pub fn serialize(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(16 + self.cif.len());

        // First word: flag=1 | type (15 bits) | subtype (16 bits)
        let first_word: u32 =
            (1u32 << 31) | ((self.control_type as u32 & 0x7FFF) << 16) | (self.subtype as u32);
        buf.put_u32(first_word);

        buf.put_u32(self.type_info);
        buf.put_u32(self.timestamp);
        buf.put_u32(self.dest_socket_id);
        buf.extend_from_slice(&self.cif);

        buf.freeze()
    }

    /// 컨트롤 패킷이 Handshake인지 확인
    pub fn is_handshake(&self) -> bool {
        self.control_type == CTRL_TYPE_HANDSHAKE
    }

    /// 컨트롤 패킷이 KeepAlive인지 확인
    pub fn is_keepalive(&self) -> bool {
        self.control_type == CTRL_TYPE_KEEPALIVE
    }

    /// 컨트롤 패킷이 ACK인지 확인
    pub fn is_ack(&self) -> bool {
        self.control_type == CTRL_TYPE_ACK
    }

    /// 컨트롤 패킷이 NAK인지 확인
    pub fn is_nak(&self) -> bool {
        self.control_type == CTRL_TYPE_NAK
    }

    /// 컨트롤 패킷이 Shutdown인지 확인
    pub fn is_shutdown(&self) -> bool {
        self.control_type == CTRL_TYPE_SHUTDOWN
    }

    /// 컨트롤 패킷이 ACK-ACK인지 확인
    pub fn is_ackack(&self) -> bool {
        self.control_type == CTRL_TYPE_ACKACK
    }
}

// ============================================================
// 5. Handshake 파싱 / 직렬화
// ============================================================

impl HandshakePacket {
    /// Handshake CIF minimum size: 48 bytes (without extensions)
    const MIN_CIF_SIZE: usize = 48;

    /// 컨트롤 패킷의 CIF에서 Handshake 파싱
    pub fn parse(cif: &[u8]) -> anyhow::Result<Self> {
        if cif.len() < Self::MIN_CIF_SIZE {
            anyhow::bail!(
                "handshake CIF too short: {} bytes (minimum {})",
                cif.len(),
                Self::MIN_CIF_SIZE
            );
        }

        let mut buf = cif;

        let version = buf.get_u32();
        let encryption_field = buf.get_u16();
        let extension_field = buf.get_u16();
        let initial_sequence_number = buf.get_u32();
        let mtu = buf.get_u32();
        let max_flow_window = buf.get_u32();
        let handshake_type = buf.get_u32();
        let srt_socket_id = buf.get_u32();
        let syn_cookie = buf.get_u32();

        let mut peer_ip = [0u32; 4];
        for item in &mut peer_ip {
            *item = buf.get_u32();
        }

        // Parse extensions (v5 only, in conclusion phase)
        let mut extensions = Vec::new();
        if version == SRT_VERSION_5 {
            while buf.remaining() >= 4 {
                let ext_type = buf.get_u16();
                let ext_length = buf.get_u16();
                let byte_len = ext_length as usize * 4;
                if buf.remaining() < byte_len {
                    break;
                }
                let content = Bytes::copy_from_slice(&buf[..byte_len]);
                buf.advance(byte_len);
                extensions.push(HandshakeExtension {
                    ext_type,
                    ext_length,
                    content,
                });
            }
        }

        Ok(Self {
            version,
            encryption_field,
            extension_field,
            initial_sequence_number,
            mtu,
            max_flow_window,
            handshake_type,
            srt_socket_id,
            syn_cookie,
            peer_ip,
            extensions,
        })
    }

    /// Handshake CIF를 바이트로 직렬화
    pub fn serialize(&self) -> Bytes {
        let ext_size: usize = self
            .extensions
            .iter()
            .map(|e| 4 + e.content.len())
            .sum();
        let mut buf = BytesMut::with_capacity(Self::MIN_CIF_SIZE + ext_size);

        buf.put_u32(self.version);
        buf.put_u16(self.encryption_field);
        buf.put_u16(self.extension_field);
        buf.put_u32(self.initial_sequence_number);
        buf.put_u32(self.mtu);
        buf.put_u32(self.max_flow_window);
        buf.put_u32(self.handshake_type);
        buf.put_u32(self.srt_socket_id);
        buf.put_u32(self.syn_cookie);

        for &ip_part in &self.peer_ip {
            buf.put_u32(ip_part);
        }

        for ext in &self.extensions {
            buf.put_u16(ext.ext_type);
            buf.put_u16(ext.ext_length);
            buf.extend_from_slice(&ext.content);
        }

        buf.freeze()
    }

    /// 이 handshake가 induction (첫 번째) 단계인지 확인
    pub fn is_induction(&self) -> bool {
        self.handshake_type == HS_TYPE_INDUCTION
    }

    /// 이 handshake가 conclusion (두 번째) 단계인지 확인
    pub fn is_conclusion(&self) -> bool {
        self.handshake_type == HS_TYPE_CONCLUSION
    }

    /// StreamID 확장을 찾아 파싱
    pub fn stream_id(&self) -> Option<StreamId> {
        for ext in &self.extensions {
            if ext.ext_type == SRT_CMD_SID {
                return StreamId::parse(&ext.content).ok();
            }
        }
        None
    }

    /// HSREQ 확장을 찾아 파싱
    pub fn hs_req(&self) -> Option<SrtHsReq> {
        for ext in &self.extensions {
            if ext.ext_type == SRT_CMD_HSREQ {
                return SrtHsReq::parse(&ext.content).ok();
            }
        }
        None
    }
}

// ============================================================
// 6. SRT Extension 파싱
// ============================================================

impl SrtHsReq {
    /// HSREQ/HSRSP 확장 파싱 (최소 12바이트)
    pub fn parse(data: &[u8]) -> anyhow::Result<Self> {
        if data.len() < 12 {
            anyhow::bail!("HSREQ too short: {} bytes (minimum 12)", data.len());
        }

        let mut buf = data;
        let srt_version = buf.get_u32();
        let srt_flags = buf.get_u32();
        let delays = buf.get_u32();
        let recv_tsbpd_delay = (delays >> 16) as u16;
        let send_tsbpd_delay = (delays & 0xFFFF) as u16;

        Ok(Self {
            srt_version,
            srt_flags,
            recv_tsbpd_delay,
            send_tsbpd_delay,
        })
    }

    /// HSREQ/HSRSP 확장을 바이트로 직렬화
    pub fn serialize(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(12);
        buf.put_u32(self.srt_version);
        buf.put_u32(self.srt_flags);
        let delays =
            ((self.recv_tsbpd_delay as u32) << 16) | (self.send_tsbpd_delay as u32);
        buf.put_u32(delays);
        buf.freeze()
    }
}

impl StreamId {
    /// StreamID 문자열을 파싱
    ///
    /// 지원 형식:
    /// - `#!::r=<path>,m=publish` — publisher
    /// - `#!::r=<path>,m=request` — subscriber/reader
    /// - 간단한 문자열 (plain path) — publisher로 기본 처리
    pub fn parse(data: &[u8]) -> anyhow::Result<Self> {
        // StreamID는 null-terminated string일 수 있으므로 trim
        let raw = std::str::from_utf8(data)
            .map_err(|e| anyhow::anyhow!("invalid UTF-8 in StreamID: {}", e))?
            .trim_end_matches('\0')
            .to_string();

        // SRT access control format: #!::key=value,...
        if let Some(params) = raw.strip_prefix("#!::") {
            let mut path = String::new();
            let mut mode = StreamMode::Publish; // default

            for kv in params.split(',') {
                if let Some((key, value)) = kv.split_once('=') {
                    match key.trim() {
                        "r" => path = value.trim().to_string(),
                        "m" => {
                            mode = match value.trim() {
                                "publish" => StreamMode::Publish,
                                "request" => StreamMode::Request,
                                other => {
                                    tracing::warn!(mode = other, "unknown SRT stream mode, defaulting to publish");
                                    StreamMode::Publish
                                }
                            };
                        }
                        _ => {
                            tracing::trace!(key = key, value = value, "ignoring unknown StreamID parameter");
                        }
                    }
                }
            }

            if path.is_empty() {
                anyhow::bail!("StreamID missing resource path (r=): {}", raw);
            }

            Ok(Self { path, mode, raw })
        } else {
            // Plain string: treat as path, default to publish
            let path = raw.trim().to_string();
            if path.is_empty() {
                anyhow::bail!("empty StreamID");
            }
            Ok(Self {
                path: path.clone(),
                mode: StreamMode::Publish,
                raw: path,
            })
        }
    }

    /// StreamID를 바이트로 직렬화 (handshake extension content)
    ///
    /// SRT extension content는 4바이트 정렬이 필요하다.
    pub fn serialize(&self) -> Bytes {
        let mode_str = match self.mode {
            StreamMode::Publish => "publish",
            StreamMode::Request => "request",
        };
        let sid = format!("#!::r={},m={}", self.path, mode_str);
        let sid_bytes = sid.as_bytes();

        // Pad to 4-byte boundary
        let padded_len = (sid_bytes.len() + 3) & !3;
        let mut buf = BytesMut::with_capacity(padded_len);
        buf.extend_from_slice(sid_bytes);
        while buf.len() < padded_len {
            buf.put_u8(0);
        }
        buf.freeze()
    }

    /// StreamID 확장 전체 (ext_type + ext_length + content)를 HandshakeExtension으로 생성
    pub fn to_extension(&self) -> HandshakeExtension {
        let content = self.serialize();
        let ext_length = (content.len() / 4) as u16;
        HandshakeExtension {
            ext_type: SRT_CMD_SID,
            ext_length,
            content,
        }
    }
}

// ============================================================
// 7. ACK / NAK 패킷 빌더
// ============================================================

/// ACK 패킷을 생성한다
///
/// ACK CIF에는 최소한 마지막으로 수신한 시퀀스 번호가 포함된다.
pub fn build_ack_packet(
    ack_number: u32,
    last_ack_seq: u32,
    timestamp: u32,
    dest_socket_id: u32,
) -> ControlPacket {
    let mut cif = BytesMut::with_capacity(4);
    cif.put_u32(last_ack_seq);

    ControlPacket {
        control_type: CTRL_TYPE_ACK,
        subtype: 0,
        type_info: ack_number,
        timestamp,
        dest_socket_id,
        cif: cif.freeze(),
    }
}

/// ACK-ACK 패킷을 생성한다
pub fn build_ackack_packet(ack_number: u32, timestamp: u32, dest_socket_id: u32) -> ControlPacket {
    ControlPacket {
        control_type: CTRL_TYPE_ACKACK,
        subtype: 0,
        type_info: ack_number,
        timestamp,
        dest_socket_id,
        cif: Bytes::new(),
    }
}

/// KeepAlive 패킷을 생성한다
pub fn build_keepalive_packet(timestamp: u32, dest_socket_id: u32) -> ControlPacket {
    ControlPacket {
        control_type: CTRL_TYPE_KEEPALIVE,
        subtype: 0,
        type_info: 0,
        timestamp,
        dest_socket_id,
        cif: Bytes::new(),
    }
}

/// Shutdown 패킷을 생성한다
pub fn build_shutdown_packet(timestamp: u32, dest_socket_id: u32) -> ControlPacket {
    ControlPacket {
        control_type: CTRL_TYPE_SHUTDOWN,
        subtype: 0,
        type_info: 0,
        timestamp,
        dest_socket_id,
        cif: Bytes::new(),
    }
}

/// NAK (Loss Report) 패킷을 생성한다
///
/// 손실된 시퀀스 번호 범위를 CIF에 기록한다.
pub fn build_nak_packet(
    lost_sequences: &[u32],
    timestamp: u32,
    dest_socket_id: u32,
) -> ControlPacket {
    let mut cif = BytesMut::with_capacity(lost_sequences.len() * 4);
    for &seq in lost_sequences {
        cif.put_u32(seq);
    }

    ControlPacket {
        control_type: CTRL_TYPE_NAK,
        subtype: 0,
        type_info: 0,
        timestamp,
        dest_socket_id,
        cif: cif.freeze(),
    }
}

/// NAK CIF (Loss Report)를 파싱하여 손실된 시퀀스 번호 목록을 반환한다.
///
/// NAK CIF 형식 (SRT spec Section 4.3.1.3):
/// - 단일 손실: 상위 비트 0, 하위 31비트 = 시퀀스 번호
/// - 범위 손실: 첫 번째 u32의 상위 비트 1 + 시작 시퀀스, 두 번째 u32 = 끝 시퀀스
pub fn parse_nak_loss_list(cif: &[u8]) -> Vec<u32> {
    let mut losses = Vec::new();
    let mut offset = 0;

    while offset + 4 <= cif.len() {
        let word = u32::from_be_bytes([cif[offset], cif[offset + 1], cif[offset + 2], cif[offset + 3]]);
        offset += 4;

        if word & 0x80000000 != 0 {
            // Range: high bit set → next u32 is end of range
            let start = word & 0x7FFFFFFF;
            if offset + 4 <= cif.len() {
                let end = u32::from_be_bytes([cif[offset], cif[offset + 1], cif[offset + 2], cif[offset + 3]]);
                offset += 4;
                // Expand range to individual sequences (limit to prevent excessive allocation)
                let count = end.wrapping_sub(start).wrapping_add(1).min(10000);
                for i in 0..count {
                    losses.push(start.wrapping_add(i));
                }
            }
        } else {
            // Single loss
            losses.push(word);
        }
    }

    losses
}

/// Handshake induction 응답을 생성한다 (listener → caller)
pub fn build_induction_response(
    server_socket_id: u32,
    syn_cookie: u32,
    peer_ip: [u32; 4],
    timestamp: u32,
    dest_socket_id: u32,
) -> ControlPacket {
    let hs = HandshakePacket {
        version: SRT_VERSION_5,
        encryption_field: 0,
        extension_field: 0x4A17, // SRT magic indicating v5 support
        initial_sequence_number: 0,
        mtu: 1500,
        max_flow_window: 8192,
        handshake_type: HS_TYPE_INDUCTION,
        srt_socket_id: server_socket_id,
        syn_cookie,
        peer_ip,
        extensions: Vec::new(),
    };

    ControlPacket {
        control_type: CTRL_TYPE_HANDSHAKE,
        subtype: 0,
        type_info: 0,
        timestamp,
        dest_socket_id,
        cif: hs.serialize(),
    }
}

/// Handshake conclusion 응답을 생성한다 (listener → caller)
pub fn build_conclusion_response(
    server_socket_id: u32,
    syn_cookie: u32,
    initial_seq: u32,
    peer_ip: [u32; 4],
    latency_ms: u16,
    timestamp: u32,
    dest_socket_id: u32,
) -> ControlPacket {
    let hsrsp = SrtHsReq {
        srt_version: 0x0001_0500, // SRT 1.5.0
        srt_flags: 0x0000_003F,   // TSBPDSND | TSBPDRCV | CRYPT | TLPKTDROP | PERIODICNAK | REXMITFLG
        recv_tsbpd_delay: latency_ms,
        send_tsbpd_delay: latency_ms,
    };

    let hsrsp_content = hsrsp.serialize();
    let hsrsp_ext = HandshakeExtension {
        ext_type: SRT_CMD_HSRSP,
        ext_length: (hsrsp_content.len() / 4) as u16,
        content: hsrsp_content,
    };

    let hs = HandshakePacket {
        version: SRT_VERSION_5,
        encryption_field: 0,
        extension_field: 0x0001, // HSRSP present
        initial_sequence_number: initial_seq,
        mtu: 1500,
        max_flow_window: 8192,
        handshake_type: HS_TYPE_CONCLUSION,
        srt_socket_id: server_socket_id,
        syn_cookie,
        peer_ip,
        extensions: vec![hsrsp_ext],
    };

    ControlPacket {
        control_type: CTRL_TYPE_HANDSHAKE,
        subtype: 0,
        type_info: 0,
        timestamp,
        dest_socket_id,
        cif: hs.serialize(),
    }
}

/// 컨트롤 패킷 타입의 사람이 읽을 수 있는 이름
pub fn control_type_name(ct: u16) -> &'static str {
    match ct {
        CTRL_TYPE_HANDSHAKE => "Handshake",
        CTRL_TYPE_KEEPALIVE => "KeepAlive",
        CTRL_TYPE_ACK => "ACK",
        CTRL_TYPE_NAK => "NAK",
        CTRL_TYPE_SHUTDOWN => "Shutdown",
        CTRL_TYPE_ACKACK => "AckAck",
        _ => "Unknown",
    }
}

// ============================================================
// 8. 테스트
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    // ---- Data Packet Tests ----

    #[test]
    fn test_data_packet_roundtrip() {
        let original = DataPacket {
            sequence_number: 42,
            packet_position: 0b11, // solo
            order_flag: false,
            encryption_flag: 0,
            retransmitted: false,
            message_number: 1,
            timestamp: 1000,
            dest_socket_id: 0xDEAD,
            payload: Bytes::from_static(&[0x47, 0x00, 0x11, 0x10, 0xFF]),
        };

        let serialized = original.serialize();
        let parsed = DataPacket::parse(&serialized).expect("parse should succeed");

        assert_eq!(parsed.sequence_number, 42);
        assert_eq!(parsed.packet_position, 0b11);
        assert!(!parsed.order_flag);
        assert_eq!(parsed.encryption_flag, 0);
        assert!(!parsed.retransmitted);
        assert_eq!(parsed.message_number, 1);
        assert_eq!(parsed.timestamp, 1000);
        assert_eq!(parsed.dest_socket_id, 0xDEAD);
        assert_eq!(parsed.payload, Bytes::from_static(&[0x47, 0x00, 0x11, 0x10, 0xFF]));
    }

    #[test]
    fn test_data_packet_flag_bit_zero() {
        let pkt = DataPacket {
            sequence_number: 100,
            packet_position: 0b11,
            order_flag: false,
            encryption_flag: 0,
            retransmitted: false,
            message_number: 5,
            timestamp: 0,
            dest_socket_id: 1,
            payload: Bytes::new(),
        };
        let bytes = pkt.serialize();
        // First bit should be 0 (data packet)
        assert_eq!(bytes[0] & 0x80, 0);
    }

    #[test]
    fn test_data_packet_with_flags() {
        let pkt = DataPacket {
            sequence_number: 1,
            packet_position: 0b10, // first
            order_flag: true,
            encryption_flag: 0b01, // even key
            retransmitted: true,
            message_number: 999,
            timestamp: 5000,
            dest_socket_id: 100,
            payload: Bytes::from_static(&[1, 2, 3]),
        };
        let bytes = pkt.serialize();
        let parsed = DataPacket::parse(&bytes).expect("parse ok");

        assert_eq!(parsed.packet_position, 0b10);
        assert!(parsed.order_flag);
        assert_eq!(parsed.encryption_flag, 0b01);
        assert!(parsed.retransmitted);
        assert_eq!(parsed.message_number, 999);
    }

    // ---- Control Packet Tests ----

    #[test]
    fn test_control_packet_roundtrip() {
        let original = ControlPacket {
            control_type: CTRL_TYPE_ACK,
            subtype: 0,
            type_info: 7,
            timestamp: 2000,
            dest_socket_id: 0xBEEF,
            cif: Bytes::from_static(&[0, 0, 0, 42]),
        };

        let serialized = original.serialize();
        let parsed = ControlPacket::parse(&serialized).expect("parse should succeed");

        assert_eq!(parsed.control_type, CTRL_TYPE_ACK);
        assert_eq!(parsed.subtype, 0);
        assert_eq!(parsed.type_info, 7);
        assert_eq!(parsed.timestamp, 2000);
        assert_eq!(parsed.dest_socket_id, 0xBEEF);
        assert_eq!(parsed.cif, Bytes::from_static(&[0, 0, 0, 42]));
    }

    #[test]
    fn test_control_packet_flag_bit_one() {
        let pkt = ControlPacket {
            control_type: CTRL_TYPE_KEEPALIVE,
            subtype: 0,
            type_info: 0,
            timestamp: 0,
            dest_socket_id: 0,
            cif: Bytes::new(),
        };
        let bytes = pkt.serialize();
        // First bit should be 1 (control packet)
        assert_eq!(bytes[0] & 0x80, 0x80);
    }

    #[test]
    fn test_control_packet_type_checks() {
        let hs = ControlPacket {
            control_type: CTRL_TYPE_HANDSHAKE,
            subtype: 0,
            type_info: 0,
            timestamp: 0,
            dest_socket_id: 0,
            cif: Bytes::new(),
        };
        assert!(hs.is_handshake());
        assert!(!hs.is_ack());
        assert!(!hs.is_nak());
        assert!(!hs.is_keepalive());
        assert!(!hs.is_shutdown());
        assert!(!hs.is_ackack());
    }

    // ---- SrtPacket dispatch ----

    #[test]
    fn test_srt_packet_dispatch_data() {
        let data_pkt = DataPacket {
            sequence_number: 1,
            packet_position: 0b11,
            order_flag: false,
            encryption_flag: 0,
            retransmitted: false,
            message_number: 1,
            timestamp: 0,
            dest_socket_id: 0,
            payload: Bytes::from_static(&[0x47]),
        };
        let bytes = data_pkt.serialize();
        let parsed = SrtPacket::parse(&bytes).expect("parse ok");
        assert!(matches!(parsed, SrtPacket::Data(_)));
    }

    #[test]
    fn test_srt_packet_dispatch_control() {
        let ctrl_pkt = ControlPacket {
            control_type: CTRL_TYPE_SHUTDOWN,
            subtype: 0,
            type_info: 0,
            timestamp: 0,
            dest_socket_id: 0,
            cif: Bytes::new(),
        };
        let bytes = ctrl_pkt.serialize();
        let parsed = SrtPacket::parse(&bytes).expect("parse ok");
        assert!(matches!(parsed, SrtPacket::Control(_)));
    }

    #[test]
    fn test_srt_packet_too_short() {
        let result = SrtPacket::parse(&[0, 1, 2]);
        assert!(result.is_err());
    }

    // ---- Handshake Tests ----

    #[test]
    fn test_handshake_induction_roundtrip() {
        let hs = HandshakePacket {
            version: SRT_VERSION_5,
            encryption_field: 0,
            extension_field: 0,
            initial_sequence_number: 0,
            mtu: 1500,
            max_flow_window: 8192,
            handshake_type: HS_TYPE_INDUCTION,
            srt_socket_id: 0x12345678,
            syn_cookie: 0,
            peer_ip: [0x7F000001, 0, 0, 0],
            extensions: Vec::new(),
        };

        let bytes = hs.serialize();
        let parsed = HandshakePacket::parse(&bytes).expect("parse ok");

        assert_eq!(parsed.version, SRT_VERSION_5);
        assert!(parsed.is_induction());
        assert!(!parsed.is_conclusion());
        assert_eq!(parsed.srt_socket_id, 0x12345678);
        assert_eq!(parsed.mtu, 1500);
        assert_eq!(parsed.peer_ip[0], 0x7F000001);
    }

    #[test]
    fn test_handshake_conclusion_with_extensions() {
        let sid = StreamId {
            path: "cam-01".to_string(),
            mode: StreamMode::Publish,
            raw: "#!::r=cam-01,m=publish".to_string(),
        };

        let hsreq = SrtHsReq {
            srt_version: 0x0001_0400,
            srt_flags: 0x3F,
            recv_tsbpd_delay: 120,
            send_tsbpd_delay: 120,
        };
        let hsreq_content = hsreq.serialize();

        let hs = HandshakePacket {
            version: SRT_VERSION_5,
            encryption_field: 0,
            extension_field: 0x0005, // HSREQ + SID
            initial_sequence_number: 0,
            mtu: 1500,
            max_flow_window: 8192,
            handshake_type: HS_TYPE_CONCLUSION,
            srt_socket_id: 0xAABBCCDD,
            syn_cookie: 0x11223344,
            peer_ip: [0x7F000001, 0, 0, 0],
            extensions: vec![
                HandshakeExtension {
                    ext_type: SRT_CMD_HSREQ,
                    ext_length: (hsreq_content.len() / 4) as u16,
                    content: hsreq_content,
                },
                sid.to_extension(),
            ],
        };

        let bytes = hs.serialize();
        let parsed = HandshakePacket::parse(&bytes).expect("parse ok");

        assert!(parsed.is_conclusion());
        assert_eq!(parsed.extensions.len(), 2);

        let parsed_sid = parsed.stream_id().expect("should have stream_id");
        assert_eq!(parsed_sid.path, "cam-01");
        assert_eq!(parsed_sid.mode, StreamMode::Publish);

        let parsed_hsreq = parsed.hs_req().expect("should have hsreq");
        assert_eq!(parsed_hsreq.recv_tsbpd_delay, 120);
        assert_eq!(parsed_hsreq.send_tsbpd_delay, 120);
    }

    #[test]
    fn test_handshake_too_short() {
        let result = HandshakePacket::parse(&[0u8; 10]);
        assert!(result.is_err());
    }

    // ---- StreamID Tests ----

    #[test]
    fn test_stream_id_parse_publish() {
        let raw = b"#!::r=cam-01,m=publish";
        let sid = StreamId::parse(raw).expect("parse ok");
        assert_eq!(sid.path, "cam-01");
        assert_eq!(sid.mode, StreamMode::Publish);
    }

    #[test]
    fn test_stream_id_parse_request() {
        let raw = b"#!::r=live/stream,m=request";
        let sid = StreamId::parse(raw).expect("parse ok");
        assert_eq!(sid.path, "live/stream");
        assert_eq!(sid.mode, StreamMode::Request);
    }

    #[test]
    fn test_stream_id_parse_plain() {
        let raw = b"my-stream";
        let sid = StreamId::parse(raw).expect("parse ok");
        assert_eq!(sid.path, "my-stream");
        assert_eq!(sid.mode, StreamMode::Publish);
    }

    #[test]
    fn test_stream_id_parse_null_terminated() {
        let raw = b"#!::r=cam-02,m=request\0\0\0";
        let sid = StreamId::parse(raw).expect("parse ok");
        assert_eq!(sid.path, "cam-02");
        assert_eq!(sid.mode, StreamMode::Request);
    }

    #[test]
    fn test_stream_id_parse_empty() {
        let result = StreamId::parse(b"");
        assert!(result.is_err());
    }

    #[test]
    fn test_stream_id_parse_missing_path() {
        let result = StreamId::parse(b"#!::m=publish");
        assert!(result.is_err());
    }

    #[test]
    fn test_stream_id_roundtrip() {
        let sid = StreamId {
            path: "cam-01".to_string(),
            mode: StreamMode::Publish,
            raw: "#!::r=cam-01,m=publish".to_string(),
        };
        let bytes = sid.serialize();
        let parsed = StreamId::parse(&bytes).expect("parse ok");
        assert_eq!(parsed.path, "cam-01");
        assert_eq!(parsed.mode, StreamMode::Publish);
    }

    // ---- HSREQ Tests ----

    #[test]
    fn test_hsreq_roundtrip() {
        let original = SrtHsReq {
            srt_version: 0x0001_0500,
            srt_flags: 0x3F,
            recv_tsbpd_delay: 200,
            send_tsbpd_delay: 150,
        };

        let bytes = original.serialize();
        let parsed = SrtHsReq::parse(&bytes).expect("parse ok");

        assert_eq!(parsed.srt_version, 0x0001_0500);
        assert_eq!(parsed.srt_flags, 0x3F);
        assert_eq!(parsed.recv_tsbpd_delay, 200);
        assert_eq!(parsed.send_tsbpd_delay, 150);
    }

    #[test]
    fn test_hsreq_too_short() {
        let result = SrtHsReq::parse(&[0u8; 8]);
        assert!(result.is_err());
    }

    // ---- Builder Tests ----

    #[test]
    fn test_build_ack_packet() {
        let pkt = build_ack_packet(1, 42, 5000, 0xABCD);
        assert!(pkt.is_ack());
        assert_eq!(pkt.type_info, 1);
        assert_eq!(pkt.dest_socket_id, 0xABCD);
        assert_eq!(pkt.cif.len(), 4);
    }

    #[test]
    fn test_build_keepalive_packet() {
        let pkt = build_keepalive_packet(1000, 0x1234);
        assert!(pkt.is_keepalive());
        assert_eq!(pkt.dest_socket_id, 0x1234);
    }

    #[test]
    fn test_build_shutdown_packet() {
        let pkt = build_shutdown_packet(9999, 0x5678);
        assert!(pkt.is_shutdown());
        assert_eq!(pkt.timestamp, 9999);
    }

    #[test]
    fn test_build_nak_packet() {
        let pkt = build_nak_packet(&[10, 11, 12], 3000, 0xFF);
        assert!(pkt.is_nak());
        assert_eq!(pkt.cif.len(), 12);
    }

    #[test]
    fn test_parse_nak_loss_list_single() {
        // Single loss entries: 10, 11, 12
        let mut cif = Vec::new();
        cif.extend_from_slice(&10u32.to_be_bytes());
        cif.extend_from_slice(&11u32.to_be_bytes());
        cif.extend_from_slice(&12u32.to_be_bytes());
        let losses = parse_nak_loss_list(&cif);
        assert_eq!(losses, vec![10, 11, 12]);
    }

    #[test]
    fn test_parse_nak_loss_list_range() {
        // Range: high bit set on first word, next word is end
        let start = 100u32 | 0x80000000;
        let end = 105u32;
        let mut cif = Vec::new();
        cif.extend_from_slice(&start.to_be_bytes());
        cif.extend_from_slice(&end.to_be_bytes());
        let losses = parse_nak_loss_list(&cif);
        assert_eq!(losses, vec![100, 101, 102, 103, 104, 105]);
    }

    #[test]
    fn test_parse_nak_loss_list_mixed() {
        let mut cif = Vec::new();
        // Single: 5
        cif.extend_from_slice(&5u32.to_be_bytes());
        // Range: 10-12
        cif.extend_from_slice(&(10u32 | 0x80000000).to_be_bytes());
        cif.extend_from_slice(&12u32.to_be_bytes());
        // Single: 20
        cif.extend_from_slice(&20u32.to_be_bytes());
        let losses = parse_nak_loss_list(&cif);
        assert_eq!(losses, vec![5, 10, 11, 12, 20]);
    }

    #[test]
    fn test_parse_nak_loss_list_empty() {
        let losses = parse_nak_loss_list(&[]);
        assert!(losses.is_empty());
    }

    #[test]
    fn test_build_ackack_packet() {
        let pkt = build_ackack_packet(5, 2000, 0xAB);
        assert!(pkt.is_ackack());
        assert_eq!(pkt.type_info, 5);
    }

    #[test]
    fn test_control_type_name() {
        assert_eq!(control_type_name(CTRL_TYPE_HANDSHAKE), "Handshake");
        assert_eq!(control_type_name(CTRL_TYPE_ACK), "ACK");
        assert_eq!(control_type_name(CTRL_TYPE_NAK), "NAK");
        assert_eq!(control_type_name(CTRL_TYPE_KEEPALIVE), "KeepAlive");
        assert_eq!(control_type_name(CTRL_TYPE_SHUTDOWN), "Shutdown");
        assert_eq!(control_type_name(CTRL_TYPE_ACKACK), "AckAck");
        assert_eq!(control_type_name(0xFFFF), "Unknown");
    }

    #[test]
    fn test_build_induction_response() {
        let pkt = build_induction_response(
            0x1111,
            0x2222,
            [0x7F000001, 0, 0, 0],
            1000,
            0x3333,
        );
        assert!(pkt.is_handshake());
        let hs = HandshakePacket::parse(&pkt.cif).expect("parse ok");
        assert!(hs.is_induction());
        assert_eq!(hs.srt_socket_id, 0x1111);
        assert_eq!(hs.syn_cookie, 0x2222);
    }

    #[test]
    fn test_build_conclusion_response() {
        let pkt = build_conclusion_response(
            0xAAAA, 0xBBBB, 0, [0x7F000001, 0, 0, 0], 120, 2000, 0xCCCC,
        );
        assert!(pkt.is_handshake());
        let hs = HandshakePacket::parse(&pkt.cif).expect("parse ok");
        assert!(hs.is_conclusion());
        assert_eq!(hs.srt_socket_id, 0xAAAA);
        assert_eq!(hs.extensions.len(), 1);
    }
}

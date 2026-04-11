//! RTMP protocol implementation
//!
//! Covers handshake (C0/C1/C2, S0/S1/S2), chunk stream parsing,
//! AMF0 encoding/decoding, RTMP message types, FLV tag parsing,
//! and Enhanced RTMP (Extended FLV) for H.265/VP9/AV1 support.

use bytes::{BufMut, Bytes, BytesMut};
use mtrx_core::CodecType;

// ============================================================
// Constants
// ============================================================

/// RTMP protocol version
pub const RTMP_VERSION: u8 = 3;

/// Handshake packet size (C1/S1/C2/S2)
pub const HANDSHAKE_SIZE: usize = 1536;

/// Default chunk size
pub const DEFAULT_CHUNK_SIZE: u32 = 128;

/// Maximum chunk size
pub const MAX_CHUNK_SIZE: u32 = 65536;

// FLV codec constants
/// FLV video codec ID for AVC (H.264)
pub const FLV_VIDEO_CODEC_AVC: u8 = 7;

/// FLV audio codec ID for AAC
pub const FLV_AUDIO_CODEC_AAC: u8 = 10;

/// FLV AVC packet type: sequence header
pub const AVC_PACKET_TYPE_SEQ_HEADER: u8 = 0;

/// FLV AVC packet type: NALU
pub const AVC_PACKET_TYPE_NALU: u8 = 1;

/// FLV AAC packet type: sequence header
pub const AAC_PACKET_TYPE_SEQ_HEADER: u8 = 0;

/// FLV AAC packet type: raw
pub const AAC_PACKET_TYPE_RAW: u8 = 1;

// Enhanced RTMP / Extended FLV constants

/// Flag indicating an Enhanced RTMP video tag (bit 7 of first byte).
pub const ENHANCED_FLAG_MASK: u8 = 0x80;

/// Enhanced FLV packet types
pub const ENHANCED_PACKET_SEQUENCE_START: u8 = 0;
/// Coded frames with composition time offset
pub const ENHANCED_PACKET_CODED_FRAMES: u8 = 1;
/// Sequence end
pub const ENHANCED_PACKET_SEQUENCE_END: u8 = 2;
/// Coded frames without composition time (AV1, etc.)
pub const ENHANCED_PACKET_CODED_FRAMES_X: u8 = 3;

/// FourCC for H.265/HEVC
pub const FOURCC_HEVC: [u8; 4] = *b"hvc1";
/// FourCC for VP9
pub const FOURCC_VP09: [u8; 4] = *b"vp09";
/// FourCC for AV1
pub const FOURCC_AV01: [u8; 4] = *b"av01";

// ============================================================
// RTMP Message Types
// ============================================================

/// RTMP message type IDs
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
#[repr(u8)]
pub enum MessageType {
    /// Set Chunk Size (protocol control)
    SetChunkSize = 1,
    /// Abort Message
    Abort = 2,
    /// Acknowledgement
    Ack = 3,
    /// User Control Message
    UserControl = 4,
    /// Window Acknowledgement Size
    WindowAckSize = 5,
    /// Set Peer Bandwidth
    SetPeerBandwidth = 6,
    /// Audio data
    Audio = 8,
    /// Video data
    Video = 9,
    /// Data Message (AMF0)
    DataMessage = 18,
    /// Command Message (AMF0)
    Command = 20,
}

impl MessageType {
    /// Parse a u8 into a MessageType, returning None for unknown types.
    pub fn from_u8(val: u8) -> Option<Self> {
        match val {
            1 => Some(Self::SetChunkSize),
            2 => Some(Self::Abort),
            3 => Some(Self::Ack),
            4 => Some(Self::UserControl),
            5 => Some(Self::WindowAckSize),
            6 => Some(Self::SetPeerBandwidth),
            8 => Some(Self::Audio),
            9 => Some(Self::Video),
            18 => Some(Self::DataMessage),
            20 => Some(Self::Command),
            _ => None,
        }
    }
}

// ============================================================
// Chunk Types
// ============================================================

/// RTMP chunk header format types.
///
/// - Type0 (fmt=0): 12 bytes — full header with absolute timestamp
/// - Type1 (fmt=1): 8 bytes — delta timestamp, same stream ID
/// - Type2 (fmt=2): 4 bytes — delta timestamp only
/// - Type3 (fmt=3): 0 bytes — continuation of previous chunk
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ChunkType {
    /// Full header (12 bytes): timestamp(3) + msg_length(3) + msg_type(1) + stream_id(4) + extended_ts(4?)
    Type0,
    /// Same stream (8 bytes): timestamp_delta(3) + msg_length(3) + msg_type(1)
    Type1,
    /// Same stream and length (4 bytes): timestamp_delta(3)
    Type2,
    /// Continuation (0 bytes): uses previous chunk header entirely
    Type3,
}

impl ChunkType {
    /// Create ChunkType from the 2-bit fmt field.
    pub fn from_fmt(fmt: u8) -> Option<Self> {
        match fmt {
            0 => Some(Self::Type0),
            1 => Some(Self::Type1),
            2 => Some(Self::Type2),
            3 => Some(Self::Type3),
            _ => None,
        }
    }

    /// Return the fmt value (0-3).
    pub fn fmt_value(&self) -> u8 {
        match self {
            Self::Type0 => 0,
            Self::Type1 => 1,
            Self::Type2 => 2,
            Self::Type3 => 3,
        }
    }

    /// Header size in bytes (excluding chunk basic header and extended timestamp).
    pub fn header_size(&self) -> usize {
        match self {
            Self::Type0 => 11,
            Self::Type1 => 7,
            Self::Type2 => 3,
            Self::Type3 => 0,
        }
    }
}

// ============================================================
// Chunk Basic Header
// ============================================================

/// Parsed chunk basic header.
#[derive(Clone, Debug)]
pub struct ChunkBasicHeader {
    /// Chunk format type (0-3)
    pub chunk_type: ChunkType,
    /// Chunk stream ID (2-65599)
    pub chunk_stream_id: u32,
}

impl ChunkBasicHeader {
    /// Parse a chunk basic header from the buffer.
    ///
    /// Returns `(header, bytes_consumed)` or `None` if not enough data.
    pub fn parse(data: &[u8]) -> anyhow::Result<Option<(Self, usize)>> {
        if data.is_empty() {
            return Ok(None);
        }

        let fmt = (data[0] >> 6) & 0x03;
        let chunk_type = ChunkType::from_fmt(fmt)
            .ok_or_else(|| anyhow::anyhow!("invalid chunk fmt: {}", fmt))?;

        let cs_id_field = data[0] & 0x3F;

        let (chunk_stream_id, consumed) = match cs_id_field {
            0 => {
                // 2-byte form: csid = data[1] + 64
                if data.len() < 2 {
                    return Ok(None);
                }
                (data[1] as u32 + 64, 2)
            }
            1 => {
                // 3-byte form: csid = data[2]*256 + data[1] + 64
                if data.len() < 3 {
                    return Ok(None);
                }
                (data[2] as u32 * 256 + data[1] as u32 + 64, 3)
            }
            _ => {
                // 1-byte form: csid = cs_id_field (2-63)
                (cs_id_field as u32, 1)
            }
        };

        Ok(Some((
            Self {
                chunk_type,
                chunk_stream_id,
            },
            consumed,
        )))
    }

    /// Serialize into bytes.
    pub fn serialize(&self) -> BytesMut {
        let mut out = BytesMut::new();
        let fmt_bits = self.chunk_type.fmt_value() << 6;

        if self.chunk_stream_id >= 64 + 256 {
            // 3-byte form
            out.put_u8(fmt_bits | 1);
            let adjusted = self.chunk_stream_id - 64;
            out.put_u8((adjusted & 0xFF) as u8);
            out.put_u8(((adjusted >> 8) & 0xFF) as u8);
        } else if self.chunk_stream_id >= 64 {
            // 2-byte form
            out.put_u8(fmt_bits);
            out.put_u8((self.chunk_stream_id - 64) as u8);
        } else {
            // 1-byte form
            out.put_u8(fmt_bits | self.chunk_stream_id as u8);
        }

        out
    }
}

// ============================================================
// Chunk Message Header
// ============================================================

/// Full RTMP chunk message header (Type0 format contains all fields).
#[derive(Clone, Debug, Default)]
pub struct ChunkMessageHeader {
    /// Timestamp (or timestamp delta for Type1/Type2)
    pub timestamp: u32,
    /// Message length in bytes
    pub message_length: u32,
    /// Message type ID
    pub message_type_id: u8,
    /// Message stream ID (little-endian in Type0)
    pub message_stream_id: u32,
}

impl ChunkMessageHeader {
    /// Parse message header from data given the chunk type.
    ///
    /// Returns `(header, bytes_consumed)` or `None` if insufficient data.
    /// `prev` supplies defaults for Type1/Type2/Type3 headers.
    pub fn parse(
        data: &[u8],
        chunk_type: ChunkType,
        prev: Option<&Self>,
    ) -> anyhow::Result<Option<(Self, usize)>> {
        let header_size = chunk_type.header_size();
        if data.len() < header_size {
            return Ok(None);
        }

        let default = ChunkMessageHeader::default();
        let prev = prev.unwrap_or(&default);

        let mut header = prev.clone();
        let mut consumed = header_size;

        match chunk_type {
            ChunkType::Type0 => {
                let ts = read_u24_be(&data[0..3]);
                header.message_length = read_u24_be(&data[3..6]);
                header.message_type_id = data[6];
                // stream ID is little-endian in Type0
                header.message_stream_id = u32::from_le_bytes([data[7], data[8], data[9], data[10]]);
                header.timestamp = ts;

                // Extended timestamp
                if ts == 0x00FF_FFFF {
                    if data.len() < header_size + 4 {
                        return Ok(None);
                    }
                    header.timestamp = u32::from_be_bytes([
                        data[11], data[12], data[13], data[14],
                    ]);
                    consumed += 4;
                }
            }
            ChunkType::Type1 => {
                let ts_delta = read_u24_be(&data[0..3]);
                header.message_length = read_u24_be(&data[3..6]);
                header.message_type_id = data[6];
                header.timestamp = prev.timestamp.wrapping_add(ts_delta);

                if ts_delta == 0x00FF_FFFF {
                    if data.len() < header_size + 4 {
                        return Ok(None);
                    }
                    let ext = u32::from_be_bytes([data[7], data[8], data[9], data[10]]);
                    header.timestamp = prev.timestamp.wrapping_add(ext);
                    consumed += 4;
                }
            }
            ChunkType::Type2 => {
                let ts_delta = read_u24_be(&data[0..3]);
                header.timestamp = prev.timestamp.wrapping_add(ts_delta);

                if ts_delta == 0x00FF_FFFF {
                    if data.len() < header_size + 4 {
                        return Ok(None);
                    }
                    let ext = u32::from_be_bytes([data[3], data[4], data[5], data[6]]);
                    header.timestamp = prev.timestamp.wrapping_add(ext);
                    consumed += 4;
                }
            }
            ChunkType::Type3 => {
                // Uses everything from the previous header
            }
        }

        Ok(Some((header, consumed)))
    }

    /// Serialize a Type0 message header.
    pub fn serialize_type0(&self) -> BytesMut {
        let mut out = BytesMut::with_capacity(11);
        let (ts_field, extended) = if self.timestamp >= 0x00FF_FFFF {
            (0x00FF_FFFFu32, Some(self.timestamp))
        } else {
            (self.timestamp, None)
        };

        write_u24_be(&mut out, ts_field);
        write_u24_be(&mut out, self.message_length);
        out.put_u8(self.message_type_id);
        out.put_u32_le(self.message_stream_id);

        if let Some(ext) = extended {
            out.put_u32(ext);
        }

        out
    }
}

/// Read a 24-bit big-endian unsigned integer.
fn read_u24_be(data: &[u8]) -> u32 {
    (data[0] as u32) << 16 | (data[1] as u32) << 8 | data[2] as u32
}

/// Write a 24-bit big-endian unsigned integer.
fn write_u24_be(buf: &mut BytesMut, val: u32) {
    buf.put_u8(((val >> 16) & 0xFF) as u8);
    buf.put_u8(((val >> 8) & 0xFF) as u8);
    buf.put_u8((val & 0xFF) as u8);
}

// ============================================================
// Complete RTMP Chunk
// ============================================================

/// A fully parsed RTMP chunk (basic header + message header + payload).
#[derive(Clone, Debug)]
pub struct RtmpChunk {
    /// Chunk stream ID
    pub chunk_stream_id: u32,
    /// Message header
    pub header: ChunkMessageHeader,
    /// Message payload (complete, possibly assembled from multiple chunks)
    pub payload: Bytes,
}

// ============================================================
// RTMP Message
// ============================================================

/// A parsed RTMP message.
#[derive(Clone, Debug)]
pub enum RtmpMessage {
    /// Set Chunk Size
    SetChunkSize(u32),
    /// Abort
    Abort(u32),
    /// Acknowledgement
    Ack(u32),
    /// Window Acknowledgement Size
    WindowAckSize(u32),
    /// Set Peer Bandwidth
    SetPeerBandwidth(u32, u8),
    /// User Control event
    UserControl(u16, Bytes),
    /// Audio data
    Audio(Bytes),
    /// Video data
    Video(Bytes),
    /// Data message (AMF0 encoded values)
    DataMessage(Vec<Amf0Value>),
    /// Command message (AMF0 encoded values)
    Command(Vec<Amf0Value>),
}

impl RtmpMessage {
    /// Parse an RTMP message from a completed chunk.
    pub fn parse(msg_type: u8, payload: &Bytes) -> anyhow::Result<Self> {
        match msg_type {
            1 => {
                if payload.len() < 4 {
                    anyhow::bail!("SetChunkSize payload too short");
                }
                let size = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]) & 0x7FFF_FFFF;
                Ok(Self::SetChunkSize(size))
            }
            2 => {
                if payload.len() < 4 {
                    anyhow::bail!("Abort payload too short");
                }
                let csid = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                Ok(Self::Abort(csid))
            }
            3 => {
                if payload.len() < 4 {
                    anyhow::bail!("Ack payload too short");
                }
                let seq = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                Ok(Self::Ack(seq))
            }
            4 => {
                if payload.len() < 2 {
                    anyhow::bail!("UserControl payload too short");
                }
                let event_type = u16::from_be_bytes([payload[0], payload[1]]);
                let event_data = payload.slice(2..);
                Ok(Self::UserControl(event_type, event_data))
            }
            5 => {
                if payload.len() < 4 {
                    anyhow::bail!("WindowAckSize payload too short");
                }
                let size = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                Ok(Self::WindowAckSize(size))
            }
            6 => {
                if payload.len() < 5 {
                    anyhow::bail!("SetPeerBandwidth payload too short");
                }
                let size = u32::from_be_bytes([payload[0], payload[1], payload[2], payload[3]]);
                let limit_type = payload[4];
                Ok(Self::SetPeerBandwidth(size, limit_type))
            }
            8 => Ok(Self::Audio(payload.clone())),
            9 => Ok(Self::Video(payload.clone())),
            18 => {
                let values = Amf0Value::decode_all(payload)?;
                Ok(Self::DataMessage(values))
            }
            20 => {
                let values = Amf0Value::decode_all(payload)?;
                Ok(Self::Command(values))
            }
            _ => anyhow::bail!("unknown RTMP message type: {}", msg_type),
        }
    }

    /// Serialize the message into a payload buffer.
    pub fn serialize(&self) -> anyhow::Result<(u8, Bytes)> {
        match self {
            Self::SetChunkSize(size) => {
                let mut buf = BytesMut::with_capacity(4);
                buf.put_u32(*size & 0x7FFF_FFFF);
                Ok((1, buf.freeze()))
            }
            Self::Abort(csid) => {
                let mut buf = BytesMut::with_capacity(4);
                buf.put_u32(*csid);
                Ok((2, buf.freeze()))
            }
            Self::Ack(seq) => {
                let mut buf = BytesMut::with_capacity(4);
                buf.put_u32(*seq);
                Ok((3, buf.freeze()))
            }
            Self::WindowAckSize(size) => {
                let mut buf = BytesMut::with_capacity(4);
                buf.put_u32(*size);
                Ok((5, buf.freeze()))
            }
            Self::SetPeerBandwidth(size, limit_type) => {
                let mut buf = BytesMut::with_capacity(5);
                buf.put_u32(*size);
                buf.put_u8(*limit_type);
                Ok((6, buf.freeze()))
            }
            Self::UserControl(event_type, data) => {
                let mut buf = BytesMut::with_capacity(2 + data.len());
                buf.put_u16(*event_type);
                buf.extend_from_slice(data);
                Ok((4, buf.freeze()))
            }
            Self::Audio(data) => Ok((8, data.clone())),
            Self::Video(data) => Ok((9, data.clone())),
            Self::DataMessage(values) => {
                let mut buf = BytesMut::new();
                for v in values {
                    v.encode(&mut buf);
                }
                Ok((18, buf.freeze()))
            }
            Self::Command(values) => {
                let mut buf = BytesMut::new();
                for v in values {
                    v.encode(&mut buf);
                }
                Ok((20, buf.freeze()))
            }
        }
    }
}

// ============================================================
// AMF0 Types
// ============================================================

/// AMF0 value types for RTMP command/data messages.
#[derive(Clone, Debug, PartialEq)]
pub enum Amf0Value {
    /// AMF0 Number (f64)
    Number(f64),
    /// AMF0 Boolean
    Boolean(bool),
    /// AMF0 String
    String(String),
    /// AMF0 Object (key-value pairs)
    Object(Vec<(String, Amf0Value)>),
    /// AMF0 Null
    Null,
    /// AMF0 Undefined
    Undefined,
    /// AMF0 ECMA Array (associative array)
    EcmaArray(Vec<(String, Amf0Value)>),
}

// AMF0 type markers
const AMF0_NUMBER: u8 = 0x00;
const AMF0_BOOLEAN: u8 = 0x01;
const AMF0_STRING: u8 = 0x02;
const AMF0_OBJECT: u8 = 0x03;
const AMF0_NULL: u8 = 0x05;
const AMF0_UNDEFINED: u8 = 0x06;
const AMF0_ECMA_ARRAY: u8 = 0x08;
const AMF0_OBJECT_END: u8 = 0x09;

impl Amf0Value {
    /// Decode a single AMF0 value from the buffer.
    ///
    /// Returns `(value, bytes_consumed)` or an error.
    pub fn decode(data: &[u8]) -> anyhow::Result<(Self, usize)> {
        if data.is_empty() {
            anyhow::bail!("AMF0 decode: empty data");
        }

        let marker = data[0];
        let rest = &data[1..];

        match marker {
            AMF0_NUMBER => {
                if rest.len() < 8 {
                    anyhow::bail!("AMF0 Number: insufficient data");
                }
                let val = f64::from_be_bytes([
                    rest[0], rest[1], rest[2], rest[3],
                    rest[4], rest[5], rest[6], rest[7],
                ]);
                Ok((Self::Number(val), 9))
            }
            AMF0_BOOLEAN => {
                if rest.is_empty() {
                    anyhow::bail!("AMF0 Boolean: insufficient data");
                }
                Ok((Self::Boolean(rest[0] != 0), 2))
            }
            AMF0_STRING => {
                let (s, consumed) = decode_amf0_string(rest)?;
                Ok((Self::String(s), 1 + consumed))
            }
            AMF0_OBJECT => {
                let (pairs, consumed) = decode_amf0_object_body(rest)?;
                Ok((Self::Object(pairs), 1 + consumed))
            }
            AMF0_NULL => Ok((Self::Null, 1)),
            AMF0_UNDEFINED => Ok((Self::Undefined, 1)),
            AMF0_ECMA_ARRAY => {
                if rest.len() < 4 {
                    anyhow::bail!("AMF0 EcmaArray: insufficient data for count");
                }
                // skip the 4-byte approximate count, parse like object
                let (pairs, consumed) = decode_amf0_object_body(&rest[4..])?;
                Ok((Self::EcmaArray(pairs), 1 + 4 + consumed))
            }
            _ => anyhow::bail!("AMF0: unsupported marker 0x{:02X}", marker),
        }
    }

    /// Decode all AMF0 values from a buffer.
    pub fn decode_all(data: &[u8]) -> anyhow::Result<Vec<Self>> {
        let mut values = Vec::new();
        let mut offset = 0;
        while offset < data.len() {
            let (val, consumed) = Self::decode(&data[offset..])?;
            values.push(val);
            offset += consumed;
        }
        Ok(values)
    }

    /// Encode this AMF0 value into the buffer.
    pub fn encode(&self, buf: &mut BytesMut) {
        match self {
            Self::Number(n) => {
                buf.put_u8(AMF0_NUMBER);
                buf.put_f64(*n);
            }
            Self::Boolean(b) => {
                buf.put_u8(AMF0_BOOLEAN);
                buf.put_u8(if *b { 1 } else { 0 });
            }
            Self::String(s) => {
                buf.put_u8(AMF0_STRING);
                encode_amf0_string(buf, s);
            }
            Self::Object(pairs) => {
                buf.put_u8(AMF0_OBJECT);
                encode_amf0_object_body(buf, pairs);
            }
            Self::Null => {
                buf.put_u8(AMF0_NULL);
            }
            Self::Undefined => {
                buf.put_u8(AMF0_UNDEFINED);
            }
            Self::EcmaArray(pairs) => {
                buf.put_u8(AMF0_ECMA_ARRAY);
                buf.put_u32(pairs.len() as u32);
                encode_amf0_object_body(buf, pairs);
            }
        }
    }

    /// Try to extract as a string reference.
    pub fn as_str(&self) -> Option<&str> {
        match self {
            Self::String(s) => Some(s.as_str()),
            _ => None,
        }
    }

    /// Try to extract as a number.
    pub fn as_number(&self) -> Option<f64> {
        match self {
            Self::Number(n) => Some(*n),
            _ => None,
        }
    }

    /// Try to extract as an object (key-value pairs).
    pub fn as_object(&self) -> Option<&[(String, Amf0Value)]> {
        match self {
            Self::Object(pairs) | Self::EcmaArray(pairs) => Some(pairs),
            _ => None,
        }
    }

    /// Look up a property in an Object or EcmaArray.
    pub fn get_property(&self, key: &str) -> Option<&Amf0Value> {
        self.as_object()
            .and_then(|pairs| pairs.iter().find(|(k, _)| k == key).map(|(_, v)| v))
    }
}

/// Decode an AMF0 string (u16 length prefix + UTF-8 bytes).
fn decode_amf0_string(data: &[u8]) -> anyhow::Result<(String, usize)> {
    if data.len() < 2 {
        anyhow::bail!("AMF0 string: insufficient data for length");
    }
    let len = u16::from_be_bytes([data[0], data[1]]) as usize;
    if data.len() < 2 + len {
        anyhow::bail!("AMF0 string: insufficient data for string body");
    }
    let s = std::str::from_utf8(&data[2..2 + len])
        .map_err(|e| anyhow::anyhow!("AMF0 string: invalid UTF-8: {}", e))?
        .to_string();
    Ok((s, 2 + len))
}

/// Encode an AMF0 string (u16 length prefix + UTF-8 bytes).
fn encode_amf0_string(buf: &mut BytesMut, s: &str) {
    buf.put_u16(s.len() as u16);
    buf.extend_from_slice(s.as_bytes());
}

/// Decode AMF0 object body (key-value pairs terminated by 00 00 09).
fn decode_amf0_object_body(data: &[u8]) -> anyhow::Result<(Vec<(String, Amf0Value)>, usize)> {
    let mut pairs = Vec::new();
    let mut offset = 0;

    loop {
        if offset + 3 > data.len() {
            anyhow::bail!("AMF0 object: unexpected end of data");
        }

        // Check for object-end marker (00 00 09)
        if data[offset] == 0x00 && data[offset + 1] == 0x00 && data[offset + 2] == AMF0_OBJECT_END {
            offset += 3;
            break;
        }

        // Read key (AMF0 string without type marker)
        let (key, key_consumed) = decode_amf0_string(&data[offset..])?;
        offset += key_consumed;

        // Read value
        let (val, val_consumed) = Amf0Value::decode(&data[offset..])?;
        offset += val_consumed;

        pairs.push((key, val));
    }

    Ok((pairs, offset))
}

/// Encode AMF0 object body (key-value pairs + end marker).
fn encode_amf0_object_body(buf: &mut BytesMut, pairs: &[(String, Amf0Value)]) {
    for (key, val) in pairs {
        encode_amf0_string(buf, key);
        val.encode(buf);
    }
    // Object-end marker: 00 00 09
    buf.put_u8(0x00);
    buf.put_u8(0x00);
    buf.put_u8(AMF0_OBJECT_END);
}

// ============================================================
// Handshake
// ============================================================

/// RTMP handshake state machine.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HandshakeState {
    /// Waiting for C0 + C1 (1 + 1536 bytes)
    WaitingForC0C1,
    /// Waiting for C2 (1536 bytes)
    WaitingForC2,
    /// Handshake complete
    Done,
}

/// RTMP handshake processor.
///
/// Manages the server-side handshake: receives C0+C1, sends S0+S1+S2,
/// then receives C2 to complete.
#[derive(Clone, Debug)]
pub struct Handshake {
    /// Current state
    pub state: HandshakeState,
    /// Stored C1 data (for echo back as S2)
    c1_data: Option<Bytes>,
}

impl Default for Handshake {
    fn default() -> Self {
        Self {
            state: HandshakeState::WaitingForC0C1,
            c1_data: None,
        }
    }
}

impl Handshake {
    /// Create a new handshake processor.
    pub fn new() -> Self {
        Self::default()
    }

    /// Process incoming handshake data.
    ///
    /// Returns `Some(response_bytes)` when the server should send data back,
    /// or `None` if more data is needed.
    pub fn process(&mut self, buf: &mut BytesMut) -> anyhow::Result<Option<Bytes>> {
        match self.state {
            HandshakeState::WaitingForC0C1 => {
                // Need C0 (1 byte) + C1 (1536 bytes) = 1537 total
                if buf.len() < 1 + HANDSHAKE_SIZE {
                    return Ok(None);
                }

                let c0 = buf[0];
                if c0 != RTMP_VERSION {
                    anyhow::bail!("unsupported RTMP version: {}", c0);
                }

                let _ = buf.split_to(1); // consume C0
                let c1 = buf.split_to(HANDSHAKE_SIZE).freeze();

                // Build S0 + S1 + S2
                let mut response = BytesMut::with_capacity(1 + HANDSHAKE_SIZE * 2);

                // S0: version byte
                response.put_u8(RTMP_VERSION);

                // S1: timestamp(4) + zero(4) + random(1528)
                let s1_timestamp = 0u32;
                response.put_u32(s1_timestamp);
                response.put_u32(0); // zero
                response.extend_from_slice(&[0xABu8; HANDSHAKE_SIZE - 8]);

                // S2: echo C1 back (timestamp + read_timestamp + echo)
                response.extend_from_slice(&c1);

                self.c1_data = Some(c1);
                self.state = HandshakeState::WaitingForC2;

                Ok(Some(response.freeze()))
            }
            HandshakeState::WaitingForC2 => {
                if buf.len() < HANDSHAKE_SIZE {
                    return Ok(None);
                }

                // Consume C2 (we don't validate it strictly)
                let _ = buf.split_to(HANDSHAKE_SIZE);
                self.state = HandshakeState::Done;

                Ok(Some(Bytes::new()))
            }
            HandshakeState::Done => {
                // Already completed
                Ok(None)
            }
        }
    }

    /// Check if the handshake is complete.
    pub fn is_done(&self) -> bool {
        self.state == HandshakeState::Done
    }
}

// ============================================================
// FLV Tag Parsing
// ============================================================

/// Result of parsing an FLV video tag.
#[derive(Clone, Debug)]
pub struct FlvVideoData {
    /// Whether this is a keyframe
    pub keyframe: bool,
    /// Codec ID (7 = AVC/H.264)
    pub codec_id: u8,
    /// AVC packet type (0=seq header, 1=NALU, 2=end of seq)
    pub avc_packet_type: u8,
    /// Composition time offset (signed, in ms)
    pub composition_time: i32,
    /// Raw NAL unit data (after AVC header removal)
    pub nal_data: Bytes,
}

/// Result of parsing an FLV audio tag.
#[derive(Clone, Debug)]
pub struct FlvAudioData {
    /// Sound format (10 = AAC)
    pub sound_format: u8,
    /// Sample rate index
    pub sample_rate: u8,
    /// Sample size (0 = 8bit, 1 = 16bit)
    pub sample_size: u8,
    /// Channels (0 = mono, 1 = stereo)
    pub channels: u8,
    /// AAC packet type (0 = seq header, 1 = raw)
    pub aac_packet_type: u8,
    /// Raw audio data
    pub audio_data: Bytes,
}

/// Result of parsing an Enhanced RTMP (Extended FLV) video tag.
#[derive(Clone, Debug)]
pub struct EnhancedFlvVideoData {
    /// Detected codec type
    pub codec: CodecType,
    /// Whether this is a keyframe
    pub keyframe: bool,
    /// Whether this is a sequence header (decoder config)
    pub is_sequence_header: bool,
    /// Whether this is a sequence end
    pub is_sequence_end: bool,
    /// Enhanced packet type (0-3)
    pub packet_type: u8,
    /// FourCC bytes
    pub fourcc: [u8; 4],
    /// Payload data (NAL units or decoder config)
    pub payload: Bytes,
}

/// Check if a video tag uses Enhanced RTMP format.
///
/// Enhanced RTMP sets bit 7 (0x80) of the first byte.
pub fn is_enhanced_flv(data: &Bytes) -> bool {
    !data.is_empty() && (data[0] & ENHANCED_FLAG_MASK) != 0
}

/// Parse an Enhanced RTMP (Extended FLV) video tag.
///
/// Format:
/// - Byte 0: `[1][FrameType:3][PacketType:4]`
/// - Bytes 1-4: FourCC codec identifier
/// - Remaining: depends on packet type
///
/// Returns `(codec, is_keyframe, is_seq_header, payload)`.
pub fn parse_enhanced_flv_video_tag(data: &Bytes) -> anyhow::Result<EnhancedFlvVideoData> {
    if data.len() < 5 {
        anyhow::bail!("Enhanced FLV video tag too short: {} bytes", data.len());
    }

    let first_byte = data[0];
    let frame_type = (first_byte >> 4) & 0x07; // 3 bits after the IsExHeader flag
    let packet_type = first_byte & 0x0F; // lower 4 bits
    let keyframe = frame_type == 1 || frame_type == 4; // key or generated key

    let fourcc: [u8; 4] = [data[1], data[2], data[3], data[4]];
    let codec = fourcc_to_codec(&fourcc)?;

    let is_sequence_header = packet_type == ENHANCED_PACKET_SEQUENCE_START;
    let is_sequence_end = packet_type == ENHANCED_PACKET_SEQUENCE_END;

    let payload = match packet_type {
        ENHANCED_PACKET_SEQUENCE_START => {
            // Bytes 5+: decoder configuration record
            if data.len() > 5 {
                data.slice(5..)
            } else {
                Bytes::new()
            }
        }
        ENHANCED_PACKET_CODED_FRAMES => {
            // Bytes 5-7: composition time offset (3 bytes, signed)
            // Bytes 8+: NAL data
            if data.len() > 8 {
                data.slice(8..)
            } else {
                Bytes::new()
            }
        }
        ENHANCED_PACKET_CODED_FRAMES_X => {
            // No composition time, Bytes 5+: NAL data
            if data.len() > 5 {
                data.slice(5..)
            } else {
                Bytes::new()
            }
        }
        ENHANCED_PACKET_SEQUENCE_END => Bytes::new(),
        _ => {
            // Unknown packet type, pass remaining bytes
            if data.len() > 5 {
                data.slice(5..)
            } else {
                Bytes::new()
            }
        }
    };

    Ok(EnhancedFlvVideoData {
        codec,
        keyframe,
        is_sequence_header,
        is_sequence_end,
        packet_type,
        fourcc,
        payload,
    })
}

/// Map a FourCC identifier to a `CodecType`.
fn fourcc_to_codec(fourcc: &[u8; 4]) -> anyhow::Result<CodecType> {
    match fourcc {
        b"hvc1" => Ok(CodecType::H265),
        b"vp09" => Ok(CodecType::VP9),
        b"av01" => Ok(CodecType::AV1),
        _ => {
            let s = std::str::from_utf8(fourcc).unwrap_or("????");
            anyhow::bail!("unsupported Enhanced RTMP FourCC: {}", s)
        }
    }
}

/// Map a `CodecType` to its FourCC bytes for Enhanced RTMP.
fn codec_to_fourcc(codec: &CodecType) -> anyhow::Result<[u8; 4]> {
    match codec {
        CodecType::H265 => Ok(FOURCC_HEVC),
        CodecType::VP9 => Ok(FOURCC_VP09),
        CodecType::AV1 => Ok(FOURCC_AV01),
        _ => anyhow::bail!("codec {:?} does not have an Enhanced RTMP FourCC", codec),
    }
}

/// Build an Enhanced RTMP video tag from payload data.
///
/// Constructs a proper Enhanced FLV tag with the IsExHeader flag,
/// frame type, packet type, and FourCC.
pub fn build_enhanced_flv_video_tag(
    codec: &CodecType,
    payload: &Bytes,
    keyframe: bool,
) -> anyhow::Result<Bytes> {
    let fourcc = codec_to_fourcc(codec)?;
    let frame_type: u8 = if keyframe { 1 } else { 2 };
    let packet_type = ENHANCED_PACKET_CODED_FRAMES_X; // no composition time

    let mut buf = BytesMut::with_capacity(5 + payload.len());
    // Byte 0: [1][FrameType:3][PacketType:4]
    buf.put_u8(ENHANCED_FLAG_MASK | (frame_type << 4) | packet_type);
    // Bytes 1-4: FourCC
    buf.extend_from_slice(&fourcc);
    // Payload
    buf.extend_from_slice(payload);

    Ok(buf.freeze())
}

/// Build an Enhanced RTMP sequence header tag.
///
/// Used for sending decoder configuration records (e.g., HEVCDecoderConfigurationRecord).
pub fn build_enhanced_flv_seq_header(
    codec: &CodecType,
    config: &Bytes,
) -> anyhow::Result<Bytes> {
    let fourcc = codec_to_fourcc(codec)?;
    let frame_type: u8 = 1; // keyframe
    let packet_type = ENHANCED_PACKET_SEQUENCE_START;

    let mut buf = BytesMut::with_capacity(5 + config.len());
    buf.put_u8(ENHANCED_FLAG_MASK | (frame_type << 4) | packet_type);
    buf.extend_from_slice(&fourcc);
    buf.extend_from_slice(config);

    Ok(buf.freeze())
}

/// Parse an FLV video tag payload into video data.
///
/// Automatically detects Enhanced RTMP format and delegates accordingly.
/// For classic RTMP, parses the standard AVC format.
pub fn parse_flv_video_tag(data: &Bytes) -> anyhow::Result<FlvVideoData> {
    if data.len() < 5 {
        anyhow::bail!("FLV video tag too short: {} bytes", data.len());
    }

    // Check for Enhanced RTMP — delegate to the enhanced parser instead
    if is_enhanced_flv(data) {
        // Return a FlvVideoData that maps the enhanced data for backward compat
        let enhanced = parse_enhanced_flv_video_tag(data)?;
        return Ok(FlvVideoData {
            keyframe: enhanced.keyframe,
            codec_id: 0, // not applicable for enhanced
            avc_packet_type: if enhanced.is_sequence_header {
                AVC_PACKET_TYPE_SEQ_HEADER
            } else {
                AVC_PACKET_TYPE_NALU
            },
            composition_time: 0,
            nal_data: enhanced.payload,
        });
    }

    let first_byte = data[0];
    let frame_type = (first_byte >> 4) & 0x0F;
    let codec_id = first_byte & 0x0F;
    let keyframe = frame_type == 1;

    if codec_id != FLV_VIDEO_CODEC_AVC {
        anyhow::bail!("unsupported FLV video codec: {}", codec_id);
    }

    let avc_packet_type = data[1];
    let composition_time = {
        let b = [0u8, data[2], data[3], data[4]];
        let raw = i32::from_be_bytes(b);
        // sign extend from 24-bit
        if raw & 0x0080_0000 != 0 {
            raw | (0xFF << 24)
        } else {
            raw
        }
    };

    let nal_data = if data.len() > 5 {
        data.slice(5..)
    } else {
        Bytes::new()
    };

    Ok(FlvVideoData {
        keyframe,
        codec_id,
        avc_packet_type,
        composition_time,
        nal_data,
    })
}

/// Parse an FLV audio tag payload into audio data.
///
/// The payload starts with the FLV audio tag header byte, followed by
/// codec-specific data (AAC format).
pub fn parse_flv_audio_tag(data: &Bytes) -> anyhow::Result<FlvAudioData> {
    if data.len() < 2 {
        anyhow::bail!("FLV audio tag too short: {} bytes", data.len());
    }

    let first_byte = data[0];
    let sound_format = (first_byte >> 4) & 0x0F;
    let sample_rate = (first_byte >> 2) & 0x03;
    let sample_size = (first_byte >> 1) & 0x01;
    let channels = first_byte & 0x01;

    let aac_packet_type = if sound_format == FLV_AUDIO_CODEC_AAC {
        if data.len() < 2 {
            anyhow::bail!("AAC audio tag missing packet type byte");
        }
        data[1]
    } else {
        0
    };

    let audio_offset = if sound_format == FLV_AUDIO_CODEC_AAC { 2 } else { 1 };
    let audio_data = if data.len() > audio_offset {
        data.slice(audio_offset..)
    } else {
        Bytes::new()
    };

    Ok(FlvAudioData {
        sound_format,
        sample_rate,
        sample_size,
        channels,
        aac_packet_type,
        audio_data,
    })
}

/// Build an FLV video tag payload from NAL data.
///
/// Creates a proper FLV video tag with AVC NALU packet type.
pub fn build_flv_video_tag(nal_data: &[u8], keyframe: bool) -> Bytes {
    let frame_type: u8 = if keyframe { 1 } else { 2 };
    let mut buf = BytesMut::with_capacity(5 + nal_data.len());

    buf.put_u8((frame_type << 4) | FLV_VIDEO_CODEC_AVC);
    buf.put_u8(AVC_PACKET_TYPE_NALU); // NALU
    // Composition time offset = 0
    buf.put_u8(0);
    buf.put_u8(0);
    buf.put_u8(0);
    buf.extend_from_slice(nal_data);

    buf.freeze()
}

/// Build an FLV audio tag payload from raw AAC data.
pub fn build_flv_audio_tag(aac_data: &[u8]) -> Bytes {
    let mut buf = BytesMut::with_capacity(2 + aac_data.len());

    // AAC, 44kHz, 16-bit, stereo
    buf.put_u8((FLV_AUDIO_CODEC_AAC << 4) | 0x0F);
    buf.put_u8(AAC_PACKET_TYPE_RAW);
    buf.extend_from_slice(aac_data);

    buf.freeze()
}

/// Detect the video codec from a raw FLV video tag.
///
/// Checks Enhanced RTMP first (FourCC), then falls back to classic codec ID.
pub fn detect_video_codec(data: &Bytes) -> Option<CodecType> {
    if data.is_empty() {
        return None;
    }
    if is_enhanced_flv(data) {
        if data.len() >= 5 {
            let fourcc: [u8; 4] = [data[1], data[2], data[3], data[4]];
            return fourcc_to_codec(&fourcc).ok();
        }
        return None;
    }
    let codec_id = data[0] & 0x0F;
    match codec_id {
        FLV_VIDEO_CODEC_AVC => Some(CodecType::H264),
        _ => None,
    }
}

/// Serialize a full RTMP chunk (basic header + message header + chunked payload).
///
/// Splits the payload into chunks of `chunk_size` bytes, using Type0 for the first
/// and Type3 for continuation chunks.
pub fn serialize_chunk(
    chunk_stream_id: u32,
    header: &ChunkMessageHeader,
    payload: &[u8],
    chunk_size: u32,
) -> BytesMut {
    let mut out = BytesMut::new();
    let chunk_size = chunk_size as usize;

    // First chunk: Type0 basic header + full message header
    let basic = ChunkBasicHeader {
        chunk_type: ChunkType::Type0,
        chunk_stream_id,
    };
    out.extend_from_slice(&basic.serialize());
    out.extend_from_slice(&header.serialize_type0());

    let first_len = std::cmp::min(payload.len(), chunk_size);
    out.extend_from_slice(&payload[..first_len]);

    // Continuation chunks: Type3 basic header only
    let mut offset = first_len;
    while offset < payload.len() {
        let cont_basic = ChunkBasicHeader {
            chunk_type: ChunkType::Type3,
            chunk_stream_id,
        };
        out.extend_from_slice(&cont_basic.serialize());

        let end = std::cmp::min(offset + chunk_size, payload.len());
        out.extend_from_slice(&payload[offset..end]);
        offset = end;
    }

    out
}

// ============================================================
// Tests
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    // --- Handshake tests ---

    #[test]
    fn test_handshake_c0c1_processing() {
        let mut hs = Handshake::new();
        assert_eq!(hs.state, HandshakeState::WaitingForC0C1);

        let mut buf = BytesMut::new();
        buf.put_u8(RTMP_VERSION); // C0
        buf.extend_from_slice(&[0u8; HANDSHAKE_SIZE]); // C1

        let result = hs.process(&mut buf).expect("should parse");
        assert!(result.is_some());
        assert_eq!(hs.state, HandshakeState::WaitingForC2);

        let response = result.expect("should have response");
        // S0(1) + S1(1536) + S2(1536) = 3073
        assert_eq!(response.len(), 1 + HANDSHAKE_SIZE * 2);
        assert_eq!(response[0], RTMP_VERSION);
    }

    #[test]
    fn test_handshake_c2_processing() {
        let mut hs = Handshake::new();
        let mut buf = BytesMut::new();
        buf.put_u8(RTMP_VERSION);
        buf.extend_from_slice(&[0u8; HANDSHAKE_SIZE]);
        let _ = hs.process(&mut buf).expect("c0c1 ok");

        // Now send C2
        let mut buf2 = BytesMut::new();
        buf2.extend_from_slice(&[0u8; HANDSHAKE_SIZE]);
        let result = hs.process(&mut buf2).expect("c2 ok");
        assert!(result.is_some());
        assert!(hs.is_done());
    }

    #[test]
    fn test_handshake_invalid_version() {
        let mut hs = Handshake::new();
        let mut buf = BytesMut::new();
        buf.put_u8(5); // wrong version
        buf.extend_from_slice(&[0u8; HANDSHAKE_SIZE]);

        let result = hs.process(&mut buf);
        assert!(result.is_err());
    }

    #[test]
    fn test_handshake_incomplete_c1() {
        let mut hs = Handshake::new();
        let mut buf = BytesMut::new();
        buf.put_u8(RTMP_VERSION);
        buf.extend_from_slice(&[0u8; 100]); // not enough

        let result = hs.process(&mut buf).expect("should not error");
        assert!(result.is_none()); // needs more data
        assert_eq!(hs.state, HandshakeState::WaitingForC0C1);
    }

    // --- Chunk Basic Header tests ---

    #[test]
    fn test_chunk_basic_header_1byte() {
        // fmt=0, csid=3
        let data = [0x03u8];
        let (header, consumed) = ChunkBasicHeader::parse(&data)
            .expect("parse ok")
            .expect("complete");
        assert_eq!(consumed, 1);
        assert_eq!(header.chunk_type, ChunkType::Type0);
        assert_eq!(header.chunk_stream_id, 3);
    }

    #[test]
    fn test_chunk_basic_header_2byte() {
        // fmt=0, csid_field=0 -> 2-byte, csid = data[1] + 64
        let data = [0x00, 0x05]; // csid = 5 + 64 = 69
        let (header, consumed) = ChunkBasicHeader::parse(&data)
            .expect("parse ok")
            .expect("complete");
        assert_eq!(consumed, 2);
        assert_eq!(header.chunk_stream_id, 69);
    }

    #[test]
    fn test_chunk_basic_header_3byte() {
        // fmt=0, csid_field=1 -> 3-byte, csid = data[2]*256 + data[1] + 64
        let data = [0x01, 0x10, 0x01]; // csid = 1*256 + 16 + 64 = 336
        let (header, consumed) = ChunkBasicHeader::parse(&data)
            .expect("parse ok")
            .expect("complete");
        assert_eq!(consumed, 3);
        assert_eq!(header.chunk_stream_id, 336);
    }

    #[test]
    fn test_chunk_basic_header_roundtrip() {
        for csid in [2u32, 3, 63, 64, 100, 300, 500] {
            let original = ChunkBasicHeader {
                chunk_type: ChunkType::Type0,
                chunk_stream_id: csid,
            };
            let serialized = original.serialize();
            let (parsed, _) = ChunkBasicHeader::parse(&serialized)
                .expect("parse ok")
                .expect("complete");
            assert_eq!(parsed.chunk_stream_id, csid, "roundtrip failed for csid={}", csid);
        }
    }

    // --- Chunk Message Header tests ---

    #[test]
    fn test_chunk_message_header_type0_parse() {
        let mut data = BytesMut::new();
        write_u24_be(&mut data, 1000); // timestamp
        write_u24_be(&mut data, 256); // message length
        data.put_u8(20); // message type (command)
        data.put_u32_le(1); // stream id (little-endian)

        let (header, consumed) = ChunkMessageHeader::parse(&data, ChunkType::Type0, None)
            .expect("parse ok")
            .expect("complete");
        assert_eq!(consumed, 11);
        assert_eq!(header.timestamp, 1000);
        assert_eq!(header.message_length, 256);
        assert_eq!(header.message_type_id, 20);
        assert_eq!(header.message_stream_id, 1);
    }

    // --- AMF0 encode/decode tests ---

    #[test]
    fn test_amf0_number_roundtrip() {
        let val = Amf0Value::Number(42.5);
        let mut buf = BytesMut::new();
        val.encode(&mut buf);

        let (decoded, consumed) = Amf0Value::decode(&buf).expect("decode ok");
        assert_eq!(consumed, 9);
        assert_eq!(decoded, Amf0Value::Number(42.5));
    }

    #[test]
    fn test_amf0_boolean_roundtrip() {
        for b in [true, false] {
            let val = Amf0Value::Boolean(b);
            let mut buf = BytesMut::new();
            val.encode(&mut buf);

            let (decoded, _) = Amf0Value::decode(&buf).expect("decode ok");
            assert_eq!(decoded, Amf0Value::Boolean(b));
        }
    }

    #[test]
    fn test_amf0_string_roundtrip() {
        let val = Amf0Value::String("hello world".to_string());
        let mut buf = BytesMut::new();
        val.encode(&mut buf);

        let (decoded, consumed) = Amf0Value::decode(&buf).expect("decode ok");
        assert_eq!(consumed, 1 + 2 + 11); // marker + len(2) + "hello world"(11)
        assert_eq!(decoded, Amf0Value::String("hello world".to_string()));
    }

    #[test]
    fn test_amf0_null_roundtrip() {
        let val = Amf0Value::Null;
        let mut buf = BytesMut::new();
        val.encode(&mut buf);

        let (decoded, consumed) = Amf0Value::decode(&buf).expect("decode ok");
        assert_eq!(consumed, 1);
        assert_eq!(decoded, Amf0Value::Null);
    }

    #[test]
    fn test_amf0_undefined_roundtrip() {
        let val = Amf0Value::Undefined;
        let mut buf = BytesMut::new();
        val.encode(&mut buf);

        let (decoded, consumed) = Amf0Value::decode(&buf).expect("decode ok");
        assert_eq!(consumed, 1);
        assert_eq!(decoded, Amf0Value::Undefined);
    }

    #[test]
    fn test_amf0_object_roundtrip() {
        let val = Amf0Value::Object(vec![
            ("app".to_string(), Amf0Value::String("live".to_string())),
            ("type".to_string(), Amf0Value::String("nonprivate".to_string())),
            ("flashVer".to_string(), Amf0Value::Number(31.0)),
        ]);
        let mut buf = BytesMut::new();
        val.encode(&mut buf);

        let (decoded, _) = Amf0Value::decode(&buf).expect("decode ok");
        if let Amf0Value::Object(pairs) = &decoded {
            assert_eq!(pairs.len(), 3);
            assert_eq!(pairs[0].0, "app");
            assert_eq!(pairs[0].1, Amf0Value::String("live".to_string()));
        } else {
            panic!("expected Object");
        }
    }

    #[test]
    fn test_amf0_ecma_array_roundtrip() {
        let val = Amf0Value::EcmaArray(vec![
            ("duration".to_string(), Amf0Value::Number(0.0)),
            ("width".to_string(), Amf0Value::Number(1920.0)),
        ]);
        let mut buf = BytesMut::new();
        val.encode(&mut buf);

        let (decoded, _) = Amf0Value::decode(&buf).expect("decode ok");
        if let Amf0Value::EcmaArray(pairs) = &decoded {
            assert_eq!(pairs.len(), 2);
            assert_eq!(pairs[0].0, "duration");
        } else {
            panic!("expected EcmaArray");
        }
    }

    #[test]
    fn test_amf0_decode_all() {
        let values = vec![
            Amf0Value::String("connect".to_string()),
            Amf0Value::Number(1.0),
            Amf0Value::Null,
        ];
        let mut buf = BytesMut::new();
        for v in &values {
            v.encode(&mut buf);
        }

        let decoded = Amf0Value::decode_all(&buf).expect("decode_all ok");
        assert_eq!(decoded.len(), 3);
        assert_eq!(decoded[0], Amf0Value::String("connect".to_string()));
        assert_eq!(decoded[1], Amf0Value::Number(1.0));
        assert_eq!(decoded[2], Amf0Value::Null);
    }

    #[test]
    fn test_amf0_value_accessors() {
        let s = Amf0Value::String("test".to_string());
        assert_eq!(s.as_str(), Some("test"));
        assert_eq!(s.as_number(), None);

        let n = Amf0Value::Number(99.0);
        assert_eq!(n.as_number(), Some(99.0));
        assert_eq!(n.as_str(), None);

        let obj = Amf0Value::Object(vec![
            ("key".to_string(), Amf0Value::Number(1.0)),
        ]);
        assert!(obj.as_object().is_some());
        assert_eq!(
            obj.get_property("key"),
            Some(&Amf0Value::Number(1.0))
        );
        assert_eq!(obj.get_property("missing"), None);
    }

    // --- FLV tag parsing tests ---

    #[test]
    fn test_parse_flv_video_tag_keyframe() {
        let mut data = BytesMut::new();
        data.put_u8((1 << 4) | FLV_VIDEO_CODEC_AVC); // keyframe + AVC
        data.put_u8(AVC_PACKET_TYPE_NALU); // NALU
        data.put_u8(0); data.put_u8(0); data.put_u8(0); // composition time = 0
        data.extend_from_slice(&[0x00, 0x00, 0x00, 0x04, 0x65, 0x88, 0x80, 0x40]); // NAL data

        let result = parse_flv_video_tag(&data.freeze()).expect("parse ok");
        assert!(result.keyframe);
        assert_eq!(result.codec_id, FLV_VIDEO_CODEC_AVC);
        assert_eq!(result.avc_packet_type, AVC_PACKET_TYPE_NALU);
        assert_eq!(result.nal_data.len(), 8);
    }

    #[test]
    fn test_parse_flv_video_tag_interframe() {
        let mut data = BytesMut::new();
        data.put_u8((2 << 4) | FLV_VIDEO_CODEC_AVC); // inter frame + AVC
        data.put_u8(AVC_PACKET_TYPE_NALU);
        data.put_u8(0); data.put_u8(0); data.put_u8(0);
        data.extend_from_slice(&[0x41, 0x9A]);

        let result = parse_flv_video_tag(&data.freeze()).expect("parse ok");
        assert!(!result.keyframe);
    }

    #[test]
    fn test_parse_flv_audio_tag_aac() {
        let mut data = BytesMut::new();
        data.put_u8((FLV_AUDIO_CODEC_AAC << 4) | 0x0F); // AAC, 44kHz, 16-bit, stereo
        data.put_u8(AAC_PACKET_TYPE_RAW);
        data.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]);

        let result = parse_flv_audio_tag(&data.freeze()).expect("parse ok");
        assert_eq!(result.sound_format, FLV_AUDIO_CODEC_AAC);
        assert_eq!(result.aac_packet_type, AAC_PACKET_TYPE_RAW);
        assert_eq!(result.audio_data.len(), 4);
    }

    #[test]
    fn test_build_flv_video_tag() {
        let nal = [0x65, 0x88, 0x80, 0x40];
        let tag = build_flv_video_tag(&nal, true);

        let parsed = parse_flv_video_tag(&tag).expect("parse ok");
        assert!(parsed.keyframe);
        assert_eq!(parsed.nal_data, &nal[..]);
    }

    #[test]
    fn test_build_flv_audio_tag() {
        let aac = [0xDE, 0xAD];
        let tag = build_flv_audio_tag(&aac);

        let parsed = parse_flv_audio_tag(&tag).expect("parse ok");
        assert_eq!(parsed.sound_format, FLV_AUDIO_CODEC_AAC);
        assert_eq!(parsed.aac_packet_type, AAC_PACKET_TYPE_RAW);
        assert_eq!(parsed.audio_data, &aac[..]);
    }

    // --- Enhanced RTMP tests ---

    #[test]
    fn test_is_enhanced_flv_flag() {
        // Classic: keyframe + AVC = 0x17 (bit 7 = 0)
        let classic = Bytes::from_static(&[0x17, 0x00, 0x00, 0x00, 0x00]);
        assert!(!is_enhanced_flv(&classic));

        // Enhanced: 0x80 | (1 << 4) | 0 = 0x90 (bit 7 = 1)
        let enhanced = Bytes::from_static(&[0x90, b'h', b'v', b'c', b'1']);
        assert!(is_enhanced_flv(&enhanced));
    }

    #[test]
    fn test_parse_enhanced_flv_hevc_keyframe() {
        let mut data = BytesMut::new();
        // IsExHeader(1) + FrameType=1(key) + PacketType=3(coded_frames_x)
        data.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_CODED_FRAMES_X);
        data.extend_from_slice(b"hvc1"); // FourCC
        data.extend_from_slice(&[0xDE, 0xAD, 0xBE, 0xEF]); // NAL data

        let result = parse_enhanced_flv_video_tag(&data.freeze()).expect("parse ok");
        assert_eq!(result.codec, CodecType::H265);
        assert!(result.keyframe);
        assert!(!result.is_sequence_header);
        assert_eq!(result.payload.len(), 4);
        assert_eq!(&result.payload[..], &[0xDE, 0xAD, 0xBE, 0xEF]);
    }

    #[test]
    fn test_parse_enhanced_flv_hevc_seq_header() {
        let mut data = BytesMut::new();
        // IsExHeader(1) + FrameType=1(key) + PacketType=0(sequence_start)
        data.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_SEQUENCE_START);
        data.extend_from_slice(b"hvc1");
        data.extend_from_slice(&[0x01, 0x02, 0x03]); // config record

        let result = parse_enhanced_flv_video_tag(&data.freeze()).expect("parse ok");
        assert_eq!(result.codec, CodecType::H265);
        assert!(result.is_sequence_header);
        assert!(result.keyframe);
        assert_eq!(result.payload.len(), 3);
    }

    #[test]
    fn test_parse_enhanced_flv_vp9() {
        let mut data = BytesMut::new();
        data.put_u8(ENHANCED_FLAG_MASK | (2 << 4) | ENHANCED_PACKET_CODED_FRAMES_X);
        data.extend_from_slice(b"vp09");
        data.extend_from_slice(&[0x01, 0x02]);

        let result = parse_enhanced_flv_video_tag(&data.freeze()).expect("parse ok");
        assert_eq!(result.codec, CodecType::VP9);
        assert!(!result.keyframe); // frame_type=2 = inter
    }

    #[test]
    fn test_parse_enhanced_flv_av1() {
        let mut data = BytesMut::new();
        data.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_CODED_FRAMES_X);
        data.extend_from_slice(b"av01");
        data.extend_from_slice(&[0xAA, 0xBB]);

        let result = parse_enhanced_flv_video_tag(&data.freeze()).expect("parse ok");
        assert_eq!(result.codec, CodecType::AV1);
        assert!(result.keyframe);
    }

    #[test]
    fn test_parse_enhanced_flv_coded_frames_with_comp_time() {
        let mut data = BytesMut::new();
        // PacketType=1 (coded_frames with composition time)
        data.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_CODED_FRAMES);
        data.extend_from_slice(b"hvc1");
        // Composition time offset: 3 bytes
        data.put_u8(0x00);
        data.put_u8(0x00);
        data.put_u8(0x28); // 40ms
        // NAL data
        data.extend_from_slice(&[0x11, 0x22]);

        let result = parse_enhanced_flv_video_tag(&data.freeze()).expect("parse ok");
        assert_eq!(result.codec, CodecType::H265);
        assert_eq!(result.packet_type, ENHANCED_PACKET_CODED_FRAMES);
        assert_eq!(result.payload.len(), 2);
    }

    #[test]
    fn test_parse_enhanced_flv_sequence_end() {
        let mut data = BytesMut::new();
        data.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_SEQUENCE_END);
        data.extend_from_slice(b"hvc1");

        let result = parse_enhanced_flv_video_tag(&data.freeze()).expect("parse ok");
        assert!(result.is_sequence_end);
        assert!(result.payload.is_empty());
    }

    #[test]
    fn test_parse_enhanced_flv_unknown_fourcc() {
        let mut data = BytesMut::new();
        data.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_CODED_FRAMES_X);
        data.extend_from_slice(b"xxxx");
        data.extend_from_slice(&[0x01]);

        let result = parse_enhanced_flv_video_tag(&data.freeze());
        assert!(result.is_err());
    }

    #[test]
    fn test_build_enhanced_flv_video_tag_hevc() {
        let payload = Bytes::from_static(&[0xDE, 0xAD]);
        let tag = build_enhanced_flv_video_tag(&CodecType::H265, &payload, true)
            .expect("build ok");

        // Verify roundtrip
        let parsed = parse_enhanced_flv_video_tag(&tag).expect("parse ok");
        assert_eq!(parsed.codec, CodecType::H265);
        assert!(parsed.keyframe);
        assert_eq!(parsed.payload, payload);
    }

    #[test]
    fn test_build_enhanced_flv_seq_header() {
        let config = Bytes::from_static(&[0x01, 0x02, 0x03, 0x04]);
        let tag = build_enhanced_flv_seq_header(&CodecType::H265, &config)
            .expect("build ok");

        let parsed = parse_enhanced_flv_video_tag(&tag).expect("parse ok");
        assert!(parsed.is_sequence_header);
        assert_eq!(parsed.codec, CodecType::H265);
        assert_eq!(parsed.payload, config);
    }

    #[test]
    fn test_build_enhanced_flv_unsupported_codec() {
        let payload = Bytes::from_static(&[0x01]);
        let result = build_enhanced_flv_video_tag(&CodecType::H264, &payload, true);
        assert!(result.is_err()); // H264 uses classic FLV, not Enhanced
    }

    #[test]
    fn test_detect_video_codec_classic_h264() {
        let data = Bytes::from_static(&[0x17, 0x01, 0x00, 0x00, 0x00]);
        assert_eq!(detect_video_codec(&data), Some(CodecType::H264));
    }

    #[test]
    fn test_detect_video_codec_enhanced_hevc() {
        let mut buf = BytesMut::new();
        buf.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_CODED_FRAMES_X);
        buf.extend_from_slice(b"hvc1");
        assert_eq!(detect_video_codec(&buf.freeze()), Some(CodecType::H265));
    }

    #[test]
    fn test_detect_video_codec_enhanced_av1() {
        let mut buf = BytesMut::new();
        buf.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_SEQUENCE_START);
        buf.extend_from_slice(b"av01");
        assert_eq!(detect_video_codec(&buf.freeze()), Some(CodecType::AV1));
    }

    #[test]
    fn test_parse_flv_video_tag_delegates_to_enhanced() {
        // When parse_flv_video_tag receives an enhanced tag, it should still work
        let mut data = BytesMut::new();
        data.put_u8(ENHANCED_FLAG_MASK | (1 << 4) | ENHANCED_PACKET_SEQUENCE_START);
        data.extend_from_slice(b"hvc1");
        data.extend_from_slice(&[0x01, 0x02]);

        let result = parse_flv_video_tag(&data.freeze()).expect("parse ok");
        assert!(result.keyframe);
        assert_eq!(result.avc_packet_type, AVC_PACKET_TYPE_SEQ_HEADER);
    }

    // --- RTMP Message tests ---

    #[test]
    fn test_rtmp_message_set_chunk_size_roundtrip() {
        let msg = RtmpMessage::SetChunkSize(4096);
        let (type_id, payload) = msg.serialize().expect("serialize ok");
        assert_eq!(type_id, 1);
        let parsed = RtmpMessage::parse(type_id, &payload).expect("parse ok");
        match parsed {
            RtmpMessage::SetChunkSize(size) => assert_eq!(size, 4096),
            _ => panic!("expected SetChunkSize"),
        }
    }

    #[test]
    fn test_rtmp_message_window_ack_size_roundtrip() {
        let msg = RtmpMessage::WindowAckSize(2500000);
        let (type_id, payload) = msg.serialize().expect("serialize ok");
        assert_eq!(type_id, 5);
        let parsed = RtmpMessage::parse(type_id, &payload).expect("parse ok");
        match parsed {
            RtmpMessage::WindowAckSize(size) => assert_eq!(size, 2500000),
            _ => panic!("expected WindowAckSize"),
        }
    }

    #[test]
    fn test_rtmp_message_command_roundtrip() {
        let values = vec![
            Amf0Value::String("connect".to_string()),
            Amf0Value::Number(1.0),
            Amf0Value::Object(vec![
                ("app".to_string(), Amf0Value::String("live".to_string())),
            ]),
        ];
        let msg = RtmpMessage::Command(values);
        let (type_id, payload) = msg.serialize().expect("serialize ok");
        assert_eq!(type_id, 20);

        let parsed = RtmpMessage::parse(type_id, &payload).expect("parse ok");
        match parsed {
            RtmpMessage::Command(vals) => {
                assert_eq!(vals.len(), 3);
                assert_eq!(vals[0].as_str(), Some("connect"));
                assert_eq!(vals[1].as_number(), Some(1.0));
            }
            _ => panic!("expected Command"),
        }
    }

    // --- Serialize chunk test ---

    #[test]
    fn test_serialize_chunk_single() {
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: 4,
            message_type_id: 1,
            message_stream_id: 0,
        };
        let payload = [0x00, 0x00, 0x10, 0x00]; // set chunk size 4096
        let chunk = serialize_chunk(2, &header, &payload, 128);

        // Parse back basic header
        let (bh, bh_consumed) = ChunkBasicHeader::parse(&chunk)
            .expect("parse ok")
            .expect("complete");
        assert_eq!(bh.chunk_stream_id, 2);
        assert_eq!(bh.chunk_type, ChunkType::Type0);

        // Parse message header
        let (mh, mh_consumed) = ChunkMessageHeader::parse(
            &chunk[bh_consumed..],
            ChunkType::Type0,
            None,
        )
            .expect("parse ok")
            .expect("complete");
        assert_eq!(mh.message_length, 4);
        assert_eq!(mh.message_type_id, 1);

        // Payload
        let payload_start = bh_consumed + mh_consumed;
        assert_eq!(&chunk[payload_start..payload_start + 4], &payload);
    }

    #[test]
    fn test_serialize_chunk_multi() {
        let header = ChunkMessageHeader {
            timestamp: 0,
            message_length: 10,
            message_type_id: 20,
            message_stream_id: 0,
        };
        let payload = [1u8, 2, 3, 4, 5, 6, 7, 8, 9, 10];
        let chunk = serialize_chunk(3, &header, &payload, 4);

        // Should have multiple chunks: first 4 bytes + 3 continuations of 4+2 bytes
        // Verify it's longer than a single chunk
        assert!(chunk.len() > 1 + 11 + 4);
    }

    // --- ChunkType tests ---

    #[test]
    fn test_chunk_type_properties() {
        assert_eq!(ChunkType::Type0.header_size(), 11);
        assert_eq!(ChunkType::Type1.header_size(), 7);
        assert_eq!(ChunkType::Type2.header_size(), 3);
        assert_eq!(ChunkType::Type3.header_size(), 0);

        assert_eq!(ChunkType::Type0.fmt_value(), 0);
        assert_eq!(ChunkType::Type1.fmt_value(), 1);
        assert_eq!(ChunkType::Type2.fmt_value(), 2);
        assert_eq!(ChunkType::Type3.fmt_value(), 3);
    }

    // --- MessageType tests ---

    #[test]
    fn test_message_type_from_u8() {
        assert_eq!(MessageType::from_u8(1), Some(MessageType::SetChunkSize));
        assert_eq!(MessageType::from_u8(8), Some(MessageType::Audio));
        assert_eq!(MessageType::from_u8(9), Some(MessageType::Video));
        assert_eq!(MessageType::from_u8(20), Some(MessageType::Command));
        assert_eq!(MessageType::from_u8(99), None);
    }
}

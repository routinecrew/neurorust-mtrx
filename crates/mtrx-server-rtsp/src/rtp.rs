//! RTP 패킷화 / 디패킷화
//!
//! H264 NAL unit 기반 RTP 처리 (RFC 6184).
//! AAC RTP AU header 파싱 (RFC 3640).
//! RTCP SR/RR 기본 처리.

use bytes::{Bytes, BytesMut, BufMut};

use crate::contracts::{CodecType, MediaUnit};

/// RTP 패킷 최대 페이로드 크기 (MTU 1500 - IP(20) - UDP(8) - RTP(12))
const MAX_RTP_PAYLOAD: usize = 1460;

/// H264 NAL unit 타입 마스크
const NAL_TYPE_MASK: u8 = 0x1F;

/// H264 FU-A indicator type
const FU_A_TYPE: u8 = 28;

/// RTP 헤더 (RFC 3550)
#[derive(Clone, Debug)]
pub struct RtpHeader {
    /// RTP 버전 (항상 2)
    pub version: u8,
    /// 패딩 비트
    pub padding: bool,
    /// 확장 비트
    pub extension: bool,
    /// CSRC 카운트
    pub csrc_count: u8,
    /// 마커 비트 (프레임 마지막 패킷)
    pub marker: bool,
    /// 페이로드 타입
    pub payload_type: u8,
    /// 시퀀스 번호
    pub sequence_number: u16,
    /// 타임스탬프
    pub timestamp: u32,
    /// SSRC
    pub ssrc: u32,
}

impl RtpHeader {
    /// 고정 헤더 크기 (12바이트)
    pub const SIZE: usize = 12;

    /// 바이트에서 RTP 헤더 파싱
    pub fn parse(data: &[u8]) -> anyhow::Result<Self> {
        if data.len() < Self::SIZE {
            anyhow::bail!("RTP packet too short: {} bytes", data.len());
        }

        let version = (data[0] >> 6) & 0x03;
        if version != 2 {
            anyhow::bail!("unsupported RTP version: {}", version);
        }

        let padding = (data[0] >> 5) & 0x01 != 0;
        let extension = (data[0] >> 4) & 0x01 != 0;
        let csrc_count = data[0] & 0x0F;
        let marker = (data[1] >> 7) & 0x01 != 0;
        let payload_type = data[1] & 0x7F;
        let sequence_number = u16::from_be_bytes([data[2], data[3]]);
        let timestamp = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);
        let ssrc = u32::from_be_bytes([data[8], data[9], data[10], data[11]]);

        Ok(Self {
            version,
            padding,
            extension,
            csrc_count,
            marker,
            payload_type,
            sequence_number,
            timestamp,
            ssrc,
        })
    }

    /// RTP 헤더를 바이트로 직렬화
    pub fn serialize(&self) -> [u8; 12] {
        let mut buf = [0u8; 12];
        buf[0] = (self.version << 6)
            | ((self.padding as u8) << 5)
            | ((self.extension as u8) << 4)
            | (self.csrc_count & 0x0F);
        buf[1] = ((self.marker as u8) << 7) | (self.payload_type & 0x7F);
        buf[2..4].copy_from_slice(&self.sequence_number.to_be_bytes());
        buf[4..8].copy_from_slice(&self.timestamp.to_be_bytes());
        buf[8..12].copy_from_slice(&self.ssrc.to_be_bytes());
        buf
    }

    /// CSRC를 포함한 전체 헤더 크기
    pub fn total_header_size(&self) -> usize {
        Self::SIZE + (self.csrc_count as usize) * 4
    }
}

/// RTP 패킷 (헤더 + 페이로드)
#[derive(Clone, Debug)]
pub struct RtpPacket {
    pub header: RtpHeader,
    pub payload: Bytes,
}

impl RtpPacket {
    /// 바이트에서 RTP 패킷 파싱
    pub fn parse(data: &[u8]) -> anyhow::Result<Self> {
        let header = RtpHeader::parse(data)?;
        let offset = header.total_header_size();
        if data.len() < offset {
            anyhow::bail!("RTP packet truncated: header says {} bytes but only {} available", offset, data.len());
        }
        let payload = Bytes::copy_from_slice(&data[offset..]);
        Ok(Self { header, payload })
    }

    /// 완전한 RTP 패킷을 바이트로 직렬화
    pub fn serialize(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(RtpHeader::SIZE + self.payload.len());
        buf.extend_from_slice(&self.header.serialize());
        buf.extend_from_slice(&self.payload);
        buf.freeze()
    }
}

/// H264 RTP 디패킷화기
///
/// NAL unit을 조립하여 완전한 프레임(MediaUnit)을 생성한다.
pub struct H264Depacketizer {
    /// 현재 조립 중인 FU-A 버퍼
    fu_a_buffer: BytesMut,
    /// FU-A 시작 시 NAL 헤더 바이트
    fu_a_nal_header: u8,
    /// FU-A 조립 진행 중 여부
    fu_a_in_progress: bool,
}

impl Default for H264Depacketizer {
    fn default() -> Self {
        Self {
            fu_a_buffer: BytesMut::new(),
            fu_a_nal_header: 0,
            fu_a_in_progress: false,
        }
    }
}

impl H264Depacketizer {
    /// 새 디패킷화기 생성
    pub fn new() -> Self {
        Self::default()
    }

    /// RTP 페이로드에서 NAL unit 추출
    ///
    /// 완전한 NAL unit이 조립되면 Vec에 담아 반환.
    /// FU-A 중간 조각이면 빈 Vec 반환.
    /// STAP-A의 경우 여러 NAL unit을 한번에 반환.
    pub fn depacketize(&mut self, payload: &[u8]) -> anyhow::Result<Vec<Bytes>> {
        if payload.is_empty() {
            anyhow::bail!("empty RTP payload");
        }

        let nal_type = payload[0] & NAL_TYPE_MASK;

        match nal_type {
            // Single NAL unit (type 1-23)
            1..=23 => {
                self.reset_fu_a();
                Ok(vec![Bytes::copy_from_slice(payload)])
            }
            // STAP-A (type 24): Single-time aggregation packet (RFC 6184 Section 5.7.1)
            24 => {
                self.reset_fu_a();
                let mut nals = Vec::new();
                let mut offset = 1; // skip STAP-A header byte

                while offset + 2 <= payload.len() {
                    let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                    offset += 2;
                    if offset + size > payload.len() {
                        anyhow::bail!(
                            "STAP-A NAL unit truncated: need {} bytes at offset {}, have {}",
                            size, offset, payload.len() - offset
                        );
                    }
                    nals.push(Bytes::copy_from_slice(&payload[offset..offset + size]));
                    offset += size;
                }

                if nals.is_empty() {
                    anyhow::bail!("STAP-A packet contains no NAL units");
                }
                Ok(nals)
            }
            // FU-A (type 28): Fragmentation unit
            FU_A_TYPE => {
                if payload.len() < 2 {
                    anyhow::bail!("FU-A packet too short");
                }
                let fu_header = payload[1];
                let start = (fu_header >> 7) & 0x01 != 0;
                let end = (fu_header >> 6) & 0x01 != 0;
                let nal_type_inner = fu_header & NAL_TYPE_MASK;

                if start {
                    self.fu_a_buffer.clear();
                    // NRI bits from FU indicator + type from FU header
                    self.fu_a_nal_header = (payload[0] & 0xE0) | nal_type_inner;
                    self.fu_a_buffer.put_u8(self.fu_a_nal_header);
                    self.fu_a_buffer.extend_from_slice(&payload[2..]);
                    self.fu_a_in_progress = true;
                    Ok(vec![])
                } else if self.fu_a_in_progress {
                    self.fu_a_buffer.extend_from_slice(&payload[2..]);
                    if end {
                        self.fu_a_in_progress = false;
                        let nal = self.fu_a_buffer.split().freeze();
                        Ok(vec![nal])
                    } else {
                        Ok(vec![])
                    }
                } else {
                    // FU-A continuation without start — drop
                    tracing::warn!("FU-A continuation without start, dropping");
                    Ok(vec![])
                }
            }
            _ => {
                tracing::debug!(nal_type, "unsupported H.264 NAL unit type, passing through");
                Ok(vec![Bytes::copy_from_slice(payload)])
            }
        }
    }

    fn reset_fu_a(&mut self) {
        if self.fu_a_in_progress {
            tracing::warn!("incomplete FU-A discarded");
            self.fu_a_buffer.clear();
            self.fu_a_in_progress = false;
        }
    }
}

/// H264 RTP 패킷화기
///
/// MediaUnit의 페이로드(NAL unit)를 RTP 패킷으로 분할한다.
pub struct H264Packetizer {
    ssrc: u32,
    sequence_number: u16,
    payload_type: u8,
}

impl H264Packetizer {
    /// 새 패킷화기 생성
    pub fn new(ssrc: u32, payload_type: u8) -> Self {
        Self {
            ssrc,
            sequence_number: 0,
            payload_type,
        }
    }

    /// MediaUnit을 RTP 패킷들로 변환
    pub fn packetize(&mut self, unit: &MediaUnit) -> Vec<RtpPacket> {
        let nal_data = &unit.payload;
        let timestamp = unit.pts as u32;

        if nal_data.len() <= MAX_RTP_PAYLOAD {
            // Single NAL unit packet
            let packet = self.make_packet(nal_data.clone(), timestamp, true);
            vec![packet]
        } else {
            // FU-A fragmentation
            self.fragment_fu_a(nal_data, timestamp)
        }
    }

    fn fragment_fu_a(&mut self, nal_data: &Bytes, timestamp: u32) -> Vec<RtpPacket> {
        let mut packets = Vec::new();
        let nal_header = nal_data[0];
        let nri = nal_header & 0xE0;
        let nal_type = nal_header & NAL_TYPE_MASK;

        // FU indicator + FU header = 2 bytes overhead
        let max_fragment = MAX_RTP_PAYLOAD - 2;
        let nal_body = &nal_data[1..]; // NAL header 제외
        let total_fragments = nal_body.len().div_ceil(max_fragment);

        for (i, chunk) in nal_body.chunks(max_fragment).enumerate() {
            let start = i == 0;
            let end = i == total_fragments - 1;

            let fu_indicator = nri | FU_A_TYPE;
            let fu_header = ((start as u8) << 7) | ((end as u8) << 6) | nal_type;

            let mut payload = BytesMut::with_capacity(2 + chunk.len());
            payload.put_u8(fu_indicator);
            payload.put_u8(fu_header);
            payload.extend_from_slice(chunk);

            let packet = self.make_packet(payload.freeze(), timestamp, end);
            packets.push(packet);
        }

        packets
    }

    fn make_packet(&mut self, payload: Bytes, timestamp: u32, marker: bool) -> RtpPacket {
        let seq = self.sequence_number;
        self.sequence_number = self.sequence_number.wrapping_add(1);

        RtpPacket {
            header: RtpHeader {
                version: 2,
                padding: false,
                extension: false,
                csrc_count: 0,
                marker,
                payload_type: self.payload_type,
                sequence_number: seq,
                timestamp,
                ssrc: self.ssrc,
            },
            payload,
        }
    }
}

/// H.265 (HEVC) NAL unit type mask (6 bits at position [6:1] of first byte)
const H265_NAL_TYPE_MASK: u8 = 0x3F;

/// H.265 Aggregation Packet type
const H265_AP_TYPE: u8 = 48;

/// H.265 Fragmentation Unit type
const H265_FU_TYPE: u8 = 49;

/// H.265 RTP depacketizer (RFC 7798)
///
/// Reassembles H.265 NAL units from RTP packets.
pub struct H265Depacketizer {
    /// FU reassembly buffer
    fu_buffer: BytesMut,
    /// First two bytes of the NAL unit header being reassembled
    fu_nal_header: [u8; 2],
    /// FU reassembly in progress
    fu_in_progress: bool,
}

impl Default for H265Depacketizer {
    fn default() -> Self {
        Self {
            fu_buffer: BytesMut::new(),
            fu_nal_header: [0; 2],
            fu_in_progress: false,
        }
    }
}

impl H265Depacketizer {
    /// Create a new H.265 depacketizer
    pub fn new() -> Self {
        Self::default()
    }

    /// Extract NAL units from an RTP payload
    ///
    /// Returns completed NAL units. Empty Vec if FU is in progress.
    pub fn depacketize(&mut self, payload: &[u8]) -> anyhow::Result<Vec<Bytes>> {
        if payload.len() < 2 {
            anyhow::bail!("H.265 RTP payload too short: {} bytes", payload.len());
        }

        // H.265 NAL unit type is in bits [6:1] of the first byte
        let nal_type = (payload[0] >> 1) & H265_NAL_TYPE_MASK;

        match nal_type {
            // Single NAL unit (types 0-47)
            0..=47 => {
                self.reset_fu();
                Ok(vec![Bytes::copy_from_slice(payload)])
            }
            // AP (Aggregation Packet, type 48)
            H265_AP_TYPE => {
                self.reset_fu();
                let mut nals = Vec::new();
                let mut offset = 2; // skip 2-byte PayloadHdr

                while offset + 2 <= payload.len() {
                    let size = u16::from_be_bytes([payload[offset], payload[offset + 1]]) as usize;
                    offset += 2;
                    if offset + size > payload.len() {
                        anyhow::bail!(
                            "H.265 AP NAL truncated: need {} bytes at offset {}, have {}",
                            size, offset, payload.len() - offset
                        );
                    }
                    nals.push(Bytes::copy_from_slice(&payload[offset..offset + size]));
                    offset += size;
                }

                if nals.is_empty() {
                    anyhow::bail!("H.265 AP contains no NAL units");
                }
                Ok(nals)
            }
            // FU (Fragmentation Unit, type 49)
            H265_FU_TYPE => {
                if payload.len() < 3 {
                    anyhow::bail!("H.265 FU packet too short");
                }
                let fu_header = payload[2];
                let start = (fu_header >> 7) & 0x01 != 0;
                let end = (fu_header >> 6) & 0x01 != 0;
                let fu_type = fu_header & H265_NAL_TYPE_MASK;

                if start {
                    self.fu_buffer.clear();
                    // Reconstruct 2-byte NAL header:
                    // byte 0: F bit from PayloadHdr[0] | Type from FU header | LayerId high bits
                    // byte 1: LayerId low bits | TID from PayloadHdr[1]
                    self.fu_nal_header[0] = (payload[0] & 0x81) | (fu_type << 1);
                    self.fu_nal_header[1] = payload[1];
                    self.fu_buffer.extend_from_slice(&self.fu_nal_header);
                    self.fu_buffer.extend_from_slice(&payload[3..]);
                    self.fu_in_progress = true;
                    Ok(vec![])
                } else if self.fu_in_progress {
                    self.fu_buffer.extend_from_slice(&payload[3..]);
                    if end {
                        self.fu_in_progress = false;
                        let nal = self.fu_buffer.split().freeze();
                        Ok(vec![nal])
                    } else {
                        Ok(vec![])
                    }
                } else {
                    tracing::warn!("H.265 FU continuation without start, dropping");
                    Ok(vec![])
                }
            }
            _ => {
                tracing::debug!(nal_type, "unsupported H.265 NAL unit type, passing through");
                Ok(vec![Bytes::copy_from_slice(payload)])
            }
        }
    }

    fn reset_fu(&mut self) {
        if self.fu_in_progress {
            tracing::warn!("incomplete H.265 FU discarded");
            self.fu_buffer.clear();
            self.fu_in_progress = false;
        }
    }
}

/// H.265 RTP packetizer
///
/// Fragments H.265 NAL units into RTP packets.
pub struct H265Packetizer {
    ssrc: u32,
    sequence_number: u16,
    payload_type: u8,
}

impl H265Packetizer {
    /// Create a new H.265 packetizer
    pub fn new(ssrc: u32, payload_type: u8) -> Self {
        Self {
            ssrc,
            sequence_number: 0,
            payload_type,
        }
    }

    /// Packetize a MediaUnit into RTP packets
    pub fn packetize(&mut self, unit: &MediaUnit) -> Vec<RtpPacket> {
        let nal_data = &unit.payload;
        let timestamp = unit.pts as u32;

        if nal_data.len() <= MAX_RTP_PAYLOAD {
            let packet = self.make_packet(nal_data.clone(), timestamp, true);
            vec![packet]
        } else {
            self.fragment_fu(nal_data, timestamp)
        }
    }

    fn fragment_fu(&mut self, nal_data: &Bytes, timestamp: u32) -> Vec<RtpPacket> {
        if nal_data.len() < 2 {
            return vec![];
        }

        let mut packets = Vec::new();
        let nal_header = [nal_data[0], nal_data[1]];
        let nal_type = (nal_header[0] >> 1) & H265_NAL_TYPE_MASK;

        // FU header: 3 bytes (2-byte PayloadHdr + 1-byte FU header)
        let max_fragment = MAX_RTP_PAYLOAD - 3;
        let nal_body = &nal_data[2..]; // skip 2-byte NAL header
        let total_fragments = nal_body.len().div_ceil(max_fragment);

        for (i, chunk) in nal_body.chunks(max_fragment).enumerate() {
            let start = i == 0;
            let end = i == total_fragments - 1;

            let mut payload = BytesMut::with_capacity(3 + chunk.len());
            // PayloadHdr: F=0, Type=FU(49), LayerId and TID from original
            payload.put_u8((nal_header[0] & 0x81) | (H265_FU_TYPE << 1));
            payload.put_u8(nal_header[1]);
            // FU header: S | E | FuType
            payload.put_u8(((start as u8) << 7) | ((end as u8) << 6) | nal_type);
            payload.extend_from_slice(chunk);

            let packet = self.make_packet(payload.freeze(), timestamp, end);
            packets.push(packet);
        }

        packets
    }

    fn make_packet(&mut self, payload: Bytes, timestamp: u32, marker: bool) -> RtpPacket {
        let seq = self.sequence_number;
        self.sequence_number = self.sequence_number.wrapping_add(1);

        RtpPacket {
            header: RtpHeader {
                version: 2,
                padding: false,
                extension: false,
                csrc_count: 0,
                marker,
                payload_type: self.payload_type,
                sequence_number: seq,
                timestamp,
                ssrc: self.ssrc,
            },
            payload,
        }
    }
}

/// NAL unit keyframe detection (H.264)
pub fn is_h264_keyframe(nal_data: &[u8]) -> bool {
    if nal_data.is_empty() {
        return false;
    }
    let nal_type = nal_data[0] & NAL_TYPE_MASK;
    nal_type == 5 // IDR slice
}

/// NAL unit keyframe detection (H.265)
///
/// IRAP types: BLA_W_LP(16), BLA_W_RADL(17), BLA_N_LP(18),
/// IDR_W_RADL(19), IDR_N_LP(20), CRA_NUT(21)
pub fn is_h265_keyframe(nal_data: &[u8]) -> bool {
    if nal_data.len() < 2 {
        return false;
    }
    let nal_type = (nal_data[0] >> 1) & H265_NAL_TYPE_MASK;
    (16..=21).contains(&nal_type)
}

/// Codec-aware keyframe detection
pub fn is_keyframe(nal_data: &[u8], codec: &CodecType) -> bool {
    match codec {
        CodecType::H264 => is_h264_keyframe(nal_data),
        CodecType::H265 => is_h265_keyframe(nal_data),
        _ => false,
    }
}

/// RTP 페이로드와 코덱 정보로 MediaUnit 생성
pub fn rtp_to_media_unit(
    payload: Bytes,
    pts: u64,
    track_id: u8,
    codec: CodecType,
    keyframe: bool,
) -> MediaUnit {
    MediaUnit {
        pts,
        dts: None,
        track_id,
        codec,
        keyframe,
        payload,
    }
}

/// RTCP Sender Report (RFC 3550 Section 6.4.1)
///
/// 28 bytes: version/padding/RC(1) + PT(1) + length(2) + SSRC(4) +
/// NTP timestamp(8) + RTP timestamp(4) + sender packet count(4) + sender octet count(4)
pub struct RtcpSenderReport {
    pub ssrc: u32,
    pub ntp_timestamp: u64,
    pub rtp_timestamp: u32,
    pub sender_packet_count: u32,
    pub sender_octet_count: u32,
}

impl RtcpSenderReport {
    /// Build a Sender Report packet
    pub fn serialize(&self) -> Bytes {
        let mut buf = BytesMut::with_capacity(28);
        // V=2, P=0, RC=0
        buf.put_u8(0x80);
        // PT = 200 (SR)
        buf.put_u8(200);
        // Length in 32-bit words minus one: (28/4) - 1 = 6
        buf.put_u16(6);
        buf.put_u32(self.ssrc);
        buf.put_u64(self.ntp_timestamp);
        buf.put_u32(self.rtp_timestamp);
        buf.put_u32(self.sender_packet_count);
        buf.put_u32(self.sender_octet_count);
        buf.freeze()
    }

    /// Convert a Unix timestamp (seconds + fraction) to NTP timestamp
    ///
    /// NTP epoch is 1900-01-01, Unix epoch is 1970-01-01.
    /// Offset = 70 years = 2208988800 seconds.
    pub fn unix_to_ntp(unix_secs: u64, unix_frac: u32) -> u64 {
        const NTP_EPOCH_OFFSET: u64 = 2_208_988_800;
        let ntp_secs = unix_secs + NTP_EPOCH_OFFSET;
        // Convert fractional nanoseconds to NTP fraction (2^32 / 10^9)
        let ntp_frac = ((unix_frac as u64) << 32) / 1_000_000_000;
        (ntp_secs << 32) | ntp_frac
    }
}

/// Sender statistics tracker for generating RTCP SRs
pub struct SenderStats {
    pub ssrc: u32,
    pub packet_count: u32,
    pub octet_count: u32,
    pub last_rtp_timestamp: u32,
}

impl SenderStats {
    pub fn new(ssrc: u32) -> Self {
        Self {
            ssrc,
            packet_count: 0,
            octet_count: 0,
            last_rtp_timestamp: 0,
        }
    }

    /// Record a sent packet
    pub fn record_packet(&mut self, payload_size: usize, rtp_timestamp: u32) {
        self.packet_count = self.packet_count.wrapping_add(1);
        self.octet_count = self.octet_count.wrapping_add(payload_size as u32);
        self.last_rtp_timestamp = rtp_timestamp;
    }

    /// Build a Sender Report from current stats
    pub fn build_sr(&self) -> RtcpSenderReport {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default();

        RtcpSenderReport {
            ssrc: self.ssrc,
            ntp_timestamp: RtcpSenderReport::unix_to_ntp(now.as_secs(), now.subsec_nanos()),
            rtp_timestamp: self.last_rtp_timestamp,
            sender_packet_count: self.packet_count,
            sender_octet_count: self.octet_count,
        }
    }
}

/// RTCP 패킷 타입
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RtcpType {
    /// Sender Report
    SenderReport,
    /// Receiver Report
    ReceiverReport,
    /// 기타
    Other(u8),
}

/// RTCP 패킷 기본 파싱
#[derive(Clone, Debug)]
pub struct RtcpPacket {
    pub packet_type: RtcpType,
    pub ssrc: u32,
    pub raw: Bytes,
}

impl RtcpPacket {
    /// RTCP 패킷 파싱 (최소한의 헤더만)
    pub fn parse(data: &[u8]) -> anyhow::Result<Self> {
        if data.len() < 8 {
            anyhow::bail!("RTCP packet too short: {} bytes", data.len());
        }

        let version = (data[0] >> 6) & 0x03;
        if version != 2 {
            anyhow::bail!("unsupported RTCP version: {}", version);
        }

        let pt = data[1];
        let packet_type = match pt {
            200 => RtcpType::SenderReport,
            201 => RtcpType::ReceiverReport,
            other => RtcpType::Other(other),
        };

        let ssrc = u32::from_be_bytes([data[4], data[5], data[6], data[7]]);

        Ok(Self {
            packet_type,
            ssrc,
            raw: Bytes::copy_from_slice(data),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rtp_header_serialize_parse_roundtrip() {
        let header = RtpHeader {
            version: 2,
            padding: false,
            extension: false,
            csrc_count: 0,
            marker: true,
            payload_type: 96,
            sequence_number: 1234,
            timestamp: 90000,
            ssrc: 0xDEADBEEF,
        };

        let bytes = header.serialize();
        let parsed = RtpHeader::parse(&bytes).expect("parse should succeed");

        assert_eq!(parsed.version, 2);
        assert!(parsed.marker);
        assert_eq!(parsed.payload_type, 96);
        assert_eq!(parsed.sequence_number, 1234);
        assert_eq!(parsed.timestamp, 90000);
        assert_eq!(parsed.ssrc, 0xDEADBEEF);
    }

    #[test]
    fn test_rtp_header_parse_too_short() {
        let data = [0u8; 4];
        assert!(RtpHeader::parse(&data).is_err());
    }

    #[test]
    fn test_rtp_header_parse_wrong_version() {
        let mut data = [0u8; 12];
        data[0] = 0x00; // version 0
        assert!(RtpHeader::parse(&data).is_err());
    }

    #[test]
    fn test_rtp_packet_serialize_parse_roundtrip() {
        let packet = RtpPacket {
            header: RtpHeader {
                version: 2,
                padding: false,
                extension: false,
                csrc_count: 0,
                marker: false,
                payload_type: 96,
                sequence_number: 42,
                timestamp: 3000,
                ssrc: 1,
            },
            payload: Bytes::from_static(&[0x65, 0x88, 0x84, 0x00]),
        };

        let serialized = packet.serialize();
        let parsed = RtpPacket::parse(&serialized).expect("parse should succeed");

        assert_eq!(parsed.header.sequence_number, 42);
        assert_eq!(parsed.header.timestamp, 3000);
        assert_eq!(parsed.payload, packet.payload);
    }

    #[test]
    fn test_h264_single_nal_depacketize() {
        let mut depkt = H264Depacketizer::new();
        // IDR slice (type 5)
        let nal = vec![0x65, 0x88, 0x84, 0x00, 0x01];
        let result = depkt.depacketize(&nal).expect("ok");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].as_ref(), nal.as_slice());
    }

    #[test]
    fn test_h264_stap_a_multiple_nals() {
        let mut depkt = H264Depacketizer::new();
        // STAP-A: header(1) + [size(2) + nal]...
        // NAL1: SPS (type 7), 3 bytes: [0x67, 0x42, 0xC0]
        // NAL2: PPS (type 8), 2 bytes: [0x68, 0xCE]
        let stap_a = vec![
            24,       // STAP-A NAL type
            0x00, 3,  // size = 3
            0x67, 0x42, 0xC0,
            0x00, 2,  // size = 2
            0x68, 0xCE,
        ];
        let result = depkt.depacketize(&stap_a).expect("ok");
        assert_eq!(result.len(), 2, "STAP-A should return all NAL units");
        assert_eq!(result[0].as_ref(), &[0x67, 0x42, 0xC0]);
        assert_eq!(result[1].as_ref(), &[0x68, 0xCE]);
    }

    #[test]
    fn test_h264_fu_a_depacketize() {
        let mut depkt = H264Depacketizer::new();

        // Original NAL: type=5 (IDR), NRI=0x60
        // FU indicator: NRI(0x60) | FU_A(28) = 0x7C
        // Start fragment: FU header = 0x85 (S=1, E=0, type=5)
        let start = vec![0x7C, 0x85, 0xAA, 0xBB];
        let result = depkt.depacketize(&start).expect("ok");
        assert!(result.is_empty()); // not complete yet

        // Middle fragment: FU header = 0x05 (S=0, E=0, type=5)
        let middle = vec![0x7C, 0x05, 0xCC, 0xDD];
        let result = depkt.depacketize(&middle).expect("ok");
        assert!(result.is_empty());

        // End fragment: FU header = 0x45 (S=0, E=1, type=5)
        let end = vec![0x7C, 0x45, 0xEE, 0xFF];
        let result = depkt.depacketize(&end).expect("ok");
        assert_eq!(result.len(), 1);

        let nal = &result[0];
        // Reconstructed: NAL header (0x65) + bodies
        assert_eq!(nal[0], 0x65); // NRI(0x60) | type(5)
        assert_eq!(&nal[1..3], &[0xAA, 0xBB]);
        assert_eq!(&nal[3..5], &[0xCC, 0xDD]);
        assert_eq!(&nal[5..7], &[0xEE, 0xFF]);
    }

    #[test]
    fn test_h264_packetizer_small_nal() {
        let mut pkt = H264Packetizer::new(1, 96);
        let unit = MediaUnit {
            pts: 90000,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(vec![0x65; 100]),
        };
        let packets = pkt.packetize(&unit);
        assert_eq!(packets.len(), 1);
        assert!(packets[0].header.marker);
        assert_eq!(packets[0].header.timestamp, 90000);
    }

    #[test]
    fn test_h264_packetizer_large_nal_fragmentation() {
        let mut pkt = H264Packetizer::new(1, 96);
        // NAL larger than MAX_RTP_PAYLOAD → FU-A
        let large_payload = vec![0x65; MAX_RTP_PAYLOAD + 500];
        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(large_payload),
        };
        let packets = pkt.packetize(&unit);
        assert!(packets.len() >= 2, "should fragment into multiple packets");

        // 마지막 패킷만 marker bit 설정
        for (i, p) in packets.iter().enumerate() {
            if i == packets.len() - 1 {
                assert!(p.header.marker, "last packet should have marker");
            } else {
                assert!(!p.header.marker, "non-last packet should not have marker");
            }
        }
    }

    #[test]
    fn test_h264_packetize_depacketize_roundtrip() {
        let mut pkt = H264Packetizer::new(1, 96);
        let original_nal = vec![0x65; 3000]; // large enough for FU-A
        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(original_nal.clone()),
        };

        let packets = pkt.packetize(&unit);
        assert!(packets.len() > 1);

        let mut depkt = H264Depacketizer::new();
        let mut last_result = vec![];
        for p in &packets {
            let nals = depkt.depacketize(&p.payload).expect("ok");
            if !nals.is_empty() {
                last_result = nals;
            }
        }

        assert_eq!(last_result.len(), 1, "should reassemble to one NAL");
        assert_eq!(last_result[0].as_ref(), original_nal.as_slice());
    }

    #[test]
    fn test_is_h264_keyframe() {
        assert!(is_h264_keyframe(&[0x65])); // IDR
        assert!(!is_h264_keyframe(&[0x61])); // non-IDR (type 1)
        assert!(!is_h264_keyframe(&[0x67])); // SPS (type 7)
        assert!(!is_h264_keyframe(&[]));
    }

    // ---- H.265 tests ----

    #[test]
    fn test_h265_single_nal_depacketize() {
        let mut depkt = H265Depacketizer::new();
        // IDR_W_RADL (type 19): byte0 = type<<1 = 38 = 0x26, byte1 = TID=1
        let nal = vec![0x26, 0x01, 0x88, 0x84];
        let result = depkt.depacketize(&nal).expect("ok");
        assert_eq!(result.len(), 1);
        assert_eq!(result[0].as_ref(), nal.as_slice());
    }

    #[test]
    fn test_h265_ap_depacketize() {
        let mut depkt = H265Depacketizer::new();
        // AP type = 48, byte0 = 48<<1 = 0x60, byte1 = TID=1
        let ap = vec![
            0x60, 0x01,       // PayloadHdr (AP)
            0x00, 0x03,       // size = 3
            0x26, 0x01, 0xAA, // NAL1 (IDR)
            0x00, 0x02,       // size = 2
            0x40, 0x01,       // NAL2 (VPS, type 32)
        ];
        let result = depkt.depacketize(&ap).expect("ok");
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].as_ref(), &[0x26, 0x01, 0xAA]);
        assert_eq!(result[1].as_ref(), &[0x40, 0x01]);
    }

    #[test]
    fn test_h265_fu_depacketize() {
        let mut depkt = H265Depacketizer::new();

        // FU type = 49, PayloadHdr byte0 = 49<<1 = 0x62, byte1 = TID=1
        // Original NAL type = 19 (IDR_W_RADL)
        // Start: FU header = 0x93 (S=1, E=0, type=19)
        let start = vec![0x62, 0x01, 0x93, 0xAA, 0xBB];
        let result = depkt.depacketize(&start).expect("ok");
        assert!(result.is_empty());

        // End: FU header = 0x53 (S=0, E=1, type=19)
        let end = vec![0x62, 0x01, 0x53, 0xCC, 0xDD];
        let result = depkt.depacketize(&end).expect("ok");
        assert_eq!(result.len(), 1);

        let nal = &result[0];
        // Reconstructed: 2-byte NAL header + body
        assert_eq!((nal[0] >> 1) & 0x3F, 19); // IDR_W_RADL
        assert_eq!(nal[1], 0x01); // TID
        assert_eq!(&nal[2..4], &[0xAA, 0xBB]);
        assert_eq!(&nal[4..6], &[0xCC, 0xDD]);
    }

    #[test]
    fn test_h265_packetize_depacketize_roundtrip() {
        let mut pkt = H265Packetizer::new(1, 97);
        // IDR NAL (type 19): byte0 = 0x26, byte1 = 0x01
        let mut original_nal = vec![0x26, 0x01];
        original_nal.extend(vec![0xAA; 3000]); // large enough for FU

        let unit = MediaUnit {
            pts: 90000,
            dts: None,
            track_id: 0,
            codec: CodecType::H265,
            keyframe: true,
            payload: Bytes::from(original_nal.clone()),
        };

        let packets = pkt.packetize(&unit);
        assert!(packets.len() > 1, "should fragment into FU packets");

        let mut depkt = H265Depacketizer::new();
        let mut last_result = vec![];
        for p in &packets {
            let nals = depkt.depacketize(&p.payload).expect("ok");
            if !nals.is_empty() {
                last_result = nals;
            }
        }

        assert_eq!(last_result.len(), 1);
        assert_eq!(last_result[0].as_ref(), original_nal.as_slice());
    }

    #[test]
    fn test_is_h265_keyframe() {
        // IDR_W_RADL (type 19): byte0 = 0x26
        assert!(is_h265_keyframe(&[0x26, 0x01]));
        // IDR_N_LP (type 20): byte0 = 0x28
        assert!(is_h265_keyframe(&[0x28, 0x01]));
        // CRA_NUT (type 21): byte0 = 0x2A
        assert!(is_h265_keyframe(&[0x2A, 0x01]));
        // TRAIL_R (type 1): byte0 = 0x02 — not keyframe
        assert!(!is_h265_keyframe(&[0x02, 0x01]));
        assert!(!is_h265_keyframe(&[]));
    }

    #[test]
    fn test_is_keyframe_codec_dispatch() {
        assert!(is_keyframe(&[0x65], &CodecType::H264));
        assert!(!is_keyframe(&[0x61], &CodecType::H264));
        assert!(is_keyframe(&[0x26, 0x01], &CodecType::H265));
        assert!(!is_keyframe(&[0x02, 0x01], &CodecType::H265));
    }

    // ---- RTCP Sender Report tests ----

    #[test]
    fn test_rtcp_sender_report_serialize() {
        let sr = RtcpSenderReport {
            ssrc: 0x12345678,
            ntp_timestamp: 0xAABBCCDD_11223344,
            rtp_timestamp: 90000,
            sender_packet_count: 100,
            sender_octet_count: 150000,
        };
        let data = sr.serialize();
        assert_eq!(data.len(), 28);
        assert_eq!(data[0], 0x80); // V=2, P=0, RC=0
        assert_eq!(data[1], 200);  // PT=SR
        assert_eq!(u16::from_be_bytes([data[2], data[3]]), 6); // length
        assert_eq!(u32::from_be_bytes([data[4], data[5], data[6], data[7]]), 0x12345678);
    }

    #[test]
    fn test_rtcp_sr_ntp_conversion() {
        let ntp = RtcpSenderReport::unix_to_ntp(0, 0);
        // At Unix epoch 0, NTP should be 2208988800 seconds
        let ntp_secs = ntp >> 32;
        assert_eq!(ntp_secs, 2_208_988_800);
    }

    #[test]
    fn test_sender_stats_tracking() {
        let mut stats = SenderStats::new(1);
        stats.record_packet(1000, 90000);
        stats.record_packet(500, 93000);
        assert_eq!(stats.packet_count, 2);
        assert_eq!(stats.octet_count, 1500);
        assert_eq!(stats.last_rtp_timestamp, 93000);

        let sr = stats.build_sr();
        assert_eq!(sr.ssrc, 1);
        assert_eq!(sr.sender_packet_count, 2);
        assert_eq!(sr.sender_octet_count, 1500);
        assert_eq!(sr.rtp_timestamp, 93000);
    }

    #[test]
    fn test_rtcp_sender_report_parse() {
        let mut data = vec![0u8; 28];
        data[0] = 0x80; // V=2, RC=0
        data[1] = 200;  // SR
        data[2] = 0x00; data[3] = 0x06; // length
        data[4] = 0x00; data[5] = 0x00; data[6] = 0x00; data[7] = 0x01; // SSRC=1

        let pkt = RtcpPacket::parse(&data).expect("parse ok");
        assert_eq!(pkt.packet_type, RtcpType::SenderReport);
        assert_eq!(pkt.ssrc, 1);
    }

    #[test]
    fn test_rtcp_receiver_report_parse() {
        let mut data = vec![0u8; 8];
        data[0] = 0x80; // V=2
        data[1] = 201;  // RR
        data[4..8].copy_from_slice(&42u32.to_be_bytes());

        let pkt = RtcpPacket::parse(&data).expect("parse ok");
        assert_eq!(pkt.packet_type, RtcpType::ReceiverReport);
        assert_eq!(pkt.ssrc, 42);
    }

    #[test]
    fn test_rtcp_parse_too_short() {
        assert!(RtcpPacket::parse(&[0u8; 4]).is_err());
    }

    #[test]
    fn test_h264_depacketize_empty_payload() {
        let mut depkt = H264Depacketizer::new();
        assert!(depkt.depacketize(&[]).is_err());
    }

    #[test]
    fn test_sequence_number_wrapping() {
        let mut pkt = H264Packetizer::new(1, 96);
        pkt.sequence_number = u16::MAX;
        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: false,
            payload: Bytes::from(vec![0x41; 10]),
        };
        let packets = pkt.packetize(&unit);
        assert_eq!(packets[0].header.sequence_number, u16::MAX);
        assert_eq!(pkt.sequence_number, 0); // wrapped
    }
}

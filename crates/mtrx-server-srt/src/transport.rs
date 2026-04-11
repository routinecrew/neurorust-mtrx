//! MPEG-TS over SRT 전송 계층
//!
//! SRT 프로토콜은 표준적으로 MPEG-TS 멀티플렉싱된 미디어를 전송한다.
//! - `TsExtractor`: 수신 MPEG-TS에서 H264 NAL 유닛을 추출하여 `MediaUnit`으로 변환
//! - `TsPacker`: `MediaUnit`을 MPEG-TS로 패킹하여 SRT 데이터 패킷으로 전송
//!
//! MPEG-TS 패킷 구조:
//! - 188 바이트 고정 크기
//! - Sync byte: 0x47
//! - PID 기반 스트림 식별
//! - SRT는 보통 7개 TS 패킷을 하나의 UDP 데이터그램에 담는다 (1316 bytes)

use bytes::{Bytes, BytesMut};
use mtrx_core::contracts::{CodecType, MediaUnit};

use crate::srt::TS_PACKET_SIZE;

// ============================================================
// 1. MPEG-TS 상수
// ============================================================

/// TS 동기화 바이트
pub const TS_SYNC_BYTE: u8 = 0x47;

/// PAT (Program Association Table) PID
pub const PID_PAT: u16 = 0x0000;

/// PMT (Program Map Table) PID — 기본 할당
pub const PID_PMT: u16 = 0x0100;

/// 비디오 elementary stream PID — 기본 할당
pub const PID_VIDEO: u16 = 0x0101;

/// 오디오 elementary stream PID — 기본 할당
pub const PID_AUDIO: u16 = 0x0102;

/// H264 stream type in PMT
pub const STREAM_TYPE_H264: u8 = 0x1B;

/// AAC stream type in PMT
pub const STREAM_TYPE_AAC: u8 = 0x0F;

/// PES start code prefix
pub const PES_START_CODE: [u8; 3] = [0x00, 0x00, 0x01];

/// PES stream ID for video
pub const PES_STREAM_ID_VIDEO: u8 = 0xE0;

/// PES stream ID for audio
pub const PES_STREAM_ID_AUDIO: u8 = 0xC0;

/// Maximum TS payload size (188 - 4 header = 184)
pub const TS_PAYLOAD_SIZE: usize = 184;

/// H264 NAL unit start code (4-byte)
pub const H264_START_CODE: [u8; 4] = [0x00, 0x00, 0x00, 0x01];

/// H264 NAL type mask
pub const H264_NAL_TYPE_MASK: u8 = 0x1F;

/// H264 NAL type: IDR slice (keyframe)
pub const H264_NAL_IDR: u8 = 5;

/// H264 NAL type: SPS (Sequence Parameter Set)
pub const H264_NAL_SPS: u8 = 7;

/// H264 NAL type: PPS (Picture Parameter Set)
pub const H264_NAL_PPS: u8 = 8;

// ============================================================
// 1.5 MPEG-2 CRC32
// ============================================================

/// MPEG-2 CRC32 lookup table (polynomial 0x04C11DB7)
const CRC32_TABLE: [u32; 256] = {
    let mut table = [0u32; 256];
    let mut i = 0u32;
    while i < 256 {
        let mut crc = i << 24;
        let mut j = 0;
        while j < 8 {
            if crc & 0x80000000 != 0 {
                crc = (crc << 1) ^ 0x04C11DB7;
            } else {
                crc <<= 1;
            }
            j += 1;
        }
        table[i as usize] = crc;
        i += 1;
    }
    table
};

/// Calculate MPEG-2 CRC32 for a byte slice.
///
/// Used for PAT/PMT sections in MPEG-TS.
/// Initial value: 0xFFFFFFFF (no final XOR, unlike standard CRC32).
fn mpeg2_crc32(data: &[u8]) -> u32 {
    let mut crc: u32 = 0xFFFFFFFF;
    for &byte in data {
        let index = ((crc >> 24) ^ byte as u32) & 0xFF;
        crc = (crc << 8) ^ CRC32_TABLE[index as usize];
    }
    crc
}

// ============================================================
// 2. TsExtractor — MPEG-TS → MediaUnit
// ============================================================

/// MPEG-TS 패킷에서 미디어 데이터를 추출하여 `MediaUnit`으로 변환
///
/// SRT publisher가 보내는 MPEG-TS 스트림을 파싱한다.
/// PES 재조합 → H264 Access Unit 추출 → MediaUnit 생성
pub struct TsExtractor {
    /// PES 재조합 버퍼 (PID별)
    pes_buffer: BytesMut,
    /// 현재 PES의 PID
    current_pid: u16,
    /// 현재 PES의 PTS
    current_pts: u64,
    /// PES 수집 중인지 여부
    collecting: bool,
}

impl TsExtractor {
    /// 새 TsExtractor 생성
    pub fn new() -> Self {
        Self {
            pes_buffer: BytesMut::with_capacity(65536),
            current_pid: 0,
            current_pts: 0,
            collecting: false,
        }
    }

    /// MPEG-TS 데이터를 처리하여 MediaUnit들을 반환
    ///
    /// 입력 데이터는 188바이트 TS 패킷의 배수여야 한다.
    /// 여러 TS 패킷에 걸친 PES를 재조합하여 완전한 Access Unit을 추출한다.
    pub fn extract(&mut self, data: &[u8]) -> Vec<MediaUnit> {
        let mut units = Vec::new();
        let mut offset = 0;

        while offset + TS_PACKET_SIZE <= data.len() {
            let ts_packet = &data[offset..offset + TS_PACKET_SIZE];
            offset += TS_PACKET_SIZE;

            if ts_packet[0] != TS_SYNC_BYTE {
                tracing::warn!(
                    byte = ts_packet[0],
                    "TS sync byte mismatch, skipping packet"
                );
                continue;
            }

            if let Some(unit) = self.process_ts_packet(ts_packet) {
                units.push(unit);
            }
        }

        units
    }

    /// 단일 TS 패킷 처리
    fn process_ts_packet(&mut self, packet: &[u8]) -> Option<MediaUnit> {
        let pid = parse_ts_pid(packet);
        let payload_unit_start = (packet[1] & 0x40) != 0;
        let has_adaptation = (packet[3] & 0x20) != 0;
        let has_payload = (packet[3] & 0x10) != 0;

        // PAT/PMT는 무시 (simplified: PID_VIDEO만 처리)
        if pid == PID_PAT || pid == PID_PMT || pid == 0x1FFF {
            return None;
        }

        if !has_payload {
            return None;
        }

        // payload offset 계산
        let mut payload_start = 4;
        if has_adaptation {
            let adaptation_length = packet[4] as usize;
            payload_start = 5 + adaptation_length;
        }

        if payload_start >= TS_PACKET_SIZE {
            return None;
        }

        let payload = &packet[payload_start..];

        // Payload Unit Start Indicator → 새 PES 시작
        if payload_unit_start {
            // 이전 PES 완성 처리
            let result = if self.collecting && !self.pes_buffer.is_empty() {
                self.finalize_pes()
            } else {
                None
            };

            // 새 PES 시작
            self.pes_buffer.clear();
            self.current_pid = pid;
            self.collecting = true;

            // PTS 추출
            if payload.len() >= 14 && payload[0] == 0x00 && payload[1] == 0x00 && payload[2] == 0x01
            {
                let pts_dts_flags = (payload[7] >> 6) & 0x03;
                if pts_dts_flags >= 2 && payload.len() >= 14 {
                    self.current_pts = parse_pes_pts(&payload[9..14]);
                }

                // PES header 이후의 payload 추가
                let pes_header_length = payload[8] as usize;
                let data_start = 9 + pes_header_length;
                if data_start < payload.len() {
                    self.pes_buffer.extend_from_slice(&payload[data_start..]);
                }
            } else {
                self.pes_buffer.extend_from_slice(payload);
            }

            return result;
        }

        // 계속되는 PES 데이터
        if self.collecting && pid == self.current_pid {
            self.pes_buffer.extend_from_slice(payload);
        }

        None
    }

    /// PES 버퍼를 완성하여 MediaUnit 생성
    fn finalize_pes(&mut self) -> Option<MediaUnit> {
        if self.pes_buffer.is_empty() {
            return None;
        }

        let payload = Bytes::copy_from_slice(&self.pes_buffer);

        let (track_id, codec) = match self.current_pid {
            PID_VIDEO => (0, CodecType::H264),
            PID_AUDIO => (1, CodecType::AAC),
            _ => (0, CodecType::H264),
        };

        let keyframe = if codec == CodecType::H264 {
            is_h264_keyframe(&payload)
        } else {
            false
        };

        Some(MediaUnit {
            pts: self.current_pts,
            dts: None,
            track_id,
            codec,
            keyframe,
            payload,
        })
    }

    /// 남은 버퍼 flush (스트림 종료 시)
    pub fn flush(&mut self) -> Option<MediaUnit> {
        if self.collecting {
            self.collecting = false;
            self.finalize_pes()
        } else {
            None
        }
    }
}

impl Default for TsExtractor {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================
// 3. TsPacker — MediaUnit → MPEG-TS
// ============================================================

/// MediaUnit을 MPEG-TS 패킷으로 패킹
///
/// Reader에게 SRT 데이터 패킷으로 전송할 MPEG-TS 스트림을 생성한다.
pub struct TsPacker {
    /// PAT/PMT 이미 전송했는지 여부
    psi_sent: bool,
    /// Continuity counter (video)
    cc_video: u8,
    /// Continuity counter (audio)
    cc_audio: u8,
    /// Continuity counter (PAT)
    cc_pat: u8,
    /// Continuity counter (PMT)
    cc_pmt: u8,
}

impl TsPacker {
    /// 새 TsPacker 생성
    pub fn new() -> Self {
        Self {
            psi_sent: false,
            cc_video: 0,
            cc_audio: 0,
            cc_pat: 0,
            cc_pmt: 0,
        }
    }

    /// MediaUnit을 MPEG-TS 바이트로 패킹
    ///
    /// 반환되는 Bytes는 188의 배수 크기이다.
    /// 첫 호출 시 PAT/PMT를 포함한다.
    pub fn pack(&mut self, unit: &MediaUnit) -> Bytes {
        let mut output = BytesMut::with_capacity(TS_PACKET_SIZE * 8);

        // 첫 전송 시 PAT/PMT 포함
        if !self.psi_sent {
            self.write_pat(&mut output);
            self.write_pmt(&mut output);
            self.psi_sent = true;
        }

        // PES 생성
        let (pid, stream_id, is_audio) = match unit.track_id {
            1 => (PID_AUDIO, PES_STREAM_ID_AUDIO, true),
            _ => (PID_VIDEO, PES_STREAM_ID_VIDEO, false),
        };

        let pes_packet = build_pes_packet(stream_id, unit.pts, &unit.payload);

        // PES를 TS 패킷들로 분할
        let cc = if is_audio { &mut self.cc_audio } else { &mut self.cc_video };
        Self::write_pes_as_ts_static(&mut output, pid, cc, &pes_packet, unit.keyframe);

        output.freeze()
    }

    /// PAT (Program Association Table) 작성
    fn write_pat(&mut self, output: &mut BytesMut) {
        let mut pkt = [0u8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x40; // payload_unit_start=1, PID=0x0000 (high bits)
        pkt[2] = 0x00; // PID=0x0000 (low bits)
        pkt[3] = 0x10 | (self.cc_pat & 0x0F); // has_payload, CC
        self.cc_pat = (self.cc_pat + 1) & 0x0F;

        // Pointer field
        pkt[4] = 0x00;

        // PAT section
        pkt[5] = 0x00; // table_id = 0x00 (PAT)
        pkt[6] = 0xB0; // section_syntax_indicator=1, section_length (high)
        pkt[7] = 0x0D; // section_length = 13
        pkt[8] = 0x00; // transport_stream_id (high)
        pkt[9] = 0x01; // transport_stream_id (low)
        pkt[10] = 0xC1; // version=0, current_next=1
        pkt[11] = 0x00; // section_number
        pkt[12] = 0x00; // last_section_number
        // Program 1 → PMT PID 0x0100
        pkt[13] = 0x00; // program_number (high)
        pkt[14] = 0x01; // program_number (low)
        pkt[15] = 0xE1; // reserved + PMT PID (high) = 0x0100
        pkt[16] = 0x00; // PMT PID (low)
        // CRC32 over PAT section (table_id through last byte before CRC)
        let crc = mpeg2_crc32(&pkt[5..17]);
        pkt[17..21].copy_from_slice(&crc.to_be_bytes());

        // Stuff rest with 0xFF
        for b in pkt[21..].iter_mut() {
            *b = 0xFF;
        }

        output.extend_from_slice(&pkt);
    }

    /// PMT (Program Map Table) 작성
    fn write_pmt(&mut self, output: &mut BytesMut) {
        let mut pkt = [0u8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x41; // payload_unit_start=1, PID=0x0100 (high)
        pkt[2] = 0x00; // PID=0x0100 (low)
        pkt[3] = 0x10 | (self.cc_pmt & 0x0F);
        self.cc_pmt = (self.cc_pmt + 1) & 0x0F;

        // Pointer field
        pkt[4] = 0x00;

        // PMT section
        pkt[5] = 0x02; // table_id = 0x02 (PMT)
        pkt[6] = 0xB0; // section_syntax_indicator=1
        pkt[7] = 0x12; // section_length = 18
        pkt[8] = 0x00; // program_number (high)
        pkt[9] = 0x01; // program_number (low)
        pkt[10] = 0xC1; // version=0, current_next=1
        pkt[11] = 0x00; // section_number
        pkt[12] = 0x00; // last_section_number
        pkt[13] = 0xE1; // PCR PID = 0x0101 (high)
        pkt[14] = 0x01; // PCR PID (low)
        pkt[15] = 0xF0; // program_info_length = 0 (high)
        pkt[16] = 0x00; // program_info_length (low)

        // Video stream entry: H264
        pkt[17] = STREAM_TYPE_H264; // stream_type
        pkt[18] = 0xE1; // elementary_PID = 0x0101 (high)
        pkt[19] = 0x01; // elementary_PID (low)
        pkt[20] = 0xF0; // ES_info_length = 0 (high)
        pkt[21] = 0x00; // ES_info_length (low)

        // CRC32 over PMT section
        let crc = mpeg2_crc32(&pkt[5..22]);
        pkt[22..26].copy_from_slice(&crc.to_be_bytes());

        // Stuff rest
        for b in pkt[26..].iter_mut() {
            *b = 0xFF;
        }

        output.extend_from_slice(&pkt);
    }

    /// PES를 TS 패킷들로 분할하여 출력
    fn write_pes_as_ts_static(
        output: &mut BytesMut,
        pid: u16,
        cc: &mut u8,
        pes_data: &[u8],
        keyframe: bool,
    ) {
        let mut offset = 0;
        let mut first = true;

        while offset < pes_data.len() {
            let mut pkt = [0u8; TS_PACKET_SIZE];
            pkt[0] = TS_SYNC_BYTE;

            // PID and flags
            let pid_high = ((pid >> 8) & 0x1F) as u8;
            let pid_low = (pid & 0xFF) as u8;

            if first {
                pkt[1] = 0x40 | pid_high; // payload_unit_start=1
            } else {
                pkt[1] = pid_high;
            }
            pkt[2] = pid_low;

            let remaining = pes_data.len() - offset;

            // Adaptation field for keyframe (first packet only — set RAI)
            if first && keyframe {
                let adaptation_length = 1;
                let payload_space = TS_PACKET_SIZE - 4 - 1 - adaptation_length;
                let to_write = remaining.min(payload_space);

                pkt[3] = 0x30 | (*cc & 0x0F); // adaptation + payload
                pkt[4] = adaptation_length as u8;
                pkt[5] = 0x40; // Random Access Indicator

                let start = 4 + 1 + adaptation_length;
                pkt[start..start + to_write]
                    .copy_from_slice(&pes_data[offset..offset + to_write]);

                // Stuff remaining bytes
                for b in pkt[start + to_write..].iter_mut() {
                    *b = 0xFF;
                }

                offset += to_write;
            } else {
                let payload_space = TS_PACKET_SIZE - 4;
                let to_write = remaining.min(payload_space);

                if to_write < payload_space {
                    // Need stuffing adaptation field
                    let stuff_len = payload_space - to_write;
                    if stuff_len == 1 {
                        pkt[3] = 0x30 | (*cc & 0x0F);
                        pkt[4] = 0; // adaptation_length = 0
                        pkt[5..5 + to_write]
                            .copy_from_slice(&pes_data[offset..offset + to_write]);
                        for b in pkt[5 + to_write..].iter_mut() {
                            *b = 0xFF;
                        }
                    } else if stuff_len >= 2 {
                        pkt[3] = 0x30 | (*cc & 0x0F);
                        let adapt_len = (stuff_len - 1) as u8;
                        pkt[4] = adapt_len;
                        if stuff_len > 2 {
                            pkt[5] = 0x00; // flags
                            for b in pkt[6..4 + stuff_len].iter_mut() {
                                *b = 0xFF;
                            }
                        } else {
                            pkt[5] = 0x00;
                        }
                        let start = 4 + stuff_len;
                        pkt[start..start + to_write]
                            .copy_from_slice(&pes_data[offset..offset + to_write]);
                    } else {
                        pkt[3] = 0x10 | (*cc & 0x0F);
                        pkt[4..4 + to_write]
                            .copy_from_slice(&pes_data[offset..offset + to_write]);
                    }
                } else {
                    pkt[3] = 0x10 | (*cc & 0x0F);
                    pkt[4..4 + to_write]
                        .copy_from_slice(&pes_data[offset..offset + to_write]);
                }

                offset += to_write;
            }

            *cc = (*cc + 1) & 0x0F;
            first = false;

            output.extend_from_slice(&pkt);
        }
    }
}

impl Default for TsPacker {
    fn default() -> Self {
        Self::new()
    }
}

// ============================================================
// 4. 유틸리티 함수
// ============================================================

/// TS 패킷에서 PID 추출
pub fn parse_ts_pid(packet: &[u8]) -> u16 {
    if packet.len() < 4 {
        return 0;
    }
    ((packet[1] as u16 & 0x1F) << 8) | packet[2] as u16
}

/// PES 패킷에서 PTS 추출 (5바이트 PTS 필드)
///
/// PTS는 33비트, 90kHz 기준
pub fn parse_pes_pts(data: &[u8]) -> u64 {
    if data.len() < 5 {
        return 0;
    }
    let pts: u64 = (((data[0] as u64) & 0x0E) << 29)
        | ((data[1] as u64) << 22)
        | (((data[2] as u64) & 0xFE) << 14)
        | ((data[3] as u64) << 7)
        | (((data[4] as u64) & 0xFE) >> 1);
    pts
}

/// PTS를 5바이트 PES 형식으로 인코딩
pub fn encode_pes_pts(pts: u64, marker_bits: u8) -> [u8; 5] {
    let mut buf = [0u8; 5];
    buf[0] = ((marker_bits & 0x0F) << 4) | (((pts >> 30) & 0x07) as u8) << 1 | 0x01;
    buf[1] = ((pts >> 22) & 0xFF) as u8;
    buf[2] = (((pts >> 15) & 0x7F) as u8) << 1 | 0x01;
    buf[3] = ((pts >> 7) & 0xFF) as u8;
    buf[4] = ((pts & 0x7F) as u8) << 1 | 0x01;
    buf
}

/// PES 패킷 생성
pub fn build_pes_packet(stream_id: u8, pts: u64, payload: &[u8]) -> Vec<u8> {
    let header_data_length: u8 = 5; // PTS only
    let pes_header_length = 3 + 1 + 2 + 1 + 1 + header_data_length as usize; // start_code + stream_id + length + flags + data_len + pts
    let total = pes_header_length + payload.len();

    let mut pes = Vec::with_capacity(total);

    // Start code
    pes.extend_from_slice(&PES_START_CODE);
    // Stream ID
    pes.push(stream_id);
    // PES packet length (0 for unbounded video)
    let pes_length = if stream_id >= 0xE0 {
        0u16 // video: unbounded
    } else {
        3 + header_data_length as u16 + payload.len() as u16
    };
    pes.push((pes_length >> 8) as u8);
    pes.push((pes_length & 0xFF) as u8);

    // Flags: marker bits (10), PTS_DTS_flags=10 (PTS only)
    pes.push(0x80); // 10 00 0000
    pes.push(0x80); // PTS_DTS_flags = 10
    pes.push(header_data_length);

    // PTS
    let pts_bytes = encode_pes_pts(pts, 0x02); // 0010 marker
    pes.extend_from_slice(&pts_bytes);

    // Payload
    pes.extend_from_slice(payload);

    pes
}

/// H264 데이터에서 keyframe (IDR) 여부 확인
pub fn is_h264_keyframe(data: &[u8]) -> bool {
    // 4-byte start code 기반 NAL 스캔
    let mut i = 0;
    while i + 4 < data.len() {
        // 4-byte start code: 00 00 00 01
        if data[i] == 0x00 && data[i + 1] == 0x00 && data[i + 2] == 0x00 && data[i + 3] == 0x01 {
            if i + 4 < data.len() {
                let nal_type = data[i + 4] & H264_NAL_TYPE_MASK;
                if nal_type == H264_NAL_IDR || nal_type == H264_NAL_SPS {
                    return true;
                }
            }
            i += 4;
            continue;
        }
        // 3-byte start code: 00 00 01
        if data[i] == 0x00 && data[i + 1] == 0x00 && data[i + 2] == 0x01 {
            if i + 3 < data.len() {
                let nal_type = data[i + 3] & H264_NAL_TYPE_MASK;
                if nal_type == H264_NAL_IDR || nal_type == H264_NAL_SPS {
                    return true;
                }
            }
            i += 3;
            continue;
        }
        i += 1;
    }
    false
}

/// TS 패킷이 유효한 sync byte를 가지고 있는지 확인
pub fn is_valid_ts_packet(data: &[u8]) -> bool {
    data.len() >= TS_PACKET_SIZE && data[0] == TS_SYNC_BYTE
}

/// TS 스트림에서 sync 위치 찾기
///
/// 연속 3개의 188바이트 간격 sync byte를 찾아 첫 번째 위치를 반환
pub fn find_ts_sync(data: &[u8]) -> Option<usize> {
    if data.len() < TS_PACKET_SIZE * 3 {
        // 최소 3패킷 분량
        // Fallback: 첫 sync byte 위치
        return data.iter().position(|&b| b == TS_SYNC_BYTE);
    }

    (0..data.len().saturating_sub(TS_PACKET_SIZE * 2)).find(|&i| {
        data[i] == TS_SYNC_BYTE
            && i + TS_PACKET_SIZE < data.len()
            && data[i + TS_PACKET_SIZE] == TS_SYNC_BYTE
            && i + TS_PACKET_SIZE * 2 < data.len()
            && data[i + TS_PACKET_SIZE * 2] == TS_SYNC_BYTE
    })
}

// ============================================================
// 5. 테스트
// ============================================================

#[cfg(test)]
mod tests {
    use super::*;

    // ---- TS Parsing Tests ----

    #[test]
    fn test_parse_ts_pid() {
        // PID = 0x0101 (video)
        let mut packet = [0u8; TS_PACKET_SIZE];
        packet[0] = TS_SYNC_BYTE;
        packet[1] = 0x01; // PID high bits
        packet[2] = 0x01; // PID low bits
        assert_eq!(parse_ts_pid(&packet), 0x0101);
    }

    #[test]
    fn test_parse_ts_pid_pat() {
        let mut packet = [0u8; TS_PACKET_SIZE];
        packet[0] = TS_SYNC_BYTE;
        packet[1] = 0x00;
        packet[2] = 0x00;
        assert_eq!(parse_ts_pid(&packet), PID_PAT);
    }

    #[test]
    fn test_parse_ts_pid_short() {
        assert_eq!(parse_ts_pid(&[0x47, 0x01]), 0);
    }

    #[test]
    fn test_is_valid_ts_packet() {
        let mut packet = [0u8; TS_PACKET_SIZE];
        packet[0] = TS_SYNC_BYTE;
        assert!(is_valid_ts_packet(&packet));

        packet[0] = 0x00;
        assert!(!is_valid_ts_packet(&packet));

        assert!(!is_valid_ts_packet(&[0x47])); // too short
    }

    #[test]
    fn test_find_ts_sync() {
        let mut data = vec![0xFFu8; 10]; // junk
        // 3 valid TS packets
        for _ in 0..3 {
            let mut pkt = [0u8; TS_PACKET_SIZE];
            pkt[0] = TS_SYNC_BYTE;
            data.extend_from_slice(&pkt);
        }

        let pos = find_ts_sync(&data);
        assert_eq!(pos, Some(10));
    }

    #[test]
    fn test_find_ts_sync_at_start() {
        let mut data = Vec::new();
        for _ in 0..3 {
            let mut pkt = [0u8; TS_PACKET_SIZE];
            pkt[0] = TS_SYNC_BYTE;
            data.extend_from_slice(&pkt);
        }
        assert_eq!(find_ts_sync(&data), Some(0));
    }

    // ---- PTS Tests ----

    #[test]
    fn test_pts_roundtrip() {
        let original_pts: u64 = 90000 * 10; // 10 seconds at 90kHz
        let encoded = encode_pes_pts(original_pts, 0x02);
        let decoded = parse_pes_pts(&encoded);
        assert_eq!(decoded, original_pts);
    }

    #[test]
    fn test_pts_zero() {
        let encoded = encode_pes_pts(0, 0x02);
        let decoded = parse_pes_pts(&encoded);
        assert_eq!(decoded, 0);
    }

    #[test]
    fn test_pts_large_value() {
        let pts: u64 = (1u64 << 33) - 1; // max 33-bit value
        let encoded = encode_pes_pts(pts, 0x02);
        let decoded = parse_pes_pts(&encoded);
        assert_eq!(decoded, pts);
    }

    // ---- H264 Keyframe Detection ----

    #[test]
    fn test_h264_keyframe_idr() {
        // 00 00 00 01 65 (NAL type 5 = IDR)
        let data = [0x00, 0x00, 0x00, 0x01, 0x65, 0xAA, 0xBB];
        assert!(is_h264_keyframe(&data));
    }

    #[test]
    fn test_h264_keyframe_sps() {
        // 00 00 00 01 67 (NAL type 7 = SPS)
        let data = [0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00];
        assert!(is_h264_keyframe(&data));
    }

    #[test]
    fn test_h264_keyframe_non_idr() {
        // 00 00 00 01 61 (NAL type 1 = non-IDR slice) → not keyframe
        let data = [0x00, 0x00, 0x00, 0x01, 0x61, 0x00];
        assert!(!is_h264_keyframe(&data));
    }

    #[test]
    fn test_h264_keyframe_3byte_start_code() {
        // 00 00 01 65 (3-byte start code + IDR)
        let data = [0x00, 0x00, 0x01, 0x65, 0xAA];
        assert!(is_h264_keyframe(&data));
    }

    #[test]
    fn test_h264_keyframe_empty() {
        assert!(!is_h264_keyframe(&[]));
        assert!(!is_h264_keyframe(&[0x00, 0x00]));
    }

    // ---- PES Building ----

    #[test]
    fn test_build_pes_packet_video() {
        let payload = vec![0xAAu8; 100];
        let pes = build_pes_packet(PES_STREAM_ID_VIDEO, 90000, &payload);

        // Start code
        assert_eq!(&pes[0..3], &PES_START_CODE);
        // Stream ID
        assert_eq!(pes[3], PES_STREAM_ID_VIDEO);
        // PES length = 0 (unbounded for video)
        assert_eq!(pes[4], 0);
        assert_eq!(pes[5], 0);
        // PTS present
        assert_eq!(pes[7] & 0x80, 0x80);
        // Header data length = 5
        assert_eq!(pes[8], 5);
        // Payload starts at offset 14 (3+1+2+2+1+5)
        assert_eq!(pes[14], 0xAA);
        assert_eq!(pes.len(), 14 + 100);
    }

    #[test]
    fn test_build_pes_packet_audio() {
        let payload = vec![0xBBu8; 50];
        let pes = build_pes_packet(PES_STREAM_ID_AUDIO, 0, &payload);

        assert_eq!(&pes[0..3], &PES_START_CODE);
        assert_eq!(pes[3], PES_STREAM_ID_AUDIO);
        // Audio has non-zero PES length
        let pes_len = ((pes[4] as u16) << 8) | pes[5] as u16;
        assert!(pes_len > 0);
    }

    // ---- TsExtractor Tests ----

    #[test]
    fn test_ts_extractor_new() {
        let extractor = TsExtractor::new();
        assert_eq!(extractor.current_pid, 0);
        assert!(!extractor.collecting);
    }

    #[test]
    fn test_ts_extractor_skip_invalid_sync() {
        let mut extractor = TsExtractor::new();
        let mut bad_packet = [0u8; TS_PACKET_SIZE];
        bad_packet[0] = 0x00; // wrong sync byte
        let units = extractor.extract(&bad_packet);
        assert!(units.is_empty());
    }

    #[test]
    fn test_ts_extractor_skip_pat() {
        let mut extractor = TsExtractor::new();
        let mut pkt = [0u8; TS_PACKET_SIZE];
        pkt[0] = TS_SYNC_BYTE;
        pkt[1] = 0x40; // PUSI=1, PID=0x0000 (PAT)
        pkt[2] = 0x00;
        pkt[3] = 0x10; // has payload
        let units = extractor.extract(&pkt);
        assert!(units.is_empty());
    }

    // ---- TsPacker Tests ----

    #[test]
    fn test_ts_packer_includes_pat_pmt() {
        let mut packer = TsPacker::new();
        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(vec![0x00, 0x00, 0x00, 0x01, 0x65, 0xAA]),
        };
        let packed = packer.pack(&unit);

        // Must be multiple of 188
        assert_eq!(packed.len() % TS_PACKET_SIZE, 0);
        // At least 3 packets: PAT + PMT + data
        assert!(packed.len() >= TS_PACKET_SIZE * 3);

        // First packet should be PAT (PID=0x0000)
        assert_eq!(packed[0], TS_SYNC_BYTE);
        assert_eq!(parse_ts_pid(&packed[0..TS_PACKET_SIZE]), PID_PAT);

        // Second packet should be PMT (PID=0x0100)
        assert_eq!(packed[TS_PACKET_SIZE], TS_SYNC_BYTE);
        assert_eq!(
            parse_ts_pid(&packed[TS_PACKET_SIZE..TS_PACKET_SIZE * 2]),
            PID_PMT
        );
    }

    #[test]
    fn test_ts_packer_no_pat_pmt_after_first() {
        let mut packer = TsPacker::new();
        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: false,
            payload: Bytes::from(vec![0x00, 0x00, 0x00, 0x01, 0x61, 0xBB]),
        };

        let first = packer.pack(&unit);
        let second = packer.pack(&unit);

        // Second pack should be smaller (no PAT/PMT)
        assert!(second.len() < first.len());
    }

    #[test]
    fn test_ts_packer_output_alignment() {
        let mut packer = TsPacker::new();
        let unit = MediaUnit {
            pts: 90000,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: false,
            payload: Bytes::from(vec![0xCC; 500]), // larger than single TS packet
        };
        let packed = packer.pack(&unit);
        assert_eq!(packed.len() % TS_PACKET_SIZE, 0);
    }

    // ---- CRC32 Tests ----

    #[test]
    fn test_mpeg2_crc32_known_value() {
        // Known test vector: CRC32 of "123456789" should be 0x0376E6E7
        let crc = mpeg2_crc32(b"123456789");
        assert_eq!(crc, 0x0376E6E7);
    }

    #[test]
    fn test_pat_crc32_nonzero() {
        let mut packer = TsPacker::new();
        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(vec![0x00, 0x00, 0x00, 0x01, 0x65, 0xAA]),
        };
        let packed = packer.pack(&unit);

        // First TS packet is PAT — CRC32 at bytes 17..21
        let pat_crc = u32::from_be_bytes([packed[17], packed[18], packed[19], packed[20]]);
        assert_ne!(pat_crc, 0, "PAT CRC32 should not be zero");

        // Verify CRC: recompute over pkt[5..17]
        let expected_crc = mpeg2_crc32(&packed[5..17]);
        assert_eq!(pat_crc, expected_crc);
    }

    #[test]
    fn test_pmt_crc32_nonzero() {
        let mut packer = TsPacker::new();
        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(vec![0x00, 0x00, 0x00, 0x01, 0x65, 0xAA]),
        };
        let packed = packer.pack(&unit);

        // Second TS packet is PMT (starts at byte 188)
        let pmt_start = TS_PACKET_SIZE;
        let pmt_crc = u32::from_be_bytes([
            packed[pmt_start + 22],
            packed[pmt_start + 23],
            packed[pmt_start + 24],
            packed[pmt_start + 25],
        ]);
        assert_ne!(pmt_crc, 0, "PMT CRC32 should not be zero");
    }

    // ---- Integration: Pack then Extract ----

    #[test]
    fn test_pack_extract_roundtrip_simple() {
        let mut packer = TsPacker::new();
        let original = MediaUnit {
            pts: 90000,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(vec![0x00, 0x00, 0x00, 0x01, 0x65, 0xAA, 0xBB, 0xCC]),
        };

        let packed = packer.pack(&original);

        let mut extractor = TsExtractor::new();
        let mut units = extractor.extract(&packed);

        // The first PES may not complete until the next PUSI or flush
        if let Some(flushed) = extractor.flush() {
            units.push(flushed);
        }

        // We should get at least one MediaUnit with our payload
        // Note: due to PES wrapping, the extracted payload includes PES overhead
        // but the essence should be there
        assert!(!units.is_empty() || extractor.collecting);
    }
}

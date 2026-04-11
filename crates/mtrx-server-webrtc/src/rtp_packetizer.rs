//! RTP packetization for WebRTC output
//!
//! Converts MediaUnit payloads to properly formatted RTP payloads
//! for TrackLocalStaticRTP.write().

use bytes::Bytes;
use crate::contracts::CodecType;

/// Maximum RTP payload size (MTU 1200 - RTP header)
const MAX_RTP_PAYLOAD: usize = 1100;

/// H.264 NAL unit type mask
const H264_NAL_TYPE_MASK: u8 = 0x1F;

/// Packetize a MediaUnit payload into one or more RTP-compatible payloads.
///
/// For small payloads, returns the payload as-is (single NAL unit mode).
/// For large payloads, performs codec-specific fragmentation.
pub fn packetize(payload: &Bytes, codec: &CodecType) -> Vec<Bytes> {
    match codec {
        CodecType::H264 => packetize_h264(payload),
        CodecType::H265 => packetize_h265(payload),
        // VP8/VP9/AV1/audio: pass through as-is (webrtc-rs handles packetization)
        _ => vec![payload.clone()],
    }
}

/// Detect if an RTP payload contains a keyframe for any supported codec.
pub fn detect_keyframe(payload: &[u8], codec: &CodecType) -> bool {
    match codec {
        CodecType::H264 => detect_h264_keyframe(payload),
        CodecType::H265 => detect_h265_keyframe(payload),
        CodecType::VP8 => detect_vp8_keyframe(payload),
        CodecType::VP9 => detect_vp9_keyframe(payload),
        _ => false,
    }
}

/// Detect if an RTP payload contains an H.264 keyframe (IDR or SPS)
pub fn detect_h264_keyframe(payload: &[u8]) -> bool {
    if payload.is_empty() {
        return false;
    }

    let nal_type = payload[0] & 0x1F;
    match nal_type {
        5 => true,  // IDR slice
        7 => true,  // SPS (usually precedes IDR)
        24 => {     // STAP-A: check each NAL in aggregate
            let mut i = 1;
            while i + 2 < payload.len() {
                let size = u16::from_be_bytes([payload[i], payload[i + 1]]) as usize;
                i += 2;
                if i < payload.len() {
                    let inner_type = payload[i] & 0x1F;
                    if inner_type == 5 || inner_type == 7 {
                        return true;
                    }
                }
                i += size;
            }
            false
        }
        28 | 29 => { // FU-A / FU-B: check start bit + NAL type
            if payload.len() >= 2 {
                let start_bit = payload[1] & 0x80 != 0;
                let frag_nal_type = payload[1] & 0x1F;
                start_bit && (frag_nal_type == 5 || frag_nal_type == 7)
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Detect if an RTP payload contains an H.265 keyframe (IRAP: BLA/IDR/CRA)
pub fn detect_h265_keyframe(payload: &[u8]) -> bool {
    if payload.len() < 2 {
        return false;
    }

    // H.265 NAL header is 2 bytes: F(1) | Type(6) | LayerId(6) | TID(3)
    let nal_type = (payload[0] >> 1) & 0x3F;
    match nal_type {
        // IRAP NAL types: BLA_W_LP(16) through CRA_NUT(21)
        16..=21 => true,
        // VPS(32), SPS(33), PPS(34) — parameter sets preceding keyframes
        32..=34 => true,
        // AP (Aggregation Packet, type 48) — check inner NALs
        48 => {
            let mut i = 2; // skip AP header
            while i + 2 < payload.len() {
                let size = u16::from_be_bytes([payload[i], payload[i + 1]]) as usize;
                i += 2;
                if i + 1 < payload.len() {
                    let inner_type = (payload[i] >> 1) & 0x3F;
                    if (16..=21).contains(&inner_type) || (32..=34).contains(&inner_type) {
                        return true;
                    }
                }
                i += size;
            }
            false
        }
        // FU (Fragmentation Unit, type 49) — check start bit + inner type
        49 => {
            if payload.len() >= 3 {
                let start_bit = payload[2] & 0x80 != 0;
                let fu_type = payload[2] & 0x3F;
                start_bit && ((16..=21).contains(&fu_type) || (32..=34).contains(&fu_type))
            } else {
                false
            }
        }
        _ => false,
    }
}

/// Detect if a VP8 RTP payload is a keyframe.
/// VP8 payload descriptor: first byte bit 4 (P) = 0 means keyframe.
pub fn detect_vp8_keyframe(payload: &[u8]) -> bool {
    if payload.is_empty() {
        return false;
    }
    // VP8 payload descriptor: S(1)|R(1)|N(1)|PartID(5) for first byte
    // If extension (X) bit, skip extensions. For keyframe: first partition (S=1, PartID=0)
    // then check VP8 payload header: bit 0 of first payload byte = 0 for keyframe
    let x = payload[0] & 0x80 != 0; // extension bit
    let s = payload[0] & 0x10 != 0; // start of partition

    if !s {
        return false;
    }

    let mut offset = 1;
    if x && payload.len() > offset {
        let i = payload[offset] & 0x80 != 0; // I: PictureID
        let l = payload[offset] & 0x40 != 0; // L: TL0PICIDX
        let t = payload[offset] & 0x20 != 0; // T: TID
        let k = payload[offset] & 0x10 != 0; // K: KEYIDX
        offset += 1;
        if i && offset < payload.len() {
            if payload[offset] & 0x80 != 0 {
                offset += 2; // 2-byte PictureID
            } else {
                offset += 1; // 1-byte PictureID
            }
        }
        if l && offset < payload.len() {
            offset += 1; // TL0PICIDX
        }
        if (t || k) && offset < payload.len() {
            offset += 1; // TID/KEYIDX
        }
    }

    if offset < payload.len() {
        // VP8 uncompressed data header: bit 0 = frame_type (0=key, 1=inter)
        payload[offset] & 0x01 == 0
    } else {
        false
    }
}

/// Detect if a VP9 RTP payload is a keyframe.
/// VP9 payload descriptor: P bit = 0 means keyframe (inter-picture predicted = false).
pub fn detect_vp9_keyframe(payload: &[u8]) -> bool {
    if payload.is_empty() {
        return false;
    }
    // VP9: first byte: I(1)|P(1)|L(1)|F(1)|B(1)|E(1)|V(1)|Z(1)
    // P=0 means keyframe (not inter-predicted)
    let p = payload[0] & 0x40 != 0;
    let b = payload[0] & 0x08 != 0; // beginning of frame
    b && !p
}

// ─── H.264 Packetization (RFC 6184) ───

/// H.264 RTP packetization (RFC 6184)
///
/// - Single NAL unit: payload <= MAX_RTP_PAYLOAD -> send as-is
/// - FU-A fragmentation: payload > MAX_RTP_PAYLOAD -> fragment
fn packetize_h264(payload: &Bytes) -> Vec<Bytes> {
    let nal_units = extract_h264_nals(payload);

    let mut packets = Vec::new();
    for nal in nal_units {
        if nal.len() <= MAX_RTP_PAYLOAD {
            packets.push(nal);
        } else {
            packets.extend(fragment_h264_fu_a(&nal));
        }
    }

    if packets.is_empty() {
        packets.push(payload.clone());
    }

    packets
}

/// Extract H.264 NAL units from Annex B or length-prefixed format
fn extract_h264_nals(data: &Bytes) -> Vec<Bytes> {
    let mut nals = Vec::new();
    let bytes = data.as_ref();

    if bytes.len() >= 4 && (bytes[0..3] == [0, 0, 1] || bytes[0..4] == [0, 0, 0, 1]) {
        let mut i = 0;
        let mut nal_start = None;

        while i < bytes.len() {
            let (is_start, start_len) = if i + 3 <= bytes.len() && bytes[i] == 0 && bytes[i + 1] == 0 {
                if bytes[i + 2] == 1 {
                    (true, 3)
                } else if i + 4 <= bytes.len() && bytes[i + 2] == 0 && bytes[i + 3] == 1 {
                    (true, 4)
                } else {
                    (false, 0)
                }
            } else {
                (false, 0)
            };

            if is_start {
                if let Some(start) = nal_start {
                    nals.push(data.slice(start..i));
                }
                nal_start = Some(i + start_len);
                i += start_len;
            } else {
                i += 1;
            }
        }

        if let Some(start) = nal_start {
            if start < bytes.len() {
                nals.push(data.slice(start..));
            }
        }
    } else if bytes.len() >= 4 {
        let mut i = 0;
        while i + 4 <= bytes.len() {
            let len = u32::from_be_bytes([bytes[i], bytes[i + 1], bytes[i + 2], bytes[i + 3]]) as usize;
            i += 4;
            if i + len <= bytes.len() {
                nals.push(data.slice(i..i + len));
                i += len;
            } else {
                break;
            }
        }
    }

    if nals.is_empty() && !data.is_empty() {
        nals.push(data.clone());
    }

    nals
}

/// Create H.264 FU-A fragments for a single NAL unit (RFC 6184 Section 5.8)
fn fragment_h264_fu_a(nal: &Bytes) -> Vec<Bytes> {
    if nal.is_empty() {
        return vec![];
    }

    let nal_header = nal[0];
    let nri = nal_header & 0x60;
    let nal_type = nal_header & H264_NAL_TYPE_MASK;
    let nal_data = &nal[1..];

    let fu_indicator = 28 | nri; // FU-A type = 28
    let max_fragment = MAX_RTP_PAYLOAD - 2;

    let mut fragments = Vec::new();
    let mut offset = 0;

    while offset < nal_data.len() {
        let remaining = nal_data.len() - offset;
        let chunk_size = remaining.min(max_fragment);
        let is_start = offset == 0;
        let is_end = offset + chunk_size >= nal_data.len();

        let mut fu_header = nal_type;
        if is_start {
            fu_header |= 0x80;
        }
        if is_end {
            fu_header |= 0x40;
        }

        let mut packet = Vec::with_capacity(2 + chunk_size);
        packet.push(fu_indicator);
        packet.push(fu_header);
        packet.extend_from_slice(&nal_data[offset..offset + chunk_size]);

        fragments.push(Bytes::from(packet));
        offset += chunk_size;
    }

    fragments
}

// ─── H.265 Packetization (RFC 7798) ───

/// H.265 RTP packetization (RFC 7798)
///
/// - Single NAL: payload <= MAX_RTP_PAYLOAD -> send as-is (with 2-byte NAL header)
/// - FU fragmentation: payload > MAX_RTP_PAYLOAD -> fragment with 3-byte FU header
fn packetize_h265(payload: &Bytes) -> Vec<Bytes> {
    let nal_units = extract_h265_nals(payload);

    let mut packets = Vec::new();
    for nal in nal_units {
        if nal.len() <= MAX_RTP_PAYLOAD {
            packets.push(nal);
        } else {
            packets.extend(fragment_h265_fu(&nal));
        }
    }

    if packets.is_empty() {
        packets.push(payload.clone());
    }

    packets
}

/// Extract H.265 NAL units from Annex B or length-prefixed format.
/// Same format as H.264 (start codes or 4-byte length prefix).
fn extract_h265_nals(data: &Bytes) -> Vec<Bytes> {
    // H.265 uses the same Annex B and length-prefix formats as H.264
    extract_h264_nals(data)
}

/// Create H.265 FU fragments for a single NAL unit (RFC 7798 Section 4.4.3)
///
/// FU header format:
/// - PayloadHdr (2 bytes): F(1) | Type=49(6) | LayerId(6) | TID(3)
/// - FU header (1 byte): S(1) | E(1) | FuType(6)
fn fragment_h265_fu(nal: &Bytes) -> Vec<Bytes> {
    if nal.len() < 2 {
        return vec![];
    }

    // Original NAL header (2 bytes)
    let nal_header_0 = nal[0];
    let nal_header_1 = nal[1];
    let nal_type = (nal_header_0 >> 1) & 0x3F;
    let layer_id_tid = nal_header_1; // LayerId(6) + TID(3) from second byte

    // FU type indicator: set type field to 49 (FU), preserve F, LayerId, TID
    let fu_indicator_0 = (nal_header_0 & 0x81) | (49 << 1); // F bit + Type=49
    let fu_indicator_1 = layer_id_tid;

    let nal_data = &nal[2..]; // Skip 2-byte NAL header
    let max_fragment = MAX_RTP_PAYLOAD - 3; // 3 bytes for FU indicator (2) + FU header (1)

    let mut fragments = Vec::new();
    let mut offset = 0;

    while offset < nal_data.len() {
        let remaining = nal_data.len() - offset;
        let chunk_size = remaining.min(max_fragment);
        let is_start = offset == 0;
        let is_end = offset + chunk_size >= nal_data.len();

        let mut fu_header = nal_type;
        if is_start {
            fu_header |= 0x80;
        }
        if is_end {
            fu_header |= 0x40;
        }

        let mut packet = Vec::with_capacity(3 + chunk_size);
        packet.push(fu_indicator_0);
        packet.push(fu_indicator_1);
        packet.push(fu_header);
        packet.extend_from_slice(&nal_data[offset..offset + chunk_size]);

        fragments.push(Bytes::from(packet));
        offset += chunk_size;
    }

    fragments
}

#[cfg(test)]
mod tests {
    use super::*;

    // ─── H.264 Tests ───

    #[test]
    fn test_small_h264_no_fragmentation() {
        let payload = Bytes::from(vec![0x65, 0xAA, 0xBB]);
        let packets = packetize(&payload, &CodecType::H264);
        assert_eq!(packets.len(), 1);
    }

    #[test]
    fn test_large_h264_fu_a_fragmentation() {
        let mut data = vec![0x65]; // IDR NAL type
        data.extend(vec![0xAA; MAX_RTP_PAYLOAD * 3]);
        let payload = Bytes::from(data);
        let packets = packetize(&payload, &CodecType::H264);
        assert!(packets.len() > 1);

        assert_eq!(packets[0][0] & 0x1F, 28); // FU-A type
        assert_eq!(packets[0][1] & 0x80, 0x80); // Start bit

        let last = packets.last().expect("last");
        assert_eq!(last[1] & 0x40, 0x40); // End bit
    }

    #[test]
    fn test_annex_b_extraction() {
        let data = Bytes::from(vec![
            0x00, 0x00, 0x00, 0x01, 0x67, 0x42, 0x00, // SPS
            0x00, 0x00, 0x00, 0x01, 0x68, 0xCE, // PPS
        ]);
        let nals = extract_h264_nals(&data);
        assert_eq!(nals.len(), 2);
    }

    #[test]
    fn test_length_prefixed_extraction() {
        let mut data = Vec::new();
        data.extend_from_slice(&3u32.to_be_bytes());
        data.extend_from_slice(&[0x67, 0x42, 0x00]); // SPS
        data.extend_from_slice(&2u32.to_be_bytes());
        data.extend_from_slice(&[0x68, 0xCE]); // PPS
        let payload = Bytes::from(data);
        let nals = extract_h264_nals(&payload);
        assert_eq!(nals.len(), 2);
    }

    #[test]
    fn test_fu_a_preserves_nal_type() {
        let mut data = vec![0x65]; // NAL type 5 (IDR), NRI=3
        data.extend(vec![0xBB; 5000]);
        let fragments = fragment_h264_fu_a(&Bytes::from(data));

        for frag in &fragments {
            assert_eq!(frag[0] & 0x1F, 28);
            assert_eq!(frag[0] & 0x60, 0x60); // NRI=3
            assert_eq!(frag[1] & 0x1F, 5); // IDR type
        }
    }

    // ─── H.265 Tests ───

    #[test]
    fn test_small_h265_no_fragmentation() {
        // H.265 IDR_W_RADL (type 19): header = (0 | 19<<1 | 0) = 0x26, TID=1 = 0x01
        let payload = Bytes::from(vec![0x26, 0x01, 0xAA, 0xBB]);
        let packets = packetize(&payload, &CodecType::H265);
        assert_eq!(packets.len(), 1);
    }

    #[test]
    fn test_large_h265_fu_fragmentation() {
        // H.265 IDR_W_RADL NAL type 19
        let mut data = vec![0x26, 0x01]; // NAL header: type=19, TID=1
        data.extend(vec![0xAA; MAX_RTP_PAYLOAD * 3]);
        let payload = Bytes::from(data);
        let packets = packetize(&payload, &CodecType::H265);
        assert!(packets.len() > 1);

        // First fragment: FU indicator type=49, FU header S=1 + type=19
        let fu_type = (packets[0][0] >> 1) & 0x3F;
        assert_eq!(fu_type, 49); // FU type
        assert_eq!(packets[0][2] & 0x80, 0x80); // Start bit
        assert_eq!(packets[0][2] & 0x3F, 19); // Original NAL type

        let last = packets.last().expect("last");
        assert_eq!(last[2] & 0x40, 0x40); // End bit
    }

    #[test]
    fn test_h265_fu_preserves_layer_tid() {
        let mut data = vec![0x26, 0x05]; // NAL: type=19, LayerId=0, TID=5
        data.extend(vec![0xCC; 5000]);
        let fragments = fragment_h265_fu(&Bytes::from(data));

        for frag in &fragments {
            assert_eq!(frag[1], 0x05); // TID preserved
        }
    }

    // ─── Keyframe Detection Tests ───

    #[test]
    fn test_detect_h264_keyframe_idr() {
        assert!(detect_h264_keyframe(&[0x65, 0xAA, 0xBB]));
    }

    #[test]
    fn test_detect_h264_keyframe_non_idr() {
        assert!(!detect_h264_keyframe(&[0x61, 0xAA]));
    }

    #[test]
    fn test_detect_h264_keyframe_fu_a_start() {
        assert!(detect_h264_keyframe(&[0x7C, 0x85, 0xAA]));
    }

    #[test]
    fn test_detect_h264_keyframe_fu_a_continuation() {
        assert!(!detect_h264_keyframe(&[0x7C, 0x05, 0xAA]));
    }

    #[test]
    fn test_detect_h264_keyframe_empty() {
        assert!(!detect_h264_keyframe(&[]));
    }

    #[test]
    fn test_detect_h265_keyframe_idr() {
        // IDR_W_RADL (type 19): header byte 0 = (19 << 1) = 0x26
        assert!(detect_h265_keyframe(&[0x26, 0x01, 0xAA]));
    }

    #[test]
    fn test_detect_h265_keyframe_non_idr() {
        // TRAIL_R (type 1): header byte 0 = (1 << 1) = 0x02
        assert!(!detect_h265_keyframe(&[0x02, 0x01, 0xAA]));
    }

    #[test]
    fn test_detect_h265_keyframe_vps() {
        // VPS (type 32): header byte 0 = (32 << 1) = 0x40
        assert!(detect_h265_keyframe(&[0x40, 0x01, 0xAA]));
    }

    #[test]
    fn test_detect_h265_keyframe_fu_start() {
        // FU type=49: header = (49 << 1) = 0x62
        // FU header: S=1, type=19 (IDR) = 0x80 | 19 = 0x93
        assert!(detect_h265_keyframe(&[0x62, 0x01, 0x93, 0xAA]));
    }

    #[test]
    fn test_detect_h265_keyframe_fu_continuation() {
        // FU header: S=0, type=19 = 0x13 (no start bit)
        assert!(!detect_h265_keyframe(&[0x62, 0x01, 0x13, 0xAA]));
    }

    #[test]
    fn test_detect_vp8_keyframe() {
        // VP8: S=1, no extension, then payload byte with frame_type=0 (key)
        // First byte: 0x10 (S=1, no extension)
        // Second byte: 0x00 (bit 0 = 0 = keyframe)
        assert!(detect_vp8_keyframe(&[0x10, 0x00]));
    }

    #[test]
    fn test_detect_vp8_interframe() {
        // VP8: S=1, no extension, then payload byte with frame_type=1 (inter)
        assert!(!detect_vp8_keyframe(&[0x10, 0x01]));
    }

    #[test]
    fn test_detect_vp9_keyframe() {
        // VP9: B=1, P=0 = keyframe at beginning
        // I=0, P=0, L=0, F=0, B=1, E=0, V=0, Z=0 = 0x08
        assert!(detect_vp9_keyframe(&[0x08, 0xAA]));
    }

    #[test]
    fn test_detect_vp9_interframe() {
        // VP9: B=1, P=1 = interframe
        // I=0, P=1, L=0, F=0, B=1, E=0, V=0, Z=0 = 0x48
        assert!(!detect_vp9_keyframe(&[0x48, 0xAA]));
    }

    // ─── Generic dispatch ───

    #[test]
    fn test_detect_keyframe_dispatch() {
        assert!(detect_keyframe(&[0x65, 0xAA], &CodecType::H264));
        assert!(detect_keyframe(&[0x26, 0x01, 0xAA], &CodecType::H265));
        assert!(!detect_keyframe(&[0xAA], &CodecType::Opus));
    }

    #[test]
    fn test_opus_passthrough() {
        let payload = Bytes::from(vec![0xAA; 100]);
        let packets = packetize(&payload, &CodecType::Opus);
        assert_eq!(packets.len(), 1);
        assert_eq!(packets[0], payload);
    }
}

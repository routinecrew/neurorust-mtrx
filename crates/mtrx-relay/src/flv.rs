//! FLV tag construction from MediaUnit.
//!
//! Converts protocol-independent MediaUnit into FLV audio/video tags
//! suitable for RTMP transmission.

use bytes::{BufMut, Bytes, BytesMut};
use mtrx_core::contracts::{CodecType, MediaUnit};

/// RTMP message type IDs for media
pub const MSG_TYPE_AUDIO: u8 = 8;
pub const MSG_TYPE_VIDEO: u8 = 9;

// FLV video codec IDs
const FLV_VIDEO_CODEC_AVC: u8 = 7; // H.264
const FLV_VIDEO_FRAME_KEY: u8 = 1;
const FLV_VIDEO_FRAME_INTER: u8 = 2;

// AVC packet types
const AVC_PACKET_TYPE_NALU: u8 = 1;

// FLV audio codec IDs
const FLV_AUDIO_CODEC_AAC: u8 = 10;
const FLV_AUDIO_AAC_RAW: u8 = 1;

/// Convert a video MediaUnit into an FLV video tag payload.
///
/// Returns `(msg_type_id, flv_payload)` or None if codec is unsupported for RTMP.
pub fn media_unit_to_flv(unit: &MediaUnit) -> Option<(u8, Bytes)> {
    match unit.track_id {
        0 => video_to_flv(unit),
        1 => audio_to_flv(unit),
        _ => None,
    }
}

/// Build FLV video tag payload from a MediaUnit.
fn video_to_flv(unit: &MediaUnit) -> Option<(u8, Bytes)> {
    match unit.codec {
        CodecType::H264 => {
            // FLV video tag: [frame_type(4bits) + codec_id(4bits)] [avc_packet_type] [cts(3bytes)] [data]
            let frame_type = if unit.keyframe {
                FLV_VIDEO_FRAME_KEY
            } else {
                FLV_VIDEO_FRAME_INTER
            };

            let header_byte = (frame_type << 4) | FLV_VIDEO_CODEC_AVC;

            // Composition time offset
            let cts = match unit.dts {
                Some(dts) if unit.pts > dts => ((unit.pts - dts) / 90) as u32, // 90kHz → ms
                _ => 0,
            };

            let mut buf = BytesMut::with_capacity(5 + unit.payload.len());
            buf.put_u8(header_byte);
            buf.put_u8(AVC_PACKET_TYPE_NALU);
            // CTS as 24-bit big-endian
            buf.put_u8((cts >> 16) as u8);
            buf.put_u8((cts >> 8) as u8);
            buf.put_u8(cts as u8);
            buf.extend_from_slice(&unit.payload);

            Some((MSG_TYPE_VIDEO, buf.freeze()))
        }
        _ => None, // Only H.264 for now; H.265 requires Enhanced RTMP
    }
}

/// Build FLV audio tag payload from a MediaUnit.
fn audio_to_flv(unit: &MediaUnit) -> Option<(u8, Bytes)> {
    match unit.codec {
        CodecType::AAC => {
            // FLV audio tag: [codec(4bits) + rate(2bits) + size(1bit) + type(1bit)] [aac_packet_type] [data]
            // AAC: codec=10, rate=3(44kHz), size=1(16-bit), type=1(stereo) → 0xAF
            let header_byte: u8 = (FLV_AUDIO_CODEC_AAC << 4) | 0x0F; // 44kHz, 16-bit, stereo

            let mut buf = BytesMut::with_capacity(2 + unit.payload.len());
            buf.put_u8(header_byte);
            buf.put_u8(FLV_AUDIO_AAC_RAW);
            buf.extend_from_slice(&unit.payload);

            Some((MSG_TYPE_AUDIO, buf.freeze()))
        }
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn make_video_unit(keyframe: bool) -> MediaUnit {
        MediaUnit {
            pts: 90000,
            dts: Some(90000),
            track_id: 0,
            codec: CodecType::H264,
            keyframe,
            payload: Bytes::from_static(&[0x00, 0x00, 0x00, 0x01, 0x65]),
        }
    }

    fn make_audio_unit() -> MediaUnit {
        MediaUnit {
            pts: 44100,
            dts: None,
            track_id: 1,
            codec: CodecType::AAC,
            keyframe: false,
            payload: Bytes::from_static(&[0xFF, 0xF1, 0x50, 0x80]),
        }
    }

    #[test]
    fn test_video_keyframe_to_flv() {
        let unit = make_video_unit(true);
        let (msg_type, payload) = media_unit_to_flv(&unit).unwrap();
        assert_eq!(msg_type, MSG_TYPE_VIDEO);
        // frame_type=1(key) << 4 | codec=7 = 0x17
        assert_eq!(payload[0], 0x17);
        assert_eq!(payload[1], AVC_PACKET_TYPE_NALU);
    }

    #[test]
    fn test_video_interframe_to_flv() {
        let unit = make_video_unit(false);
        let (msg_type, payload) = media_unit_to_flv(&unit).unwrap();
        assert_eq!(msg_type, MSG_TYPE_VIDEO);
        // frame_type=2(inter) << 4 | codec=7 = 0x27
        assert_eq!(payload[0], 0x27);
    }

    #[test]
    fn test_audio_aac_to_flv() {
        let unit = make_audio_unit();
        let (msg_type, payload) = media_unit_to_flv(&unit).unwrap();
        assert_eq!(msg_type, MSG_TYPE_AUDIO);
        assert_eq!(payload[0], 0xAF);
        assert_eq!(payload[1], FLV_AUDIO_AAC_RAW);
    }

    #[test]
    fn test_unsupported_codec_returns_none() {
        let unit = MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::VP9,
            keyframe: true,
            payload: Bytes::new(),
        };
        assert!(media_unit_to_flv(&unit).is_none());
    }

    #[test]
    fn test_cts_calculation() {
        let unit = MediaUnit {
            pts: 99000, // 1100ms in 90kHz
            dts: Some(90000), // 1000ms
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from_static(&[0x65]),
        };
        let (_, payload) = media_unit_to_flv(&unit).unwrap();
        // CTS = (99000 - 90000) / 90 = 100ms
        let cts = ((payload[2] as u32) << 16) | ((payload[3] as u32) << 8) | payload[4] as u32;
        assert_eq!(cts, 100);
    }
}

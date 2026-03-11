//! 코덱 협상 — TrackInfo ↔ webrtc-rs RTPCodecCapability 변환

use webrtc::rtp_transceiver::rtp_codec::{RTCRtpCodecCapability, RTPCodecType};

use crate::contracts::{CodecType, TrackInfo};

/// CodecType → MIME 타입 문자열
pub fn codec_to_mime(codec: &CodecType) -> &'static str {
    match codec {
        CodecType::H264 => "video/H264",
        CodecType::H265 => "video/H265",
        CodecType::VP8 => "video/VP8",
        CodecType::VP9 => "video/VP9",
        CodecType::AV1 => "video/AV1",
        CodecType::AAC => "audio/opus", // AAC는 WebRTC에서 미지원, Opus로 fallback
        CodecType::Opus => "audio/opus",
        CodecType::MP3 => "audio/opus", // MP3도 WebRTC 미지원, Opus로 fallback
        CodecType::G711Alaw => "audio/PCMA",
        CodecType::G711Ulaw => "audio/PCMU",
    }
}

/// MIME 타입 문자열 → CodecType
pub fn mime_to_codec(mime: &str) -> Option<CodecType> {
    match mime.to_lowercase().as_str() {
        "video/h264" => Some(CodecType::H264),
        "video/h265" => Some(CodecType::H265),
        "video/vp8" => Some(CodecType::VP8),
        "video/vp9" => Some(CodecType::VP9),
        "video/av1" => Some(CodecType::AV1),
        "audio/opus" => Some(CodecType::Opus),
        "audio/pcma" => Some(CodecType::G711Alaw),
        "audio/pcmu" => Some(CodecType::G711Ulaw),
        _ => None,
    }
}

/// TrackInfo → RTCRtpCodecCapability 변환
pub fn track_to_capability(track: &TrackInfo) -> RTCRtpCodecCapability {
    RTCRtpCodecCapability {
        mime_type: codec_to_mime(&track.codec).to_string(),
        clock_rate: track.clock_rate,
        channels: track.channels.map(|c| c as u16).unwrap_or(0),
        sdp_fmtp_line: codec_fmtp(&track.codec),
        rtcp_feedback: vec![],
    }
}

/// CodecType에 따른 RTPCodecType (video/audio 구분)
pub fn codec_rtp_type(codec: &CodecType) -> RTPCodecType {
    match codec {
        CodecType::H264
        | CodecType::H265
        | CodecType::VP8
        | CodecType::VP9
        | CodecType::AV1 => RTPCodecType::Video,
        _ => RTPCodecType::Audio,
    }
}

/// 코덱별 SDP fmtp line
fn codec_fmtp(codec: &CodecType) -> String {
    match codec {
        CodecType::H264 => {
            "level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f".to_string()
        }
        CodecType::Opus => "minptime=10;useinbandfec=1".to_string(),
        _ => String::new(),
    }
}

/// 서버가 지원하는 기본 코덱 목록 (우선순위 순)
pub fn default_video_codecs() -> Vec<CodecType> {
    vec![CodecType::H264, CodecType::VP8, CodecType::VP9]
}

/// 서버가 지원하는 기본 오디오 코덱 목록
pub fn default_audio_codecs() -> Vec<CodecType> {
    vec![CodecType::Opus, CodecType::G711Alaw, CodecType::G711Ulaw]
}

/// TrackInfo 목록에서 지원 가능한 코덱만 필터링
pub fn negotiate_tracks(
    offered: &[TrackInfo],
    supported_video: &[CodecType],
    supported_audio: &[CodecType],
) -> Vec<TrackInfo> {
    offered
        .iter()
        .filter(|t| {
            let supported = match codec_rtp_type(&t.codec) {
                RTPCodecType::Video => supported_video.contains(&t.codec),
                RTPCodecType::Audio => supported_audio.contains(&t.codec),
                _ => false,
            };
            supported
        })
        .cloned()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::CodecType;

    #[test]
    fn test_codec_to_mime() {
        assert_eq!(codec_to_mime(&CodecType::H264), "video/H264");
        assert_eq!(codec_to_mime(&CodecType::Opus), "audio/opus");
        assert_eq!(codec_to_mime(&CodecType::VP8), "video/VP8");
    }

    #[test]
    fn test_mime_to_codec() {
        assert_eq!(mime_to_codec("video/H264"), Some(CodecType::H264));
        assert_eq!(mime_to_codec("audio/opus"), Some(CodecType::Opus));
        assert_eq!(mime_to_codec("unknown/codec"), None);
    }

    #[test]
    fn test_codec_rtp_type() {
        assert_eq!(codec_rtp_type(&CodecType::H264), RTPCodecType::Video);
        assert_eq!(codec_rtp_type(&CodecType::VP8), RTPCodecType::Video);
        assert_eq!(codec_rtp_type(&CodecType::Opus), RTPCodecType::Audio);
        assert_eq!(codec_rtp_type(&CodecType::G711Alaw), RTPCodecType::Audio);
    }

    #[test]
    fn test_negotiate_tracks() {
        let offered = vec![
            TrackInfo {
                track_id: 0,
                codec: CodecType::H264,
                clock_rate: 90000,
                width: Some(1920),
                height: Some(1080),
                sample_rate: None,
                channels: None,
            },
            TrackInfo {
                track_id: 1,
                codec: CodecType::AV1,
                clock_rate: 90000,
                width: Some(1920),
                height: Some(1080),
                sample_rate: None,
                channels: None,
            },
            TrackInfo {
                track_id: 2,
                codec: CodecType::Opus,
                clock_rate: 48000,
                width: None,
                height: None,
                sample_rate: Some(48000),
                channels: Some(2),
            },
        ];

        let video = vec![CodecType::H264, CodecType::VP8];
        let audio = vec![CodecType::Opus];

        let result = negotiate_tracks(&offered, &video, &audio);
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].codec, CodecType::H264);
        assert_eq!(result[1].codec, CodecType::Opus);
    }

    #[test]
    fn test_track_to_capability() {
        let track = TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
        };

        let cap = track_to_capability(&track);
        assert_eq!(cap.mime_type, "video/H264");
        assert_eq!(cap.clock_rate, 90000);
    }

    #[test]
    fn test_default_codecs() {
        let video = default_video_codecs();
        assert!(video.contains(&CodecType::H264));
        assert!(video.contains(&CodecType::VP8));

        let audio = default_audio_codecs();
        assert!(audio.contains(&CodecType::Opus));
    }
}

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
        CodecType::AAC => {
            tracing::debug!("AAC not supported in WebRTC, transcoding to Opus required");
            "audio/opus"
        }
        CodecType::Opus => "audio/opus",
        CodecType::MP3 => {
            tracing::debug!("MP3 not supported in WebRTC, transcoding to Opus required");
            "audio/opus"
        }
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
    let feedback = if codec_rtp_type(&track.codec) == RTPCodecType::Video {
        vec![
            webrtc::rtp_transceiver::RTCPFeedback {
                typ: "nack".to_string(),
                parameter: String::new(),
            },
            webrtc::rtp_transceiver::RTCPFeedback {
                typ: "nack".to_string(),
                parameter: "pli".to_string(),
            },
            webrtc::rtp_transceiver::RTCPFeedback {
                typ: "ccm".to_string(),
                parameter: "fir".to_string(),
            },
        ]
    } else {
        vec![]
    };

    RTCRtpCodecCapability {
        mime_type: codec_to_mime(&track.codec).to_string(),
        clock_rate: track.clock_rate,
        channels: track.channels.map(|c| c as u16).unwrap_or(0),
        sdp_fmtp_line: codec_fmtp(&track.codec),
        rtcp_feedback: feedback,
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
        CodecType::H265 => {
            "level-id=93;profile-id=1;tier-flag=0".to_string()
        }
        CodecType::VP9 => "profile-id=0".to_string(),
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
            match codec_rtp_type(&t.codec) {
                RTPCodecType::Video => supported_video.contains(&t.codec),
                RTPCodecType::Audio => supported_audio.contains(&t.codec),
                _ => false,
            }
        })
        .cloned()
        .collect()
}

/// SDP offer에서 미디어 라인을 파싱하여 TrackInfo 목록을 추출한다.
///
/// 간이 SDP 파서: `m=` 라인에서 미디어 타입을 구분하고,
/// `a=rtpmap:` 라인에서 코덱을 감지한다.
/// 감지 실패 시 기본 H264+Opus를 반환한다.
pub fn parse_tracks_from_sdp(sdp: &str) -> Vec<TrackInfo> {
    let mut tracks = Vec::new();
    let mut current_media: Option<&str> = None; // "video" or "audio"
    let mut track_id: u8 = 0;
    let mut found_video = false;
    let mut found_audio = false;

    for line in sdp.lines() {
        let line = line.trim();
        if line.starts_with("m=video") {
            current_media = Some("video");
        } else if line.starts_with("m=audio") {
            current_media = Some("audio");
        } else if line.starts_with("m=") {
            current_media = None; // application 등 무시
        } else if let Some(rtpmap) = line.strip_prefix("a=rtpmap:") {
            if let Some(media) = current_media {
                // a=rtpmap:96 H264/90000
                let parts: Vec<&str> = rtpmap.splitn(2, ' ').collect();
                if parts.len() == 2 {
                    let codec_clock: Vec<&str> = parts[1].splitn(2, '/').collect();
                    let codec_name = codec_clock[0];
                    let clock_rate = codec_clock
                        .get(1)
                        .and_then(|c| c.split('/').next()) // "48000/2" -> "48000"
                        .and_then(|c| c.parse::<u32>().ok())
                        .unwrap_or(if media == "video" { 90000 } else { 48000 });

                    let detected_codec = match codec_name.to_uppercase().as_str() {
                        "H264" => Some(CodecType::H264),
                        "H265" | "HEVC" => Some(CodecType::H265),
                        "VP8" => Some(CodecType::VP8),
                        "VP9" => Some(CodecType::VP9),
                        "AV1" => Some(CodecType::AV1),
                        "OPUS" => Some(CodecType::Opus),
                        "PCMA" => Some(CodecType::G711Alaw),
                        "PCMU" => Some(CodecType::G711Ulaw),
                        _ => None,
                    };

                    if let Some(codec) = detected_codec {
                        // 같은 미디어 타입의 첫 번째 코덱만 사용 (우선순위)
                        let dominated = match media {
                            "video" if !found_video => {
                                found_video = true;
                                true
                            }
                            "audio" if !found_audio => {
                                found_audio = true;
                                true
                            }
                            _ => false,
                        };

                        if dominated {
                            let is_audio = media == "audio";
                            tracks.push(TrackInfo {
                                track_id,
                                codec,
                                clock_rate,
                                width: if !is_audio { Some(1920) } else { None },
                                height: if !is_audio { Some(1080) } else { None },
                                sample_rate: if is_audio { Some(clock_rate) } else { None },
                                channels: if is_audio { Some(2) } else { None },
                                extra_data: None,
                            });
                            track_id += 1;
                        }
                    }
                }
            }
        }
    }

    // fallback: SDP 파싱 실패 시 기본 H264 + Opus
    if tracks.is_empty() {
        tracing::warn!("no codecs detected from SDP offer, using default H264+Opus");
        tracks.push(TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: None,
            height: None,
            sample_rate: None,
            channels: None,
            extra_data: None,
        });
        tracks.push(TrackInfo {
            track_id: 1,
            codec: CodecType::Opus,
            clock_rate: 48000,
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
            extra_data: None,
        });
    }

    tracks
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
                extra_data: None,
            },
            TrackInfo {
                track_id: 1,
                codec: CodecType::AV1,
                clock_rate: 90000,
                width: Some(1920),
                height: Some(1080),
                sample_rate: None,
                channels: None,
                extra_data: None,
            },
            TrackInfo {
                track_id: 2,
                codec: CodecType::Opus,
                clock_rate: 48000,
                width: None,
                height: None,
                sample_rate: Some(48000),
                channels: Some(2),
                extra_data: None,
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
            extra_data: None,
        };

        let cap = track_to_capability(&track);
        assert_eq!(cap.mime_type, "video/H264");
        assert_eq!(cap.clock_rate, 90000);
    }

    #[test]
    fn test_parse_tracks_from_sdp_h264_opus() {
        let sdp = "\
v=0\r\n\
o=- 123 456 IN IP4 0.0.0.0\r\n\
s=-\r\n\
t=0 0\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
a=rtpmap:96 H264/90000\r\n\
a=fmtp:96 level-asymmetry-allowed=1;packetization-mode=1;profile-level-id=42e01f\r\n\
m=audio 9 UDP/TLS/RTP/SAVPF 111\r\n\
a=rtpmap:111 opus/48000/2\r\n\
";
        let tracks = parse_tracks_from_sdp(sdp);
        assert_eq!(tracks.len(), 2);
        assert_eq!(tracks[0].codec, CodecType::H264);
        assert_eq!(tracks[0].track_id, 0);
        assert_eq!(tracks[1].codec, CodecType::Opus);
        assert_eq!(tracks[1].track_id, 1);
    }

    #[test]
    fn test_parse_tracks_from_sdp_vp8() {
        let sdp = "\
v=0\r\n\
m=video 9 UDP/TLS/RTP/SAVPF 96\r\n\
a=rtpmap:96 VP8/90000\r\n\
";
        let tracks = parse_tracks_from_sdp(sdp);
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].codec, CodecType::VP8);
    }

    #[test]
    fn test_parse_tracks_from_sdp_empty() {
        let tracks = parse_tracks_from_sdp("v=0\r\n");
        assert_eq!(tracks.len(), 2); // fallback to H264+Opus
        assert_eq!(tracks[0].codec, CodecType::H264);
        assert_eq!(tracks[1].codec, CodecType::Opus);
    }

    #[test]
    fn test_parse_tracks_from_sdp_multiple_video_codecs() {
        // Should pick the first video codec only (H264 over VP8)
        let sdp = "\
m=video 9 UDP/TLS/RTP/SAVPF 96 97\r\n\
a=rtpmap:96 H264/90000\r\n\
a=rtpmap:97 VP8/90000\r\n\
";
        let tracks = parse_tracks_from_sdp(sdp);
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].codec, CodecType::H264);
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

//! SDP (Session Description Protocol) 생성 및 파싱
//!
//! RFC 4566 기반. TrackInfo ↔ SDP 변환을 담당한다.

use anyhow::{bail, Context};

use crate::contracts::{CodecType, TrackInfo};

/// TrackInfo 목록에서 SDP 문자열 생성 (DESCRIBE 응답용)
pub fn generate(session_name: &str, tracks: &[TrackInfo]) -> String {
    let mut sdp = String::new();

    // Session-level
    sdp.push_str("v=0\r\n");
    sdp.push_str("o=- 0 0 IN IP4 0.0.0.0\r\n");
    sdp.push_str(&format!("s={}\r\n", session_name));
    sdp.push_str("c=IN IP4 0.0.0.0\r\n");
    sdp.push_str("t=0 0\r\n");

    // Media-level
    for track in tracks {
        let (media_type, pt, rtpmap) = codec_to_sdp_media(track);

        sdp.push_str(&format!(
            "m={} 0 RTP/AVP {}\r\n",
            media_type, pt
        ));
        sdp.push_str(&format!(
            "a=rtpmap:{} {}\r\n",
            pt, rtpmap
        ));
        sdp.push_str(&format!("a=control:trackID={}\r\n", track.track_id));

        // 비디오 해상도 정보 (fmtp)
        if let Some(fmtp) = codec_fmtp(track) {
            sdp.push_str(&format!("a=fmtp:{} {}\r\n", pt, fmtp));
        }
    }

    sdp
}

/// SDP 문자열에서 TrackInfo 목록 파싱 (ANNOUNCE 수신 시)
pub fn parse(sdp: &str) -> anyhow::Result<Vec<TrackInfo>> {
    let mut tracks = Vec::new();
    let mut current_media: Option<MediaBlock> = None;

    for line in sdp.lines() {
        let line = line.trim_end_matches('\r');
        if line.is_empty() {
            continue;
        }

        if let Some(rest) = line.strip_prefix("m=") {
            // 이전 미디어 블록 완성
            if let Some(block) = current_media.take() {
                if let Some(track) = block.to_track_info() {
                    tracks.push(track);
                }
            }
            current_media = Some(MediaBlock::parse_m_line(rest)?);
        } else if let Some(rest) = line.strip_prefix("a=") {
            if let Some(block) = current_media.as_mut() {
                block.parse_attribute(rest);
            }
        }
    }

    // 마지막 블록
    if let Some(block) = current_media.take() {
        if let Some(track) = block.to_track_info() {
            tracks.push(track);
        }
    }

    Ok(tracks)
}

/// 코덱 → SDP 미디어 정보 (media_type, payload_type, rtpmap)
fn codec_to_sdp_media(track: &TrackInfo) -> (&str, u8, String) {
    match track.codec {
        CodecType::H264 => ("video", 96, format!("H264/{}", track.clock_rate)),
        CodecType::H265 => ("video", 97, format!("H265/{}", track.clock_rate)),
        CodecType::VP8 => ("video", 98, format!("VP8/{}", track.clock_rate)),
        CodecType::VP9 => ("video", 99, format!("VP9/{}", track.clock_rate)),
        CodecType::AV1 => ("video", 100, format!("AV1/{}", track.clock_rate)),
        CodecType::AAC => {
            let channels = track.channels.unwrap_or(2);
            ("audio", 97, format!("MPEG4-GENERIC/{}/{}", track.clock_rate, channels))
        }
        CodecType::Opus => {
            let channels = track.channels.unwrap_or(2);
            ("audio", 111, format!("opus/{}/{}", track.clock_rate, channels))
        }
        CodecType::MP3 => ("audio", 14, format!("MPA/{}", track.clock_rate)),
        CodecType::G711Alaw => ("audio", 8, format!("PCMA/{}", track.clock_rate)),
        CodecType::G711Ulaw => ("audio", 0, format!("PCMU/{}", track.clock_rate)),
    }
}

/// 코덱별 fmtp 파라미터 생성
fn codec_fmtp(track: &TrackInfo) -> Option<String> {
    match track.codec {
        CodecType::H264 => {
            // 기본 프로파일 (Baseline, level 3.1)
            Some("packetization-mode=1;profile-level-id=42e01f".to_string())
        }
        CodecType::AAC => {
            Some("streamtype=5;profile-level-id=1;mode=AAC-hbr;sizelength=13;indexlength=3;indexdeltalength=3".to_string())
        }
        _ => None,
    }
}

/// SDP m= 라인의 파싱 중간 상태
#[allow(dead_code)]
struct MediaBlock {
    media_type: String,
    payload_type: u8,
    codec: Option<CodecType>,
    clock_rate: u32,
    track_id: u8,
    width: Option<u32>,
    height: Option<u32>,
    channels: Option<u8>,
}

impl MediaBlock {
    fn parse_m_line(line: &str) -> anyhow::Result<Self> {
        // "video 0 RTP/AVP 96" or "audio 0 RTP/AVP 97"
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts.len() < 4 {
            bail!("malformed SDP m= line: {}", line);
        }

        let media_type = parts[0].to_string();
        let payload_type: u8 = parts[3]
            .parse()
            .context("invalid payload type in m= line")?;

        Ok(Self {
            media_type,
            payload_type,
            codec: None,
            clock_rate: 90000,
            track_id: 0,
            width: None,
            height: None,
            channels: None,
        })
    }

    fn parse_attribute(&mut self, attr: &str) {
        if let Some(rest) = attr.strip_prefix("rtpmap:") {
            // "96 H264/90000"
            if let Some(space_pos) = rest.find(' ') {
                let encoding = &rest[space_pos + 1..];
                let parts: Vec<&str> = encoding.split('/').collect();
                if !parts.is_empty() {
                    self.codec = parse_codec_name(parts[0]);
                    if parts.len() >= 2 {
                        if let Ok(rate) = parts[1].parse() {
                            self.clock_rate = rate;
                        }
                    }
                    if parts.len() >= 3 {
                        if let Ok(ch) = parts[2].parse() {
                            self.channels = Some(ch);
                        }
                    }
                }
            }
        } else if let Some(rest) = attr.strip_prefix("control:") {
            // "trackID=0"
            if let Some(id_str) = rest.strip_prefix("trackID=") {
                if let Ok(id) = id_str.parse() {
                    self.track_id = id;
                }
            }
        }
        // fmtp 등 추가 속성은 필요시 확장
    }

    fn to_track_info(&self) -> Option<TrackInfo> {
        let codec = self.codec.clone()?;
        let is_video = self.media_type == "video";
        Some(TrackInfo {
            track_id: self.track_id,
            codec,
            clock_rate: self.clock_rate,
            width: if is_video { self.width.or(Some(0)) } else { None },
            height: if is_video { self.height.or(Some(0)) } else { None },
            sample_rate: if !is_video {
                Some(self.clock_rate)
            } else {
                None
            },
            channels: self.channels,
            extra_data: None,
        })
    }
}

/// 코덱 이름 → CodecType
fn parse_codec_name(name: &str) -> Option<CodecType> {
    match name.to_uppercase().as_str() {
        "H264" => Some(CodecType::H264),
        "H265" | "HEVC" => Some(CodecType::H265),
        "VP8" => Some(CodecType::VP8),
        "VP9" => Some(CodecType::VP9),
        "AV1" => Some(CodecType::AV1),
        "MPEG4-GENERIC" => Some(CodecType::AAC),
        "OPUS" => Some(CodecType::Opus),
        "MPA" => Some(CodecType::MP3),
        "PCMA" => Some(CodecType::G711Alaw),
        "PCMU" => Some(CodecType::G711Ulaw),
        _ => None,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn h264_track() -> TrackInfo {
        TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }
    }

    fn aac_track() -> TrackInfo {
        TrackInfo {
            track_id: 1,
            codec: CodecType::AAC,
            clock_rate: 44100,
            width: None,
            height: None,
            sample_rate: Some(44100),
            channels: Some(2),
            extra_data: None,
        }
    }

    #[test]
    fn test_generate_video_only() {
        let sdp = generate("test-stream", &[h264_track()]);
        assert!(sdp.contains("v=0\r\n"));
        assert!(sdp.contains("s=test-stream\r\n"));
        assert!(sdp.contains("m=video 0 RTP/AVP 96\r\n"));
        assert!(sdp.contains("a=rtpmap:96 H264/90000\r\n"));
        assert!(sdp.contains("a=control:trackID=0\r\n"));
        assert!(sdp.contains("packetization-mode=1"));
    }

    #[test]
    fn test_generate_video_and_audio() {
        let sdp = generate("test", &[h264_track(), aac_track()]);
        assert!(sdp.contains("m=video"));
        assert!(sdp.contains("m=audio"));
        assert!(sdp.contains("MPEG4-GENERIC/44100/2"));
    }

    #[test]
    fn test_parse_roundtrip() {
        let tracks = vec![h264_track(), aac_track()];
        let sdp = generate("roundtrip-test", &tracks);
        let parsed = parse(&sdp).expect("parsing should succeed");

        assert_eq!(parsed.len(), 2);
        assert_eq!(parsed[0].codec, CodecType::H264);
        assert_eq!(parsed[0].track_id, 0);
        assert_eq!(parsed[0].clock_rate, 90000);
        assert_eq!(parsed[1].codec, CodecType::AAC);
        assert_eq!(parsed[1].track_id, 1);
        assert_eq!(parsed[1].clock_rate, 44100);
    }

    #[test]
    fn test_parse_minimal_sdp() {
        let sdp = "v=0\r\n\
                    o=- 0 0 IN IP4 0.0.0.0\r\n\
                    s=test\r\n\
                    m=video 0 RTP/AVP 96\r\n\
                    a=rtpmap:96 H264/90000\r\n\
                    a=control:trackID=0\r\n";
        let tracks = parse(sdp).expect("parse ok");
        assert_eq!(tracks.len(), 1);
        assert_eq!(tracks[0].codec, CodecType::H264);
    }

    #[test]
    fn test_parse_empty_sdp() {
        let tracks = parse("v=0\r\n").expect("parse ok");
        assert!(tracks.is_empty());
    }

    #[test]
    fn test_codec_name_parsing() {
        assert_eq!(parse_codec_name("H264"), Some(CodecType::H264));
        assert_eq!(parse_codec_name("h264"), Some(CodecType::H264));
        assert_eq!(parse_codec_name("HEVC"), Some(CodecType::H265));
        assert_eq!(parse_codec_name("OPUS"), Some(CodecType::Opus));
        assert_eq!(parse_codec_name("PCMA"), Some(CodecType::G711Alaw));
        assert_eq!(parse_codec_name("UNKNOWN"), None);
    }
}

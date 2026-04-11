//! RTSP 프로토콜 파서 및 타입 정의
//!
//! RFC 2326 (RTSP/1.0) 기반 요청/응답 파싱.

use std::collections::HashMap;
use std::fmt;

use anyhow::{bail, Context};
use bytes::BytesMut;

/// RTSP 메서드
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Method {
    Options,
    Describe,
    Announce,
    Setup,
    Play,
    Record,
    Teardown,
    GetParameter,
    Pause,
}

impl Method {
    /// 문자열에서 메서드 파싱
    pub fn parse(s: &str) -> anyhow::Result<Self> {
        match s {
            "OPTIONS" => Ok(Self::Options),
            "DESCRIBE" => Ok(Self::Describe),
            "ANNOUNCE" => Ok(Self::Announce),
            "SETUP" => Ok(Self::Setup),
            "PLAY" => Ok(Self::Play),
            "RECORD" => Ok(Self::Record),
            "TEARDOWN" => Ok(Self::Teardown),
            "GET_PARAMETER" => Ok(Self::GetParameter),
            "PAUSE" => Ok(Self::Pause),
            _ => bail!("unknown RTSP method: {}", s),
        }
    }
}

impl fmt::Display for Method {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::Options => "OPTIONS",
            Self::Describe => "DESCRIBE",
            Self::Announce => "ANNOUNCE",
            Self::Setup => "SETUP",
            Self::Play => "PLAY",
            Self::Record => "RECORD",
            Self::Teardown => "TEARDOWN",
            Self::GetParameter => "GET_PARAMETER",
            Self::Pause => "PAUSE",
        };
        f.write_str(s)
    }
}

/// RTSP 요청
#[derive(Clone, Debug)]
pub struct Request {
    pub method: Method,
    pub uri: String,
    pub version: String,
    pub headers: HashMap<String, String>,
    pub body: Option<String>,
}

impl Request {
    /// raw 바이트에서 RTSP 요청 파싱
    ///
    /// 완전한 요청이 아직 도착하지 않았으면 Ok(None) 반환.
    /// 파싱 성공 시 Ok(Some((request, consumed_bytes))) 반환.
    pub fn parse(buf: &BytesMut) -> anyhow::Result<Option<(Self, usize)>> {
        let data = std::str::from_utf8(buf).context("invalid UTF-8 in RTSP request")?;

        // 헤더 끝(\r\n\r\n)을 찾지 못하면 아직 불완전
        let header_end = match data.find("\r\n\r\n") {
            Some(pos) => pos,
            None => return Ok(None),
        };

        let header_section = &data[..header_end];
        let mut lines = header_section.lines();

        // Request-Line: METHOD URI RTSP/1.0
        let request_line = lines.next().context("empty RTSP request")?;
        let parts: Vec<&str> = request_line.splitn(3, ' ').collect();
        if parts.len() != 3 {
            bail!("malformed request line: {}", request_line);
        }

        let method = Method::parse(parts[0])?;
        let uri = parts[1].to_string();
        let version = parts[2].to_string();

        // Headers
        let mut headers = HashMap::new();
        for line in lines {
            if let Some((key, value)) = line.split_once(':') {
                headers.insert(key.trim().to_string(), value.trim().to_string());
            }
        }

        // Body (Content-Length 기반)
        let body_start = header_end + 4; // \r\n\r\n 이후
        let content_length: usize = headers
            .get("Content-Length")
            .and_then(|v| v.parse().ok())
            .unwrap_or(0);

        let total_len = body_start + content_length;
        if buf.len() < total_len {
            return Ok(None); // body가 아직 불완전
        }

        let body = if content_length > 0 {
            Some(data[body_start..total_len].to_string())
        } else {
            None
        };

        Ok(Some((
            Self {
                method,
                uri,
                version,
                headers,
                body,
            },
            total_len,
        )))
    }

    /// CSeq 헤더 값
    pub fn cseq(&self) -> Option<u32> {
        self.headers.get("CSeq").and_then(|v| v.parse().ok())
    }

    /// URI에서 경로 부분 추출 (rtsp://host:port/path → path)
    pub fn path(&self) -> &str {
        // rtsp://host:port/path/to/stream 에서 path 추출
        if let Some(rest) = self.uri.strip_prefix("rtsp://") {
            if let Some(slash_pos) = rest.find('/') {
                return &rest[slash_pos + 1..];
            }
        }
        // fallback: URI 전체를 path로 사용
        self.uri.trim_start_matches('/')
    }

    /// Transport 헤더 파싱
    pub fn transport(&self) -> Option<TransportHeader> {
        self.headers.get("Transport").map(|v| TransportHeader::parse(v))
    }

    /// Session 헤더 값
    pub fn session_id(&self) -> Option<&str> {
        self.headers.get("Session").map(|s| {
            // "session_id;timeout=60" 형식에서 session_id만 추출
            s.split(';').next().unwrap_or(s)
        })
    }
}

/// RTSP 응답
#[derive(Clone, Debug)]
pub struct Response {
    pub status_code: u16,
    pub reason: String,
    pub headers: HashMap<String, String>,
    pub body: Option<String>,
}

impl Response {
    /// 새 응답 생성
    pub fn new(status_code: u16, reason: &str) -> Self {
        Self {
            status_code,
            reason: reason.to_string(),
            headers: HashMap::new(),
            body: None,
        }
    }

    /// 200 OK 응답
    pub fn ok() -> Self {
        Self::new(200, "OK")
    }

    /// 404 Not Found 응답
    pub fn not_found() -> Self {
        Self::new(404, "Not Found")
    }

    /// 454 Session Not Found 응답
    pub fn session_not_found() -> Self {
        Self::new(454, "Session Not Found")
    }

    /// 401 Unauthorized 응답
    pub fn unauthorized() -> Self {
        Self::new(401, "Unauthorized")
    }

    /// 461 Unsupported Transport 응답
    pub fn unsupported_transport() -> Self {
        Self::new(461, "Unsupported Transport")
    }

    /// 헤더 추가
    pub fn with_header(mut self, key: &str, value: &str) -> Self {
        self.headers.insert(key.to_string(), value.to_string());
        self
    }

    /// CSeq 설정
    pub fn with_cseq(self, cseq: u32) -> Self {
        self.with_header("CSeq", &cseq.to_string())
    }

    /// Session 설정
    pub fn with_session(self, session_id: &str) -> Self {
        self.with_header("Session", session_id)
    }

    /// Body 설정
    pub fn with_body(mut self, content_type: &str, body: String) -> Self {
        self.headers
            .insert("Content-Type".to_string(), content_type.to_string());
        self.headers
            .insert("Content-Length".to_string(), body.len().to_string());
        self.body = Some(body);
        self
    }

    /// 와이어 포맷으로 직렬화
    pub fn serialize(&self) -> Vec<u8> {
        let mut buf = format!("RTSP/1.0 {} {}\r\n", self.status_code, self.reason);
        for (key, value) in &self.headers {
            buf.push_str(&format!("{}: {}\r\n", key, value));
        }
        buf.push_str("\r\n");
        if let Some(body) = &self.body {
            buf.push_str(body);
        }
        buf.into_bytes()
    }
}

/// Transport 헤더 파싱 결과
#[derive(Clone, Debug)]
pub struct TransportHeader {
    pub protocol: String,
    pub unicast: bool,
    pub interleaved: Option<(u8, u8)>,
    pub client_port: Option<(u16, u16)>,
    pub server_port: Option<(u16, u16)>,
    pub mode: Option<String>,
}

impl TransportHeader {
    /// Transport 헤더 문자열 파싱
    pub fn parse(value: &str) -> Self {
        let mut header = Self {
            protocol: String::new(),
            unicast: true,
            interleaved: None,
            client_port: None,
            server_port: None,
            mode: None,
        };

        for (i, part) in value.split(';').enumerate() {
            let part = part.trim();
            if i == 0 {
                header.protocol = part.to_string();
                continue;
            }
            if part == "unicast" {
                header.unicast = true;
            } else if part == "multicast" {
                header.unicast = false;
            } else if let Some(val) = part.strip_prefix("interleaved=") {
                if let Some((a, b)) = Self::parse_range(val) {
                    header.interleaved = Some((a as u8, b as u8));
                }
            } else if let Some(val) = part.strip_prefix("client_port=") {
                if let Some((a, b)) = Self::parse_range(val) {
                    header.client_port = Some((a as u16, b as u16));
                }
            } else if let Some(val) = part.strip_prefix("server_port=") {
                if let Some((a, b)) = Self::parse_range(val) {
                    header.server_port = Some((a as u16, b as u16));
                }
            } else if let Some(val) = part.strip_prefix("mode=") {
                header.mode = Some(val.trim_matches('"').to_string());
            }
        }

        header
    }

    fn parse_range(s: &str) -> Option<(u32, u32)> {
        let parts: Vec<&str> = s.split('-').collect();
        if parts.len() == 2 {
            let a = parts[0].parse().ok()?;
            let b = parts[1].parse().ok()?;
            Some((a, b))
        } else if parts.len() == 1 {
            let a = parts[0].parse().ok()?;
            Some((a, a + 1))
        } else {
            None
        }
    }

    /// Transport 응답 헤더 직렬화 (interleaved TCP)
    pub fn serialize_interleaved(channel_base: u8) -> String {
        format!(
            "RTP/AVP/TCP;unicast;interleaved={}-{}",
            channel_base,
            channel_base + 1
        )
    }

    /// Transport 응답 헤더 직렬화 (UDP unicast)
    pub fn serialize_udp(
        client_rtp_port: u16,
        client_rtcp_port: u16,
        server_rtp_port: u16,
        server_rtcp_port: u16,
    ) -> String {
        format!(
            "RTP/AVP;unicast;client_port={}-{};server_port={}-{}",
            client_rtp_port, client_rtcp_port, server_rtp_port, server_rtcp_port
        )
    }
}

/// Interleaved (TCP) RTP 프레임
///
/// `$` + channel(1) + length(2) + data(length)
#[derive(Clone, Debug)]
pub struct InterleavedFrame {
    pub channel: u8,
    pub payload: bytes::Bytes,
}

impl InterleavedFrame {
    /// 바이트 버퍼에서 interleaved 프레임 파싱
    ///
    /// 불완전하면 Ok(None), 성공 시 Ok(Some((frame, consumed)))
    pub fn parse(buf: &BytesMut) -> anyhow::Result<Option<(Self, usize)>> {
        if buf.len() < 4 {
            return Ok(None);
        }
        if buf[0] != b'$' {
            bail!("not an interleaved frame (expected '$')");
        }
        let channel = buf[1];
        let length = u16::from_be_bytes([buf[2], buf[3]]) as usize;
        let total = 4 + length;
        if buf.len() < total {
            return Ok(None);
        }
        let payload = bytes::Bytes::copy_from_slice(&buf[4..total]);
        Ok(Some((Self { channel, payload }, total)))
    }

    /// 와이어 포맷으로 직렬화
    pub fn serialize(&self) -> Vec<u8> {
        let len = self.payload.len() as u16;
        let mut buf = Vec::with_capacity(4 + self.payload.len());
        buf.push(b'$');
        buf.push(self.channel);
        buf.extend_from_slice(&len.to_be_bytes());
        buf.extend_from_slice(&self.payload);
        buf
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_method_parse() {
        assert_eq!(Method::parse("OPTIONS").ok(), Some(Method::Options));
        assert_eq!(Method::parse("DESCRIBE").ok(), Some(Method::Describe));
        assert_eq!(Method::parse("SETUP").ok(), Some(Method::Setup));
        assert_eq!(Method::parse("PLAY").ok(), Some(Method::Play));
        assert_eq!(Method::parse("ANNOUNCE").ok(), Some(Method::Announce));
        assert_eq!(Method::parse("RECORD").ok(), Some(Method::Record));
        assert_eq!(Method::parse("TEARDOWN").ok(), Some(Method::Teardown));
        assert!(Method::parse("INVALID").is_err());
    }

    #[test]
    fn test_method_display() {
        assert_eq!(Method::Options.to_string(), "OPTIONS");
        assert_eq!(Method::Describe.to_string(), "DESCRIBE");
    }

    #[test]
    fn test_request_parse_options() {
        let raw = b"OPTIONS rtsp://localhost:8554/test RTSP/1.0\r\nCSeq: 1\r\n\r\n";
        let buf = BytesMut::from(&raw[..]);
        let result = Request::parse(&buf).expect("parse should succeed");
        let (req, consumed) = result.expect("should have complete request");

        assert_eq!(req.method, Method::Options);
        assert_eq!(req.uri, "rtsp://localhost:8554/test");
        assert_eq!(req.version, "RTSP/1.0");
        assert_eq!(req.cseq(), Some(1));
        assert_eq!(consumed, raw.len());
    }

    #[test]
    fn test_request_parse_with_body() {
        let body = "v=0\r\no=- 0 0 IN IP4 127.0.0.1\r\n";
        let raw = format!(
            "ANNOUNCE rtsp://localhost:8554/test RTSP/1.0\r\n\
             CSeq: 2\r\n\
             Content-Type: application/sdp\r\n\
             Content-Length: {}\r\n\
             \r\n\
             {}",
            body.len(),
            body
        );
        let buf = BytesMut::from(raw.as_bytes());
        let result = Request::parse(&buf).expect("parse should succeed");
        let (req, _) = result.expect("should have complete request");

        assert_eq!(req.method, Method::Announce);
        assert_eq!(req.body.as_deref(), Some(body));
    }

    #[test]
    fn test_request_parse_incomplete() {
        let raw = b"OPTIONS rtsp://localhost:8554/test RTSP/1.0\r\nCSeq: 1\r\n";
        let buf = BytesMut::from(&raw[..]);
        let result = Request::parse(&buf).expect("parse should succeed");
        assert!(result.is_none(), "incomplete request should return None");
    }

    #[test]
    fn test_request_path_extraction() {
        let raw = b"DESCRIBE rtsp://192.168.1.1:8554/cam/front RTSP/1.0\r\nCSeq: 1\r\n\r\n";
        let buf = BytesMut::from(&raw[..]);
        let (req, _) = Request::parse(&buf).expect("ok").expect("complete");
        assert_eq!(req.path(), "cam/front");
    }

    #[test]
    fn test_response_serialize() {
        let resp = Response::ok()
            .with_cseq(1)
            .with_header("Public", "OPTIONS, DESCRIBE, SETUP, PLAY, TEARDOWN");
        let bytes = resp.serialize();
        let s = String::from_utf8(bytes).expect("valid utf-8");
        assert!(s.starts_with("RTSP/1.0 200 OK\r\n"));
        assert!(s.contains("CSeq: 1\r\n"));
        assert!(s.ends_with("\r\n"));
    }

    #[test]
    fn test_response_with_body() {
        let body = "v=0\r\n".to_string();
        let resp = Response::ok()
            .with_cseq(2)
            .with_body("application/sdp", body.clone());
        let bytes = resp.serialize();
        let s = String::from_utf8(bytes).expect("valid utf-8");
        assert!(s.contains("Content-Type: application/sdp"));
        assert!(s.contains(&format!("Content-Length: {}", body.len())));
        assert!(s.ends_with(&body));
    }

    #[test]
    fn test_transport_header_parse_interleaved() {
        let t = TransportHeader::parse("RTP/AVP/TCP;unicast;interleaved=0-1");
        assert_eq!(t.protocol, "RTP/AVP/TCP");
        assert!(t.unicast);
        assert_eq!(t.interleaved, Some((0, 1)));
    }

    #[test]
    fn test_transport_header_parse_udp() {
        let t = TransportHeader::parse("RTP/AVP;unicast;client_port=5000-5001");
        assert_eq!(t.protocol, "RTP/AVP");
        assert!(t.unicast);
        assert_eq!(t.client_port, Some((5000, 5001)));
    }

    #[test]
    fn test_transport_header_with_mode() {
        let t = TransportHeader::parse("RTP/AVP/TCP;unicast;interleaved=0-1;mode=\"record\"");
        assert_eq!(t.mode.as_deref(), Some("record"));
    }

    #[test]
    fn test_interleaved_frame_parse() {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&[b'$', 0, 0, 4, 1, 2, 3, 4]);
        let result = InterleavedFrame::parse(&buf).expect("ok");
        let (frame, consumed) = result.expect("complete");
        assert_eq!(frame.channel, 0);
        assert_eq!(frame.payload.as_ref(), &[1, 2, 3, 4]);
        assert_eq!(consumed, 8);
    }

    #[test]
    fn test_interleaved_frame_incomplete() {
        let buf = BytesMut::from(&[b'$', 0, 0, 10, 1, 2][..]);
        let result = InterleavedFrame::parse(&buf).expect("ok");
        assert!(result.is_none());
    }

    #[test]
    fn test_interleaved_frame_roundtrip() {
        let frame = InterleavedFrame {
            channel: 2,
            payload: bytes::Bytes::from_static(&[0xAA, 0xBB, 0xCC]),
        };
        let serialized = frame.serialize();
        let buf = BytesMut::from(&serialized[..]);
        let (parsed, _) = InterleavedFrame::parse(&buf).expect("ok").expect("complete");
        assert_eq!(parsed.channel, frame.channel);
        assert_eq!(parsed.payload, frame.payload);
    }
}

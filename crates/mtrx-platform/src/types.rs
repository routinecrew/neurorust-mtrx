//! Shared types for platform integrations (casti + YouTube Live).

use serde::{Deserialize, Serialize};

/// Channel info from casti (without credentials).
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CastiChannel {
    /// Channel ID.
    pub id: u32,
    /// Channel type (e.g., "youtube", "twitch").
    pub channel_type: String,
    /// Channel-specific settings.
    pub settings: serde_json::Value,
    /// Whether the channel is active.
    pub is_active: bool,
}

/// Decrypted channel credentials from casti.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ChannelCredentials {
    /// Channel ID.
    pub id: u32,
    /// Channel type (e.g., "youtube", "twitch").
    pub channel_type: String,
    /// OAuth tokens for the channel.
    pub credentials: OAuthTokens,
    /// Channel-specific settings.
    pub settings: serde_json::Value,
    /// Whether the channel is active.
    pub is_active: bool,
}

/// OAuth tokens.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct OAuthTokens {
    /// OAuth access token.
    pub access_token: String,
    /// OAuth refresh token.
    pub refresh_token: String,
    /// Token expiration timestamp (ISO 8601).
    pub expires_at: Option<String>,
}

/// YouTube Live broadcast + stream info.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct LiveStreamInfo {
    /// YouTube broadcast ID.
    pub broadcast_id: String,
    /// YouTube stream ID.
    pub stream_id: String,
    /// RTMP ingest URL (e.g., "rtmp://a.rtmp.youtube.com/live2").
    pub rtmp_url: String,
    /// Stream key (secret).
    pub stream_key: String,
    /// Full RTMP URL for relay (`rtmp_url + "/" + stream_key`).
    pub full_rtmp_url: String,
    /// YouTube watch URL (e.g., "https://youtube.com/watch?v={id}").
    pub watch_url: String,
}

/// YouTube stream health status.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct StreamHealthStatus {
    /// Stream status (e.g., "active", "ready", "inactive").
    pub stream_status: String,
    /// Health status description, if available.
    pub health_status: Option<String>,
}

/// Request to start a casti-integrated live session.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CastiLiveRequest {
    /// Base URL for the casti service.
    pub casti_base_url: String,
    /// API key for casti internal endpoints.
    pub casti_api_key: String,
    /// Tenant ID for multi-tenant isolation.
    pub tenant_id: u32,
    /// Source language code (e.g., "ko", "en").
    pub source_language: String,
    /// API key for STT service.
    pub stt_api_key: String,
    /// API key for translation service.
    pub translate_api_key: String,
    /// Translation backend ("deepl" or "openai").
    #[serde(default = "default_translate_backend")]
    pub translate_backend: String,
    /// API key for TTS service (not required for edge_tts).
    #[serde(default)]
    pub tts_api_key: String,
    /// TTS backend: "edge_tts" (free, via casti) or "openai" (paid).
    #[serde(default = "default_tts_backend")]
    pub tts_backend: String,
    /// TTS API URL. For edge_tts: casti video-generator URL (e.g., "http://localhost:8001").
    pub tts_api_url: Option<String>,
    /// Audio segment duration in seconds.
    #[serde(default = "default_segment_duration")]
    pub segment_duration_secs: u32,
    /// Per-language target configurations.
    pub targets: Vec<CastiLiveTarget>,
}

fn default_translate_backend() -> String {
    "deepl".to_string()
}

fn default_tts_backend() -> String {
    "edge_tts".to_string()
}

fn default_segment_duration() -> u32 {
    5
}

/// Per-language target with casti channel reference.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CastiLiveTarget {
    /// Target language code (e.g., "en", "ja").
    pub language: String,
    /// Casti channel ID to use for this target.
    pub channel_id: u32,
    /// TTS voice identifier.
    pub tts_voice: Option<String>,
    /// Title for the live broadcast.
    #[serde(default = "default_broadcast_title")]
    pub broadcast_title: String,
    /// Privacy setting for the broadcast ("public", "unlisted", "private").
    #[serde(default = "default_privacy")]
    pub broadcast_privacy: String,
}

fn default_broadcast_title() -> String {
    "Live Stream".to_string()
}

fn default_privacy() -> String {
    "unlisted".to_string()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn casti_live_request_roundtrip() {
        let req = CastiLiveRequest {
            casti_base_url: "http://localhost:4000".to_string(),
            casti_api_key: "key-123".to_string(),
            tenant_id: 1,
            source_language: "ko".to_string(),
            stt_api_key: "stt-key".to_string(),
            translate_api_key: "tr-key".to_string(),
            translate_backend: "deepl".to_string(),
            tts_api_key: String::new(),
            tts_backend: "edge_tts".to_string(),
            tts_api_url: Some("http://localhost:8001".to_string()),
            segment_duration_secs: 5,
            targets: vec![CastiLiveTarget {
                language: "en".to_string(),
                channel_id: 10,
                tts_voice: Some("alloy".to_string()),
                broadcast_title: "My Stream".to_string(),
                broadcast_privacy: "public".to_string(),
            }],
        };

        let json = serde_json::to_string(&req).expect("should serialize");
        let parsed: CastiLiveRequest =
            serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(parsed.tenant_id, 1);
        assert_eq!(parsed.targets.len(), 1);
        assert_eq!(parsed.targets[0].language, "en");
        assert_eq!(parsed.targets[0].channel_id, 10);
    }

    #[test]
    fn casti_live_request_defaults() {
        let json = r#"{
            "casti_base_url": "http://localhost:4000",
            "casti_api_key": "key",
            "tenant_id": 1,
            "source_language": "ko",
            "stt_api_key": "stt",
            "translate_api_key": "tr",
            "tts_api_key": "tts",
            "targets": [
                {
                    "language": "ja",
                    "channel_id": 5
                }
            ]
        }"#;

        let parsed: CastiLiveRequest =
            serde_json::from_str(json).expect("should parse with defaults");
        assert_eq!(parsed.translate_backend, "deepl");
        assert_eq!(parsed.segment_duration_secs, 5);
        assert_eq!(parsed.targets[0].broadcast_title, "Live Stream");
        assert_eq!(parsed.targets[0].broadcast_privacy, "unlisted");
        assert!(parsed.targets[0].tts_voice.is_none());
    }

    #[test]
    fn oauth_tokens_camel_case() {
        let json = r#"{
            "accessToken": "ya29.xxx",
            "refreshToken": "1//yyy",
            "expiresAt": null
        }"#;

        let tokens: OAuthTokens = serde_json::from_str(json).expect("should parse camelCase");
        assert_eq!(tokens.access_token, "ya29.xxx");
        assert_eq!(tokens.refresh_token, "1//yyy");
        assert!(tokens.expires_at.is_none());
    }

    #[test]
    fn casti_channel_serialization() {
        let ch = CastiChannel {
            id: 42,
            channel_type: "youtube".to_string(),
            settings: serde_json::json!({"resolution": "1080p"}),
            is_active: true,
        };

        let json = serde_json::to_string(&ch).expect("should serialize");
        // Verify camelCase serialization
        assert!(json.contains("channelType"));
        assert!(json.contains("isActive"));
        let parsed: CastiChannel = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(parsed.id, 42);
        assert_eq!(parsed.channel_type, "youtube");
        assert_eq!(parsed.settings["resolution"], "1080p");
        assert!(parsed.is_active);
    }

    #[test]
    fn casti_channel_from_casti_response() {
        // Simulate actual casti API response format
        let json = r#"{
            "id": 1,
            "projectId": 10,
            "channelType": "youtube",
            "settings": {"resolution": "1080p"},
            "isActive": true,
            "lastVerifiedAt": "2026-01-01T00:00:00Z"
        }"#;

        let parsed: CastiChannel = serde_json::from_str(json).expect("should parse casti response");
        assert_eq!(parsed.id, 1);
        assert_eq!(parsed.channel_type, "youtube");
        assert!(parsed.is_active);
    }

    #[test]
    fn stream_health_status_none_health() {
        let status = StreamHealthStatus {
            stream_status: "inactive".to_string(),
            health_status: None,
        };

        let json = serde_json::to_string(&status).expect("should serialize");
        let parsed: StreamHealthStatus =
            serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(parsed.stream_status, "inactive");
        assert!(parsed.health_status.is_none());
    }
}

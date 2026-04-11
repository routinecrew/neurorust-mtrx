//! TTS Client — Text-to-Speech via OpenAI TTS API or edge-tts (via casti).
//!
//! Converts translated text into audio using OpenAI's TTS API,
//! or casti's edge-tts internal endpoint (free, no API key required).

use anyhow::{Context, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

/// TTS backend selection.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TtsBackend {
    /// OpenAI TTS API (paid, requires api_key).
    Openai,
    /// Edge TTS via casti video-generator (free, no API key).
    /// Requires `api_url` pointing to casti's internal TTS endpoint.
    EdgeTts,
}

/// TTS configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TtsConfig {
    pub backend: TtsBackend,
    /// API key for the TTS service (not required for edge_tts).
    #[serde(default)]
    pub api_key: String,
    /// API endpoint override.
    /// For edge_tts: casti video-generator URL (e.g., "http://localhost:8001")
    pub api_url: Option<String>,
    /// TTS model. Default: "tts-1" (ignored for edge_tts)
    #[serde(default = "default_tts_model")]
    pub model: String,
    /// Voice selection.
    /// For openai: "alloy", "echo", "fable", "onyx", "nova", "shimmer"
    /// For edge_tts: "en-US-JennyNeural", "ja-JP-NanamiNeural", etc.
    #[serde(default = "default_tts_voice")]
    pub voice: String,
    /// Output audio format. Default: "aac" (edge_tts always returns "mp3")
    #[serde(default = "default_tts_format")]
    pub response_format: String,
    /// Speech speed (0.25 to 4.0). Default: 1.0
    #[serde(default = "default_tts_speed")]
    pub speed: f32,
    /// Request timeout in seconds.
    #[serde(default = "default_tts_timeout")]
    pub timeout_secs: u64,
}

fn default_tts_model() -> String {
    "tts-1".to_string()
}

fn default_tts_voice() -> String {
    "alloy".to_string()
}

fn default_tts_format() -> String {
    "aac".to_string()
}

fn default_tts_speed() -> f32 {
    1.0
}

fn default_tts_timeout() -> u64 {
    30
}

/// A generated speech audio result.
#[derive(Clone, Debug)]
pub struct SpeechAudio {
    /// Audio data (format depends on config).
    pub data: Bytes,
    /// The text that was spoken.
    pub text: String,
    /// Language of the speech.
    pub language: String,
    /// Segment index from STT.
    pub segment_index: u64,
    /// Audio format (e.g., "aac", "mp3", "opus").
    pub format: String,
    /// Source segment's PTS in milliseconds for timing alignment.
    /// When present, used instead of wall-clock time to synchronize
    /// TTS audio with the source stream.
    pub source_pts_ms: Option<u64>,
}

/// Client for text-to-speech conversion.
pub struct TtsClient {
    config: TtsConfig,
    http: reqwest::Client,
}

impl TtsClient {
    /// Create a new TTS client.
    pub fn new(config: TtsConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(config.timeout_secs))
            .build()
            .expect("failed to build HTTP client");

        Self { config, http }
    }

    /// Synthesize speech from text.
    ///
    /// If `voice_override` is provided, it takes precedence over the default
    /// voice in `self.config.voice`. This allows per-language voice selection.
    pub async fn synthesize(
        &self,
        text: &str,
        language: &str,
        segment_index: u64,
        voice_override: Option<&str>,
    ) -> Result<SpeechAudio> {
        match self.config.backend {
            TtsBackend::Openai => {
                self.synthesize_openai(text, language, segment_index, voice_override)
                    .await
            }
            TtsBackend::EdgeTts => {
                self.synthesize_edge_tts(text, language, segment_index, voice_override)
                    .await
            }
        }
    }

    /// Synthesize via OpenAI TTS API.
    async fn synthesize_openai(
        &self,
        text: &str,
        language: &str,
        segment_index: u64,
        voice_override: Option<&str>,
    ) -> Result<SpeechAudio> {
        let api_url = self
            .config
            .api_url
            .as_deref()
            .unwrap_or("https://api.openai.com/v1/audio/speech");

        let voice = voice_override.unwrap_or(&self.config.voice);

        let body = serde_json::json!({
            "model": self.config.model,
            "input": text,
            "voice": voice,
            "response_format": self.config.response_format,
            "speed": self.config.speed,
        });

        let response = self
            .http
            .post(api_url)
            .header("Authorization", format!("Bearer {}", self.config.api_key))
            .json(&body)
            .send()
            .await
            .context("TTS API request failed")?;

        if !response.status().is_success() {
            let status = response.status();
            let err_body = response.text().await.unwrap_or_default();
            anyhow::bail!("TTS API error {status}: {err_body}");
        }

        let audio_bytes = response
            .bytes()
            .await
            .context("failed to read TTS response body")?;

        tracing::debug!(
            segment = segment_index,
            text_len = text.len(),
            audio_bytes = audio_bytes.len(),
            "TTS synthesis complete (openai)"
        );

        Ok(SpeechAudio {
            data: audio_bytes,
            text: text.to_string(),
            language: language.to_string(),
            segment_index,
            format: self.config.response_format.clone(),
            source_pts_ms: None,
        })
    }

    /// Synthesize via casti's edge-tts internal endpoint.
    ///
    /// Calls `POST {api_url}/internal/tts/synthesize` which returns raw MP3 bytes.
    /// Free, no API key required.
    async fn synthesize_edge_tts(
        &self,
        text: &str,
        language: &str,
        segment_index: u64,
        voice_override: Option<&str>,
    ) -> Result<SpeechAudio> {
        let base_url = self
            .config
            .api_url
            .as_deref()
            .unwrap_or("http://localhost:8001");

        let url = format!(
            "{}/internal/tts/synthesize",
            base_url.trim_end_matches('/')
        );

        let voice = voice_override.unwrap_or(&self.config.voice);

        let body = serde_json::json!({
            "text": text,
            "voice": voice,
            "language": language,
            "speed": self.config.speed,
        });

        let response = self
            .http
            .post(&url)
            .json(&body)
            .send()
            .await
            .context("edge-tts request failed")?;

        if !response.status().is_success() {
            let status = response.status();
            let err_body = response.text().await.unwrap_or_default();
            anyhow::bail!("edge-tts error {status}: {err_body}");
        }

        let audio_bytes = response
            .bytes()
            .await
            .context("failed to read edge-tts response body")?;

        tracing::debug!(
            segment = segment_index,
            text_len = text.len(),
            audio_bytes = audio_bytes.len(),
            "TTS synthesis complete (edge-tts)"
        );

        Ok(SpeechAudio {
            data: audio_bytes,
            text: text.to_string(),
            language: language.to_string(),
            segment_index,
            format: "mp3".to_string(),
            source_pts_ms: None,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_tts_config_defaults() {
        let config = TtsConfig {
            backend: TtsBackend::Openai,
            api_key: "test".to_string(),
            api_url: None,
            model: default_tts_model(),
            voice: default_tts_voice(),
            response_format: default_tts_format(),
            speed: default_tts_speed(),
            timeout_secs: default_tts_timeout(),
        };
        assert_eq!(config.model, "tts-1");
        assert_eq!(config.voice, "alloy");
        assert_eq!(config.response_format, "aac");
        assert!((config.speed - 1.0).abs() < f32::EPSILON);
    }

    #[test]
    fn test_speech_audio_creation() {
        let audio = SpeechAudio {
            data: Bytes::from(vec![0u8; 512]),
            text: "Hello".to_string(),
            language: "en".to_string(),
            segment_index: 0,
            format: "aac".to_string(),
            source_pts_ms: None,
        };
        assert_eq!(audio.data.len(), 512);
        assert_eq!(audio.language, "en");
    }

    #[test]
    fn test_tts_backend_serialization() {
        let backend = TtsBackend::Openai;
        let json = serde_json::to_string(&backend).unwrap();
        assert_eq!(json, "\"openai\"");

        let edge = TtsBackend::EdgeTts;
        let json = serde_json::to_string(&edge).unwrap();
        assert_eq!(json, "\"edge_tts\"");
    }

    #[test]
    fn test_tts_backend_deserialization() {
        let openai: TtsBackend = serde_json::from_str("\"openai\"").unwrap();
        assert!(matches!(openai, TtsBackend::Openai));

        let edge: TtsBackend = serde_json::from_str("\"edge_tts\"").unwrap();
        assert!(matches!(edge, TtsBackend::EdgeTts));
    }

    #[test]
    fn test_tts_config_serialization() {
        let config = TtsConfig {
            backend: TtsBackend::Openai,
            api_key: "sk-test".to_string(),
            api_url: None,
            model: "tts-1-hd".to_string(),
            voice: "nova".to_string(),
            response_format: "mp3".to_string(),
            speed: 1.2,
            timeout_secs: 15,
        };
        let json = serde_json::to_string(&config).unwrap();
        assert!(json.contains("\"voice\":\"nova\""));
        assert!(json.contains("\"model\":\"tts-1-hd\""));
    }

    #[test]
    fn test_edge_tts_config() {
        let config = TtsConfig {
            backend: TtsBackend::EdgeTts,
            api_key: String::new(),
            api_url: Some("http://localhost:8001".to_string()),
            model: String::new(),
            voice: "en-US-JennyNeural".to_string(),
            response_format: "mp3".to_string(),
            speed: 1.0,
            timeout_secs: 30,
        };
        assert!(matches!(config.backend, TtsBackend::EdgeTts));
        assert_eq!(config.voice, "en-US-JennyNeural");
        assert!(config.api_key.is_empty());
    }

    #[test]
    fn test_edge_tts_yaml_config() {
        let yaml = r#"
backend: edge_tts
api_url: "http://localhost:8001"
voice: "ja-JP-NanamiNeural"
"#;
        let config: TtsConfig = serde_yaml::from_str(yaml).unwrap();
        assert!(matches!(config.backend, TtsBackend::EdgeTts));
        assert_eq!(config.voice, "ja-JP-NanamiNeural");
        assert_eq!(config.api_url.as_deref(), Some("http://localhost:8001"));
        // defaults
        assert!((config.speed - 1.0).abs() < f32::EPSILON);
        assert_eq!(config.timeout_secs, 30);
    }
}

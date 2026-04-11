//! STT Client — Speech-to-Text via OpenAI Whisper API.
//!
//! Sends audio segments to the Whisper API and returns transcriptions.
//! Supports configurable API endpoints for OpenAI, local Whisper, or
//! other OpenAI-compatible STT services.

use anyhow::{Context, Result};
use bytes::Bytes;
use serde::{Deserialize, Serialize};

use crate::audio_extractor::AudioSegment;

/// STT backend configuration.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SttConfig {
    /// API endpoint URL. Default: OpenAI.
    #[serde(default = "default_stt_url")]
    pub api_url: String,
    /// API key for authentication.
    pub api_key: String,
    /// Whisper model to use. Default: "whisper-1".
    #[serde(default = "default_stt_model")]
    pub model: String,
    /// Source language hint (ISO 639-1). e.g., "ko", "en", "ja".
    pub language: Option<String>,
    /// Response format. Default: "json".
    #[serde(default = "default_stt_format")]
    pub response_format: String,
    /// Request timeout in seconds.
    #[serde(default = "default_stt_timeout")]
    pub timeout_secs: u64,
}

fn default_stt_url() -> String {
    "https://api.openai.com/v1/audio/transcriptions".to_string()
}

fn default_stt_model() -> String {
    "whisper-1".to_string()
}

fn default_stt_format() -> String {
    "verbose_json".to_string()
}

fn default_stt_timeout() -> u64 {
    30
}

/// A transcription result from the STT engine.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct Transcription {
    /// The transcribed text.
    pub text: String,
    /// Detected language (ISO 639-1).
    pub language: Option<String>,
    /// Transcription duration in milliseconds.
    pub duration_ms: Option<u64>,
    /// Segment index this transcription corresponds to.
    pub segment_index: u64,
    /// Individual word/segment timestamps (if available).
    #[serde(default)]
    pub segments: Vec<TranscriptionSegment>,
}

/// A timed segment within a transcription.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct TranscriptionSegment {
    pub start: f64,
    pub end: f64,
    pub text: String,
}

/// Whisper API verbose_json response.
#[derive(Deserialize)]
struct WhisperVerboseResponse {
    text: String,
    language: Option<String>,
    duration: Option<f64>,
    #[serde(default)]
    segments: Vec<WhisperSegment>,
}

#[derive(Deserialize)]
struct WhisperSegment {
    start: f64,
    end: f64,
    text: String,
}

/// Whisper API simple json response.
#[derive(Deserialize)]
struct WhisperSimpleResponse {
    text: String,
}

/// Client for sending audio to a Whisper-compatible STT API.
pub struct SttClient {
    config: SttConfig,
    http: reqwest::Client,
}

impl SttClient {
    /// Create a new STT client.
    pub fn new(config: SttConfig) -> Self {
        let http = reqwest::Client::builder()
            .timeout(std::time::Duration::from_secs(config.timeout_secs))
            .build()
            .expect("failed to build HTTP client");

        Self { config, http }
    }

    /// Transcribe an audio segment.
    pub async fn transcribe(&self, segment: &AudioSegment) -> Result<Transcription> {
        let form = self.build_multipart_form(&segment.data).await?;

        let response = self
            .http
            .post(&self.config.api_url)
            .header("Authorization", format!("Bearer {}", self.config.api_key))
            .multipart(form)
            .send()
            .await
            .context("STT API request failed")?;

        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("STT API error {status}: {body}");
        }

        let transcription = if self.config.response_format == "verbose_json" {
            let resp: WhisperVerboseResponse = response
                .json()
                .await
                .context("failed to parse STT verbose response")?;

            Transcription {
                text: resp.text,
                language: resp.language,
                duration_ms: resp.duration.map(|d| (d * 1000.0) as u64),
                segment_index: segment.index,
                segments: resp
                    .segments
                    .into_iter()
                    .map(|s| TranscriptionSegment {
                        start: s.start,
                        end: s.end,
                        text: s.text,
                    })
                    .collect(),
            }
        } else {
            let resp: WhisperSimpleResponse = response
                .json()
                .await
                .context("failed to parse STT response")?;

            Transcription {
                text: resp.text,
                language: self.config.language.clone(),
                duration_ms: Some(segment.duration_ms),
                segment_index: segment.index,
                segments: vec![],
            }
        };

        tracing::debug!(
            segment = segment.index,
            text_len = transcription.text.len(),
            lang = ?transcription.language,
            "transcription complete"
        );

        Ok(transcription)
    }

    /// Build the multipart form for the Whisper API.
    async fn build_multipart_form(&self, audio_data: &Bytes) -> Result<reqwest::multipart::Form> {
        let file_part = reqwest::multipart::Part::bytes(audio_data.to_vec())
            .file_name("audio.aac")
            .mime_str("audio/aac")
            .context("failed to set MIME type")?;

        let mut form = reqwest::multipart::Form::new()
            .part("file", file_part)
            .text("model", self.config.model.clone())
            .text("response_format", self.config.response_format.clone());

        if let Some(ref lang) = self.config.language {
            form = form.text("language", lang.clone());
        }

        Ok(form)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_stt_config_defaults() {
        let config = SttConfig {
            api_url: default_stt_url(),
            api_key: "test-key".to_string(),
            model: default_stt_model(),
            language: Some("ko".to_string()),
            response_format: default_stt_format(),
            timeout_secs: default_stt_timeout(),
        };
        assert_eq!(config.model, "whisper-1");
        assert!(config.api_url.contains("openai.com"));
    }

    #[test]
    fn test_transcription_serialization() {
        let t = Transcription {
            text: "hello world".to_string(),
            language: Some("en".to_string()),
            duration_ms: Some(5000),
            segment_index: 0,
            segments: vec![TranscriptionSegment {
                start: 0.0,
                end: 1.5,
                text: "hello world".to_string(),
            }],
        };
        let json = serde_json::to_string(&t).unwrap();
        assert!(json.contains("hello world"));
        assert!(json.contains("\"language\":\"en\""));
    }

    #[test]
    fn test_whisper_response_parsing() {
        let json = r#"{"text": "안녕하세요", "language": "ko", "duration": 5.2, "segments": [{"start": 0.0, "end": 2.1, "text": "안녕하세요"}]}"#;
        let resp: WhisperVerboseResponse = serde_json::from_str(json).unwrap();
        assert_eq!(resp.text, "안녕하세요");
        assert_eq!(resp.language, Some("ko".to_string()));
        assert_eq!(resp.segments.len(), 1);
    }
}

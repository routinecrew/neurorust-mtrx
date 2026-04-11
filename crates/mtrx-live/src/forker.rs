//! StreamForker — creates per-language streams from a source.
//!
//! Subscribes to a source stream and republishes to language-specific
//! paths: `{source_path}-{lang}`. Each forked stream contains:
//! - Original video (zero-copy pass-through)
//! - Original audio (pass-through) or TTS audio (when available)
//!
//! Subtitles are managed separately via SubtitleBuffer and served
//! through the API (WebSocket/SSE).

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::{mpsc, watch};

use mtrx_core::contracts::{
    CodecType, MediaUnit, PathRegistry, StreamSender,
};

use crate::subtitle::{SubtitleBuffer, SubtitleCue};
use crate::tts::SpeechAudio;
use crate::translate::Translation;

/// How to handle audio in forked (translated) streams.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AudioMode {
    /// Pass through original audio on track_id=1 (no TTS).
    Original,
    /// Replace original audio with TTS on track_id=1.
    /// Original audio is suppressed; TTS becomes the primary audio track.
    #[default]
    ReplaceTts,
}

/// Configuration for the stream forker.
#[derive(Clone, Debug)]
pub struct ForkerConfig {
    /// Target languages for forked streams.
    pub target_languages: Vec<String>,
    /// Subtitle display duration in milliseconds. Default: 5000
    pub subtitle_duration_ms: u64,
    /// Maximum subtitle cues per language buffer.
    pub max_subtitle_cues: usize,
    /// Audio mode for forked streams.
    pub audio_mode: AudioMode,
}

impl Default for ForkerConfig {
    fn default() -> Self {
        Self {
            target_languages: vec![],
            subtitle_duration_ms: 5000,
            max_subtitle_cues: 200,
            audio_mode: AudioMode::default(),
        }
    }
}

/// Input events to the stream forker.
pub enum ForkerInput {
    /// A translation result to display as subtitle.
    Translation(Translation),
    /// Synthesized speech audio to inject into forked stream.
    Speech(SpeechAudio),
}

/// A forked stream handle.
struct ForkedStream {
    /// Sender for the forked stream.
    sender: StreamSender,
}

/// Stream forker that creates per-language variants.
pub struct StreamForker {
    config: ForkerConfig,
    /// Subtitle buffers (language -> buffer), accessible from outside.
    subtitle_buffers: Arc<DashMap<String, SubtitleBuffer>>,
}

impl StreamForker {
    /// Create a new stream forker.
    pub fn new(config: ForkerConfig) -> Self {
        Self {
            config,
            subtitle_buffers: Arc::new(DashMap::new()),
        }
    }

    /// Get access to subtitle buffers for API serving.
    pub fn subtitle_buffers(&self) -> Arc<DashMap<String, SubtitleBuffer>> {
        self.subtitle_buffers.clone()
    }

    /// Run the forker. Subscribes to source and republishes to per-language paths.
    ///
    /// Also receives translations/speech from the live pipeline via `input_rx`.
    pub async fn run(
        &self,
        registry: Arc<dyn PathRegistry>,
        source_path: &str,
        mut input_rx: mpsc::Receiver<ForkerInput>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        // Subscribe to source stream
        let (mut source_rx, tracks) = registry
            .subscribe(source_path)
            .await
            .with_context(|| format!("failed to subscribe to source: {source_path}"))?;

        // Create forked streams for each language
        let mut forked: HashMap<String, ForkedStream> = HashMap::new();

        for lang in &self.config.target_languages {
            let forked_path = format!("{source_path}-{lang}");
            let sender = registry
                .publish(&forked_path, tracks.clone())
                .await
                .with_context(|| format!("failed to publish forked path: {forked_path}"))?;

            self.subtitle_buffers
                .insert(lang.clone(), SubtitleBuffer::new(lang, self.config.max_subtitle_cues));

            forked.insert(
                lang.clone(),
                ForkedStream {
                    sender,
                },
            );

            tracing::info!(
                source = %source_path,
                forked = %forked_path,
                lang = %lang,
                "forked stream created"
            );
        }

        // Track elapsed time for subtitle timestamps
        let start_time = tokio::time::Instant::now();
        // Track latest video PTS for TTS timing fallback
        let mut last_video_pts: u64 = 0;

        loop {
            tokio::select! {
                biased;

                _ = stop_rx.changed() => {
                    tracing::debug!("stream forker stopping");
                    // Unpublish all forked paths
                    for lang in &self.config.target_languages {
                        let forked_path = format!("{source_path}-{lang}");
                        if let Err(e) = registry.unpublish(&forked_path).await {
                            tracing::warn!(path = %forked_path, error = %e, "failed to unpublish forked path");
                        }
                    }
                    return Ok(());
                }

                // Forward source media to all forked streams (video pass-through)
                recv = source_rx.recv() => {
                    match recv {
                        Ok(unit) => {
                            // Forward video to all forked streams (zero-copy via Arc clone)
                            if unit.track_id == 0 {
                                last_video_pts = unit.pts;
                                for stream in forked.values() {
                                    // Clone the MediaUnit (shares Bytes payload via Arc)
                                    let forwarded = MediaUnit {
                                        pts: unit.pts,
                                        dts: unit.dts,
                                        track_id: unit.track_id,
                                        codec: unit.codec.clone(),
                                        keyframe: unit.keyframe,
                                        payload: unit.payload.clone(),
                                    };
                                    let _ = stream.sender.send(Arc::new(forwarded));
                                }
                            }
                            // Forward original audio based on audio_mode
                            if unit.track_id == 1 {
                                match self.config.audio_mode {
                                    AudioMode::Original => {
                                        // Pass through original audio on track_id=1
                                        for stream in forked.values() {
                                            let forwarded = MediaUnit {
                                                pts: unit.pts,
                                                dts: unit.dts,
                                                track_id: unit.track_id,
                                                codec: unit.codec.clone(),
                                                keyframe: unit.keyframe,
                                                payload: unit.payload.clone(),
                                            };
                                            let _ = stream.sender.send(Arc::new(forwarded));
                                        }
                                    }
                                    AudioMode::ReplaceTts => {
                                        // Suppress original audio; TTS will replace it on track_id=1
                                    }
                                }
                            }
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!(skipped = n, "stream forker lagged");
                        }
                        Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                            tracing::info!(source = %source_path, "source stream closed, forker stopping");
                            return Ok(());
                        }
                    }
                }

                // Process translations and speech from the live pipeline
                input = input_rx.recv() => {
                    match input {
                        Some(ForkerInput::Translation(translation)) => {
                            let elapsed = start_time.elapsed().as_millis() as u64;

                            if let Some(mut buf) = self.subtitle_buffers.get_mut(&translation.target_language) {
                                buf.push(
                                    &translation.translated_text,
                                    elapsed,
                                    self.config.subtitle_duration_ms,
                                    translation.segment_index,
                                );
                            }

                            tracing::debug!(
                                lang = %translation.target_language,
                                text = %translation.translated_text,
                                "subtitle added"
                            );
                        }
                        Some(ForkerInput::Speech(speech)) => {
                            // Inject TTS audio into the appropriate forked stream
                            if let Some(stream) = forked.get(&speech.language) {
                                // Use source-aligned PTS if available, fallback to last video PTS
                                let pts = speech.source_pts_ms
                                    .map(|ms| ms * 90) // Convert ms to 90kHz clock
                                    .unwrap_or(last_video_pts);

                                // In ReplaceTts mode, TTS goes on track_id=1 (replacing original).
                                // In Original mode, TTS goes on track_id=2 (supplementary).
                                let tts_track_id = match self.config.audio_mode {
                                    AudioMode::ReplaceTts => 1,
                                    AudioMode::Original => 2,
                                };

                                let audio_unit = MediaUnit {
                                    pts,
                                    dts: None,
                                    track_id: tts_track_id,
                                    codec: CodecType::AAC,
                                    keyframe: true, // TTS segments are self-contained
                                    payload: speech.data.clone(),
                                };
                                let _ = stream.sender.send(Arc::new(audio_unit));

                                tracing::debug!(
                                    lang = %speech.language,
                                    bytes = speech.data.len(),
                                    track_id = tts_track_id,
                                    "TTS audio injected"
                                );
                            }
                        }
                        None => {
                            tracing::debug!("forker input channel closed");
                        }
                    }
                }
            }
        }
    }
}

/// Get a WebVTT snapshot for a language from subtitle buffers.
pub fn get_subtitles_webvtt(
    buffers: &DashMap<String, SubtitleBuffer>,
    language: &str,
) -> Option<String> {
    buffers.get(language).map(|buf| buf.to_webvtt())
}

/// Get the latest subtitle cue for a language.
pub fn get_latest_subtitle(
    buffers: &DashMap<String, SubtitleBuffer>,
    language: &str,
) -> Option<SubtitleCue> {
    buffers.get(language).and_then(|buf| buf.latest().cloned())
}

/// List all languages with active subtitles.
pub fn list_subtitle_languages(buffers: &DashMap<String, SubtitleBuffer>) -> Vec<String> {
    buffers
        .iter()
        .filter(|r| !r.value().is_empty())
        .map(|r| r.key().clone())
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    #[test]
    fn test_forker_config_default() {
        let config = ForkerConfig::default();
        assert_eq!(config.subtitle_duration_ms, 5000);
        assert_eq!(config.max_subtitle_cues, 200);
        assert!(config.target_languages.is_empty());
        assert!(matches!(config.audio_mode, AudioMode::ReplaceTts));
    }

    #[test]
    fn test_subtitle_buffer_helpers() {
        let buffers = DashMap::new();
        buffers.insert(
            "en".to_string(),
            SubtitleBuffer::new("en", 100),
        );
        buffers.insert(
            "ja".to_string(),
            SubtitleBuffer::new("ja", 100),
        );

        // Initially empty
        assert!(get_latest_subtitle(&buffers, "en").is_none());
        assert_eq!(list_subtitle_languages(&buffers).len(), 0);

        // Add a cue
        if let Some(mut buf) = buffers.get_mut("en") {
            buf.push("Hello", 0, 3000, 0);
        }

        let latest = get_latest_subtitle(&buffers, "en");
        assert!(latest.is_some());
        assert_eq!(latest.unwrap().text, "Hello");

        let vtt = get_subtitles_webvtt(&buffers, "en");
        assert!(vtt.is_some());
        assert!(vtt.unwrap().contains("Hello"));

        let langs = list_subtitle_languages(&buffers);
        assert_eq!(langs, vec!["en"]);
    }

    #[test]
    fn test_forker_input_variants() {
        let translation = ForkerInput::Translation(Translation {
            source_text: "안녕".to_string(),
            source_language: "ko".to_string(),
            target_language: "en".to_string(),
            translated_text: "Hello".to_string(),
            segment_index: 0,
        });
        assert!(matches!(translation, ForkerInput::Translation(_)));

        let speech = ForkerInput::Speech(SpeechAudio {
            data: Bytes::from(vec![0u8; 64]),
            text: "Hello".to_string(),
            language: "en".to_string(),
            segment_index: 0,
            format: "aac".to_string(),
            source_pts_ms: Some(5000),
        });
        assert!(matches!(speech, ForkerInput::Speech(_)));
    }
}

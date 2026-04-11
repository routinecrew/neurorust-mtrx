//! LivePipeline — full chain: Audio → STT → Translation → TTS.
//!
//! Orchestrates the complete live processing pipeline:
//! 1. AudioExtractor produces audio segments from a live stream
//! 2. SttClient transcribes audio to text
//! 3. TranslateClient translates text to target languages
//! 4. (Optional) TtsClient synthesizes translated text to speech

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Instant;

use anyhow::Result;
use dashmap::DashMap;
use tokio::sync::{mpsc, watch};

use mtrx_core::contracts::PathRegistry;

use crate::audio_extractor::{AudioExtractor, AudioExtractorConfig, AudioSegment};
use crate::manager::PipelineMetrics;
use crate::stt::{SttClient, SttConfig, Transcription};
use crate::translate::{TranslateClient, TranslateConfig, Translation};
use crate::tts::{TtsClient, TtsConfig, SpeechAudio};

/// Configuration for the full live pipeline.
#[derive(Clone, Debug)]
pub struct LivePipelineConfig {
    pub audio: AudioExtractorConfig,
    pub stt: SttConfig,
    pub translate: Option<TranslateConfig>,
    pub tts: Option<TtsConfig>,
    /// Per-language TTS voice overrides. When synthesizing speech for a
    /// translated segment, the voice for that target language (if present)
    /// takes precedence over the default `tts.voice`.
    pub per_language_voices: HashMap<String, String>,
}

/// Output from the live pipeline.
#[derive(Clone, Debug)]
pub enum LiveOutput {
    /// A transcription from STT.
    Transcription(Transcription),
    /// A translation result.
    Translation(Translation),
    /// Synthesized speech audio.
    Speech(SpeechAudio),
}

/// Full live processing pipeline: Audio → STT → Translation → TTS.
pub struct LivePipeline {
    config: LivePipelineConfig,
}

impl LivePipeline {
    /// Create a new live pipeline.
    pub fn new(config: LivePipelineConfig) -> Self {
        Self { config }
    }

    /// Run the pipeline. Produces outputs via `output_tx`.
    ///
    /// Spawns tasks for each stage and records timing metrics into the shared
    /// `metrics_map` under the given `metrics_path` key:
    /// 1. AudioExtractor produces audio segments
    /// 2. STT worker transcribes with latency tracking
    /// 3. Translation worker translates with latency tracking (if configured)
    /// 4. TTS worker synthesizes with latency tracking (if configured)
    pub async fn run(
        &self,
        registry: Arc<dyn PathRegistry>,
        path: &str,
        output_tx: mpsc::Sender<LiveOutput>,
        stop_rx: watch::Receiver<bool>,
        metrics_map: Arc<DashMap<String, PipelineMetrics>>,
        metrics_path: String,
    ) -> Result<()> {
        let (segment_tx, segment_rx) = mpsc::channel::<AudioSegment>(8);

        // Stage 1: Audio extraction
        let extractor = AudioExtractor::new(self.config.audio.clone());
        let registry_clone = registry.clone();
        let path_owned = path.to_string();
        let stop_extractor = stop_rx.clone();

        let extractor_handle = tokio::spawn(async move {
            if let Err(e) = extractor
                .run(registry_clone, &path_owned, segment_tx, stop_extractor)
                .await
            {
                tracing::error!(error = %e, "audio extractor error");
            }
        });

        // Stage 2: STT
        let (transcription_tx, transcription_rx) = mpsc::channel::<Transcription>(16);
        let stt_client = SttClient::new(self.config.stt.clone());
        let mut stop_stt = stop_rx.clone();
        let stt_metrics = metrics_map.clone();
        let stt_path = metrics_path.clone();

        let stt_handle = tokio::spawn(async move {
            Self::stt_worker(segment_rx, stt_client, transcription_tx, &mut stop_stt, stt_metrics, stt_path).await;
        });

        // Stage 3+4: Translation and TTS (if configured)
        let translate_handle = if self.config.translate.is_some() || self.config.tts.is_some() {
            let translate_client = self
                .config
                .translate
                .as_ref()
                .map(|c| TranslateClient::new(c.clone()));
            let tts_client = self
                .config
                .tts
                .as_ref()
                .map(|c| TtsClient::new(c.clone()));
            let output = output_tx.clone();
            let mut stop = stop_rx.clone();
            let seg_dur = self.config.audio.segment_duration_secs;
            let tt_metrics = metrics_map.clone();
            let tt_path = metrics_path.clone();
            let per_lang_voices = self.config.per_language_voices.clone();

            Some(tokio::spawn(async move {
                Self::translate_tts_worker(
                    transcription_rx,
                    translate_client,
                    tts_client,
                    output,
                    &mut stop,
                    seg_dur,
                    tt_metrics,
                    tt_path,
                    per_lang_voices,
                )
                .await;
            }))
        } else {
            // No translation/TTS — forward transcriptions directly
            let output = output_tx.clone();
            let mut stop = stop_rx.clone();

            Some(tokio::spawn(async move {
                Self::passthrough_worker(transcription_rx, output, &mut stop).await;
            }))
        };

        // Wait for any stage to finish
        tokio::select! {
            _ = extractor_handle => {
                tracing::debug!("audio extractor finished");
            }
            _ = stt_handle => {
                tracing::debug!("STT worker finished");
            }
            _ = async {
                if let Some(h) = translate_handle {
                    let _ = h.await;
                }
            } => {
                tracing::debug!("translate/TTS worker finished");
            }
        }

        Ok(())
    }

    /// STT worker: audio segments → transcriptions.
    async fn stt_worker(
        mut segment_rx: mpsc::Receiver<AudioSegment>,
        client: SttClient,
        tx: mpsc::Sender<Transcription>,
        stop: &mut watch::Receiver<bool>,
        metrics_map: Arc<DashMap<String, PipelineMetrics>>,
        metrics_path: String,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => {
                    tracing::debug!("STT worker stopping");
                    return;
                }
                segment = segment_rx.recv() => {
                    match segment {
                        Some(seg) => {
                            let seg_idx = seg.index;
                            const MAX_RETRIES: u32 = 2;
                            let mut last_err = None;
                            for attempt in 0..=MAX_RETRIES {
                                if attempt > 0 {
                                    tracing::debug!(
                                        segment = seg_idx,
                                        attempt = attempt + 1,
                                        "retrying STT transcription"
                                    );
                                    tokio::time::sleep(std::time::Duration::from_secs(1)).await;
                                }
                                let stt_start = Instant::now();
                                match client.transcribe(&seg).await {
                                    Ok(transcription) => {
                                        let latency_ms = stt_start.elapsed().as_millis() as u64;
                                        let now_ms = std::time::SystemTime::now()
                                            .duration_since(std::time::UNIX_EPOCH)
                                            .unwrap_or_default()
                                            .as_millis() as u64;

                                        // Update metrics
                                        let mut entry = metrics_map
                                            .entry(metrics_path.clone())
                                            .or_default();
                                        entry.stt_segments += 1;
                                        entry.last_stt_latency_ms = latency_ms;
                                        // Running average
                                        let n = entry.stt_segments;
                                        entry.avg_stt_latency_ms =
                                            entry.avg_stt_latency_ms * (n - 1) / n + latency_ms / n;
                                        entry.last_activity_ms = now_ms;

                                        if transcription.text.trim().is_empty() {
                                            last_err = None;
                                            break;
                                        }
                                        tracing::info!(
                                            segment = seg_idx,
                                            lang = ?transcription.language,
                                            text = %transcription.text,
                                            latency_ms = latency_ms,
                                            "transcription"
                                        );
                                        if tx.send(transcription).await.is_err() {
                                            return;
                                        }
                                        last_err = None;
                                        break;
                                    }
                                    Err(e) => {
                                        // Record error in metrics
                                        let mut entry = metrics_map
                                            .entry(metrics_path.clone())
                                            .or_default();
                                        entry.error_count += 1;
                                        last_err = Some(e);
                                    }
                                }
                            }
                            if let Some(e) = last_err {
                                tracing::warn!(
                                    segment = seg_idx,
                                    retries = MAX_RETRIES,
                                    error = %e,
                                    "transcription failed after retries"
                                );
                            }
                        }
                        None => return,
                    }
                }
            }
        }
    }

    /// Translation + TTS worker: transcriptions → translations → speech.
    async fn translate_tts_worker(
        mut transcription_rx: mpsc::Receiver<Transcription>,
        translate_client: Option<TranslateClient>,
        tts_client: Option<TtsClient>,
        output_tx: mpsc::Sender<LiveOutput>,
        stop: &mut watch::Receiver<bool>,
        segment_duration_secs: u32,
        metrics_map: Arc<DashMap<String, PipelineMetrics>>,
        metrics_path: String,
        per_language_voices: HashMap<String, String>,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => {
                    tracing::debug!("translate/TTS worker stopping");
                    return;
                }
                transcription = transcription_rx.recv() => {
                    match transcription {
                        Some(t) => {
                            // Always emit the transcription
                            let _ = output_tx.send(LiveOutput::Transcription(t.clone())).await;

                            let source_lang = t.language.as_deref().unwrap_or("en");

                            // Translate if configured (with 1 retry)
                            if let Some(ref client) = translate_client {
                                const MAX_RETRIES: u32 = 1;
                                let mut translate_result = None;
                                for attempt in 0..=MAX_RETRIES {
                                    if attempt > 0 {
                                        tracing::debug!(
                                            segment = t.segment_index,
                                            attempt = attempt + 1,
                                            "retrying translation"
                                        );
                                        tokio::time::sleep(std::time::Duration::from_millis(500)).await;
                                    }
                                    let translate_start = Instant::now();
                                    match client.translate(&t.text, source_lang, t.segment_index).await {
                                        Ok(translations) => {
                                            let latency_ms = translate_start.elapsed().as_millis() as u64;
                                            let now_ms = std::time::SystemTime::now()
                                                .duration_since(std::time::UNIX_EPOCH)
                                                .unwrap_or_default()
                                                .as_millis() as u64;

                                            // Update translation metrics
                                            let mut entry = metrics_map
                                                .entry(metrics_path.clone())
                                                .or_default();
                                            entry.translations_completed += translations.len() as u64;
                                            entry.last_translate_latency_ms = latency_ms;
                                            entry.last_activity_ms = now_ms;

                                            translate_result = Some(translations);
                                            break;
                                        }
                                        Err(e) => {
                                            // Record error in metrics
                                            let mut entry = metrics_map
                                                .entry(metrics_path.clone())
                                                .or_default();
                                            entry.error_count += 1;

                                            if attempt == MAX_RETRIES {
                                                tracing::warn!(
                                                    segment = t.segment_index,
                                                    retries = MAX_RETRIES,
                                                    error = %e,
                                                    "translation failed after retries, skipping"
                                                );
                                            }
                                        }
                                    }
                                }

                                if let Some(translations) = translate_result {
                                    for translation in translations {
                                        tracing::info!(
                                            segment = t.segment_index,
                                            target = %translation.target_language,
                                            text = %translation.translated_text,
                                            "translation"
                                        );

                                        // TTS for each translation if configured
                                        if let Some(ref tts) = tts_client {
                                            let voice_override = per_language_voices
                                                .get(&translation.target_language)
                                                .map(|v| v.as_str());
                                            let tts_start = Instant::now();
                                            match tts.synthesize(
                                                &translation.translated_text,
                                                &translation.target_language,
                                                translation.segment_index,
                                                voice_override,
                                            ).await {
                                                Ok(mut speech) => {
                                                    let tts_latency_ms = tts_start.elapsed().as_millis() as u64;
                                                    let now_ms = std::time::SystemTime::now()
                                                        .duration_since(std::time::UNIX_EPOCH)
                                                        .unwrap_or_default()
                                                        .as_millis() as u64;

                                                    // Update TTS metrics
                                                    let mut entry = metrics_map
                                                        .entry(metrics_path.clone())
                                                        .or_default();
                                                    entry.tts_segments += 1;
                                                    entry.last_tts_latency_ms = tts_latency_ms;
                                                    entry.last_activity_ms = now_ms;

                                                    // Align TTS audio PTS with source segment timing
                                                    let source_pts_ms = t.segment_index as u64
                                                        * segment_duration_secs as u64
                                                        * 1000;
                                                    speech.source_pts_ms = Some(source_pts_ms);

                                                    tracing::debug!(
                                                        segment = translation.segment_index,
                                                        lang = %translation.target_language,
                                                        bytes = speech.data.len(),
                                                        source_pts_ms = source_pts_ms,
                                                        tts_latency_ms = tts_latency_ms,
                                                        "TTS synthesis"
                                                    );
                                                    let _ = output_tx.send(LiveOutput::Speech(speech)).await;
                                                }
                                                Err(e) => {
                                                    // Record TTS error
                                                    let mut entry = metrics_map
                                                        .entry(metrics_path.clone())
                                                        .or_default();
                                                    entry.error_count += 1;

                                                    tracing::warn!(
                                                        segment = translation.segment_index,
                                                        error = %e,
                                                        "TTS synthesis failed"
                                                    );
                                                }
                                            }
                                        }

                                        let _ = output_tx.send(LiveOutput::Translation(translation)).await;
                                    }
                                }
                            }
                        }
                        None => return,
                    }
                }
            }
        }
    }

    /// Passthrough worker: just forwards transcriptions as LiveOutput.
    async fn passthrough_worker(
        mut transcription_rx: mpsc::Receiver<Transcription>,
        output_tx: mpsc::Sender<LiveOutput>,
        stop: &mut watch::Receiver<bool>,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => return,
                t = transcription_rx.recv() => {
                    match t {
                        Some(transcription) => {
                            let _ = output_tx.send(LiveOutput::Transcription(transcription)).await;
                        }
                        None => return,
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::audio_extractor::AudioExtractorConfig;

    #[test]
    fn test_live_pipeline_config() {
        let config = LivePipelineConfig {
            audio: AudioExtractorConfig::default(),
            per_language_voices: HashMap::new(),
            stt: SttConfig {
                api_url: "http://localhost:8080/v1/audio/transcriptions".to_string(),
                api_key: "test".to_string(),
                model: "whisper-1".to_string(),
                language: Some("ko".to_string()),
                response_format: "verbose_json".to_string(),
                timeout_secs: 30,
            },
            translate: Some(TranslateConfig {
                backend: crate::translate::TranslateBackend::Deepl,
                api_key: "test".to_string(),
                target_languages: vec!["en".to_string(), "ja".to_string()],
                source_language: Some("ko".to_string()),
                api_url: None,
                model: "gpt-4o-mini".to_string(),
                timeout_secs: 15,
            }),
            tts: Some(TtsConfig {
                backend: crate::tts::TtsBackend::Openai,
                api_key: "test".to_string(),
                api_url: None,
                model: "tts-1".to_string(),
                voice: "alloy".to_string(),
                response_format: "aac".to_string(),
                speed: 1.0,
                timeout_secs: 30,
            }),
        };
        assert_eq!(config.stt.language, Some("ko".to_string()));
        assert!(config.translate.is_some());
        assert!(config.tts.is_some());
    }

    #[test]
    fn test_live_output_variants() {
        let transcription = LiveOutput::Transcription(Transcription {
            text: "hello".to_string(),
            language: Some("en".to_string()),
            duration_ms: Some(5000),
            segment_index: 0,
            segments: vec![],
        });
        assert!(matches!(transcription, LiveOutput::Transcription(_)));

        let translation = LiveOutput::Translation(Translation {
            source_text: "hello".to_string(),
            source_language: "en".to_string(),
            target_language: "ko".to_string(),
            translated_text: "안녕하세요".to_string(),
            segment_index: 0,
        });
        assert!(matches!(translation, LiveOutput::Translation(_)));
    }

    #[test]
    fn test_live_pipeline_stt_only_config() {
        let config = LivePipelineConfig {
            audio: AudioExtractorConfig::default(),
            per_language_voices: HashMap::new(),
            stt: SttConfig {
                api_url: "http://localhost:8080/v1/audio/transcriptions".to_string(),
                api_key: "test".to_string(),
                model: "whisper-1".to_string(),
                language: Some("ko".to_string()),
                response_format: "verbose_json".to_string(),
                timeout_secs: 30,
            },
            translate: None,
            tts: None,
        };
        assert!(config.translate.is_none());
        assert!(config.tts.is_none());
    }
}

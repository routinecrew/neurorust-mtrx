//! LiveManager — manages live pipelines for configured paths.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::Result;
use dashmap::DashMap;
use serde::{Deserialize, Serialize};
use tokio::sync::{broadcast, mpsc, watch};
use tokio::task::JoinHandle;

use mtrx_core::contracts::PathRegistry;

use crate::audio_extractor::AudioExtractorConfig;
use crate::forker::{AudioMode, ForkerConfig, ForkerInput, StreamForker};
use crate::live_pipeline::{LiveOutput, LivePipeline, LivePipelineConfig};
use crate::pipeline::{SttPipeline, SttPipelineConfig};
use crate::subtitle::SubtitleBuffer;
use crate::stt::{SttConfig, Transcription};
use crate::translate::TranslateConfig;
use crate::tts::TtsConfig;

/// Configuration for live streaming features on a path.
#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct LiveConfig {
    pub enabled: bool,
    /// STT configuration.
    pub stt: SttConfig,
    /// Audio segment duration in seconds. Default: 5
    #[serde(default = "default_segment_secs")]
    pub segment_duration_secs: u32,
    /// Translation configuration (optional).
    pub translate: Option<TranslateConfig>,
    /// TTS configuration (optional).
    pub tts: Option<TtsConfig>,
    /// Per-language TTS voice overrides. Maps language code (e.g., "en") to
    /// a voice name (e.g., "nova"). When a translation for a given language is
    /// synthesized, the voice from this map takes precedence over `tts.voice`.
    #[serde(default)]
    pub per_language_voices: HashMap<String, String>,
}

fn default_segment_secs() -> u32 {
    5
}

/// Real-time metrics for a live translation pipeline.
#[derive(Clone, Debug, Default, Serialize, Deserialize)]
pub struct PipelineMetrics {
    /// Total segments processed by STT.
    pub stt_segments: u64,
    /// Last STT processing latency in milliseconds.
    pub last_stt_latency_ms: u64,
    /// Average STT latency in milliseconds.
    pub avg_stt_latency_ms: u64,
    /// Total translations completed.
    pub translations_completed: u64,
    /// Last translation latency in milliseconds.
    pub last_translate_latency_ms: u64,
    /// Total TTS segments generated.
    pub tts_segments: u64,
    /// Last TTS latency in milliseconds.
    pub last_tts_latency_ms: u64,
    /// Total errors encountered.
    pub error_count: u64,
    /// Timestamp of last activity (Unix millis).
    pub last_activity_ms: u64,
}

/// Manages all active live pipelines.
pub struct LiveManager {
    registry: Arc<dyn PathRegistry>,
    pipelines: DashMap<String, PipelineHandle>,
    /// Broadcast channel for transcriptions (multi-consumer SSE).
    transcription_tx: broadcast::Sender<(String, Transcription)>,
    /// Broadcast channel for all live outputs (multi-consumer SSE).
    output_tx: broadcast::Sender<(String, LiveOutput)>,
    /// Shared subtitle buffers across all paths (path:lang -> buffer).
    subtitle_buffers: Arc<DashMap<String, SubtitleBuffer>>,
    /// Per-path pipeline metrics.
    metrics: Arc<DashMap<String, PipelineMetrics>>,
}

struct PipelineHandle {
    stop_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl LiveManager {
    /// Create a new LiveManager.
    pub fn new(registry: Arc<dyn PathRegistry>) -> Arc<Self> {
        let (transcription_tx, _) = broadcast::channel(256);
        let (output_tx, _) = broadcast::channel(256);
        Arc::new(Self {
            registry,
            pipelines: DashMap::new(),
            transcription_tx,
            output_tx,
            subtitle_buffers: Arc::new(DashMap::new()),
            metrics: Arc::new(DashMap::new()),
        })
    }

    /// Get shared subtitle buffers for API serving.
    pub fn subtitle_buffers(&self) -> Arc<DashMap<String, SubtitleBuffer>> {
        self.subtitle_buffers.clone()
    }

    /// Get pipeline metrics for a specific path.
    pub fn get_metrics(&self, path: &str) -> Option<PipelineMetrics> {
        self.metrics.get(path).map(|m| m.clone())
    }

    /// Get pipeline metrics for all active paths.
    pub fn get_all_metrics(&self) -> HashMap<String, PipelineMetrics> {
        self.metrics
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect()
    }

    /// Subscribe to transcription events (multi-consumer).
    pub fn subscribe_transcriptions(&self) -> broadcast::Receiver<(String, Transcription)> {
        self.transcription_tx.subscribe()
    }

    /// Subscribe to all live output events (multi-consumer).
    pub fn subscribe_outputs(&self) -> broadcast::Receiver<(String, LiveOutput)> {
        self.output_tx.subscribe()
    }

    /// Start a live pipeline for a path.
    ///
    /// If translation or TTS is configured, uses the full LivePipeline.
    /// Otherwise, uses the simpler SttPipeline.
    pub async fn start_pipeline(
        &self,
        path: &str,
        config: LiveConfig,
    ) -> Result<()> {
        if self.pipelines.contains_key(path) {
            anyhow::bail!("pipeline already running for path: {path}");
        }

        let audio_config = AudioExtractorConfig {
            segment_duration_secs: config.segment_duration_secs,
            ..AudioExtractorConfig::default()
        };

        let (stop_tx, stop_rx) = watch::channel(false);

        let has_translate_or_tts = config.translate.is_some() || config.tts.is_some();

        let task = if has_translate_or_tts {
            self.spawn_full_pipeline(path, audio_config, config, stop_rx)
        } else {
            self.spawn_stt_pipeline(path, audio_config, config.stt, stop_rx)
        };

        self.pipelines.insert(path.to_string(), PipelineHandle { stop_tx, task });
        tracing::info!(path = %path, full_pipeline = has_translate_or_tts, "live pipeline started");
        Ok(())
    }

    /// Spawn the full LivePipeline (STT + Translation + TTS) with optional stream forking.
    fn spawn_full_pipeline(
        &self,
        path: &str,
        audio_config: AudioExtractorConfig,
        config: LiveConfig,
        stop_rx: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let target_languages = config
            .translate
            .as_ref()
            .map(|t| t.target_languages.clone())
            .unwrap_or_default();

        let pipeline_config = LivePipelineConfig {
            audio: audio_config,
            stt: config.stt,
            translate: config.translate,
            tts: config.tts,
            per_language_voices: config.per_language_voices,
        };

        let pipeline = LivePipeline::new(pipeline_config);
        let registry = self.registry.clone();
        let forker_registry = self.registry.clone();
        let path_owned = path.to_string();
        let global_output_tx = self.output_tx.clone();
        let global_transcription_tx = self.transcription_tx.clone();
        let shared_subtitles = self.subtitle_buffers.clone();
        let metrics = self.metrics.clone();

        let (tx, mut rx) = mpsc::channel::<LiveOutput>(16);

        tokio::spawn(async move {
            // Create forker channel if we have target languages
            let forker_tx = if !target_languages.is_empty() {
                let (forker_input_tx, forker_input_rx) = mpsc::channel::<ForkerInput>(16);
                let forker_config = ForkerConfig {
                    target_languages: target_languages.clone(),
                    subtitle_duration_ms: 5000,
                    max_subtitle_cues: 200,
                    audio_mode: AudioMode::ReplaceTts,
                };
                let forker = StreamForker::new(forker_config);

                let path_for_forker = path_owned.clone();
                let stop_forker = stop_rx.clone();

                tokio::spawn(async move {
                    if let Err(e) = forker
                        .run(forker_registry, &path_for_forker, forker_input_rx, stop_forker)
                        .await
                    {
                        tracing::error!(path = %path_for_forker, error = %e, "stream forker error");
                    }
                });

                Some(forker_input_tx)
            } else {
                None
            };

            let path_for_fwd = path_owned.clone();
            let fwd_handle = tokio::spawn(async move {
                while let Some(output) = rx.recv().await {
                    // Forward transcriptions to broadcast channel
                    if let LiveOutput::Transcription(ref t) = output {
                        let _ = global_transcription_tx
                            .send((path_for_fwd.clone(), t.clone()));
                    }

                    // Feed translations and speech to forker
                    if let Some(ref ftx) = forker_tx {
                        match &output {
                            LiveOutput::Translation(ref t) => {
                                let _ = ftx.send(ForkerInput::Translation(t.clone())).await;

                                // Also update shared subtitle buffers
                                let key = format!("{}:{}", path_for_fwd, t.target_language);
                                let mut entry = shared_subtitles
                                    .entry(key)
                                    .or_insert_with(|| SubtitleBuffer::new(&t.target_language, 200));
                                entry.push(
                                    &t.translated_text,
                                    0, // relative time managed by buffer
                                    5000,
                                    t.segment_index,
                                );
                            }
                            LiveOutput::Speech(ref s) => {
                                let _ = ftx.send(ForkerInput::Speech(s.clone())).await;
                            }
                            _ => {}
                        }
                    }

                    // Broadcast to all output subscribers (ignore if no receivers)
                    let _ = global_output_tx
                        .send((path_for_fwd.clone(), output));
                }
            });

            if let Err(e) = pipeline.run(registry, &path_owned, tx, stop_rx, metrics.clone(), path_owned.clone()).await {
                tracing::error!(path = %path_owned, error = %e, "live pipeline error");
            }

            fwd_handle.abort();
        })
    }

    /// Spawn STT-only pipeline (backwards compatible).
    fn spawn_stt_pipeline(
        &self,
        path: &str,
        audio_config: AudioExtractorConfig,
        stt_config: SttConfig,
        stop_rx: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let pipeline_config = SttPipelineConfig {
            audio: audio_config,
            stt: stt_config,
        };

        let pipeline = SttPipeline::new(pipeline_config);
        let registry = self.registry.clone();
        let path_owned = path.to_string();
        let global_tx = self.transcription_tx.clone();

        let (tx, mut rx) = mpsc::channel::<Transcription>(16);

        tokio::spawn(async move {
            let path_for_fwd = path_owned.clone();
            let fwd_handle = tokio::spawn(async move {
                while let Some(t) = rx.recv().await {
                    let _ = global_tx.send((path_for_fwd.clone(), t));
                }
            });

            if let Err(e) = pipeline.run(registry, &path_owned, tx, stop_rx).await {
                tracing::error!(path = %path_owned, error = %e, "STT pipeline error");
            }

            fwd_handle.abort();
        })
    }

    /// Stop a pipeline for a path.
    pub async fn stop_pipeline(&self, path: &str) -> Result<()> {
        if let Some((_, handle)) = self.pipelines.remove(path) {
            let _ = handle.stop_tx.send(true);
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                handle.task,
            )
            .await;
            self.metrics.remove(path);
            tracing::info!(path = %path, "live pipeline stopped");
            Ok(())
        } else {
            anyhow::bail!("no pipeline running for path: {path}");
        }
    }

    /// Stop all pipelines.
    pub async fn stop_all(&self) {
        let keys: Vec<String> = self.pipelines.iter().map(|r| r.key().clone()).collect();
        for key in keys {
            if let Some((_, handle)) = self.pipelines.remove(&key) {
                let _ = handle.stop_tx.send(true);
                handle.task.abort();
            }
        }
    }

    /// List active pipelines.
    pub fn list_pipelines(&self) -> Vec<String> {
        self.pipelines.iter().map(|r| r.key().clone()).collect()
    }
}

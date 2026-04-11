//! SttPipeline — orchestrates audio extraction → STT transcription.
//!
//! Connects AudioExtractor and SttClient into a single pipeline that
//! produces a stream of Transcriptions from a live media path.

use std::sync::Arc;

use anyhow::Result;
use tokio::sync::{mpsc, watch};

use mtrx_core::contracts::PathRegistry;

use crate::audio_extractor::{AudioExtractor, AudioExtractorConfig, AudioSegment};
use crate::stt::{SttClient, SttConfig, Transcription};

/// Configuration for the STT pipeline.
#[derive(Clone, Debug)]
pub struct SttPipelineConfig {
    pub audio: AudioExtractorConfig,
    pub stt: SttConfig,
}

/// A running STT pipeline that produces transcriptions from a live stream.
pub struct SttPipeline {
    config: SttPipelineConfig,
}

impl SttPipeline {
    /// Create a new STT pipeline.
    pub fn new(config: SttPipelineConfig) -> Self {
        Self { config }
    }

    /// Run the pipeline. Produces transcriptions via `transcription_tx`.
    ///
    /// This spawns two tasks:
    /// 1. AudioExtractor: subscribes to stream, produces audio segments
    /// 2. STT worker: sends segments to Whisper API, produces transcriptions
    pub async fn run(
        &self,
        registry: Arc<dyn PathRegistry>,
        path: &str,
        transcription_tx: mpsc::Sender<Transcription>,
        stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        let (segment_tx, segment_rx) = mpsc::channel::<AudioSegment>(8);

        // Spawn audio extractor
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

        // Spawn STT worker
        let stt_client = SttClient::new(self.config.stt.clone());
        let mut stop_stt = stop_rx.clone();

        let stt_handle = tokio::spawn(async move {
            Self::stt_worker(segment_rx, stt_client, transcription_tx, &mut stop_stt).await;
        });

        // Wait for either to finish
        tokio::select! {
            _ = extractor_handle => {
                tracing::debug!("audio extractor finished");
            }
            _ = stt_handle => {
                tracing::debug!("STT worker finished");
            }
        }

        Ok(())
    }

    /// STT worker: receives audio segments and sends them for transcription.
    async fn stt_worker(
        mut segment_rx: mpsc::Receiver<AudioSegment>,
        client: SttClient,
        tx: mpsc::Sender<Transcription>,
        stop: &mut watch::Receiver<bool>,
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
                            match client.transcribe(&seg).await {
                                Ok(transcription) => {
                                    if transcription.text.trim().is_empty() {
                                        tracing::debug!(segment = seg_idx, "empty transcription, skipping");
                                        continue;
                                    }
                                    tracing::info!(
                                        segment = seg_idx,
                                        lang = ?transcription.language,
                                        text = %transcription.text,
                                        "transcription"
                                    );
                                    if tx.send(transcription).await.is_err() {
                                        tracing::warn!("transcription receiver dropped");
                                        return;
                                    }
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        segment = seg_idx,
                                        error = %e,
                                        "transcription failed"
                                    );
                                }
                            }
                        }
                        None => {
                            tracing::debug!("segment channel closed");
                            return;
                        }
                    }
                }
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_pipeline_config() {
        let config = SttPipelineConfig {
            audio: AudioExtractorConfig::default(),
            stt: SttConfig {
                api_url: "http://localhost:8080/v1/audio/transcriptions".to_string(),
                api_key: "test".to_string(),
                model: "whisper-1".to_string(),
                language: Some("ko".to_string()),
                response_format: "verbose_json".to_string(),
                timeout_secs: 30,
            },
        };
        assert_eq!(config.audio.segment_duration_secs, 5);
        assert_eq!(config.stt.language, Some("ko".to_string()));
    }
}

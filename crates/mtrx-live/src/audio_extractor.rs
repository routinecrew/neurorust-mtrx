//! AudioExtractor — subscribes to a stream and produces buffered audio segments.
//!
//! Collects raw AAC frames from MediaUnits, wraps them with ADTS headers,
//! and yields complete audio segments of configurable duration.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use tokio::sync::broadcast;
use tokio::sync::mpsc;

use mtrx_core::contracts::{CodecType, PathRegistry};

use crate::adts;

/// Configuration for audio extraction.
#[derive(Clone, Debug)]
pub struct AudioExtractorConfig {
    /// Duration of each audio segment in seconds.
    pub segment_duration_secs: u32,
    /// Audio sample rate (detected from stream, fallback value).
    pub default_sample_rate: u32,
    /// Audio channels (detected from stream, fallback value).
    pub default_channels: u8,
}

impl Default for AudioExtractorConfig {
    fn default() -> Self {
        Self {
            segment_duration_secs: 5,
            default_sample_rate: 44100,
            default_channels: 2,
        }
    }
}

/// A buffered audio segment ready for STT processing.
#[derive(Clone, Debug)]
pub struct AudioSegment {
    /// AAC data with ADTS headers (valid .aac file content).
    pub data: Bytes,
    /// Segment index (monotonically increasing).
    pub index: u64,
    /// Approximate duration in milliseconds.
    pub duration_ms: u64,
    /// Sample rate used.
    pub sample_rate: u32,
    /// Channel count.
    pub channels: u8,
}

/// Audio extractor that subscribes to a stream and produces audio segments.
pub struct AudioExtractor {
    config: AudioExtractorConfig,
}

impl AudioExtractor {
    /// Create a new AudioExtractor with the given configuration.
    pub fn new(config: AudioExtractorConfig) -> Self {
        Self { config }
    }

    /// Run the extraction loop. Subscribes to `path` and sends AudioSegments to `tx`.
    ///
    /// Runs until the source stream closes or `stop` is signaled.
    pub async fn run(
        &self,
        registry: Arc<dyn PathRegistry>,
        path: &str,
        tx: mpsc::Sender<AudioSegment>,
        mut stop: tokio::sync::watch::Receiver<bool>,
    ) -> Result<()> {
        let (mut rx, tracks) = registry
            .subscribe(path)
            .await
            .with_context(|| format!("failed to subscribe to {path}"))?;

        // Try to detect audio params from track info
        let mut sample_rate = self.config.default_sample_rate;
        let mut channels = self.config.default_channels;

        for track in &tracks {
            if track.track_id == 1 && track.codec == CodecType::AAC {
                if let Some(rate) = track.sample_rate {
                    sample_rate = rate;
                }
                if let Some(ch) = track.channels {
                    channels = ch;
                }
                // Try to parse AudioSpecificConfig from extra_data
                if let Some(ref extra) = track.extra_data {
                    if let Some((rate, ch)) = adts::parse_audio_specific_config(extra) {
                        sample_rate = rate;
                        channels = ch;
                    }
                }
            }
        }

        tracing::info!(
            path = %path,
            sample_rate,
            channels,
            segment_secs = self.config.segment_duration_secs,
            "audio extractor started"
        );

        let segment_duration = Duration::from_secs(self.config.segment_duration_secs as u64);
        let mut segment_buf: Vec<u8> = Vec::with_capacity(64 * 1024);
        let mut segment_start = tokio::time::Instant::now();
        let mut segment_index: u64 = 0;
        let mut audio_config_detected = false;

        loop {
            tokio::select! {
                biased;
                _ = stop.changed() => {
                    // Flush remaining buffer
                    if !segment_buf.is_empty() {
                        self.flush_segment(&tx, &mut segment_buf, &mut segment_index, sample_rate, channels, segment_start).await;
                    }
                    return Ok(());
                }
                recv = rx.recv() => {
                    match recv {
                        Ok(unit) => {
                            // Only process audio (track_id=1, AAC)
                            if unit.track_id != 1 || unit.codec != CodecType::AAC {
                                continue;
                            }

                            // Detect sample rate from AudioSpecificConfig on first audio frame
                            if !audio_config_detected && unit.payload.len() >= 2 {
                                if let Some((rate, ch)) = adts::parse_audio_specific_config(&unit.payload) {
                                    if rate != sample_rate || ch != channels {
                                        sample_rate = rate;
                                        channels = ch;
                                        tracing::info!(sample_rate, channels, "audio config detected from stream");
                                    }
                                }
                                audio_config_detected = true;
                            }

                            // Add ADTS header + raw AAC frame to buffer
                            let frame_len = unit.payload.len();
                            if frame_len > 0 {
                                let header = adts::adts_header(sample_rate, channels, frame_len);
                                segment_buf.extend_from_slice(&header);
                                segment_buf.extend_from_slice(&unit.payload);
                            }

                            // Check if segment duration elapsed
                            if segment_start.elapsed() >= segment_duration {
                                self.flush_segment(&tx, &mut segment_buf, &mut segment_index, sample_rate, channels, segment_start).await;
                                segment_start = tokio::time::Instant::now();
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!(skipped = n, "audio extractor lagged, frames dropped");
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            // Flush remaining
                            if !segment_buf.is_empty() {
                                self.flush_segment(&tx, &mut segment_buf, &mut segment_index, sample_rate, channels, segment_start).await;
                            }
                            tracing::info!(path = %path, "source stream closed");
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    async fn flush_segment(
        &self,
        tx: &mpsc::Sender<AudioSegment>,
        buf: &mut Vec<u8>,
        index: &mut u64,
        sample_rate: u32,
        channels: u8,
        start: tokio::time::Instant,
    ) {
        if buf.is_empty() {
            return;
        }

        let duration_ms = start.elapsed().as_millis() as u64;
        let segment = AudioSegment {
            data: Bytes::from(std::mem::take(buf)),
            index: *index,
            duration_ms,
            sample_rate,
            channels,
        };

        *buf = Vec::with_capacity(64 * 1024);
        *index += 1;

        if tx.send(segment).await.is_err() {
            tracing::warn!("audio segment receiver dropped");
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = AudioExtractorConfig::default();
        assert_eq!(config.segment_duration_secs, 5);
        assert_eq!(config.default_sample_rate, 44100);
        assert_eq!(config.default_channels, 2);
    }

    #[test]
    fn test_audio_segment_size() {
        let segment = AudioSegment {
            data: Bytes::from(vec![0u8; 1024]),
            index: 0,
            duration_ms: 5000,
            sample_rate: 44100,
            channels: 2,
        };
        assert_eq!(segment.data.len(), 1024);
    }
}

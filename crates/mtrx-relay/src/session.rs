//! RelaySession — a single relay pipeline that subscribes to a local stream
//! and pushes media to a remote RTMP server.

use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use bytes::Bytes;
use tokio::sync::broadcast;
use tokio::sync::watch;

use mtrx_core::contracts::{CodecType, PathRegistry, TrackInfo};

use crate::client::RtmpClient;
use crate::flv;

/// A single relay session: subscribes to a path and pushes to one RTMP target.
pub struct RelaySession {
    path: String,
    target_name: String,
    target_url: String,
    reconnect_interval: Duration,
}

impl RelaySession {
    /// Create a new relay session configuration.
    pub fn new(
        path: String,
        target_name: String,
        target_url: String,
        reconnect_interval_ms: u64,
    ) -> Self {
        Self {
            path,
            target_name,
            target_url,
            reconnect_interval: Duration::from_millis(reconnect_interval_ms),
        }
    }

    /// Run the relay loop. Reconnects on failure. Stops when `stop_rx` fires.
    pub async fn run(
        &self,
        registry: Arc<dyn PathRegistry>,
        mut stop_rx: watch::Receiver<bool>,
    ) -> Result<()> {
        loop {
            let result = self.relay_once(registry.clone(), &mut stop_rx).await;

            match result {
                Ok(()) => {
                    tracing::info!(
                        path = %self.path,
                        target = %self.target_name,
                        "relay session ended cleanly"
                    );
                    return Ok(());
                }
                Err(e) => {
                    tracing::warn!(
                        path = %self.path,
                        target = %self.target_name,
                        error = %e,
                        "relay error, reconnecting in {:?}",
                        self.reconnect_interval
                    );

                    tokio::select! {
                        _ = tokio::time::sleep(self.reconnect_interval) => {}
                        _ = stop_rx.changed() => return Ok(()),
                    }
                }
            }
        }
    }

    /// Single relay attempt: connect, subscribe, forward media.
    async fn relay_once(
        &self,
        registry: Arc<dyn PathRegistry>,
        stop_rx: &mut watch::Receiver<bool>,
    ) -> Result<()> {
        // 1. Subscribe to local stream
        let (mut rx, tracks) = registry
            .subscribe(&self.path)
            .await
            .with_context(|| format!("failed to subscribe to path: {}", self.path))?;

        tracing::info!(
            path = %self.path,
            target = %self.target_name,
            tracks = tracks.len(),
            "subscribed to local stream"
        );

        // 2. Connect to remote RTMP server
        let mut client = RtmpClient::connect(&self.target_url).await?;

        // 3. Send sequence headers if available in track extra_data
        for track in &tracks {
            if let Some(ref extra) = track.extra_data {
                let msg_type = match track.track_id {
                    0 => flv::MSG_TYPE_VIDEO,
                    1 => flv::MSG_TYPE_AUDIO,
                    _ => continue,
                };

                let seq_header = build_sequence_header(track, extra);
                client.send_sequence_header(msg_type, &seq_header).await
                    .context("failed to send sequence header")?;
            }
        }

        // 4. Forward media in a loop
        let mut base_pts: Option<u64> = None;

        loop {
            tokio::select! {
                biased;
                _ = stop_rx.changed() => {
                    let _ = client.close().await;
                    return Ok(());
                }
                recv = rx.recv() => {
                    match recv {
                        Ok(unit) => {
                            if let Some((msg_type, payload)) = flv::media_unit_to_flv(&unit) {
                                // Calculate relative timestamp in milliseconds
                                let base = *base_pts.get_or_insert(unit.pts);
                                let ts = ((unit.pts.saturating_sub(base)) / 90) as u32;

                                if let Err(e) = client.send_media(msg_type, ts, &payload).await {
                                    return Err(e.context("failed to send media"));
                                }
                            }
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!(
                                target = %self.target_name,
                                skipped = n,
                                "relay receiver lagged"
                            );
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            tracing::info!(
                                path = %self.path,
                                target = %self.target_name,
                                "source stream closed"
                            );
                            let _ = client.close().await;
                            return Ok(());
                        }
                    }
                }
            }
        }
    }
}

/// Build an FLV sequence header from track extra_data.
fn build_sequence_header(track: &TrackInfo, extra_data: &Bytes) -> Vec<u8> {
    match (track.track_id, &track.codec) {
        (0, CodecType::H264) => {
            // FLV video sequence header: [0x17] [0x00] [0x00 0x00 0x00] [AVCDecoderConfigurationRecord]
            let mut buf = Vec::with_capacity(5 + extra_data.len());
            buf.push(0x17); // keyframe + AVC
            buf.push(0x00); // AVC sequence header
            buf.extend_from_slice(&[0x00, 0x00, 0x00]); // CTS
            buf.extend_from_slice(extra_data);
            buf
        }
        (1, CodecType::AAC) => {
            // FLV audio sequence header: [0xAF] [0x00] [AudioSpecificConfig]
            let mut buf = Vec::with_capacity(2 + extra_data.len());
            buf.push(0xAF); // AAC, 44kHz, 16-bit, stereo
            buf.push(0x00); // AAC sequence header
            buf.extend_from_slice(extra_data);
            buf
        }
        _ => extra_data.to_vec(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_build_h264_sequence_header() {
        let track = TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
            extra_data: Some(Bytes::from_static(&[0x01, 0x64, 0x00, 0x1F])),
        };
        let header = build_sequence_header(&track, track.extra_data.as_ref().unwrap());
        assert_eq!(header[0], 0x17);
        assert_eq!(header[1], 0x00); // sequence header
        assert_eq!(&header[5..], &[0x01, 0x64, 0x00, 0x1F]);
    }

    #[test]
    fn test_build_aac_sequence_header() {
        let track = TrackInfo {
            track_id: 1,
            codec: CodecType::AAC,
            clock_rate: 44100,
            width: None,
            height: None,
            sample_rate: Some(44100),
            channels: Some(2),
            extra_data: Some(Bytes::from_static(&[0x12, 0x10])),
        };
        let header = build_sequence_header(&track, track.extra_data.as_ref().unwrap());
        assert_eq!(header[0], 0xAF);
        assert_eq!(header[1], 0x00); // sequence header
        assert_eq!(&header[2..], &[0x12, 0x10]);
    }
}

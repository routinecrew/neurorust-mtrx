//! Stream-to-segment muxing pipeline.
//!
//! Subscribes to a `PathRegistry` stream, receives `MediaUnit` frames,
//! and muxes them into MPEG-TS or fMP4 segments for HLS delivery.
//!
//! - `HlsMuxer` — per-path background task that consumes media and produces segments
//! - `MuxerManager` — manages muxer lifecycle across all active paths
//! - Audio track support: AAC audio is muxed alongside H.264 video
//! - LL-HLS: partial segments are generated at configurable intervals
//! - fMP4: fragmented MP4 segments with init segment generation

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::{Mutex, RwLock};
use tokio::task::JoinHandle;

use mtrx_core::{CodecType, PathRegistry, TrackInfo};

use crate::playlist::{PlaylistManager, SegmentFormat};
use crate::segment::{
    FMP4Sample, FMP4SegmentBuilder, FMP4TrackConfig, SegmentBuilder,
};

/// Per-path HLS muxer.
///
/// Subscribes to a stream via `PathRegistry`, receives `MediaUnit` frames,
/// and produces MPEG-TS or fMP4 segments. Completed segments are published to
/// the associated `PlaylistManager`.
pub struct HlsMuxer {
    /// Path this muxer is subscribed to.
    path: String,
    /// Target segment duration in seconds.
    target_duration: f64,
    /// Playlist manager to publish completed segments to.
    playlist_manager: Arc<PlaylistManager>,
    /// Segment format (mpegts or fmp4).
    segment_format: SegmentFormat,
    /// LL-HLS part target duration in seconds (None = disabled).
    part_target_duration: Option<f64>,
}

impl HlsMuxer {
    /// Create a new muxer for the given path.
    pub fn new(
        path: String,
        target_duration: f64,
        playlist_manager: Arc<PlaylistManager>,
    ) -> Self {
        let segment_format = playlist_manager.segment_format().clone();
        let part_target_duration = playlist_manager.part_target_duration();
        Self {
            path,
            target_duration,
            playlist_manager,
            segment_format,
            part_target_duration,
        }
    }

    /// Run the muxer loop, consuming frames from the registry.
    ///
    /// This method blocks until the stream ends or an error occurs.
    /// It should be spawned as a background task.
    pub async fn run(&self, registry: Arc<dyn PathRegistry>) -> anyhow::Result<()> {
        let (receiver, tracks) = registry
            .subscribe(&self.path)
            .await
            .map_err(|e| anyhow::anyhow!("Failed to subscribe to '{}': {}", self.path, e))?;

        let video_codec = Self::find_video_codec(&tracks);
        let clock_rate = Self::find_video_clock_rate(&tracks, &video_codec);
        let has_audio = Self::has_audio_track(&tracks);

        tracing::info!(
            path = %self.path,
            tracks = tracks.len(),
            clock_rate = clock_rate,
            has_audio = has_audio,
            video_codec = ?video_codec,
            format = ?self.segment_format,
            "HLS muxer started"
        );

        match self.segment_format {
            SegmentFormat::MpegTs => self.run_mpegts(receiver, clock_rate, has_audio, &video_codec).await,
            SegmentFormat::Fmp4 => self.run_fmp4(receiver, &tracks).await,
        }
    }

    /// Run the MPEG-TS muxing loop.
    async fn run_mpegts(
        &self,
        mut receiver: mtrx_core::StreamReceiver,
        clock_rate: u64,
        has_audio: bool,
        video_codec: &CodecType,
    ) -> anyhow::Result<()> {
        let mut sequence: u64 = 0;
        let mut current_builder = self.new_ts_builder(sequence, clock_rate, has_audio, video_codec);
        let mut segment_started = false;
        let mut partial_index: usize = 0;

        loop {
            match receiver.recv().await {
                Ok(unit) => {
                    match (unit.track_id, &unit.codec) {
                        // Video (track_id 0, H.264 or H.265)
                        (0, CodecType::H264) | (0, CodecType::H265) => {
                            // On keyframe: finalize current segment if it meets duration target
                            if unit.keyframe && segment_started {
                                let duration = current_builder.duration();
                                if duration >= self.target_duration {
                                    let segment = current_builder.finalize();
                                    tracing::debug!(
                                        path = %self.path,
                                        sequence = segment.sequence,
                                        duration = segment.duration,
                                        bytes = segment.data.len(),
                                        partials = segment.partials.len(),
                                        "MPEG-TS segment completed"
                                    );
                                    self.playlist_manager
                                        .add_segment(&self.path, segment)
                                        .await;

                                    sequence += 1;
                                    partial_index = 0;
                                    current_builder =
                                        self.new_ts_builder(sequence, clock_rate, has_audio, video_codec);
                                }
                            }

                            current_builder.add_video_frame_with_dts(
                                &unit.payload,
                                unit.pts,
                                unit.dts,
                                unit.keyframe,
                            );
                            segment_started = true;

                            // Check for LL-HLS partial flush
                            if self.part_target_duration.is_some() {
                                if let Some(partial) = current_builder.flush_partial() {
                                    self.playlist_manager
                                        .add_partial_segment(
                                            &self.path,
                                            sequence,
                                            partial_index,
                                            partial,
                                        )
                                        .await;
                                    partial_index += 1;
                                }
                            }
                        }
                        // Audio (track_id 1, AAC)
                        (1, CodecType::AAC) => {
                            if segment_started {
                                current_builder
                                    .add_audio_frame(&unit.payload, unit.pts, &unit.codec);
                            }
                        }
                        _ => {
                            // Skip unsupported tracks/codecs
                            continue;
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(
                        path = %self.path,
                        skipped = n,
                        "HLS muxer lagged, skipped frames"
                    );
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    tracing::info!(path = %self.path, "Stream closed, stopping muxer");
                    break;
                }
            }
        }

        // Finalize the last segment if it has data
        if !current_builder.is_empty() {
            let segment = current_builder.finalize();
            if segment.duration > 0.0 {
                self.playlist_manager
                    .add_segment(&self.path, segment)
                    .await;
            }
        }

        tracing::info!(path = %self.path, "HLS muxer stopped");
        Ok(())
    }

    /// Run the fMP4 muxing loop.
    async fn run_fmp4(
        &self,
        mut receiver: mtrx_core::StreamReceiver,
        tracks: &[TrackInfo],
    ) -> anyhow::Result<()> {
        let fmp4_tracks = Self::build_fmp4_track_configs(tracks);

        // Generate and store init segment
        {
            let init_builder = FMP4SegmentBuilder::new(fmp4_tracks.clone(), 0);
            let init_segment = init_builder.build_init_segment();
            self.playlist_manager
                .set_init_segment(&self.path, init_segment)
                .await;
            tracing::debug!(path = %self.path, "fMP4 init segment generated");
        }

        let mut sequence: u64 = 0;
        let mut current_builder = self.new_fmp4_builder(fmp4_tracks.clone(), sequence);
        let mut segment_started = false;
        let mut last_video_dts: u64 = 0;
        let mut partial_index: usize = 0;

        loop {
            match receiver.recv().await {
                Ok(unit) => {
                    let track_id = match (unit.track_id, &unit.codec) {
                        (0, CodecType::H264) | (0, CodecType::H265) => 1u32,
                        (1, CodecType::AAC) => 2u32,
                        _ => continue,
                    };

                    let dts = unit.dts.unwrap_or(unit.pts);
                    let cts_offset = (unit.pts as i64 - dts as i64) as i32;

                    // Determine sample duration (approximate)
                    let duration = if unit.track_id == 0 {
                        let dur = if last_video_dts > 0 && dts > last_video_dts {
                            (dts - last_video_dts) as u32
                        } else {
                            3000 // default ~33ms at 90kHz
                        };
                        last_video_dts = dts;
                        dur
                    } else {
                        1024 // typical AAC frame size at audio sample rate
                    };

                    // On video keyframe: finalize current segment
                    if unit.track_id == 0 && unit.keyframe && segment_started
                        && current_builder.duration() >= self.target_duration
                    {
                        let segment = current_builder.finalize();
                        tracing::debug!(
                            path = %self.path,
                            sequence = segment.sequence,
                            duration = segment.duration,
                            bytes = segment.data.len(),
                            "fMP4 segment completed"
                        );
                        self.playlist_manager
                            .add_fmp4_segment(&self.path, segment)
                            .await;

                        sequence += 1;
                        partial_index = 0;
                        current_builder =
                            self.new_fmp4_builder(fmp4_tracks.clone(), sequence);
                    }

                    current_builder.add_sample(FMP4Sample {
                        track_id,
                        data: unit.payload.clone(),
                        duration,
                        dts,
                        cts_offset,
                        is_sync: unit.keyframe,
                    });
                    segment_started = true;

                    // Check for LL-HLS partial flush
                    if self.part_target_duration.is_some() && unit.track_id == 0 {
                        if let Some(partial) = current_builder.flush_partial() {
                            self.playlist_manager
                                .add_partial_segment(
                                    &self.path,
                                    sequence,
                                    partial_index,
                                    partial,
                                )
                                .await;
                            partial_index += 1;
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(
                        path = %self.path,
                        skipped = n,
                        "HLS fMP4 muxer lagged"
                    );
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    tracing::info!(path = %self.path, "Stream closed, stopping fMP4 muxer");
                    break;
                }
            }
        }

        if !current_builder.is_empty() {
            let segment = current_builder.finalize();
            if segment.duration > 0.0 {
                self.playlist_manager
                    .add_fmp4_segment(&self.path, segment)
                    .await;
            }
        }

        tracing::info!(path = %self.path, "fMP4 muxer stopped");
        Ok(())
    }

    /// Create a new MPEG-TS segment builder with current configuration.
    fn new_ts_builder(
        &self,
        sequence: u64,
        clock_rate: u64,
        has_audio: bool,
        video_codec: &CodecType,
    ) -> SegmentBuilder {
        let mut builder = if let Some(part_dur) = self.part_target_duration {
            SegmentBuilder::with_part_duration(sequence, clock_rate, part_dur)
        } else {
            SegmentBuilder::new(sequence, clock_rate)
        };
        builder.set_has_audio(has_audio);
        builder.set_video_codec(video_codec.clone());
        builder
    }

    /// Create a new fMP4 segment builder with current configuration.
    fn new_fmp4_builder(
        &self,
        tracks: Vec<FMP4TrackConfig>,
        sequence: u64,
    ) -> FMP4SegmentBuilder {
        if let Some(part_dur) = self.part_target_duration {
            FMP4SegmentBuilder::with_part_duration(tracks, sequence, part_dur)
        } else {
            FMP4SegmentBuilder::new(tracks, sequence)
        }
    }

    /// Build fMP4 track configurations from TrackInfo.
    fn build_fmp4_track_configs(tracks: &[TrackInfo]) -> Vec<FMP4TrackConfig> {
        tracks
            .iter()
            .filter_map(|t| {
                let (track_id, timescale) = match (&t.codec, t.track_id) {
                    (CodecType::H264, 0) | (CodecType::H265, 0) => (1u32, t.clock_rate),
                    (CodecType::AAC, 1) => (2u32, t.sample_rate.unwrap_or(t.clock_rate)),
                    _ => return None,
                };
                Some(FMP4TrackConfig {
                    track_id,
                    codec: t.codec.clone(),
                    timescale,
                    width: t.width,
                    height: t.height,
                    channels: t.channels,
                    extra_data: t.extra_data.clone(),
                })
            })
            .collect()
    }

    /// Find the video codec for the first video track.
    fn find_video_codec(tracks: &[TrackInfo]) -> CodecType {
        tracks
            .iter()
            .find(|t| t.track_id == 0 && matches!(t.codec, CodecType::H264 | CodecType::H265))
            .map(|t| t.codec.clone())
            .unwrap_or(CodecType::H264)
    }

    /// Find the clock rate for the first video track, defaulting to 90000.
    fn find_video_clock_rate(tracks: &[TrackInfo], video_codec: &CodecType) -> u64 {
        tracks
            .iter()
            .find(|t| t.codec == *video_codec && t.track_id == 0)
            .map(|t| t.clock_rate as u64)
            .unwrap_or(90000)
    }

    /// Check if there is an audio track in the stream.
    fn has_audio_track(tracks: &[TrackInfo]) -> bool {
        tracks
            .iter()
            .any(|t| t.track_id == 1 && matches!(t.codec, CodecType::AAC))
    }
}

/// Handle for a running muxer task.
struct MuxerHandle {
    /// Task join handle.
    task: JoinHandle<()>,
    /// Cancellation token.
    cancel_tx: tokio::sync::oneshot::Sender<()>,
}

/// Manages muxer instances across all active paths.
///
/// Provides start/stop control for per-path muxers and owns
/// the shared `PlaylistManager`.
pub struct MuxerManager {
    /// Active muxer handles keyed by path.
    muxers: RwLock<HashMap<String, Arc<Mutex<Option<MuxerHandle>>>>>,
    /// Shared playlist manager.
    playlist_manager: Arc<PlaylistManager>,
    /// Target segment duration.
    target_duration: f64,
}

impl MuxerManager {
    /// Create a new muxer manager with default MPEG-TS format.
    pub fn new(target_duration: f64) -> Self {
        Self {
            muxers: RwLock::new(HashMap::new()),
            playlist_manager: Arc::new(PlaylistManager::new(target_duration)),
            target_duration,
        }
    }

    /// Create a muxer manager with specific format and LL-HLS configuration.
    pub fn with_config(
        target_duration: f64,
        segment_format: SegmentFormat,
        part_target_duration: Option<f64>,
    ) -> Self {
        Self {
            muxers: RwLock::new(HashMap::new()),
            playlist_manager: Arc::new(PlaylistManager::with_config(
                target_duration,
                segment_format,
                part_target_duration,
            )),
            target_duration,
        }
    }

    /// Get a reference to the shared playlist manager.
    pub fn playlist_manager(&self) -> &Arc<PlaylistManager> {
        &self.playlist_manager
    }

    /// Start a muxer for the given path.
    ///
    /// If a muxer is already running for this path, this is a no-op.
    pub async fn start_muxer(&self, path: &str, registry: Arc<dyn PathRegistry>) {
        {
            let muxers = self.muxers.read().await;
            if muxers.contains_key(path) {
                tracing::debug!(path = path, "Muxer already running");
                return;
            }
        }

        let muxer = HlsMuxer::new(
            path.to_string(),
            self.target_duration,
            self.playlist_manager.clone(),
        );

        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel::<()>();

        let path_owned = path.to_string();
        let task = tokio::spawn(async move {
            tokio::select! {
                result = muxer.run(registry) => {
                    if let Err(e) = result {
                        tracing::error!(path = %path_owned, error = %e, "Muxer error");
                    }
                }
                _ = cancel_rx => {
                    tracing::info!(path = %path_owned, "Muxer cancelled");
                }
            }
        });

        let handle = MuxerHandle { task, cancel_tx };

        let mut muxers = self.muxers.write().await;
        muxers.insert(path.to_string(), Arc::new(Mutex::new(Some(handle))));
    }

    /// Stop the muxer for the given path.
    pub async fn stop_muxer(&self, path: &str) {
        let handle_arc = {
            let mut muxers = self.muxers.write().await;
            muxers.remove(path)
        };

        if let Some(handle_arc) = handle_arc {
            let mut handle_lock = handle_arc.lock().await;
            if let Some(handle) = handle_lock.take() {
                let _ = handle.cancel_tx.send(());
                handle.task.abort();
            }
        }

        self.playlist_manager.remove_path(path).await;

        tracing::info!(path = path, "Muxer stopped and path removed");
    }

    /// Stop all running muxers.
    pub async fn stop_all(&self) {
        let paths: Vec<String> = {
            let muxers = self.muxers.read().await;
            muxers.keys().cloned().collect()
        };

        for path in paths {
            self.stop_muxer(&path).await;
        }
    }

    /// Check if a muxer is running for the given path.
    pub async fn is_running(&self, path: &str) -> bool {
        let muxers = self.muxers.read().await;
        muxers.contains_key(path)
    }

    /// List all paths with active muxers.
    pub async fn active_paths(&self) -> Vec<String> {
        let muxers = self.muxers.read().await;
        muxers.keys().cloned().collect()
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockPathRegistry;

    #[test]
    fn test_find_video_clock_rate_default() {
        let tracks = vec![];
        let codec = HlsMuxer::find_video_codec(&tracks);
        assert_eq!(HlsMuxer::find_video_clock_rate(&tracks, &codec), 90000);
    }

    #[test]
    fn test_find_video_clock_rate_from_tracks() {
        let tracks = vec![TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 48000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }];
        let codec = HlsMuxer::find_video_codec(&tracks);
        assert_eq!(HlsMuxer::find_video_clock_rate(&tracks, &codec), 48000);
    }

    #[test]
    fn test_find_video_clock_rate_skips_audio() {
        let tracks = vec![TrackInfo {
            track_id: 1,
            codec: CodecType::AAC,
            clock_rate: 44100,
            width: None,
            height: None,
            sample_rate: Some(44100),
            channels: Some(2),
            extra_data: None,
        }];
        let codec = HlsMuxer::find_video_codec(&tracks);
        assert_eq!(HlsMuxer::find_video_clock_rate(&tracks, &codec), 90000);
    }

    #[test]
    fn test_find_video_codec_h265() {
        let tracks = vec![TrackInfo {
            track_id: 0,
            codec: CodecType::H265,
            clock_rate: 90000,
            width: Some(3840),
            height: Some(2160),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }];
        assert_eq!(HlsMuxer::find_video_codec(&tracks), CodecType::H265);
    }

    #[test]
    fn test_build_fmp4_track_configs_h265() {
        let tracks = vec![
            TrackInfo {
                track_id: 0,
                codec: CodecType::H265,
                clock_rate: 90000,
                width: Some(3840),
                height: Some(2160),
                sample_rate: None,
                channels: None,
                extra_data: None,
            },
            TrackInfo {
                track_id: 1,
                codec: CodecType::AAC,
                clock_rate: 44100,
                width: None,
                height: None,
                sample_rate: Some(44100),
                channels: Some(2),
                extra_data: None,
            },
        ];

        let configs = HlsMuxer::build_fmp4_track_configs(&tracks);
        assert_eq!(configs.len(), 2);
        assert_eq!(configs[0].codec, CodecType::H265);
        assert_eq!(configs[0].width, Some(3840));
    }

    #[test]
    fn test_has_audio_track() {
        let tracks_no_audio = vec![TrackInfo {
            track_id: 0,
            codec: CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
            extra_data: None,
        }];
        assert!(!HlsMuxer::has_audio_track(&tracks_no_audio));

        let tracks_with_audio = vec![
            TrackInfo {
                track_id: 0,
                codec: CodecType::H264,
                clock_rate: 90000,
                width: Some(1920),
                height: Some(1080),
                sample_rate: None,
                channels: None,
                extra_data: None,
            },
            TrackInfo {
                track_id: 1,
                codec: CodecType::AAC,
                clock_rate: 44100,
                width: None,
                height: None,
                sample_rate: Some(44100),
                channels: Some(2),
                extra_data: None,
            },
        ];
        assert!(HlsMuxer::has_audio_track(&tracks_with_audio));
    }

    #[test]
    fn test_build_fmp4_track_configs() {
        let tracks = vec![
            TrackInfo {
                track_id: 0,
                codec: CodecType::H264,
                clock_rate: 90000,
                width: Some(1920),
                height: Some(1080),
                sample_rate: None,
                channels: None,
                extra_data: None,
            },
            TrackInfo {
                track_id: 1,
                codec: CodecType::AAC,
                clock_rate: 44100,
                width: None,
                height: None,
                sample_rate: Some(44100),
                channels: Some(2),
                extra_data: None,
            },
        ];

        let configs = HlsMuxer::build_fmp4_track_configs(&tracks);
        assert_eq!(configs.len(), 2);
        assert_eq!(configs[0].track_id, 1);
        assert_eq!(configs[0].timescale, 90000);
        assert_eq!(configs[1].track_id, 2);
        assert_eq!(configs[1].timescale, 44100);
    }

    #[tokio::test]
    async fn test_muxer_manager_lifecycle() {
        let mgr = MuxerManager::new(6.0);
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        mgr.start_muxer("cam-01", registry.clone()).await;
        assert!(mgr.is_running("cam-01").await);

        tokio::time::sleep(std::time::Duration::from_millis(50)).await;

        mgr.stop_muxer("cam-01").await;
        assert!(!mgr.is_running("cam-01").await);
    }

    #[tokio::test]
    async fn test_muxer_manager_stop_all() {
        let mgr = MuxerManager::new(6.0);
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;
        registry.add_test_stream("cam-02").await;

        mgr.start_muxer("cam-01", registry.clone()).await;
        mgr.start_muxer("cam-02", registry.clone()).await;

        assert_eq!(mgr.active_paths().await.len(), 2);

        mgr.stop_all().await;
        assert!(mgr.active_paths().await.is_empty());
    }

    #[tokio::test]
    async fn test_muxer_manager_duplicate_start() {
        let mgr = MuxerManager::new(6.0);
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        mgr.start_muxer("cam-01", registry.clone()).await;
        mgr.start_muxer("cam-01", registry.clone()).await;

        assert_eq!(mgr.active_paths().await.len(), 1);

        mgr.stop_all().await;
    }

    #[tokio::test]
    async fn test_muxer_manager_stop_nonexistent() {
        let mgr = MuxerManager::new(6.0);
        mgr.stop_muxer("nonexistent").await;
    }

    #[tokio::test]
    async fn test_muxer_manager_with_fmp4_config() {
        let mgr = MuxerManager::with_config(6.0, SegmentFormat::Fmp4, Some(0.5));
        assert_eq!(
            *mgr.playlist_manager().segment_format(),
            SegmentFormat::Fmp4
        );
        assert_eq!(mgr.playlist_manager().part_target_duration(), Some(0.5));
    }
}

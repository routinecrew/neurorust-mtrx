//! M3U8 playlist management.
//!
//! Handles generation and maintenance of HLS playlists:
//! - `MediaPlaylist` — sliding window of segments with M3U8 rendering
//! - `MasterPlaylist` — top-level playlist for multi-quality streams
//! - `PlaylistManager` — thread-safe per-path playlist state management
//! - LL-HLS support with partial segments, blocking reload, and preload hints
//! - fMP4 support with EXT-X-MAP for init segments

use std::collections::HashMap;
use std::sync::Arc;
use tokio::sync::RwLock;

use crate::segment::{FMP4InitSegment, FMP4MediaSegment, PartialSegment, TsSegment};

/// Default number of segments to retain in the sliding window.
const DEFAULT_MAX_SEGMENTS: usize = 5;

/// Default HLS version (3 for basic, 6 for LL-HLS/fMP4).
const HLS_VERSION_BASIC: u8 = 3;

/// HLS version required for LL-HLS and fMP4 features.
const HLS_VERSION_LLHLS: u8 = 6;

/// Segment format for playlist rendering.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SegmentFormat {
    /// MPEG-TS segments (.ts extension).
    MpegTs,
    /// Fragmented MP4 segments (.m4s extension with init.mp4).
    Fmp4,
}

impl SegmentFormat {
    /// Parse from string ("mpegts" or "fmp4").
    pub fn parse(s: &str) -> Self {
        match s.to_lowercase().as_str() {
            "fmp4" | "frag_mp4" | "cmaf" => Self::Fmp4,
            _ => Self::MpegTs,
        }
    }

    /// File extension for segment URIs.
    pub fn extension(&self) -> &str {
        match self {
            Self::MpegTs => "ts",
            Self::Fmp4 => "m4s",
        }
    }
}

/// LL-HLS configuration for a media playlist.
#[derive(Clone, Debug)]
pub struct LlHlsConfig {
    /// Target duration for each partial segment in seconds.
    pub part_target_duration: f64,
}

/// A single entry in a media playlist representing one segment.
#[derive(Clone, Debug)]
pub struct SegmentEntry {
    /// Segment duration in seconds.
    pub duration: f64,
    /// Segment sequence number.
    pub sequence: u64,
    /// URI for this segment (e.g., "0001.ts" or "0001.m4s").
    pub uri: String,
    /// Partial segments within this segment (LL-HLS).
    pub partials: Vec<PartialEntry>,
}

/// A partial segment entry for LL-HLS.
#[derive(Clone, Debug)]
pub struct PartialEntry {
    /// Duration of this partial in seconds.
    pub duration: f64,
    /// URI for this partial (e.g., "seg0_part0.ts").
    pub uri: String,
    /// Whether this partial starts with a keyframe.
    pub independent: bool,
}

/// An HLS media playlist (per-path).
///
/// Maintains a sliding window of recent segments and renders
/// to the M3U8 text format. Supports LL-HLS and fMP4 modes.
#[derive(Clone, Debug)]
pub struct MediaPlaylist {
    /// Target segment duration in seconds (used for #EXT-X-TARGETDURATION).
    pub target_duration: u64,
    /// Ordered list of segment entries (oldest first).
    segments: Vec<SegmentEntry>,
    /// Maximum segments to keep in the sliding window.
    max_segments: usize,
    /// Media sequence number of the first segment in the list.
    media_sequence: u64,
    /// Segment format.
    segment_format: SegmentFormat,
    /// LL-HLS configuration (None = disabled).
    ll_hls: Option<LlHlsConfig>,
    /// Current preload hint (next expected partial URI).
    preload_hint: Option<String>,
}

impl MediaPlaylist {
    /// Create a new empty media playlist.
    ///
    /// `target_duration` is the maximum segment duration, rounded up, in seconds.
    pub fn new(target_duration: u64) -> Self {
        Self {
            target_duration,
            segments: Vec::new(),
            max_segments: DEFAULT_MAX_SEGMENTS,
            media_sequence: 0,
            segment_format: SegmentFormat::MpegTs,
            ll_hls: None,
            preload_hint: None,
        }
    }

    /// Create a media playlist with a custom sliding window size.
    pub fn with_max_segments(target_duration: u64, max_segments: usize) -> Self {
        Self {
            target_duration,
            segments: Vec::new(),
            max_segments: max_segments.max(1),
            media_sequence: 0,
            segment_format: SegmentFormat::MpegTs,
            ll_hls: None,
            preload_hint: None,
        }
    }

    /// Configure the segment format.
    pub fn set_segment_format(&mut self, format: SegmentFormat) {
        self.segment_format = format;
    }

    /// Enable LL-HLS with the given part target duration.
    pub fn enable_ll_hls(&mut self, part_target_duration: f64) {
        self.ll_hls = Some(LlHlsConfig {
            part_target_duration,
        });
    }

    /// Set the preload hint URI for the next expected partial.
    pub fn set_preload_hint(&mut self, uri: Option<String>) {
        self.preload_hint = uri;
    }

    /// Add a completed MPEG-TS segment to the playlist.
    ///
    /// If the sliding window is full, the oldest segment is removed
    /// and the media sequence number is incremented.
    pub fn add_segment(&mut self, segment: &TsSegment) {
        let ext = self.segment_format.extension();
        let partials = segment
            .partials
            .iter()
            .enumerate()
            .map(|(i, p)| PartialEntry {
                duration: p.duration_secs,
                uri: format!("seg{}_part{}.{}", segment.sequence, i, ext),
                independent: p.independent,
            })
            .collect();

        let entry = SegmentEntry {
            duration: segment.duration,
            sequence: segment.sequence,
            uri: format!("{:04}.{}", segment.sequence, ext),
            partials,
        };

        self.segments.push(entry);

        while self.segments.len() > self.max_segments {
            self.segments.remove(0);
            self.media_sequence += 1;
        }

        let rounded_up = segment.duration.ceil() as u64;
        if rounded_up > self.target_duration {
            self.target_duration = rounded_up;
        }

        // Update preload hint
        let next_part_idx = segment.partials.len();
        self.preload_hint = Some(format!(
            "seg{}_part{}.{}",
            segment.sequence, next_part_idx, ext
        ));
    }

    /// Add a completed fMP4 segment to the playlist.
    pub fn add_fmp4_segment(&mut self, segment: &FMP4MediaSegment) {
        let partials = segment
            .partials
            .iter()
            .enumerate()
            .map(|(i, p)| PartialEntry {
                duration: p.duration_secs,
                uri: format!("seg{}_part{}.m4s", segment.sequence, i),
                independent: p.independent,
            })
            .collect();

        let entry = SegmentEntry {
            duration: segment.duration,
            sequence: segment.sequence,
            uri: format!("{:04}.m4s", segment.sequence),
            partials,
        };

        self.segments.push(entry);

        while self.segments.len() > self.max_segments {
            self.segments.remove(0);
            self.media_sequence += 1;
        }

        let rounded_up = segment.duration.ceil() as u64;
        if rounded_up > self.target_duration {
            self.target_duration = rounded_up;
        }

        let next_part_idx = segment.partials.len();
        self.preload_hint = Some(format!(
            "seg{}_part{}.m4s",
            segment.sequence, next_part_idx
        ));
    }

    /// Number of segments currently in the playlist.
    pub fn segment_count(&self) -> usize {
        self.segments.len()
    }

    /// Get the current media sequence number.
    pub fn media_sequence(&self) -> u64 {
        self.media_sequence
    }

    /// Get all segment entries.
    pub fn segments(&self) -> &[SegmentEntry] {
        &self.segments
    }

    /// Get the latest segment sequence number.
    pub fn latest_sequence(&self) -> Option<u64> {
        self.segments.last().map(|s| s.sequence)
    }

    /// Get the total number of partials in the latest segment.
    pub fn latest_part_count(&self) -> usize {
        self.segments
            .last()
            .map(|s| s.partials.len())
            .unwrap_or(0)
    }

    /// Render the playlist to an M3U8 string.
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(1024);

        let version = if self.ll_hls.is_some() || self.segment_format == SegmentFormat::Fmp4 {
            HLS_VERSION_LLHLS
        } else {
            HLS_VERSION_BASIC
        };

        out.push_str("#EXTM3U\n");
        out.push_str(&format!("#EXT-X-VERSION:{}\n", version));
        out.push_str(&format!("#EXT-X-TARGETDURATION:{}\n", self.target_duration));
        out.push_str(&format!(
            "#EXT-X-MEDIA-SEQUENCE:{}\n",
            self.media_sequence
        ));

        // LL-HLS tags
        if let Some(ref ll) = self.ll_hls {
            let hold_back = ll.part_target_duration * 3.0;
            out.push_str(&format!(
                "#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK={:.1}\n",
                hold_back
            ));
            out.push_str(&format!(
                "#EXT-X-PART-INF:PART-TARGET={:.1}\n",
                ll.part_target_duration
            ));
        }

        // fMP4 init segment
        if self.segment_format == SegmentFormat::Fmp4 {
            out.push_str("#EXT-X-MAP:URI=\"init.mp4\"\n");
        }

        for entry in &self.segments {
            // Partial segment tags (LL-HLS)
            for partial in &entry.partials {
                out.push_str(&format!(
                    "#EXT-X-PART:DURATION={:.3},URI=\"{}\"",
                    partial.duration, partial.uri
                ));
                if partial.independent {
                    out.push_str(",INDEPENDENT=YES");
                }
                out.push('\n');
            }

            out.push_str(&format!("#EXTINF:{:.3},\n", entry.duration));
            out.push_str(&entry.uri);
            out.push('\n');
        }

        // Preload hint for LL-HLS
        if self.ll_hls.is_some() {
            if let Some(ref hint) = self.preload_hint {
                out.push_str(&format!(
                    "#EXT-X-PRELOAD-HINT:TYPE=PART,URI=\"{}\"\n",
                    hint
                ));
            }
        }

        out
    }
}

/// A basic HLS master playlist.
///
/// Lists variant streams (e.g., different bitrates/resolutions).
#[derive(Clone, Debug)]
pub struct MasterPlaylist {
    /// Variant stream entries.
    variants: Vec<VariantEntry>,
}

/// A single variant stream entry in a master playlist.
#[derive(Clone, Debug)]
pub struct VariantEntry {
    /// Bandwidth in bits per second.
    pub bandwidth: u64,
    /// Optional resolution string (e.g., "1920x1080").
    pub resolution: Option<String>,
    /// URI to the media playlist.
    pub uri: String,
}

impl MasterPlaylist {
    /// Create a new empty master playlist.
    pub fn new() -> Self {
        Self {
            variants: Vec::new(),
        }
    }

    /// Add a variant stream.
    pub fn add_variant(&mut self, bandwidth: u64, resolution: Option<String>, uri: String) {
        self.variants.push(VariantEntry {
            bandwidth,
            resolution,
            uri,
        });
    }

    /// Render the master playlist to an M3U8 string.
    pub fn render(&self) -> String {
        let mut out = String::with_capacity(256);

        out.push_str("#EXTM3U\n");

        for variant in &self.variants {
            out.push_str("#EXT-X-STREAM-INF:");
            out.push_str(&format!("BANDWIDTH={}", variant.bandwidth));
            if let Some(ref res) = variant.resolution {
                out.push_str(&format!(",RESOLUTION={}", res));
            }
            out.push('\n');
            out.push_str(&variant.uri);
            out.push('\n');
        }

        out
    }
}

impl Default for MasterPlaylist {
    fn default() -> Self {
        Self::new()
    }
}

/// Thread-safe playlist manager for all active paths.
///
/// Stores per-path media playlists and segment data, allowing
/// concurrent reads from HTTP handlers and writes from muxers.
/// Supports MPEG-TS segments, fMP4 segments, partial segments,
/// and init segments.
pub struct PlaylistManager {
    /// Per-path media playlists.
    playlists: RwLock<HashMap<String, MediaPlaylist>>,
    /// Per-path MPEG-TS segment data, keyed by (path, sequence).
    segments: RwLock<HashMap<(String, u64), Arc<TsSegment>>>,
    /// Per-path fMP4 media segment data, keyed by (path, sequence).
    fmp4_segments: RwLock<HashMap<(String, u64), Arc<FMP4MediaSegment>>>,
    /// Per-path fMP4 init segment.
    init_segments: RwLock<HashMap<String, Arc<FMP4InitSegment>>>,
    /// Per-path partial segment data, keyed by (path, segment_seq, part_index).
    partial_segments: RwLock<HashMap<(String, u64, usize), Arc<PartialSegment>>>,
    /// Target segment duration in seconds.
    target_duration: f64,
    /// Segment format.
    segment_format: SegmentFormat,
    /// LL-HLS part target duration (None = disabled).
    part_target_duration: Option<f64>,
    /// Notify channel for new partials/segments (LL-HLS blocking reload).
    notify: tokio::sync::Notify,
}

impl PlaylistManager {
    /// Create a new playlist manager.
    pub fn new(target_duration: f64) -> Self {
        Self {
            playlists: RwLock::new(HashMap::new()),
            segments: RwLock::new(HashMap::new()),
            fmp4_segments: RwLock::new(HashMap::new()),
            init_segments: RwLock::new(HashMap::new()),
            partial_segments: RwLock::new(HashMap::new()),
            target_duration,
            segment_format: SegmentFormat::MpegTs,
            part_target_duration: None,
            notify: tokio::sync::Notify::new(),
        }
    }

    /// Create a playlist manager with LL-HLS and format configuration.
    pub fn with_config(
        target_duration: f64,
        segment_format: SegmentFormat,
        part_target_duration: Option<f64>,
    ) -> Self {
        Self {
            playlists: RwLock::new(HashMap::new()),
            segments: RwLock::new(HashMap::new()),
            fmp4_segments: RwLock::new(HashMap::new()),
            init_segments: RwLock::new(HashMap::new()),
            partial_segments: RwLock::new(HashMap::new()),
            target_duration,
            segment_format,
            part_target_duration,
            notify: tokio::sync::Notify::new(),
        }
    }

    /// Get the segment format.
    pub fn segment_format(&self) -> &SegmentFormat {
        &self.segment_format
    }

    /// Get the part target duration (if LL-HLS is enabled).
    pub fn part_target_duration(&self) -> Option<f64> {
        self.part_target_duration
    }

    /// Register a completed MPEG-TS segment for the given path.
    pub async fn add_segment(&self, path: &str, segment: TsSegment) {
        let segment_arc = Arc::new(segment.clone());

        // Store partial segments
        for (i, partial) in segment.partials.iter().enumerate() {
            let mut parts = self.partial_segments.write().await;
            parts.insert(
                (path.to_string(), segment.sequence, i),
                Arc::new(partial.clone()),
            );
        }

        // Store segment data
        {
            let mut segs = self.segments.write().await;
            segs.insert((path.to_string(), segment.sequence), segment_arc);
        }

        // Update playlist
        {
            let mut playlists = self.playlists.write().await;
            let playlist = playlists
                .entry(path.to_string())
                .or_insert_with(|| {
                    let mut p = MediaPlaylist::new(self.target_duration.ceil() as u64);
                    p.set_segment_format(self.segment_format.clone());
                    if let Some(part_dur) = self.part_target_duration {
                        p.enable_ll_hls(part_dur);
                    }
                    p
                });
            playlist.add_segment(&segment);
        }

        self.cleanup_old_segments(path).await;
        self.notify.notify_waiters();

        tracing::debug!(
            path = path,
            sequence = segment.sequence,
            duration = segment.duration,
            partials = segment.partials.len(),
            "Segment added to playlist"
        );
    }

    /// Register a completed fMP4 segment for the given path.
    pub async fn add_fmp4_segment(&self, path: &str, segment: FMP4MediaSegment) {
        let segment_arc = Arc::new(segment.clone());

        // Store partial segments
        for (i, partial) in segment.partials.iter().enumerate() {
            let mut parts = self.partial_segments.write().await;
            parts.insert(
                (path.to_string(), segment.sequence, i),
                Arc::new(partial.clone()),
            );
        }

        {
            let mut segs = self.fmp4_segments.write().await;
            segs.insert((path.to_string(), segment.sequence), segment_arc);
        }

        {
            let mut playlists = self.playlists.write().await;
            let playlist = playlists
                .entry(path.to_string())
                .or_insert_with(|| {
                    let mut p = MediaPlaylist::new(self.target_duration.ceil() as u64);
                    p.set_segment_format(SegmentFormat::Fmp4);
                    if let Some(part_dur) = self.part_target_duration {
                        p.enable_ll_hls(part_dur);
                    }
                    p
                });
            playlist.add_fmp4_segment(&segment);
        }

        self.cleanup_old_fmp4_segments(path).await;
        self.notify.notify_waiters();

        tracing::debug!(
            path = path,
            sequence = segment.sequence,
            duration = segment.duration,
            "fMP4 segment added to playlist"
        );
    }

    /// Store an fMP4 init segment for the given path.
    pub async fn set_init_segment(&self, path: &str, init: FMP4InitSegment) {
        let mut inits = self.init_segments.write().await;
        inits.insert(path.to_string(), Arc::new(init));
    }

    /// Get the fMP4 init segment for a path.
    pub async fn get_init_segment(&self, path: &str) -> Option<Arc<FMP4InitSegment>> {
        let inits = self.init_segments.read().await;
        inits.get(path).cloned()
    }

    /// Store a partial segment notification (for LL-HLS blocking reload).
    pub async fn add_partial_segment(
        &self,
        path: &str,
        segment_seq: u64,
        part_index: usize,
        partial: PartialSegment,
    ) {
        let mut parts = self.partial_segments.write().await;
        parts.insert(
            (path.to_string(), segment_seq, part_index),
            Arc::new(partial),
        );
        drop(parts);
        self.notify.notify_waiters();
    }

    /// Get a partial segment by path, segment sequence, and part index.
    pub async fn get_partial_segment(
        &self,
        path: &str,
        segment_seq: u64,
        part_index: usize,
    ) -> Option<Arc<PartialSegment>> {
        let parts = self.partial_segments.read().await;
        parts
            .get(&(path.to_string(), segment_seq, part_index))
            .cloned()
    }

    /// Wait for a specific MSN/part to become available (LL-HLS blocking reload).
    ///
    /// Returns the playlist string when the requested MSN/part is available,
    /// or after timeout (3x part target duration).
    pub async fn wait_for_segment(
        &self,
        path: &str,
        msn: u64,
        part: Option<usize>,
    ) -> Option<String> {
        let timeout_secs = self
            .part_target_duration
            .map(|d| d * 3.0)
            .unwrap_or(3.0);
        let timeout = std::time::Duration::from_secs_f64(timeout_secs);

        let deadline = tokio::time::Instant::now() + timeout;

        loop {
            // Check if the requested data is available
            {
                let playlists = self.playlists.read().await;
                if let Some(playlist) = playlists.get(path) {
                    let latest_seq = playlist.latest_sequence().unwrap_or(0);

                    let available = if let Some(part_idx) = part {
                        // Check if the specific partial is available
                        if latest_seq > msn {
                            true
                        } else if latest_seq == msn {
                            playlist.latest_part_count() > part_idx
                        } else {
                            false
                        }
                    } else {
                        latest_seq >= msn
                    };

                    if available {
                        return Some(playlist.render());
                    }
                }
            }

            // Wait for notification or timeout
            if tokio::time::Instant::now() >= deadline {
                let playlists = self.playlists.read().await;
                return playlists.get(path).map(|p| p.render());
            }

            tokio::select! {
                _ = self.notify.notified() => continue,
                _ = tokio::time::sleep_until(deadline) => {
                    let playlists = self.playlists.read().await;
                    return playlists.get(path).map(|p| p.render());
                }
            }
        }
    }

    /// Get the M3U8 playlist string for a path.
    pub async fn get_playlist(&self, path: &str) -> Option<String> {
        let playlists = self.playlists.read().await;
        playlists.get(path).map(|p| p.render())
    }

    /// Get MPEG-TS segment data by path and sequence number.
    pub async fn get_segment(&self, path: &str, sequence: u64) -> Option<Arc<TsSegment>> {
        let segs = self.segments.read().await;
        segs.get(&(path.to_string(), sequence)).cloned()
    }

    /// Get fMP4 segment data by path and sequence number.
    pub async fn get_fmp4_segment(
        &self,
        path: &str,
        sequence: u64,
    ) -> Option<Arc<FMP4MediaSegment>> {
        let segs = self.fmp4_segments.read().await;
        segs.get(&(path.to_string(), sequence)).cloned()
    }

    /// Check if a path has an active playlist.
    pub async fn has_path(&self, path: &str) -> bool {
        let playlists = self.playlists.read().await;
        playlists.contains_key(path)
    }

    /// Remove a path and all its segments.
    pub async fn remove_path(&self, path: &str) {
        let sequences: Vec<u64> = {
            let playlists = self.playlists.read().await;
            if let Some(playlist) = playlists.get(path) {
                playlist.segments().iter().map(|s| s.sequence).collect()
            } else {
                Vec::new()
            }
        };

        {
            let mut segs = self.segments.write().await;
            for seq in &sequences {
                segs.remove(&(path.to_string(), *seq));
            }
        }

        {
            let mut segs = self.fmp4_segments.write().await;
            for seq in &sequences {
                segs.remove(&(path.to_string(), *seq));
            }
        }

        {
            let mut inits = self.init_segments.write().await;
            inits.remove(path);
        }

        {
            let mut parts = self.partial_segments.write().await;
            parts.retain(|(p, _, _), _| p != path);
        }

        {
            let mut playlists = self.playlists.write().await;
            playlists.remove(path);
        }
    }

    /// Remove MPEG-TS segments that are no longer referenced by the playlist.
    async fn cleanup_old_segments(&self, path: &str) {
        let active_sequences: Vec<u64> = {
            let playlists = self.playlists.read().await;
            match playlists.get(path) {
                Some(playlist) => playlist.segments().iter().map(|s| s.sequence).collect(),
                None => return,
            }
        };

        let mut segs = self.segments.write().await;
        segs.retain(|(p, seq), _| {
            if p == path {
                active_sequences.contains(seq)
            } else {
                true
            }
        });

        // Also clean up old partials
        let mut parts = self.partial_segments.write().await;
        parts.retain(|(p, seq, _), _| {
            if p == path {
                active_sequences.contains(seq)
            } else {
                true
            }
        });
    }

    /// Remove fMP4 segments that are no longer referenced.
    async fn cleanup_old_fmp4_segments(&self, path: &str) {
        let active_sequences: Vec<u64> = {
            let playlists = self.playlists.read().await;
            match playlists.get(path) {
                Some(playlist) => playlist.segments().iter().map(|s| s.sequence).collect(),
                None => return,
            }
        };

        let mut segs = self.fmp4_segments.write().await;
        segs.retain(|(p, seq), _| {
            if p == path {
                active_sequences.contains(seq)
            } else {
                true
            }
        });

        let mut parts = self.partial_segments.write().await;
        parts.retain(|(p, seq, _), _| {
            if p == path {
                active_sequences.contains(seq)
            } else {
                true
            }
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;

    fn make_segment(seq: u64, duration: f64) -> TsSegment {
        TsSegment {
            data: Bytes::from(vec![0u8; 188]),
            duration,
            sequence: seq,
            partials: Vec::new(),
        }
    }

    fn make_segment_with_partials(seq: u64, duration: f64, num_partials: usize) -> TsSegment {
        let partials = (0..num_partials)
            .map(|i| PartialSegment {
                data: Bytes::from(vec![0u8; 94]),
                duration_secs: duration / num_partials as f64,
                independent: i == 0,
            })
            .collect();
        TsSegment {
            data: Bytes::from(vec![0u8; 188]),
            duration,
            sequence: seq,
            partials,
        }
    }

    fn make_fmp4_segment(seq: u64, duration: f64) -> FMP4MediaSegment {
        FMP4MediaSegment {
            data: Bytes::from(vec![0u8; 256]),
            duration,
            sequence: seq,
            partials: Vec::new(),
        }
    }

    #[test]
    fn test_media_playlist_empty() {
        let playlist = MediaPlaylist::new(6);
        let m3u8 = playlist.render();
        assert!(m3u8.contains("#EXTM3U"));
        assert!(m3u8.contains("#EXT-X-TARGETDURATION:6"));
        assert!(m3u8.contains("#EXT-X-MEDIA-SEQUENCE:0"));
        assert!(!m3u8.contains("#EXTINF"));
    }

    #[test]
    fn test_media_playlist_add_segments() {
        let mut playlist = MediaPlaylist::new(6);
        playlist.add_segment(&make_segment(0, 5.5));
        playlist.add_segment(&make_segment(1, 6.0));

        let m3u8 = playlist.render();
        assert!(m3u8.contains("#EXTINF:5.500,"));
        assert!(m3u8.contains("0000.ts"));
        assert!(m3u8.contains("#EXTINF:6.000,"));
        assert!(m3u8.contains("0001.ts"));
        assert_eq!(playlist.segment_count(), 2);
    }

    #[test]
    fn test_media_playlist_sliding_window() {
        let mut playlist = MediaPlaylist::with_max_segments(6, 3);

        for i in 0..5 {
            playlist.add_segment(&make_segment(i, 6.0));
        }

        assert_eq!(playlist.segment_count(), 3);
        assert_eq!(playlist.media_sequence(), 2);

        let m3u8 = playlist.render();
        assert!(m3u8.contains("#EXT-X-MEDIA-SEQUENCE:2"));
        assert!(!m3u8.contains("0000.ts"));
        assert!(!m3u8.contains("0001.ts"));
        assert!(m3u8.contains("0002.ts"));
        assert!(m3u8.contains("0003.ts"));
        assert!(m3u8.contains("0004.ts"));
    }

    #[test]
    fn test_media_playlist_target_duration_updates() {
        let mut playlist = MediaPlaylist::new(6);
        playlist.add_segment(&make_segment(0, 7.5));
        assert_eq!(playlist.target_duration, 8);
    }

    #[test]
    fn test_media_playlist_fmp4_format() {
        let mut playlist = MediaPlaylist::new(6);
        playlist.set_segment_format(SegmentFormat::Fmp4);

        playlist.add_fmp4_segment(&make_fmp4_segment(0, 6.0));

        let m3u8 = playlist.render();
        assert!(m3u8.contains("#EXT-X-VERSION:6"));
        assert!(m3u8.contains("#EXT-X-MAP:URI=\"init.mp4\""));
        assert!(m3u8.contains("0000.m4s"));
        assert!(!m3u8.contains(".ts"));
    }

    #[test]
    fn test_media_playlist_ll_hls() {
        let mut playlist = MediaPlaylist::new(6);
        playlist.enable_ll_hls(0.5);

        let seg = make_segment_with_partials(0, 6.0, 12);
        playlist.add_segment(&seg);

        let m3u8 = playlist.render();
        assert!(m3u8.contains("#EXT-X-VERSION:6"));
        assert!(m3u8.contains("#EXT-X-SERVER-CONTROL:CAN-BLOCK-RELOAD=YES,PART-HOLD-BACK=1.5"));
        assert!(m3u8.contains("#EXT-X-PART-INF:PART-TARGET=0.5"));
        assert!(m3u8.contains("#EXT-X-PART:DURATION="));
        assert!(m3u8.contains(",INDEPENDENT=YES"));
        assert!(m3u8.contains("#EXT-X-PRELOAD-HINT:TYPE=PART,URI="));
    }

    #[test]
    fn test_media_playlist_ll_hls_partial_uris() {
        let mut playlist = MediaPlaylist::new(6);
        playlist.enable_ll_hls(0.5);

        let seg = make_segment_with_partials(0, 6.0, 3);
        playlist.add_segment(&seg);

        let m3u8 = playlist.render();
        assert!(m3u8.contains("seg0_part0.ts"));
        assert!(m3u8.contains("seg0_part1.ts"));
        assert!(m3u8.contains("seg0_part2.ts"));
    }

    #[test]
    fn test_master_playlist_render() {
        let mut master = MasterPlaylist::new();
        master.add_variant(
            2_000_000,
            Some("1920x1080".to_string()),
            "cam-01/index.m3u8".to_string(),
        );
        master.add_variant(
            500_000,
            Some("640x480".to_string()),
            "cam-01-low/index.m3u8".to_string(),
        );

        let m3u8 = master.render();
        assert!(m3u8.contains("#EXTM3U"));
        assert!(m3u8.contains("BANDWIDTH=2000000"));
        assert!(m3u8.contains("RESOLUTION=1920x1080"));
        assert!(m3u8.contains("cam-01/index.m3u8"));
        assert!(m3u8.contains("BANDWIDTH=500000"));
    }

    #[test]
    fn test_master_playlist_empty() {
        let master = MasterPlaylist::new();
        let m3u8 = master.render();
        assert_eq!(m3u8, "#EXTM3U\n");
    }

    #[test]
    fn test_segment_format_parsing() {
        assert_eq!(SegmentFormat::parse("mpegts"), SegmentFormat::MpegTs);
        assert_eq!(SegmentFormat::parse("fmp4"), SegmentFormat::Fmp4);
        assert_eq!(SegmentFormat::parse("frag_mp4"), SegmentFormat::Fmp4);
        assert_eq!(SegmentFormat::parse("cmaf"), SegmentFormat::Fmp4);
        assert_eq!(SegmentFormat::parse("unknown"), SegmentFormat::MpegTs);
    }

    #[tokio::test]
    async fn test_playlist_manager_add_and_get() {
        let mgr = PlaylistManager::new(6.0);

        mgr.add_segment("cam-01", make_segment(0, 6.0)).await;
        mgr.add_segment("cam-01", make_segment(1, 5.8)).await;

        let playlist = mgr.get_playlist("cam-01").await;
        assert!(playlist.is_some());
        let m3u8 = playlist.expect("playlist should exist");
        assert!(m3u8.contains("0000.ts"));
        assert!(m3u8.contains("0001.ts"));
    }

    #[tokio::test]
    async fn test_playlist_manager_get_segment() {
        let mgr = PlaylistManager::new(6.0);
        mgr.add_segment("cam-01", make_segment(42, 6.0)).await;

        let seg = mgr.get_segment("cam-01", 42).await;
        assert!(seg.is_some());
        assert_eq!(seg.expect("segment should exist").sequence, 42);

        let missing = mgr.get_segment("cam-01", 999).await;
        assert!(missing.is_none());
    }

    #[tokio::test]
    async fn test_playlist_manager_fmp4() {
        let mgr = PlaylistManager::with_config(6.0, SegmentFormat::Fmp4, None);

        let init = FMP4InitSegment {
            data: Bytes::from(vec![0u8; 128]),
        };
        mgr.set_init_segment("cam-01", init).await;

        mgr.add_fmp4_segment("cam-01", make_fmp4_segment(0, 6.0))
            .await;

        let init_seg = mgr.get_init_segment("cam-01").await;
        assert!(init_seg.is_some());

        let fmp4_seg = mgr.get_fmp4_segment("cam-01", 0).await;
        assert!(fmp4_seg.is_some());

        let playlist = mgr.get_playlist("cam-01").await;
        assert!(playlist.is_some());
        let m3u8 = playlist.unwrap();
        assert!(m3u8.contains("init.mp4"));
        assert!(m3u8.contains(".m4s"));
    }

    #[tokio::test]
    async fn test_playlist_manager_partials() {
        let mgr = PlaylistManager::with_config(6.0, SegmentFormat::MpegTs, Some(0.5));

        let seg = make_segment_with_partials(0, 6.0, 12);
        mgr.add_segment("cam-01", seg).await;

        // Should be able to retrieve partial segments
        let partial = mgr.get_partial_segment("cam-01", 0, 0).await;
        assert!(partial.is_some());
        assert!(partial.unwrap().independent);

        let partial_mid = mgr.get_partial_segment("cam-01", 0, 5).await;
        assert!(partial_mid.is_some());
    }

    #[tokio::test]
    async fn test_playlist_manager_nonexistent_path() {
        let mgr = PlaylistManager::new(6.0);
        assert!(mgr.get_playlist("nope").await.is_none());
        assert!(!mgr.has_path("nope").await);
    }

    #[tokio::test]
    async fn test_playlist_manager_remove_path() {
        let mgr = PlaylistManager::new(6.0);
        mgr.add_segment("cam-01", make_segment(0, 6.0)).await;
        assert!(mgr.has_path("cam-01").await);

        mgr.remove_path("cam-01").await;
        assert!(!mgr.has_path("cam-01").await);
        assert!(mgr.get_segment("cam-01", 0).await.is_none());
    }
}

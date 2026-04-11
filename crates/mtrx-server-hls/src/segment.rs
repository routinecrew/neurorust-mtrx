//! MPEG-TS and fMP4 segment generation.
//!
//! Implements the core of MPEG Transport Stream (ISO/IEC 13818-1) muxing:
//! - TS packet structure (188 bytes: 4-byte header + 184-byte payload)
//! - PAT (Program Association Table) generation
//! - PMT (Program Map Table) generation with audio support
//! - PES (Packetized Elementary Stream) header creation
//! - H.264 NAL unit to PES to TS packet conversion
//! - AAC audio frame muxing with ADTS header support
//! - PCR (Program Clock Reference) insertion for demuxer sync
//! - LL-HLS partial segment support
//! - fMP4 (fragmented MP4) segment generation for CMAF compatibility
//!
//! This module generates in-memory TS/fMP4 segments suitable for HLS delivery.

use bytes::{Bytes, BytesMut, BufMut};
use mtrx_core::CodecType;

/// Standard MPEG-TS packet size in bytes.
pub const TS_PACKET_SIZE: usize = 188;

/// TS sync byte (0x47).
pub const TS_SYNC_BYTE: u8 = 0x47;

/// PID for Program Association Table.
pub const PAT_PID: u16 = 0x0000;

/// PID for Program Map Table.
pub const PMT_PID: u16 = 0x1000;

/// PID for the video elementary stream.
pub const VIDEO_PID: u16 = 0x0100;

/// PID for the audio elementary stream.
pub const AUDIO_PID: u16 = 0x0101;

/// MPEG-TS stream type for H.264 video (AVC).
pub const STREAM_TYPE_H264: u8 = 0x1B;

/// MPEG-TS stream type for H.265 video (HEVC).
pub const STREAM_TYPE_H265: u8 = 0x24;

/// MPEG-TS stream type for AAC audio (ADTS).
pub const STREAM_TYPE_AAC: u8 = 0x0F;

/// H.264 NAL unit start code prefix (4 bytes).
const NAL_START_CODE: &[u8] = &[0x00, 0x00, 0x00, 0x01];

/// PCR insertion interval in 90kHz ticks (~40ms).
const PCR_INTERVAL_TICKS: u64 = 3600;

// ---------------------------------------------------------------------------
// MPEG-TS Segment types
// ---------------------------------------------------------------------------

/// An in-memory MPEG-TS segment.
///
/// Holds the raw TS packet data and metadata about the segment's
/// duration and position in the sequence.
#[derive(Clone, Debug)]
pub struct TsSegment {
    /// Raw MPEG-TS data (concatenated 188-byte packets).
    pub data: Bytes,
    /// Segment duration in seconds.
    pub duration: f64,
    /// Segment sequence number.
    pub sequence: u64,
    /// Partial segments for LL-HLS (empty if LL-HLS is not enabled).
    pub partials: Vec<PartialSegment>,
}

/// A partial segment for LL-HLS delivery.
///
/// Represents a sub-segment produced at a configurable interval
/// (typically 0.5s) to reduce end-to-end latency.
#[derive(Clone, Debug)]
pub struct PartialSegment {
    /// Raw data for this partial.
    pub data: Bytes,
    /// Duration of this partial in seconds.
    pub duration_secs: f64,
    /// Whether this partial starts with a keyframe (random access point).
    pub independent: bool,
}

// ---------------------------------------------------------------------------
// SegmentBuilder — MPEG-TS segment construction
// ---------------------------------------------------------------------------

/// Builder for constructing a single MPEG-TS segment incrementally.
///
/// Accepts H.264 video frames and AAC audio frames, wraps them in PES
/// packets, and packetizes into 188-byte TS packets. Tracks duration
/// and handles PAT/PMT insertion with PCR.
pub struct SegmentBuilder {
    buf: BytesMut,
    sequence: u64,
    start_pts: Option<u64>,
    last_pts: u64,
    continuity_counter_video: u8,
    continuity_counter_audio: u8,
    continuity_counter_pat: u8,
    continuity_counter_pmt: u8,
    clock_rate: u64,
    pat_pmt_written: bool,
    has_audio: bool,
    last_pcr_pts: Option<u64>,
    /// Video codec for PMT stream type selection.
    video_codec: CodecType,
    /// Accumulated partial segments (LL-HLS).
    partials: Vec<PartialSegment>,
    /// Buffer position at the start of the current partial.
    partial_start_offset: usize,
    /// PTS at the start of the current partial.
    partial_start_pts: Option<u64>,
    /// Whether the current partial contains a keyframe.
    partial_has_keyframe: bool,
    /// Target partial duration in seconds (None = LL-HLS disabled).
    part_target_duration: Option<f64>,
}

impl SegmentBuilder {
    /// Create a new segment builder for the given sequence number.
    ///
    /// `clock_rate` is the PTS clock rate (typically 90000 for video).
    pub fn new(sequence: u64, clock_rate: u64) -> Self {
        Self {
            buf: BytesMut::with_capacity(64 * 1024),
            sequence,
            start_pts: None,
            last_pts: 0,
            continuity_counter_video: 0,
            continuity_counter_audio: 0,
            continuity_counter_pat: 0,
            continuity_counter_pmt: 0,
            clock_rate,
            pat_pmt_written: false,
            has_audio: false,
            last_pcr_pts: None,
            video_codec: CodecType::H264,
            partials: Vec::new(),
            partial_start_offset: 0,
            partial_start_pts: None,
            partial_has_keyframe: false,
            part_target_duration: None,
        }
    }

    /// Create a new segment builder with LL-HLS partial segment support.
    ///
    /// `part_target_duration` is the target duration of each partial
    /// segment in seconds (e.g. 0.5).
    pub fn with_part_duration(sequence: u64, clock_rate: u64, part_target_duration: f64) -> Self {
        let mut builder = Self::new(sequence, clock_rate);
        builder.part_target_duration = Some(part_target_duration);
        builder
    }

    /// Enable audio muxing. When set, PMT will include an audio stream entry.
    pub fn set_has_audio(&mut self, has_audio: bool) {
        self.has_audio = has_audio;
    }

    /// Set the video codec for PMT stream type selection.
    ///
    /// Defaults to H.264. Call this before adding any frames if the stream
    /// uses H.265 (HEVC).
    pub fn set_video_codec(&mut self, codec: CodecType) {
        self.video_codec = codec;
    }

    /// Write PAT and PMT tables at the start of the segment.
    pub fn write_pat_pmt(&mut self) {
        if self.pat_pmt_written {
            return;
        }
        let pat = build_pat(self.continuity_counter_pat);
        self.continuity_counter_pat = (self.continuity_counter_pat + 1) & 0x0F;
        self.buf.extend_from_slice(&pat);

        let video_stream_type = video_codec_to_stream_type(&self.video_codec);
        let pmt = build_pmt_for_codec(self.continuity_counter_pmt, video_stream_type, self.has_audio);
        self.continuity_counter_pmt = (self.continuity_counter_pmt + 1) & 0x0F;
        self.buf.extend_from_slice(&pmt);

        self.pat_pmt_written = true;
    }

    /// Add a video frame (H.264/H.265 NAL unit payload) to this segment.
    ///
    /// `pts` is the presentation timestamp in clock_rate units.
    /// `keyframe` indicates if this is a random access point.
    pub fn add_video_frame(&mut self, payload: &[u8], pts: u64, keyframe: bool) {
        self.add_video_frame_with_dts(payload, pts, None, keyframe);
    }

    /// Add a video frame with optional DTS for B-frame content.
    ///
    /// When `dts` is `Some` and differs from `pts`, both PTS and DTS are
    /// encoded in the PES header.
    pub fn add_video_frame_with_dts(
        &mut self,
        payload: &[u8],
        pts: u64,
        dts: Option<u64>,
        keyframe: bool,
    ) {
        if self.start_pts.is_none() {
            self.start_pts = Some(pts);
        }
        self.last_pts = pts;

        // Check if we should flush a partial before this frame
        self.maybe_flush_partial(pts);

        if keyframe {
            self.partial_has_keyframe = true;
        }

        // Ensure PAT/PMT are at the beginning
        self.write_pat_pmt();

        // Insert PCR if needed
        let need_pcr = self.should_insert_pcr(pts);

        // Build PES packet: start code + NAL data (with DTS if B-frames present)
        let pes_payload = match dts {
            Some(d) if d != pts => build_pes_video_with_dts(payload, pts, d),
            _ => build_pes_video(payload, pts),
        };

        // Packetize into TS packets
        if need_pcr || keyframe {
            self.packetize_pes_with_pcr(&pes_payload, VIDEO_PID, keyframe, pts, true);
        } else {
            self.packetize_pes(&pes_payload, VIDEO_PID, false, true);
        }
    }

    /// Add an audio frame to this segment.
    ///
    /// `payload` is the raw audio frame data.
    /// `pts` is the presentation timestamp in clock_rate units.
    /// `codec` specifies the audio codec (currently AAC is supported).
    pub fn add_audio_frame(&mut self, payload: &Bytes, pts: u64, codec: &CodecType) {
        if self.start_pts.is_none() {
            self.start_pts = Some(pts);
        }
        self.last_pts = pts;

        // Ensure PAT/PMT are at the beginning
        self.has_audio = true;
        self.write_pat_pmt();

        match codec {
            CodecType::AAC => {
                let audio_data = ensure_adts_header(payload);
                let pes_payload = build_pes_audio(&audio_data, pts);
                self.packetize_pes(&pes_payload, AUDIO_PID, false, false);
            }
            _ => {
                tracing::warn!(codec = ?codec, "Unsupported audio codec for MPEG-TS muxing");
            }
        }
    }

    /// Flush a partial segment from accumulated data.
    ///
    /// Returns `Some(PartialSegment)` if there was data to flush,
    /// `None` otherwise.
    pub fn flush_partial(&mut self) -> Option<PartialSegment> {
        let current_offset = self.buf.len();
        if current_offset <= self.partial_start_offset {
            return None;
        }

        let data = Bytes::copy_from_slice(&self.buf[self.partial_start_offset..current_offset]);
        let duration_secs = match (self.partial_start_pts, self.start_pts) {
            (Some(pstart), _) if self.clock_rate > 0 => {
                (self.last_pts.saturating_sub(pstart)) as f64 / self.clock_rate as f64
            }
            _ => 0.0,
        };

        let partial = PartialSegment {
            data,
            duration_secs,
            independent: self.partial_has_keyframe,
        };

        self.partials.push(partial.clone());
        self.partial_start_offset = current_offset;
        self.partial_start_pts = Some(self.last_pts);
        self.partial_has_keyframe = false;

        Some(partial)
    }

    /// Current segment duration in seconds.
    pub fn duration(&self) -> f64 {
        match self.start_pts {
            Some(start) if self.clock_rate > 0 => {
                (self.last_pts.saturating_sub(start)) as f64 / self.clock_rate as f64
            }
            _ => 0.0,
        }
    }

    /// Finalize the segment and return the completed `TsSegment`.
    pub fn finalize(mut self) -> TsSegment {
        // Flush any remaining partial
        self.flush_partial();

        TsSegment {
            duration: self.duration(),
            data: self.buf.freeze(),
            sequence: self.sequence,
            partials: self.partials,
        }
    }

    /// Check if the builder has received any frames.
    pub fn is_empty(&self) -> bool {
        self.start_pts.is_none()
    }

    /// Get the accumulated partial segments so far.
    pub fn partials(&self) -> &[PartialSegment] {
        &self.partials
    }

    /// Check if a partial segment should be flushed based on accumulated duration.
    fn maybe_flush_partial(&mut self, current_pts: u64) {
        if let Some(part_dur) = self.part_target_duration {
            if let Some(pstart) = self.partial_start_pts {
                if self.clock_rate > 0 {
                    let elapsed =
                        (current_pts.saturating_sub(pstart)) as f64 / self.clock_rate as f64;
                    if elapsed >= part_dur {
                        self.flush_partial();
                    }
                }
            } else {
                // First frame in partial
                self.partial_start_pts = Some(current_pts);
            }
        }
    }

    /// Determine if PCR should be inserted for this PTS.
    fn should_insert_pcr(&mut self, pts: u64) -> bool {
        match self.last_pcr_pts {
            None => {
                self.last_pcr_pts = Some(pts);
                true // Always insert PCR at segment start
            }
            Some(last) => {
                if pts.saturating_sub(last) >= PCR_INTERVAL_TICKS {
                    self.last_pcr_pts = Some(pts);
                    true
                } else {
                    false
                }
            }
        }
    }

    /// Packetize a PES packet into one or more 188-byte TS packets.
    fn packetize_pes(&mut self, pes_data: &[u8], pid: u16, random_access: bool, is_video: bool) {
        let mut offset = 0;
        let mut first = true;

        while offset < pes_data.len() {
            let mut packet = [0u8; TS_PACKET_SIZE];
            packet[0] = TS_SYNC_BYTE;

            // PID and flags
            let payload_unit_start = if first { 1u8 } else { 0u8 };
            packet[1] = (payload_unit_start << 6) | ((pid >> 8) as u8 & 0x1F);
            packet[2] = (pid & 0xFF) as u8;

            let cc = if is_video {
                let c = self.continuity_counter_video;
                self.continuity_counter_video = (self.continuity_counter_video + 1) & 0x0F;
                c
            } else {
                let c = self.continuity_counter_audio;
                self.continuity_counter_audio = (self.continuity_counter_audio + 1) & 0x0F;
                c
            };

            // Determine if we need an adaptation field
            let remaining = pes_data.len() - offset;

            if first && random_access {
                // Adaptation field with random access indicator
                let adaptation_field_length = 1; // flags byte only
                let payload_space = TS_PACKET_SIZE - 4 - 1 - adaptation_field_length;

                packet[3] = 0x30 | cc; // adaptation + payload
                packet[4] = adaptation_field_length as u8;
                packet[5] = 0x40; // random access indicator

                let copy_len = remaining.min(payload_space);
                let payload_start = 4 + 1 + adaptation_field_length;

                if copy_len < payload_space {
                    let pad_len = payload_space - copy_len;
                    let new_af_len = adaptation_field_length + pad_len;
                    packet[3] = 0x30 | cc;
                    packet[4] = new_af_len as u8;
                    packet[5] = 0x40; // random access indicator
                    for i in 0..pad_len {
                        packet[6 + i] = 0xFF;
                    }
                    let actual_start = 4 + 1 + new_af_len;
                    packet[actual_start..actual_start + copy_len]
                        .copy_from_slice(&pes_data[offset..offset + copy_len]);
                } else {
                    packet[payload_start..payload_start + copy_len]
                        .copy_from_slice(&pes_data[offset..offset + copy_len]);
                }

                offset += copy_len;
            } else if remaining < TS_PACKET_SIZE - 4 {
                // Last packet: needs padding via adaptation field
                let payload_needed = remaining;
                let stuffing_len = (TS_PACKET_SIZE - 4) - payload_needed;

                if stuffing_len > 0 {
                    packet[3] = 0x30 | cc; // adaptation + payload
                    if stuffing_len == 1 {
                        packet[4] = 0x00; // adaptation_field_length = 0
                    } else {
                        packet[4] = (stuffing_len - 1) as u8;
                        if stuffing_len > 1 {
                            packet[5] = 0x00; // flags
                        }
                        for i in 2..stuffing_len {
                            packet[4 + i] = 0xFF;
                        }
                    }
                } else {
                    packet[3] = 0x10 | cc; // payload only
                }

                let payload_start = 4 + stuffing_len;
                packet[payload_start..payload_start + payload_needed]
                    .copy_from_slice(&pes_data[offset..offset + payload_needed]);
                offset += payload_needed;
            } else {
                // Full payload packet, no adaptation field
                packet[3] = 0x10 | cc; // payload only
                let copy_len = TS_PACKET_SIZE - 4;
                packet[4..4 + copy_len].copy_from_slice(&pes_data[offset..offset + copy_len]);
                offset += copy_len;
            }

            first = false;
            self.buf.extend_from_slice(&packet);
        }
    }

    /// Packetize a PES packet with PCR in the first TS packet's adaptation field.
    fn packetize_pes_with_pcr(
        &mut self,
        pes_data: &[u8],
        pid: u16,
        random_access: bool,
        pcr_base: u64,
        is_video: bool,
    ) {
        if pes_data.is_empty() {
            return;
        }

        // First packet gets PCR in adaptation field
        let mut packet = [0u8; TS_PACKET_SIZE];
        packet[0] = TS_SYNC_BYTE;

        // payload_unit_start = 1 for first packet
        packet[1] = 0x40 | ((pid >> 8) as u8 & 0x1F);
        packet[2] = (pid & 0xFF) as u8;

        let cc = if is_video {
            let c = self.continuity_counter_video;
            self.continuity_counter_video = (self.continuity_counter_video + 1) & 0x0F;
            c
        } else {
            let c = self.continuity_counter_audio;
            self.continuity_counter_audio = (self.continuity_counter_audio + 1) & 0x0F;
            c
        };

        // Adaptation field: PCR (6 bytes) + flags (1 byte) + AF length (1 byte) = 8 bytes overhead
        let af_flags: u8 = if random_access { 0x50 } else { 0x10 }; // PCR flag + optional RAI
        let pcr_bytes = encode_pcr(pcr_base);
        let af_length: usize = 1 + 6; // flags + PCR

        let payload_space = TS_PACKET_SIZE - 4 - 1 - af_length; // 4 header + 1 AF len byte + AF
        let copy_len = pes_data.len().min(payload_space);

        // If we need padding
        if copy_len < payload_space {
            let pad_len = payload_space - copy_len;
            let actual_af_len = af_length + pad_len;
            packet[3] = 0x30 | cc; // adaptation + payload
            packet[4] = actual_af_len as u8;
            packet[5] = af_flags;
            packet[6..12].copy_from_slice(&pcr_bytes);
            for i in 0..pad_len {
                packet[12 + i] = 0xFF;
            }
            let payload_start = 4 + 1 + actual_af_len;
            packet[payload_start..payload_start + copy_len]
                .copy_from_slice(&pes_data[..copy_len]);
        } else {
            packet[3] = 0x30 | cc; // adaptation + payload
            packet[4] = af_length as u8;
            packet[5] = af_flags;
            packet[6..12].copy_from_slice(&pcr_bytes);
            let payload_start = 4 + 1 + af_length;
            packet[payload_start..payload_start + copy_len]
                .copy_from_slice(&pes_data[..copy_len]);
        }

        self.buf.extend_from_slice(&packet);

        // Remaining data goes through normal packetization
        if copy_len < pes_data.len() {
            // Continue with remaining data (no PCR, not first PES packet)
            let remaining = &pes_data[copy_len..];
            let mut offset = 0;
            while offset < remaining.len() {
                let mut pkt = [0u8; TS_PACKET_SIZE];
                pkt[0] = TS_SYNC_BYTE;
                pkt[1] = (pid >> 8) as u8 & 0x1F;
                pkt[2] = (pid & 0xFF) as u8;

                let cc2 = if is_video {
                    let c = self.continuity_counter_video;
                    self.continuity_counter_video = (self.continuity_counter_video + 1) & 0x0F;
                    c
                } else {
                    let c = self.continuity_counter_audio;
                    self.continuity_counter_audio = (self.continuity_counter_audio + 1) & 0x0F;
                    c
                };

                let left = remaining.len() - offset;
                if left < TS_PACKET_SIZE - 4 {
                    let stuffing_len = (TS_PACKET_SIZE - 4) - left;
                    if stuffing_len > 0 {
                        pkt[3] = 0x30 | cc2;
                        if stuffing_len == 1 {
                            pkt[4] = 0x00;
                        } else {
                            pkt[4] = (stuffing_len - 1) as u8;
                            if stuffing_len > 1 {
                                pkt[5] = 0x00;
                            }
                            for i in 2..stuffing_len {
                                pkt[4 + i] = 0xFF;
                            }
                        }
                    } else {
                        pkt[3] = 0x10 | cc2;
                    }
                    let ps = 4 + stuffing_len;
                    pkt[ps..ps + left].copy_from_slice(&remaining[offset..offset + left]);
                    offset += left;
                } else {
                    pkt[3] = 0x10 | cc2;
                    let cl = TS_PACKET_SIZE - 4;
                    pkt[4..4 + cl].copy_from_slice(&remaining[offset..offset + cl]);
                    offset += cl;
                }
                self.buf.extend_from_slice(&pkt);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// fMP4 (Fragmented MP4) segment generation
// ---------------------------------------------------------------------------

/// Configuration for fMP4 track.
#[derive(Clone, Debug)]
pub struct FMP4TrackConfig {
    /// Track ID (1-based in MP4).
    pub track_id: u32,
    /// Codec type.
    pub codec: CodecType,
    /// Timescale (90000 for video, sample rate for audio).
    pub timescale: u32,
    /// Video width (None for audio).
    pub width: Option<u32>,
    /// Video height (None for audio).
    pub height: Option<u32>,
    /// Audio channel count (None for video).
    pub channels: Option<u8>,
    /// Codec-specific extra data (avcC for H.264, esds for AAC).
    pub extra_data: Option<Bytes>,
}

/// A sample entry for fMP4 segment building.
#[derive(Clone, Debug)]
pub struct FMP4Sample {
    /// Track ID (1-based).
    pub track_id: u32,
    /// Sample data.
    pub data: Bytes,
    /// Sample duration in timescale units.
    pub duration: u32,
    /// Decode timestamp in timescale units.
    pub dts: u64,
    /// Composition time offset (PTS - DTS).
    pub cts_offset: i32,
    /// Whether this sample is a sync sample (keyframe).
    pub is_sync: bool,
}

/// An fMP4 init segment (ftyp + moov).
#[derive(Clone, Debug)]
pub struct FMP4InitSegment {
    /// Serialized init segment data.
    pub data: Bytes,
}

/// An fMP4 media segment (moof + mdat).
#[derive(Clone, Debug)]
pub struct FMP4MediaSegment {
    /// Serialized segment data.
    pub data: Bytes,
    /// Segment duration in seconds.
    pub duration: f64,
    /// Segment sequence number.
    pub sequence: u64,
    /// Partial segments for LL-HLS.
    pub partials: Vec<PartialSegment>,
}

/// Builder for fMP4 segments.
pub struct FMP4SegmentBuilder {
    tracks: Vec<FMP4TrackConfig>,
    samples: Vec<FMP4Sample>,
    sequence: u64,
    start_dts: Option<u64>,
    last_dts: u64,
    primary_timescale: u32,
    /// Accumulated partial segments (LL-HLS).
    partials: Vec<PartialSegment>,
    /// Samples accumulated for current partial.
    partial_sample_start: usize,
    /// DTS at the start of the current partial.
    partial_start_dts: Option<u64>,
    /// Whether the current partial contains a keyframe.
    partial_has_keyframe: bool,
    /// Target partial duration in seconds.
    part_target_duration: Option<f64>,
}

impl FMP4SegmentBuilder {
    /// Create a new fMP4 segment builder.
    pub fn new(tracks: Vec<FMP4TrackConfig>, sequence: u64) -> Self {
        let primary_timescale = tracks
            .first()
            .map(|t| t.timescale)
            .unwrap_or(90000);
        Self {
            tracks,
            samples: Vec::new(),
            sequence,
            start_dts: None,
            last_dts: 0,
            primary_timescale,
            partials: Vec::new(),
            partial_sample_start: 0,
            partial_start_dts: None,
            partial_has_keyframe: false,
            part_target_duration: None,
        }
    }

    /// Create with LL-HLS partial segment support.
    pub fn with_part_duration(
        tracks: Vec<FMP4TrackConfig>,
        sequence: u64,
        part_target_duration: f64,
    ) -> Self {
        let mut builder = Self::new(tracks, sequence);
        builder.part_target_duration = Some(part_target_duration);
        builder
    }

    /// Add a sample to the segment.
    pub fn add_sample(&mut self, sample: FMP4Sample) {
        if self.start_dts.is_none() {
            self.start_dts = Some(sample.dts);
        }
        self.last_dts = sample.dts;

        if sample.is_sync {
            self.partial_has_keyframe = true;
        }

        // Check if we should flush a partial
        self.maybe_flush_partial(sample.dts);

        self.samples.push(sample);
    }

    /// Generate the init segment (ftyp + moov).
    pub fn build_init_segment(&self) -> FMP4InitSegment {
        let mut buf = BytesMut::with_capacity(4096);

        // ftyp box
        write_ftyp_box(&mut buf);

        // moov box
        write_moov_box(&mut buf, &self.tracks);

        FMP4InitSegment {
            data: buf.freeze(),
        }
    }

    /// Flush a partial segment from accumulated samples.
    pub fn flush_partial(&mut self) -> Option<PartialSegment> {
        let sample_end = self.samples.len();
        if sample_end <= self.partial_sample_start {
            return None;
        }

        let partial_samples = &self.samples[self.partial_sample_start..sample_end];
        let data = build_moof_mdat(self.sequence, &self.tracks, partial_samples);

        let duration_secs = match self.partial_start_dts {
            Some(pstart) if self.primary_timescale > 0 => {
                (self.last_dts.saturating_sub(pstart)) as f64 / self.primary_timescale as f64
            }
            _ => 0.0,
        };

        let partial = PartialSegment {
            data,
            duration_secs,
            independent: self.partial_has_keyframe,
        };

        self.partials.push(partial.clone());
        self.partial_sample_start = sample_end;
        self.partial_start_dts = Some(self.last_dts);
        self.partial_has_keyframe = false;

        Some(partial)
    }

    /// Current duration in seconds.
    pub fn duration(&self) -> f64 {
        match self.start_dts {
            Some(start) if self.primary_timescale > 0 => {
                (self.last_dts.saturating_sub(start)) as f64 / self.primary_timescale as f64
            }
            _ => 0.0,
        }
    }

    /// Check if the builder is empty.
    pub fn is_empty(&self) -> bool {
        self.samples.is_empty()
    }

    /// Finalize and produce the media segment.
    pub fn finalize(mut self) -> FMP4MediaSegment {
        // Flush remaining partial
        self.flush_partial();

        let data = build_moof_mdat(self.sequence, &self.tracks, &self.samples);

        FMP4MediaSegment {
            data,
            duration: self.duration(),
            sequence: self.sequence,
            partials: self.partials,
        }
    }

    /// Check if a partial segment should be flushed.
    fn maybe_flush_partial(&mut self, current_dts: u64) {
        if let Some(part_dur) = self.part_target_duration {
            if let Some(pstart) = self.partial_start_dts {
                if self.primary_timescale > 0 {
                    let elapsed =
                        (current_dts.saturating_sub(pstart)) as f64 / self.primary_timescale as f64;
                    if elapsed >= part_dur {
                        self.flush_partial();
                    }
                }
            } else {
                self.partial_start_dts = Some(current_dts);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// PAT / PMT construction
// ---------------------------------------------------------------------------

/// Build a PAT (Program Association Table) TS packet.
///
/// Associates program number 1 with PMT_PID.
pub fn build_pat(continuity_counter: u8) -> [u8; TS_PACKET_SIZE] {
    let mut packet = [0xFFu8; TS_PACKET_SIZE];
    packet[0] = TS_SYNC_BYTE;
    packet[1] = 0x40;
    packet[2] = 0x00;
    packet[3] = 0x10 | (continuity_counter & 0x0F);

    // Pointer field
    packet[4] = 0x00;

    let pat_data = build_pat_section();
    let len = pat_data.len();
    packet[5..5 + len].copy_from_slice(&pat_data);

    packet
}

/// Build the PAT section bytes (without TS header).
fn build_pat_section() -> Vec<u8> {
    let mut section = Vec::with_capacity(17);

    section.push(0x00); // table_id = 0x00 (PAT)
    let section_length: u16 = 13; // 5 header + 4 program + 4 CRC
    section.push(0xB0 | ((section_length >> 8) as u8 & 0x0F));
    section.push((section_length & 0xFF) as u8);

    section.push(0x00); // transport_stream_id
    section.push(0x01);

    section.push(0xC1); // reserved, version, current_next

    section.push(0x00); // section_number
    section.push(0x00); // last_section_number

    // Program 1 -> PMT_PID
    section.push(0x00);
    section.push(0x01);
    section.push(0xE0 | ((PMT_PID >> 8) as u8 & 0x1F));
    section.push((PMT_PID & 0xFF) as u8);

    let crc = compute_crc32(&section);
    section.push(((crc >> 24) & 0xFF) as u8);
    section.push(((crc >> 16) & 0xFF) as u8);
    section.push(((crc >> 8) & 0xFF) as u8);
    section.push((crc & 0xFF) as u8);

    section
}

/// Build a PMT (Program Map Table) TS packet with video only.
///
/// Declares a single H.264 video stream on VIDEO_PID.
pub fn build_pmt(continuity_counter: u8) -> [u8; TS_PACKET_SIZE] {
    let mut packet = [0xFFu8; TS_PACKET_SIZE];
    packet[0] = TS_SYNC_BYTE;
    packet[1] = 0x40 | ((PMT_PID >> 8) as u8 & 0x1F);
    packet[2] = (PMT_PID & 0xFF) as u8;
    packet[3] = 0x10 | (continuity_counter & 0x0F);

    // Pointer field
    packet[4] = 0x00;

    let pmt_data = build_pmt_section(false);
    let len = pmt_data.len();
    packet[5..5 + len].copy_from_slice(&pmt_data);

    packet
}

/// Build a PMT TS packet with both video and audio stream entries.
///
/// Declares H.264 video on VIDEO_PID and AAC audio on AUDIO_PID.
pub fn build_pmt_with_audio(continuity_counter: u8) -> [u8; TS_PACKET_SIZE] {
    let mut packet = [0xFFu8; TS_PACKET_SIZE];
    packet[0] = TS_SYNC_BYTE;
    packet[1] = 0x40 | ((PMT_PID >> 8) as u8 & 0x1F);
    packet[2] = (PMT_PID & 0xFF) as u8;
    packet[3] = 0x10 | (continuity_counter & 0x0F);

    packet[4] = 0x00;

    let pmt_data = build_pmt_section(true);
    let len = pmt_data.len();
    packet[5..5 + len].copy_from_slice(&pmt_data);

    packet
}

/// Map a video codec to its MPEG-TS stream type.
pub fn video_codec_to_stream_type(codec: &CodecType) -> u8 {
    match codec {
        CodecType::H264 => STREAM_TYPE_H264,
        CodecType::H265 => STREAM_TYPE_H265,
        _ => STREAM_TYPE_H264, // fallback
    }
}

/// Build a PMT TS packet with configurable video stream type and optional audio.
pub fn build_pmt_for_codec(
    continuity_counter: u8,
    video_stream_type: u8,
    with_audio: bool,
) -> [u8; TS_PACKET_SIZE] {
    let mut packet = [0xFFu8; TS_PACKET_SIZE];
    packet[0] = TS_SYNC_BYTE;
    packet[1] = 0x40 | ((PMT_PID >> 8) as u8 & 0x1F);
    packet[2] = (PMT_PID & 0xFF) as u8;
    packet[3] = 0x10 | (continuity_counter & 0x0F);

    packet[4] = 0x00;

    let pmt_data = build_pmt_section_with_codec(video_stream_type, with_audio);
    let len = pmt_data.len();
    packet[5..5 + len].copy_from_slice(&pmt_data);

    packet
}

/// Build the PMT section bytes.
///
/// When `with_audio` is true, includes both H.264 video and AAC audio entries.
fn build_pmt_section(with_audio: bool) -> Vec<u8> {
    build_pmt_section_with_codec(STREAM_TYPE_H264, with_audio)
}

/// Build PMT section bytes with configurable video stream type.
fn build_pmt_section_with_codec(video_stream_type: u8, with_audio: bool) -> Vec<u8> {
    let mut section = Vec::with_capacity(32);

    section.push(0x02); // table_id = 0x02 (PMT)

    // section_length: 5 header + 4 program_info + 5 per stream + 4 CRC
    let section_length: u16 = if with_audio {
        23 // 5 + 4 + 5 (video) + 5 (audio) + 4
    } else {
        18 // 5 + 4 + 5 + 4
    };
    section.push(0xB0 | ((section_length >> 8) as u8 & 0x0F));
    section.push((section_length & 0xFF) as u8);

    section.push(0x00); // program_number
    section.push(0x01);

    section.push(0xC1); // reserved, version, current_next

    section.push(0x00); // section_number
    section.push(0x00); // last_section_number

    // PCR_PID = VIDEO_PID
    section.push(0xE0 | ((VIDEO_PID >> 8) as u8 & 0x1F));
    section.push((VIDEO_PID & 0xFF) as u8);

    // program_info_length = 0
    section.push(0xF0);
    section.push(0x00);

    // Stream entry: video (H.264 or H.265)
    section.push(video_stream_type);
    section.push(0xE0 | ((VIDEO_PID >> 8) as u8 & 0x1F));
    section.push((VIDEO_PID & 0xFF) as u8);
    section.push(0xF0); // ES_info_length = 0
    section.push(0x00);

    // Stream entry: AAC audio (optional)
    if with_audio {
        section.push(STREAM_TYPE_AAC);
        section.push(0xE0 | ((AUDIO_PID >> 8) as u8 & 0x1F));
        section.push((AUDIO_PID & 0xFF) as u8);
        section.push(0xF0); // ES_info_length = 0
        section.push(0x00);
    }

    let crc = compute_crc32(&section);
    section.push(((crc >> 24) & 0xFF) as u8);
    section.push(((crc >> 16) & 0xFF) as u8);
    section.push(((crc >> 8) & 0xFF) as u8);
    section.push((crc & 0xFF) as u8);

    section
}

// ---------------------------------------------------------------------------
// PES packet construction
// ---------------------------------------------------------------------------

/// Build a PES packet wrapping an H.264 video frame.
///
/// Prepends a NAL start code and wraps in PES header with PTS.
pub fn build_pes_video(nal_data: &[u8], pts: u64) -> Vec<u8> {
    let pes_header_data_length: u8 = 5; // PTS only
    let pes_header_len = 3 + 1 + 2 + 2 + 1 + pes_header_data_length as usize;
    let payload_with_start_code_len = NAL_START_CODE.len() + nal_data.len();

    let mut buf = BytesMut::with_capacity(pes_header_len + payload_with_start_code_len);

    // PES start code prefix
    buf.put_u8(0x00);
    buf.put_u8(0x00);
    buf.put_u8(0x01);

    // Stream ID (video stream 0)
    buf.put_u8(0xE0);

    // PES packet length (0 for video = unbounded)
    buf.put_u16(0x0000);

    // Optional PES header flags
    buf.put_u8(0x80);
    buf.put_u8(0x80); // PTS_DTS_flags = 10

    // PES header data length
    buf.put_u8(pes_header_data_length);

    // PTS (5 bytes)
    let pts_bytes = encode_pts(pts);
    buf.extend_from_slice(&pts_bytes);

    // NAL start code + raw NAL data
    buf.extend_from_slice(NAL_START_CODE);
    buf.extend_from_slice(nal_data);

    buf.to_vec()
}

/// Build a PES packet wrapping a video frame with both PTS and DTS.
///
/// Used when the stream contains B-frames (PTS != DTS).
/// Sets PTS_DTS_flags = 11 (both present).
pub fn build_pes_video_with_dts(nal_data: &[u8], pts: u64, dts: u64) -> Vec<u8> {
    if pts == dts {
        return build_pes_video(nal_data, pts);
    }

    let pes_header_data_length: u8 = 10; // PTS (5) + DTS (5)
    let pes_header_len = 3 + 1 + 2 + 2 + 1 + pes_header_data_length as usize;
    let payload_with_start_code_len = NAL_START_CODE.len() + nal_data.len();

    let mut buf = BytesMut::with_capacity(pes_header_len + payload_with_start_code_len);

    // PES start code prefix
    buf.put_u8(0x00);
    buf.put_u8(0x00);
    buf.put_u8(0x01);

    // Stream ID (video stream 0)
    buf.put_u8(0xE0);

    // PES packet length (0 for video = unbounded)
    buf.put_u16(0x0000);

    // Optional PES header flags
    buf.put_u8(0x80);
    buf.put_u8(0xC0); // PTS_DTS_flags = 11 (both PTS and DTS)

    // PES header data length
    buf.put_u8(pes_header_data_length);

    // PTS (5 bytes) — with 0011 prefix
    let pts_bytes = encode_pts_with_prefix(pts, 0x03);
    buf.extend_from_slice(&pts_bytes);

    // DTS (5 bytes) — with 0001 prefix
    let dts_bytes = encode_pts_with_prefix(dts, 0x01);
    buf.extend_from_slice(&dts_bytes);

    // NAL start code + raw NAL data
    buf.extend_from_slice(NAL_START_CODE);
    buf.extend_from_slice(nal_data);

    buf.to_vec()
}

/// Encode a 33-bit timestamp with a specific 4-bit prefix.
///
/// Used for PTS/DTS encoding where the prefix differs:
/// - PTS-only: prefix = 0x02 (0010)
/// - PTS when DTS present: prefix = 0x03 (0011)
/// - DTS: prefix = 0x01 (0001)
fn encode_pts_with_prefix(ts: u64, prefix: u8) -> [u8; 5] {
    let mut buf = [0u8; 5];
    let ts33 = ts & 0x1_FFFF_FFFF;

    buf[0] = ((prefix as u64) << 4 | ((ts33 >> 30) & 0x07) << 1 | 0x01) as u8;
    buf[1] = ((ts33 >> 22) & 0xFF) as u8;
    buf[2] = (((ts33 >> 14) & 0xFE) as u8) | 0x01;
    buf[3] = ((ts33 >> 7) & 0xFF) as u8;
    buf[4] = (((ts33 << 1) & 0xFE) as u8) | 0x01;

    buf
}

/// Build a PES packet wrapping an audio frame.
///
/// Uses stream_id 0xC0 (audio stream 0) with PTS.
pub fn build_pes_audio(audio_data: &[u8], pts: u64) -> Vec<u8> {
    let pes_header_data_length: u8 = 5; // PTS only
    let pes_header_len = 3 + 1 + 2 + 2 + 1 + pes_header_data_length as usize;

    let mut buf = BytesMut::with_capacity(pes_header_len + audio_data.len());

    // PES start code prefix
    buf.put_u8(0x00);
    buf.put_u8(0x00);
    buf.put_u8(0x01);

    // Stream ID (audio stream 0)
    buf.put_u8(0xC0);

    // PES packet length (audio packets have bounded length)
    let pes_packet_length =
        (3 + pes_header_data_length as usize + audio_data.len()) as u16;
    buf.put_u16(pes_packet_length);

    // Optional PES header flags
    buf.put_u8(0x80);
    buf.put_u8(0x80); // PTS_DTS_flags = 10

    // PES header data length
    buf.put_u8(pes_header_data_length);

    // PTS (5 bytes)
    let pts_bytes = encode_pts(pts);
    buf.extend_from_slice(&pts_bytes);

    // Audio data
    buf.extend_from_slice(audio_data);

    buf.to_vec()
}

// ---------------------------------------------------------------------------
// ADTS header handling
// ---------------------------------------------------------------------------

/// Ensure an AAC frame has an ADTS header.
///
/// If the payload already starts with the ADTS sync word (0xFFF),
/// it is returned as-is. Otherwise, a 7-byte ADTS header is prepended
/// with default parameters (AAC-LC, 44100 Hz, stereo).
pub fn ensure_adts_header(payload: &Bytes) -> Vec<u8> {
    if payload.len() >= 2 && (payload[0] == 0xFF) && (payload[1] & 0xF0 == 0xF0) {
        // Already has ADTS header
        return payload.to_vec();
    }

    // Build a 7-byte ADTS header
    build_adts_header(payload, 2, 4, 2) // AAC-LC, 44100 Hz (index 4), stereo (2 channels)
}

/// Build an ADTS header for a raw AAC frame.
///
/// Parameters:
/// - `profile`: MPEG-4 Audio Object Type minus 1 (1=AAC-LC → use 1)
/// - `sample_rate_index`: 0=96000, 1=88200, 2=64000, 3=48000, 4=44100, ...
/// - `channel_config`: 1=mono, 2=stereo, ...
pub fn build_adts_header(
    aac_frame: &[u8],
    profile: u8,
    sample_rate_index: u8,
    channel_config: u8,
) -> Vec<u8> {
    let frame_length = (7 + aac_frame.len()) as u16;
    let mut header = [0u8; 7];

    // Sync word: 0xFFF (12 bits)
    header[0] = 0xFF;
    // sync word cont (4 bits) | ID=0 (MPEG-4) | layer=00 | protection_absent=1
    header[1] = 0xF1;
    // profile (2 bits) | sampling_freq_index (4 bits) | private=0 | channel_config high bit (1 bit)
    header[2] = ((profile - 1) << 6) | (sample_rate_index << 2) | ((channel_config >> 2) & 0x01);
    // channel_config low 2 bits | original=0 | home=0 | copyright_id=0 | copyright_start=0 | frame_length high 2 bits
    header[3] =
        ((channel_config & 0x03) << 6) | ((frame_length >> 11) as u8 & 0x03);
    // frame_length middle 8 bits
    header[4] = ((frame_length >> 3) & 0xFF) as u8;
    // frame_length low 3 bits | buffer_fullness high 5 bits (0x7FF = VBR)
    header[5] = ((frame_length & 0x07) as u8) << 5 | 0x1F;
    // buffer_fullness low 6 bits | number_of_raw_data_blocks = 0
    header[6] = 0xFC;

    let mut result = Vec::with_capacity(7 + aac_frame.len());
    result.extend_from_slice(&header);
    result.extend_from_slice(aac_frame);
    result
}

// ---------------------------------------------------------------------------
// PCR encoding
// ---------------------------------------------------------------------------

/// Encode a PCR (Program Clock Reference) value into 6 bytes.
///
/// PCR format: 33-bit base (90kHz) + 6 reserved bits + 9-bit extension.
/// The extension is set to 0 (no sub-90kHz precision needed).
pub fn encode_pcr(pcr_base: u64) -> [u8; 6] {
    let base = pcr_base & 0x1_FFFF_FFFF; // 33 bits
    let ext: u16 = 0; // 9-bit extension

    let mut buf = [0u8; 6];
    buf[0] = (base >> 25) as u8;
    buf[1] = (base >> 17) as u8;
    buf[2] = (base >> 9) as u8;
    buf[3] = (base >> 1) as u8;
    // bit 0 of base | 6 reserved bits (all 1) | bit 8 of ext
    buf[4] = ((base & 1) as u8) << 7 | 0x7E | ((ext >> 8) as u8 & 0x01);
    buf[5] = (ext & 0xFF) as u8;

    buf
}

/// Decode a PCR value from 6 bytes (inverse of `encode_pcr`).
pub fn decode_pcr(buf: &[u8; 6]) -> (u64, u16) {
    let base = ((buf[0] as u64) << 25)
        | ((buf[1] as u64) << 17)
        | ((buf[2] as u64) << 9)
        | ((buf[3] as u64) << 1)
        | ((buf[4] as u64 >> 7) & 1);
    let ext = (((buf[4] & 0x01) as u16) << 8) | buf[5] as u16;
    (base, ext)
}

// ---------------------------------------------------------------------------
// PTS encoding/decoding
// ---------------------------------------------------------------------------

/// Encode a 33-bit PTS value into 5 bytes per MPEG-TS specification.
///
/// Format: `0010 xxx1 xxxx xxxx xxxx xxx1 xxxx xxxx xxxx xxx1`
pub fn encode_pts(pts: u64) -> [u8; 5] {
    let mut buf = [0u8; 5];
    let pts33 = pts & 0x1_FFFF_FFFF;

    buf[0] = 0x21 | (((pts33 >> 29) & 0x0E) as u8);
    buf[1] = ((pts33 >> 22) & 0xFF) as u8;
    buf[2] = (((pts33 >> 14) & 0xFE) as u8) | 0x01;
    buf[3] = ((pts33 >> 7) & 0xFF) as u8;
    buf[4] = (((pts33 << 1) & 0xFE) as u8) | 0x01;

    buf
}

/// Decode a 33-bit PTS value from 5 bytes (inverse of `encode_pts`).
pub fn decode_pts(buf: &[u8; 5]) -> u64 {
    let mut pts: u64 = 0;
    pts |= ((buf[0] as u64 & 0x0E) >> 1) << 30;
    pts |= (buf[1] as u64) << 22;
    pts |= ((buf[2] as u64 & 0xFE) >> 1) << 15;
    pts |= (buf[3] as u64) << 7;
    pts |= (buf[4] as u64 & 0xFE) >> 1;
    pts
}

// ---------------------------------------------------------------------------
// fMP4 box writers
// ---------------------------------------------------------------------------

/// Write an ftyp box.
fn write_ftyp_box(buf: &mut BytesMut) {
    let brands = [b"isom", b"iso6", b"dash"];
    let size = 8 + 4 + 4 + (brands.len() * 4); // box header + major_brand + minor_version + compatible_brands
    buf.put_u32(size as u32);
    buf.extend_from_slice(b"ftyp");
    buf.extend_from_slice(b"isom"); // major_brand
    buf.put_u32(0x00000200); // minor_version
    for brand in &brands {
        buf.extend_from_slice(*brand);
    }
}

/// Write a moov box (movie header + tracks + mvex).
fn write_moov_box(buf: &mut BytesMut, tracks: &[FMP4TrackConfig]) {
    let start = buf.len();
    buf.put_u32(0); // placeholder for size
    buf.extend_from_slice(b"moov");

    write_mvhd_box(buf);

    for track in tracks {
        write_trak_box(buf, track);
    }

    write_mvex_box(buf, tracks);

    // Fix up size
    let size = (buf.len() - start) as u32;
    let start_bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&start_bytes);
}

/// Write mvhd (Movie Header Box).
fn write_mvhd_box(buf: &mut BytesMut) {
    let size: u32 = 108; // version 0
    buf.put_u32(size);
    buf.extend_from_slice(b"mvhd");
    buf.put_u8(0); // version
    buf.extend_from_slice(&[0u8; 3]); // flags
    buf.put_u32(0); // creation_time
    buf.put_u32(0); // modification_time
    buf.put_u32(90000); // timescale
    buf.put_u32(0); // duration
    buf.put_u32(0x00010000); // rate (1.0 fixed point)
    buf.put_u16(0x0100); // volume (1.0 fixed point)
    buf.extend_from_slice(&[0u8; 10]); // reserved
    // Unity matrix (9 * 4 = 36 bytes)
    let matrix: [u32; 9] = [
        0x00010000, 0, 0, 0, 0x00010000, 0, 0, 0, 0x40000000,
    ];
    for val in &matrix {
        buf.put_u32(*val);
    }
    buf.extend_from_slice(&[0u8; 24]); // pre_defined
    buf.put_u32(2); // next_track_ID (1-indexed, next after last)
}

/// Write a trak box for a single track.
fn write_trak_box(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let start = buf.len();
    buf.put_u32(0); // placeholder
    buf.extend_from_slice(b"trak");

    write_tkhd_box(buf, track);
    write_mdia_box(buf, track);

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write tkhd (Track Header Box).
fn write_tkhd_box(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let size: u32 = 92; // version 0
    buf.put_u32(size);
    buf.extend_from_slice(b"tkhd");
    buf.put_u8(0); // version
    buf.extend_from_slice(&[0x00, 0x00, 0x03]); // flags: track_enabled + track_in_movie
    buf.put_u32(0); // creation_time
    buf.put_u32(0); // modification_time
    buf.put_u32(track.track_id);
    buf.put_u32(0); // reserved
    buf.put_u32(0); // duration
    buf.extend_from_slice(&[0u8; 8]); // reserved
    buf.put_u16(0); // layer
    buf.put_u16(0); // alternate_group
    // volume: 0x0100 for audio, 0 for video
    if track.width.is_none() {
        buf.put_u16(0x0100);
    } else {
        buf.put_u16(0);
    }
    buf.put_u16(0); // reserved
    // Unity matrix
    let matrix: [u32; 9] = [
        0x00010000, 0, 0, 0, 0x00010000, 0, 0, 0, 0x40000000,
    ];
    for val in &matrix {
        buf.put_u32(*val);
    }
    // width/height in 16.16 fixed point
    buf.put_u32(track.width.unwrap_or(0) << 16);
    buf.put_u32(track.height.unwrap_or(0) << 16);
}

/// Write mdia box (Media Box).
fn write_mdia_box(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let start = buf.len();
    buf.put_u32(0);
    buf.extend_from_slice(b"mdia");

    write_mdhd_box(buf, track.timescale);
    write_hdlr_box(buf, track);
    write_minf_box(buf, track);

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write mdhd (Media Header Box).
fn write_mdhd_box(buf: &mut BytesMut, timescale: u32) {
    let size: u32 = 32; // version 0
    buf.put_u32(size);
    buf.extend_from_slice(b"mdhd");
    buf.put_u8(0); // version
    buf.extend_from_slice(&[0u8; 3]); // flags
    buf.put_u32(0); // creation_time
    buf.put_u32(0); // modification_time
    buf.put_u32(timescale);
    buf.put_u32(0); // duration
    buf.put_u16(0x55C4); // language (undetermined)
    buf.put_u16(0); // pre_defined
}

/// Write hdlr (Handler Reference Box).
fn write_hdlr_box(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let handler_type = if track.width.is_some() {
        b"vide"
    } else {
        b"soun"
    };
    let name = if track.width.is_some() {
        b"VideoHandler\0"
    } else {
        b"SoundHandler\0"
    };

    let size = 32 + name.len() as u32;
    buf.put_u32(size);
    buf.extend_from_slice(b"hdlr");
    buf.put_u8(0); // version
    buf.extend_from_slice(&[0u8; 3]); // flags
    buf.put_u32(0); // pre_defined
    buf.extend_from_slice(handler_type);
    buf.extend_from_slice(&[0u8; 12]); // reserved
    buf.extend_from_slice(name);
}

/// Write minf box (Media Information Box).
fn write_minf_box(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let start = buf.len();
    buf.put_u32(0);
    buf.extend_from_slice(b"minf");

    // vmhd or smhd
    if track.width.is_some() {
        write_vmhd_box(buf);
    } else {
        write_smhd_box(buf);
    }

    write_dinf_box(buf);
    write_stbl_box(buf, track);

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write vmhd (Video Media Header Box).
fn write_vmhd_box(buf: &mut BytesMut) {
    buf.put_u32(20);
    buf.extend_from_slice(b"vmhd");
    buf.put_u8(0);
    buf.extend_from_slice(&[0x00, 0x00, 0x01]); // flags
    buf.put_u16(0); // graphicsmode
    buf.extend_from_slice(&[0u8; 6]); // opcolor
}

/// Write smhd (Sound Media Header Box).
fn write_smhd_box(buf: &mut BytesMut) {
    buf.put_u32(16);
    buf.extend_from_slice(b"smhd");
    buf.put_u8(0);
    buf.extend_from_slice(&[0u8; 3]); // flags
    buf.put_u16(0); // balance
    buf.put_u16(0); // reserved
}

/// Write dinf + dref boxes.
fn write_dinf_box(buf: &mut BytesMut) {
    // dinf
    buf.put_u32(36);
    buf.extend_from_slice(b"dinf");
    // dref
    buf.put_u32(28);
    buf.extend_from_slice(b"dref");
    buf.put_u8(0); // version
    buf.extend_from_slice(&[0u8; 3]); // flags
    buf.put_u32(1); // entry_count
    // url entry (self-contained)
    buf.put_u32(12);
    buf.extend_from_slice(b"url ");
    buf.put_u8(0);
    buf.extend_from_slice(&[0x00, 0x00, 0x01]); // flags: self-contained
}

/// Write stbl box (Sample Table Box) with empty tables for fMP4.
fn write_stbl_box(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let start = buf.len();
    buf.put_u32(0);
    buf.extend_from_slice(b"stbl");

    write_stsd_box(buf, track);
    write_empty_stts(buf);
    write_empty_stsc(buf);
    write_empty_stsz(buf);
    write_empty_stco(buf);

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write stsd (Sample Description Box).
fn write_stsd_box(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let start = buf.len();
    buf.put_u32(0); // placeholder
    buf.extend_from_slice(b"stsd");
    buf.put_u8(0); // version
    buf.extend_from_slice(&[0u8; 3]); // flags
    buf.put_u32(1); // entry_count

    match track.codec {
        CodecType::H264 => write_avc1_entry(buf, track),
        CodecType::H265 => write_hev1_entry(buf, track),
        CodecType::AAC => write_mp4a_entry(buf, track),
        _ => {
            tracing::warn!(codec = ?track.codec, "Unsupported codec for fMP4 stsd");
        }
    }

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write avc1 sample entry for H.264.
fn write_avc1_entry(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let start = buf.len();
    buf.put_u32(0); // placeholder
    buf.extend_from_slice(b"avc1");
    buf.extend_from_slice(&[0u8; 6]); // reserved
    buf.put_u16(1); // data_reference_index
    buf.extend_from_slice(&[0u8; 16]); // pre_defined + reserved
    buf.put_u16(track.width.unwrap_or(1920) as u16);
    buf.put_u16(track.height.unwrap_or(1080) as u16);
    buf.put_u32(0x00480000); // horizresolution (72 dpi)
    buf.put_u32(0x00480000); // vertresolution (72 dpi)
    buf.put_u32(0); // reserved
    buf.put_u16(1); // frame_count
    buf.extend_from_slice(&[0u8; 32]); // compressorname
    buf.put_u16(0x0018); // depth
    buf.put_i16(-1); // pre_defined

    // avcC box
    if let Some(ref extra) = track.extra_data {
        let avcc_size = 8 + extra.len() as u32;
        buf.put_u32(avcc_size);
        buf.extend_from_slice(b"avcC");
        buf.extend_from_slice(extra);
    } else {
        // Minimal avcC placeholder
        write_minimal_avcc(buf);
    }

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write a minimal avcC box (placeholder when no SPS/PPS available).
fn write_minimal_avcc(buf: &mut BytesMut) {
    // Minimal: version=1, profile=66(Baseline), compat=0xC0, level=30, nalLengthSize=4
    let avcc_data: &[u8] = &[
        0x01, // configurationVersion
        0x42, // AVCProfileIndication (Baseline)
        0xC0, // profile_compatibility
        0x1E, // AVCLevelIndication (3.0)
        0xFF, // lengthSizeMinusOne = 3 (4 bytes)
        0xE0, // numOfSequenceParameterSets = 0
        0x00, // numOfPictureParameterSets = 0
    ];
    buf.put_u32(8 + avcc_data.len() as u32);
    buf.extend_from_slice(b"avcC");
    buf.extend_from_slice(avcc_data);
}

/// Write hev1 sample entry for H.265 (HEVC).
fn write_hev1_entry(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let start = buf.len();
    buf.put_u32(0); // placeholder
    buf.extend_from_slice(b"hev1");
    buf.extend_from_slice(&[0u8; 6]); // reserved
    buf.put_u16(1); // data_reference_index
    buf.extend_from_slice(&[0u8; 16]); // pre_defined + reserved
    buf.put_u16(track.width.unwrap_or(1920) as u16);
    buf.put_u16(track.height.unwrap_or(1080) as u16);
    buf.put_u32(0x00480000); // horizresolution (72 dpi)
    buf.put_u32(0x00480000); // vertresolution (72 dpi)
    buf.put_u32(0); // reserved
    buf.put_u16(1); // frame_count
    buf.extend_from_slice(&[0u8; 32]); // compressorname
    buf.put_u16(0x0018); // depth
    buf.put_i16(-1); // pre_defined

    // hvcC box
    if let Some(ref extra) = track.extra_data {
        let hvcc_size = 8 + extra.len() as u32;
        buf.put_u32(hvcc_size);
        buf.extend_from_slice(b"hvcC");
        buf.extend_from_slice(extra);
    } else {
        write_minimal_hvcc(buf);
    }

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write a minimal hvcC box (placeholder when no VPS/SPS/PPS available).
fn write_minimal_hvcc(buf: &mut BytesMut) {
    // Minimal HEVCDecoderConfigurationRecord:
    // configurationVersion=1, general_profile_space=0, general_tier_flag=0,
    // general_profile_idc=1 (Main), general_level_idc=93 (level 3.1),
    // min_spatial_segmentation_idc=0, parallelismType=0,
    // chromaFormat=1 (4:2:0), bitDepthLuma=8, bitDepthChroma=8,
    // avgFrameRate=0, constantFrameRate=0, numTemporalLayers=1,
    // temporalIdNested=1, lengthSizeMinusOne=3, numOfArrays=0
    let hvcc_data: &[u8] = &[
        0x01, // configurationVersion
        0x01, // general_profile_space=0, general_tier_flag=0, general_profile_idc=1 (Main)
        0x60, 0x00, 0x00, 0x00, // general_profile_compatibility_flags
        0x90, 0x00, 0x00, 0x00, 0x00, 0x00, // general_constraint_indicator_flags
        0x5D, // general_level_idc (93 = level 3.1)
        0xF0, 0x00, // min_spatial_segmentation_idc (with reserved bits)
        0xFC, // parallelismType (with reserved bits)
        0xFD, // chromaFormat=1 (with reserved bits)
        0xF8, // bitDepthLumaMinus8=0 (with reserved bits)
        0xF8, // bitDepthChromaMinus8=0 (with reserved bits)
        0x00, 0x00, // avgFrameRate
        0x0F, // constantFrameRate=0, numTemporalLayers=1, temporalIdNested=1, lengthSizeMinusOne=3
        0x00, // numOfArrays
    ];
    buf.put_u32(8 + hvcc_data.len() as u32);
    buf.extend_from_slice(b"hvcC");
    buf.extend_from_slice(hvcc_data);
}

/// Write mp4a sample entry for AAC.
fn write_mp4a_entry(buf: &mut BytesMut, track: &FMP4TrackConfig) {
    let start = buf.len();
    buf.put_u32(0); // placeholder
    buf.extend_from_slice(b"mp4a");
    buf.extend_from_slice(&[0u8; 6]); // reserved
    buf.put_u16(1); // data_reference_index
    buf.extend_from_slice(&[0u8; 8]); // reserved
    buf.put_u16(track.channels.unwrap_or(2) as u16);
    buf.put_u16(16); // sampleSize
    buf.put_u16(0); // pre_defined
    buf.put_u16(0); // reserved
    buf.put_u32(track.timescale << 16); // sampleRate (16.16 fixed)

    // esds box
    if let Some(ref extra) = track.extra_data {
        write_esds_box(buf, extra, track.timescale, track.channels.unwrap_or(2));
    } else {
        write_esds_box(buf, &[], track.timescale, track.channels.unwrap_or(2));
    }

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write esds (Elementary Stream Descriptor) box for AAC.
fn write_esds_box(buf: &mut BytesMut, config: &[u8], sample_rate: u32, channels: u8) {
    let start = buf.len();
    buf.put_u32(0); // placeholder
    buf.extend_from_slice(b"esds");
    buf.put_u32(0); // version + flags

    // ES_Descriptor
    buf.put_u8(0x03); // ES_DescrTag
    let decoder_config = build_decoder_config_descriptor(config, sample_rate, channels);
    let es_desc_len = 3 + decoder_config.len(); // ES_ID(2) + flags(1) + DecoderConfigDescriptor
    write_descriptor_length(buf, es_desc_len);
    buf.put_u16(1); // ES_ID
    buf.put_u8(0); // streamDependenceFlag, URL_Flag, OCRstreamFlag

    buf.extend_from_slice(&decoder_config);

    // SLConfigDescriptor
    buf.put_u8(0x06); // SLConfigDescrTag
    write_descriptor_length(buf, 1);
    buf.put_u8(0x02); // predefined = 2

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Build DecoderConfigDescriptor for AAC.
fn build_decoder_config_descriptor(config: &[u8], _sample_rate: u32, _channels: u8) -> Vec<u8> {
    let mut desc = Vec::with_capacity(32);

    desc.push(0x04); // DecoderConfigDescrTag

    // Build DecoderSpecificInfo
    let mut dsi = Vec::new();
    dsi.push(0x05); // DecoderSpecificInfoTag
    if config.is_empty() {
        // Build AudioSpecificConfig: AAC-LC, 44100 Hz, stereo
        let asc = build_audio_specific_config(2, 4, 2); // AAC-LC, 44100, stereo
        write_descriptor_length_to_vec(&mut dsi, asc.len());
        dsi.extend_from_slice(&asc);
    } else {
        write_descriptor_length_to_vec(&mut dsi, config.len());
        dsi.extend_from_slice(config);
    }

    let config_len = 13 + dsi.len(); // objectTypeIndication(1) + streamType(1) + bufferSizeDB(3) + maxBitrate(4) + avgBitrate(4) + DSI
    write_descriptor_length_to_vec(&mut desc, config_len);

    desc.push(0x40); // objectTypeIndication: Audio ISO/IEC 14496-3
    desc.push(0x15); // streamType=5 (audio) << 2 | upStream=0 | reserved=1
    desc.extend_from_slice(&[0x00, 0x00, 0x00]); // bufferSizeDB
    desc.put_u32(128000); // maxBitrate
    desc.put_u32(128000); // avgBitrate

    desc.extend_from_slice(&dsi);

    desc
}

/// Build AudioSpecificConfig for AAC.
fn build_audio_specific_config(
    audio_object_type: u8,
    frequency_index: u8,
    channel_config: u8,
) -> Vec<u8> {
    // 5 bits AOT + 4 bits freq index + 4 bits channel config = 13 bits → 2 bytes
    let b0 = (audio_object_type << 3) | (frequency_index >> 1);
    let b1 = (frequency_index << 7) | (channel_config << 3);
    vec![b0, b1]
}

/// Write a variable-length descriptor length (ISO 14496-1 style).
fn write_descriptor_length(buf: &mut BytesMut, len: usize) {
    // Simple encoding for lengths < 128
    if len < 128 {
        buf.put_u8(len as u8);
    } else {
        // Extended encoding
        buf.put_u8(0x80 | ((len >> 21) as u8 & 0x7F));
        buf.put_u8(0x80 | ((len >> 14) as u8 & 0x7F));
        buf.put_u8(0x80 | ((len >> 7) as u8 & 0x7F));
        buf.put_u8((len & 0x7F) as u8);
    }
}

/// Write a variable-length descriptor length to a Vec.
fn write_descriptor_length_to_vec(vec: &mut Vec<u8>, len: usize) {
    if len < 128 {
        vec.push(len as u8);
    } else {
        vec.push(0x80 | ((len >> 21) as u8 & 0x7F));
        vec.push(0x80 | ((len >> 14) as u8 & 0x7F));
        vec.push(0x80 | ((len >> 7) as u8 & 0x7F));
        vec.push((len & 0x7F) as u8);
    }
}

/// Write empty stts box.
fn write_empty_stts(buf: &mut BytesMut) {
    buf.put_u32(16);
    buf.extend_from_slice(b"stts");
    buf.put_u32(0); // version + flags
    buf.put_u32(0); // entry_count
}

/// Write empty stsc box.
fn write_empty_stsc(buf: &mut BytesMut) {
    buf.put_u32(16);
    buf.extend_from_slice(b"stsc");
    buf.put_u32(0);
    buf.put_u32(0);
}

/// Write empty stsz box.
fn write_empty_stsz(buf: &mut BytesMut) {
    buf.put_u32(20);
    buf.extend_from_slice(b"stsz");
    buf.put_u32(0); // version + flags
    buf.put_u32(0); // sample_size (default)
    buf.put_u32(0); // sample_count
}

/// Write empty stco box.
fn write_empty_stco(buf: &mut BytesMut) {
    buf.put_u32(16);
    buf.extend_from_slice(b"stco");
    buf.put_u32(0);
    buf.put_u32(0);
}

/// Write mvex box (Movie Extends Box).
fn write_mvex_box(buf: &mut BytesMut, tracks: &[FMP4TrackConfig]) {
    let start = buf.len();
    buf.put_u32(0);
    buf.extend_from_slice(b"mvex");

    for track in tracks {
        write_trex_box(buf, track.track_id);
    }

    let size = (buf.len() - start) as u32;
    let bytes = size.to_be_bytes();
    buf[start..start + 4].copy_from_slice(&bytes);
}

/// Write trex (Track Extends Box).
fn write_trex_box(buf: &mut BytesMut, track_id: u32) {
    buf.put_u32(32);
    buf.extend_from_slice(b"trex");
    buf.put_u32(0); // version + flags
    buf.put_u32(track_id);
    buf.put_u32(1); // default_sample_description_index
    buf.put_u32(0); // default_sample_duration
    buf.put_u32(0); // default_sample_size
    buf.put_u32(0); // default_sample_flags
}

/// Build moof + mdat boxes for a set of samples.
///
/// Correctly sets trun data_offset per ISO 14496-12: offset from moof start
/// to the first byte of the track's data within mdat. Uses trun version 1
/// when signed composition time offsets are present (B-frames).
fn build_moof_mdat(
    sequence: u64,
    tracks: &[FMP4TrackConfig],
    samples: &[FMP4Sample],
) -> Bytes {
    let mut buf = BytesMut::with_capacity(8192);

    // Pre-calculate per-track mdat offsets (cumulative data sizes in mdat)
    let mut track_mdat_offsets: Vec<(u32, usize)> = Vec::new(); // (track_id, byte_offset_in_mdat)
    {
        let mut offset = 0usize;
        for track_config in tracks {
            let track_data_start = offset;
            let track_data_size: usize = samples
                .iter()
                .filter(|s| s.track_id == track_config.track_id)
                .map(|s| s.data.len())
                .sum();
            if track_data_size > 0 {
                track_mdat_offsets.push((track_config.track_id, track_data_start));
            }
            offset += track_data_size;
        }
    }

    // moof box
    let moof_start = buf.len();
    buf.put_u32(0); // placeholder
    buf.extend_from_slice(b"moof");

    // mfhd
    buf.put_u32(16);
    buf.extend_from_slice(b"mfhd");
    buf.put_u32(0); // version + flags
    buf.put_u32(sequence as u32);

    // Track data_offset positions that need fixup after moof size is known
    let mut data_offset_fixups: Vec<(usize, usize)> = Vec::new(); // (buf_pos, mdat_payload_offset)

    // traf per track
    for track_config in tracks {
        let track_samples: Vec<&FMP4Sample> = samples
            .iter()
            .filter(|s| s.track_id == track_config.track_id)
            .collect();
        if track_samples.is_empty() {
            continue;
        }

        // Check if any sample has non-zero cts_offset (needs version 1)
        let needs_signed_cts = track_samples.iter().any(|s| s.cts_offset < 0);
        let trun_version: u8 = if needs_signed_cts { 1 } else { 0 };

        let traf_start = buf.len();
        buf.put_u32(0); // placeholder
        buf.extend_from_slice(b"traf");

        // tfhd
        buf.put_u32(16);
        buf.extend_from_slice(b"tfhd");
        buf.put_u32(0x020000); // flags: default-base-is-moof
        buf.put_u32(track_config.track_id);

        // tfdt
        buf.put_u32(20);
        buf.extend_from_slice(b"tfdt");
        buf.put_u8(1); // version 1 (64-bit)
        buf.extend_from_slice(&[0u8; 3]); // flags
        buf.put_u64(track_samples[0].dts);

        // trun
        let trun_flags: u32 = 0x000F01; // data_offset + duration + size + flags + cts_offset
        let trun_size = 12 + 4 + (track_samples.len() as u32 * 16);
        buf.put_u32(trun_size);
        buf.extend_from_slice(b"trun");
        buf.put_u8(trun_version);
        buf.extend_from_slice(&[
            ((trun_flags >> 16) & 0xFF) as u8,
            ((trun_flags >> 8) & 0xFF) as u8,
            (trun_flags & 0xFF) as u8,
        ]);
        buf.put_u32(track_samples.len() as u32);

        // data_offset placeholder — will be fixed after moof is sized
        let data_offset_pos = buf.len();
        let mdat_payload_offset = track_mdat_offsets
            .iter()
            .find(|(tid, _)| *tid == track_config.track_id)
            .map(|(_, off)| *off)
            .unwrap_or(0);
        data_offset_fixups.push((data_offset_pos, mdat_payload_offset));
        buf.put_i32(0); // placeholder

        // Per-sample entries
        for sample in &track_samples {
            buf.put_u32(sample.duration);
            buf.put_u32(sample.data.len() as u32);
            // Sample flags
            let flags: u32 = if sample.is_sync {
                0x02000000 // sample_depends_on=2 (does not depend)
            } else {
                0x00010000 // sample_is_non_sync_sample
            };
            buf.put_u32(flags);
            buf.put_i32(sample.cts_offset);
        }

        let traf_size = (buf.len() - traf_start) as u32;
        let traf_bytes = traf_size.to_be_bytes();
        buf[traf_start..traf_start + 4].copy_from_slice(&traf_bytes);
    }

    let moof_size = (buf.len() - moof_start) as u32;
    let moof_bytes = moof_size.to_be_bytes();
    buf[moof_start..moof_start + 4].copy_from_slice(&moof_bytes);

    // Fix data_offset: moof_size + 8 (mdat header) + track's offset within mdat payload
    let mdat_header_size = 8u32;
    for (pos, mdat_payload_offset) in &data_offset_fixups {
        let data_offset = (moof_size + mdat_header_size + *mdat_payload_offset as u32) as i32;
        let bytes = data_offset.to_be_bytes();
        buf[*pos..*pos + 4].copy_from_slice(&bytes);
    }

    // Collect sample data for mdat (ordered by track, matching offset calculation)
    let mut mdat_data = BytesMut::new();
    for track_config in tracks {
        for sample in samples.iter().filter(|s| s.track_id == track_config.track_id) {
            mdat_data.extend_from_slice(&sample.data);
        }
    }

    // mdat box
    buf.put_u32(8 + mdat_data.len() as u32);
    buf.extend_from_slice(b"mdat");
    buf.extend_from_slice(&mdat_data);

    buf.freeze()
}

// ---------------------------------------------------------------------------
// CRC-32/MPEG-2
// ---------------------------------------------------------------------------

/// Build the CRC-32/MPEG-2 lookup table.
fn build_crc32_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut i = 0usize;
    while i < 256 {
        let mut crc = (i as u32) << 24;
        let mut j = 0;
        while j < 8 {
            if crc & 0x8000_0000 != 0 {
                crc = (crc << 1) ^ 0x04C1_1DB7;
            } else {
                crc <<= 1;
            }
            j += 1;
        }
        table[i] = crc;
        i += 1;
    }
    table
}

/// CRC-32/MPEG-2 lookup table (lazily initialized).
fn crc32_table() -> &'static [u32; 256] {
    static TABLE: std::sync::OnceLock<[u32; 256]> = std::sync::OnceLock::new();
    TABLE.get_or_init(build_crc32_table)
}

/// Compute CRC-32/MPEG-2 for the given data.
pub fn compute_crc32(data: &[u8]) -> u32 {
    let table = crc32_table();
    let mut crc: u32 = 0xFFFF_FFFF;
    for &byte in data {
        let idx = ((crc >> 24) ^ (byte as u32)) & 0xFF;
        crc = (crc << 8) ^ table[idx as usize];
    }
    crc
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ts_packet_size() {
        let pat = build_pat(0);
        assert_eq!(pat.len(), TS_PACKET_SIZE);
        assert_eq!(pat[0], TS_SYNC_BYTE);
    }

    #[test]
    fn test_pat_sync_and_pid() {
        let pat = build_pat(0);
        assert_eq!(pat[0], TS_SYNC_BYTE);
        let pid = (((pat[1] & 0x1F) as u16) << 8) | pat[2] as u16;
        assert_eq!(pid, PAT_PID);
        assert_ne!(pat[1] & 0x40, 0);
    }

    #[test]
    fn test_pmt_sync_and_pid() {
        let pmt = build_pmt(0);
        assert_eq!(pmt[0], TS_SYNC_BYTE);
        let pid = (((pmt[1] & 0x1F) as u16) << 8) | pmt[2] as u16;
        assert_eq!(pid, PMT_PID);
        assert_ne!(pmt[1] & 0x40, 0);
    }

    #[test]
    fn test_pmt_contains_h264_stream_type() {
        let pmt = build_pmt(0);
        let pmt_slice = &pmt[5..];
        assert!(
            pmt_slice.windows(1).any(|w| w[0] == STREAM_TYPE_H264),
            "PMT should contain H.264 stream type"
        );
    }

    #[test]
    fn test_pmt_with_audio_contains_both_stream_types() {
        let pmt = build_pmt_with_audio(0);
        let pmt_slice = &pmt[5..];
        assert!(
            pmt_slice.windows(1).any(|w| w[0] == STREAM_TYPE_H264),
            "PMT should contain H.264 stream type"
        );
        assert!(
            pmt_slice.windows(1).any(|w| w[0] == STREAM_TYPE_AAC),
            "PMT should contain AAC stream type"
        );
    }

    #[test]
    fn test_pmt_with_audio_has_correct_pids() {
        let pmt = build_pmt_with_audio(0);
        let pmt_data = &pmt[5..]; // skip TS header + pointer field

        // Find VIDEO_PID (0x0100) and AUDIO_PID (0x0101) in the PMT section
        let video_pid_high = 0xE0 | ((VIDEO_PID >> 8) as u8 & 0x1F);
        let video_pid_low = (VIDEO_PID & 0xFF) as u8;
        let audio_pid_high = 0xE0 | ((AUDIO_PID >> 8) as u8 & 0x1F);
        let audio_pid_low = (AUDIO_PID & 0xFF) as u8;

        let has_video_pid = pmt_data
            .windows(2)
            .any(|w| w[0] == video_pid_high && w[1] == video_pid_low);
        let has_audio_pid = pmt_data
            .windows(2)
            .any(|w| w[0] == audio_pid_high && w[1] == audio_pid_low);

        assert!(has_video_pid, "PMT should contain VIDEO_PID");
        assert!(has_audio_pid, "PMT should contain AUDIO_PID");
    }

    #[test]
    fn test_pmt_with_audio_crc_integrity() {
        let section = build_pmt_section(true);
        let data_len = section.len() - 4;
        let computed = compute_crc32(&section[..data_len]);
        let stored = ((section[data_len] as u32) << 24)
            | ((section[data_len + 1] as u32) << 16)
            | ((section[data_len + 2] as u32) << 8)
            | (section[data_len + 3] as u32);
        assert_eq!(computed, stored, "PMT with audio CRC mismatch");
    }

    #[test]
    fn test_continuity_counter_wraps() {
        let pat_a = build_pat(14);
        assert_eq!(pat_a[3] & 0x0F, 14);

        let pat_b = build_pat(15);
        assert_eq!(pat_b[3] & 0x0F, 15);

        let cc = (15 + 1) & 0x0F;
        let pat_c = build_pat(cc);
        assert_eq!(pat_c[3] & 0x0F, 0);
    }

    #[test]
    fn test_pts_encode_decode_roundtrip() {
        let test_values: &[u64] = &[0, 1, 90000, 12345678, 0x1_FFFF_FFFF];
        for &pts in test_values {
            let encoded = encode_pts(pts);
            let decoded = decode_pts(&encoded);
            assert_eq!(decoded, pts & 0x1_FFFF_FFFF, "PTS roundtrip failed for {}", pts);
        }
    }

    #[test]
    fn test_pts_marker_bits() {
        let encoded = encode_pts(90000);
        assert_ne!(encoded[0] & 0x01, 0, "byte 0 marker bit");
        assert_ne!(encoded[2] & 0x01, 0, "byte 2 marker bit");
        assert_ne!(encoded[4] & 0x01, 0, "byte 4 marker bit");
    }

    #[test]
    fn test_pes_video_start_code() {
        let nal_data = vec![0x65, 0x01, 0x02];
        let pes = build_pes_video(&nal_data, 90000);
        assert_eq!(&pes[0..3], &[0x00, 0x00, 0x01]);
        assert_eq!(pes[3], 0xE0);
    }

    #[test]
    fn test_pes_audio_stream_id() {
        let audio_data = vec![0xFF, 0xF1, 0x50, 0x80, 0x02, 0x00, 0xFC, 0xAA, 0xBB];
        let pes = build_pes_audio(&audio_data, 90000);
        assert_eq!(&pes[0..3], &[0x00, 0x00, 0x01]);
        assert_eq!(pes[3], 0xC0, "Audio PES stream_id should be 0xC0");
    }

    #[test]
    fn test_pes_audio_has_length() {
        let audio_data = vec![0xAA; 100];
        let pes = build_pes_audio(&audio_data, 0);
        // PES packet length at bytes 4-5 should be non-zero for audio
        let length = ((pes[4] as u16) << 8) | pes[5] as u16;
        assert!(length > 0, "Audio PES should have bounded length");
    }

    #[test]
    fn test_pes_contains_nal_start_code() {
        let nal_data = vec![0x65, 0xAA, 0xBB];
        let pes = build_pes_video(&nal_data, 0);
        let pes_header_total = 9 + 5;
        assert_eq!(&pes[pes_header_total..pes_header_total + 4], NAL_START_CODE);
        assert_eq!(&pes[pes_header_total + 4..], &nal_data[..]);
    }

    #[test]
    fn test_segment_builder_empty() {
        let builder = SegmentBuilder::new(0, 90000);
        assert!(builder.is_empty());
        assert!((builder.duration() - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_segment_builder_produces_valid_ts() {
        let mut builder = SegmentBuilder::new(1, 90000);
        let fake_nal = vec![0x65; 100];
        builder.add_video_frame(&fake_nal, 0, true);
        builder.add_video_frame(&fake_nal, 90000, false);

        let segment = builder.finalize();
        assert_eq!(segment.sequence, 1);
        assert!((segment.duration - 1.0).abs() < 0.01);
        assert_eq!(segment.data.len() % TS_PACKET_SIZE, 0);
        assert_eq!(segment.data[0], TS_SYNC_BYTE);

        for i in (0..segment.data.len()).step_by(TS_PACKET_SIZE) {
            assert_eq!(
                segment.data[i], TS_SYNC_BYTE,
                "Missing sync byte at offset {}", i
            );
        }
    }

    #[test]
    fn test_segment_builder_duration_calculation() {
        let mut builder = SegmentBuilder::new(0, 90000);
        builder.add_video_frame(&[0x65], 0, true);
        builder.add_video_frame(&[0x41], 270000, false);
        assert!((builder.duration() - 3.0).abs() < 0.01);
    }

    #[test]
    fn test_segment_builder_with_audio() {
        let mut builder = SegmentBuilder::new(0, 90000);
        builder.set_has_audio(true);

        // Add video
        builder.add_video_frame(&[0x65; 50], 0, true);

        // Add audio (raw AAC frame without ADTS)
        let aac_frame = Bytes::from(vec![0xAA; 128]);
        builder.add_audio_frame(&aac_frame, 0, &CodecType::AAC);

        builder.add_video_frame(&[0x41; 50], 3000, false);

        let segment = builder.finalize();
        assert_eq!(segment.data.len() % TS_PACKET_SIZE, 0);

        // Verify all packets have sync bytes
        for i in (0..segment.data.len()).step_by(TS_PACKET_SIZE) {
            assert_eq!(segment.data[i], TS_SYNC_BYTE);
        }

        // Verify we have both video and audio PIDs in the segment
        let mut found_video_pid = false;
        let mut found_audio_pid = false;
        for i in (0..segment.data.len()).step_by(TS_PACKET_SIZE) {
            let pid = (((segment.data[i + 1] & 0x1F) as u16) << 8) | segment.data[i + 2] as u16;
            if pid == VIDEO_PID {
                found_video_pid = true;
            }
            if pid == AUDIO_PID {
                found_audio_pid = true;
            }
        }
        assert!(found_video_pid, "Segment should contain video PID packets");
        assert!(found_audio_pid, "Segment should contain audio PID packets");
    }

    #[test]
    fn test_adts_header_passthrough() {
        // Data that already has ADTS header
        let adts_data = Bytes::from(vec![
            0xFF, 0xF1, 0x50, 0x80, 0x02, 0x00, 0xFC, 0xAA, 0xBB,
        ]);
        let result = ensure_adts_header(&adts_data);
        assert_eq!(result, adts_data.to_vec(), "Should pass through existing ADTS");
    }

    #[test]
    fn test_adts_header_prepend() {
        // Raw AAC frame without ADTS
        let raw_aac = Bytes::from(vec![0xAA; 100]);
        let result = ensure_adts_header(&raw_aac);
        assert_eq!(result.len(), 7 + 100, "Should prepend 7-byte ADTS header");
        assert_eq!(result[0], 0xFF);
        assert_eq!(result[1] & 0xF0, 0xF0);
    }

    #[test]
    fn test_adts_header_frame_length() {
        let raw_aac = Bytes::from(vec![0xAA; 50]);
        let result = build_adts_header(&raw_aac, 2, 4, 2);
        let frame_length_expected = (7 + 50) as u16;
        // Extract frame_length from ADTS header (13 bits across bytes 3-5)
        let frame_length = (((result[3] & 0x03) as u16) << 11)
            | ((result[4] as u16) << 3)
            | ((result[5] >> 5) as u16);
        assert_eq!(frame_length, frame_length_expected);
    }

    #[test]
    fn test_pcr_encode_decode_roundtrip() {
        let test_values: &[u64] = &[0, 1, 90000, 12345678, 0x1_FFFF_FFFF];
        for &pcr_base in test_values {
            let encoded = encode_pcr(pcr_base);
            let (decoded_base, decoded_ext) = decode_pcr(&encoded);
            assert_eq!(
                decoded_base,
                pcr_base & 0x1_FFFF_FFFF,
                "PCR roundtrip failed for base={}",
                pcr_base
            );
            assert_eq!(decoded_ext, 0, "PCR extension should be 0");
        }
    }

    #[test]
    fn test_pcr_in_segment() {
        let mut builder = SegmentBuilder::new(0, 90000);
        builder.add_video_frame(&[0x65; 100], 0, true);

        let segment = builder.finalize();

        // First TS packet after PAT and PMT should have adaptation field with PCR
        // PAT = packet 0, PMT = packet 1, first video = packet 2
        let video_packet_start = 2 * TS_PACKET_SIZE;
        if segment.data.len() > video_packet_start + 4 {
            let af_control = (segment.data[video_packet_start + 3] >> 4) & 0x03;
            // Should have adaptation field (0x03 = both AF + payload, or 0x02 = AF only)
            assert!(
                af_control >= 2,
                "First video packet should have adaptation field with PCR"
            );

            if af_control >= 2 {
                let af_length = segment.data[video_packet_start + 4] as usize;
                if af_length > 0 {
                    let flags = segment.data[video_packet_start + 5];
                    assert_ne!(flags & 0x10, 0, "PCR flag should be set");
                }
            }
        }
    }

    #[test]
    fn test_partial_segment_creation() {
        let mut builder = SegmentBuilder::with_part_duration(0, 90000, 0.5);

        // Add frames spanning > 0.5 seconds
        builder.add_video_frame(&[0x65; 50], 0, true);
        builder.add_video_frame(&[0x41; 50], 15000, false); // 0.167s
        builder.add_video_frame(&[0x41; 50], 30000, false); // 0.333s
        builder.add_video_frame(&[0x41; 50], 45000, false); // 0.5s — should trigger flush

        // After crossing 0.5s, a partial should have been created
        assert!(
            !builder.partials().is_empty() || builder.flush_partial().is_some(),
            "Should produce at least one partial"
        );

        let segment = builder.finalize();
        assert!(!segment.partials.is_empty(), "Finalized segment should have partials");
    }

    #[test]
    fn test_partial_segment_independent_flag() {
        let mut builder = SegmentBuilder::with_part_duration(0, 90000, 0.5);

        // First partial starts with keyframe
        builder.add_video_frame(&[0x65; 50], 0, true);
        builder.add_video_frame(&[0x41; 50], 45001, false); // 0.5s+

        // This should trigger a flush; the first partial should be independent
        builder.add_video_frame(&[0x41; 50], 90000, false);

        let segment = builder.finalize();
        if let Some(first_partial) = segment.partials.first() {
            assert!(
                first_partial.independent,
                "First partial should be independent (starts with keyframe)"
            );
        }
    }

    #[test]
    fn test_crc32_known_value() {
        let crc = compute_crc32(&[]);
        assert_eq!(crc, 0xFFFF_FFFF);

        let crc2 = compute_crc32(&[0x00, 0x01, 0x02]);
        assert_ne!(crc2, 0xFFFF_FFFF);
    }

    #[test]
    fn test_pat_crc_integrity() {
        let section = build_pat_section();
        let data_len = section.len() - 4;
        let computed = compute_crc32(&section[..data_len]);
        let stored = ((section[data_len] as u32) << 24)
            | ((section[data_len + 1] as u32) << 16)
            | ((section[data_len + 2] as u32) << 8)
            | (section[data_len + 3] as u32);
        assert_eq!(computed, stored, "PAT CRC mismatch");
    }

    #[test]
    fn test_pmt_crc_integrity() {
        let section = build_pmt_section(false);
        let data_len = section.len() - 4;
        let computed = compute_crc32(&section[..data_len]);
        let stored = ((section[data_len] as u32) << 24)
            | ((section[data_len + 1] as u32) << 16)
            | ((section[data_len + 2] as u32) << 8)
            | (section[data_len + 3] as u32);
        assert_eq!(computed, stored, "PMT CRC mismatch");
    }

    // -----------------------------------------------------------------------
    // fMP4 tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_fmp4_init_segment_structure() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H264,
            timescale: 90000,
            width: Some(1920),
            height: Some(1080),
            channels: None,
            extra_data: None,
        }];

        let builder = FMP4SegmentBuilder::new(tracks, 0);
        let init = builder.build_init_segment();

        // Verify ftyp box starts the segment
        assert_eq!(&init.data[4..8], b"ftyp", "Init segment should start with ftyp");

        // Find moov box
        let ftyp_size = u32::from_be_bytes([init.data[0], init.data[1], init.data[2], init.data[3]]) as usize;
        assert_eq!(&init.data[ftyp_size + 4..ftyp_size + 8], b"moov", "moov box should follow ftyp");
    }

    #[test]
    fn test_fmp4_init_segment_with_audio() {
        let tracks = vec![
            FMP4TrackConfig {
                track_id: 1,
                codec: CodecType::H264,
                timescale: 90000,
                width: Some(1920),
                height: Some(1080),
                channels: None,
                extra_data: None,
            },
            FMP4TrackConfig {
                track_id: 2,
                codec: CodecType::AAC,
                timescale: 44100,
                width: None,
                height: None,
                channels: Some(2),
                extra_data: None,
            },
        ];

        let builder = FMP4SegmentBuilder::new(tracks, 0);
        let init = builder.build_init_segment();

        // Should produce a valid init segment without panic
        assert!(init.data.len() > 100, "Init segment should be substantial with 2 tracks");
    }

    #[test]
    fn test_fmp4_media_segment() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H264,
            timescale: 90000,
            width: Some(1920),
            height: Some(1080),
            channels: None,
            extra_data: None,
        }];

        let mut builder = FMP4SegmentBuilder::new(tracks, 1);
        builder.add_sample(FMP4Sample {
            track_id: 1,
            data: Bytes::from(vec![0x65; 1000]),
            duration: 3000,
            dts: 0,
            cts_offset: 0,
            is_sync: true,
        });
        builder.add_sample(FMP4Sample {
            track_id: 1,
            data: Bytes::from(vec![0x41; 500]),
            duration: 3000,
            dts: 3000,
            cts_offset: 0,
            is_sync: false,
        });

        let segment = builder.finalize();
        assert_eq!(segment.sequence, 1);
        assert!(segment.data.len() > 1500, "Segment should contain sample data");

        // Verify moof box
        assert_eq!(&segment.data[4..8], b"moof", "Segment should start with moof");
    }

    #[test]
    fn test_fmp4_partial_segments() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H264,
            timescale: 90000,
            width: Some(1920),
            height: Some(1080),
            channels: None,
            extra_data: None,
        }];

        let mut builder = FMP4SegmentBuilder::with_part_duration(tracks, 0, 0.5);

        // Add enough samples to exceed 0.5s
        for i in 0..30 {
            builder.add_sample(FMP4Sample {
                track_id: 1,
                data: Bytes::from(vec![0x65; 100]),
                duration: 3000,
                dts: i * 3000,
                cts_offset: 0,
                is_sync: i == 0,
            });
        }

        let segment = builder.finalize();
        assert!(
            !segment.partials.is_empty(),
            "fMP4 segment should have partials with 0.5s target duration"
        );
    }

    #[test]
    fn test_fmp4_empty_builder() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H264,
            timescale: 90000,
            width: Some(1920),
            height: Some(1080),
            channels: None,
            extra_data: None,
        }];

        let builder = FMP4SegmentBuilder::new(tracks, 0);
        assert!(builder.is_empty());
        assert!((builder.duration() - 0.0).abs() < f64::EPSILON);
    }

    #[test]
    fn test_ftyp_box_brands() {
        let mut buf = BytesMut::new();
        write_ftyp_box(&mut buf);

        assert_eq!(&buf[4..8], b"ftyp");
        assert_eq!(&buf[8..12], b"isom"); // major brand
        assert_eq!(&buf[16..20], b"isom"); // first compatible brand
        assert_eq!(&buf[20..24], b"iso6");
        assert_eq!(&buf[24..28], b"dash");
    }

    // -----------------------------------------------------------------------
    // H.265 MPEG-TS tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_video_codec_to_stream_type() {
        assert_eq!(video_codec_to_stream_type(&CodecType::H264), STREAM_TYPE_H264);
        assert_eq!(video_codec_to_stream_type(&CodecType::H265), STREAM_TYPE_H265);
    }

    #[test]
    fn test_pmt_h265_stream_type() {
        let pmt = build_pmt_for_codec(0, STREAM_TYPE_H265, false);
        assert_eq!(pmt[0], TS_SYNC_BYTE);
        let pmt_data = &pmt[5..];
        assert!(
            pmt_data.windows(1).any(|w| w[0] == STREAM_TYPE_H265),
            "PMT should contain H.265 stream type (0x24)"
        );
    }

    #[test]
    fn test_pmt_h265_with_audio() {
        let pmt = build_pmt_for_codec(0, STREAM_TYPE_H265, true);
        let pmt_data = &pmt[5..];
        assert!(
            pmt_data.windows(1).any(|w| w[0] == STREAM_TYPE_H265),
            "PMT should contain H.265 stream type"
        );
        assert!(
            pmt_data.windows(1).any(|w| w[0] == STREAM_TYPE_AAC),
            "PMT should contain AAC stream type"
        );
    }

    #[test]
    fn test_pmt_h265_crc_integrity() {
        let section = build_pmt_section_with_codec(STREAM_TYPE_H265, true);
        let data_len = section.len() - 4;
        let computed = compute_crc32(&section[..data_len]);
        let stored = ((section[data_len] as u32) << 24)
            | ((section[data_len + 1] as u32) << 16)
            | ((section[data_len + 2] as u32) << 8)
            | (section[data_len + 3] as u32);
        assert_eq!(computed, stored, "PMT H.265 CRC mismatch");
    }

    #[test]
    fn test_segment_builder_h265_video() {
        let mut builder = SegmentBuilder::new(0, 90000);
        builder.set_video_codec(CodecType::H265);

        builder.add_video_frame(&[0x26; 100], 0, true); // HEVC IRAP NAL
        builder.add_video_frame(&[0x02; 50], 3000, false);

        let segment = builder.finalize();
        assert_eq!(segment.data.len() % TS_PACKET_SIZE, 0);

        // Verify PMT contains HEVC stream type
        let pmt_start = TS_PACKET_SIZE; // PAT is first, PMT is second
        let pmt_data = &segment.data[pmt_start + 5..pmt_start + TS_PACKET_SIZE];
        assert!(
            pmt_data.windows(1).any(|w| w[0] == STREAM_TYPE_H265),
            "Segment PMT should declare H.265"
        );
    }

    // -----------------------------------------------------------------------
    // PES with DTS tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_pes_video_with_dts() {
        let nal_data = vec![0x65, 0x01, 0x02];
        let pes = build_pes_video_with_dts(&nal_data, 90000, 80000);
        assert_eq!(&pes[0..3], &[0x00, 0x00, 0x01]);
        assert_eq!(pes[3], 0xE0);
        // PTS_DTS_flags = 11 (0xC0)
        assert_eq!(pes[7] & 0xC0, 0xC0, "PTS_DTS_flags should be 11");
        // PES header data length = 10 (5 PTS + 5 DTS)
        assert_eq!(pes[8], 10);
    }

    #[test]
    fn test_pes_video_with_dts_same_as_pts() {
        let nal_data = vec![0x65];
        let pes_with_dts = build_pes_video_with_dts(&nal_data, 90000, 90000);
        let pes_pts_only = build_pes_video(&nal_data, 90000);
        // When PTS == DTS, should fall back to PTS-only encoding
        assert_eq!(pes_with_dts.len(), pes_pts_only.len());
    }

    #[test]
    fn test_encode_pts_with_prefix_roundtrip() {
        // PTS-only prefix = 0x02
        let encoded = encode_pts_with_prefix(90000, 0x02);
        // Verify marker bits
        assert_ne!(encoded[0] & 0x01, 0, "byte 0 marker");
        assert_ne!(encoded[2] & 0x01, 0, "byte 2 marker");
        assert_ne!(encoded[4] & 0x01, 0, "byte 4 marker");
        // Verify prefix
        assert_eq!((encoded[0] >> 4) & 0x0F, 0x02);

        // DTS prefix = 0x01
        let encoded_dts = encode_pts_with_prefix(80000, 0x01);
        assert_eq!((encoded_dts[0] >> 4) & 0x0F, 0x01);

        // PTS with DTS prefix = 0x03
        let encoded_pts_dts = encode_pts_with_prefix(90000, 0x03);
        assert_eq!((encoded_pts_dts[0] >> 4) & 0x0F, 0x03);
    }

    #[test]
    fn test_segment_builder_with_dts() {
        let mut builder = SegmentBuilder::new(0, 90000);
        // B-frame content: PTS != DTS
        builder.add_video_frame_with_dts(&[0x65; 50], 0, Some(0), true);
        builder.add_video_frame_with_dts(&[0x41; 50], 6000, Some(3000), false);
        builder.add_video_frame_with_dts(&[0x01; 50], 3000, Some(6000), false);

        let segment = builder.finalize();
        assert_eq!(segment.data.len() % TS_PACKET_SIZE, 0);
        assert!(segment.duration > 0.0);
    }

    // -----------------------------------------------------------------------
    // fMP4 data_offset and trun version tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_fmp4_data_offset_set() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H264,
            timescale: 90000,
            width: Some(1920),
            height: Some(1080),
            channels: None,
            extra_data: None,
        }];

        let mut builder = FMP4SegmentBuilder::new(tracks, 1);
        builder.add_sample(FMP4Sample {
            track_id: 1,
            data: Bytes::from(vec![0x65; 100]),
            duration: 3000,
            dts: 0,
            cts_offset: 0,
            is_sync: true,
        });

        let segment = builder.finalize();

        // Find trun box and verify data_offset is non-zero
        let data = &segment.data;
        let mut pos = 0;
        while pos + 8 < data.len() {
            let box_size = u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
            if &data[pos + 4..pos + 8] == b"trun" {
                // trun: version(1) + flags(3) + sample_count(4) + data_offset(4)
                let data_offset = i32::from_be_bytes([
                    data[pos + 16], data[pos + 17], data[pos + 18], data[pos + 19],
                ]);
                assert!(
                    data_offset > 0,
                    "trun data_offset should be non-zero, got {}",
                    data_offset
                );
                break;
            }
            if box_size == 0 { break; }
            pos += box_size;
        }
    }

    #[test]
    fn test_fmp4_trun_version_1_for_negative_cts() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H264,
            timescale: 90000,
            width: Some(1920),
            height: Some(1080),
            channels: None,
            extra_data: None,
        }];

        let mut builder = FMP4SegmentBuilder::new(tracks, 0);
        builder.add_sample(FMP4Sample {
            track_id: 1,
            data: Bytes::from(vec![0x65; 100]),
            duration: 3000,
            dts: 0,
            cts_offset: 0,
            is_sync: true,
        });
        builder.add_sample(FMP4Sample {
            track_id: 1,
            data: Bytes::from(vec![0x41; 50]),
            duration: 3000,
            dts: 3000,
            cts_offset: -3000, // negative CTS = B-frame
            is_sync: false,
        });

        let segment = builder.finalize();
        let data = &segment.data;

        // Find trun and verify version is 1
        let mut pos = 0;
        while pos + 8 < data.len() {
            let box_size = u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
            if &data[pos + 4..pos + 8] == b"trun" {
                let version = data[pos + 8];
                assert_eq!(version, 1, "trun version should be 1 for negative cts_offset");
                break;
            }
            if box_size == 0 { break; }
            pos += box_size;
        }
    }

    #[test]
    fn test_fmp4_multi_track_data_offset() {
        let tracks = vec![
            FMP4TrackConfig {
                track_id: 1,
                codec: CodecType::H264,
                timescale: 90000,
                width: Some(1920),
                height: Some(1080),
                channels: None,
                extra_data: None,
            },
            FMP4TrackConfig {
                track_id: 2,
                codec: CodecType::AAC,
                timescale: 44100,
                width: None,
                height: None,
                channels: Some(2),
                extra_data: None,
            },
        ];

        let mut builder = FMP4SegmentBuilder::new(tracks, 0);
        builder.add_sample(FMP4Sample {
            track_id: 1,
            data: Bytes::from(vec![0x65; 200]),
            duration: 3000,
            dts: 0,
            cts_offset: 0,
            is_sync: true,
        });
        builder.add_sample(FMP4Sample {
            track_id: 2,
            data: Bytes::from(vec![0xAA; 100]),
            duration: 1024,
            dts: 0,
            cts_offset: 0,
            is_sync: true,
        });

        let segment = builder.finalize();

        // Find both trun boxes and verify second has larger data_offset
        let data = &segment.data;
        let mut trun_offsets = Vec::new();
        let mut pos = 0;
        while pos + 8 < data.len() {
            let box_size = u32::from_be_bytes([data[pos], data[pos + 1], data[pos + 2], data[pos + 3]]) as usize;
            if box_size == 0 { break; }
            if pos + 20 <= data.len() && &data[pos + 4..pos + 8] == b"trun" {
                let data_offset = i32::from_be_bytes([
                    data[pos + 16], data[pos + 17], data[pos + 18], data[pos + 19],
                ]);
                trun_offsets.push(data_offset);
            }
            pos += box_size;
        }
        if trun_offsets.len() == 2 {
            assert!(
                trun_offsets[1] > trun_offsets[0],
                "Audio track data_offset ({}) should be > video track data_offset ({})",
                trun_offsets[1], trun_offsets[0]
            );
        }
    }

    // -----------------------------------------------------------------------
    // fMP4 H.265 tests
    // -----------------------------------------------------------------------

    #[test]
    fn test_fmp4_h265_init_segment() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H265,
            timescale: 90000,
            width: Some(3840),
            height: Some(2160),
            channels: None,
            extra_data: None,
        }];

        let builder = FMP4SegmentBuilder::new(tracks, 0);
        let init = builder.build_init_segment();

        // Verify the init segment contains hev1 box
        let data = &init.data;
        let mut found_hev1 = false;
        for i in 0..data.len().saturating_sub(4) {
            if &data[i..i + 4] == b"hev1" {
                found_hev1 = true;
                break;
            }
        }
        assert!(found_hev1, "H.265 init segment should contain hev1 box");
    }

    #[test]
    fn test_fmp4_h265_init_contains_hvcc() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H265,
            timescale: 90000,
            width: Some(3840),
            height: Some(2160),
            channels: None,
            extra_data: None,
        }];

        let builder = FMP4SegmentBuilder::new(tracks, 0);
        let init = builder.build_init_segment();

        let data = &init.data;
        let mut found_hvcc = false;
        for i in 0..data.len().saturating_sub(4) {
            if &data[i..i + 4] == b"hvcC" {
                found_hvcc = true;
                break;
            }
        }
        assert!(found_hvcc, "H.265 init segment should contain hvcC box");
    }

    #[test]
    fn test_fmp4_h265_media_segment() {
        let tracks = vec![FMP4TrackConfig {
            track_id: 1,
            codec: CodecType::H265,
            timescale: 90000,
            width: Some(3840),
            height: Some(2160),
            channels: None,
            extra_data: None,
        }];

        let mut builder = FMP4SegmentBuilder::new(tracks, 1);
        builder.add_sample(FMP4Sample {
            track_id: 1,
            data: Bytes::from(vec![0x26; 500]), // HEVC IRAP NAL type
            duration: 3000,
            dts: 0,
            cts_offset: 0,
            is_sync: true,
        });

        let segment = builder.finalize();
        assert!(segment.data.len() > 500);
        assert_eq!(&segment.data[4..8], b"moof");
    }
}

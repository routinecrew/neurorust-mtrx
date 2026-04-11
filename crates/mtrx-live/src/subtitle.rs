//! Subtitle generation — produces WebVTT subtitles from translations.
//!
//! Maintains a rolling subtitle buffer per language and generates
//! WebVTT-compatible output for HLS subtitle tracks or API streaming.

use std::collections::VecDeque;
use std::fmt;

use serde::{Deserialize, Serialize};

/// A single subtitle cue.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct SubtitleCue {
    /// Start time in milliseconds (relative to stream start).
    pub start_ms: u64,
    /// End time in milliseconds.
    pub end_ms: u64,
    /// Subtitle text.
    pub text: String,
    /// Language (ISO 639-1).
    pub language: String,
    /// Segment index from STT.
    pub segment_index: u64,
}

impl fmt::Display for SubtitleCue {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            f,
            "{} --> {}\n{}",
            format_vtt_time(self.start_ms),
            format_vtt_time(self.end_ms),
            self.text
        )
    }
}

/// Rolling subtitle buffer for a single language.
pub struct SubtitleBuffer {
    language: String,
    cues: VecDeque<SubtitleCue>,
    /// Maximum number of cues to keep.
    max_cues: usize,
    /// Base timestamp (first cue's start time).
    base_ms: Option<u64>,
}

impl SubtitleBuffer {
    /// Create a new subtitle buffer.
    pub fn new(language: &str, max_cues: usize) -> Self {
        Self {
            language: language.to_string(),
            cues: VecDeque::with_capacity(max_cues),
            max_cues,
            base_ms: None,
        }
    }

    /// Add a subtitle cue.
    pub fn push(&mut self, text: &str, start_ms: u64, duration_ms: u64, segment_index: u64) {
        if self.base_ms.is_none() {
            self.base_ms = Some(start_ms);
        }

        let relative_start = start_ms - self.base_ms.unwrap_or(0);
        let cue = SubtitleCue {
            start_ms: relative_start,
            end_ms: relative_start + duration_ms,
            text: text.to_string(),
            language: self.language.clone(),
            segment_index,
        };

        if self.cues.len() >= self.max_cues {
            self.cues.pop_front();
        }
        self.cues.push_back(cue);
    }

    /// Generate WebVTT output for all buffered cues.
    pub fn to_webvtt(&self) -> String {
        let mut out = String::from("WEBVTT\n\n");
        for (i, cue) in self.cues.iter().enumerate() {
            out.push_str(&format!("{}\n{}\n\n", i + 1, cue));
        }
        out
    }

    /// Generate WebVTT for cues within a time window (for HLS segments).
    pub fn to_webvtt_segment(&self, start_ms: u64, end_ms: u64) -> String {
        let mut out = String::from("WEBVTT\n\n");
        let mut idx = 1;
        for cue in &self.cues {
            if cue.end_ms >= start_ms && cue.start_ms < end_ms {
                out.push_str(&format!("{}\n{}\n\n", idx, cue));
                idx += 1;
            }
        }
        out
    }

    /// Get the latest cue (for real-time display).
    pub fn latest(&self) -> Option<&SubtitleCue> {
        self.cues.back()
    }

    /// Get all cues.
    pub fn cues(&self) -> &VecDeque<SubtitleCue> {
        &self.cues
    }

    /// Language of this buffer.
    pub fn language(&self) -> &str {
        &self.language
    }

    /// Number of buffered cues.
    pub fn len(&self) -> usize {
        self.cues.len()
    }

    /// Check if buffer is empty.
    pub fn is_empty(&self) -> bool {
        self.cues.is_empty()
    }

    /// Clear all cues.
    pub fn clear(&mut self) {
        self.cues.clear();
        self.base_ms = None;
    }
}

/// Format milliseconds as WebVTT timestamp (HH:MM:SS.mmm).
fn format_vtt_time(ms: u64) -> String {
    let hours = ms / 3_600_000;
    let minutes = (ms % 3_600_000) / 60_000;
    let seconds = (ms % 60_000) / 1_000;
    let millis = ms % 1_000;
    format!("{hours:02}:{minutes:02}:{seconds:02}.{millis:03}")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_format_vtt_time() {
        assert_eq!(format_vtt_time(0), "00:00:00.000");
        assert_eq!(format_vtt_time(1500), "00:00:01.500");
        assert_eq!(format_vtt_time(65_300), "00:01:05.300");
        assert_eq!(format_vtt_time(3_661_999), "01:01:01.999");
    }

    #[test]
    fn test_subtitle_cue_display() {
        let cue = SubtitleCue {
            start_ms: 1000,
            end_ms: 4000,
            text: "Hello World".to_string(),
            language: "en".to_string(),
            segment_index: 0,
        };
        let display = format!("{cue}");
        assert!(display.contains("00:00:01.000 --> 00:00:04.000"));
        assert!(display.contains("Hello World"));
    }

    #[test]
    fn test_subtitle_buffer_push_and_webvtt() {
        let mut buf = SubtitleBuffer::new("en", 100);
        buf.push("Hello", 0, 3000, 0);
        buf.push("World", 3000, 3000, 1);

        assert_eq!(buf.len(), 2);
        assert_eq!(buf.language(), "en");

        let vtt = buf.to_webvtt();
        assert!(vtt.starts_with("WEBVTT"));
        assert!(vtt.contains("Hello"));
        assert!(vtt.contains("World"));
        assert!(vtt.contains("00:00:00.000 --> 00:00:03.000"));
        assert!(vtt.contains("00:00:03.000 --> 00:00:06.000"));
    }

    #[test]
    fn test_subtitle_buffer_max_cues() {
        let mut buf = SubtitleBuffer::new("ko", 3);
        for i in 0..5 {
            buf.push(&format!("Cue {i}"), i * 3000, 3000, i);
        }
        assert_eq!(buf.len(), 3);
        assert_eq!(buf.cues().front().unwrap().text, "Cue 2");
        assert_eq!(buf.cues().back().unwrap().text, "Cue 4");
    }

    #[test]
    fn test_subtitle_buffer_segment() {
        let mut buf = SubtitleBuffer::new("ja", 100);
        buf.push("A", 0, 3000, 0);
        buf.push("B", 3000, 3000, 1);
        buf.push("C", 6000, 3000, 2);
        buf.push("D", 9000, 3000, 3);

        let segment = buf.to_webvtt_segment(2000, 7000);
        assert!(segment.contains("A")); // 0-3000 overlaps 2000-7000
        assert!(segment.contains("B")); // 3000-6000 overlaps 2000-7000
        assert!(segment.contains("C")); // 6000-9000 overlaps 2000-7000
        assert!(!segment.contains("\nD\n")); // 9000-12000 doesn't overlap
    }

    #[test]
    fn test_subtitle_buffer_clear() {
        let mut buf = SubtitleBuffer::new("en", 100);
        buf.push("test", 0, 3000, 0);
        assert!(!buf.is_empty());
        buf.clear();
        assert!(buf.is_empty());
    }

    #[test]
    fn test_subtitle_cue_serialization() {
        let cue = SubtitleCue {
            start_ms: 0,
            end_ms: 3000,
            text: "Hello".to_string(),
            language: "en".to_string(),
            segment_index: 0,
        };
        let json = serde_json::to_string(&cue).unwrap();
        assert!(json.contains("\"text\":\"Hello\""));
        assert!(json.contains("\"language\":\"en\""));
    }
}

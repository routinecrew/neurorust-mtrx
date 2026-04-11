//! Integration tests for mtrx-live crate.
//!
//! Verifies the complete data flow using mocks — no real API calls.

use std::collections::HashMap;
use std::sync::Arc;

use async_trait::async_trait;
use bytes::Bytes;
use tokio::sync::RwLock;

use mtrx_core::contracts::{
    PathId, PathRegistry, StreamReceiver, StreamSender, TrackInfo,
    new_stream_bus,
};
use mtrx_live::*;

// ---------------------------------------------------------------------------
// MockPathRegistry (local copy for integration tests)
// ---------------------------------------------------------------------------

struct MockPathRegistry {
    paths: RwLock<HashMap<String, MockPath>>,
}

struct MockPath {
    sender: StreamSender,
    tracks: Vec<TrackInfo>,
}

impl MockPathRegistry {
    fn new() -> Self {
        Self {
            paths: RwLock::new(HashMap::new()),
        }
    }
}

#[async_trait]
impl PathRegistry for MockPathRegistry {
    async fn publish(
        &self,
        path: &str,
        tracks: Vec<TrackInfo>,
    ) -> anyhow::Result<StreamSender> {
        let (sender, _) = new_stream_bus();
        self.paths.write().await.insert(
            path.to_string(),
            MockPath {
                sender: sender.clone(),
                tracks,
            },
        );
        Ok(sender)
    }

    async fn subscribe(
        &self,
        path: &str,
    ) -> anyhow::Result<(StreamReceiver, Vec<TrackInfo>)> {
        let paths = self.paths.read().await;
        let mock_path = paths
            .get(path)
            .ok_or_else(|| anyhow::anyhow!("path not found: {}", path))?;
        let receiver = mock_path.sender.subscribe();
        let tracks = mock_path.tracks.clone();
        Ok((receiver, tracks))
    }

    async fn unpublish(&self, path: &str) -> anyhow::Result<()> {
        self.paths.write().await.remove(path);
        Ok(())
    }

    async fn list_paths(&self) -> Vec<PathId> {
        self.paths
            .read()
            .await
            .keys()
            .map(|k| PathId(k.clone()))
            .collect()
    }
}

// ---------------------------------------------------------------------------
// Helper functions
// ---------------------------------------------------------------------------

fn make_stt_config() -> SttConfig {
    SttConfig {
        api_url: "http://localhost:9999/v1/audio/transcriptions".to_string(),
        api_key: "test-key".to_string(),
        model: "whisper-1".to_string(),
        language: Some("ko".to_string()),
        response_format: "verbose_json".to_string(),
        timeout_secs: 30,
    }
}

fn make_translate_config(backend: TranslateBackend) -> TranslateConfig {
    TranslateConfig {
        backend,
        api_key: "test-translate-key".to_string(),
        target_languages: vec!["en".to_string(), "ja".to_string()],
        source_language: Some("ko".to_string()),
        api_url: None,
        model: "gpt-4o-mini".to_string(),
        timeout_secs: 15,
    }
}

fn make_tts_config() -> TtsConfig {
    TtsConfig {
        backend: TtsBackend::Openai,
        api_key: "test-tts-key".to_string(),
        api_url: None,
        model: "tts-1".to_string(),
        voice: "alloy".to_string(),
        response_format: "aac".to_string(),
        speed: 1.0,
        timeout_secs: 30,
    }
}

// ---------------------------------------------------------------------------
// 1. LiveConfig serialization roundtrip
// ---------------------------------------------------------------------------

#[test]
fn test_live_config_serialization() {
    let config = LiveConfig {
        enabled: true,
        stt: make_stt_config(),
        segment_duration_secs: 10,
        translate: Some(make_translate_config(TranslateBackend::Deepl)),
        tts: Some(make_tts_config()),
        per_language_voices: std::collections::HashMap::new(),
    };

    let json = serde_json::to_string(&config).expect("LiveConfig serialization failed");
    let deserialized: LiveConfig =
        serde_json::from_str(&json).expect("LiveConfig deserialization failed");

    assert_eq!(deserialized.enabled, config.enabled);
    assert_eq!(deserialized.segment_duration_secs, 10);
    assert_eq!(deserialized.stt.api_key, "test-key");
    assert!(deserialized.translate.is_some());
    assert!(deserialized.tts.is_some());

    let translate = deserialized.translate.expect("translate should be Some");
    assert_eq!(translate.target_languages, vec!["en", "ja"]);

    let tts = deserialized.tts.expect("tts should be Some");
    assert_eq!(tts.voice, "alloy");
}

// ---------------------------------------------------------------------------
// 2. LivePipelineConfig construction
// ---------------------------------------------------------------------------

#[test]
fn test_live_pipeline_config_construction() {
    // With translate + tts
    let config_full = LivePipelineConfig {
        audio: AudioExtractorConfig::default(),
        stt: make_stt_config(),
        translate: Some(make_translate_config(TranslateBackend::Openai)),
        tts: Some(make_tts_config()),
        per_language_voices: std::collections::HashMap::new(),
    };
    assert!(config_full.translate.is_some());
    assert!(config_full.tts.is_some());
    assert_eq!(config_full.stt.model, "whisper-1");

    // Without translate + tts
    let config_minimal = LivePipelineConfig {
        audio: AudioExtractorConfig::default(),
        stt: make_stt_config(),
        translate: None,
        tts: None,
        per_language_voices: std::collections::HashMap::new(),
    };
    assert!(config_minimal.translate.is_none());
    assert!(config_minimal.tts.is_none());
}

// ---------------------------------------------------------------------------
// 3. SubtitleBuffer WebVTT format validation
// ---------------------------------------------------------------------------

#[test]
fn test_subtitle_buffer_webvtt_format() {
    let mut buffer = SubtitleBuffer::new("en", 100);

    for i in 0..5 {
        buffer.push(
            &format!("Subtitle line {}", i + 1),
            i * 5000,
            5000,
            i,
        );
    }

    assert_eq!(buffer.len(), 5);

    let webvtt = buffer.to_webvtt();

    // Must start with WEBVTT header
    assert!(
        webvtt.starts_with("WEBVTT"),
        "WebVTT output must start with WEBVTT header"
    );

    // Must contain all subtitle texts
    for i in 1..=5 {
        assert!(
            webvtt.contains(&format!("Subtitle line {i}")),
            "WebVTT output must contain 'Subtitle line {i}'"
        );
    }

    // Must contain timestamp arrows
    assert!(
        webvtt.contains("-->"),
        "WebVTT output must contain timestamp separators '-->'"
    );

    // Verify timestamp format (HH:MM:SS.mmm)
    assert!(
        webvtt.contains("00:00:00.000"),
        "WebVTT output must contain start timestamp"
    );
    assert!(
        webvtt.contains("00:00:05.000"),
        "WebVTT output must contain 5s timestamp"
    );
}

// ---------------------------------------------------------------------------
// 4. SubtitleBuffer segment windowing
// ---------------------------------------------------------------------------

#[test]
fn test_subtitle_buffer_segment_windowing() {
    let mut buffer = SubtitleBuffer::new("ja", 100);

    // Push 10 cues, each 3 seconds, starting at 0ms
    for i in 0..10 {
        buffer.push(
            &format!("Cue {i}"),
            i * 3000,
            3000,
            i,
        );
    }

    assert_eq!(buffer.len(), 10);

    // Extract segment for middle window: 9000ms to 18000ms
    // Cues that overlap this window:
    //   Cue 3: 9000-12000 (start == window_start, included)
    //   Cue 4: 12000-15000
    //   Cue 5: 15000-18000
    //   Cue 6: 18000-21000 (start == window_end, excluded since start_ms < end_ms check)
    let segment = buffer.to_webvtt_segment(9000, 18000);

    assert!(segment.starts_with("WEBVTT"), "segment must start with WEBVTT");
    assert!(segment.contains("Cue 3"), "segment must contain Cue 3");
    assert!(segment.contains("Cue 4"), "segment must contain Cue 4");
    assert!(segment.contains("Cue 5"), "segment must contain Cue 5");

    // Cue 0 through Cue 2 should not be in this segment
    // (Cue 2: 6000-9000, end_ms == start_ms exactly at boundary)
    assert!(!segment.contains("Cue 0"), "segment must not contain Cue 0");
    assert!(!segment.contains("Cue 1"), "segment must not contain Cue 1");
}

// ---------------------------------------------------------------------------
// 5. ForkerConfig with target languages
// ---------------------------------------------------------------------------

#[test]
fn test_forker_config_with_languages() {
    let config = ForkerConfig {
        target_languages: vec![
            "en".to_string(),
            "ja".to_string(),
            "zh".to_string(),
        ],
        subtitle_duration_ms: 4000,
        max_subtitle_cues: 150,
        audio_mode: AudioMode::ReplaceTts,
    };

    assert_eq!(config.target_languages.len(), 3);
    assert_eq!(config.subtitle_duration_ms, 4000);
    assert_eq!(config.max_subtitle_cues, 150);
    assert!(matches!(config.audio_mode, AudioMode::ReplaceTts));

    // Verify StreamForker can be created and subtitle_buffers are accessible
    let forker = StreamForker::new(config);
    let buffers = forker.subtitle_buffers();
    assert!(buffers.is_empty(), "subtitle buffers should start empty");
}

// ---------------------------------------------------------------------------
// 6. TranslateConfig roundtrip (Deepl + Openai)
// ---------------------------------------------------------------------------

#[test]
fn test_translate_config_roundtrip() {
    // Deepl backend
    let deepl_config = make_translate_config(TranslateBackend::Deepl);
    let json = serde_json::to_string(&deepl_config).expect("Deepl config serialization failed");
    let restored: TranslateConfig =
        serde_json::from_str(&json).expect("Deepl config deserialization failed");
    assert!(matches!(restored.backend, TranslateBackend::Deepl));
    assert_eq!(restored.target_languages, vec!["en", "ja"]);
    assert_eq!(restored.source_language, Some("ko".to_string()));

    // Openai backend
    let openai_config = make_translate_config(TranslateBackend::Openai);
    let json = serde_json::to_string(&openai_config).expect("Openai config serialization failed");
    let restored: TranslateConfig =
        serde_json::from_str(&json).expect("Openai config deserialization failed");
    assert!(matches!(restored.backend, TranslateBackend::Openai));
    assert_eq!(restored.model, "gpt-4o-mini");
}

// ---------------------------------------------------------------------------
// 7. TtsConfig roundtrip
// ---------------------------------------------------------------------------

#[test]
fn test_tts_config_roundtrip() {
    let config = make_tts_config();
    let json = serde_json::to_string(&config).expect("TtsConfig serialization failed");
    let restored: TtsConfig =
        serde_json::from_str(&json).expect("TtsConfig deserialization failed");

    assert!(matches!(restored.backend, TtsBackend::Openai));
    assert_eq!(restored.model, "tts-1");
    assert_eq!(restored.voice, "alloy");
    assert_eq!(restored.response_format, "aac");
    assert!((restored.speed - 1.0).abs() < f32::EPSILON);
    assert_eq!(restored.timeout_secs, 30);
}

// ---------------------------------------------------------------------------
// 8. LiveOutput enum variants
// ---------------------------------------------------------------------------

#[test]
fn test_live_output_enum_variants() {
    // Transcription variant
    let transcription_output = LiveOutput::Transcription(Transcription {
        text: "Hello world".to_string(),
        language: Some("en".to_string()),
        duration_ms: Some(5000),
        segment_index: 0,
        segments: vec![TranscriptionSegment {
            start: 0.0,
            end: 2.5,
            text: "Hello world".to_string(),
        }],
    });
    assert!(
        matches!(&transcription_output, LiveOutput::Transcription(t) if t.text == "Hello world"),
        "Transcription variant should match with correct text"
    );

    // Translation variant
    let translation_output = LiveOutput::Translation(Translation {
        source_text: "Hello".to_string(),
        source_language: "en".to_string(),
        target_language: "ko".to_string(),
        translated_text: "안녕하세요".to_string(),
        segment_index: 1,
    });
    assert!(
        matches!(&translation_output, LiveOutput::Translation(t) if t.target_language == "ko"),
        "Translation variant should match with correct target language"
    );

    // Speech variant
    let speech_output = LiveOutput::Speech(SpeechAudio {
        data: Bytes::from(vec![0xAA; 256]),
        text: "안녕하세요".to_string(),
        language: "ko".to_string(),
        segment_index: 1,
        format: "aac".to_string(),
        source_pts_ms: None,
    });
    assert!(
        matches!(&speech_output, LiveOutput::Speech(s) if s.data.len() == 256),
        "Speech variant should match with correct data length"
    );
}

// ---------------------------------------------------------------------------
// 9. LiveManager creation
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_live_manager_creation() {
    let registry = Arc::new(MockPathRegistry::new());
    let manager = LiveManager::new(registry);

    let pipelines = manager.list_pipelines();
    assert!(
        pipelines.is_empty(),
        "newly created LiveManager should have no active pipelines"
    );

    let buffers = manager.subtitle_buffers();
    assert!(
        buffers.is_empty(),
        "newly created LiveManager should have no subtitle buffers"
    );
}

// ---------------------------------------------------------------------------
// 10. LiveManager subscribe channels
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_live_manager_subscribe_channels() {
    let registry = Arc::new(MockPathRegistry::new());
    let manager = LiveManager::new(registry);

    // Subscribe to transcription channel
    let mut transcription_rx = manager.subscribe_transcriptions();

    // Subscribe to output channel
    let mut output_rx = manager.subscribe_outputs();

    // Both receivers should be valid (no panic on creation).
    // Attempting to receive should return empty/lagged since no data is sent.
    let recv_result = transcription_rx.try_recv();
    assert!(
        recv_result.is_err(),
        "transcription receiver should have no pending messages"
    );

    let recv_result = output_rx.try_recv();
    assert!(
        recv_result.is_err(),
        "output receiver should have no pending messages"
    );

    // Verify multiple subscriptions can be created (broadcast pattern)
    let _transcription_rx2 = manager.subscribe_transcriptions();
    let _output_rx2 = manager.subscribe_outputs();
}

// ---------------------------------------------------------------------------
// 11. StreamForker receives translations and updates subtitles
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_forker_receives_translation_and_updates_subtitles() {
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    let registry = Arc::new(MockPathRegistry::new());

    // Publish a source path with video + audio tracks
    let tracks = vec![
        TrackInfo {
            track_id: 0,
            codec: mtrx_core::contracts::CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
            extra_data: None,
        },
        TrackInfo {
            track_id: 1,
            codec: mtrx_core::contracts::CodecType::AAC,
            clock_rate: 48000,
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
            extra_data: None,
        },
    ];
    let _sender = registry.publish("live/cam1", tracks).await.unwrap();

    let config = ForkerConfig {
        target_languages: vec!["en".to_string(), "ja".to_string()],
        subtitle_duration_ms: 5000,
        max_subtitle_cues: 100,
        audio_mode: AudioMode::default(),
    };
    let forker = StreamForker::new(config);
    let subtitle_buffers = forker.subtitle_buffers();

    let (input_tx, input_rx) = mpsc::channel::<ForkerInput>(16);
    let (stop_tx, stop_rx) = watch::channel(false);

    let forker_registry = registry.clone() as Arc<dyn mtrx_core::contracts::PathRegistry>;
    let forker_handle = tokio::spawn(async move {
        forker.run(forker_registry, "live/cam1", input_rx, stop_rx).await
    });

    // Give the forker time to set up subscriptions and subtitle buffers
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Send translations for "en" and "ja"
    input_tx
        .send(ForkerInput::Translation(Translation {
            source_text: "Hello".to_string(),
            source_language: "ko".to_string(),
            target_language: "en".to_string(),
            translated_text: "Hello in English".to_string(),
            segment_index: 0,
        }))
        .await
        .unwrap();

    input_tx
        .send(ForkerInput::Translation(Translation {
            source_text: "Hello".to_string(),
            source_language: "ko".to_string(),
            target_language: "ja".to_string(),
            translated_text: "Konnichiwa".to_string(),
            segment_index: 0,
        }))
        .await
        .unwrap();

    // Allow forker to process
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Verify subtitle buffers got populated
    let en_buf = subtitle_buffers.get("en");
    assert!(en_buf.is_some(), "en subtitle buffer should exist");
    assert_eq!(en_buf.unwrap().len(), 1, "en buffer should have 1 cue");

    let ja_buf = subtitle_buffers.get("ja");
    assert!(ja_buf.is_some(), "ja subtitle buffer should exist");
    assert_eq!(ja_buf.unwrap().len(), 1, "ja buffer should have 1 cue");

    // Verify WebVTT content
    let en_vtt = get_subtitles_webvtt(&subtitle_buffers, "en");
    assert!(en_vtt.is_some());
    assert!(en_vtt.unwrap().contains("Hello in English"));

    let ja_vtt = get_subtitles_webvtt(&subtitle_buffers, "ja");
    assert!(ja_vtt.is_some());
    assert!(ja_vtt.unwrap().contains("Konnichiwa"));

    // Stop forker
    let _ = stop_tx.send(true);
    let result = tokio::time::timeout(Duration::from_secs(3), forker_handle).await;
    assert!(result.is_ok(), "forker should stop within timeout");
}

// ---------------------------------------------------------------------------
// 12. StreamForker video passthrough (zero-copy)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_forker_video_passthrough() {
    use mtrx_core::contracts::{CodecType, MediaUnit};
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    let registry = Arc::new(MockPathRegistry::new());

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
    ];
    let source_sender = registry.publish("live/cam2", tracks).await.unwrap();

    let config = ForkerConfig {
        target_languages: vec!["en".to_string()],
        subtitle_duration_ms: 5000,
        max_subtitle_cues: 100,
        audio_mode: AudioMode::default(),
    };
    let forker = StreamForker::new(config);

    let (_input_tx, input_rx) = mpsc::channel::<ForkerInput>(16);
    let (stop_tx, stop_rx) = watch::channel(false);

    let forker_registry = registry.clone() as Arc<dyn mtrx_core::contracts::PathRegistry>;
    let forker_handle = tokio::spawn(async move {
        forker.run(forker_registry, "live/cam2", input_rx, stop_rx).await
    });

    // Wait for forker to publish forked paths
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Subscribe to forked stream "live/cam2-en"
    let (mut forked_rx, forked_tracks) = registry.subscribe("live/cam2-en").await.unwrap();
    assert!(!forked_tracks.is_empty(), "forked stream should have tracks");

    // Send a video MediaUnit through the source
    let video_payload = Bytes::from(vec![0xDE, 0xAD, 0xBE, 0xEF]);
    let video_unit = Arc::new(MediaUnit {
        pts: 90000,
        dts: None,
        track_id: 0,
        codec: CodecType::H264,
        keyframe: true,
        payload: video_payload.clone(),
    });
    source_sender.send(video_unit).unwrap();

    // Verify the forked stream receives the video unit
    let received = tokio::time::timeout(Duration::from_secs(2), forked_rx.recv()).await;
    assert!(received.is_ok(), "should receive within timeout");
    let received_unit = received.unwrap().unwrap();
    assert_eq!(received_unit.track_id, 0, "should be video track");
    assert_eq!(received_unit.pts, 90000);
    assert!(received_unit.keyframe);
    assert_eq!(received_unit.payload, video_payload, "payload should match (zero-copy)");

    // Stop forker
    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), forker_handle).await;
}

// ---------------------------------------------------------------------------
// 13. StreamForker TTS audio injection
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_forker_tts_audio_injection() {
    use mtrx_core::contracts::CodecType;
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    let registry = Arc::new(MockPathRegistry::new());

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
            clock_rate: 48000,
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
            extra_data: None,
        },
    ];
    let _source_sender = registry.publish("live/cam3", tracks).await.unwrap();

    let config = ForkerConfig {
        target_languages: vec!["en".to_string()],
        subtitle_duration_ms: 5000,
        max_subtitle_cues: 100,
        audio_mode: AudioMode::Original,
    };
    let forker = StreamForker::new(config);

    let (input_tx, input_rx) = mpsc::channel::<ForkerInput>(16);
    let (stop_tx, stop_rx) = watch::channel(false);

    let forker_registry = registry.clone() as Arc<dyn mtrx_core::contracts::PathRegistry>;
    let forker_handle = tokio::spawn(async move {
        forker.run(forker_registry, "live/cam3", input_rx, stop_rx).await
    });

    // Wait for forker to set up
    tokio::time::sleep(Duration::from_millis(50)).await;

    // Subscribe to forked stream
    let (mut forked_rx, _) = registry.subscribe("live/cam3-en").await.unwrap();

    // Send TTS speech audio
    let tts_data = Bytes::from(vec![0xAA; 512]);
    input_tx
        .send(ForkerInput::Speech(SpeechAudio {
            data: tts_data.clone(),
            text: "Hello world".to_string(),
            language: "en".to_string(),
            segment_index: 0,
            format: "aac".to_string(),
            source_pts_ms: None,
        }))
        .await
        .unwrap();

    // Verify a MediaUnit with track_id=2 appears in the forked stream
    let received = tokio::time::timeout(Duration::from_secs(2), forked_rx.recv()).await;
    assert!(received.is_ok(), "should receive TTS audio within timeout");
    let received_unit = received.unwrap().unwrap();
    assert_eq!(received_unit.track_id, 2, "TTS audio should be on track 2");
    assert_eq!(received_unit.payload, tts_data, "TTS payload should match");
    assert!(
        matches!(received_unit.codec, CodecType::AAC),
        "TTS codec should be AAC"
    );

    // Stop forker
    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), forker_handle).await;
}

// ---------------------------------------------------------------------------
// 14. LiveManager start/stop pipeline lifecycle
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_live_manager_start_stop_pipeline() {
    use std::time::Duration;

    let registry = Arc::new(MockPathRegistry::new());

    // Publish a source path so the pipeline can subscribe
    let tracks = vec![
        TrackInfo {
            track_id: 0,
            codec: mtrx_core::contracts::CodecType::H264,
            clock_rate: 90000,
            width: Some(1920),
            height: Some(1080),
            sample_rate: None,
            channels: None,
            extra_data: None,
        },
        TrackInfo {
            track_id: 1,
            codec: mtrx_core::contracts::CodecType::AAC,
            clock_rate: 48000,
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
            extra_data: None,
        },
    ];
    let _sender = registry.publish("live/test-pipe", tracks).await.unwrap();

    let manager = LiveManager::new(registry);

    // Start a pipeline (STT-only, no translate/tts => won't hit real APIs)
    let config = LiveConfig {
        enabled: true,
        stt: make_stt_config(),
        segment_duration_secs: 5,
        translate: None,
        tts: None,
        per_language_voices: std::collections::HashMap::new(),
    };

    let result = manager.start_pipeline("live/test-pipe", config).await;
    assert!(result.is_ok(), "start_pipeline should succeed");

    // Verify list_pipelines contains the path
    let pipelines = manager.list_pipelines();
    assert_eq!(pipelines.len(), 1);
    assert!(pipelines.contains(&"live/test-pipe".to_string()));

    // Stop the pipeline
    let stop_result = tokio::time::timeout(
        Duration::from_secs(5),
        manager.stop_pipeline("live/test-pipe"),
    )
    .await;
    assert!(stop_result.is_ok(), "stop should complete within timeout");
    assert!(stop_result.unwrap().is_ok(), "stop_pipeline should succeed");

    // Verify list_pipelines is now empty
    let pipelines = manager.list_pipelines();
    assert!(pipelines.is_empty(), "pipelines should be empty after stop");
}

// ---------------------------------------------------------------------------
// 15. LiveManager broadcast channels multi-consumer
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_live_manager_broadcast_channels_multi_consumer() {
    let registry = Arc::new(MockPathRegistry::new());
    let manager = LiveManager::new(registry);

    // Subscribe 3 transcription receivers
    let mut t_rx1 = manager.subscribe_transcriptions();
    let mut t_rx2 = manager.subscribe_transcriptions();
    let mut t_rx3 = manager.subscribe_transcriptions();

    // Subscribe 3 output receivers
    let mut o_rx1 = manager.subscribe_outputs();
    let mut o_rx2 = manager.subscribe_outputs();
    let mut o_rx3 = manager.subscribe_outputs();

    // All receivers should be valid (try_recv returns error = no data, not panic)
    assert!(t_rx1.try_recv().is_err());
    assert!(t_rx2.try_recv().is_err());
    assert!(t_rx3.try_recv().is_err());
    assert!(o_rx1.try_recv().is_err());
    assert!(o_rx2.try_recv().is_err());
    assert!(o_rx3.try_recv().is_err());

    // Verify we can create even more without issues
    let _extra_t = manager.subscribe_transcriptions();
    let _extra_o = manager.subscribe_outputs();
}

// ---------------------------------------------------------------------------
// 16. SubtitleBuffer max_cues eviction
// ---------------------------------------------------------------------------

#[test]
fn test_subtitle_buffer_max_cues_eviction() {
    let mut buffer = SubtitleBuffer::new("en", 5);

    // Push 10 cues
    for i in 0..10u64 {
        buffer.push(
            &format!("Cue {i}"),
            i * 3000,
            3000,
            i,
        );
    }

    // Verify only 5 remain
    assert_eq!(buffer.len(), 5, "buffer should contain exactly max_cues=5 cues");

    // Verify oldest were evicted: cues 0-4 gone, cues 5-9 remain
    let cues = buffer.cues();
    assert_eq!(cues[0].text, "Cue 5", "first cue should be Cue 5 (oldest evicted)");
    assert_eq!(cues[4].text, "Cue 9", "last cue should be Cue 9");

    // Verify WebVTT only contains the latest 5
    let webvtt = buffer.to_webvtt();
    assert!(webvtt.starts_with("WEBVTT"));

    for i in 5..10 {
        assert!(
            webvtt.contains(&format!("Cue {i}")),
            "WebVTT should contain Cue {i}"
        );
    }
    for i in 0..5 {
        assert!(
            !webvtt.contains(&format!("Cue {i}\n")),
            "WebVTT should not contain evicted Cue {i}"
        );
    }
}

// ---------------------------------------------------------------------------
// 17. AudioMode::ReplaceTts suppresses source audio (track_id=1)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_replace_tts_mode_suppresses_source_audio() {
    use mtrx_core::contracts::{CodecType, MediaUnit};
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    let registry = Arc::new(MockPathRegistry::new());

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
            clock_rate: 48000,
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
            extra_data: None,
        },
    ];
    let source_sender = registry.publish("live/replace-test", tracks).await.expect("publish failed");

    let config = ForkerConfig {
        target_languages: vec!["en".to_string()],
        subtitle_duration_ms: 5000,
        max_subtitle_cues: 100,
        audio_mode: AudioMode::ReplaceTts,
    };
    let forker = StreamForker::new(config);

    let (_input_tx, input_rx) = mpsc::channel::<ForkerInput>(16);
    let (stop_tx, stop_rx) = watch::channel(false);

    let forker_registry = registry.clone() as Arc<dyn mtrx_core::contracts::PathRegistry>;
    let forker_handle = tokio::spawn(async move {
        forker.run(forker_registry, "live/replace-test", input_rx, stop_rx).await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    let (mut forked_rx, _) = registry.subscribe("live/replace-test-en").await.expect("subscribe failed");

    // Send video (track_id=0) -- should be forwarded
    let video_unit = Arc::new(MediaUnit {
        pts: 90000,
        dts: None,
        track_id: 0,
        codec: CodecType::H264,
        keyframe: true,
        payload: Bytes::from(vec![0x01; 64]),
    });
    source_sender.send(video_unit).expect("send video failed");

    // Send audio (track_id=1) -- should be suppressed in ReplaceTts mode
    let audio_unit = Arc::new(MediaUnit {
        pts: 90000,
        dts: None,
        track_id: 1,
        codec: CodecType::AAC,
        keyframe: true,
        payload: Bytes::from(vec![0x02; 64]),
    });
    source_sender.send(audio_unit).expect("send audio failed");

    // We should only receive the video unit
    let received = tokio::time::timeout(Duration::from_secs(2), forked_rx.recv()).await;
    assert!(received.is_ok(), "should receive video within timeout");
    let received_unit = received.expect("timeout").expect("recv error");
    assert_eq!(received_unit.track_id, 0, "first received unit should be video");

    // Second recv should timeout (audio was suppressed)
    let received2 = tokio::time::timeout(Duration::from_millis(200), forked_rx.recv()).await;
    assert!(received2.is_err(), "should not receive source audio in ReplaceTts mode");

    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), forker_handle).await;
}

// ---------------------------------------------------------------------------
// 18. AudioMode::ReplaceTts emits TTS audio as track_id=1
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_replace_tts_mode_tts_on_track1() {
    use mtrx_core::contracts::CodecType;
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    let registry = Arc::new(MockPathRegistry::new());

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
            clock_rate: 48000,
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
            extra_data: None,
        },
    ];
    let _source_sender = registry.publish("live/tts-track1", tracks).await.expect("publish failed");

    let config = ForkerConfig {
        target_languages: vec!["en".to_string()],
        subtitle_duration_ms: 5000,
        max_subtitle_cues: 100,
        audio_mode: AudioMode::ReplaceTts,
    };
    let forker = StreamForker::new(config);

    let (input_tx, input_rx) = mpsc::channel::<ForkerInput>(16);
    let (stop_tx, stop_rx) = watch::channel(false);

    let forker_registry = registry.clone() as Arc<dyn mtrx_core::contracts::PathRegistry>;
    let forker_handle = tokio::spawn(async move {
        forker.run(forker_registry, "live/tts-track1", input_rx, stop_rx).await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    let (mut forked_rx, _) = registry.subscribe("live/tts-track1-en").await.expect("subscribe failed");

    // Send TTS speech audio
    let tts_data = Bytes::from(vec![0xBB; 512]);
    input_tx
        .send(ForkerInput::Speech(SpeechAudio {
            data: tts_data.clone(),
            text: "Hello world".to_string(),
            language: "en".to_string(),
            segment_index: 0,
            format: "aac".to_string(),
            source_pts_ms: Some(1000),
        }))
        .await
        .expect("send speech failed");

    // TTS should appear on track_id=1 in ReplaceTts mode
    let received = tokio::time::timeout(Duration::from_secs(2), forked_rx.recv()).await;
    assert!(received.is_ok(), "should receive TTS audio within timeout");
    let received_unit = received.expect("timeout").expect("recv error");
    assert_eq!(received_unit.track_id, 1, "TTS audio should be on track_id=1 in ReplaceTts mode");
    assert_eq!(received_unit.payload, tts_data, "TTS payload should match");
    assert!(matches!(received_unit.codec, CodecType::AAC), "TTS codec should be AAC");
    // PTS should be 1000 * 90 = 90000
    assert_eq!(received_unit.pts, 90000, "PTS should be source_pts_ms * 90");

    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), forker_handle).await;
}

// ---------------------------------------------------------------------------
// 19. AudioMode::Original preserves current behavior (audio on track_id=1, TTS on track_id=2)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn test_original_mode_preserves_behavior() {
    use mtrx_core::contracts::{CodecType, MediaUnit};
    use std::time::Duration;
    use tokio::sync::{mpsc, watch};

    let registry = Arc::new(MockPathRegistry::new());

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
            clock_rate: 48000,
            width: None,
            height: None,
            sample_rate: Some(48000),
            channels: Some(2),
            extra_data: None,
        },
    ];
    let source_sender = registry.publish("live/original-test", tracks).await.expect("publish failed");

    let config = ForkerConfig {
        target_languages: vec!["en".to_string()],
        subtitle_duration_ms: 5000,
        max_subtitle_cues: 100,
        audio_mode: AudioMode::Original,
    };
    let forker = StreamForker::new(config);

    let (input_tx, input_rx) = mpsc::channel::<ForkerInput>(16);
    let (stop_tx, stop_rx) = watch::channel(false);

    let forker_registry = registry.clone() as Arc<dyn mtrx_core::contracts::PathRegistry>;
    let forker_handle = tokio::spawn(async move {
        forker.run(forker_registry, "live/original-test", input_rx, stop_rx).await
    });

    tokio::time::sleep(Duration::from_millis(50)).await;

    let (mut forked_rx, _) = registry.subscribe("live/original-test-en").await.expect("subscribe failed");

    // Send original audio (track_id=1) -- should be forwarded in Original mode
    let audio_payload = Bytes::from(vec![0xCC; 128]);
    let audio_unit = Arc::new(MediaUnit {
        pts: 48000,
        dts: None,
        track_id: 1,
        codec: CodecType::AAC,
        keyframe: true,
        payload: audio_payload.clone(),
    });
    source_sender.send(audio_unit).expect("send audio failed");

    // Verify original audio is received on track_id=1
    let received = tokio::time::timeout(Duration::from_secs(2), forked_rx.recv()).await;
    assert!(received.is_ok(), "should receive original audio within timeout");
    let received_unit = received.expect("timeout").expect("recv error");
    assert_eq!(received_unit.track_id, 1, "original audio should be on track_id=1");
    assert_eq!(received_unit.payload, audio_payload, "original audio payload should match");

    // Now send TTS -- should appear on track_id=2
    let tts_data = Bytes::from(vec![0xDD; 256]);
    input_tx
        .send(ForkerInput::Speech(SpeechAudio {
            data: tts_data.clone(),
            text: "Hello".to_string(),
            language: "en".to_string(),
            segment_index: 0,
            format: "aac".to_string(),
            source_pts_ms: Some(500),
        }))
        .await
        .expect("send speech failed");

    let received_tts = tokio::time::timeout(Duration::from_secs(2), forked_rx.recv()).await;
    assert!(received_tts.is_ok(), "should receive TTS audio within timeout");
    let tts_unit = received_tts.expect("timeout").expect("recv error");
    assert_eq!(tts_unit.track_id, 2, "TTS audio should be on track_id=2 in Original mode");
    assert_eq!(tts_unit.payload, tts_data, "TTS payload should match");

    let _ = stop_tx.send(true);
    let _ = tokio::time::timeout(Duration::from_secs(3), forker_handle).await;
}

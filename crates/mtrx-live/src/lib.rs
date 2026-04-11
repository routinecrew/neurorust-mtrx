//! mtrx-live — Live streaming AI pipeline.
//!
//! Provides real-time speech-to-text (STT), translation, text-to-speech (TTS),
//! subtitle generation, and multi-language stream forking from live audio streams:
//! - [`AudioExtractor`] — subscribes to a stream and buffers audio segments
//! - [`SttClient`] — sends audio to Whisper API for transcription
//! - [`TranslateClient`] — translates text via DeepL or OpenAI
//! - [`TtsClient`] — converts text to speech via OpenAI TTS
//! - [`SttPipeline`] — orchestrates extraction → transcription → output
//! - [`LivePipeline`] — full chain: STT → Translation → TTS
//! - [`StreamForker`] — creates per-language streams with subtitles
//! - [`LiveManager`] — manages pipelines for configured paths

mod adts;
mod audio_extractor;
mod stt;
mod translate;
mod tts;
mod subtitle;
mod pipeline;
mod live_pipeline;
mod forker;
mod manager;
pub mod orchestrator;

pub use audio_extractor::{AudioExtractor, AudioExtractorConfig, AudioSegment};
pub use stt::{SttClient, SttConfig, Transcription, TranscriptionSegment};
pub use translate::{TranslateClient, TranslateConfig, TranslateBackend, Translation};
pub use tts::{TtsClient, TtsConfig, TtsBackend, SpeechAudio};
pub use subtitle::{SubtitleBuffer, SubtitleCue};
pub use pipeline::{SttPipeline, SttPipelineConfig};
pub use live_pipeline::{LivePipeline, LivePipelineConfig, LiveOutput};
pub use forker::{AudioMode, StreamForker, ForkerConfig, ForkerInput, get_subtitles_webvtt, get_latest_subtitle, list_subtitle_languages};
pub use manager::{LiveManager, LiveConfig, PipelineMetrics};
pub use orchestrator::{GlobalLiveOrchestrator, GlobalLiveSessionInfo, GlobalLiveSessionStatus, LanguageStatus, LanguageRelayStatus, CastiLiveResult, CastiLiveTargetResult};

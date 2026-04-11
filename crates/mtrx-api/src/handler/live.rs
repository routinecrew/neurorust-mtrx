//! 라이브 스트리밍 핸들러 — STT, 번역, 자막, 스트림 포킹 제어

use std::convert::Infallible;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, Sse};
use axum::Json;
use serde::{Deserialize, Serialize};

use crate::state::AppState;

/// GET /v1/live/pipelines — 활성 파이프라인 목록
#[derive(Debug, Serialize)]
pub struct PipelineListResponse {
    pub items: Vec<String>,
    pub count: usize,
}

pub async fn list_pipelines(
    State(state): State<AppState>,
) -> Result<Json<PipelineListResponse>, (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.live_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "live manager not available"
            })),
        )
    })?;

    let items = mgr.list_pipelines();
    let count = items.len();
    Ok(Json(PipelineListResponse { items, count }))
}

/// POST /v1/live/pipelines/:path/start — 파이프라인 시작
#[derive(Debug, Deserialize)]
pub struct StartPipelineRequest {
    /// STT API URL
    pub api_url: Option<String>,
    /// STT API key
    pub api_key: String,
    /// Whisper model
    #[serde(default = "default_model")]
    pub model: String,
    /// Source language (ISO 639-1)
    pub language: Option<String>,
    /// Audio segment duration in seconds
    #[serde(default = "default_segment_secs")]
    pub segment_duration_secs: Option<u32>,
    /// Translation config
    pub translate: Option<StartTranslateConfig>,
    /// TTS config
    pub tts: Option<StartTtsConfig>,
}

#[derive(Debug, Deserialize)]
pub struct StartTranslateConfig {
    #[serde(default = "default_translate_backend")]
    pub backend: String,
    pub api_key: String,
    pub target_languages: Vec<String>,
    pub api_url: Option<String>,
    #[serde(default = "default_translate_model")]
    pub model: String,
}

#[derive(Debug, Deserialize)]
pub struct StartTtsConfig {
    pub api_key: String,
    pub api_url: Option<String>,
    #[serde(default = "default_tts_model")]
    pub model: String,
    #[serde(default = "default_tts_voice")]
    pub voice: String,
    #[serde(default = "default_tts_speed")]
    pub speed: f32,
    #[serde(default = "default_tts_response_format")]
    pub response_format: String,
}

fn default_model() -> String { "whisper-1".to_string() }
fn default_segment_secs() -> Option<u32> { Some(5) }
fn default_translate_backend() -> String { "deepl".to_string() }
fn default_translate_model() -> String { "gpt-4o-mini".to_string() }
fn default_tts_model() -> String { "tts-1".to_string() }
fn default_tts_voice() -> String { "alloy".to_string() }
fn default_tts_speed() -> f32 { 1.0 }
fn default_tts_response_format() -> String { "aac".to_string() }

pub async fn start_pipeline(
    State(state): State<AppState>,
    Path(path): Path<String>,
    Json(body): Json<StartPipelineRequest>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.live_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "live manager not available"
            })),
        )
    })?;

    let translate = body.translate.map(|t| mtrx_live::TranslateConfig {
        backend: match t.backend.as_str() {
            "openai" => mtrx_live::TranslateBackend::Openai,
            _ => mtrx_live::TranslateBackend::Deepl,
        },
        api_key: t.api_key,
        target_languages: t.target_languages,
        source_language: body.language.clone(),
        api_url: t.api_url,
        model: t.model,
        timeout_secs: 15,
    });

    let tts = body.tts.map(|t| mtrx_live::TtsConfig {
        backend: mtrx_live::TtsBackend::Openai,
        api_key: t.api_key,
        api_url: t.api_url,
        model: t.model,
        voice: t.voice,
        response_format: t.response_format,
        speed: t.speed,
        timeout_secs: 30,
    });

    let config = mtrx_live::LiveConfig {
        enabled: true,
        stt: mtrx_live::SttConfig {
            api_url: body.api_url.unwrap_or_else(|| {
                "https://api.openai.com/v1/audio/transcriptions".to_string()
            }),
            api_key: body.api_key,
            model: body.model,
            language: body.language,
            response_format: "verbose_json".to_string(),
            timeout_secs: 30,
        },
        segment_duration_secs: body.segment_duration_secs.unwrap_or(5),
        translate,
        tts,
        per_language_voices: std::collections::HashMap::new(),
    };

    mgr.start_pipeline(&path, config).await.map_err(|e| {
        (
            StatusCode::CONFLICT,
            Json(serde_json::json!({
                "result": false,
                "message": format!("{e}")
            })),
        )
    })?;

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({
            "result": true,
            "message": format!("live pipeline started for {path}")
        })),
    ))
}

/// POST /v1/live/pipelines/:path/stop — 파이프라인 중지
pub async fn stop_pipeline(
    State(state): State<AppState>,
    Path(path): Path<String>,
) -> Result<(StatusCode, Json<serde_json::Value>), (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.live_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "live manager not available"
            })),
        )
    })?;

    mgr.stop_pipeline(&path).await.map_err(|e| {
        (
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "result": false,
                "message": format!("{e}")
            })),
        )
    })?;

    Ok((
        StatusCode::OK,
        Json(serde_json::json!({
            "result": true,
            "message": format!("live pipeline stopped for {path}")
        })),
    ))
}

/// GET /v1/live/subtitles/:path/:lang — WebVTT 자막
pub async fn get_subtitles(
    State(state): State<AppState>,
    Path((path, lang)): Path<(String, String)>,
) -> Result<(StatusCode, String), (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.live_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "live manager not available"
            })),
        )
    })?;

    let buffers = mgr.subtitle_buffers();
    let key = format!("{path}:{lang}");

    match mtrx_live::get_subtitles_webvtt(&buffers, &key) {
        Some(vtt) => Ok((StatusCode::OK, vtt)),
        None => {
            // Try without path prefix
            match mtrx_live::get_subtitles_webvtt(&buffers, &lang) {
                Some(vtt) => Ok((StatusCode::OK, vtt)),
                None => Err((
                    StatusCode::NOT_FOUND,
                    Json(serde_json::json!({
                        "result": false,
                        "message": format!("no subtitles for {path}/{lang}")
                    })),
                )),
            }
        }
    }
}

/// GET /v1/live/subtitles/:path/:lang/latest — 최신 자막 1개
pub async fn get_latest_subtitle(
    State(state): State<AppState>,
    Path((path, lang)): Path<(String, String)>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.live_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "live manager not available"
            })),
        )
    })?;

    let buffers = mgr.subtitle_buffers();
    let key = format!("{path}:{lang}");

    let cue = mtrx_live::get_latest_subtitle(&buffers, &key)
        .or_else(|| mtrx_live::get_latest_subtitle(&buffers, &lang));

    match cue {
        Some(cue) => Ok(Json(serde_json::json!({
            "text": cue.text,
            "language": cue.language,
            "start_ms": cue.start_ms,
            "end_ms": cue.end_ms,
            "segment_index": cue.segment_index,
        }))),
        None => Err((
            StatusCode::NOT_FOUND,
            Json(serde_json::json!({
                "result": false,
                "message": format!("no subtitles for {path}/{lang}")
            })),
        )),
    }
}

/// GET /v1/live/subtitles/languages — 사용 가능한 자막 언어 목록
pub async fn list_subtitle_languages(
    State(state): State<AppState>,
) -> Result<Json<serde_json::Value>, (StatusCode, Json<serde_json::Value>)> {
    let mgr = state.live_manager.as_ref().ok_or_else(|| {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(serde_json::json!({
                "result": false,
                "message": "live manager not available"
            })),
        )
    })?;

    let buffers = mgr.subtitle_buffers();
    let languages = mtrx_live::list_subtitle_languages(&buffers);

    Ok(Json(serde_json::json!({
        "languages": languages,
    })))
}

/// GET /v1/live/transcriptions/stream — SSE 실시간 Transcription 스트림 (다중 클라이언트 지원)
pub async fn transcription_stream(
    State(state): State<AppState>,
) -> Sse<impl futures_core::Stream<Item = Result<Event, Infallible>>> {
    let mgr = state.live_manager.clone();

    let stream = async_stream::stream! {
        let Some(mgr) = mgr else {
            yield Ok(Event::default().event("error").data("live manager not available"));
            return;
        };

        let mut rx = mgr.subscribe_transcriptions();

        loop {
            match rx.recv().await {
                Ok((path, transcription)) => {
                    let data = serde_json::json!({
                        "path": path,
                        "text": transcription.text,
                        "language": transcription.language,
                        "segment_index": transcription.segment_index,
                        "duration_ms": transcription.duration_ms,
                    });
                    match serde_json::to_string(&data) {
                        Ok(json) => yield Ok(Event::default().event("transcription").data(json)),
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to serialize transcription for SSE");
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "transcription SSE client lagged");
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    Sse::new(stream)
}

/// Query parameter for output stream filtering.
#[derive(Debug, Deserialize)]
pub struct OutputStreamQuery {
    /// Filter by output type: "transcription", "translation", "speech"
    #[serde(rename = "type")]
    pub output_type: Option<String>,
}

/// GET /v1/live/outputs/stream — SSE 실시간 전체 출력 스트림 (다중 클라이언트 지원)
pub async fn output_stream(
    State(state): State<AppState>,
    Query(query): Query<OutputStreamQuery>,
) -> Sse<impl futures_core::Stream<Item = Result<Event, Infallible>>> {
    let mgr = state.live_manager.clone();
    let filter = query.output_type;

    let stream = async_stream::stream! {
        let Some(mgr) = mgr else {
            yield Ok(Event::default().event("error").data("live manager not available"));
            return;
        };

        let mut rx = mgr.subscribe_outputs();

        loop {
            match rx.recv().await {
                Ok((path, output)) => {
                    let (event_type, data) = match &output {
                        mtrx_live::LiveOutput::Transcription(t) => {
                            if filter.as_deref() == Some("translation") || filter.as_deref() == Some("speech") {
                                continue;
                            }
                            ("transcription", serde_json::json!({
                                "path": path,
                                "text": t.text,
                                "language": t.language,
                                "segment_index": t.segment_index,
                            }))
                        }
                        mtrx_live::LiveOutput::Translation(t) => {
                            if filter.as_deref() == Some("transcription") || filter.as_deref() == Some("speech") {
                                continue;
                            }
                            ("translation", serde_json::json!({
                                "path": path,
                                "source_text": t.source_text,
                                "source_language": t.source_language,
                                "target_language": t.target_language,
                                "translated_text": t.translated_text,
                                "segment_index": t.segment_index,
                            }))
                        }
                        mtrx_live::LiveOutput::Speech(s) => {
                            if filter.as_deref() == Some("transcription") || filter.as_deref() == Some("translation") {
                                continue;
                            }
                            ("speech", serde_json::json!({
                                "path": path,
                                "language": s.language,
                                "text": s.text,
                                "segment_index": s.segment_index,
                                "format": s.format,
                                "bytes": s.data.len(),
                            }))
                        }
                    };

                    match serde_json::to_string(&data) {
                        Ok(json) => yield Ok(Event::default().event(event_type).data(json)),
                        Err(e) => {
                            tracing::warn!(error = %e, "failed to serialize live output for SSE");
                        }
                    }
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "output SSE client lagged");
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => break,
            }
        }
    };

    Sse::new(stream)
}

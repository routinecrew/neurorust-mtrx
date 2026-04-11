//! GlobalLiveOrchestrator — connects LiveManager and RelayManager
//! for multi-language, multi-platform streaming.
//!
//! Given a [`GlobalLiveConfig`], the orchestrator:
//! 1. Starts a LivePipeline (STT + Translation + TTS + StreamForker)
//! 2. For each target language, adds RTMP relays for the forked stream `{path}-{lang}`
//! 3. Tracks all active sessions for status queries and teardown.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{Context, Result};
use dashmap::DashMap;
use serde::{Deserialize, Serialize};

use mtrx_core::contracts::{GlobalLiveConfig, GlobalLiveRelayTarget, GlobalLiveTarget, PathRegistry};
use mtrx_platform::{CastiClient, CastiLiveRequest, YouTubeLiveClient};
use mtrx_relay::RelayManager;

use crate::manager::{LiveConfig, LiveManager, PipelineMetrics};
use crate::stt::SttConfig;
use crate::translate::{TranslateBackend, TranslateConfig};
use crate::tts::{TtsBackend, TtsConfig};

/// Default relay reconnect interval in milliseconds.
const DEFAULT_RELAY_RECONNECT_MS: u64 = 5000;

/// Timeout (seconds) to wait for YouTube stream to become active before go_live.
const STREAM_ACTIVE_TIMEOUT_SECS: u64 = 60;

/// Orchestrates live translation pipelines with relay destinations.
pub struct GlobalLiveOrchestrator {
    live_manager: Arc<LiveManager>,
    relay_manager: Arc<RelayManager>,
    #[allow(dead_code)]
    registry: Arc<dyn PathRegistry>,
    active_sessions: DashMap<String, GlobalLiveSession>,
}

/// Platform broadcast lifecycle info for a single language target.
#[allow(dead_code)]
struct PlatformBroadcast {
    /// YouTube broadcast ID.
    broadcast_id: String,
    /// YouTube stream ID.
    stream_id: String,
    /// OAuth access token used to manage this broadcast.
    access_token: String,
    /// YouTube watch URL.
    watch_url: String,
}

/// Internal session state.
struct GlobalLiveSession {
    #[allow(dead_code)]
    path: String,
    config: GlobalLiveConfig,
    /// language -> list of relay target names
    relay_mappings: HashMap<String, Vec<String>>,
    /// Platform broadcast info for lifecycle management (language -> broadcast).
    platform_broadcasts: HashMap<String, PlatformBroadcast>,
    /// Casti client for token refresh (only set for casti-started sessions).
    casti_client: Option<Arc<CastiClient>>,
    /// Tenant ID for casti token refresh.
    casti_tenant_id: Option<u32>,
    /// Channel ID per language for token refresh.
    channel_ids: HashMap<String, u32>,
}

/// Public session info returned by list/status APIs.
#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub struct GlobalLiveSessionInfo {
    /// Stream path.
    pub path: String,
    /// Source language.
    pub source_language: String,
    /// Target languages.
    pub target_languages: Vec<String>,
    /// Total active relay count.
    pub relay_count: usize,
}

/// Per-language status within a global live session.
#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub struct LanguageStatus {
    /// Target language code.
    pub language: String,
    /// Forked stream path (e.g., "stream-en").
    pub forked_path: String,
    /// Relay targets for this language.
    pub relays: Vec<LanguageRelayStatus>,
}

/// Status of a single relay target.
#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub struct LanguageRelayStatus {
    /// Relay name.
    pub name: String,
    /// RTMP URL.
    pub url: String,
    /// Whether the relay task is active.
    pub active: bool,
    /// Whether the relay is currently connected.
    pub connected: bool,
    /// Total bytes pushed to the target.
    pub bytes_sent: u64,
    /// Number of connection errors encountered.
    pub error_count: u64,
    /// Seconds since the relay session started.
    pub uptime_secs: u64,
}

/// Full status of a global live session.
#[derive(Clone, Debug, Serialize, serde::Deserialize)]
pub struct GlobalLiveSessionStatus {
    /// Stream path.
    pub path: String,
    /// Source language.
    pub source_language: String,
    /// Whether the live pipeline is running.
    pub pipeline_active: bool,
    /// Pipeline performance metrics (None if pipeline not active).
    pub pipeline_metrics: Option<PipelineMetrics>,
    /// Per-language status.
    pub languages: Vec<LanguageStatus>,
}

/// Result of starting a casti-integrated live session.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CastiLiveResult {
    /// Stream path.
    pub path: String,
    /// Per-language target results with broadcast info.
    pub targets: Vec<CastiLiveTargetResult>,
}

/// Per-language result from a casti-integrated live session start.
#[derive(Clone, Debug, Serialize, Deserialize)]
pub struct CastiLiveTargetResult {
    /// Target language code.
    pub language: String,
    /// YouTube broadcast ID.
    pub broadcast_id: String,
    /// YouTube watch URL.
    pub watch_url: String,
    /// Full RTMP URL used for relay.
    pub rtmp_url: String,
}

impl GlobalLiveOrchestrator {
    /// Create a new orchestrator.
    pub fn new(
        live_manager: Arc<LiveManager>,
        relay_manager: Arc<RelayManager>,
        registry: Arc<dyn PathRegistry>,
    ) -> Arc<Self> {
        Arc::new(Self {
            live_manager,
            relay_manager,
            registry,
            active_sessions: DashMap::new(),
        })
    }

    /// Start a global live session for a path.
    ///
    /// 1. Starts the LivePipeline (STT + Translation + TTS + StreamForker)
    /// 2. For each target language, adds RTMP relays on the forked path `{path}-{lang}`
    pub async fn start_session(&self, path: &str, config: GlobalLiveConfig) -> Result<()> {
        if self.active_sessions.contains_key(path) {
            anyhow::bail!("global live session already running for path: {path}");
        }

        // Build target language list
        let target_languages: Vec<String> = config.targets.iter().map(|t| t.language.clone()).collect();

        // Build LiveConfig from GlobalLiveConfig
        let live_config = self.build_live_config(&config, &target_languages);

        // Start the LivePipeline (STT -> translate -> TTS -> forker)
        self.live_manager
            .start_pipeline(path, live_config)
            .await
            .with_context(|| format!("failed to start live pipeline for {path}"))?;

        tracing::info!(path = %path, languages = ?target_languages, "global live pipeline started");

        // For each target language, set up relay sessions
        let mut relay_mappings: HashMap<String, Vec<String>> = HashMap::new();

        for target in &config.targets {
            let forked_path = format!("{path}-{}", target.language);
            let mut target_names = Vec::new();

            for relay in &target.relays {
                if !relay.enabled {
                    continue;
                }

                if let Err(e) = self.relay_manager.add_relay(
                    &forked_path,
                    &relay.name,
                    &relay.url,
                    DEFAULT_RELAY_RECONNECT_MS,
                ).await {
                    tracing::warn!(
                        path = %forked_path,
                        relay = %relay.name,
                        error = %e,
                        "failed to add relay, continuing with others"
                    );
                    continue;
                }

                tracing::info!(
                    path = %forked_path,
                    relay = %relay.name,
                    url = %relay.url,
                    "relay added for global live"
                );

                target_names.push(relay.name.clone());
            }

            relay_mappings.insert(target.language.clone(), target_names);
        }

        // Store session
        self.active_sessions.insert(path.to_string(), GlobalLiveSession {
            path: path.to_string(),
            config,
            relay_mappings,
            platform_broadcasts: HashMap::new(),
            casti_client: None,
            casti_tenant_id: None,
            channel_ids: HashMap::new(),
        });

        Ok(())
    }

    /// Start a global live session with automatic RTMP key resolution via casti.
    ///
    /// 1. Fetches YouTube OAuth tokens from casti for each target channel
    /// 2. Creates YouTube Live broadcasts and streams (generates RTMP keys)
    /// 3. Builds GlobalLiveConfig with resolved RTMP URLs
    /// 4. Calls start_session() to wire up the pipeline
    ///
    /// On partial failure (e.g., target 3 of 5 fails), all previously created
    /// YouTube broadcasts are cleaned up before returning the error.
    pub async fn start_session_from_casti(
        &self,
        path: &str,
        request: CastiLiveRequest,
    ) -> Result<CastiLiveResult> {
        let casti_client = Arc::new(CastiClient::new(&request.casti_base_url, &request.casti_api_key));
        let youtube_client = YouTubeLiveClient::new();

        let mut targets: Vec<GlobalLiveTarget> = Vec::new();
        let mut platform_broadcasts: HashMap<String, PlatformBroadcast> = HashMap::new();
        let mut channel_ids: HashMap<String, u32> = HashMap::new();
        let mut target_results: Vec<CastiLiveTargetResult> = Vec::new();

        for target in &request.targets {
            // 1. Fetch credentials from casti
            let creds = match casti_client
                .get_credentials(request.tenant_id, target.channel_id)
                .await
                .with_context(|| {
                    format!(
                        "failed to get credentials for channel {} (language: {})",
                        target.channel_id, target.language
                    )
                }) {
                Ok(c) => c,
                Err(e) => {
                    self.cleanup_orphaned_broadcasts(&youtube_client, &platform_broadcasts).await;
                    return Err(e);
                }
            };

            let access_token = creds.credentials.access_token.clone();

            // 2. Create YouTube Live broadcast + stream
            let description = format!(
                "{} - {} translation",
                target.broadcast_title, target.language
            );
            let stream_info = match youtube_client
                .create_live_stream(
                    &access_token,
                    &target.broadcast_title,
                    &description,
                    &target.broadcast_privacy,
                )
                .await
                .with_context(|| {
                    format!(
                        "failed to create YouTube live stream for language: {}",
                        target.language
                    )
                }) {
                Ok(s) => s,
                Err(e) => {
                    self.cleanup_orphaned_broadcasts(&youtube_client, &platform_broadcasts).await;
                    return Err(e);
                }
            };

            tracing::info!(
                language = %target.language,
                broadcast_id = %stream_info.broadcast_id,
                watch_url = %stream_info.watch_url,
                "created YouTube broadcast via casti"
            );

            // 3. Build GlobalLiveTarget with resolved RTMP URL
            let relay_name = format!("youtube-{}", target.language);
            targets.push(GlobalLiveTarget {
                language: target.language.clone(),
                tts_voice: target.tts_voice.clone(),
                relays: vec![GlobalLiveRelayTarget {
                    name: relay_name,
                    url: stream_info.full_rtmp_url.clone(),
                    enabled: true,
                }],
            });

            // 4. Store platform broadcast for lifecycle management
            platform_broadcasts.insert(
                target.language.clone(),
                PlatformBroadcast {
                    broadcast_id: stream_info.broadcast_id.clone(),
                    stream_id: stream_info.stream_id.clone(),
                    access_token: access_token.clone(),
                    watch_url: stream_info.watch_url.clone(),
                },
            );

            channel_ids.insert(target.language.clone(), target.channel_id);

            target_results.push(CastiLiveTargetResult {
                language: target.language.clone(),
                broadcast_id: stream_info.broadcast_id,
                watch_url: stream_info.watch_url,
                rtmp_url: stream_info.full_rtmp_url,
            });
        }

        // Build GlobalLiveConfig from request + resolved targets
        let config = GlobalLiveConfig {
            enabled: true,
            source_language: request.source_language.clone(),
            stt_api_key: request.stt_api_key,
            stt_api_url: None,
            translate_api_key: request.translate_api_key,
            translate_backend: request.translate_backend,
            tts_api_key: request.tts_api_key,
            tts_backend: request.tts_backend,
            tts_api_url: request.tts_api_url,
            segment_duration_secs: request.segment_duration_secs,
            targets,
        };

        let tenant_id = request.tenant_id;

        // Start the regular session pipeline
        if let Err(e) = self.start_session(path, config).await {
            self.cleanup_orphaned_broadcasts(&youtube_client, &platform_broadcasts).await;
            return Err(e);
        }

        // Attach platform broadcast info + casti client to the session
        if let Some(mut session) = self.active_sessions.get_mut(path) {
            session.platform_broadcasts = platform_broadcasts;
            session.casti_client = Some(casti_client);
            session.casti_tenant_id = Some(tenant_id);
            session.channel_ids = channel_ids;
        }

        Ok(CastiLiveResult {
            path: path.to_string(),
            targets: target_results,
        })
    }

    /// Transition all YouTube broadcasts to "live" status.
    ///
    /// For each broadcast:
    /// 1. Refreshes the OAuth token via casti (if available) to handle long setup times
    /// 2. Waits for the YouTube stream to become active (receiving RTMP data)
    /// 3. Transitions the broadcast to "live"
    pub async fn go_live(&self, path: &str) -> Result<()> {
        let mut session = self.active_sessions.get_mut(path)
            .ok_or_else(|| anyhow::anyhow!("no global live session for path: {path}"))?;

        if session.platform_broadcasts.is_empty() {
            anyhow::bail!("no platform broadcasts for path: {path} (was this started via casti?)");
        }

        let youtube_client = YouTubeLiveClient::new();

        // Refresh tokens if casti client is available
        if let (Some(casti_client), Some(tenant_id)) =
            (session.casti_client.clone(), session.casti_tenant_id)
        {
            let channel_ids_snapshot: Vec<(String, u32)> = session
                .channel_ids
                .iter()
                .map(|(k, &v)| (k.clone(), v))
                .collect();

            for (language, channel_id) in &channel_ids_snapshot {
                if let Some(broadcast) = session.platform_broadcasts.get_mut(language) {
                    match casti_client.refresh_token(tenant_id, *channel_id).await {
                        Ok(refreshed) => {
                            broadcast.access_token = refreshed.credentials.access_token;
                            tracing::debug!(language = %language, "refreshed OAuth token before go_live");
                        }
                        Err(e) => {
                            tracing::warn!(
                                language = %language,
                                error = %e,
                                "failed to refresh token, using existing token"
                            );
                        }
                    }
                }
            }
        }

        for (language, broadcast) in &session.platform_broadcasts {
            // Wait for stream to become active before transitioning
            youtube_client
                .wait_for_stream_active(
                    &broadcast.access_token,
                    &broadcast.stream_id,
                    STREAM_ACTIVE_TIMEOUT_SECS,
                )
                .await
                .with_context(|| {
                    format!(
                        "stream {} not active for language: {} (is RTMP relay connected?)",
                        broadcast.stream_id, language
                    )
                })?;

            youtube_client
                .go_live(&broadcast.access_token, &broadcast.broadcast_id)
                .await
                .with_context(|| {
                    format!(
                        "failed to transition broadcast {} to live for language: {}",
                        broadcast.broadcast_id, language
                    )
                })?;

            tracing::info!(
                language = %language,
                broadcast_id = %broadcast.broadcast_id,
                "YouTube broadcast transitioned to live"
            );
        }

        Ok(())
    }

    /// Stop a global live session.
    ///
    /// 1. Ends platform broadcasts (if any) via YouTube API
    /// 2. Stops all relays for the path's language streams
    /// 3. Stops the LivePipeline
    pub async fn stop_session(&self, path: &str) -> Result<()> {
        let (_, session) = self.active_sessions.remove(path)
            .ok_or_else(|| anyhow::anyhow!("no global live session for path: {path}"))?;

        // End platform broadcasts before stopping relays
        if !session.platform_broadcasts.is_empty() {
            let youtube_client = YouTubeLiveClient::new();

            // Refresh tokens before ending broadcasts (tokens may have expired during long streams)
            let mut broadcasts = session.platform_broadcasts;
            if let (Some(casti_client), Some(tenant_id)) =
                (session.casti_client.as_ref(), session.casti_tenant_id)
            {
                for (language, broadcast) in broadcasts.iter_mut() {
                    if let Some(&channel_id) = session.channel_ids.get(language) {
                        match casti_client.refresh_token(tenant_id, channel_id).await {
                            Ok(refreshed) => {
                                broadcast.access_token = refreshed.credentials.access_token;
                            }
                            Err(e) => {
                                tracing::warn!(
                                    language = %language,
                                    error = %e,
                                    "failed to refresh token before end_broadcast"
                                );
                            }
                        }
                    }
                }
            }

            for (language, broadcast) in &broadcasts {
                if let Err(e) = youtube_client
                    .end_broadcast(&broadcast.access_token, &broadcast.broadcast_id)
                    .await
                {
                    tracing::warn!(
                        language = %language,
                        broadcast_id = %broadcast.broadcast_id,
                        error = %e,
                        "failed to end YouTube broadcast during session teardown"
                    );
                }
            }
        }

        // Stop all relays first
        for target in &session.config.targets {
            let forked_path = format!("{path}-{}", target.language);
            if let Some(relay_names) = session.relay_mappings.get(&target.language) {
                for name in relay_names {
                    if let Err(e) = self.relay_manager.stop_relay(&forked_path, name).await {
                        tracing::warn!(
                            path = %forked_path,
                            relay = %name,
                            error = %e,
                            "failed to stop relay during session teardown"
                        );
                    }
                }
            }
        }

        // Stop the live pipeline
        if let Err(e) = self.live_manager.stop_pipeline(path).await {
            tracing::warn!(
                path = %path,
                error = %e,
                "failed to stop live pipeline during session teardown"
            );
        }

        tracing::info!(path = %path, "global live session stopped");
        Ok(())
    }

    /// List all active global live sessions.
    pub fn list_sessions(&self) -> Vec<GlobalLiveSessionInfo> {
        self.active_sessions
            .iter()
            .map(|entry| {
                let session = entry.value();
                let relay_count: usize = session
                    .relay_mappings
                    .values()
                    .map(|v| v.len())
                    .sum();

                GlobalLiveSessionInfo {
                    path: entry.key().clone(),
                    source_language: session.config.source_language.clone(),
                    target_languages: session
                        .config
                        .targets
                        .iter()
                        .map(|t| t.language.clone())
                        .collect(),
                    relay_count,
                }
            })
            .collect()
    }

    /// Get detailed status of a global live session.
    pub fn get_session_status(&self, path: &str) -> Result<GlobalLiveSessionStatus> {
        let session = self.active_sessions.get(path)
            .ok_or_else(|| anyhow::anyhow!("no global live session for path: {path}"))?;

        let pipeline_active = self.live_manager.list_pipelines().contains(&path.to_string());
        let pipeline_metrics = self.live_manager.get_metrics(path);
        let all_relays = self.relay_manager.list_relays();

        let languages: Vec<LanguageStatus> = session.config.targets.iter().map(|target| {
            let forked_path = format!("{path}-{}", target.language);

            let relays: Vec<LanguageRelayStatus> = target.relays.iter().filter_map(|relay| {
                let relay_id = format!("{}::{}", forked_path, relay.name);
                let relay_info = all_relays.iter().find(|r| r.id == relay_id);
                Some(LanguageRelayStatus {
                    name: relay.name.clone(),
                    url: relay.url.clone(),
                    active: relay_info.map_or(false, |r| r.active),
                    connected: relay_info.map_or(false, |r| r.connected),
                    bytes_sent: relay_info.map_or(0, |r| r.bytes_sent),
                    error_count: relay_info.map_or(0, |r| r.error_count),
                    uptime_secs: relay_info.map_or(0, |r| r.uptime_secs),
                })
            }).collect();

            LanguageStatus {
                language: target.language.clone(),
                forked_path,
                relays,
            }
        }).collect();

        Ok(GlobalLiveSessionStatus {
            path: path.to_string(),
            source_language: session.config.source_language.clone(),
            pipeline_active,
            pipeline_metrics,
            languages,
        })
    }

    /// Stop all active sessions.
    pub async fn stop_all(&self) {
        let keys: Vec<String> = self.active_sessions.iter().map(|r| r.key().clone()).collect();
        for key in keys {
            if let Err(e) = self.stop_session(&key).await {
                tracing::warn!(path = %key, error = %e, "failed to stop global live session");
            }
        }
    }

    /// Build a [`LiveConfig`] from a [`GlobalLiveConfig`].
    fn build_live_config(&self, config: &GlobalLiveConfig, target_languages: &[String]) -> LiveConfig {
        let translate_backend = match config.translate_backend.as_str() {
            "openai" => TranslateBackend::Openai,
            _ => TranslateBackend::Deepl,
        };

        LiveConfig {
            enabled: true,
            stt: SttConfig {
                api_url: config.stt_api_url.clone().unwrap_or_else(|| {
                    "https://api.openai.com/v1/audio/transcriptions".to_string()
                }),
                api_key: config.stt_api_key.clone(),
                model: "whisper-1".to_string(),
                language: Some(config.source_language.clone()),
                response_format: "verbose_json".to_string(),
                timeout_secs: 30,
            },
            segment_duration_secs: config.segment_duration_secs,
            translate: Some(TranslateConfig {
                backend: translate_backend,
                api_key: config.translate_api_key.clone(),
                target_languages: target_languages.to_vec(),
                source_language: Some(config.source_language.clone()),
                api_url: None,
                model: "gpt-4o-mini".to_string(),
                timeout_secs: 15,
            }),
            tts: Some(TtsConfig {
                backend: match config.tts_backend.as_str() {
                    "openai" => TtsBackend::Openai,
                    _ => TtsBackend::EdgeTts,
                },
                api_key: config.tts_api_key.clone(),
                api_url: config.tts_api_url.clone(),
                model: "tts-1".to_string(),
                voice: self.default_voice_for_targets(&config.targets),
                response_format: match config.tts_backend.as_str() {
                    "openai" => "aac".to_string(),
                    _ => "mp3".to_string(),
                },
                speed: 1.0,
                timeout_secs: 30,
            }),
            per_language_voices: config
                .targets
                .iter()
                .filter_map(|t| t.tts_voice.as_ref().map(|v| (t.language.clone(), v.clone())))
                .collect(),
        }
    }

    /// Clean up YouTube broadcasts that were created before a failure occurred.
    ///
    /// This prevents orphaned broadcasts when `start_session_from_casti` fails
    /// partway through creating multiple language targets.
    async fn cleanup_orphaned_broadcasts(
        &self,
        youtube_client: &YouTubeLiveClient,
        broadcasts: &HashMap<String, PlatformBroadcast>,
    ) {
        if broadcasts.is_empty() {
            return;
        }

        tracing::warn!(
            count = broadcasts.len(),
            "cleaning up orphaned YouTube broadcasts after partial failure"
        );

        for (language, broadcast) in broadcasts {
            if let Err(e) = youtube_client
                .end_broadcast(&broadcast.access_token, &broadcast.broadcast_id)
                .await
            {
                tracing::warn!(
                    language = %language,
                    broadcast_id = %broadcast.broadcast_id,
                    error = %e,
                    "failed to clean up orphaned broadcast"
                );
            }
        }
    }

    /// Pick a default voice. If any target has a voice override, use the first one found.
    fn default_voice_for_targets(&self, targets: &[GlobalLiveTarget]) -> String {
        targets
            .iter()
            .find_map(|t| t.tts_voice.clone())
            .unwrap_or_else(|| "alloy".to_string())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use mtrx_core::contracts::{GlobalLiveConfig, GlobalLiveTarget, GlobalLiveRelayTarget};

    #[test]
    fn test_global_live_config_serialization() {
        let config = GlobalLiveConfig {
            enabled: true,
            source_language: "ko".to_string(),
            stt_api_key: "sk-test".to_string(),
            stt_api_url: None,
            translate_api_key: "deepl-test".to_string(),
            translate_backend: "deepl".to_string(),
            tts_api_key: String::new(),
            tts_backend: "edge_tts".to_string(),
            tts_api_url: Some("http://localhost:8001".to_string()),
            segment_duration_secs: 5,
            targets: vec![
                GlobalLiveTarget {
                    language: "en".to_string(),
                    tts_voice: Some("nova".to_string()),
                    relays: vec![
                        GlobalLiveRelayTarget {
                            name: "YouTube EN".to_string(),
                            url: "rtmps://a.rtmp.youtube.com/live2/key1".to_string(),
                            enabled: true,
                        },
                    ],
                },
                GlobalLiveTarget {
                    language: "ja".to_string(),
                    tts_voice: None,
                    relays: vec![
                        GlobalLiveRelayTarget {
                            name: "TikTok JP".to_string(),
                            url: "rtmp://push.tiktok.com/live/key2".to_string(),
                            enabled: true,
                        },
                    ],
                },
            ],
        };

        let json = serde_json::to_string_pretty(&config);
        assert!(json.is_ok());

        let parsed: Result<GlobalLiveConfig, _> = serde_json::from_str(&json.expect("json"));
        assert!(parsed.is_ok());
        let parsed = parsed.expect("parsed");
        assert_eq!(parsed.source_language, "ko");
        assert_eq!(parsed.targets.len(), 2);
        assert_eq!(parsed.targets[0].language, "en");
        assert_eq!(parsed.targets[0].relays.len(), 1);
    }

    #[test]
    fn test_global_live_config_yaml_deserialization() {
        let yaml = r#"
enabled: true
source_language: ko
stt_api_key: sk-test
translate_api_key: deepl-test
tts_backend: edge_tts
tts_api_url: "http://localhost:8001"
targets:
  - language: en
    tts_voice: nova
    relays:
      - name: YouTube EN
        url: rtmps://a.rtmp.youtube.com/live2/key
  - language: ja
    relays: []
"#;
        let config: GlobalLiveConfig = serde_yaml::from_str(yaml).expect("yaml parse");
        assert!(config.enabled);
        assert_eq!(config.source_language, "ko");
        assert_eq!(config.targets.len(), 2);
        assert_eq!(config.targets[0].tts_voice, Some("nova".to_string()));
        assert!(config.targets[0].relays[0].enabled); // default_true
        assert_eq!(config.segment_duration_secs, 5); // default
    }

    #[test]
    fn test_session_info_serialization() {
        let info = GlobalLiveSessionInfo {
            path: "live-stream".to_string(),
            source_language: "ko".to_string(),
            target_languages: vec!["en".to_string(), "ja".to_string()],
            relay_count: 3,
        };
        let json = serde_json::to_value(&info).expect("serialize");
        assert_eq!(json["path"], "live-stream");
        assert_eq!(json["relay_count"], 3);
    }

    #[test]
    fn test_pipeline_metrics_serialization() {
        let metrics = PipelineMetrics {
            stt_segments: 42,
            last_stt_latency_ms: 150,
            avg_stt_latency_ms: 120,
            translations_completed: 84,
            last_translate_latency_ms: 200,
            tts_segments: 84,
            last_tts_latency_ms: 300,
            error_count: 2,
            last_activity_ms: 1700000000000,
        };
        let json = serde_json::to_value(&metrics).expect("serialize");
        assert_eq!(json["stt_segments"], 42);
        assert_eq!(json["avg_stt_latency_ms"], 120);
        assert_eq!(json["error_count"], 2);

        // Round-trip
        let deserialized: PipelineMetrics =
            serde_json::from_value(json).expect("deserialize");
        assert_eq!(deserialized.stt_segments, 42);
        assert_eq!(deserialized.tts_segments, 84);
    }

    #[test]
    fn test_pipeline_metrics_default() {
        let metrics = PipelineMetrics::default();
        assert_eq!(metrics.stt_segments, 0);
        assert_eq!(metrics.error_count, 0);
        assert_eq!(metrics.last_activity_ms, 0);
    }

    #[test]
    fn test_pipeline_metrics_update_logic() {
        let mut metrics = PipelineMetrics::default();

        // Simulate first STT segment
        metrics.stt_segments = 1;
        metrics.last_stt_latency_ms = 100;
        let n = metrics.stt_segments;
        metrics.avg_stt_latency_ms =
            metrics.avg_stt_latency_ms * (n - 1) / n + 100 / n;
        assert_eq!(metrics.avg_stt_latency_ms, 100);

        // Simulate second STT segment
        metrics.stt_segments = 2;
        metrics.last_stt_latency_ms = 200;
        let n = metrics.stt_segments;
        metrics.avg_stt_latency_ms =
            metrics.avg_stt_latency_ms * (n - 1) / n + 200 / n;
        // (100 * 1)/2 + 200/2 = 50 + 100 = 150
        assert_eq!(metrics.avg_stt_latency_ms, 150);
    }

    #[test]
    fn test_global_live_session_status_serialization() {
        let status = GlobalLiveSessionStatus {
            path: "test-stream".to_string(),
            source_language: "ko".to_string(),
            pipeline_active: true,
            pipeline_metrics: Some(PipelineMetrics {
                stt_segments: 10,
                last_stt_latency_ms: 120,
                avg_stt_latency_ms: 110,
                translations_completed: 20,
                last_translate_latency_ms: 180,
                tts_segments: 20,
                last_tts_latency_ms: 250,
                error_count: 1,
                last_activity_ms: 1700000000000,
            }),
            languages: vec![LanguageStatus {
                language: "en".to_string(),
                forked_path: "test-stream-en".to_string(),
                relays: vec![LanguageRelayStatus {
                    name: "YouTube EN".to_string(),
                    url: "rtmps://a.rtmp.youtube.com/live2/key1".to_string(),
                    active: true,
                    connected: true,
                    bytes_sent: 1024000,
                    error_count: 0,
                    uptime_secs: 3600,
                }],
            }],
        };

        let json = serde_json::to_value(&status).expect("serialize");
        assert_eq!(json["pipeline_active"], true);
        assert_eq!(json["pipeline_metrics"]["stt_segments"], 10);
        assert_eq!(json["languages"][0]["relays"][0]["connected"], true);
        assert_eq!(json["languages"][0]["relays"][0]["bytes_sent"], 1024000);
        assert_eq!(json["languages"][0]["relays"][0]["uptime_secs"], 3600);

        // Round-trip
        let deserialized: GlobalLiveSessionStatus =
            serde_json::from_value(json).expect("deserialize");
        assert_eq!(deserialized.pipeline_metrics.as_ref().map(|m| m.stt_segments), Some(10));
        assert_eq!(deserialized.languages[0].relays[0].uptime_secs, 3600);
    }
}

use std::sync::Arc;

use anyhow::{Context, Result};
use tokio::sync::broadcast;
use tracing_subscriber::EnvFilter;

use mtrx_core::{
    AgentEvent, ConfigManager, Metrics, MtrxConfig, PathManager, PathRegistry, ProtocolServer,
};
use mtrx_core::contracts::{ActionType, AgentConfig};

#[tokio::main]
async fn main() -> Result<()> {
    // 1. 설정 로딩
    let config_path = std::env::args()
        .nth(1)
        .unwrap_or_else(|| "config/mtrx.yml".to_string());

    let config_manager = ConfigManager::load(&config_path)
        .with_context(|| format!("failed to load config: {config_path}"))?;
    let config = config_manager.current().await;

    // 2. tracing 초기화
    init_tracing(&config);
    tracing::info!("agentic-mtrx v0.1.0 starting");

    // 3. PathManager (모든 서버가 공유)
    let path_manager = Arc::new(PathManager::from_config(&config));
    let registry: Arc<dyn PathRegistry> = path_manager.clone();

    // 4. 시스템 메트릭 (Prometheus 호환)
    let metrics = Metrics::new();

    // 5. 이벤트 버스 (Agent → API)
    let (event_tx, _) = broadcast::channel::<AgentEvent>(256);

    // 6. RecordingManager (이벤트 기반 녹화)
    let recording_manager = mtrx_record::RecordingManager::with_metrics(
        registry.clone(),
        mtrx_record::manager::RecordingManagerConfig::default(),
        metrics.clone(),
    );

    // 7. RTSP 서버 시작
    let rtsp_server = start_rtsp(&config, registry.clone()).await;

    // 8. WebRTC 서버 시작
    let webrtc_server = start_webrtc(&config, registry.clone()).await;

    // 8b. RTMP 서버 시작
    let rtmp_server = start_rtmp(&config, registry.clone()).await;

    // 8c. HLS 서버 시작
    let hls_server = start_hls(&config, registry.clone()).await;

    // 8d. SRT 서버 시작
    let srt_server = start_srt(&config, registry.clone()).await;

    // 10c. Live Manager 생성 (API 연동을 위해 미리 생성)
    let live_manager = mtrx_live::LiveManager::new(registry.clone());

    // 10b. Relay Manager 시작 (relay.enabled인 경로에 대해)
    let relay_manager = mtrx_relay::RelayManager::new(registry.clone());
    relay_manager.start_from_config(&config).await;

    // 10d. Global Live Orchestrator 생성
    let global_live_orchestrator = mtrx_live::GlobalLiveOrchestrator::new(
        live_manager.clone(),
        relay_manager.clone(),
        registry.clone(),
    );

    // 9. API 서버 시작 (RecordingManager + LiveManager + GlobalLiveOrchestrator 연동)
    let api_handle = start_api(
        &config,
        registry.clone(),
        event_tx.clone(),
        metrics.clone(),
        recording_manager.clone(),
        live_manager.clone(),
        global_live_orchestrator.clone(),
    ).await;

    // 10. Agent Tap 시작 (agent.enabled인 경로에 대해)
    let agent_handles = start_agents(&config, registry.clone(), event_tx.clone(), metrics.clone()).await;

    // 10c. Live pipelines 시작
    start_live_pipelines(&config, &live_manager).await;

    // 10e. Auto-start global live sessions from config
    start_global_live_sessions(&config, &global_live_orchestrator).await;

    // RecordStart/RecordStop 이벤트를 감시하여 녹화 제어
    let rec_manager = recording_manager.clone();
    let mut rec_event_rx = event_tx.subscribe();
    tokio::spawn(async move {
        loop {
            match rec_event_rx.recv().await {
                Ok(event) => match &event.action {
                    ActionType::RecordStart => {
                        if let Err(e) = rec_manager.start_recording(&event.path.0).await {
                            tracing::warn!(
                                path = %event.path.0,
                                error = %e,
                                "failed to start recording"
                            );
                        }
                    }
                    ActionType::RecordStop => {
                        if let Err(e) = rec_manager.stop_recording(&event.path.0).await {
                            tracing::warn!(
                                path = %event.path.0,
                                error = %e,
                                "failed to stop recording"
                            );
                        }
                    }
                    _ => {}
                },
                Err(broadcast::error::RecvError::Closed) => break,
                Err(broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(skipped = n, "recording event listener lagged");
                }
            }
        }
    });

    // 11. Config 핫 리로드
    let _watcher = config_manager.start_watcher().ok();
    let mut config_rx = config_manager.subscribe();
    let pm_for_reload = path_manager.clone();
    let relay_for_reload = relay_manager.clone();
    let live_for_reload = live_manager.clone();
    let global_live_for_reload = global_live_orchestrator.clone();
    tokio::spawn(async move {
        while config_rx.changed().await.is_ok() {
            let new_config = config_rx.borrow().clone();
            tracing::info!("applying config reload");
            if let Err(e) = pm_for_reload.reload_config(&new_config).await {
                tracing::error!(error = %e, "config reload failed");
            }
            relay_for_reload.reload_config(&new_config).await;
            // Reload live pipelines
            reload_live_pipelines(&new_config, &live_for_reload).await;
            // Reload global live sessions
            reload_global_live_sessions(&new_config, &global_live_for_reload).await;
        }
    });

    tracing::info!("all servers started, press Ctrl+C to stop");

    // 10. Graceful shutdown
    tokio::signal::ctrl_c().await?;
    tracing::info!("shutdown signal received");

    // 서버 정지
    global_live_orchestrator.stop_all().await;
    live_manager.stop_all().await;
    relay_manager.stop_all().await;
    recording_manager.stop_all().await;
    if let Some(server) = &rtsp_server {
        if let Err(e) = server.stop().await {
            tracing::warn!(error = %e, "RTSP server stop error");
        }
    }
    if let Some(server) = &webrtc_server {
        if let Err(e) = server.stop().await {
            tracing::warn!(error = %e, "WebRTC server stop error");
        }
    }
    if let Some(server) = &rtmp_server {
        if let Err(e) = server.stop().await {
            tracing::warn!(error = %e, "RTMP server stop error");
        }
    }
    if let Some(server) = &hls_server {
        if let Err(e) = server.stop().await {
            tracing::warn!(error = %e, "HLS server stop error");
        }
    }
    if let Some(server) = &srt_server {
        if let Err(e) = server.stop().await {
            tracing::warn!(error = %e, "SRT server stop error");
        }
    }
    if let Some(handle) = api_handle {
        handle.abort();
    }
    for handle in agent_handles {
        handle.abort();
    }

    tracing::info!("agentic-mtrx stopped");
    Ok(())
}

fn create_detector(config: &AgentConfig) -> Arc<dyn mtrx_agent::detector::Detector> {
    #[cfg(feature = "onnx")]
    {
        let model_path = format!("models/{}", config.model);
        if std::path::Path::new(&model_path).exists() {
            match mtrx_agent::onnx_detector::OnnxDetector::load(
                &model_path,
                config.confidence_threshold,
            ) {
                Ok(detector) => {
                    tracing::info!(model = %config.model, "using ONNX detector");
                    return Arc::new(detector);
                }
                Err(e) => {
                    tracing::warn!(
                        model = %config.model,
                        error = %e,
                        "failed to load ONNX model, falling back to mock detector"
                    );
                }
            }
        } else {
            tracing::warn!(
                model = %model_path,
                "ONNX model file not found, falling back to mock detector"
            );
        }
    }

    tracing::info!("using mock detector");
    Arc::new(mtrx_agent::detector::MockDetector::with_person(
        config.confidence_threshold,
    ))
}

fn init_tracing(config: &MtrxConfig) {
    let level = config
        .log
        .as_ref()
        .map(|l| l.level.as_str())
        .unwrap_or("info");

    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new(level));

    let format = config
        .log
        .as_ref()
        .and_then(|l| l.format.as_deref())
        .unwrap_or("pretty");

    let subscriber = tracing_subscriber::fmt().with_env_filter(filter);

    match format {
        "compact" => subscriber.compact().init(),
        _ => subscriber.pretty().init(),
    }
}

async fn start_rtsp(
    config: &MtrxConfig,
    registry: Arc<dyn PathRegistry>,
) -> Option<Arc<mtrx_server_rtsp::RtspServer>> {
    let rtsp_config = config.rtsp.as_ref()?;
    let server = Arc::new(mtrx_server_rtsp::RtspServer::new(rtsp_config.clone()));
    let server_ref = server.clone();
    let reg = registry.clone();

    tokio::spawn(async move {
        if let Err(e) = server_ref.start(reg).await {
            tracing::error!(error = %e, "RTSP server error");
        }
    });

    tracing::info!(address = %rtsp_config.address, "RTSP server starting");
    Some(server)
}

async fn start_webrtc(
    config: &MtrxConfig,
    registry: Arc<dyn PathRegistry>,
) -> Option<mtrx_server_webrtc::WebRtcServer> {
    let webrtc_config = config.webrtc.as_ref()?;
    let server = mtrx_server_webrtc::WebRtcServer::new(webrtc_config.clone());

    if let Err(e) = server.start(registry).await {
        tracing::error!(error = %e, "WebRTC server failed to start");
        return None;
    }

    tracing::info!(address = %webrtc_config.address, "WebRTC server started");
    Some(server)
}

async fn start_api(
    config: &MtrxConfig,
    registry: Arc<dyn PathRegistry>,
    event_tx: broadcast::Sender<AgentEvent>,
    metrics: Arc<mtrx_core::metrics::Metrics>,
    recording_manager: Arc<mtrx_record::RecordingManager>,
    live_manager: Arc<mtrx_live::LiveManager>,
    global_live_orchestrator: Arc<mtrx_live::GlobalLiveOrchestrator>,
) -> Option<tokio::task::JoinHandle<()>> {
    let api_config = match config.api.as_ref() {
        Some(c) if c.enabled => c.clone(),
        _ => return None,
    };

    let api_server = mtrx_api::ApiServer::with_metrics(registry, event_tx, config.clone(), metrics);
    let state = api_server.build_state_with_global_live(recording_manager, live_manager, global_live_orchestrator);
    mtrx_api::ApiServer::spawn_event_collector(&state);
    let router = mtrx_api::routes::api_router(state);

    let addr: std::net::SocketAddr = match api_config.address.parse() {
        Ok(a) => a,
        Err(e) => {
            tracing::error!(error = %e, address = %api_config.address, "invalid API address");
            return None;
        }
    };

    let handle = tokio::spawn(async move {
        let listener = match tokio::net::TcpListener::bind(addr).await {
            Ok(l) => l,
            Err(e) => {
                tracing::error!(error = %e, "API server bind failed");
                return;
            }
        };
        tracing::info!(address = %addr, "API server started");
        if let Err(e) = axum::serve(listener, router).await {
            tracing::error!(error = %e, "API server error");
        }
    });

    Some(handle)
}

async fn start_rtmp(
    config: &MtrxConfig,
    registry: Arc<dyn PathRegistry>,
) -> Option<Arc<mtrx_server_rtmp::RtmpServer>> {
    let rtmp_config = config.rtmp.as_ref()?;
    let server = Arc::new(mtrx_server_rtmp::RtmpServer::new(rtmp_config.clone()));
    let server_ref = server.clone();
    let reg = registry.clone();

    tokio::spawn(async move {
        if let Err(e) = server_ref.start(reg).await {
            tracing::error!(error = %e, "RTMP server error");
        }
    });

    tracing::info!(address = %rtmp_config.address, "RTMP server starting");
    Some(server)
}

async fn start_hls(
    config: &MtrxConfig,
    registry: Arc<dyn PathRegistry>,
) -> Option<Arc<mtrx_server_hls::HlsServer>> {
    let hls_config = config.hls.as_ref()?;
    let server = Arc::new(mtrx_server_hls::HlsServer::new(hls_config.clone()));
    let server_ref = server.clone();
    let reg = registry.clone();

    tokio::spawn(async move {
        if let Err(e) = server_ref.start(reg).await {
            tracing::error!(error = %e, "HLS server error");
        }
    });

    tracing::info!(address = %hls_config.address, "HLS server starting");
    Some(server)
}

async fn start_srt(
    config: &MtrxConfig,
    registry: Arc<dyn PathRegistry>,
) -> Option<Arc<mtrx_server_srt::SrtServer>> {
    let srt_config = config.srt.as_ref()?;
    let server = Arc::new(mtrx_server_srt::SrtServer::new(srt_config.clone()));
    let server_ref = server.clone();
    let reg = registry.clone();

    tokio::spawn(async move {
        if let Err(e) = server_ref.start(reg).await {
            tracing::error!(error = %e, "SRT server error");
        }
    });

    tracing::info!(address = %srt_config.address, "SRT server starting");
    Some(server)
}

async fn start_agents(
    config: &MtrxConfig,
    registry: Arc<dyn PathRegistry>,
    event_tx: broadcast::Sender<AgentEvent>,
    metrics: Arc<mtrx_core::metrics::Metrics>,
) -> Vec<tokio::task::JoinHandle<Result<()>>> {
    let mut handles = Vec::new();

    for (path_name, path_config) in &config.paths {
        let agent_config = match &path_config.agent {
            Some(c) if c.enabled => c.clone(),
            _ => continue,
        };

        let detector: Arc<dyn mtrx_agent::detector::Detector> = create_detector(&agent_config);

        let dispatcher = Arc::new(mtrx_agent::action::ActionDispatcher::with_metrics(
            event_tx.clone(),
            metrics.clone(),
        ));

        match mtrx_agent::tap::start_agent_tap(
            path_name,
            agent_config,
            registry.clone(),
            detector,
            dispatcher,
            vec![],
        )
        .await
        {
            Ok(handle) => {
                tracing::info!(path = %path_name, "agent tap started");
                handles.push(handle);
            }
            Err(e) => {
                tracing::warn!(
                    path = %path_name,
                    error = %e,
                    "agent tap failed to start (stream may not be active yet)"
                );
            }
        }
    }

    handles
}

async fn start_live_pipelines(
    config: &MtrxConfig,
    manager: &std::sync::Arc<mtrx_live::LiveManager>,
) {
    for (path_name, path_config) in &config.paths {
        if let Some(ref live_config) = path_config.live {
            if live_config.enabled {
                let translate = live_config.translate.as_ref().map(|t| {
                    mtrx_live::TranslateConfig {
                        backend: match t.backend.as_str() {
                            "openai" => mtrx_live::TranslateBackend::Openai,
                            _ => mtrx_live::TranslateBackend::Deepl,
                        },
                        api_key: t.api_key.clone(),
                        target_languages: t.target_languages.clone(),
                        source_language: live_config.language.clone(),
                        api_url: t.api_url.clone(),
                        model: t.model.clone(),
                        timeout_secs: 15,
                    }
                });

                let tts = live_config.tts.as_ref().map(|t| {
                    mtrx_live::TtsConfig {
                        backend: mtrx_live::TtsBackend::Openai,
                        api_key: t.api_key.clone(),
                        api_url: t.api_url.clone(),
                        model: t.model.clone(),
                        voice: t.voice.clone(),
                        response_format: t.response_format.clone(),
                        speed: t.speed,
                        timeout_secs: 30,
                    }
                });

                let config = mtrx_live::LiveConfig {
                    enabled: true,
                    stt: mtrx_live::SttConfig {
                        api_url: live_config.api_url.clone(),
                        api_key: live_config.api_key.clone(),
                        model: live_config.model.clone(),
                        language: live_config.language.clone(),
                        response_format: "verbose_json".to_string(),
                        timeout_secs: 30,
                    },
                    segment_duration_secs: live_config.segment_duration_secs,
                    translate,
                    tts,
                    per_language_voices: std::collections::HashMap::new(),
                };

                if let Err(e) = manager.start_pipeline(path_name, config).await {
                    tracing::warn!(
                        path = %path_name,
                        error = %e,
                        "failed to start STT pipeline"
                    );
                }
            }
        }
    }
}

async fn start_global_live_sessions(
    config: &MtrxConfig,
    orchestrator: &Arc<mtrx_live::GlobalLiveOrchestrator>,
) {
    for (path_name, path_config) in &config.paths {
        if let Some(ref gl_config) = path_config.global_live {
            if gl_config.enabled {
                if let Err(e) = orchestrator.start_session(path_name, gl_config.clone()).await {
                    tracing::warn!(
                        path = %path_name,
                        error = %e,
                        "failed to start global live session"
                    );
                }
            }
        }
    }
}

async fn reload_global_live_sessions(
    config: &MtrxConfig,
    orchestrator: &Arc<mtrx_live::GlobalLiveOrchestrator>,
) {
    let current: std::collections::HashSet<String> = orchestrator
        .list_sessions()
        .iter()
        .map(|s| s.path.clone())
        .collect();

    let mut desired: std::collections::HashSet<String> = std::collections::HashSet::new();
    for (path_name, path_config) in &config.paths {
        if let Some(ref gl_config) = path_config.global_live {
            if gl_config.enabled {
                desired.insert(path_name.clone());
            }
        }
    }

    // Stop sessions removed from config
    for path in &current {
        if !desired.contains(path) {
            if let Err(e) = orchestrator.stop_session(path).await {
                tracing::warn!(path = %path, error = %e, "failed to stop global live session on reload");
            }
        }
    }

    // Start new sessions not yet running
    for path_name in &desired {
        if !current.contains(path_name) {
            start_global_live_sessions(config, orchestrator).await;
            break; // start_global_live_sessions handles all paths
        }
    }
}

async fn reload_live_pipelines(
    config: &MtrxConfig,
    manager: &std::sync::Arc<mtrx_live::LiveManager>,
) {
    let current = manager.list_pipelines();
    let mut desired: std::collections::HashSet<String> = std::collections::HashSet::new();

    for (path_name, path_config) in &config.paths {
        if let Some(ref live_config) = path_config.live {
            if live_config.enabled {
                desired.insert(path_name.clone());
            }
        }
    }

    // Stop pipelines removed from config
    for path in &current {
        if !desired.contains(path) {
            if let Err(e) = manager.stop_pipeline(path).await {
                tracing::warn!(path = %path, error = %e, "failed to stop live pipeline on reload");
            }
        }
    }

    // Start new pipelines not yet running
    for path_name in &desired {
        if !current.contains(path_name) {
            start_live_pipelines(config, manager).await;
            break; // start_live_pipelines handles all paths
        }
    }
}

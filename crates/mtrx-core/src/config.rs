//! 설정 파일 로딩 및 핫 리로드.
//!
//! `serde_yaml`로 `MtrxConfig`를 파싱하고,
//! `notify` crate로 파일 변경을 감지하여 핫 리로드를 지원한다.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::sync::{watch, RwLock};
use anyhow::{Context, Result};
use notify::{RecommendedWatcher, RecursiveMode, Watcher, Event, EventKind};

use crate::contracts::MtrxConfig;

/// 설정 관리자. 핫 리로드를 지원한다.
pub struct ConfigManager {
    config: Arc<RwLock<MtrxConfig>>,
    config_path: PathBuf,
    change_tx: watch::Sender<MtrxConfig>,
    change_rx: watch::Receiver<MtrxConfig>,
}

impl ConfigManager {
    /// YAML 파일에서 설정을 로딩하여 ConfigManager를 생성한다.
    pub fn load(path: impl AsRef<Path>) -> Result<Self> {
        let config_path = path.as_ref().to_path_buf();
        let config = load_config_from_file(&config_path)?;

        let (change_tx, change_rx) = watch::channel(config.clone());

        Ok(Self {
            config: Arc::new(RwLock::new(config)),
            config_path,
            change_tx,
            change_rx,
        })
    }

    /// 문자열에서 직접 설정을 파싱하여 생성한다 (테스트용).
    pub fn parse_yaml(yaml: &str) -> Result<Self> {
        let config: MtrxConfig = serde_yaml::from_str(yaml)
            .context("failed to parse config yaml")?;

        let (change_tx, change_rx) = watch::channel(config.clone());

        Ok(Self {
            config: Arc::new(RwLock::new(config)),
            config_path: PathBuf::new(),
            change_tx,
            change_rx,
        })
    }

    /// 현재 설정의 스냅샷을 반환한다.
    pub async fn current(&self) -> MtrxConfig {
        self.config.read().await.clone()
    }

    /// 설정 변경 알림을 수신하는 watch receiver를 반환한다.
    pub fn subscribe(&self) -> watch::Receiver<MtrxConfig> {
        self.change_rx.clone()
    }

    /// 파일 변경 감지 워처를 시작한다.
    /// 반환된 `RecommendedWatcher`를 유지해야 감시가 계속된다.
    pub fn start_watcher(&self) -> Result<RecommendedWatcher> {
        let config_path = self.config_path.clone();
        let config = Arc::clone(&self.config);
        let change_tx = self.change_tx.clone();

        // 감시할 부모 디렉토리 결정
        let watch_path = config_path
            .parent()
            .unwrap_or_else(|| Path::new("."))
            .to_path_buf();

        let target_file = config_path.clone();

        let mut watcher = notify::recommended_watcher(
            move |res: std::result::Result<Event, notify::Error>| {
                let event = match res {
                    Ok(e) => e,
                    Err(e) => {
                        tracing::warn!(error = %e, "file watcher error");
                        return;
                    }
                };

                // 대상 파일의 수정 이벤트만 처리
                let is_target = event.paths.iter().any(|p| p == &target_file);
                let is_modify = matches!(
                    event.kind,
                    EventKind::Modify(_) | EventKind::Create(_)
                );

                if !is_target || !is_modify {
                    return;
                }

                tracing::info!(path = %target_file.display(), "config file changed, reloading");

                match load_config_from_file(&target_file) {
                    Ok(new_config) => {
                        let config = Arc::clone(&config);
                        let change_tx = change_tx.clone();
                        // notify 콜백은 sync이므로 tokio 태스크로 위임
                        tokio::spawn(async move {
                            *config.write().await = new_config.clone();
                            let _ = change_tx.send(new_config);
                            tracing::info!("config reloaded successfully");
                        });
                    }
                    Err(e) => {
                        tracing::error!(error = %e, "failed to reload config, keeping previous");
                    }
                }
            },
        )
        .context("failed to create file watcher")?;

        watcher
            .watch(&watch_path, RecursiveMode::NonRecursive)
            .context("failed to start watching config directory")?;

        tracing::info!(path = %self.config_path.display(), "config watcher started");

        Ok(watcher)
    }

    /// 수동으로 설정을 다시 로딩한다.
    pub async fn reload(&self) -> Result<()> {
        let new_config = load_config_from_file(&self.config_path)?;
        *self.config.write().await = new_config.clone();
        let _ = self.change_tx.send(new_config);
        tracing::info!("config reloaded manually");
        Ok(())
    }
}

/// YAML 파일에서 설정을 파싱한다.
fn load_config_from_file(path: &Path) -> Result<MtrxConfig> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("failed to read config file: {}", path.display()))?;
    let config: MtrxConfig = serde_yaml::from_str(&content)
        .with_context(|| format!("failed to parse config file: {}", path.display()))?;
    tracing::debug!(path = %path.display(), "config loaded");
    Ok(config)
}

#[cfg(test)]
mod tests {
    use super::*;

    const TEST_YAML: &str = r#"
log:
  level: info
  format: pretty

api:
  address: "0.0.0.0:9090"
  enabled: true

rtsp:
  address: ":8554"
  encryption: false

paths:
  test-cam:
    source: publisher
  factory-cam-01:
    source: "rtsp://192.168.1.100:554/stream"
    record:
      enabled: true
      path: "./recordings"
      format: fmp4
"#;

    #[test]
    fn test_parse_config_from_str() {
        let config: MtrxConfig = serde_yaml::from_str(TEST_YAML).expect("parse failed");

        assert_eq!(config.log.as_ref().map(|l| l.level.as_str()), Some("info"));
        assert_eq!(config.api.as_ref().map(|a| a.enabled), Some(true));
        assert_eq!(config.rtsp.as_ref().map(|r| r.address.as_str()), Some(":8554"));
        assert_eq!(config.paths.len(), 2);
        assert!(config.paths.contains_key("test-cam"));
        assert!(config.paths.contains_key("factory-cam-01"));
    }

    #[test]
    fn test_parse_path_config_with_record() {
        let config: MtrxConfig = serde_yaml::from_str(TEST_YAML).expect("parse failed");

        let factory = config.paths.get("factory-cam-01").expect("factory-cam-01 not found");
        assert_eq!(factory.source.as_deref(), Some("rtsp://192.168.1.100:554/stream"));

        let record = factory.record.as_ref().expect("record config not found");
        assert!(record.enabled);
        assert_eq!(record.path, "./recordings");
        assert_eq!(record.format.as_deref(), Some("fmp4"));
    }

    #[test]
    fn test_parse_empty_paths() {
        let yaml = r#"
log:
  level: debug
"#;
        let config: MtrxConfig = serde_yaml::from_str(yaml).expect("parse failed");
        assert!(config.paths.is_empty());
    }

    #[test]
    fn test_parse_agent_config() {
        let yaml = r#"
paths:
  cam-01:
    source: publisher
    agent:
      enabled: true
      sample_rate: 1000
      model: "yolov8n.onnx"
      confidence_threshold: 0.6
      rules:
        - condition: "label == 'fire' && confidence > 0.8"
          action:
            type: webhook
            url: "https://alert.example.com/fire"
            method: POST
          cooldown_sec: 30
"#;
        let config: MtrxConfig = serde_yaml::from_str(yaml).expect("parse failed");
        let cam = config.paths.get("cam-01").expect("cam-01 not found");
        let agent = cam.agent.as_ref().expect("agent config not found");
        assert!(agent.enabled);
        assert_eq!(agent.sample_rate, 1000);
        assert_eq!(agent.model, "yolov8n.onnx");
        assert_eq!(agent.rules.len(), 1);
    }

    #[tokio::test]
    async fn test_config_manager_from_str() {
        let mgr = ConfigManager::parse_yaml(TEST_YAML).expect("load failed");
        let config = mgr.current().await;
        assert_eq!(config.paths.len(), 2);
    }

    #[tokio::test]
    async fn test_config_manager_subscribe() {
        let mgr = ConfigManager::parse_yaml(TEST_YAML).expect("load failed");
        let rx = mgr.subscribe();
        let config = rx.borrow().clone();
        assert_eq!(config.paths.len(), 2);
    }

    #[tokio::test]
    async fn test_config_manager_load_file() {
        let dir = std::env::temp_dir().join(format!("mtrx-test-config-{}", std::process::id()));
        std::fs::create_dir_all(&dir).ok();
        let path = dir.join("test-mtrx.yml");
        std::fs::write(&path, TEST_YAML).expect("write failed");

        let mgr = ConfigManager::load(&path).expect("load failed");
        let config = mgr.current().await;
        assert_eq!(config.paths.len(), 2);

        // cleanup
        std::fs::remove_file(&path).ok();
        std::fs::remove_dir(&dir).ok();
    }
}

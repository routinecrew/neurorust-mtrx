//! RelayManager — manages all relay sessions across configured paths.

use std::sync::Arc;

use anyhow::Result;
use dashmap::DashMap;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use mtrx_core::contracts::{MtrxConfig, PathRegistry, RelayConfig};

use crate::session::RelaySession;

/// Unique identifier for a relay session: "path::target_name"
type RelayId = String;

/// Manages all active relay sessions.
pub struct RelayManager {
    registry: Arc<dyn PathRegistry>,
    /// Active relay handles, keyed by "path::target_name"
    sessions: DashMap<RelayId, RelayHandle>,
}

struct RelayHandle {
    stop_tx: watch::Sender<bool>,
    task: JoinHandle<()>,
    path: String,
    target_name: String,
    target_url: String,
    started_at: std::time::Instant,
}

impl RelayManager {
    /// Create a new RelayManager.
    pub fn new(registry: Arc<dyn PathRegistry>) -> Arc<Self> {
        Arc::new(Self {
            registry,
            sessions: DashMap::new(),
        })
    }

    /// Start relays for all configured paths.
    pub async fn start_from_config(self: &Arc<Self>, config: &MtrxConfig) {
        for (path_name, path_config) in &config.paths {
            if let Some(ref relay_config) = path_config.relay {
                if relay_config.enabled {
                    self.start_path_relays(path_name, relay_config).await;
                }
            }
        }
    }

    /// Start relay sessions for a specific path.
    pub async fn start_path_relays(&self, path: &str, config: &RelayConfig) {
        for target in &config.targets {
            if !target.enabled {
                continue;
            }

            let relay_id = format!("{}::{}", path, target.name);

            // Don't start duplicate sessions
            if self.sessions.contains_key(&relay_id) {
                tracing::debug!(relay_id = %relay_id, "relay already running, skipping");
                continue;
            }

            let session = RelaySession::new(
                path.to_string(),
                target.name.clone(),
                target.url.clone(),
                config.reconnect_interval_ms,
            );

            let (stop_tx, stop_rx) = watch::channel(false);
            let registry = self.registry.clone();
            let target_name = target.name.clone();
            let path_str = path.to_string();

            let task = tokio::spawn(async move {
                if let Err(e) = session.run(registry, stop_rx).await {
                    tracing::error!(
                        path = %path_str,
                        target = %target_name,
                        error = %e,
                        "relay session terminated with error"
                    );
                }
            });

            self.sessions.insert(relay_id.clone(), RelayHandle {
                stop_tx,
                task,
                path: path.to_string(),
                target_name: target.name.clone(),
                target_url: target.url.clone(),
                started_at: std::time::Instant::now(),
            });

            tracing::info!(
                path = %path,
                target = %target.name,
                url = %target.url,
                "relay session started"
            );
        }
    }

    /// Start a single relay to a new target URL dynamically (via API).
    pub async fn add_relay(&self, path: &str, name: &str, url: &str, reconnect_ms: u64) -> Result<()> {
        let relay_id = format!("{path}::{name}");

        if self.sessions.contains_key(&relay_id) {
            anyhow::bail!("relay already exists: {relay_id}");
        }

        let session = RelaySession::new(
            path.to_string(),
            name.to_string(),
            url.to_string(),
            reconnect_ms,
        );

        let (stop_tx, stop_rx) = watch::channel(false);
        let registry = self.registry.clone();
        let target_name = name.to_string();
        let path_str = path.to_string();

        let task = tokio::spawn(async move {
            if let Err(e) = session.run(registry, stop_rx).await {
                tracing::error!(
                    path = %path_str,
                    target = %target_name,
                    error = %e,
                    "relay session terminated with error"
                );
            }
        });

        self.sessions.insert(relay_id, RelayHandle {
            stop_tx,
            task,
            path: path.to_string(),
            target_name: name.to_string(),
            target_url: url.to_string(),
            started_at: std::time::Instant::now(),
        });

        Ok(())
    }

    /// Stop a specific relay session.
    pub async fn stop_relay(&self, path: &str, target_name: &str) -> Result<()> {
        let relay_id = format!("{path}::{target_name}");

        if let Some((_, handle)) = self.sessions.remove(&relay_id) {
            let _ = handle.stop_tx.send(true);
            // Give the task a moment to shut down
            let _ = tokio::time::timeout(
                std::time::Duration::from_secs(5),
                handle.task,
            ).await;
            tracing::info!(relay_id = %relay_id, "relay stopped");
            Ok(())
        } else {
            anyhow::bail!("relay not found: {relay_id}");
        }
    }

    /// Stop all relay sessions.
    pub async fn stop_all(&self) {
        let keys: Vec<String> = self.sessions.iter().map(|r| r.key().clone()).collect();
        for key in keys {
            if let Some((_, handle)) = self.sessions.remove(&key) {
                let _ = handle.stop_tx.send(true);
                handle.task.abort();
            }
        }
        tracing::info!("all relays stopped");
    }

    /// List all active relay sessions.
    pub fn list_relays(&self) -> Vec<RelayInfo> {
        self.sessions
            .iter()
            .map(|entry| {
                let handle = entry.value();
                let active = !handle.task.is_finished();
                RelayInfo {
                    id: entry.key().clone(),
                    path: handle.path.clone(),
                    target_name: handle.target_name.clone(),
                    target_url: handle.target_url.clone(),
                    active,
                    // Connected mirrors active for now — detailed tracking
                    // requires feedback from RelaySession internals.
                    connected: active,
                    bytes_sent: 0,
                    error_count: 0,
                    last_reconnect_ms: None,
                    uptime_secs: handle.started_at.elapsed().as_secs(),
                }
            })
            .collect()
    }

    /// Reload relay configuration (stop removed relays, start new ones).
    pub async fn reload_config(self: &Arc<Self>, config: &MtrxConfig) {
        // Collect desired relays from config
        let mut desired: std::collections::HashSet<String> = std::collections::HashSet::new();

        for (path_name, path_config) in &config.paths {
            if let Some(ref relay_config) = path_config.relay {
                if relay_config.enabled {
                    for target in &relay_config.targets {
                        if target.enabled {
                            desired.insert(format!("{}::{}", path_name, target.name));
                        }
                    }
                }
            }
        }

        // Stop relays no longer in config
        let current: Vec<String> = self.sessions.iter().map(|r| r.key().clone()).collect();
        for id in &current {
            if !desired.contains(id) {
                if let Some((_, handle)) = self.sessions.remove(id) {
                    let _ = handle.stop_tx.send(true);
                    handle.task.abort();
                    tracing::info!(relay_id = %id, "relay removed by config reload");
                }
            }
        }

        // Start new relays from config
        self.start_from_config(config).await;
    }
}

/// Public relay status info.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct RelayInfo {
    /// Unique relay identifier ("path::target_name").
    pub id: String,
    /// Stream path.
    pub path: String,
    /// Target name (e.g., "YouTube EN").
    pub target_name: String,
    /// RTMP target URL.
    pub target_url: String,
    /// Whether the relay task is still running.
    pub active: bool,
    /// Whether the relay is currently connected.
    pub connected: bool,
    /// Total bytes pushed to the target.
    pub bytes_sent: u64,
    /// Number of connection errors encountered.
    pub error_count: u64,
    /// Timestamp of last reconnect attempt (Unix millis), if any.
    pub last_reconnect_ms: Option<u64>,
    /// Seconds since the relay session started.
    pub uptime_secs: u64,
}

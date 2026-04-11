//! Source Auto-Pull — on-demand source connection
//!
//! When a reader subscribes to a path that has no active publisher but has a
//! configured `source` URL, the SourcePullManager automatically connects to
//! the source and starts pulling media data.

use std::collections::HashMap;
use std::sync::Arc;
use async_trait::async_trait;
use tokio::sync::Mutex;
use anyhow::Result;

use crate::contracts::StreamSender;

/// Trait for protocol-specific source pulling
#[async_trait]
pub trait SourcePuller: Send + Sync {
    /// Pull media from the given URL and send to the provided StreamSender.
    ///
    /// This method should run until the source disconnects or the sender
    /// has no more receivers (all subscribers left).
    async fn pull(&self, url: &str, sender: StreamSender) -> Result<()>;

    /// The URL scheme this puller supports (e.g., "rtsp", "rtmp", "srt")
    fn supports_scheme(&self) -> &'static str;
}

/// Active pull connection state
struct ActivePull {
    /// Handle to cancel the pull task
    cancel: tokio::sync::oneshot::Sender<()>,
    /// Source URL being pulled
    url: String,
}

/// Manages on-demand source pulling for stream paths
pub struct SourcePullManager {
    /// Registered protocol pullers by URL scheme
    pullers: HashMap<String, Arc<dyn SourcePuller>>,
    /// Currently active pulls by path
    active: Mutex<HashMap<String, ActivePull>>,
}

impl SourcePullManager {
    /// Create a new source pull manager
    pub fn new() -> Self {
        Self {
            pullers: HashMap::new(),
            active: Mutex::new(HashMap::new()),
        }
    }

    /// Register a protocol-specific source puller
    pub fn register_puller(&mut self, puller: Arc<dyn SourcePuller>) {
        let scheme = puller.supports_scheme().to_string();
        self.pullers.insert(scheme, puller);
    }

    /// Start pulling from a source URL for the given path
    ///
    /// Returns Ok(()) if pull started, or if already pulling.
    pub async fn start_pull(
        &self,
        path: &str,
        source_url: &str,
        sender: StreamSender,
    ) -> Result<()> {
        let mut active = self.active.lock().await;

        // Already pulling this path
        if active.contains_key(path) {
            return Ok(());
        }

        // Find the appropriate puller by URL scheme
        let scheme = extract_scheme(source_url)
            .ok_or_else(|| anyhow::anyhow!("invalid source URL: {}", source_url))?;

        let puller = self.pullers.get(scheme).cloned().ok_or_else(|| {
            anyhow::anyhow!("no puller registered for scheme: {}", scheme)
        })?;

        let (cancel_tx, cancel_rx) = tokio::sync::oneshot::channel();
        let url = source_url.to_string();
        let path_owned = path.to_string();

        // Spawn the pull task
        let url_clone = url.clone();
        tokio::spawn(async move {
            tokio::select! {
                result = puller.pull(&url_clone, sender) => {
                    match result {
                        Ok(()) => tracing::info!(path = %path_owned, "source pull completed"),
                        Err(e) => tracing::warn!(path = %path_owned, error = %e, "source pull failed"),
                    }
                }
                _ = cancel_rx => {
                    tracing::info!(path = %path_owned, "source pull cancelled");
                }
            }
        });

        active.insert(path.to_string(), ActivePull {
            cancel: cancel_tx,
            url,
        });

        Ok(())
    }

    /// Stop pulling for the given path
    pub async fn stop_pull(&self, path: &str) {
        let mut active = self.active.lock().await;
        if let Some(pull) = active.remove(path) {
            let _ = pull.cancel.send(());
            tracing::info!(path = %path, url = %pull.url, "source pull stopped");
        }
    }

    /// Check if a path is currently being pulled
    pub async fn is_pulling(&self, path: &str) -> bool {
        self.active.lock().await.contains_key(path)
    }

    /// Get the number of active pulls
    pub async fn active_count(&self) -> usize {
        self.active.lock().await.len()
    }
}

impl Default for SourcePullManager {
    fn default() -> Self {
        Self::new()
    }
}

/// Extract URL scheme from a URL string
fn extract_scheme(url: &str) -> Option<&str> {
    url.split("://").next()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_extract_scheme() {
        assert_eq!(extract_scheme("rtsp://host/path"), Some("rtsp"));
        assert_eq!(extract_scheme("rtmp://host:1935/live"), Some("rtmp"));
        assert_eq!(extract_scheme("srt://host:9710"), Some("srt"));
        assert_eq!(extract_scheme("invalid"), Some("invalid"));
    }

    #[tokio::test]
    async fn test_source_pull_manager_new() {
        let mgr = SourcePullManager::new();
        assert_eq!(mgr.active_count().await, 0);
    }

    #[tokio::test]
    async fn test_source_pull_no_puller() {
        let mgr = SourcePullManager::new();
        let (sender, _) = tokio::sync::broadcast::channel(16);
        let result = mgr.start_pull("test", "rtsp://host/path", sender).await;
        assert!(result.is_err());
    }
}

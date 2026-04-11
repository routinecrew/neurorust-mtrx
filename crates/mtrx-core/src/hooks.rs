//! Hook system for stream lifecycle events
//!
//! Executes configured shell commands on stream events:
//! - on_connect: when a client connects
//! - on_ready: when a stream starts publishing
//! - on_read: when a client starts reading
//! - on_disconnect: when a client disconnects

use std::collections::HashMap;
use anyhow::Result;
use tokio::process::Command;

use crate::contracts::HookConfig;

/// Hook event types
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum HookEvent {
    /// Client connected
    Connect,
    /// Stream is ready (publishing started)
    Ready,
    /// Client started reading
    Read,
    /// Client disconnected
    Disconnect,
}

impl std::fmt::Display for HookEvent {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            HookEvent::Connect => write!(f, "connect"),
            HookEvent::Ready => write!(f, "ready"),
            HookEvent::Read => write!(f, "read"),
            HookEvent::Disconnect => write!(f, "disconnect"),
        }
    }
}

/// Manages hook execution for stream paths
pub struct HookManager {
    /// Per-path hook configurations
    hooks: HashMap<String, HookConfig>,
}

impl HookManager {
    /// Create a new hook manager
    pub fn new() -> Self {
        Self {
            hooks: HashMap::new(),
        }
    }

    /// Register hooks for a path
    pub fn register(&mut self, path: &str, config: HookConfig) {
        self.hooks.insert(path.to_string(), config);
    }

    /// Remove hooks for a path
    pub fn unregister(&mut self, path: &str) {
        self.hooks.remove(path);
    }

    /// Execute a hook for the given path and event
    ///
    /// Environment variables set for the hook command:
    /// - `MTX_PATH`: the stream path
    /// - `MTX_EVENT`: the event type
    /// - `MTX_PROTOCOL`: the protocol (if available)
    /// - `MTX_QUERY`: query parameters (if available)
    pub async fn execute(
        &self,
        path: &str,
        event: HookEvent,
        protocol: Option<&str>,
        query: Option<&str>,
    ) -> Result<()> {
        let config = match self.hooks.get(path) {
            Some(c) => c,
            None => return Ok(()), // No hooks configured
        };

        let command = match event {
            HookEvent::Connect => config.on_connect.as_deref(),
            HookEvent::Ready => config.on_ready.as_deref(),
            HookEvent::Read => config.on_read.as_deref(),
            HookEvent::Disconnect => config.on_disconnect.as_deref(),
        };

        let cmd = match command {
            Some(c) => c,
            None => return Ok(()), // No hook for this event
        };

        tracing::debug!(path = %path, event = %event, cmd = %cmd, "executing hook");

        let mut child = Command::new("sh")
            .arg("-c")
            .arg(cmd)
            .env("MTX_PATH", path)
            .env("MTX_EVENT", event.to_string())
            .env("MTX_PROTOCOL", protocol.unwrap_or(""))
            .env("MTX_QUERY", query.unwrap_or(""))
            .spawn()
            .map_err(|e| anyhow::anyhow!("failed to spawn hook: {}", e))?;

        let status = child.wait().await
            .map_err(|e| anyhow::anyhow!("hook execution failed: {}", e))?;

        if !status.success() {
            tracing::warn!(
                path = %path,
                event = %event,
                exit_code = ?status.code(),
                "hook exited with non-zero status"
            );
        }

        Ok(())
    }
}

impl Default for HookManager {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_hook_event_display() {
        assert_eq!(HookEvent::Connect.to_string(), "connect");
        assert_eq!(HookEvent::Ready.to_string(), "ready");
        assert_eq!(HookEvent::Read.to_string(), "read");
        assert_eq!(HookEvent::Disconnect.to_string(), "disconnect");
    }

    #[tokio::test]
    async fn test_hook_manager_no_hooks() {
        let mgr = HookManager::new();
        let result = mgr.execute("test", HookEvent::Connect, None, None).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_hook_manager_execute() {
        let mut mgr = HookManager::new();
        mgr.register("test", HookConfig {
            on_connect: Some("true".to_string()), // 'true' always succeeds
            on_ready: None,
            on_read: None,
            on_disconnect: None,
        });

        let result = mgr.execute("test", HookEvent::Connect, Some("rtsp"), None).await;
        assert!(result.is_ok());
    }

    #[tokio::test]
    async fn test_hook_no_command_for_event() {
        let mut mgr = HookManager::new();
        mgr.register("test", HookConfig {
            on_connect: Some("echo hi".to_string()),
            on_ready: None,
            on_read: None,
            on_disconnect: None,
        });

        // Ready event has no hook configured — should be ok
        let result = mgr.execute("test", HookEvent::Ready, None, None).await;
        assert!(result.is_ok());
    }

    #[test]
    fn test_hook_manager_register_unregister() {
        let mut mgr = HookManager::new();
        mgr.register("test", HookConfig {
            on_connect: None,
            on_ready: None,
            on_read: None,
            on_disconnect: None,
        });
        assert!(mgr.hooks.contains_key("test"));
        mgr.unregister("test");
        assert!(!mgr.hooks.contains_key("test"));
    }
}

//! HTTP client for casti's internal channel management API.
//!
//! Communicates with casti backend to list channels, fetch decrypted
//! credentials, and refresh OAuth tokens for platform integrations.

use anyhow::{Context, Result};
use serde::Deserialize;
use tracing::{debug, instrument};

use crate::types::{CastiChannel, ChannelCredentials};

/// Client for casti's internal channel API.
///
/// Authenticates via `X-Internal-API-Key` header and targets
/// a specific tenant via `X-Tenant-Id`.
pub struct CastiClient {
    http: reqwest::Client,
    base_url: String,
    api_key: String,
}

/// Wrapper for casti API responses: `{ "result": bool, "data": T }`.
#[derive(Debug, Deserialize)]
struct CastiResponse<T> {
    result: bool,
    data: Option<T>,
    message: Option<String>,
}

impl CastiClient {
    /// Create a new casti client.
    ///
    /// # Arguments
    /// * `base_url` - Base URL for the casti service (e.g., "http://localhost:4000")
    /// * `api_key` - Internal API key for authentication
    pub fn new(base_url: &str, api_key: &str) -> Self {
        Self {
            http: reqwest::Client::new(),
            base_url: base_url.trim_end_matches('/').to_string(),
            api_key: api_key.to_string(),
        }
    }

    /// Build the full URL for an internal endpoint.
    fn url(&self, path: &str) -> String {
        format!("{}/internal{}", self.base_url, path)
    }

    /// List channels for a project, optionally filtered by type.
    ///
    /// Calls `GET {base_url}/internal/channels?projectId={project_id}&channelType={type}`.
    #[instrument(skip(self), fields(tenant_id, project_id))]
    pub async fn list_channels(
        &self,
        tenant_id: u32,
        project_id: u32,
        channel_type: Option<&str>,
    ) -> Result<Vec<CastiChannel>> {
        let mut url = format!("{}/channels?projectId={}", self.url(""), project_id);
        if let Some(ct) = channel_type {
            url.push_str(&format!("&channelType={}", ct));
        }

        debug!(url = %url, "listing channels");

        let resp = self
            .http
            .get(&url)
            .header("X-Internal-API-Key", &self.api_key)
            .header("X-Tenant-Id", tenant_id.to_string())
            .send()
            .await
            .context("failed to send list_channels request")?;

        let status = resp.status();
        let body = resp
            .text()
            .await
            .context("failed to read list_channels response body")?;

        if !status.is_success() {
            anyhow::bail!(
                "list_channels failed with status {}: {}",
                status,
                body
            );
        }

        let parsed: CastiResponse<Vec<CastiChannel>> = serde_json::from_str(&body)
            .context("failed to parse list_channels response")?;

        if !parsed.result {
            anyhow::bail!(
                "list_channels returned result=false: {}",
                parsed.message.unwrap_or_default()
            );
        }

        parsed.data.context("list_channels response missing data field")
    }

    /// Get decrypted credentials for a channel.
    ///
    /// Calls `GET {base_url}/internal/channels/{channel_id}/credentials`.
    #[instrument(skip(self), fields(tenant_id, channel_id))]
    pub async fn get_credentials(
        &self,
        tenant_id: u32,
        channel_id: u32,
    ) -> Result<ChannelCredentials> {
        let url = format!("{}/channels/{}/credentials", self.url(""), channel_id);

        debug!(url = %url, "fetching channel credentials");

        let resp = self
            .http
            .get(&url)
            .header("X-Internal-API-Key", &self.api_key)
            .header("X-Tenant-Id", tenant_id.to_string())
            .send()
            .await
            .context("failed to send get_credentials request")?;

        let status = resp.status();
        let body = resp
            .text()
            .await
            .context("failed to read get_credentials response body")?;

        if !status.is_success() {
            anyhow::bail!(
                "get_credentials failed with status {}: {}",
                status,
                body
            );
        }

        let parsed: CastiResponse<ChannelCredentials> = serde_json::from_str(&body)
            .context("failed to parse get_credentials response")?;

        if !parsed.result {
            anyhow::bail!(
                "get_credentials returned result=false: {}",
                parsed.message.unwrap_or_default()
            );
        }

        parsed
            .data
            .context("get_credentials response missing data field")
    }

    /// Force token refresh for a channel.
    ///
    /// Calls `POST {base_url}/internal/channels/{channel_id}/refresh-token`.
    #[instrument(skip(self), fields(tenant_id, channel_id))]
    pub async fn refresh_token(
        &self,
        tenant_id: u32,
        channel_id: u32,
    ) -> Result<ChannelCredentials> {
        let url = format!("{}/channels/{}/refresh-token", self.url(""), channel_id);

        debug!(url = %url, "refreshing channel token");

        let resp = self
            .http
            .post(&url)
            .header("X-Internal-API-Key", &self.api_key)
            .header("X-Tenant-Id", tenant_id.to_string())
            .send()
            .await
            .context("failed to send refresh_token request")?;

        let status = resp.status();
        let body = resp
            .text()
            .await
            .context("failed to read refresh_token response body")?;

        if !status.is_success() {
            anyhow::bail!(
                "refresh_token failed with status {}: {}",
                status,
                body
            );
        }

        let parsed: CastiResponse<ChannelCredentials> = serde_json::from_str(&body)
            .context("failed to parse refresh_token response")?;

        if !parsed.result {
            anyhow::bail!(
                "refresh_token returned result=false: {}",
                parsed.message.unwrap_or_default()
            );
        }

        parsed
            .data
            .context("refresh_token response missing data field")
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn url_construction() {
        let client = CastiClient::new("http://localhost:4000", "test-key");
        assert_eq!(
            client.url("/channels"),
            "http://localhost:4000/internal/channels"
        );
    }

    #[test]
    fn url_construction_trailing_slash() {
        let client = CastiClient::new("http://localhost:4000/", "test-key");
        assert_eq!(
            client.url("/channels"),
            "http://localhost:4000/internal/channels"
        );
    }

    #[test]
    fn parse_list_channels_response() {
        let json = r#"{
            "result": true,
            "data": [
                {
                    "id": 1,
                    "channelType": "youtube",
                    "settings": {"resolution": "1080p"},
                    "isActive": true
                },
                {
                    "id": 2,
                    "channelType": "twitch",
                    "settings": {},
                    "isActive": false
                }
            ]
        }"#;

        let parsed: CastiResponse<Vec<CastiChannel>> =
            serde_json::from_str(json).expect("should parse");
        assert!(parsed.result);
        let data = parsed.data.expect("should have data");
        assert_eq!(data.len(), 2);
        assert_eq!(data[0].id, 1);
        assert_eq!(data[0].channel_type, "youtube");
        assert!(data[0].is_active);
        assert!(!data[1].is_active);
    }

    #[test]
    fn parse_credentials_response() {
        let json = r#"{
            "result": true,
            "data": {
                "id": 1,
                "channelType": "youtube",
                "credentials": {
                    "accessToken": "ya29.xxx",
                    "refreshToken": "1//xxx",
                    "expiresAt": "2026-01-01T00:00:00Z"
                },
                "settings": {},
                "isActive": true
            }
        }"#;

        let parsed: CastiResponse<ChannelCredentials> =
            serde_json::from_str(json).expect("should parse");
        assert!(parsed.result);
        let cred = parsed.data.expect("should have data");
        assert_eq!(cred.credentials.access_token, "ya29.xxx");
        assert_eq!(cred.credentials.refresh_token, "1//xxx");
        assert_eq!(
            cred.credentials.expires_at.as_deref(),
            Some("2026-01-01T00:00:00Z")
        );
    }

    #[test]
    fn parse_error_response() {
        let json = r#"{
            "result": false,
            "data": null,
            "message": "Unauthorized"
        }"#;

        let parsed: CastiResponse<Vec<CastiChannel>> =
            serde_json::from_str(json).expect("should parse");
        assert!(!parsed.result);
        assert!(parsed.data.is_none());
        assert_eq!(parsed.message.as_deref(), Some("Unauthorized"));
    }
}

//! Client for YouTube Live Streaming API v3.
//!
//! Handles creating broadcasts, binding streams, transitioning to live,
//! and checking stream health status. All calls require a valid OAuth2
//! access token obtained via [`CastiClient`](crate::CastiClient).

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tracing::{debug, info, instrument};

use crate::types::{LiveStreamInfo, StreamHealthStatus};

const YOUTUBE_API_BASE: &str = "https://www.googleapis.com/youtube/v3";

/// Client for YouTube Live Streaming API.
pub struct YouTubeLiveClient {
    http: reqwest::Client,
}

// ---------------------------------------------------------------------------
// YouTube API response types (private)
// ---------------------------------------------------------------------------

#[derive(Debug, Deserialize)]
struct YouTubeError {
    error: Option<YouTubeErrorBody>,
}

#[derive(Debug, Deserialize)]
struct YouTubeErrorBody {
    code: Option<u32>,
    message: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct BroadcastResource {
    id: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StreamResource {
    id: String,
    cdn: Option<CdnSettings>,
    status: Option<StreamStatus>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct CdnSettings {
    ingestion_info: Option<IngestionInfo>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct IngestionInfo {
    ingestion_address: String,
    stream_name: String,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct StreamStatus {
    stream_status: Option<String>,
    health_status: Option<HealthStatus>,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct HealthStatus {
    status: Option<String>,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateBroadcastRequest {
    snippet: BroadcastSnippet,
    status: BroadcastStatus,
    content_details: BroadcastContentDetails,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BroadcastSnippet {
    title: String,
    description: String,
    scheduled_start_time: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BroadcastStatus {
    privacy_status: String,
    self_declared_made_for_kids: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct BroadcastContentDetails {
    enable_auto_start: bool,
    enable_auto_stop: bool,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateStreamRequest {
    snippet: StreamSnippet,
    cdn: CreateCdnSettings,
    content_details: StreamContentDetails,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct StreamSnippet {
    title: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct CreateCdnSettings {
    frame_rate: String,
    ingestion_type: String,
    resolution: String,
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct StreamContentDetails {
    is_reusable: bool,
}

impl YouTubeLiveClient {
    /// Create a new YouTube Live client.
    pub fn new() -> Self {
        Self {
            http: reqwest::Client::new(),
        }
    }

    /// Create a live broadcast, stream, and bind them. Returns RTMP info.
    ///
    /// This performs three YouTube API calls in sequence:
    /// 1. Create a live broadcast
    /// 2. Create a live stream (RTMP endpoint)
    /// 3. Bind the stream to the broadcast
    #[instrument(skip(self, access_token), fields(title))]
    pub async fn create_live_stream(
        &self,
        access_token: &str,
        title: &str,
        description: &str,
        privacy: &str,
    ) -> Result<LiveStreamInfo> {
        // Step 1: Create broadcast
        let broadcast = self
            .create_broadcast(access_token, title, description, privacy)
            .await
            .context("failed to create YouTube broadcast")?;
        info!(broadcast_id = %broadcast.id, "created YouTube broadcast");

        // Step 2: Create stream
        let stream = self
            .create_stream(access_token, title)
            .await
            .context("failed to create YouTube stream")?;

        let cdn = stream
            .cdn
            .as_ref()
            .context("stream response missing cdn")?;
        let ingestion = cdn
            .ingestion_info
            .as_ref()
            .context("stream response missing ingestionInfo")?;

        info!(
            stream_id = %stream.id,
            ingestion_address = %ingestion.ingestion_address,
            "created YouTube stream"
        );

        // Step 3: Bind broadcast to stream
        self.bind_broadcast(access_token, &broadcast.id, &stream.id)
            .await
            .context("failed to bind broadcast to stream")?;
        info!("bound broadcast {} to stream {}", broadcast.id, stream.id);

        Ok(LiveStreamInfo {
            broadcast_id: broadcast.id.clone(),
            stream_id: stream.id,
            rtmp_url: ingestion.ingestion_address.clone(),
            stream_key: ingestion.stream_name.clone(),
            full_rtmp_url: format!("{}/{}", ingestion.ingestion_address, ingestion.stream_name),
            watch_url: format!("https://youtube.com/watch?v={}", broadcast.id),
        })
    }

    /// Transition broadcast to "live" status.
    ///
    /// The stream must be actively receiving data and in "active" status
    /// before this call will succeed.
    #[instrument(skip(self, access_token))]
    pub async fn go_live(&self, access_token: &str, broadcast_id: &str) -> Result<()> {
        let url = format!(
            "{}/liveBroadcasts/transition?broadcastStatus=live&id={}&part=id,status",
            YOUTUBE_API_BASE, broadcast_id
        );

        debug!("transitioning broadcast to live");

        let resp = self
            .http
            .post(&url)
            .bearer_auth(access_token)
            .send()
            .await
            .context("failed to send go_live request")?;

        self.check_response(resp, "go_live").await
    }

    /// End a live broadcast by transitioning to "complete" status.
    #[instrument(skip(self, access_token))]
    pub async fn end_broadcast(&self, access_token: &str, broadcast_id: &str) -> Result<()> {
        let url = format!(
            "{}/liveBroadcasts/transition?broadcastStatus=complete&id={}&part=id,status",
            YOUTUBE_API_BASE, broadcast_id
        );

        debug!("ending broadcast");

        let resp = self
            .http
            .post(&url)
            .bearer_auth(access_token)
            .send()
            .await
            .context("failed to send end_broadcast request")?;

        self.check_response(resp, "end_broadcast").await
    }

    /// Check the health status of a live stream.
    #[instrument(skip(self, access_token))]
    pub async fn check_stream_status(
        &self,
        access_token: &str,
        stream_id: &str,
    ) -> Result<StreamHealthStatus> {
        let url = format!(
            "{}/liveStreams?part=status&id={}",
            YOUTUBE_API_BASE, stream_id
        );

        let resp = self
            .http
            .get(&url)
            .bearer_auth(access_token)
            .send()
            .await
            .context("failed to send check_stream_status request")?;

        let status_code = resp.status();
        let body = resp
            .text()
            .await
            .context("failed to read check_stream_status response")?;

        if !status_code.is_success() {
            anyhow::bail!(
                "check_stream_status failed with status {}: {}",
                status_code,
                body
            );
        }

        let parsed: ListResponse<StreamResource> = serde_json::from_str(&body)
            .context("failed to parse check_stream_status response")?;

        let item = parsed
            .items
            .into_iter()
            .next()
            .context("no stream found for the given ID")?;

        let stream_status = item
            .status
            .as_ref()
            .and_then(|s| s.stream_status.clone())
            .unwrap_or_else(|| "unknown".to_string());

        let health_status = item
            .status
            .as_ref()
            .and_then(|s| s.health_status.as_ref())
            .and_then(|h| h.status.clone());

        Ok(StreamHealthStatus {
            stream_status,
            health_status,
        })
    }

    /// Wait for a stream to become active (polling with backoff).
    ///
    /// Polls [`check_stream_status`](Self::check_stream_status) every 3 seconds
    /// until the stream reports "active" status or the timeout is reached.
    #[instrument(skip(self, access_token))]
    pub async fn wait_for_stream_active(
        &self,
        access_token: &str,
        stream_id: &str,
        timeout_secs: u64,
    ) -> Result<()> {
        let start = std::time::Instant::now();
        let timeout = std::time::Duration::from_secs(timeout_secs);
        let poll_interval = std::time::Duration::from_secs(3);

        loop {
            let status = self.check_stream_status(access_token, stream_id).await?;

            debug!(
                stream_status = %status.stream_status,
                health = ?status.health_status,
                "polling stream status"
            );

            if status.stream_status == "active" {
                info!("stream {} is active", stream_id);
                return Ok(());
            }

            if start.elapsed() >= timeout {
                anyhow::bail!(
                    "stream {} did not become active within {} seconds (last status: {})",
                    stream_id,
                    timeout_secs,
                    status.stream_status
                );
            }

            tokio::time::sleep(poll_interval).await;
        }
    }

    // -----------------------------------------------------------------------
    // Private helpers
    // -----------------------------------------------------------------------

    async fn create_broadcast(
        &self,
        access_token: &str,
        title: &str,
        description: &str,
        privacy: &str,
    ) -> Result<BroadcastResource> {
        let url = format!(
            "{}/liveBroadcasts?part=snippet,status,contentDetails",
            YOUTUBE_API_BASE
        );

        let body = CreateBroadcastRequest {
            snippet: BroadcastSnippet {
                title: title.to_string(),
                description: description.to_string(),
                // Schedule start time to now (ISO 8601)
                scheduled_start_time: chrono_now_iso(),
            },
            status: BroadcastStatus {
                privacy_status: privacy.to_string(),
                self_declared_made_for_kids: false,
            },
            content_details: BroadcastContentDetails {
                enable_auto_start: true,
                enable_auto_stop: true,
            },
        };

        let resp = self
            .http
            .post(&url)
            .bearer_auth(access_token)
            .json(&body)
            .send()
            .await
            .context("failed to send create_broadcast request")?;

        let status = resp.status();
        let text = resp
            .text()
            .await
            .context("failed to read create_broadcast response")?;

        if !status.is_success() {
            anyhow::bail!("create_broadcast failed with status {}: {}", status, text);
        }

        serde_json::from_str(&text).context("failed to parse create_broadcast response")
    }

    async fn create_stream(
        &self,
        access_token: &str,
        title: &str,
    ) -> Result<StreamResource> {
        let url = format!(
            "{}/liveStreams?part=snippet,cdn,contentDetails,status",
            YOUTUBE_API_BASE
        );

        let body = CreateStreamRequest {
            snippet: StreamSnippet {
                title: format!("{} - stream", title),
            },
            cdn: CreateCdnSettings {
                frame_rate: "variable".to_string(),
                ingestion_type: "rtmp".to_string(),
                resolution: "variable".to_string(),
            },
            content_details: StreamContentDetails {
                is_reusable: false,
            },
        };

        let resp = self
            .http
            .post(&url)
            .bearer_auth(access_token)
            .json(&body)
            .send()
            .await
            .context("failed to send create_stream request")?;

        let status = resp.status();
        let text = resp
            .text()
            .await
            .context("failed to read create_stream response")?;

        if !status.is_success() {
            anyhow::bail!("create_stream failed with status {}: {}", status, text);
        }

        serde_json::from_str(&text).context("failed to parse create_stream response")
    }

    async fn bind_broadcast(
        &self,
        access_token: &str,
        broadcast_id: &str,
        stream_id: &str,
    ) -> Result<()> {
        let url = format!(
            "{}/liveBroadcasts/bind?id={}&streamId={}&part=id,contentDetails",
            YOUTUBE_API_BASE, broadcast_id, stream_id
        );

        let resp = self
            .http
            .post(&url)
            .bearer_auth(access_token)
            .send()
            .await
            .context("failed to send bind_broadcast request")?;

        self.check_response(resp, "bind_broadcast").await
    }

    /// Check response status and return error if not successful.
    async fn check_response(&self, resp: reqwest::Response, operation: &str) -> Result<()> {
        let status = resp.status();
        if status.is_success() {
            return Ok(());
        }

        let body = resp
            .text()
            .await
            .unwrap_or_else(|_| "<failed to read body>".to_string());

        // Try to parse YouTube error format
        if let Ok(yt_err) = serde_json::from_str::<YouTubeError>(&body) {
            if let Some(err) = yt_err.error {
                anyhow::bail!(
                    "{} failed ({}): {}",
                    operation,
                    err.code.unwrap_or(status.as_u16() as u32),
                    err.message.unwrap_or_else(|| body.clone())
                );
            }
        }

        anyhow::bail!("{} failed with status {}: {}", operation, status, body)
    }
}

impl Default for YouTubeLiveClient {
    fn default() -> Self {
        Self::new()
    }
}

/// YouTube list response wrapper.
#[derive(Debug, Deserialize)]
struct ListResponse<T> {
    items: Vec<T>,
}

/// Simple ISO 8601 timestamp for "now". Uses a minimal approach to avoid
/// pulling in the full chrono crate.
fn chrono_now_iso() -> String {
    use std::time::SystemTime;
    let now = SystemTime::now()
        .duration_since(SystemTime::UNIX_EPOCH)
        .unwrap_or_default();
    // Format as a rough ISO timestamp (good enough for YouTube API)
    let secs = now.as_secs();
    let days = secs / 86400;
    let remaining = secs % 86400;
    let hours = remaining / 3600;
    let minutes = (remaining % 3600) / 60;
    let seconds = remaining % 60;

    // Days since epoch to date (simplified)
    let mut y = 1970i64;
    let mut d = days as i64;
    loop {
        let year_days = if is_leap_year(y) { 366 } else { 365 };
        if d < year_days {
            break;
        }
        d -= year_days;
        y += 1;
    }
    let month_days: &[i64] = if is_leap_year(y) {
        &[31, 29, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    } else {
        &[31, 28, 31, 30, 31, 30, 31, 31, 30, 31, 30, 31]
    };
    let mut m = 0usize;
    for &md in month_days {
        if d < md {
            break;
        }
        d -= md;
        m += 1;
    }

    format!(
        "{:04}-{:02}-{:02}T{:02}:{:02}:{:02}Z",
        y,
        m + 1,
        d + 1,
        hours,
        minutes,
        seconds
    )
}

fn is_leap_year(y: i64) -> bool {
    (y % 4 == 0 && y % 100 != 0) || (y % 400 == 0)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parse_broadcast_response() {
        let json = r#"{"id": "abc123"}"#;
        let parsed: BroadcastResource = serde_json::from_str(json).expect("should parse");
        assert_eq!(parsed.id, "abc123");
    }

    #[test]
    fn parse_stream_response() {
        let json = r#"{
            "id": "stream-xyz",
            "cdn": {
                "ingestionInfo": {
                    "ingestionAddress": "rtmp://a.rtmp.youtube.com/live2",
                    "streamName": "xxxx-xxxx-xxxx-xxxx"
                }
            },
            "status": {
                "streamStatus": "ready",
                "healthStatus": {
                    "status": "good"
                }
            }
        }"#;

        let parsed: StreamResource = serde_json::from_str(json).expect("should parse");
        assert_eq!(parsed.id, "stream-xyz");

        let cdn = parsed.cdn.expect("should have cdn");
        let info = cdn.ingestion_info.expect("should have ingestion_info");
        assert_eq!(info.ingestion_address, "rtmp://a.rtmp.youtube.com/live2");
        assert_eq!(info.stream_name, "xxxx-xxxx-xxxx-xxxx");

        let status = parsed.status.expect("should have status");
        assert_eq!(status.stream_status.as_deref(), Some("ready"));
        assert_eq!(
            status.health_status.as_ref().and_then(|h| h.status.as_deref()),
            Some("good")
        );
    }

    #[test]
    fn parse_list_response() {
        let json = r#"{
            "items": [
                {
                    "id": "s1",
                    "cdn": null,
                    "status": {
                        "streamStatus": "active",
                        "healthStatus": null
                    }
                }
            ]
        }"#;

        let parsed: ListResponse<StreamResource> =
            serde_json::from_str(json).expect("should parse");
        assert_eq!(parsed.items.len(), 1);
        assert_eq!(parsed.items[0].id, "s1");
    }

    #[test]
    fn parse_youtube_error() {
        let json = r#"{
            "error": {
                "code": 403,
                "message": "The user is not enabled for live streaming."
            }
        }"#;

        let parsed: YouTubeError = serde_json::from_str(json).expect("should parse");
        let err = parsed.error.expect("should have error");
        assert_eq!(err.code, Some(403));
        assert_eq!(
            err.message.as_deref(),
            Some("The user is not enabled for live streaming.")
        );
    }

    #[test]
    fn live_stream_info_serialization() {
        let info = LiveStreamInfo {
            broadcast_id: "bc-1".to_string(),
            stream_id: "st-1".to_string(),
            rtmp_url: "rtmp://a.rtmp.youtube.com/live2".to_string(),
            stream_key: "key-123".to_string(),
            full_rtmp_url: "rtmp://a.rtmp.youtube.com/live2/key-123".to_string(),
            watch_url: "https://youtube.com/watch?v=bc-1".to_string(),
        };

        let json = serde_json::to_string(&info).expect("should serialize");
        let parsed: LiveStreamInfo = serde_json::from_str(&json).expect("should deserialize");
        assert_eq!(parsed.broadcast_id, "bc-1");
        assert_eq!(parsed.full_rtmp_url, "rtmp://a.rtmp.youtube.com/live2/key-123");
    }

    #[test]
    fn stream_health_status_serialization() {
        let status = StreamHealthStatus {
            stream_status: "active".to_string(),
            health_status: Some("good".to_string()),
        };

        let json = serde_json::to_string(&status).expect("should serialize");
        assert!(json.contains("active"));
        assert!(json.contains("good"));
    }

    #[test]
    fn chrono_now_iso_format() {
        let ts = chrono_now_iso();
        // Should match YYYY-MM-DDTHH:MM:SSZ
        assert!(ts.ends_with('Z'));
        assert_eq!(ts.len(), 20);
        assert_eq!(&ts[4..5], "-");
        assert_eq!(&ts[7..8], "-");
        assert_eq!(&ts[10..11], "T");
    }

    #[test]
    fn default_impl() {
        let _client = YouTubeLiveClient::default();
        // Just ensure Default trait compiles and runs
    }
}

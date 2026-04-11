//! Axum HTTP handlers for HLS content delivery.
//!
//! Provides routes for serving M3U8 playlists and segments:
//! - `GET /:path/index.m3u8` — media playlist (with LL-HLS blocking reload support)
//! - `GET /:path/:sequence.ts` — individual MPEG-TS segment
//! - `GET /:path/:sequence.m4s` — individual fMP4 media segment
//! - `GET /:path/init.mp4` — fMP4 init segment
//! - `GET /:path/seg{N}_part{M}.ts` — LL-HLS partial segment (MPEG-TS)
//! - `GET /:path/seg{N}_part{M}.m4s` — LL-HLS partial segment (fMP4)
//! - `GET /` — simple health/status endpoint
//!
//! Includes proper Content-Type headers and CORS configuration for
//! browser-based HLS playback (hls.js, Safari native).
//! Supports LL-HLS blocking playlist reload via `_HLS_msn` and `_HLS_part` query params.

use std::sync::Arc;
use axum::{
    Router,
    extract::{Path, Query, State},
    http::{header, StatusCode},
    response::{IntoResponse, Response},
    routing::get,
};
use tower_http::cors::{CorsLayer, Any};

use mtrx_core::PathRegistry;
use crate::muxer::MuxerManager;

/// Query parameters for LL-HLS blocking playlist reload.
#[derive(Debug, serde::Deserialize, Default)]
pub struct PlaylistQuery {
    /// Media Sequence Number — block until this segment is available.
    #[serde(rename = "_HLS_msn")]
    pub hls_msn: Option<u64>,
    /// Part index — block until this partial segment is available.
    #[serde(rename = "_HLS_part")]
    pub hls_part: Option<usize>,
}

/// Shared state for HLS HTTP handlers.
pub struct HlsState {
    /// Path registry for stream discovery and muxer startup.
    pub registry: Arc<dyn PathRegistry>,
    /// Muxer manager that owns playlist/segment data.
    pub muxer_manager: Arc<MuxerManager>,
}

/// Build the Axum router with all HLS routes.
pub fn hls_routes(state: Arc<HlsState>) -> Router {
    let cors = CorsLayer::new()
        .allow_origin(Any)
        .allow_methods(Any)
        .allow_headers(Any)
        .expose_headers([header::CONTENT_TYPE]);

    Router::new()
        .route("/", get(health_handler))
        .route("/:path/index.m3u8", get(playlist_handler))
        .route("/:path/init.mp4", get(init_segment_handler))
        .route("/:path/:segment", get(segment_handler))
        .layer(cors)
        .with_state(state)
}

/// Health check endpoint.
///
/// Returns 200 OK with a simple status message.
async fn health_handler() -> impl IntoResponse {
    (StatusCode::OK, "HLS server running")
}

/// Serve the M3U8 media playlist for a given path.
///
/// If no muxer is running for this path, attempts to start one by
/// subscribing to the path registry. Returns 404 if the path does
/// not exist.
///
/// Supports LL-HLS blocking reload: if `_HLS_msn` (and optionally
/// `_HLS_part`) query parameters are present, the response is held
/// until the requested segment/partial is available or a timeout occurs.
async fn playlist_handler(
    State(state): State<Arc<HlsState>>,
    Path(path): Path<String>,
    Query(query): Query<PlaylistQuery>,
) -> Response {
    // Auto-start muxer if not already running
    if !state.muxer_manager.is_running(&path).await {
        let paths = state.registry.list_paths().await;
        let path_exists = paths.iter().any(|p| p.0 == path);

        if !path_exists {
            return (StatusCode::NOT_FOUND, "Stream path not found").into_response();
        }

        state
            .muxer_manager
            .start_muxer(&path, state.registry.clone())
            .await;

        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }

    let playlist_mgr = state.muxer_manager.playlist_manager();

    // LL-HLS blocking playlist reload
    if let Some(msn) = query.hls_msn {
        let part = query.hls_part;
        match playlist_mgr.wait_for_segment(&path, msn, part).await {
            Some(m3u8) => {
                let headers = [
                    (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
                    (header::CACHE_CONTROL, "no-cache, no-store"),
                ];
                return (StatusCode::OK, headers, m3u8).into_response();
            }
            None => {
                return (StatusCode::NOT_FOUND, "Stream path not found").into_response();
            }
        }
    }

    match playlist_mgr.get_playlist(&path).await {
        Some(m3u8) => {
            let headers = [
                (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
                (header::CACHE_CONTROL, "no-cache, no-store"),
            ];
            (StatusCode::OK, headers, m3u8).into_response()
        }
        None => {
            let empty_playlist =
                "#EXTM3U\n#EXT-X-VERSION:3\n#EXT-X-TARGETDURATION:6\n#EXT-X-MEDIA-SEQUENCE:0\n".to_string();
            let headers = [
                (header::CONTENT_TYPE, "application/vnd.apple.mpegurl"),
                (header::CACHE_CONTROL, "no-cache, no-store"),
            ];
            (StatusCode::OK, headers, empty_playlist).into_response()
        }
    }
}

/// Serve the fMP4 init segment for a given path.
async fn init_segment_handler(
    State(state): State<Arc<HlsState>>,
    Path(path): Path<String>,
) -> Response {
    let playlist_mgr = state.muxer_manager.playlist_manager();

    match playlist_mgr.get_init_segment(&path).await {
        Some(init) => {
            let headers = [
                (header::CONTENT_TYPE, "video/mp4"),
                (header::CACHE_CONTROL, "public, max-age=31536000"),
            ];
            (StatusCode::OK, headers, init.data.clone()).into_response()
        }
        None => (StatusCode::NOT_FOUND, "Init segment not found").into_response(),
    }
}

/// Serve an individual segment or partial segment.
///
/// Handles the following URL patterns:
/// - `{sequence}.ts` — MPEG-TS segment
/// - `{sequence}.m4s` — fMP4 media segment
/// - `seg{N}_part{M}.ts` — MPEG-TS partial segment
/// - `seg{N}_part{M}.m4s` — fMP4 partial segment
async fn segment_handler(
    State(state): State<Arc<HlsState>>,
    Path((path, segment_name)): Path<(String, String)>,
) -> Response {
    let playlist_mgr = state.muxer_manager.playlist_manager();

    // Try to parse as partial segment: seg{N}_part{M}.ts or seg{N}_part{M}.m4s
    if let Some((seg_seq, part_idx)) = parse_partial_segment_name(&segment_name) {
        match playlist_mgr
            .get_partial_segment(&path, seg_seq, part_idx)
            .await
        {
            Some(partial) => {
                let content_type = if segment_name.ends_with(".m4s") {
                    "video/mp4"
                } else {
                    "video/mp2t"
                };
                let headers = [
                    (header::CONTENT_TYPE, content_type),
                    (header::CACHE_CONTROL, "public, max-age=3600"),
                ];
                return (StatusCode::OK, headers, partial.data.clone()).into_response();
            }
            None => {
                return (StatusCode::NOT_FOUND, "Partial segment not found").into_response();
            }
        }
    }

    // Try to parse as fMP4 segment: {sequence}.m4s
    if let Some(sequence) = segment_name
        .strip_suffix(".m4s")
        .and_then(|s| s.parse::<u64>().ok())
    {
        match playlist_mgr.get_fmp4_segment(&path, sequence).await {
            Some(segment) => {
                let headers = [
                    (header::CONTENT_TYPE, "video/mp4"),
                    (header::CACHE_CONTROL, "public, max-age=3600"),
                ];
                return (StatusCode::OK, headers, segment.data.clone()).into_response();
            }
            None => {
                return (StatusCode::NOT_FOUND, "fMP4 segment not found").into_response();
            }
        }
    }

    // Parse as MPEG-TS segment: {sequence}.ts
    let sequence = match segment_name
        .strip_suffix(".ts")
        .or_else(|| Some(&segment_name[..]))
        .and_then(|s| s.parse::<u64>().ok())
    {
        Some(seq) => seq,
        None => {
            return (StatusCode::BAD_REQUEST, "Invalid segment name").into_response();
        }
    };

    match playlist_mgr.get_segment(&path, sequence).await {
        Some(segment) => {
            let headers = [
                (header::CONTENT_TYPE, "video/mp2t"),
                (header::CACHE_CONTROL, "public, max-age=3600"),
            ];
            (StatusCode::OK, headers, segment.data.clone()).into_response()
        }
        None => (StatusCode::NOT_FOUND, "Segment not found").into_response(),
    }
}

/// Parse a partial segment name like "seg0_part3.ts" or "seg0_part3.m4s".
///
/// Returns `(segment_sequence, part_index)` if the name matches.
fn parse_partial_segment_name(name: &str) -> Option<(u64, usize)> {
    let base = name
        .strip_suffix(".ts")
        .or_else(|| name.strip_suffix(".m4s"))?;

    let rest = base.strip_prefix("seg")?;
    let underscore_pos = rest.find('_')?;

    let seg_seq: u64 = rest[..underscore_pos].parse().ok()?;
    let part_str = rest[underscore_pos + 1..].strip_prefix("part")?;
    let part_idx: usize = part_str.parse().ok()?;

    Some((seg_seq, part_idx))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mock::MockPathRegistry;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    fn make_test_state() -> Arc<HlsState> {
        let registry = Arc::new(MockPathRegistry::new());
        let muxer_manager = Arc::new(MuxerManager::new(6.0));
        Arc::new(HlsState {
            registry,
            muxer_manager,
        })
    }

    #[test]
    fn test_parse_partial_segment_name_ts() {
        assert_eq!(
            parse_partial_segment_name("seg0_part3.ts"),
            Some((0, 3))
        );
        assert_eq!(
            parse_partial_segment_name("seg123_part0.ts"),
            Some((123, 0))
        );
    }

    #[test]
    fn test_parse_partial_segment_name_m4s() {
        assert_eq!(
            parse_partial_segment_name("seg5_part10.m4s"),
            Some((5, 10))
        );
    }

    #[test]
    fn test_parse_partial_segment_name_invalid() {
        assert_eq!(parse_partial_segment_name("0001.ts"), None);
        assert_eq!(parse_partial_segment_name("init.mp4"), None);
        assert_eq!(parse_partial_segment_name("garbage"), None);
        assert_eq!(parse_partial_segment_name("seg_part.ts"), None);
    }

    #[tokio::test]
    async fn test_health_endpoint() {
        let state = make_test_state();
        let app = hls_routes(state);

        let req = Request::builder()
            .uri("/")
            .body(Body::empty())
            .expect("request build failed");

        let resp = app.oneshot(req).await.expect("request failed");
        assert_eq!(resp.status(), StatusCode::OK);
    }

    #[tokio::test]
    async fn test_playlist_not_found() {
        let state = make_test_state();
        let app = hls_routes(state);

        let req = Request::builder()
            .uri("/nonexistent/index.m3u8")
            .body(Body::empty())
            .expect("request build failed");

        let resp = app.oneshot(req).await.expect("request failed");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_segment_not_found() {
        let state = make_test_state();
        let app = hls_routes(state);

        let req = Request::builder()
            .uri("/cam-01/0001.ts")
            .body(Body::empty())
            .expect("request build failed");

        let resp = app.oneshot(req).await.expect("request failed");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_playlist_auto_start_muxer() {
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        let muxer_manager = Arc::new(MuxerManager::new(6.0));
        let state = Arc::new(HlsState {
            registry,
            muxer_manager: muxer_manager.clone(),
        });
        let app = hls_routes(state);

        let req = Request::builder()
            .uri("/cam-01/index.m3u8")
            .body(Body::empty())
            .expect("request build failed");

        let resp = app.oneshot(req).await.expect("request failed");
        assert_eq!(resp.status(), StatusCode::OK);

        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok());
        assert_eq!(content_type, Some("application/vnd.apple.mpegurl"));

        muxer_manager.stop_all().await;
    }

    #[tokio::test]
    async fn test_segment_invalid_name() {
        let state = make_test_state();
        let app = hls_routes(state);

        let req = Request::builder()
            .uri("/cam-01/notanumber.ts")
            .body(Body::empty())
            .expect("request build failed");

        let resp = app.oneshot(req).await.expect("request failed");
        assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    }

    #[tokio::test]
    async fn test_init_segment_not_found() {
        let state = make_test_state();
        let app = hls_routes(state);

        let req = Request::builder()
            .uri("/cam-01/init.mp4")
            .body(Body::empty())
            .expect("request build failed");

        let resp = app.oneshot(req).await.expect("request failed");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_fmp4_segment_not_found() {
        let state = make_test_state();
        let app = hls_routes(state);

        let req = Request::builder()
            .uri("/cam-01/0001.m4s")
            .body(Body::empty())
            .expect("request build failed");

        let resp = app.oneshot(req).await.expect("request failed");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn test_partial_segment_not_found() {
        let state = make_test_state();
        let app = hls_routes(state);

        let req = Request::builder()
            .uri("/cam-01/seg0_part0.ts")
            .body(Body::empty())
            .expect("request build failed");

        let resp = app.oneshot(req).await.expect("request failed");
        assert_eq!(resp.status(), StatusCode::NOT_FOUND);
    }
}

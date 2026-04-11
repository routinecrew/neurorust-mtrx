//! mtrx-platform -- Platform-specific live streaming API integrations.
//!
//! Provides clients for external platform APIs used in multi-language
//! live streaming workflows:
//! - [`CastiClient`] -- HTTP client for casti's internal channel management API
//!   (list channels, fetch credentials, refresh tokens)
//! - [`YouTubeLiveClient`] -- Client for YouTube Live Streaming API v3
//!   (create broadcasts, RTMP setup, stream health monitoring)
//! - Shared types for casti/YouTube integration requests and responses

pub mod casti_client;
pub mod types;
pub mod youtube_live;

pub use casti_client::CastiClient;
pub use types::*;
pub use youtube_live::YouTubeLiveClient;

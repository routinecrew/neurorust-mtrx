//! RTMP Relay — subscribe to local streams and push to external RTMP servers.
//!
//! This crate provides:
//! - [`RtmpClient`] — RTMP client that connects and publishes to a remote server
//! - [`RelayManager`] — manages relay sessions for configured paths
//! - [`RelaySession`] — a single relay pipeline (subscribe → convert → push)

mod client;
mod flv;
mod manager;
mod session;

pub use client::RtmpClient;
pub use manager::{RelayInfo, RelayManager};
pub use session::RelaySession;

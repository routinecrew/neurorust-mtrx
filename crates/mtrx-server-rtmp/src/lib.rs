//! mtrx-server-rtmp — RTMP protocol server
//!
//! Receives incoming video/audio via RTMP publish, converts to MediaUnit,
//! and delivers MediaUnit as FLV-over-RTMP to subscribing RTMP play clients.

pub mod mock;
pub mod rtmp;
pub mod session;
pub mod server;

pub use server::RtmpServer;

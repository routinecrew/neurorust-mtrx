//! mtrx-server-rtsp — RTSP 프로토콜 서버
//!
//! RTSP로 들어오는 영상을 받아 MediaUnit으로 변환하고,
//! RTSP로 읽어가는 클라이언트에게 MediaUnit을 RTP 패킷으로 전달한다.

pub mod contracts;
pub mod mock;
pub mod rtp;
pub mod rtsp;
pub mod sdp;
pub mod session;
pub mod server;
pub mod transport;

pub use server::RtspServer;

//! mtrx-server-srt — SRT (Secure Reliable Transport) 프로토콜 서버
//!
//! SRT로 들어오는 MPEG-TS 스트림을 받아 MediaUnit으로 변환하고,
//! SRT로 읽어가는 클라이언트에게 MediaUnit을 MPEG-TS로 패킹하여 전달한다.

pub mod congestion;
pub mod crypto;
pub mod mock;
pub mod send_buffer;
pub mod server;
pub mod session;
pub mod srt;
pub mod transport;

pub use server::SrtServer;

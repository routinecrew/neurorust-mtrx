//! mtrx-record — 스트림 녹화/재생 시스템
//!
//! 스트림에서 미디어 데이터를 수신하여 파일로 녹화한다.
//! AI 에이전트의 RecordStart/RecordStop 액션과 연동하여
//! 이벤트 기반 자동 녹화를 지원한다.

pub mod segment;
pub mod session;
pub mod manager;
pub mod fmp4;

pub use manager::RecordingManager;
pub use session::RecordingSession;
pub use segment::SegmentWriter;
pub use fmp4::Fmp4Writer;

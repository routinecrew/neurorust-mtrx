// ============================================================
// mtrx-agent — AI 에이전트 런타임
// ============================================================
// 스트림에서 프레임을 추출하고, 비전 모델로 분석하고,
// 룰 엔진으로 판단해서 자동 액션을 실행하는 파이프라인.

pub mod contracts;
pub mod mock;
pub mod detector;
pub mod zone;
pub mod rule_engine;
pub mod action;
pub mod tap;

#[cfg(feature = "onnx")]
pub mod onnx_detector;
#[cfg(feature = "onnx")]
pub mod decoder;

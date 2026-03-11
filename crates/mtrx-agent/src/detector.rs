// ============================================================
// Detector — 객체 감지 추상화 + Mock 구현
// ============================================================
// 실제 ONNX Runtime 기반 구현은 ort + ffmpeg-next 의존성 해결 후 추가.
// 현재는 trait 정의 + MockDetector로 파이프라인을 완전히 테스트한다.

use async_trait::async_trait;
use bytes::Bytes;
use crate::contracts::{BoundingBox, CodecType, Detection};

/// 비디오 프레임에서 객체를 감지하는 trait
#[async_trait]
pub trait Detector: Send + Sync {
    /// 비디오 페이로드로부터 객체 감지를 수행한다.
    ///
    /// # Arguments
    /// * `payload` - 인코딩된 비디오 프레임 데이터
    /// * `codec` - 비디오 코덱 타입
    ///
    /// # Returns
    /// 감지된 객체 목록. 에러 시 빈 Vec 대신 Err 반환.
    async fn detect(
        &self,
        payload: &Bytes,
        codec: &CodecType,
    ) -> anyhow::Result<Vec<Detection>>;

    /// 감지기 이름 (로그용)
    fn name(&self) -> &str;
}

/// 테스트/개발용 Mock 감지기
///
/// 설정된 Detection 목록을 항상 반환한다.
pub struct MockDetector {
    detections: Vec<Detection>,
    detector_name: String,
}

impl MockDetector {
    /// 항상 지정된 감지 결과를 반환하는 MockDetector 생성
    pub fn new(detections: Vec<Detection>) -> Self {
        Self {
            detections,
            detector_name: "mock-detector".to_string(),
        }
    }

    /// 빈 감지 결과를 반환하는 MockDetector 생성
    pub fn empty() -> Self {
        Self::new(Vec::new())
    }

    /// 사람 1명을 감지하는 기본 MockDetector 생성
    pub fn with_person(confidence: f32) -> Self {
        Self::new(vec![Detection {
            label: "person".to_string(),
            confidence,
            bbox: BoundingBox {
                x: 0.2,
                y: 0.3,
                width: 0.15,
                height: 0.4,
            },
            zone: None,
        }])
    }
}

#[async_trait]
impl Detector for MockDetector {
    async fn detect(
        &self,
        _payload: &Bytes,
        _codec: &CodecType,
    ) -> anyhow::Result<Vec<Detection>> {
        Ok(self.detections.clone())
    }

    fn name(&self) -> &str {
        &self.detector_name
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn mock_detector_returns_configured_detections() {
        let detector = MockDetector::with_person(0.9);
        let payload = Bytes::from(vec![0u8; 100]);
        let result = detector.detect(&payload, &CodecType::H264).await;

        assert!(result.is_ok());
        let detections = result.expect("detect should succeed");
        assert_eq!(detections.len(), 1);
        assert_eq!(detections[0].label, "person");
        assert!((detections[0].confidence - 0.9).abs() < f32::EPSILON);
    }

    #[tokio::test]
    async fn mock_detector_empty_returns_no_detections() {
        let detector = MockDetector::empty();
        let payload = Bytes::from(vec![0u8; 100]);
        let result = detector.detect(&payload, &CodecType::H264).await;

        assert!(result.is_ok());
        assert!(result.expect("detect should succeed").is_empty());
    }

    #[test]
    fn mock_detector_name() {
        let detector = MockDetector::empty();
        assert_eq!(detector.name(), "mock-detector");
    }
}

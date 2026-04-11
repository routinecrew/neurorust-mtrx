// ============================================================
// OnnxDetector — ONNX Runtime 기반 YOLOv8 객체 감지
// ============================================================
// `onnx` feature가 활성화되었을 때만 컴파일된다.
// cargo build -p mtrx-agent --features onnx

use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result};
use async_trait::async_trait;
use bytes::Bytes;
use ndarray::{Array, ArrayView, Axis, s};
use ort::session::Session;

use crate::contracts::{BoundingBox, CodecType, Detection};
use crate::detector::Detector;

/// COCO 데이터셋 80개 클래스 라벨
const COCO_LABELS: &[&str] = &[
    "person", "bicycle", "car", "motorcycle", "airplane", "bus", "train", "truck",
    "boat", "traffic light", "fire hydrant", "stop sign", "parking meter", "bench",
    "bird", "cat", "dog", "horse", "sheep", "cow", "elephant", "bear", "zebra",
    "giraffe", "backpack", "umbrella", "handbag", "tie", "suitcase", "frisbee",
    "skis", "snowboard", "sports ball", "kite", "baseball bat", "baseball glove",
    "skateboard", "surfboard", "tennis racket", "bottle", "wine glass", "cup",
    "fork", "knife", "spoon", "bowl", "banana", "apple", "sandwich", "orange",
    "broccoli", "carrot", "hot dog", "pizza", "donut", "cake", "chair", "couch",
    "potted plant", "bed", "dining table", "toilet", "tv", "laptop", "mouse",
    "remote", "keyboard", "cell phone", "microwave", "oven", "toaster", "sink",
    "refrigerator", "book", "clock", "vase", "scissors", "teddy bear",
    "hair drier", "toothbrush",
];

/// YOLOv8 모델 입력 크기
const MODEL_INPUT_SIZE: u32 = 640;

/// ONNX Runtime 기반 YOLOv8 감지기
pub struct OnnxDetector {
    session: Arc<Session>,
    confidence_threshold: f32,
    iou_threshold: f32,
}

impl OnnxDetector {
    /// ONNX 모델 파일에서 감지기를 생성한다.
    pub fn load(
        model_path: impl AsRef<Path>,
        confidence_threshold: f32,
    ) -> Result<Self> {
        let session = Session::builder()?
            .with_intra_threads(2)?
            .commit_from_file(model_path.as_ref())
            .with_context(|| {
                format!(
                    "failed to load ONNX model: {}",
                    model_path.as_ref().display()
                )
            })?;

        tracing::info!(
            model = %model_path.as_ref().display(),
            "ONNX detector loaded"
        );

        Ok(Self {
            session: Arc::new(session),
            confidence_threshold,
            iou_threshold: 0.45,
        })
    }

    /// RGB 이미지 바이트를 모델 입력 텐서로 변환한다.
    fn preprocess(img_data: &[u8], width: u32, height: u32) -> Result<Array<f32, ndarray::Ix4>> {
        let img = image::ImageBuffer::<image::Rgb<u8>, _>::from_raw(width, height, img_data)
            .context("invalid RGB image data")?;

        let resized = image::imageops::resize(
            &img,
            MODEL_INPUT_SIZE,
            MODEL_INPUT_SIZE,
            image::imageops::FilterType::Triangle,
        );

        // NCHW 텐서 생성: [1, 3, 640, 640], 0.0~1.0 정규화
        let mut tensor = Array::zeros((1, 3, MODEL_INPUT_SIZE as usize, MODEL_INPUT_SIZE as usize));
        for y in 0..MODEL_INPUT_SIZE as usize {
            for x in 0..MODEL_INPUT_SIZE as usize {
                let pixel = resized.get_pixel(x as u32, y as u32);
                tensor[[0, 0, y, x]] = pixel[0] as f32 / 255.0; // R
                tensor[[0, 1, y, x]] = pixel[1] as f32 / 255.0; // G
                tensor[[0, 2, y, x]] = pixel[2] as f32 / 255.0; // B
            }
        }

        Ok(tensor)
    }

    /// YOLOv8 출력 텐서를 Detection 목록으로 후처리한다.
    ///
    /// YOLOv8 출력 형상: [1, 84, 8400]
    ///   - 84 = 4 (bbox: cx, cy, w, h) + 80 (class scores)
    ///   - 8400 = anchor 수
    fn postprocess(
        output: ArrayView<f32, ndarray::Ix3>,
        confidence_threshold: f32,
        iou_threshold: f32,
        orig_width: u32,
        orig_height: u32,
    ) -> Vec<Detection> {
        let output = output.slice(s![0, .., ..]);
        // output shape: [84, 8400] → transpose to [8400, 84]
        let output = output.t();

        let mut candidates: Vec<(Detection, f32)> = Vec::new();

        for row in output.rows() {
            let cx = row[0];
            let cy = row[1];
            let w = row[2];
            let h = row[3];

            // 80개 클래스 중 최대 confidence 찾기
            let class_scores = row.slice(s![4..]);
            let (class_id, &max_score) = class_scores
                .iter()
                .enumerate()
                .max_by(|(_, a), (_, b)| a.partial_cmp(b).unwrap_or(std::cmp::Ordering::Equal))
                .unwrap_or((0, &0.0));

            if max_score < confidence_threshold {
                continue;
            }

            let label = COCO_LABELS
                .get(class_id)
                .unwrap_or(&"unknown")
                .to_string();

            // bbox를 정규화 좌표로 변환 (0.0~1.0)
            let x = ((cx - w / 2.0) / MODEL_INPUT_SIZE as f32).clamp(0.0, 1.0);
            let y = ((cy - h / 2.0) / MODEL_INPUT_SIZE as f32).clamp(0.0, 1.0);
            let bw = (w / MODEL_INPUT_SIZE as f32).min(1.0 - x);
            let bh = (h / MODEL_INPUT_SIZE as f32).min(1.0 - y);

            // 원본 종횡비 보정 (letterbox padding 고려)
            let scale_x = orig_width as f32 / MODEL_INPUT_SIZE as f32;
            let scale_y = orig_height as f32 / MODEL_INPUT_SIZE as f32;
            let _ = (scale_x, scale_y); // 단순 리사이즈이므로 정규화 좌표는 그대로 유효

            let detection = Detection {
                label,
                confidence: max_score,
                bbox: BoundingBox {
                    x,
                    y,
                    width: bw,
                    height: bh,
                },
                zone: None,
            };

            candidates.push((detection, max_score));
        }

        // NMS (Non-Maximum Suppression)
        nms(&mut candidates, iou_threshold)
    }
}

#[async_trait]
impl Detector for OnnxDetector {
    async fn detect(
        &self,
        payload: &Bytes,
        _codec: &CodecType,
    ) -> Result<Vec<Detection>> {
        // payload를 RGB 이미지로 해석
        // AgentTap에서 디코딩된 RGB 프레임이 전달된다고 가정
        // 프레임 형식: [width:u32 LE][height:u32 LE][RGB bytes...]
        if payload.len() < 8 {
            anyhow::bail!("payload too short for RGB frame header");
        }

        let width = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
        let height = u32::from_le_bytes([payload[4], payload[5], payload[6], payload[7]]);
        let rgb_data = &payload[8..];

        let expected_len = (width * height * 3) as usize;
        if rgb_data.len() < expected_len {
            anyhow::bail!(
                "RGB data too short: expected {} bytes for {}x{}, got {}",
                expected_len,
                width,
                height,
                rgb_data.len()
            );
        }

        let input_tensor = Self::preprocess(rgb_data, width, height)?;

        // ONNX 추론 (blocking 작업이므로 spawn_blocking 사용)
        let session = self.session.clone();
        let confidence_threshold = self.confidence_threshold;
        let iou_threshold = self.iou_threshold;

        let detections = tokio::task::spawn_blocking(move || -> Result<Vec<Detection>> {
            let input = ort::value::Value::from_array(input_tensor.view())?;
            let outputs = session.run(ort::inputs![input]?)?;

            let output_tensor = outputs[0]
                .try_extract_tensor::<f32>()
                .context("failed to extract output tensor")?;

            let output_view = output_tensor.view();
            // YOLOv8 output: [1, 84, 8400]
            if output_view.ndim() != 3 {
                anyhow::bail!(
                    "unexpected output dimensions: expected 3, got {}",
                    output_view.ndim()
                );
            }

            let output_3d = output_view.into_dimensionality::<ndarray::Ix3>()
                .context("failed to reshape output to 3D")?;

            Ok(Self::postprocess(
                output_3d,
                confidence_threshold,
                iou_threshold,
                width,
                height,
            ))
        })
        .await
        .context("ONNX inference task panicked")??;

        Ok(detections)
    }

    fn name(&self) -> &str {
        "onnx-yolov8"
    }
}

/// IoU (Intersection over Union) 계산
fn iou(a: &BoundingBox, b: &BoundingBox) -> f32 {
    let x1 = a.x.max(b.x);
    let y1 = a.y.max(b.y);
    let x2 = (a.x + a.width).min(b.x + b.width);
    let y2 = (a.y + a.height).min(b.y + b.height);

    let intersection = (x2 - x1).max(0.0) * (y2 - y1).max(0.0);
    let area_a = a.width * a.height;
    let area_b = b.width * b.height;
    let union = area_a + area_b - intersection;

    if union <= 0.0 {
        0.0
    } else {
        intersection / union
    }
}

/// Non-Maximum Suppression
fn nms(candidates: &mut [(Detection, f32)], iou_threshold: f32) -> Vec<Detection> {
    // confidence 내림차순 정렬
    candidates.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal));

    let mut result: Vec<Detection> = Vec::new();
    let mut suppressed = vec![false; candidates.len()];

    for i in 0..candidates.len() {
        if suppressed[i] {
            continue;
        }
        result.push(candidates[i].0.clone());

        for j in (i + 1)..candidates.len() {
            if suppressed[j] {
                continue;
            }
            if candidates[i].0.label == candidates[j].0.label
                && iou(&candidates[i].0.bbox, &candidates[j].0.bbox) > iou_threshold
            {
                suppressed[j] = true;
            }
        }
    }

    result
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_iou_identical() {
        let a = BoundingBox { x: 0.1, y: 0.1, width: 0.3, height: 0.3 };
        let b = BoundingBox { x: 0.1, y: 0.1, width: 0.3, height: 0.3 };
        assert!((iou(&a, &b) - 1.0).abs() < 1e-6);
    }

    #[test]
    fn test_iou_no_overlap() {
        let a = BoundingBox { x: 0.0, y: 0.0, width: 0.1, height: 0.1 };
        let b = BoundingBox { x: 0.5, y: 0.5, width: 0.1, height: 0.1 };
        assert!((iou(&a, &b)).abs() < 1e-6);
    }

    #[test]
    fn test_iou_partial_overlap() {
        let a = BoundingBox { x: 0.0, y: 0.0, width: 0.4, height: 0.4 };
        let b = BoundingBox { x: 0.2, y: 0.2, width: 0.4, height: 0.4 };
        // intersection = 0.2*0.2 = 0.04, union = 0.16+0.16-0.04 = 0.28
        let expected = 0.04 / 0.28;
        assert!((iou(&a, &b) - expected).abs() < 1e-5);
    }

    #[test]
    fn test_nms_suppresses_duplicates() {
        let d1 = Detection {
            label: "person".to_string(),
            confidence: 0.9,
            bbox: BoundingBox { x: 0.1, y: 0.1, width: 0.3, height: 0.3 },
            zone: None,
        };
        let d2 = Detection {
            label: "person".to_string(),
            confidence: 0.8,
            bbox: BoundingBox { x: 0.12, y: 0.12, width: 0.3, height: 0.3 },
            zone: None,
        };
        let d3 = Detection {
            label: "car".to_string(),
            confidence: 0.7,
            bbox: BoundingBox { x: 0.5, y: 0.5, width: 0.2, height: 0.2 },
            zone: None,
        };

        let mut candidates = vec![(d1, 0.9), (d2, 0.8), (d3, 0.7)];
        let result = nms(&mut candidates, 0.45);

        // d1과 d2는 같은 라벨 + 높은 IoU → d2 억제
        // d3은 다른 라벨이므로 유지
        assert_eq!(result.len(), 2);
        assert_eq!(result[0].label, "person");
        assert_eq!(result[1].label, "car");
    }

    #[test]
    fn test_nms_keeps_different_locations() {
        let d1 = Detection {
            label: "person".to_string(),
            confidence: 0.9,
            bbox: BoundingBox { x: 0.0, y: 0.0, width: 0.1, height: 0.1 },
            zone: None,
        };
        let d2 = Detection {
            label: "person".to_string(),
            confidence: 0.85,
            bbox: BoundingBox { x: 0.5, y: 0.5, width: 0.1, height: 0.1 },
            zone: None,
        };

        let mut candidates = vec![(d1, 0.9), (d2, 0.85)];
        let result = nms(&mut candidates, 0.45);

        // 다른 위치 → 둘 다 유지
        assert_eq!(result.len(), 2);
    }
}

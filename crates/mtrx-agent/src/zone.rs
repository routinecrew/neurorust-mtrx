// ============================================================
// Zone — 사용자 정의 영역과 point-in-polygon 판정
// ============================================================

use serde::Deserialize;
use crate::contracts::Detection;

/// 2D 좌표 (정규화: 0.0 ~ 1.0)
#[derive(Clone, Debug, Deserialize)]
pub struct Point {
    pub x: f32,
    pub y: f32,
}

/// 다각형 영역 정의
#[derive(Clone, Debug, Deserialize)]
pub struct Zone {
    /// 영역 이름 (룰 엔진에서 매칭에 사용)
    pub name: String,
    /// 다각형 꼭짓점 목록 (최소 3개)
    pub polygon: Vec<Point>,
}

impl Zone {
    /// Ray casting 알고리즘으로 점이 다각형 내부에 있는지 판정
    pub fn contains(&self, px: f32, py: f32) -> bool {
        let vertices = &self.polygon;
        let n = vertices.len();
        if n < 3 {
            return false;
        }

        let mut inside = false;
        let mut j = n - 1;

        for i in 0..n {
            let vi = &vertices[i];
            let vj = &vertices[j];

            if ((vi.y > py) != (vj.y > py))
                && (px < (vj.x - vi.x) * (py - vi.y) / (vj.y - vi.y) + vi.x)
            {
                inside = !inside;
            }
            j = i;
        }

        inside
    }
}

/// Detection의 bbox 중심점으로 어느 zone에 속하는지 판정
pub fn assign_zone(detection: &mut Detection, zones: &[Zone]) {
    let (cx, cy) = detection.bbox.center();
    for zone in zones {
        if zone.contains(cx, cy) {
            detection.zone = Some(zone.name.clone());
            return;
        }
    }
}

/// 여러 Detection에 zone 할당
pub fn assign_zones(detections: &mut [Detection], zones: &[Zone]) {
    for detection in detections.iter_mut() {
        assign_zone(detection, zones);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::BoundingBox;

    fn square_zone() -> Zone {
        Zone {
            name: "entrance".to_string(),
            polygon: vec![
                Point { x: 0.0, y: 0.0 },
                Point { x: 0.5, y: 0.0 },
                Point { x: 0.5, y: 0.5 },
                Point { x: 0.0, y: 0.5 },
            ],
        }
    }

    #[test]
    fn point_inside_polygon() {
        let zone = square_zone();
        assert!(zone.contains(0.25, 0.25));
        assert!(zone.contains(0.1, 0.1));
    }

    #[test]
    fn point_outside_polygon() {
        let zone = square_zone();
        assert!(!zone.contains(0.6, 0.6));
        assert!(!zone.contains(0.75, 0.25));
    }

    #[test]
    fn degenerate_polygon_returns_false() {
        let zone = Zone {
            name: "line".to_string(),
            polygon: vec![
                Point { x: 0.0, y: 0.0 },
                Point { x: 1.0, y: 1.0 },
            ],
        };
        assert!(!zone.contains(0.5, 0.5));
    }

    #[test]
    fn assign_zone_sets_correct_zone() {
        let zones = vec![square_zone()];
        let mut detection = Detection {
            label: "person".to_string(),
            confidence: 0.9,
            bbox: BoundingBox {
                x: 0.1,
                y: 0.1,
                width: 0.1,
                height: 0.1,
            },
            zone: None,
        };

        assign_zone(&mut detection, &zones);
        assert_eq!(detection.zone.as_deref(), Some("entrance"));
    }

    #[test]
    fn assign_zone_none_when_outside() {
        let zones = vec![square_zone()];
        let mut detection = Detection {
            label: "car".to_string(),
            confidence: 0.8,
            bbox: BoundingBox {
                x: 0.7,
                y: 0.7,
                width: 0.1,
                height: 0.1,
            },
            zone: None,
        };

        assign_zone(&mut detection, &zones);
        assert!(detection.zone.is_none());
    }

    #[test]
    fn triangle_zone() {
        let zone = Zone {
            name: "triangle".to_string(),
            polygon: vec![
                Point { x: 0.0, y: 0.0 },
                Point { x: 1.0, y: 0.0 },
                Point { x: 0.5, y: 1.0 },
            ],
        };
        assert!(zone.contains(0.5, 0.3));
        assert!(!zone.contains(0.05, 0.9));
    }
}

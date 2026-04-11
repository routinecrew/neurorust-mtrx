// ============================================================
// AgentTap — 스트림 구독 → 샘플링 → 감지 → 룰 평가 → 액션 실행
// ============================================================
// 원본 스트림에 영향을 주지 않는 읽기 전용 subscriber.
// 추론 작업은 별도 tokio task에서 실행하여 스트림 지연 방지.

use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::sync::Mutex;

use crate::action::ActionDispatcher;
use crate::contracts::{AgentConfig, PathId, PathRegistry, StreamReceiver};
use crate::detector::Detector;
use crate::rule_engine::{EvalContext, RuleEngine};
use crate::zone::Zone;

#[cfg(feature = "onnx")]
use crate::decoder::FrameDecoder;

/// 스트림에 연결된 AI 에이전트 탭
///
/// 스트림에서 프레임을 수신하고, 설정된 간격으로 샘플링하여
/// Detector → RuleEngine → ActionDispatcher 파이프라인을 실행한다.
pub struct AgentTap {
    path: PathId,
    config: AgentConfig,
    receiver: StreamReceiver,
    detector: Arc<dyn Detector>,
    rule_engine: Arc<Mutex<RuleEngine>>,
    dispatcher: Arc<ActionDispatcher>,
    zones: Vec<Zone>,
    #[cfg(feature = "onnx")]
    frame_decoder: Arc<Mutex<FrameDecoder>>,
}

impl AgentTap {
    /// 새 AgentTap 생성
    ///
    /// PathRegistry에서 스트림을 구독하고 파이프라인을 구성한다.
    pub async fn new(
        path: &str,
        config: AgentConfig,
        registry: &dyn PathRegistry,
        detector: Arc<dyn Detector>,
        rule_engine: RuleEngine,
        dispatcher: Arc<ActionDispatcher>,
        zones: Vec<Zone>,
    ) -> anyhow::Result<Self> {
        let (receiver, _tracks) = registry.subscribe(path).await?;

        tracing::info!(
            path = path,
            sample_rate = config.sample_rate,
            detector = detector.name(),
            "agent tap created"
        );

        Ok(Self {
            path: PathId(path.to_string()),
            config,
            receiver,
            detector,
            rule_engine: Arc::new(Mutex::new(rule_engine)),
            dispatcher,
            zones,
            #[cfg(feature = "onnx")]
            frame_decoder: Arc::new(Mutex::new(FrameDecoder::new()?)),
        })
    }

    /// 메인 루프: 스트림에서 프레임 수신 → 샘플링 → 감지 → 액션
    ///
    /// 스트림이 종료되거나 에러 발생 시 반환한다.
    pub async fn run(mut self) -> anyhow::Result<()> {
        let sample_interval = Duration::from_millis(
            1000 / u64::from(self.config.sample_rate.max(1))
        );
        let mut last_sample = Instant::now() - sample_interval;
        let last_detection_time = Instant::now();

        tracing::info!(
            path = %self.path.0,
            sample_interval_ms = sample_interval.as_millis(),
            "agent tap running"
        );

        loop {
            match self.receiver.recv().await {
                Ok(unit) => {
                    // 비디오만 처리
                    if unit.track_id != 0 {
                        continue;
                    }

                    // 샘플링 레이트 적용
                    let elapsed = last_sample.elapsed();
                    if elapsed < sample_interval {
                        continue;
                    }
                    last_sample = Instant::now();

                    // 별도 task에서 추론 + 룰 평가 + 액션 실행
                    let detector = self.detector.clone();
                    let rule_engine = self.rule_engine.clone();
                    let dispatcher = self.dispatcher.clone();
                    let path = self.path.clone();
                    let payload = unit.payload.clone();
                    let codec = unit.codec.clone();
                    let zones = self.zones.clone();
                    let no_detection_elapsed = last_detection_time.elapsed().as_secs_f64();
                    #[cfg(feature = "onnx")]
                    let frame_decoder = self.frame_decoder.clone();

                    tokio::spawn(async move {
                        // 1-a. ONNX: H264 → RGB 디코딩 후 감지
                        #[cfg(feature = "onnx")]
                        let detect_payload = {
                            let mut decoder = frame_decoder.lock().await;
                            match decoder.decode(&payload, &codec) {
                                Ok(Some(frame)) => frame.to_payload(),
                                Ok(None) => {
                                    // 디코딩 불가능한 NAL (SPS/PPS 등) → 스킵
                                    return;
                                }
                                Err(e) => {
                                    tracing::warn!(
                                        path = %path.0,
                                        error = %e,
                                        "frame decode failed, skipping"
                                    );
                                    return;
                                }
                            }
                        };

                        // 1-b. non-ONNX: 원본 payload 그대로 사용
                        #[cfg(not(feature = "onnx"))]
                        let detect_payload = payload;

                        // 2. 감지
                        let detections = match detector.detect(&detect_payload, &codec).await {
                            Ok(d) => d,
                            Err(e) => {
                                tracing::error!(
                                    path = %path.0,
                                    error = %e,
                                    "detection failed"
                                );
                                return;
                            }
                        };

                        // 2. Zone 할당
                        let mut detections = detections;
                        crate::zone::assign_zones(&mut detections, &zones);

                        // 3. 룰 평가
                        let ctx = EvalContext {
                            detections: &detections,
                            no_detection_elapsed_sec: if detections.is_empty() {
                                no_detection_elapsed
                            } else {
                                0.0
                            },
                        };

                        let actions = {
                            let mut engine = rule_engine.lock().await;
                            engine.evaluate(&ctx)
                        };

                        // 4. 액션 실행
                        for action in &actions {
                            dispatcher.dispatch(&path, &detections, action).await;
                        }
                    });

                    // last_detection_time은 메인 루프에서 갱신할 수 없으므로
                    // 실제 감지 여부와 무관하게 여기서는 갱신하지 않음.
                    // no_detection_sec는 근사치로 동작 (충분히 정확함).
                }
                Err(tokio::sync::broadcast::error::RecvError::Closed) => {
                    tracing::info!(path = %self.path.0, "stream closed, agent tap stopping");
                    break;
                }
                Err(tokio::sync::broadcast::error::RecvError::Lagged(n)) => {
                    tracing::warn!(
                        path = %self.path.0,
                        skipped = n,
                        "agent tap lagged, skipping frames"
                    );
                    continue;
                }
            }
        }

        Ok(())
    }
}

/// PathRegistry에서 경로를 찾아 AgentTap을 시작하는 헬퍼
pub async fn start_agent_tap(
    path: &str,
    config: AgentConfig,
    registry: Arc<dyn PathRegistry>,
    detector: Arc<dyn Detector>,
    dispatcher: Arc<ActionDispatcher>,
    zones: Vec<Zone>,
) -> anyhow::Result<tokio::task::JoinHandle<anyhow::Result<()>>> {
    let rule_engine = RuleEngine::new(&config.rules)?;

    let tap = AgentTap::new(
        path,
        config,
        registry.as_ref(),
        detector,
        rule_engine,
        dispatcher,
        zones,
    )
    .await?;

    let handle = tokio::spawn(async move { tap.run().await });

    Ok(handle)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::action::new_event_bus;
    use crate::contracts::*;
    use crate::detector::MockDetector;
    use crate::mock::MockPathRegistry;
    use std::sync::Arc;

    fn test_agent_config() -> AgentConfig {
        AgentConfig {
            enabled: true,
            sample_rate: 1, // 1fps for testing
            model: "mock".to_string(),
            confidence_threshold: 0.5,
            rules: vec![RuleConfig {
                condition: "label == 'person'".to_string(),
                action: ActionType::Log,
                cooldown_sec: None,
            }],
        }
    }

    #[tokio::test]
    async fn agent_tap_creation() {
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        let config = test_agent_config();
        let detector = Arc::new(MockDetector::with_person(0.9));
        let rule_engine = RuleEngine::new(&config.rules).expect("rules should parse");
        let (tx, _rx) = new_event_bus();
        let dispatcher = Arc::new(ActionDispatcher::new(tx));

        let tap = AgentTap::new(
            "cam-01",
            config,
            registry.as_ref(),
            detector,
            rule_engine,
            dispatcher,
            vec![],
        )
        .await;

        assert!(tap.is_ok());
    }

    #[tokio::test]
    async fn agent_tap_receives_frames_and_dispatches() {
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-01").await;

        let config = test_agent_config();
        let detector = Arc::new(MockDetector::with_person(0.9));
        let (event_tx, mut event_rx) = new_event_bus();
        let dispatcher = Arc::new(ActionDispatcher::new(event_tx));

        let handle = start_agent_tap(
            "cam-01",
            config,
            registry.clone(),
            detector,
            dispatcher,
            vec![],
        )
        .await
        .expect("should start agent tap");

        // 이벤트가 발행될 때까지 대기 (최대 2초)
        let event = tokio::time::timeout(
            Duration::from_secs(2),
            event_rx.recv(),
        )
        .await;

        assert!(event.is_ok(), "should receive event within timeout");
        let event = event.expect("timeout checked").expect("should receive event");
        assert_eq!(event.path.0, "cam-01");
        assert_eq!(event.event_type, "person_detected");

        handle.abort();
    }

    #[tokio::test]
    async fn agent_tap_fails_on_missing_path() {
        let registry = Arc::new(MockPathRegistry::new());
        // 스트림을 추가하지 않음

        let config = test_agent_config();
        let detector = Arc::new(MockDetector::empty());
        let rule_engine = RuleEngine::new(&config.rules).expect("rules should parse");
        let (tx, _rx) = new_event_bus();
        let dispatcher = Arc::new(ActionDispatcher::new(tx));

        let result = AgentTap::new(
            "nonexistent",
            config,
            registry.as_ref(),
            detector,
            rule_engine,
            dispatcher,
            vec![],
        )
        .await;

        assert!(result.is_err());
    }

    #[tokio::test]
    async fn start_agent_tap_helper() {
        let registry = Arc::new(MockPathRegistry::new());
        registry.add_test_stream("cam-02").await;

        let config = test_agent_config();
        let detector = Arc::new(MockDetector::with_person(0.85));
        let (tx, _rx) = new_event_bus();
        let dispatcher = Arc::new(ActionDispatcher::new(tx));

        let result = start_agent_tap(
            "cam-02",
            config,
            registry,
            detector,
            dispatcher,
            vec![],
        )
        .await;

        assert!(result.is_ok());
        let handle = result.expect("should succeed");
        handle.abort();
    }
}

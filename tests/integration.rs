//! 통합 테스트 — 컴포넌트 간 연동 검증
//!
//! 개별 크레이트 단위 테스트를 넘어, 실제 데이터 흐름을 검증한다:
//! Config -> PathManager -> Protocol Server -> AgentTap -> Event -> API

use std::sync::Arc;
use std::time::Duration;

use bytes::Bytes;
use tokio::sync::broadcast;

use mtrx_core::{
    AgentEvent, CodecType, ConfigManager, MediaUnit, Metrics, MtrxConfig, PathManager,
    PathRegistry, TrackInfo,
};
use mtrx_core::contracts::ActionType;
use mtrx_api::store::EventStore;

fn test_tracks() -> Vec<TrackInfo> {
    vec![TrackInfo {
        track_id: 0,
        codec: CodecType::H264,
        clock_rate: 90000,
        width: Some(1920),
        height: Some(1080),
        sample_rate: None,
        channels: None,
        extra_data: None,
    }]
}

fn test_unit(pts: u64, keyframe: bool) -> MediaUnit {
    MediaUnit {
        pts,
        dts: None,
        track_id: 0,
        codec: CodecType::H264,
        keyframe,
        payload: Bytes::from(vec![0u8; 256]),
    }
}

// ============================================================
// Config -> PathManager 통합
// ============================================================

#[tokio::test]
async fn config_to_path_manager_flow() {
    let yaml = r#"
log:
  level: debug

api:
  address: "0.0.0.0:9999"
  enabled: true

rtsp:
  address: ":8554"

paths:
  cam-01:
    source: publisher
  cam-02:
    source: publisher
"#;
    let manager = ConfigManager::parse_yaml(yaml).expect("config parse failed");
    let config = manager.current().await;

    let pm = PathManager::from_config(&config);
    let paths = pm.list_paths().await;
    assert_eq!(paths.len(), 2);

    // publish + subscribe 연동
    let sender = pm.publish("cam-01", test_tracks()).await.expect("publish failed");
    let (mut rx, tracks) = pm.subscribe("cam-01").await.expect("subscribe failed");

    assert_eq!(tracks.len(), 1);
    assert_eq!(tracks[0].codec, CodecType::H264);

    sender
        .send(Arc::new(test_unit(0, true)))
        .expect("send failed");

    let received = rx.recv().await.expect("recv failed");
    assert_eq!(received.pts, 0);
    assert!(received.keyframe);
}

// ============================================================
// PathManager -> AgentTap -> Event 통합
// ============================================================

#[tokio::test]
async fn path_manager_to_agent_tap_flow() {
    let yaml = r#"
paths:
  agent-cam:
    source: publisher
    agent:
      enabled: true
      sample_rate: 1
      model: "mock"
      confidence_threshold: 0.5
      rules:
        - condition: "label == 'person'"
          action:
            type: log
"#;
    let manager = ConfigManager::parse_yaml(yaml).expect("config parse failed");
    let config = manager.current().await;
    let pm = Arc::new(PathManager::from_config(&config));
    let registry: Arc<dyn PathRegistry> = pm.clone();

    // publish a stream
    let sender = pm
        .publish("agent-cam", test_tracks())
        .await
        .expect("publish failed");

    // set up event bus
    let (event_tx, mut event_rx) = broadcast::channel::<AgentEvent>(256);
    let metrics = Metrics::new();

    // start agent tap
    let detector = Arc::new(mtrx_agent::detector::MockDetector::with_person(0.9));
    let dispatcher = Arc::new(mtrx_agent::action::ActionDispatcher::with_metrics(
        event_tx,
        metrics,
    ));

    let agent_config = config.paths.get("agent-cam").unwrap().agent.clone().unwrap();
    let handle = mtrx_agent::tap::start_agent_tap(
        "agent-cam",
        agent_config,
        registry,
        detector,
        dispatcher,
        vec![],
    )
    .await
    .expect("agent tap start failed");

    // send frames to trigger detection
    for i in 0..5u64 {
        sender
            .send(Arc::new(test_unit(i * 3000, i == 0)))
            .expect("send failed");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // wait for event
    let event = tokio::time::timeout(Duration::from_secs(3), event_rx.recv()).await;
    assert!(event.is_ok(), "should receive event within timeout");

    let event = event.unwrap().expect("recv failed");
    assert_eq!(event.path.0, "agent-cam");
    assert_eq!(event.event_type, "person_detected");
    assert_eq!(event.detections.len(), 1);
    assert_eq!(event.detections[0].label, "person");

    handle.abort();
}

// ============================================================
// Multi-subscriber zero-copy 검증
// ============================================================

#[tokio::test]
async fn zero_copy_broadcast_verification() {
    let yaml = r#"
paths:
  test-stream:
    source: publisher
"#;
    let config: MtrxConfig = serde_yaml::from_str(yaml).expect("parse failed");
    let pm = PathManager::from_config(&config);

    let sender = pm
        .publish("test-stream", test_tracks())
        .await
        .expect("publish failed");

    // 100 subscribers
    let mut receivers = Vec::new();
    for _ in 0..100 {
        let (rx, _) = pm.subscribe("test-stream").await.expect("sub failed");
        receivers.push(rx);
    }

    // send one large frame
    let large_payload = Bytes::from(vec![42u8; 1_000_000]); // 1MB
    let unit = MediaUnit {
        pts: 90000,
        dts: None,
        track_id: 0,
        codec: CodecType::H264,
        keyframe: true,
        payload: large_payload,
    };
    sender.send(Arc::new(unit)).expect("send failed");

    // all 100 subscribers should get the same Arc (zero-copy)
    let mut arcs = Vec::new();
    for rx in &mut receivers {
        let received = rx.recv().await.expect("recv failed");
        assert_eq!(received.pts, 90000);
        assert_eq!(received.payload.len(), 1_000_000);
        arcs.push(received);
    }

    // verify they all point to the same allocation
    for i in 1..arcs.len() {
        assert!(Arc::ptr_eq(&arcs[0], &arcs[i]), "subscriber {i} got a different Arc");
    }
}

// ============================================================
// Config hot reload 통합
// ============================================================

#[tokio::test]
async fn config_hot_reload_path_manager() {
    let yaml1 = r#"
paths:
  cam-01:
    source: publisher
"#;
    let config1: MtrxConfig = serde_yaml::from_str(yaml1).expect("parse1 failed");
    let pm = PathManager::from_config(&config1);

    assert_eq!(pm.list_paths().await.len(), 1);

    // reload with new config
    let yaml2 = r#"
paths:
  cam-01:
    source: publisher
  cam-02:
    source: publisher
  cam-03:
    source: publisher
"#;
    let config2: MtrxConfig = serde_yaml::from_str(yaml2).expect("parse2 failed");
    pm.reload_config(&config2).await.expect("reload failed");

    assert_eq!(pm.list_paths().await.len(), 3);
}

// ============================================================
// Auth + PathManager 통합
// ============================================================

#[tokio::test]
async fn auth_integrated_publish_subscribe() {
    let yaml = r#"
auth:
  type: internal
  users:
    - username: camera
      password: cam-secret
      allowed_paths:
        - "cam-*"
      permissions:
        publish: true
        subscribe: false
    - username: viewer
      password: view-pass
      permissions:
        publish: false
        subscribe: true

paths:
  cam-01:
    source: publisher
"#;
    let config: MtrxConfig = serde_yaml::from_str(yaml).expect("parse failed");
    let pm = PathManager::from_config(&config);

    // camera can publish
    let sender = pm
        .publish_with_auth("cam-01", test_tracks(), "camera", "cam-secret")
        .await
        .expect("camera publish should succeed");

    // camera cannot subscribe
    let result = pm.subscribe_with_auth("cam-01", "camera", "cam-secret").await;
    assert!(result.is_err());

    // viewer can subscribe
    let (mut rx, _) = pm
        .subscribe_with_auth("cam-01", "viewer", "view-pass")
        .await
        .expect("viewer subscribe should succeed");

    // viewer cannot publish
    let result = pm
        .publish_with_auth("cam-01", test_tracks(), "viewer", "view-pass")
        .await;
    assert!(result.is_err());

    // data flow works
    sender
        .send(Arc::new(test_unit(0, true)))
        .expect("send failed");

    let received = rx.recv().await.expect("recv failed");
    assert_eq!(received.pts, 0);
}

// ============================================================
// Event bus -> API store 통합
// ============================================================

#[tokio::test]
async fn event_bus_to_api_store() {
    let (event_tx, _) = broadcast::channel::<AgentEvent>(256);

    let yaml = r#"
api:
  address: "0.0.0.0:0"
  enabled: true
paths: {}
"#;
    let config: MtrxConfig = serde_yaml::from_str(yaml).expect("parse failed");
    let pm = Arc::new(PathManager::from_config(&config));
    let registry: Arc<dyn PathRegistry> = pm;
    let metrics = Metrics::new();

    let api = mtrx_api::ApiServer::with_metrics(registry, event_tx.clone(), config, metrics);
    let state = api.build_state();

    // spawn the collector (listens to event_tx and stores in EventStore)
    mtrx_api::ApiServer::spawn_event_collector(&state);

    // send an event
    let event = AgentEvent {
        path: mtrx_core::PathId("cam-01".to_string()),
        timestamp_ms: 1234567890,
        event_type: "person_detected".to_string(),
        detections: vec![],
        action: ActionType::Log,
    };
    event_tx.send(event).expect("send event failed");

    // give collector time to process
    tokio::time::sleep(Duration::from_millis(100)).await;

    // verify stored
    let (events, _cursor) = state.event_store.list(None, 10).await;
    assert_eq!(events.len(), 1);
    assert_eq!(events[0].event.event_type, "person_detected");
}

// ============================================================
// Recording manager 통합
// ============================================================

#[tokio::test]
async fn recording_manager_lifecycle() {
    let yaml = r#"
paths:
  rec-cam:
    source: publisher
"#;
    let config: MtrxConfig = serde_yaml::from_str(yaml).expect("parse failed");
    let pm = Arc::new(PathManager::from_config(&config));
    let registry: Arc<dyn PathRegistry> = pm.clone();

    // publish
    let sender = pm
        .publish("rec-cam", test_tracks())
        .await
        .expect("publish failed");

    let rec_config = mtrx_record::manager::RecordingManagerConfig {
        base_dir: std::env::temp_dir().join("mtrx-test-recordings"),
        segment_duration: Duration::from_secs(2),
    };
    let metrics = Metrics::new();
    let rec_manager = mtrx_record::RecordingManager::with_metrics(
        registry,
        rec_config,
        metrics,
    );

    // start recording
    rec_manager
        .start_recording("rec-cam")
        .await
        .expect("start recording failed");

    let active = rec_manager.list_active().await;
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].path_name, "rec-cam");

    // send some frames
    for i in 0..10u64 {
        sender
            .send(Arc::new(test_unit(i * 3000, i == 0)))
            .expect("send failed");
    }

    tokio::time::sleep(Duration::from_millis(200)).await;

    // stop recording
    rec_manager
        .stop_recording("rec-cam")
        .await
        .expect("stop recording failed");

    let active = rec_manager.list_active().await;
    assert!(active.is_empty());

    // cleanup
    let _ = std::fs::remove_dir_all(std::env::temp_dir().join("mtrx-test-recordings"));
}

// ============================================================
// Rule engine complex condition 통합
// ============================================================

#[tokio::test]
async fn rule_engine_complex_conditions() {
    use mtrx_agent::rule_engine::{EvalContext, RuleEngine};
    use mtrx_core::contracts::{BoundingBox, Detection, RuleConfig};

    let rules = vec![
        RuleConfig {
            condition: "(label == 'fire' || label == 'smoke') && confidence > 0.7".to_string(),
            action: ActionType::Webhook {
                url: "http://alert.test/fire".to_string(),
                method: "POST".to_string(),
            },
            cooldown_sec: Some(60),
        },
        RuleConfig {
            condition: "label == 'person' && zone == 'restricted' && count > 2".to_string(),
            action: ActionType::RecordStart,
            cooldown_sec: None,
        },
        RuleConfig {
            condition: "no_detection_sec > 10".to_string(),
            action: ActionType::RecordStop,
            cooldown_sec: None,
        },
    ];

    let mut engine = RuleEngine::new(&rules).expect("rules should parse");

    // Test 1: fire detected -> webhook
    let detections = vec![Detection {
        label: "fire".to_string(),
        confidence: 0.85,
        bbox: BoundingBox { x: 0.3, y: 0.4, width: 0.2, height: 0.2 },
        zone: None,
    }];
    let ctx = EvalContext {
        detections: &detections,
        no_detection_elapsed_sec: 0.0,
    };
    let actions = engine.evaluate(&ctx);
    assert_eq!(actions.len(), 1);
    assert!(matches!(actions[0], ActionType::Webhook { .. }));

    // Test 2: 3 persons in restricted zone -> record start
    let detections: Vec<Detection> = (0..3)
        .map(|i| Detection {
            label: "person".to_string(),
            confidence: 0.9,
            bbox: BoundingBox {
                x: 0.1 * i as f32,
                y: 0.2,
                width: 0.08,
                height: 0.3,
            },
            zone: Some("restricted".to_string()),
        })
        .collect();
    let ctx = EvalContext {
        detections: &detections,
        no_detection_elapsed_sec: 0.0,
    };
    let actions = engine.evaluate(&ctx);
    assert_eq!(actions.len(), 1);
    assert!(matches!(actions[0], ActionType::RecordStart));

    // Test 3: no detection for > 10s -> record stop
    let ctx = EvalContext {
        detections: &[],
        no_detection_elapsed_sec: 15.0,
    };
    let actions = engine.evaluate(&ctx);
    assert_eq!(actions.len(), 1);
    assert!(matches!(actions[0], ActionType::RecordStop));
}

// ============================================================
// Metrics 통합
// ============================================================

#[test]
fn metrics_prometheus_exposition() {
    let metrics = Metrics::new();

    // simulate activity
    Metrics::inc(&metrics.streams_active);
    Metrics::inc(&metrics.streams_active);
    Metrics::add(&metrics.detections_total, 42);
    Metrics::inc(&metrics.webhooks_sent);
    Metrics::inc(&metrics.slack_sent);
    Metrics::inc(&metrics.recordings_active);

    let output = metrics.to_prometheus();

    assert!(output.contains("mtrx_streams_active 2"));
    assert!(output.contains("mtrx_detections_total 42"));
    assert!(output.contains("mtrx_webhooks_sent_total 1"));
    assert!(output.contains("mtrx_slack_sent_total 1"));
    assert!(output.contains("mtrx_recordings_active 1"));

    // all counters are present
    assert!(output.contains("# TYPE mtrx_streams_active gauge"));
    assert!(output.contains("# TYPE mtrx_detections_total counter"));
}

// ============================================================
// ActionDispatcher — 룰 매칭 결과에 따른 액션 실행
// ============================================================
// 지원 액션: Webhook, Slack, RecordStart/Stop, ExternalCommand, Log
// 모든 이벤트를 event_bus(broadcast)로 발행 → API/Dashboard에서 소비

use std::sync::Arc;
use std::time::SystemTime;
use tokio::sync::broadcast;

use crate::contracts::{ActionType, AgentEvent, Detection, PathId};
use mtrx_core::metrics::Metrics;

/// 액션 실행기
///
/// 룰 엔진이 트리거한 액션을 실행하고, 모든 이벤트를 event_bus로 발행한다.
pub struct ActionDispatcher {
    event_tx: broadcast::Sender<AgentEvent>,
    http_client: reqwest::Client,
    metrics: Option<Arc<Metrics>>,
}

impl ActionDispatcher {
    /// 새 ActionDispatcher 생성
    ///
    /// `event_tx`는 외부에서 subscribe하여 이벤트를 소비할 수 있다.
    pub fn new(event_tx: broadcast::Sender<AgentEvent>) -> Self {
        Self {
            event_tx,
            http_client: reqwest::Client::new(),
            metrics: None,
        }
    }

    /// 메트릭이 연동된 ActionDispatcher 생성
    pub fn with_metrics(
        event_tx: broadcast::Sender<AgentEvent>,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            event_tx,
            http_client: reqwest::Client::new(),
            metrics: Some(metrics),
        }
    }

    /// 액션을 실행하고 이벤트를 발행한다
    pub async fn dispatch(
        &self,
        path: &PathId,
        detections: &[Detection],
        action: &ActionType,
    ) {
        let event = self.build_event(path, detections, action);

        match action {
            ActionType::Log => {
                self.handle_log(&event);
            }
            ActionType::Webhook { url, method } => {
                self.handle_webhook(url, method, &event).await;
            }
            ActionType::Slack { channel, message } => {
                self.handle_slack(channel, message, &event).await;
            }
            ActionType::RecordStart => {
                tracing::info!(
                    path = %path.0,
                    "action: record start requested"
                );
            }
            ActionType::RecordStop => {
                tracing::info!(
                    path = %path.0,
                    "action: record stop requested"
                );
            }
            ActionType::ExternalCommand { cmd } => {
                self.handle_external_command(cmd, path).await;
            }
        }

        // 이벤트 발행 (subscriber가 없어도 에러 무시)
        let _ = self.event_tx.send(event);

        // 메트릭 업데이트
        if let Some(m) = &self.metrics {
            Metrics::inc(&m.events_dispatched);
        }
    }

    /// 이벤트 버스의 sender를 반환 (외부에서 subscribe용)
    pub fn event_sender(&self) -> &broadcast::Sender<AgentEvent> {
        &self.event_tx
    }

    fn build_event(
        &self,
        path: &PathId,
        detections: &[Detection],
        action: &ActionType,
    ) -> AgentEvent {
        let timestamp_ms = SystemTime::now()
            .duration_since(SystemTime::UNIX_EPOCH)
            .map(|d| d.as_millis() as u64)
            .unwrap_or(0);

        let event_type = build_event_type(detections);

        AgentEvent {
            path: path.clone(),
            timestamp_ms,
            event_type,
            detections: detections.to_vec(),
            action: action.clone(),
        }
    }

    fn handle_log(&self, event: &AgentEvent) {
        tracing::info!(
            path = %event.path.0,
            event_type = %event.event_type,
            detection_count = event.detections.len(),
            "agent event"
        );
    }

    async fn handle_webhook(&self, url: &str, method: &str, event: &AgentEvent) {
        let result = match method.to_uppercase().as_str() {
            "GET" => self.http_client.get(url).send().await,
            _ => self.http_client.post(url).json(event).send().await,
        };

        match result {
            Ok(response) => {
                if let Some(m) = &self.metrics {
                    Metrics::inc(&m.webhooks_sent);
                }
                tracing::info!(
                    url = url,
                    status = %response.status(),
                    "webhook dispatched"
                );
            }
            Err(e) => {
                if let Some(m) = &self.metrics {
                    Metrics::inc(&m.webhooks_failed);
                }
                tracing::error!(
                    url = url,
                    error = %e,
                    "webhook dispatch failed"
                );
            }
        }
    }

    /// Slack Incoming Webhook을 호출한다.
    ///
    /// `channel` 필드를 Slack Incoming Webhook URL로 사용한다.
    /// `message`는 템플릿으로, `{path}`, `{event_type}`, `{count}` 플레이스홀더를 지원한다.
    async fn handle_slack(&self, channel: &str, message: &str, event: &AgentEvent) {
        // 메시지 템플릿 치환
        let text = message
            .replace("{path}", &event.path.0)
            .replace("{event_type}", &event.event_type)
            .replace("{count}", &event.detections.len().to_string());

        // Slack Block Kit 형식 페이로드
        let payload = serde_json::json!({
            "text": &text,
            "blocks": [
                {
                    "type": "header",
                    "text": {
                        "type": "plain_text",
                        "text": format!("🔔 {}", event.event_type),
                    }
                },
                {
                    "type": "section",
                    "fields": [
                        {
                            "type": "mrkdwn",
                            "text": format!("*Path:*\n{}", event.path.0),
                        },
                        {
                            "type": "mrkdwn",
                            "text": format!("*Detections:*\n{}", event.detections.len()),
                        },
                    ]
                },
                {
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": format_detection_summary(&event.detections),
                    }
                },
                {
                    "type": "context",
                    "elements": [
                        {
                            "type": "mrkdwn",
                            "text": format!("Agentic MTRX | ts: {}", event.timestamp_ms),
                        }
                    ]
                }
            ]
        });

        let result = self.http_client
            .post(channel)
            .json(&payload)
            .send()
            .await;

        match result {
            Ok(response) if response.status().is_success() => {
                if let Some(m) = &self.metrics {
                    Metrics::inc(&m.slack_sent);
                }
                tracing::info!(
                    path = %event.path.0,
                    "slack notification sent"
                );
            }
            Ok(response) => {
                if let Some(m) = &self.metrics {
                    Metrics::inc(&m.slack_failed);
                }
                tracing::error!(
                    path = %event.path.0,
                    status = %response.status(),
                    "slack notification rejected"
                );
            }
            Err(e) => {
                if let Some(m) = &self.metrics {
                    Metrics::inc(&m.slack_failed);
                }
                tracing::error!(
                    path = %event.path.0,
                    error = %e,
                    "slack notification failed"
                );
            }
        }
    }

    /// Shell 메타문자 목록
    const SHELL_META_CHARS: &'static [char] = &['|', '&', ';', '$', '`', '(', ')', '{', '}', '<', '>', '!'];

    async fn handle_external_command(&self, cmd: &str, path: &PathId) {
        if let Some(m) = &self.metrics {
            Metrics::inc(&m.external_commands_run);
        }

        let cmd = cmd.trim();
        if cmd.is_empty() {
            tracing::error!(path = %path.0, "external command rejected: empty command");
            return;
        }

        // Shell 메타문자 차단
        if cmd.contains(Self::SHELL_META_CHARS) {
            tracing::error!(
                path = %path.0,
                cmd = cmd,
                "external command rejected: shell metacharacters detected"
            );
            return;
        }

        // sh -c 대신 직접 실행
        let parts: Vec<&str> = cmd.split_whitespace().collect();
        let (program, args) = match parts.split_first() {
            Some((p, a)) => (*p, a),
            None => {
                tracing::error!(path = %path.0, "external command rejected: could not parse");
                return;
            }
        };

        match tokio::process::Command::new(program)
            .args(args)
            .output()
            .await
        {
            Ok(output) => {
                if output.status.success() {
                    tracing::info!(
                        path = %path.0,
                        cmd = cmd,
                        "external command succeeded"
                    );
                } else {
                    let stderr = String::from_utf8_lossy(&output.stderr);
                    tracing::error!(
                        path = %path.0,
                        cmd = cmd,
                        stderr = %stderr,
                        "external command failed"
                    );
                }
            }
            Err(e) => {
                tracing::error!(
                    path = %path.0,
                    cmd = cmd,
                    error = %e,
                    "external command spawn failed"
                );
            }
        }
    }
}

/// Detection 목록을 Slack markdown으로 포맷
fn format_detection_summary(detections: &[Detection]) -> String {
    if detections.is_empty() {
        return "No objects detected".to_string();
    }

    let mut summary = String::from("*Detected objects:*\n");
    for (i, det) in detections.iter().take(5).enumerate() {
        summary.push_str(&format!(
            "{}. `{}` (conf: {:.1}%)",
            i + 1,
            det.label,
            det.confidence * 100.0,
        ));
        if let Some(zone) = &det.zone {
            summary.push_str(&format!(" in zone `{zone}`"));
        }
        summary.push('\n');
    }

    if detections.len() > 5 {
        summary.push_str(&format!("_...and {} more_\n", detections.len() - 5));
    }

    summary
}

/// Detection 목록에서 이벤트 타입 문자열 생성
fn build_event_type(detections: &[Detection]) -> String {
    if detections.is_empty() {
        return "no_detection".to_string();
    }

    let mut labels: Vec<&str> = detections.iter().map(|d| d.label.as_str()).collect();
    labels.sort_unstable();
    labels.dedup();

    if labels.len() == 1 {
        format!("{}_detected", labels[0])
    } else {
        "multiple_detected".to_string()
    }
}

/// 이벤트 버스 생성 (broadcast channel)
pub fn new_event_bus() -> (broadcast::Sender<AgentEvent>, broadcast::Receiver<AgentEvent>) {
    broadcast::channel(256)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::contracts::BoundingBox;

    fn test_detection(label: &str) -> Detection {
        Detection {
            label: label.to_string(),
            confidence: 0.9,
            bbox: BoundingBox {
                x: 0.2,
                y: 0.3,
                width: 0.15,
                height: 0.4,
            },
            zone: None,
        }
    }

    #[test]
    fn event_type_single_label() {
        let detections = vec![test_detection("person")];
        assert_eq!(build_event_type(&detections), "person_detected");
    }

    #[test]
    fn event_type_multiple_labels() {
        let detections = vec![test_detection("person"), test_detection("car")];
        assert_eq!(build_event_type(&detections), "multiple_detected");
    }

    #[test]
    fn event_type_no_detections() {
        let detections: Vec<Detection> = vec![];
        assert_eq!(build_event_type(&detections), "no_detection");
    }

    #[test]
    fn event_type_duplicate_labels() {
        let detections = vec![
            test_detection("person"),
            test_detection("person"),
        ];
        assert_eq!(build_event_type(&detections), "person_detected");
    }

    #[tokio::test]
    async fn dispatcher_log_action_publishes_event() {
        let (tx, mut rx) = new_event_bus();
        let dispatcher = ActionDispatcher::new(tx);
        let path = PathId("cam-01".to_string());
        let detections = vec![test_detection("person")];

        dispatcher.dispatch(&path, &detections, &ActionType::Log).await;

        let event = rx.try_recv();
        assert!(event.is_ok());
        let event = event.expect("should receive event");
        assert_eq!(event.path.0, "cam-01");
        assert_eq!(event.event_type, "person_detected");
        assert_eq!(event.detections.len(), 1);
    }

    #[tokio::test]
    async fn dispatcher_event_bus_accessible() {
        let (tx, _rx) = new_event_bus();
        let dispatcher = ActionDispatcher::new(tx);
        let mut sub = dispatcher.event_sender().subscribe();

        let path = PathId("cam-02".to_string());
        dispatcher.dispatch(&path, &[], &ActionType::Log).await;

        let event = sub.try_recv();
        assert!(event.is_ok());
    }
}

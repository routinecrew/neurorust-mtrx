// ============================================================
// Metrics — lock-free 시스템 메트릭
// ============================================================
// AtomicU64 기반 카운터로 lock 없이 실시간 메트릭을 수집한다.
// Arc<Metrics>를 컴포넌트 간에 공유하여 사용.
// Prometheus exposition format 내보내기를 지원한다.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use dashmap::DashMap;

/// Per-path streaming metrics
pub struct PathMetrics {
    /// Total bytes received (published)
    pub bytes_in: AtomicU64,
    /// Total bytes sent (subscribed)
    pub bytes_out: AtomicU64,
    /// Current number of active readers
    pub readers: AtomicU64,
    /// Last frame latency in microseconds
    pub latency_us: AtomicU64,
}

impl PathMetrics {
    /// Create a new PathMetrics instance with all counters at zero
    pub fn new() -> Self {
        Self {
            bytes_in: AtomicU64::new(0),
            bytes_out: AtomicU64::new(0),
            readers: AtomicU64::new(0),
            latency_us: AtomicU64::new(0),
        }
    }

    /// Add to the bytes-in counter
    pub fn add_bytes_in(&self, bytes: u64) {
        self.bytes_in.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Add to the bytes-out counter
    pub fn add_bytes_out(&self, bytes: u64) {
        self.bytes_out.fetch_add(bytes, Ordering::Relaxed);
    }

    /// Increment the active readers count
    pub fn inc_readers(&self) {
        self.readers.fetch_add(1, Ordering::Relaxed);
    }

    /// Decrement the active readers count
    pub fn dec_readers(&self) {
        self.readers.fetch_sub(1, Ordering::Relaxed);
    }

    /// Set the last frame latency in microseconds
    pub fn set_latency(&self, us: u64) {
        self.latency_us.store(us, Ordering::Relaxed);
    }
}

impl Default for PathMetrics {
    fn default() -> Self {
        Self::new()
    }
}

/// Histogram with pre-defined buckets
pub struct HistogramBuckets {
    /// Bucket boundaries (upper bound, exclusive)
    pub boundaries: Vec<f64>,
    /// Count per bucket
    pub counts: Vec<AtomicU64>,
    /// Sum of all observed values (stored as f64 bits)
    pub sum: AtomicU64,
    /// Total number of observations
    pub total: AtomicU64,
}

impl HistogramBuckets {
    /// Create a histogram with the given bucket boundaries
    pub fn new(boundaries: Vec<f64>) -> Self {
        let len = boundaries.len() + 1; // +1 for +Inf bucket
        let counts = (0..len).map(|_| AtomicU64::new(0)).collect();
        Self {
            boundaries,
            counts,
            sum: AtomicU64::new(0),
            total: AtomicU64::new(0),
        }
    }

    /// Record an observation
    pub fn observe(&self, value: f64) {
        self.total.fetch_add(1, Ordering::Relaxed);
        self.sum.fetch_add(value.to_bits(), Ordering::Relaxed);

        for (i, boundary) in self.boundaries.iter().enumerate() {
            if value <= *boundary {
                self.counts[i].fetch_add(1, Ordering::Relaxed);
                return;
            }
        }
        // Falls into +Inf bucket
        if let Some(last) = self.counts.last() {
            last.fetch_add(1, Ordering::Relaxed);
        }
    }
}

/// 시스템 전체 메트릭 카운터 (lock-free)
///
/// `Arc<Metrics>`로 감싸서 AgentTap, ActionDispatcher, API 등에서 공유한다.
pub struct Metrics {
    /// 현재 활성 스트림 수
    pub streams_active: AtomicU64,
    /// 총 감지된 객체 수
    pub detections_total: AtomicU64,
    /// 발행된 이벤트 총 수
    pub events_dispatched: AtomicU64,
    /// 웹훅 성공 횟수
    pub webhooks_sent: AtomicU64,
    /// 웹훅 실패 횟수
    pub webhooks_failed: AtomicU64,
    /// Slack 알림 전송 횟수
    pub slack_sent: AtomicU64,
    /// Slack 알림 실패 횟수
    pub slack_failed: AtomicU64,
    /// 외부 명령 실행 횟수
    pub external_commands_run: AtomicU64,
    /// 감지 에러 수
    pub detection_errors: AtomicU64,
    /// 처리된 프레임 총 수
    pub frames_processed: AtomicU64,
    /// 활성 녹화 세션 수
    pub recordings_active: AtomicU64,
    /// Per-path metrics (lock-free concurrent map)
    pub path_metrics: DashMap<String, Arc<PathMetrics>>,
}

impl Default for Metrics {
    fn default() -> Self {
        Self {
            streams_active: AtomicU64::new(0),
            detections_total: AtomicU64::new(0),
            events_dispatched: AtomicU64::new(0),
            webhooks_sent: AtomicU64::new(0),
            webhooks_failed: AtomicU64::new(0),
            slack_sent: AtomicU64::new(0),
            slack_failed: AtomicU64::new(0),
            external_commands_run: AtomicU64::new(0),
            detection_errors: AtomicU64::new(0),
            frames_processed: AtomicU64::new(0),
            recordings_active: AtomicU64::new(0),
            path_metrics: DashMap::new(),
        }
    }
}

impl std::fmt::Debug for Metrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Metrics")
            .field("streams_active", &self.streams_active.load(Ordering::Relaxed))
            .field("detections_total", &self.detections_total.load(Ordering::Relaxed))
            .field("path_metrics_count", &self.path_metrics.len())
            .finish()
    }
}

impl Metrics {
    /// 새 Metrics 인스턴스 생성 (Arc로 감싸서 반환)
    pub fn new() -> Arc<Self> {
        Arc::new(Self::default())
    }

    /// Get or create per-path metrics for the given path
    pub fn get_path_metrics(&self, path: &str) -> Arc<PathMetrics> {
        self.path_metrics
            .entry(path.to_string())
            .or_insert_with(|| Arc::new(PathMetrics::new()))
            .value()
            .clone()
    }

    /// 카운터 1 증가
    pub fn inc(counter: &AtomicU64) {
        counter.fetch_add(1, Ordering::Relaxed);
    }

    /// 카운터 1 감소
    pub fn dec(counter: &AtomicU64) {
        counter.fetch_sub(1, Ordering::Relaxed);
    }

    /// 카운터 n만큼 증가
    pub fn add(counter: &AtomicU64, n: u64) {
        counter.fetch_add(n, Ordering::Relaxed);
    }

    /// 카운터 현재 값 읽기
    pub fn get(counter: &AtomicU64) -> u64 {
        counter.load(Ordering::Relaxed)
    }

    /// Prometheus exposition format으로 내보내기
    ///
    /// ```text
    /// # HELP mtrx_streams_active Number of active streams
    /// # TYPE mtrx_streams_active gauge
    /// mtrx_streams_active 3
    /// ```
    pub fn to_prometheus(&self) -> String {
        let mut buf = String::with_capacity(2048);

        write_gauge(
            &mut buf,
            "mtrx_streams_active",
            "Number of active streams",
            &self.streams_active,
        );
        write_counter(
            &mut buf,
            "mtrx_detections_total",
            "Total object detections across all paths",
            &self.detections_total,
        );
        write_counter(
            &mut buf,
            "mtrx_events_dispatched_total",
            "Total events dispatched by rule engine",
            &self.events_dispatched,
        );
        write_counter(
            &mut buf,
            "mtrx_webhooks_sent_total",
            "Total webhooks sent successfully",
            &self.webhooks_sent,
        );
        write_counter(
            &mut buf,
            "mtrx_webhooks_failed_total",
            "Total webhook send failures",
            &self.webhooks_failed,
        );
        write_counter(
            &mut buf,
            "mtrx_slack_sent_total",
            "Total Slack notifications sent",
            &self.slack_sent,
        );
        write_counter(
            &mut buf,
            "mtrx_slack_failed_total",
            "Total Slack notification failures",
            &self.slack_failed,
        );
        write_counter(
            &mut buf,
            "mtrx_external_commands_total",
            "Total external commands executed",
            &self.external_commands_run,
        );
        write_counter(
            &mut buf,
            "mtrx_detection_errors_total",
            "Total detection processing errors",
            &self.detection_errors,
        );
        write_counter(
            &mut buf,
            "mtrx_frames_processed_total",
            "Total frames processed by agent tap",
            &self.frames_processed,
        );
        write_gauge(
            &mut buf,
            "mtrx_recordings_active",
            "Number of active recording sessions",
            &self.recordings_active,
        );

        buf
    }
}

fn write_counter(buf: &mut String, name: &str, help: &str, counter: &AtomicU64) {
    use std::fmt::Write;
    let _ = writeln!(buf, "# HELP {name} {help}");
    let _ = writeln!(buf, "# TYPE {name} counter");
    let _ = writeln!(buf, "{name} {}", counter.load(Ordering::Relaxed));
}

fn write_gauge(buf: &mut String, name: &str, help: &str, gauge: &AtomicU64) {
    use std::fmt::Write;
    let _ = writeln!(buf, "# HELP {name} {help}");
    let _ = writeln!(buf, "# TYPE {name} gauge");
    let _ = writeln!(buf, "{name} {}", gauge.load(Ordering::Relaxed));
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_metrics_inc_dec() {
        let m = Metrics::new();
        Metrics::inc(&m.streams_active);
        Metrics::inc(&m.streams_active);
        assert_eq!(Metrics::get(&m.streams_active), 2);

        Metrics::dec(&m.streams_active);
        assert_eq!(Metrics::get(&m.streams_active), 1);
    }

    #[test]
    fn test_metrics_add() {
        let m = Metrics::new();
        Metrics::add(&m.detections_total, 5);
        Metrics::add(&m.detections_total, 3);
        assert_eq!(Metrics::get(&m.detections_total), 8);
    }

    #[test]
    fn test_prometheus_format() {
        let m = Metrics::new();
        Metrics::inc(&m.streams_active);
        Metrics::add(&m.detections_total, 42);
        Metrics::inc(&m.webhooks_sent);

        let output = m.to_prometheus();

        assert!(output.contains("# HELP mtrx_streams_active"));
        assert!(output.contains("# TYPE mtrx_streams_active gauge"));
        assert!(output.contains("mtrx_streams_active 1"));
        assert!(output.contains("mtrx_detections_total 42"));
        assert!(output.contains("mtrx_webhooks_sent_total 1"));
    }

    #[test]
    fn test_prometheus_format_zero_values() {
        let m = Metrics::new();
        let output = m.to_prometheus();

        assert!(output.contains("mtrx_streams_active 0"));
        assert!(output.contains("mtrx_detections_total 0"));
    }

    #[test]
    fn test_default_all_zero() {
        let m = Metrics::new();
        assert_eq!(Metrics::get(&m.streams_active), 0);
        assert_eq!(Metrics::get(&m.detections_total), 0);
        assert_eq!(Metrics::get(&m.events_dispatched), 0);
        assert_eq!(Metrics::get(&m.webhooks_sent), 0);
        assert_eq!(Metrics::get(&m.webhooks_failed), 0);
        assert_eq!(Metrics::get(&m.slack_sent), 0);
        assert_eq!(Metrics::get(&m.external_commands_run), 0);
    }
}

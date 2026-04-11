// ============================================================
// RecordingManager — 녹화 세션 관리
// ============================================================
// 경로별로 녹화 세션을 시작/중지하고 상태를 추적한다.
// AI 에이전트의 RecordStart/RecordStop 액션과 연동하여
// 이벤트 기반 자동 녹화를 제어한다.

use std::collections::HashMap;
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, Result};
use tokio::sync::RwLock;

use mtrx_core::contracts::PathRegistry;
use mtrx_core::metrics::Metrics;

use crate::segment::SegmentInfo;
use crate::session::{RecordingSession, SessionConfig, SessionResult};

/// 녹화 관리자
///
/// 경로별 녹화 세션을 관리하고, 녹화 이력을 보관한다.
pub struct RecordingManager {
    inner: RwLock<Inner>,
    registry: Arc<dyn PathRegistry>,
    config: RecordingManagerConfig,
    metrics: Option<Arc<Metrics>>,
}

/// 녹화 관리자 설정
#[derive(Clone, Debug)]
pub struct RecordingManagerConfig {
    /// 녹화 파일 저장 기본 디렉토리
    pub base_dir: PathBuf,
    /// 세그먼트 최대 지속 시간
    pub segment_duration: Duration,
}

impl Default for RecordingManagerConfig {
    fn default() -> Self {
        Self {
            base_dir: PathBuf::from("./recordings"),
            segment_duration: Duration::from_secs(300),
        }
    }
}

struct Inner {
    /// 활성 녹화 세션 (경로 → 종료 시그널)
    active: HashMap<String, ActiveSession>,
    /// 완료된 녹화 이력
    history: Vec<RecordingRecord>,
}

struct ActiveSession {
    stop_tx: tokio::sync::oneshot::Sender<()>,
    #[allow(dead_code)]
    handle: tokio::task::JoinHandle<Result<SessionResult>>,
}

/// 녹화 이력 레코드
#[derive(Clone, Debug, serde::Serialize)]
pub struct RecordingRecord {
    /// 경로명
    pub path_name: String,
    /// 녹화 시작 시각
    pub started_at: chrono::DateTime<chrono::Utc>,
    /// 녹화 종료 시각
    pub ended_at: chrono::DateTime<chrono::Utc>,
    /// 세그먼트 목록
    pub segments: Vec<SegmentInfo>,
    /// 총 기록 바이트
    pub total_bytes: u64,
    /// 총 기록 프레임
    pub total_frames: u64,
}

/// 녹화 상태 정보
#[derive(Clone, Debug, serde::Serialize)]
pub struct RecordingStatus {
    /// 경로명
    pub path_name: String,
    /// 녹화 중 여부
    pub recording: bool,
}

impl RecordingManager {
    /// 새 RecordingManager 생성
    pub fn new(
        registry: Arc<dyn PathRegistry>,
        config: RecordingManagerConfig,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(Inner {
                active: HashMap::new(),
                history: Vec::new(),
            }),
            registry,
            config,
            metrics: None,
        })
    }

    /// 메트릭이 연동된 RecordingManager 생성
    pub fn with_metrics(
        registry: Arc<dyn PathRegistry>,
        config: RecordingManagerConfig,
        metrics: Arc<Metrics>,
    ) -> Arc<Self> {
        Arc::new(Self {
            inner: RwLock::new(Inner {
                active: HashMap::new(),
                history: Vec::new(),
            }),
            registry,
            config,
            metrics: Some(metrics),
        })
    }

    /// 경로의 녹화를 시작한다.
    ///
    /// 이미 녹화 중이면 에러를 반환한다.
    pub async fn start_recording(self: &Arc<Self>, path_name: &str) -> Result<()> {
        let mut inner = self.inner.write().await;

        if inner.active.contains_key(path_name) {
            bail!("recording already active for path: {path_name}");
        }

        // 스트림 구독
        let (receiver, _tracks) = self.registry.subscribe(path_name).await?;

        let session_config = SessionConfig {
            base_dir: self.config.base_dir.clone(),
            segment_duration: self.config.segment_duration,
            video_only: true,
        };

        let session = match &self.metrics {
            Some(m) => RecordingSession::with_metrics(
                path_name,
                session_config,
                receiver,
                m.clone(),
            ),
            None => RecordingSession::new(path_name, session_config, receiver),
        };

        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();
        let path_name_owned = path_name.to_string();
        let manager = self.clone();

        let handle = tokio::spawn(async move {
            let result = session.run(stop_rx).await;

            // 세션 완료 시 이력에 기록
            if let Ok(ref session_result) = result {
                let mut inner = manager.inner.write().await;
                inner.active.remove(&path_name_owned);

                let total_bytes: u64 = session_result
                    .segments
                    .iter()
                    .map(|s| s.bytes_written)
                    .sum();
                let total_frames: u64 = session_result
                    .segments
                    .iter()
                    .map(|s| s.frames_written)
                    .sum();

                let started_at = session_result
                    .segments
                    .first()
                    .map(|s| s.started_at)
                    .unwrap_or_else(chrono::Utc::now);

                inner.history.push(RecordingRecord {
                    path_name: path_name_owned,
                    started_at,
                    ended_at: chrono::Utc::now(),
                    segments: session_result.segments.clone(),
                    total_bytes,
                    total_frames,
                });
            }

            result
        });

        inner.active.insert(path_name.to_string(), ActiveSession {
            stop_tx,
            handle,
        });

        tracing::info!(path = %path_name, "recording started");
        Ok(())
    }

    /// 경로의 녹화를 중지한다.
    pub async fn stop_recording(&self, path_name: &str) -> Result<()> {
        let mut inner = self.inner.write().await;

        let session = inner.active.remove(path_name);
        match session {
            Some(s) => {
                // 종료 시그널 전송 (이미 닫혀있으면 무시)
                let _ = s.stop_tx.send(());
                // JoinHandle은 자체적으로 이력에 기록하므로 여기서 await하지 않음
                tracing::info!(path = %path_name, "recording stop requested");
                Ok(())
            }
            None => {
                bail!("no active recording for path: {path_name}");
            }
        }
    }

    /// 경로가 현재 녹화 중인지 확인
    pub async fn is_recording(&self, path_name: &str) -> bool {
        let inner = self.inner.read().await;
        inner.active.contains_key(path_name)
    }

    /// 모든 활성 녹화 상태 조회
    pub async fn list_active(&self) -> Vec<RecordingStatus> {
        let inner = self.inner.read().await;
        inner
            .active
            .keys()
            .map(|name| RecordingStatus {
                path_name: name.clone(),
                recording: true,
            })
            .collect()
    }

    /// 녹화 이력 조회 (최신순)
    pub async fn list_history(&self, limit: usize) -> Vec<RecordingRecord> {
        let inner = self.inner.read().await;
        inner
            .history
            .iter()
            .rev()
            .take(limit)
            .cloned()
            .collect()
    }

    /// 모든 활성 녹화를 중지한다 (graceful shutdown용)
    pub async fn stop_all(&self) {
        let mut inner = self.inner.write().await;
        let active: Vec<String> = inner.active.keys().cloned().collect();

        for path_name in active {
            if let Some(session) = inner.active.remove(&path_name) {
                let _ = session.stop_tx.send(());
                tracing::info!(path = %path_name, "recording stopped (shutdown)");
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use mtrx_core::contracts::*;
    use std::sync::Arc;
    use tempfile::TempDir;

    /// 테스트용 PathRegistry mock
    struct TestRegistry {
        bus: tokio::sync::RwLock<Option<StreamSender>>,
    }

    impl TestRegistry {
        fn new() -> (Arc<Self>, StreamSender) {
            let (tx, _rx) = new_stream_bus();
            let reg = Arc::new(Self {
                bus: tokio::sync::RwLock::new(Some(tx.clone())),
            });
            (reg, tx)
        }
    }

    #[async_trait::async_trait]
    impl PathRegistry for TestRegistry {
        async fn publish(&self, _path: &str, _tracks: Vec<TrackInfo>) -> anyhow::Result<StreamSender> {
            bail!("not needed for test");
        }

        async fn subscribe(&self, _path: &str) -> anyhow::Result<(StreamReceiver, Vec<TrackInfo>)> {
            let bus = self.bus.read().await;
            match bus.as_ref() {
                Some(tx) => {
                    let tracks = vec![TrackInfo {
                        track_id: 0,
                        codec: CodecType::H264,
                        clock_rate: 90000,
                        width: Some(1920),
                        height: Some(1080),
                        sample_rate: None,
                        channels: None,
                        extra_data: None,
                    }];
                    Ok((tx.subscribe(), tracks))
                }
                None => bail!("no stream"),
            }
        }

        async fn unpublish(&self, _path: &str) -> anyhow::Result<()> {
            Ok(())
        }

        async fn list_paths(&self) -> Vec<PathId> {
            vec![PathId("test-cam".to_string())]
        }
    }

    #[tokio::test]
    async fn test_manager_start_stop() {
        let tmp = TempDir::new().expect("tempdir");
        let (registry, tx) = TestRegistry::new();

        let config = RecordingManagerConfig {
            base_dir: tmp.path().to_path_buf(),
            segment_duration: Duration::from_secs(300),
        };

        let manager = RecordingManager::new(registry, config);

        // 녹화 시작
        manager.start_recording("test-cam").await.expect("start");
        assert!(manager.is_recording("test-cam").await);

        // 프레임 전송
        let unit = Arc::new(MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe: true,
            payload: Bytes::from(vec![0x67, 0x42, 0x00]),
        });
        tx.send(unit).expect("send");
        tokio::time::sleep(Duration::from_millis(50)).await;

        // 녹화 중지
        manager.stop_recording("test-cam").await.expect("stop");
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert!(!manager.is_recording("test-cam").await);
    }

    #[tokio::test]
    async fn test_manager_duplicate_recording() {
        let tmp = TempDir::new().expect("tempdir");
        let (registry, _tx) = TestRegistry::new();

        let config = RecordingManagerConfig {
            base_dir: tmp.path().to_path_buf(),
            ..RecordingManagerConfig::default()
        };

        let manager = RecordingManager::new(registry, config);

        manager.start_recording("cam-01").await.expect("first start");
        let result = manager.start_recording("cam-01").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_manager_stop_nonexistent() {
        let tmp = TempDir::new().expect("tempdir");
        let (registry, _tx) = TestRegistry::new();

        let config = RecordingManagerConfig {
            base_dir: tmp.path().to_path_buf(),
            ..RecordingManagerConfig::default()
        };

        let manager = RecordingManager::new(registry, config);

        let result = manager.stop_recording("nonexistent").await;
        assert!(result.is_err());
    }

    #[tokio::test]
    async fn test_manager_list_active() {
        let tmp = TempDir::new().expect("tempdir");
        let (registry, _tx) = TestRegistry::new();

        let config = RecordingManagerConfig {
            base_dir: tmp.path().to_path_buf(),
            ..RecordingManagerConfig::default()
        };

        let manager = RecordingManager::new(registry, config);

        assert!(manager.list_active().await.is_empty());

        manager.start_recording("cam-01").await.expect("start");
        let active = manager.list_active().await;
        assert_eq!(active.len(), 1);
        assert_eq!(active[0].path_name, "cam-01");
    }
}

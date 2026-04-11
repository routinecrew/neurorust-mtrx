// ============================================================
// RecordingSession — 스트림 구독 → 파일 기록
// ============================================================
// broadcast 채널에서 MediaUnit을 수신하여 SegmentWriter로 기록한다.
// 설정된 세그먼트 기간이 지나면 자동으로 새 세그먼트를 생성한다.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use anyhow::Result;
use tokio::sync::broadcast;

use mtrx_core::contracts::StreamReceiver;
use mtrx_core::metrics::Metrics;

use crate::segment::{SegmentInfo, SegmentWriter};

/// 녹화 세션 설정
#[derive(Clone, Debug)]
pub struct SessionConfig {
    /// 녹화 파일 저장 기본 디렉토리
    pub base_dir: PathBuf,
    /// 세그먼트 최대 지속 시간 (기본 5분)
    pub segment_duration: Duration,
    /// 비디오만 녹화할지 (기본 true)
    pub video_only: bool,
}

impl Default for SessionConfig {
    fn default() -> Self {
        Self {
            base_dir: PathBuf::from("./recordings"),
            segment_duration: Duration::from_secs(300),
            video_only: true,
        }
    }
}

/// 녹화 세션 결과
#[derive(Debug)]
pub struct SessionResult {
    /// 녹화 경로명
    pub path_name: String,
    /// 완료된 세그먼트 목록
    pub segments: Vec<SegmentInfo>,
    /// 종료 이유
    pub reason: StopReason,
}

/// 세션 종료 이유
#[derive(Debug)]
pub enum StopReason {
    /// 외부 요청에 의한 종료
    Requested,
    /// 스트림 종료
    StreamClosed,
    /// 에러 발생
    Error(String),
}

/// 스트림을 녹화하는 세션
///
/// 하나의 스트림 경로에 대한 녹화를 담당한다.
pub struct RecordingSession {
    path_name: String,
    config: SessionConfig,
    receiver: StreamReceiver,
    metrics: Option<Arc<Metrics>>,
}

impl RecordingSession {
    /// 새 녹화 세션 생성
    pub fn new(
        path_name: &str,
        config: SessionConfig,
        receiver: StreamReceiver,
    ) -> Self {
        Self {
            path_name: path_name.to_string(),
            config,
            receiver,
            metrics: None,
        }
    }

    /// 메트릭이 연동된 세션 생성
    pub fn with_metrics(
        path_name: &str,
        config: SessionConfig,
        receiver: StreamReceiver,
        metrics: Arc<Metrics>,
    ) -> Self {
        Self {
            path_name: path_name.to_string(),
            config,
            receiver,
            metrics: Some(metrics),
        }
    }

    /// 녹화 실행 — cancel token이 호출될 때까지 녹화한다.
    ///
    /// `stop_rx`가 신호를 받으면 녹화를 중지하고 결과를 반환한다.
    pub async fn run(
        mut self,
        mut stop_rx: tokio::sync::oneshot::Receiver<()>,
    ) -> Result<SessionResult> {
        let path_dir = self.config.base_dir.join(sanitize(&self.path_name));
        let mut segments: Vec<SegmentInfo> = Vec::new();
        let mut current_writer: Option<SegmentWriter> = None;

        if let Some(m) = &self.metrics {
            Metrics::inc(&m.recordings_active);
        }

        tracing::info!(
            path = %self.path_name,
            dir = %path_dir.display(),
            segment_duration_sec = self.config.segment_duration.as_secs(),
            "recording session started"
        );

        let reason = loop {
            tokio::select! {
                _ = &mut stop_rx => {
                    tracing::info!(path = %self.path_name, "recording stop requested");
                    break StopReason::Requested;
                }
                result = self.receiver.recv() => {
                    match result {
                        Ok(unit) => {
                            // 비디오만 녹화 (설정에 따라)
                            if self.config.video_only && unit.track_id != 0 {
                                continue;
                            }

                            // 세그먼트 라이터 관리
                            let writer = match &mut current_writer {
                                Some(w) => {
                                    // 세그먼트 기간 초과 시 새 세그먼트 생성
                                    let elapsed = w.started_at()
                                        .signed_duration_since(chrono::Utc::now())
                                        .abs();
                                    if elapsed.to_std().unwrap_or_default() >= self.config.segment_duration {
                                        // 기존 세그먼트 마무리
                                        let old = current_writer.take().expect("checked Some");
                                        match old.finish().await {
                                            Ok(info) => segments.push(info),
                                            Err(e) => {
                                                tracing::error!(error = %e, "segment finish failed");
                                            }
                                        }
                                        // 새 세그먼트 생성
                                        match SegmentWriter::create(&path_dir, &self.path_name, unit.codec.clone()).await {
                                            Ok(w) => {
                                                current_writer = Some(w);
                                                current_writer.as_mut().expect("just created")
                                            }
                                            Err(e) => {
                                                tracing::error!(error = %e, "failed to create new segment");
                                                break StopReason::Error(e.to_string());
                                            }
                                        }
                                    } else {
                                        w
                                    }
                                }
                                None => {
                                    // 첫 세그먼트 생성
                                    match SegmentWriter::create(&path_dir, &self.path_name, unit.codec.clone()).await {
                                        Ok(w) => {
                                            current_writer = Some(w);
                                            current_writer.as_mut().expect("just created")
                                        }
                                        Err(e) => {
                                            tracing::error!(error = %e, "failed to create segment");
                                            break StopReason::Error(e.to_string());
                                        }
                                    }
                                }
                            };

                            // 프레임 기록
                            if let Err(e) = writer.write_frame(&unit.payload, unit.keyframe).await {
                                tracing::error!(
                                    path = %self.path_name,
                                    error = %e,
                                    "frame write failed"
                                );
                            }
                        }
                        Err(broadcast::error::RecvError::Closed) => {
                            tracing::info!(path = %self.path_name, "stream closed, stopping recording");
                            break StopReason::StreamClosed;
                        }
                        Err(broadcast::error::RecvError::Lagged(n)) => {
                            tracing::warn!(
                                path = %self.path_name,
                                skipped = n,
                                "recording lagged, frames dropped"
                            );
                        }
                    }
                }
            }
        };

        // 마지막 세그먼트 마무리
        if let Some(writer) = current_writer {
            match writer.finish().await {
                Ok(info) => segments.push(info),
                Err(e) => {
                    tracing::error!(error = %e, "final segment finish failed");
                }
            }
        }

        if let Some(m) = &self.metrics {
            Metrics::dec(&m.recordings_active);
        }

        tracing::info!(
            path = %self.path_name,
            segments = segments.len(),
            "recording session finished"
        );

        Ok(SessionResult {
            path_name: self.path_name,
            segments,
            reason,
        })
    }
}

fn sanitize(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use bytes::Bytes;
    use mtrx_core::contracts::{new_stream_bus, CodecType, MediaUnit};
    use tempfile::TempDir;
    use std::sync::Arc;

    fn make_video_unit(payload: &[u8], keyframe: bool) -> Arc<MediaUnit> {
        Arc::new(MediaUnit {
            pts: 0,
            dts: None,
            track_id: 0,
            codec: CodecType::H264,
            keyframe,
            payload: Bytes::copy_from_slice(payload),
        })
    }

    #[tokio::test]
    async fn test_session_records_frames() {
        let tmp = TempDir::new().expect("tempdir");
        let (tx, rx) = new_stream_bus();

        let config = SessionConfig {
            base_dir: tmp.path().to_path_buf(),
            segment_duration: Duration::from_secs(300),
            video_only: true,
        };

        let session = RecordingSession::new("cam-01", config, rx);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();

        let handle = tokio::spawn(async move {
            session.run(stop_rx).await
        });

        // 프레임 전송
        tx.send(make_video_unit(&[0x67, 0x42, 0x00], true)).expect("send");
        tx.send(make_video_unit(&[0x41, 0x9A], false)).expect("send");
        tx.send(make_video_unit(&[0x41, 0x9B], false)).expect("send");

        // 약간의 지연 후 종료
        tokio::time::sleep(Duration::from_millis(50)).await;
        stop_tx.send(()).expect("stop");

        let result = handle.await.expect("join").expect("session");
        assert_eq!(result.path_name, "cam-01");
        assert_eq!(result.segments.len(), 1);
        assert_eq!(result.segments[0].frames_written, 3);
        assert!(matches!(result.reason, StopReason::Requested));
    }

    #[tokio::test]
    async fn test_session_stream_close() {
        let tmp = TempDir::new().expect("tempdir");
        let (tx, rx) = new_stream_bus();

        let config = SessionConfig {
            base_dir: tmp.path().to_path_buf(),
            ..SessionConfig::default()
        };

        let session = RecordingSession::new("cam-02", config, rx);
        let (_stop_tx, stop_rx) = tokio::sync::oneshot::channel();

        let handle = tokio::spawn(async move {
            session.run(stop_rx).await
        });

        // 프레임 하나 전송 후 채널 닫기
        tx.send(make_video_unit(&[0x65, 0x88], true)).expect("send");
        tokio::time::sleep(Duration::from_millis(10)).await;
        drop(tx);

        let result = handle.await.expect("join").expect("session");
        assert!(matches!(result.reason, StopReason::StreamClosed));
    }

    #[tokio::test]
    async fn test_session_audio_filtered() {
        let tmp = TempDir::new().expect("tempdir");
        let (tx, rx) = new_stream_bus();

        let config = SessionConfig {
            base_dir: tmp.path().to_path_buf(),
            video_only: true,
            ..SessionConfig::default()
        };

        let session = RecordingSession::new("cam-03", config, rx);
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel();

        let handle = tokio::spawn(async move {
            session.run(stop_rx).await
        });

        // 오디오 프레임 (track_id=1)
        let audio = Arc::new(MediaUnit {
            pts: 0,
            dts: None,
            track_id: 1,
            codec: CodecType::AAC,
            keyframe: false,
            payload: Bytes::from(vec![0xFF, 0xF1]),
        });
        tx.send(audio).expect("send");

        // 비디오 프레임
        tx.send(make_video_unit(&[0x65], true)).expect("send");

        tokio::time::sleep(Duration::from_millis(50)).await;
        stop_tx.send(()).expect("stop");

        let result = handle.await.expect("join").expect("session");
        // 비디오만 기록되어야 함
        assert_eq!(result.segments[0].frames_written, 1);
    }
}

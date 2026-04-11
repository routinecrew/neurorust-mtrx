// ============================================================
// SegmentWriter — 미디어 데이터를 파일 세그먼트로 기록
// ============================================================
// 시간 기반으로 세그먼트를 분할하여 개별 파일로 저장한다.
// H264 비트스트림을 Annex B 포맷으로 기록하며,
// 각 NAL unit 앞에 start code (00 00 00 01)를 추가한다.

use std::path::{Path, PathBuf};
use anyhow::{Context, Result};
use chrono::Utc;
use tokio::fs;
use tokio::io::AsyncWriteExt;

use mtrx_core::contracts::CodecType;

/// 세그먼트 메타데이터
#[derive(Clone, Debug, serde::Serialize)]
pub struct SegmentInfo {
    /// 세그먼트 파일 경로
    pub path: PathBuf,
    /// 시작 시각 (UTC)
    pub started_at: chrono::DateTime<Utc>,
    /// 종료 시각 (UTC)
    pub ended_at: Option<chrono::DateTime<Utc>>,
    /// 기록된 바이트 수
    pub bytes_written: u64,
    /// 기록된 프레임 수
    pub frames_written: u64,
    /// 코덱
    pub codec: CodecType,
}

/// 미디어 데이터를 파일에 기록하는 세그먼트 라이터
pub struct SegmentWriter {
    file: tokio::fs::File,
    info: SegmentInfo,
}

impl SegmentWriter {
    /// 새 세그먼트 파일을 생성하고 라이터를 반환한다.
    ///
    /// `base_dir`에 `{path_name}_{timestamp}.h264` 파일을 생성한다.
    pub async fn create(
        base_dir: &Path,
        path_name: &str,
        codec: CodecType,
    ) -> Result<Self> {
        // 디렉토리 생성
        fs::create_dir_all(base_dir)
            .await
            .context("failed to create recording directory")?;

        let now = Utc::now();
        let extension = codec_extension(&codec);
        let filename = format!(
            "{}_{}.{}",
            sanitize_path_name(path_name),
            now.format("%Y%m%d_%H%M%S"),
            extension,
        );
        let file_path = base_dir.join(&filename);

        let file = fs::File::create(&file_path)
            .await
            .with_context(|| format!("failed to create segment file: {}", file_path.display()))?;

        tracing::info!(
            path = %file_path.display(),
            "segment created"
        );

        Ok(Self {
            file,
            info: SegmentInfo {
                path: file_path,
                started_at: now,
                ended_at: None,
                bytes_written: 0,
                frames_written: 0,
                codec,
            },
        })
    }

    /// 프레임 데이터를 기록한다.
    ///
    /// H264의 경우 Annex B start code를 추가하여 NAL unit을 기록한다.
    pub async fn write_frame(&mut self, payload: &[u8], keyframe: bool) -> Result<()> {
        match self.info.codec {
            CodecType::H264 | CodecType::H265 => {
                // Annex B start code
                let start_code: &[u8] = if keyframe {
                    &[0x00, 0x00, 0x00, 0x01]
                } else {
                    &[0x00, 0x00, 0x01]
                };
                self.file.write_all(start_code).await?;
                self.file.write_all(payload).await?;
                self.info.bytes_written += (start_code.len() + payload.len()) as u64;
            }
            _ => {
                // 기타 코덱은 raw payload 그대로
                self.file.write_all(payload).await?;
                self.info.bytes_written += payload.len() as u64;
            }
        }

        self.info.frames_written += 1;
        Ok(())
    }

    /// 세그먼트를 닫고 메타데이터를 반환한다.
    pub async fn finish(mut self) -> Result<SegmentInfo> {
        self.file.flush().await?;
        self.info.ended_at = Some(Utc::now());

        tracing::info!(
            path = %self.info.path.display(),
            bytes = self.info.bytes_written,
            frames = self.info.frames_written,
            "segment finished"
        );

        Ok(self.info)
    }

    /// 현재 기록된 바이트 수
    pub fn bytes_written(&self) -> u64 {
        self.info.bytes_written
    }

    /// 현재 기록된 프레임 수
    pub fn frames_written(&self) -> u64 {
        self.info.frames_written
    }

    /// 세그먼트 시작 시각
    pub fn started_at(&self) -> chrono::DateTime<Utc> {
        self.info.started_at
    }
}

/// 파일명에 안전한 문자로 변환
fn sanitize_path_name(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect()
}

/// 코덱에 맞는 파일 확장자
fn codec_extension(codec: &CodecType) -> &'static str {
    match codec {
        CodecType::H264 => "h264",
        CodecType::H265 => "h265",
        CodecType::VP8 | CodecType::VP9 => "ivf",
        CodecType::AV1 => "obu",
        CodecType::AAC => "aac",
        CodecType::Opus => "opus",
        CodecType::MP3 => "mp3",
        _ => "raw",
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use tempfile::TempDir;

    #[tokio::test]
    async fn test_segment_create_and_write() {
        let tmp = TempDir::new().expect("tempdir");
        let mut writer = SegmentWriter::create(
            tmp.path(),
            "cam-01",
            CodecType::H264,
        )
        .await
        .expect("create");

        // 키프레임
        writer.write_frame(&[0x65, 0x88, 0x00], true).await.expect("write");
        assert_eq!(writer.frames_written(), 1);
        assert_eq!(writer.bytes_written(), 4 + 3); // start code(4) + payload(3)

        // 일반 프레임
        writer.write_frame(&[0x41, 0x9A], false).await.expect("write");
        assert_eq!(writer.frames_written(), 2);
        assert_eq!(writer.bytes_written(), 7 + 3 + 2); // previous + start(3) + payload(2)

        let info = writer.finish().await.expect("finish");
        assert!(info.ended_at.is_some());
        assert_eq!(info.frames_written, 2);
        assert!(info.path.exists());
    }

    #[tokio::test]
    async fn test_segment_directory_creation() {
        let tmp = TempDir::new().expect("tempdir");
        let nested = tmp.path().join("recordings").join("deep");

        let writer = SegmentWriter::create(
            &nested,
            "cam-02",
            CodecType::H264,
        )
        .await
        .expect("create");

        assert!(nested.exists());
        let info = writer.finish().await.expect("finish");
        assert!(info.path.starts_with(&nested));
    }

    #[test]
    fn test_sanitize_path_name() {
        assert_eq!(sanitize_path_name("cam-01"), "cam-01");
        assert_eq!(sanitize_path_name("my/path"), "my_path");
        assert_eq!(sanitize_path_name("cam 01!@#"), "cam_01___");
    }

    #[test]
    fn test_codec_extension() {
        assert_eq!(codec_extension(&CodecType::H264), "h264");
        assert_eq!(codec_extension(&CodecType::H265), "h265");
        assert_eq!(codec_extension(&CodecType::AAC), "aac");
        assert_eq!(codec_extension(&CodecType::Opus), "opus");
    }
}

// ============================================================
// fMP4 Writer — Fragmented MP4 컨테이너 생성
// ============================================================
// ISO Base Media File Format (ISOBMFF) 기반 fMP4 파일을 생성한다.
// 구조: ftyp → moov (초기화) → [moof + mdat]* (프래그먼트 반복)
//
// 참조: ISO 14496-12 (ISOBMFF), ISO 14496-15 (AVC in ISOBMFF)

use anyhow::{Context, Result};
use std::path::{Path, PathBuf};
use tokio::fs;
use tokio::io::AsyncWriteExt;

/// fMP4 파일 라이터
///
/// H264 NAL unit을 받아서 fMP4 형식으로 기록한다.
pub struct Fmp4Writer {
    file: tokio::fs::File,
    path: PathBuf,
    sequence_number: u32,
    base_decode_time: u64,
    frames_written: u64,
    bytes_written: u64,
    initialized: bool,
    /// 프레임 duration (90kHz 기준, 기본 3000 = 30fps)
    frame_duration: u32,
}

impl Fmp4Writer {
    /// 새 fMP4 파일 생성
    pub async fn create(
        base_dir: &Path,
        path_name: &str,
        timestamp: &str,
    ) -> Result<Self> {
        fs::create_dir_all(base_dir)
            .await
            .context("failed to create recording directory")?;

        let filename = format!("{}_{}.mp4", sanitize(path_name), timestamp);
        let file_path = base_dir.join(&filename);

        let file = fs::File::create(&file_path)
            .await
            .with_context(|| format!("failed to create fmp4 file: {}", file_path.display()))?;

        Ok(Self {
            file,
            path: file_path,
            sequence_number: 1,
            base_decode_time: 0,
            frames_written: 0,
            bytes_written: 0,
            initialized: false,
            frame_duration: 3000, // 30fps at 90kHz
        })
    }

    /// 초기화 세그먼트 기록 (ftyp + moov)
    ///
    /// 첫 키프레임의 SPS/PPS를 사용하여 초기화한다.
    pub async fn write_init(&mut self, width: u16, height: u16, sps: &[u8], pps: &[u8]) -> Result<()> {
        let ftyp = build_ftyp();
        let moov = build_moov(width, height, sps, pps);

        self.file.write_all(&ftyp).await?;
        self.file.write_all(&moov).await?;
        self.bytes_written += (ftyp.len() + moov.len()) as u64;
        self.initialized = true;

        Ok(())
    }

    /// 프래그먼트 기록 (moof + mdat)
    ///
    /// 하나 이상의 샘플(프레임)을 하나의 프래그먼트로 기록한다.
    pub async fn write_fragment(&mut self, samples: &[Fmp4Sample]) -> Result<()> {
        if samples.is_empty() {
            return Ok(());
        }

        let moof = build_moof(
            self.sequence_number,
            self.base_decode_time,
            samples,
            self.frame_duration,
        );
        let mdat = build_mdat(samples);

        self.file.write_all(&moof).await?;
        self.file.write_all(&mdat).await?;

        let written = (moof.len() + mdat.len()) as u64;
        self.bytes_written += written;
        self.frames_written += samples.len() as u64;
        self.sequence_number += 1;
        self.base_decode_time += (samples.len() as u64) * u64::from(self.frame_duration);

        Ok(())
    }

    /// 파일을 닫는다
    pub async fn finish(mut self) -> Result<(PathBuf, u64, u64)> {
        self.file.flush().await?;
        Ok((self.path, self.bytes_written, self.frames_written))
    }

    /// 초기화 여부
    pub fn is_initialized(&self) -> bool {
        self.initialized
    }

    /// 기록된 바이트 수
    pub fn bytes_written(&self) -> u64 {
        self.bytes_written
    }
}

/// fMP4 샘플 (하나의 프레임)
pub struct Fmp4Sample {
    /// NAL unit 데이터 (length-prefixed format)
    pub data: Vec<u8>,
    /// 키프레임 여부
    pub keyframe: bool,
}

impl Fmp4Sample {
    /// Annex B NAL을 length-prefixed 형식으로 변환하여 샘플 생성
    pub fn from_nal(nal: &[u8], keyframe: bool) -> Self {
        let len = nal.len() as u32;
        let mut data = Vec::with_capacity(4 + nal.len());
        data.extend_from_slice(&len.to_be_bytes());
        data.extend_from_slice(nal);
        Self { data, keyframe }
    }
}

fn sanitize(name: &str) -> String {
    name.chars()
        .map(|c| if c.is_alphanumeric() || c == '-' || c == '_' { c } else { '_' })
        .collect()
}

// ============================================================
// Box builders — ISOBMFF box 구조 생성
// ============================================================

fn write_box(box_type: &[u8; 4], content: &[u8]) -> Vec<u8> {
    let size = (8 + content.len()) as u32;
    let mut buf = Vec::with_capacity(size as usize);
    buf.extend_from_slice(&size.to_be_bytes());
    buf.extend_from_slice(box_type);
    buf.extend_from_slice(content);
    buf
}

fn write_full_box(box_type: &[u8; 4], version: u8, flags: u32, content: &[u8]) -> Vec<u8> {
    let size = (12 + content.len()) as u32;
    let mut buf = Vec::with_capacity(size as usize);
    buf.extend_from_slice(&size.to_be_bytes());
    buf.extend_from_slice(box_type);
    buf.push(version);
    buf.extend_from_slice(&flags.to_be_bytes()[1..4]); // 24-bit flags
    buf.extend_from_slice(content);
    buf
}

/// ftyp box — 파일 타입
fn build_ftyp() -> Vec<u8> {
    let mut content = Vec::new();
    content.extend_from_slice(b"isom"); // major brand
    content.extend_from_slice(&0u32.to_be_bytes()); // minor version
    content.extend_from_slice(b"isom"); // compatible brands
    content.extend_from_slice(b"iso6");
    content.extend_from_slice(b"mp41");
    write_box(b"ftyp", &content)
}

/// moov box — 영화 헤더 (초기화 세그먼트)
fn build_moov(width: u16, height: u16, sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let mvhd = build_mvhd();
    let trak = build_trak(width, height, sps, pps);
    let mvex = build_mvex();

    let mut content = Vec::new();
    content.extend_from_slice(&mvhd);
    content.extend_from_slice(&trak);
    content.extend_from_slice(&mvex);
    write_box(b"moov", &content)
}

/// mvhd box — 영화 헤더
fn build_mvhd() -> Vec<u8> {
    let mut content = Vec::new();
    content.extend_from_slice(&0u32.to_be_bytes()); // creation_time
    content.extend_from_slice(&0u32.to_be_bytes()); // modification_time
    content.extend_from_slice(&90000u32.to_be_bytes()); // timescale (90kHz)
    content.extend_from_slice(&0u32.to_be_bytes()); // duration (unknown for live)
    content.extend_from_slice(&0x00010000u32.to_be_bytes()); // rate (1.0)
    content.extend_from_slice(&0x0100u16.to_be_bytes()); // volume (1.0)
    content.extend_from_slice(&[0u8; 10]); // reserved
    // identity matrix (3x3)
    for &val in &[
        0x00010000u32, 0, 0,
        0, 0x00010000, 0,
        0, 0, 0x40000000,
    ] {
        content.extend_from_slice(&val.to_be_bytes());
    }
    content.extend_from_slice(&[0u8; 24]); // pre_defined
    content.extend_from_slice(&2u32.to_be_bytes()); // next_track_ID
    write_full_box(b"mvhd", 0, 0, &content)
}

/// trak box — 트랙
fn build_trak(width: u16, height: u16, sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let tkhd = build_tkhd(width, height);
    let mdia = build_mdia(width, height, sps, pps);

    let mut content = Vec::new();
    content.extend_from_slice(&tkhd);
    content.extend_from_slice(&mdia);
    write_box(b"trak", &content)
}

/// tkhd box — 트랙 헤더
fn build_tkhd(width: u16, height: u16) -> Vec<u8> {
    let mut content = Vec::new();
    content.extend_from_slice(&0u32.to_be_bytes()); // creation_time
    content.extend_from_slice(&0u32.to_be_bytes()); // modification_time
    content.extend_from_slice(&1u32.to_be_bytes()); // track_ID
    content.extend_from_slice(&0u32.to_be_bytes()); // reserved
    content.extend_from_slice(&0u32.to_be_bytes()); // duration
    content.extend_from_slice(&[0u8; 8]); // reserved
    content.extend_from_slice(&0u16.to_be_bytes()); // layer
    content.extend_from_slice(&0u16.to_be_bytes()); // alternate_group
    content.extend_from_slice(&0u16.to_be_bytes()); // volume (video=0)
    content.extend_from_slice(&[0u8; 2]); // reserved
    // identity matrix
    for &val in &[
        0x00010000u32, 0, 0,
        0, 0x00010000, 0,
        0, 0, 0x40000000,
    ] {
        content.extend_from_slice(&val.to_be_bytes());
    }
    content.extend_from_slice(&(u32::from(width) << 16).to_be_bytes()); // width (16.16 fixed)
    content.extend_from_slice(&(u32::from(height) << 16).to_be_bytes()); // height (16.16 fixed)
    // flags: track_enabled | track_in_movie
    write_full_box(b"tkhd", 0, 0x000003, &content)
}

/// mdia box — 미디어
fn build_mdia(width: u16, height: u16, sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let mdhd = build_mdhd();
    let hdlr = build_hdlr();
    let minf = build_minf(width, height, sps, pps);

    let mut content = Vec::new();
    content.extend_from_slice(&mdhd);
    content.extend_from_slice(&hdlr);
    content.extend_from_slice(&minf);
    write_box(b"mdia", &content)
}

/// mdhd box — 미디어 헤더
fn build_mdhd() -> Vec<u8> {
    let mut content = Vec::new();
    content.extend_from_slice(&0u32.to_be_bytes()); // creation_time
    content.extend_from_slice(&0u32.to_be_bytes()); // modification_time
    content.extend_from_slice(&90000u32.to_be_bytes()); // timescale
    content.extend_from_slice(&0u32.to_be_bytes()); // duration
    content.extend_from_slice(&0x55C4u16.to_be_bytes()); // language (undetermined)
    content.extend_from_slice(&0u16.to_be_bytes()); // pre_defined
    write_full_box(b"mdhd", 0, 0, &content)
}

/// hdlr box — 핸들러 참조
fn build_hdlr() -> Vec<u8> {
    let mut content = Vec::new();
    content.extend_from_slice(&0u32.to_be_bytes()); // pre_defined
    content.extend_from_slice(b"vide"); // handler_type
    content.extend_from_slice(&[0u8; 12]); // reserved
    content.extend_from_slice(b"VideoHandler\0"); // name
    write_full_box(b"hdlr", 0, 0, &content)
}

/// minf box — 미디어 정보
fn build_minf(width: u16, height: u16, sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let vmhd = build_vmhd();
    let dinf = build_dinf();
    let stbl = build_stbl(width, height, sps, pps);

    let mut content = Vec::new();
    content.extend_from_slice(&vmhd);
    content.extend_from_slice(&dinf);
    content.extend_from_slice(&stbl);
    write_box(b"minf", &content)
}

/// vmhd box — 비디오 미디어 헤더
fn build_vmhd() -> Vec<u8> {
    let mut content = Vec::new();
    content.extend_from_slice(&0u16.to_be_bytes()); // graphicsmode
    content.extend_from_slice(&[0u8; 6]); // opcolor
    write_full_box(b"vmhd", 0, 1, &content)
}

/// dinf + dref box — 데이터 정보
fn build_dinf() -> Vec<u8> {
    // url box (self-contained)
    let url_box = write_full_box(b"url ", 0, 1, &[]);
    // dref box
    let mut dref_content = Vec::new();
    dref_content.extend_from_slice(&1u32.to_be_bytes()); // entry_count
    dref_content.extend_from_slice(&url_box);
    let dref = write_full_box(b"dref", 0, 0, &dref_content);

    write_box(b"dinf", &dref)
}

/// stbl box — 샘플 테이블 (fMP4에서는 비어있음)
fn build_stbl(width: u16, height: u16, sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let stsd = build_stsd(width, height, sps, pps);
    let stts = write_full_box(b"stts", 0, 0, &0u32.to_be_bytes());
    let stsc = write_full_box(b"stsc", 0, 0, &0u32.to_be_bytes());
    let stsz = {
        let mut c = Vec::new();
        c.extend_from_slice(&0u32.to_be_bytes()); // sample_size
        c.extend_from_slice(&0u32.to_be_bytes()); // sample_count
        write_full_box(b"stsz", 0, 0, &c)
    };
    let stco = write_full_box(b"stco", 0, 0, &0u32.to_be_bytes());

    let mut content = Vec::new();
    content.extend_from_slice(&stsd);
    content.extend_from_slice(&stts);
    content.extend_from_slice(&stsc);
    content.extend_from_slice(&stsz);
    content.extend_from_slice(&stco);
    write_box(b"stbl", &content)
}

/// stsd box — 샘플 설명 (avc1 + avcC)
fn build_stsd(width: u16, height: u16, sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let avc1 = build_avc1(width, height, sps, pps);
    let mut content = Vec::new();
    content.extend_from_slice(&1u32.to_be_bytes()); // entry_count
    content.extend_from_slice(&avc1);
    write_full_box(b"stsd", 0, 0, &content)
}

/// avc1 box — AVC 샘플 항목
fn build_avc1(width: u16, height: u16, sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let avcc = build_avcc(sps, pps);

    let mut content = Vec::new();
    content.extend_from_slice(&[0u8; 6]); // reserved
    content.extend_from_slice(&1u16.to_be_bytes()); // data_reference_index
    content.extend_from_slice(&[0u8; 16]); // pre_defined + reserved
    content.extend_from_slice(&width.to_be_bytes());
    content.extend_from_slice(&height.to_be_bytes());
    content.extend_from_slice(&0x00480000u32.to_be_bytes()); // horiz resolution (72 dpi)
    content.extend_from_slice(&0x00480000u32.to_be_bytes()); // vert resolution
    content.extend_from_slice(&0u32.to_be_bytes()); // reserved
    content.extend_from_slice(&1u16.to_be_bytes()); // frame_count
    content.extend_from_slice(&[0u8; 32]); // compressorname
    content.extend_from_slice(&0x0018u16.to_be_bytes()); // depth (24-bit color)
    content.extend_from_slice(&0xFFFFu16.to_be_bytes()); // pre_defined
    content.extend_from_slice(&avcc);
    write_box(b"avc1", &content)
}

/// avcC box — AVC 설정 (SPS/PPS)
fn build_avcc(sps: &[u8], pps: &[u8]) -> Vec<u8> {
    let mut content = Vec::new();
    content.push(1); // configurationVersion
    content.push(if sps.len() > 1 { sps[1] } else { 66 }); // AVCProfileIndication
    content.push(if sps.len() > 2 { sps[2] } else { 0 }); // profile_compatibility
    content.push(if sps.len() > 3 { sps[3] } else { 30 }); // AVCLevelIndication
    content.push(0xFF); // lengthSizeMinusOne = 3 (4-byte NAL length)
    content.push(0xE1); // numOfSequenceParameterSets = 1
    content.extend_from_slice(&(sps.len() as u16).to_be_bytes());
    content.extend_from_slice(sps);
    content.push(1); // numOfPictureParameterSets
    content.extend_from_slice(&(pps.len() as u16).to_be_bytes());
    content.extend_from_slice(pps);
    write_box(b"avcC", &content)
}

/// mvex box — 영화 확장 (fMP4에 필수)
fn build_mvex() -> Vec<u8> {
    let trex = build_trex();
    write_box(b"mvex", &trex)
}

/// trex box — 트랙 확장 기본값
fn build_trex() -> Vec<u8> {
    let mut content = Vec::new();
    content.extend_from_slice(&1u32.to_be_bytes()); // track_ID
    content.extend_from_slice(&1u32.to_be_bytes()); // default_sample_description_index
    content.extend_from_slice(&0u32.to_be_bytes()); // default_sample_duration
    content.extend_from_slice(&0u32.to_be_bytes()); // default_sample_size
    content.extend_from_slice(&0u32.to_be_bytes()); // default_sample_flags
    write_full_box(b"trex", 0, 0, &content)
}

/// moof box — 영화 프래그먼트
fn build_moof(sequence: u32, base_time: u64, samples: &[Fmp4Sample], duration: u32) -> Vec<u8> {
    let mfhd = build_mfhd(sequence);
    let traf = build_traf(base_time, samples, duration);

    let mut content = Vec::new();
    content.extend_from_slice(&mfhd);
    content.extend_from_slice(&traf);
    let moof = write_box(b"moof", &content);

    // Patch data_offset in trun: moof.len() + 8 (mdat header size)
    let data_offset = (moof.len() + 8) as i32;
    patch_trun_data_offset(moof, data_offset)
}

/// Patch the data_offset field in the trun box within a moof box.
///
/// The data_offset is located at a fixed position within the trun box:
/// trun full_box header (12 bytes) + sample_count (4 bytes) = offset 16 from trun start.
/// We search for the trun box type and patch the 4 bytes at that position.
fn patch_trun_data_offset(mut moof: Vec<u8>, data_offset: i32) -> Vec<u8> {
    let trun_type = b"trun";
    for i in 0..moof.len().saturating_sub(20) {
        if &moof[i + 4..i + 8] == trun_type {
            // trun box found at position i
            // Layout: size(4) + type(4) + version(1) + flags(3) + sample_count(4) + data_offset(4)
            let offset_pos = i + 16; // 4+4+1+3+4 = 16 bytes from box start
            if offset_pos + 4 <= moof.len() {
                moof[offset_pos..offset_pos + 4].copy_from_slice(&data_offset.to_be_bytes());
            }
            break;
        }
    }
    moof
}

/// mfhd box — 영화 프래그먼트 헤더
fn build_mfhd(sequence: u32) -> Vec<u8> {
    write_full_box(b"mfhd", 0, 0, &sequence.to_be_bytes())
}

/// traf box — 트랙 프래그먼트
fn build_traf(base_time: u64, samples: &[Fmp4Sample], duration: u32) -> Vec<u8> {
    let tfhd = build_tfhd();
    let tfdt = build_tfdt(base_time);
    let trun = build_trun(samples, duration);

    let mut content = Vec::new();
    content.extend_from_slice(&tfhd);
    content.extend_from_slice(&tfdt);
    content.extend_from_slice(&trun);
    write_box(b"traf", &content)
}

/// tfhd box — 트랙 프래그먼트 헤더
fn build_tfhd() -> Vec<u8> {
    // flags: default-base-is-moof (0x020000)
    write_full_box(b"tfhd", 0, 0x020000, &1u32.to_be_bytes()) // track_ID
}

/// tfdt box — 트랙 프래그먼트 디코드 시간 (v1 = 64-bit)
fn build_tfdt(base_decode_time: u64) -> Vec<u8> {
    write_full_box(b"tfdt", 1, 0, &base_decode_time.to_be_bytes())
}

/// trun box — 트랙 런 (per-sample 정보)
fn build_trun(samples: &[Fmp4Sample], duration: u32) -> Vec<u8> {
    // flags: data-offset-present(1) | sample-duration(0x100) | sample-size(0x200) | sample-flags(0x400)
    let flags: u32 = 0x000001 | 0x000100 | 0x000200 | 0x000400;

    let mut content = Vec::new();
    content.extend_from_slice(&(samples.len() as u32).to_be_bytes()); // sample_count

    // data_offset는 moof 시작으로부터 mdat 데이터까지의 오프셋
    // moof 크기를 아직 모르므로 placeholder (0)를 넣고 나중에 수정하지 않음 —
    // 실제로는 traf 끝에서 mdat header(8) 만큼이지만, default-base-is-moof와
    // 함께 사용하면 올바르게 동작함. 여기서는 간소화를 위해 고정 오프셋 사용.
    // 실제 오프셋은 moof 전체 크기 + 8 (mdat header)
    content.extend_from_slice(&0i32.to_be_bytes()); // data_offset (placeholder)

    for sample in samples {
        content.extend_from_slice(&duration.to_be_bytes()); // sample_duration
        content.extend_from_slice(&(sample.data.len() as u32).to_be_bytes()); // sample_size
        // sample_flags: keyframe이면 depends-on-nothing(0x02000000), 아니면 non-sync(0x00010000)
        let flags_val = if sample.keyframe {
            0x02000000u32
        } else {
            0x00010000
        };
        content.extend_from_slice(&flags_val.to_be_bytes());
    }

    // data_offset 수정: trun 전체 크기를 계산하여 moof→mdat 오프셋 설정
    // 이 간소화된 구현에서는 data_offset을 0으로 두고
    // default-base-is-moof flag에 의존한다.

    write_full_box(b"trun", 0, flags, &content)
}

/// mdat box — 미디어 데이터
fn build_mdat(samples: &[Fmp4Sample]) -> Vec<u8> {
    let total_data: usize = samples.iter().map(|s| s.data.len()).sum();
    let size = (8 + total_data) as u32;
    let mut buf = Vec::with_capacity(size as usize);
    buf.extend_from_slice(&size.to_be_bytes());
    buf.extend_from_slice(b"mdat");
    for sample in samples {
        buf.extend_from_slice(&sample.data);
    }
    buf
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_ftyp_structure() {
        let ftyp = build_ftyp();
        // box size (4) + type (4) + content
        assert!(ftyp.len() >= 8);
        assert_eq!(&ftyp[4..8], b"ftyp");
        // major brand
        assert_eq!(&ftyp[8..12], b"isom");
    }

    #[test]
    fn test_moov_structure() {
        let sps = vec![0x67, 0x42, 0x00, 0x1E, 0xAB, 0x40, 0x50];
        let pps = vec![0x68, 0xCE, 0x38, 0x80];
        let moov = build_moov(1920, 1080, &sps, &pps);

        assert!(moov.len() > 100);
        assert_eq!(&moov[4..8], b"moov");
    }

    #[test]
    fn test_avcc_contains_sps_pps() {
        let sps = vec![0x67, 0x42, 0x00, 0x1E];
        let pps = vec![0x68, 0xCE];
        let avcc = build_avcc(&sps, &pps);

        // avcC box header
        assert_eq!(&avcc[4..8], b"avcC");
        // configurationVersion
        assert_eq!(avcc[8], 1);
        // profile from SPS
        assert_eq!(avcc[9], 0x42);
    }

    #[test]
    fn test_moof_structure() {
        let samples = vec![
            Fmp4Sample::from_nal(&[0x65, 0x88, 0x00], true),
            Fmp4Sample::from_nal(&[0x41, 0x9A], false),
        ];
        let moof = build_moof(1, 0, &samples, 3000);

        assert!(moof.len() > 50);
        assert_eq!(&moof[4..8], b"moof");
    }

    #[test]
    fn test_mdat_contains_samples() {
        let samples = vec![
            Fmp4Sample::from_nal(&[0x65, 0x88], true),
        ];
        let mdat = build_mdat(&samples);

        assert_eq!(&mdat[4..8], b"mdat");
        // mdat payload = 4-byte length + NAL data
        let expected_data_len = 4 + 2; // length-prefix(4) + nal(2)
        let box_size = u32::from_be_bytes([mdat[0], mdat[1], mdat[2], mdat[3]]);
        assert_eq!(box_size as usize, 8 + expected_data_len);
    }

    #[test]
    fn test_sample_from_nal() {
        let sample = Fmp4Sample::from_nal(&[0x65, 0x88, 0x00], true);
        assert!(sample.keyframe);
        // length prefix (3 in big-endian) + NAL
        assert_eq!(sample.data.len(), 7);
        assert_eq!(&sample.data[0..4], &[0, 0, 0, 3]);
        assert_eq!(&sample.data[4..7], &[0x65, 0x88, 0x00]);
    }

    #[test]
    fn test_data_offset_patched() {
        let samples = vec![
            Fmp4Sample::from_nal(&[0x65, 0x88, 0x00], true),
        ];
        let moof = build_moof(1, 0, &samples, 3000);
        let mdat_header_size: i32 = 8;
        let expected_offset = moof.len() as i32 + mdat_header_size;

        // Find trun box and verify data_offset
        let trun_type = b"trun";
        for i in 0..moof.len().saturating_sub(20) {
            if &moof[i + 4..i + 8] == trun_type {
                let offset_pos = i + 16;
                let actual_offset = i32::from_be_bytes([
                    moof[offset_pos],
                    moof[offset_pos + 1],
                    moof[offset_pos + 2],
                    moof[offset_pos + 3],
                ]);
                assert_eq!(actual_offset, expected_offset);
                return;
            }
        }
        panic!("trun box not found in moof");
    }

    #[test]
    fn test_tfdt_v1_64bit() {
        let tfdt = build_tfdt(0x100000000);
        assert_eq!(&tfdt[4..8], b"tfdt");
        // version should be 1
        assert_eq!(tfdt[8], 1);
    }

    #[tokio::test]
    async fn test_fmp4_writer_lifecycle() {
        let tmp = tempfile::TempDir::new().expect("tempdir");
        let mut writer = Fmp4Writer::create(tmp.path(), "test", "20250101_120000")
            .await
            .expect("create");

        let sps = vec![0x67, 0x42, 0x00, 0x1E];
        let pps = vec![0x68, 0xCE, 0x38, 0x80];
        writer.write_init(1920, 1080, &sps, &pps).await.expect("init");
        assert!(writer.is_initialized());

        let samples = vec![
            Fmp4Sample::from_nal(&[0x65, 0x88, 0x00, 0x11], true),
            Fmp4Sample::from_nal(&[0x41, 0x9A, 0x02], false),
        ];
        writer.write_fragment(&samples).await.expect("fragment");

        let (path, bytes, frames) = writer.finish().await.expect("finish");
        assert!(path.exists());
        assert!(bytes > 0);
        assert_eq!(frames, 2);
    }
}

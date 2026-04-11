// ============================================================
// FrameDecoder — H264 NAL → RGB 프레임 디코딩
// ============================================================
// `onnx` feature가 활성화되었을 때만 컴파일된다.
// openh264 크레이트를 사용하여 외부 ffmpeg 의존성 없이 H264 디코딩.

use anyhow::{bail, Context, Result};
use bytes::Bytes;

use crate::contracts::CodecType;

/// 디코딩된 RGB 프레임
pub struct RgbFrame {
    pub width: u32,
    pub height: u32,
    pub data: Vec<u8>,
}

impl RgbFrame {
    /// OnnxDetector 입력 형식으로 패킹한다.
    /// [width:u32 LE][height:u32 LE][RGB bytes...]
    pub fn to_payload(&self) -> Bytes {
        let mut buf = Vec::with_capacity(8 + self.data.len());
        buf.extend_from_slice(&self.width.to_le_bytes());
        buf.extend_from_slice(&self.height.to_le_bytes());
        buf.extend_from_slice(&self.data);
        Bytes::from(buf)
    }
}

/// H264 프레임 디코더
pub struct H264Decoder {
    decoder: openh264::decoder::Decoder,
}

impl H264Decoder {
    /// 새 H264 디코더 생성
    pub fn new() -> Result<Self> {
        let decoder = openh264::decoder::Decoder::new()
            .context("failed to create OpenH264 decoder")?;
        Ok(Self { decoder })
    }

    /// H264 NAL unit을 디코딩하여 RGB 프레임을 반환한다.
    ///
    /// 디코딩할 수 없는 NAL (SPS/PPS 등)이면 Ok(None) 반환.
    pub fn decode(&mut self, nal_data: &[u8]) -> Result<Option<RgbFrame>> {
        // Annex B start code 추가 (openh264가 요구)
        let mut bitstream = Vec::with_capacity(4 + nal_data.len());
        bitstream.extend_from_slice(&[0x00, 0x00, 0x00, 0x01]);
        bitstream.extend_from_slice(nal_data);

        let yuv = match self.decoder.decode(&bitstream) {
            Ok(Some(yuv)) => yuv,
            Ok(None) => return Ok(None), // SPS/PPS 등 비-슬라이스 NAL
            Err(e) => {
                tracing::debug!(error = %e, "H264 decode error (non-fatal)");
                return Ok(None);
            }
        };

        let (width, height) = yuv.dimension_rgb();
        let width = width as u32;
        let height = height as u32;

        let mut rgb_data = vec![0u8; (width * height * 3) as usize];
        yuv.write_rgb8(&mut rgb_data);

        Ok(Some(RgbFrame {
            width,
            height,
            data: rgb_data,
        }))
    }
}

/// 범용 디코더 래퍼 (향후 다른 코덱 지원 확장용)
pub struct FrameDecoder {
    h264: Option<H264Decoder>,
}

impl FrameDecoder {
    /// 새 프레임 디코더 생성
    pub fn new() -> Result<Self> {
        Ok(Self {
            h264: Some(H264Decoder::new()?),
        })
    }

    /// 인코딩된 프레임을 디코딩하여 RGB를 반환한다.
    pub fn decode(&mut self, payload: &[u8], codec: &CodecType) -> Result<Option<RgbFrame>> {
        match codec {
            CodecType::H264 => {
                let decoder = self.h264.as_mut()
                    .context("H264 decoder not initialized")?;
                decoder.decode(payload)
            }
            other => bail!("unsupported codec for decoding: {:?}", other),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_rgb_frame_to_payload() {
        let frame = RgbFrame {
            width: 2,
            height: 2,
            data: vec![255, 0, 0, 0, 255, 0, 0, 0, 255, 128, 128, 128],
        };

        let payload = frame.to_payload();
        assert_eq!(payload.len(), 8 + 12);

        let w = u32::from_le_bytes([payload[0], payload[1], payload[2], payload[3]]);
        let h = u32::from_le_bytes([payload[4], payload[5], payload[6], payload[7]]);
        assert_eq!(w, 2);
        assert_eq!(h, 2);
        assert_eq!(&payload[8..], &frame.data);
    }

    #[test]
    fn test_h264_decoder_creation() {
        let decoder = H264Decoder::new();
        assert!(decoder.is_ok());
    }

    #[test]
    fn test_h264_decoder_sps_returns_none() {
        let mut decoder = H264Decoder::new().expect("decoder");
        // SPS NAL (type 7) - 최소한의 데이터
        let sps = vec![0x67, 0x42, 0x00, 0x0a, 0xf8, 0x41, 0xa2];
        let result = decoder.decode(&sps);
        assert!(result.is_ok());
        // SPS만으로는 프레임이 나오지 않음
        assert!(result.unwrap().is_none());
    }

    #[test]
    fn test_frame_decoder_unsupported_codec() {
        let mut decoder = FrameDecoder::new().expect("decoder");
        let result = decoder.decode(&[0u8; 10], &CodecType::VP8);
        assert!(result.is_err());
    }
}

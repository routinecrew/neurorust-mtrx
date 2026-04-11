//! ADTS (Audio Data Transport Stream) header generation.
//!
//! Raw AAC frames from RTMP need ADTS headers to form a valid AAC stream
//! that Whisper API can accept.

/// MPEG-4 Audio Object Types used in ADTS
const AAC_LC: u8 = 2; // Low Complexity — most common for streaming

/// Generate a 7-byte ADTS header for a raw AAC frame.
///
/// # Arguments
/// * `sample_rate` — Audio sample rate in Hz (e.g., 44100, 48000)
/// * `channels` — Number of audio channels (1=mono, 2=stereo)
/// * `frame_length` — Length of the raw AAC frame data (excluding ADTS header)
pub fn adts_header(sample_rate: u32, channels: u8, frame_length: usize) -> [u8; 7] {
    let profile = AAC_LC - 1; // ADTS uses profile - 1
    let freq_idx = sample_rate_index(sample_rate);
    let total_length = (frame_length + 7) as u16; // frame + 7-byte ADTS header

    let mut header = [0u8; 7];

    // Syncword: 12 bits = 0xFFF
    header[0] = 0xFF;
    header[1] = 0xF1; // syncword(4) + ID(1)=MPEG-4 + layer(2)=0 + protection_absent(1)=1

    // profile(2) + sampling_frequency_index(4) + private_bit(1) + channel_configuration(3, upper)
    header[2] = (profile << 6) | (freq_idx << 2) | ((channels >> 2) & 0x01);

    // channel_configuration(1, lower) + original_copy(1) + home(1) + copyright_id(1)
    // + copyright_start(1) + aac_frame_length(13, upper 2 bits)
    header[3] = ((channels & 0x03) << 6) | ((total_length >> 11) as u8 & 0x03);

    // aac_frame_length(8 middle bits)
    header[4] = ((total_length >> 3) & 0xFF) as u8;

    // aac_frame_length(3 lower bits) + adts_buffer_fullness(11, upper 5 bits)
    // buffer_fullness = 0x7FF (VBR)
    header[5] = (((total_length & 0x07) as u8) << 5) | 0x1F;

    // adts_buffer_fullness(6 lower bits) + number_of_raw_data_blocks(2) = 0
    header[6] = 0xFC;

    header
}

/// Map sample rate to MPEG-4 sampling frequency index.
fn sample_rate_index(rate: u32) -> u8 {
    match rate {
        96000 => 0,
        88200 => 1,
        64000 => 2,
        48000 => 3,
        44100 => 4,
        32000 => 5,
        24000 => 6,
        22050 => 7,
        16000 => 8,
        12000 => 9,
        11025 => 10,
        8000 => 11,
        _ => 4, // Default to 44100
    }
}

/// Parse AudioSpecificConfig (2 bytes) to extract sample rate and channels.
///
/// Format: [audioObjectType(5)] [samplingFrequencyIndex(4)] [channelConfiguration(4)] [...]
pub fn parse_audio_specific_config(data: &[u8]) -> Option<(u32, u8)> {
    if data.len() < 2 {
        return None;
    }

    let freq_idx = ((data[0] & 0x07) << 1) | ((data[1] >> 7) & 0x01);
    let channels = (data[1] >> 3) & 0x0F;

    let sample_rate = match freq_idx {
        0 => 96000,
        1 => 88200,
        2 => 64000,
        3 => 48000,
        4 => 44100,
        5 => 32000,
        6 => 24000,
        7 => 22050,
        8 => 16000,
        9 => 12000,
        10 => 11025,
        11 => 8000,
        _ => return None,
    };

    Some((sample_rate, channels))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_adts_header_syncword() {
        let h = adts_header(44100, 2, 100);
        assert_eq!(h[0], 0xFF);
        assert_eq!(h[1] & 0xF0, 0xF0); // syncword upper nibble
    }

    #[test]
    fn test_adts_header_length() {
        let frame_len = 256;
        let h = adts_header(44100, 2, frame_len);
        // Extract total length from header
        let total = (((h[3] & 0x03) as u16) << 11)
            | ((h[4] as u16) << 3)
            | ((h[5] >> 5) as u16);
        assert_eq!(total as usize, frame_len + 7);
    }

    #[test]
    fn test_parse_audio_specific_config() {
        // AAC-LC, 44100 Hz, stereo
        // audioObjectType=2 (5 bits) = 00010
        // samplingFrequencyIndex=4 (4 bits) = 0100
        // channelConfiguration=2 (4 bits) = 0010
        // = 0001 0010 0001 0...
        // = 0x12 0x10
        let (rate, channels) = parse_audio_specific_config(&[0x12, 0x10]).unwrap();
        assert_eq!(rate, 44100);
        assert_eq!(channels, 2);
    }

    #[test]
    fn test_parse_audio_specific_config_48k_mono() {
        // AAC-LC, 48000 Hz, mono
        // audioObjectType=2 = 00010
        // samplingFrequencyIndex=3 = 0011
        // channelConfiguration=1 = 0001
        // = 0001 0001 1000 1...
        // = 0x11 0x88
        let (rate, channels) = parse_audio_specific_config(&[0x11, 0x88]).unwrap();
        assert_eq!(rate, 48000);
        assert_eq!(channels, 1);
    }

    #[test]
    fn test_sample_rate_index_roundtrip() {
        for &rate in &[96000, 88200, 64000, 48000, 44100, 32000, 24000, 22050, 16000, 12000, 11025, 8000] {
            let idx = sample_rate_index(rate);
            assert!(idx < 12, "rate {rate} should have valid index");
        }
    }
}

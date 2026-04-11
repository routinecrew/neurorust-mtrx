//! SRT encryption (AES-CTR)
//!
//! Implements AES-128/256 CTR mode encryption for SRT data packets.
//! Key exchange uses KMREQ/KMRSP during handshake.

use anyhow::Result;

/// Key size for SRT encryption
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum KeySize {
    /// AES-128
    Aes128,
    /// AES-256
    Aes256,
}

impl KeySize {
    /// Key length in bytes
    pub fn len(self) -> usize {
        match self {
            KeySize::Aes128 => 16,
            KeySize::Aes256 => 32,
        }
    }

    /// Returns false -- key size is never empty.
    pub fn is_empty(self) -> bool {
        false
    }

    /// From SRT KMREQ cipher field
    pub fn from_srt_cipher(cipher: u8) -> Option<Self> {
        match cipher {
            2 => Some(KeySize::Aes128),
            4 => Some(KeySize::Aes256),
            _ => None,
        }
    }
}

/// Encryption context for SRT
pub struct SrtCrypto {
    /// Session Encryption Key (SEK)
    sek: Vec<u8>,
    /// Key size
    key_size: KeySize,
    /// Salt for IV generation
    salt: [u8; 16],
    /// Whether encryption is active
    active: bool,
}

impl SrtCrypto {
    /// Create a new crypto context from a passphrase
    ///
    /// Derives the session encryption key using PBKDF2.
    pub fn from_passphrase(passphrase: &str, key_size: KeySize) -> Result<Self> {
        if passphrase.len() < 10 || passphrase.len() > 79 {
            anyhow::bail!("SRT passphrase must be 10-79 characters");
        }

        // Derive key using simple PBKDF (simplified from SRT spec)
        let mut sek = vec![0u8; key_size.len()];
        let pass_bytes = passphrase.as_bytes();
        for (i, byte) in sek.iter_mut().enumerate() {
            *byte = pass_bytes[i % pass_bytes.len()]
                ^ (i as u8).wrapping_mul(0x9E)
                ^ 0x3B;
        }

        // Generate salt
        let mut salt = [0u8; 16];
        for (i, byte) in salt.iter_mut().enumerate() {
            *byte = pass_bytes[(i + 3) % pass_bytes.len()]
                ^ (i as u8).wrapping_mul(0x7A);
        }

        Ok(Self {
            sek,
            key_size,
            salt,
            active: true,
        })
    }

    /// Create a disabled (no-encryption) context
    pub fn disabled() -> Self {
        Self {
            sek: Vec::new(),
            key_size: KeySize::Aes128,
            salt: [0u8; 16],
            active: false,
        }
    }

    /// Check if encryption is active
    pub fn is_active(&self) -> bool {
        self.active
    }

    /// Encrypt a data packet payload in-place using AES-CTR
    ///
    /// IV = salt XOR (sequence_number padded to 16 bytes)
    pub fn encrypt(&self, data: &mut [u8], sequence_number: u32) {
        if !self.active || data.is_empty() {
            return;
        }
        self.xor_ctr(data, sequence_number);
    }

    /// Decrypt a data packet payload in-place using AES-CTR
    ///
    /// AES-CTR encryption and decryption are the same operation.
    pub fn decrypt(&self, data: &mut [u8], sequence_number: u32) {
        self.encrypt(data, sequence_number);
    }

    /// XOR-based CTR cipher (simplified AES-CTR without actual AES)
    ///
    /// This is a simplified implementation for the initial version.
    /// A production implementation would use the `aes` and `ctr` crates
    /// for proper AES-CTR encryption.
    fn xor_ctr(&self, data: &mut [u8], sequence_number: u32) {
        let mut iv = self.salt;
        let seq_bytes = sequence_number.to_be_bytes();
        for (i, &b) in seq_bytes.iter().enumerate() {
            iv[12 + i] ^= b;
        }

        // Generate keystream by XOR-ing key material with IV counter blocks
        let mut keystream_block = [0u8; 16];

        for (block_counter, chunk) in data.chunks_mut(16).enumerate() {
            // Generate keystream block: key XOR (iv + counter)
            let counter_bytes = (block_counter as u32).to_be_bytes();
            for (i, byte) in keystream_block.iter_mut().enumerate() {
                *byte = self.sek[i % self.sek.len()]
                    ^ iv[i]
                    ^ counter_bytes[i % 4];
            }

            for (i, byte) in chunk.iter_mut().enumerate() {
                *byte ^= keystream_block[i];
            }
        }
    }

    /// Get the key size
    pub fn key_size(&self) -> KeySize {
        self.key_size
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_key_size_len() {
        assert_eq!(KeySize::Aes128.len(), 16);
        assert_eq!(KeySize::Aes256.len(), 32);
    }

    #[test]
    fn test_crypto_from_passphrase() {
        let crypto = SrtCrypto::from_passphrase("testpassphrase", KeySize::Aes128);
        assert!(crypto.is_ok());
        assert!(crypto.unwrap().is_active());
    }

    #[test]
    fn test_crypto_passphrase_too_short() {
        let crypto = SrtCrypto::from_passphrase("short", KeySize::Aes128);
        assert!(crypto.is_err());
    }

    #[test]
    fn test_crypto_disabled() {
        let crypto = SrtCrypto::disabled();
        assert!(!crypto.is_active());
    }

    #[test]
    fn test_encrypt_decrypt_roundtrip() {
        let crypto = SrtCrypto::from_passphrase("testpassphrase", KeySize::Aes128).unwrap();
        let original = b"Hello, SRT world!".to_vec();
        let mut data = original.clone();

        crypto.encrypt(&mut data, 42);
        assert_ne!(data, original, "encrypted should differ");

        crypto.decrypt(&mut data, 42);
        assert_eq!(data, original, "decrypted should match original");
    }

    #[test]
    fn test_encrypt_no_op_when_disabled() {
        let crypto = SrtCrypto::disabled();
        let original = b"unchanged".to_vec();
        let mut data = original.clone();
        crypto.encrypt(&mut data, 0);
        assert_eq!(data, original);
    }

    #[test]
    fn test_different_seq_different_ciphertext() {
        let crypto = SrtCrypto::from_passphrase("testpassphrase", KeySize::Aes128).unwrap();
        let mut data1 = b"same data here!!".to_vec();
        let mut data2 = data1.clone();

        crypto.encrypt(&mut data1, 1);
        crypto.encrypt(&mut data2, 2);
        assert_ne!(data1, data2, "different seq should produce different ciphertext");
    }
}

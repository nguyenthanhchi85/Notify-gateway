//! Secret encryption (AES-256-GCM), password hashing (Argon2id), API keys.

use aes_gcm::aead::{Aead, KeyInit, OsRng};
use aes_gcm::{AeadCore, Aes256Gcm, Key, Nonce};
use anyhow::{Result, anyhow};
use argon2::password_hash::{PasswordHash, PasswordHasher, PasswordVerifier, SaltString};
use argon2::Argon2;
use base64::Engine;
use base64::engine::general_purpose::{STANDARD, URL_SAFE_NO_PAD};
use rand::RngCore;
use sha2::{Digest, Sha256};

const VERSION_PREFIX: &str = "v1:";

#[derive(Clone)]
pub struct SecretBox {
    cipher: Aes256Gcm,
}

impl SecretBox {
    pub fn new(key: &[u8; 32]) -> Self {
        let key = Key::<Aes256Gcm>::from_slice(key);
        Self { cipher: Aes256Gcm::new(key) }
    }

    /// Encrypt a JSON value. Output: "v1:" + base64(nonce || ciphertext)
    pub fn encrypt_json(&self, value: &serde_json::Value) -> Result<String> {
        let plain = serde_json::to_vec(value)?;
        let nonce = Aes256Gcm::generate_nonce(&mut OsRng);
        let ct = self
            .cipher
            .encrypt(&nonce, plain.as_ref())
            .map_err(|_| anyhow!("encryption failed"))?;
        let mut out = nonce.to_vec();
        out.extend_from_slice(&ct);
        Ok(format!("{VERSION_PREFIX}{}", STANDARD.encode(out)))
    }

    pub fn decrypt_json(&self, data: &str) -> Result<serde_json::Value> {
        let b64 = data
            .strip_prefix(VERSION_PREFIX)
            .ok_or_else(|| anyhow!("unknown secret format"))?;
        let raw = STANDARD.decode(b64)?;
        if raw.len() < 12 {
            return Err(anyhow!("secret too short"));
        }
        let (nonce, ct) = raw.split_at(12);
        let plain = self
            .cipher
            .decrypt(Nonce::from_slice(nonce), ct)
            .map_err(|_| anyhow!("decryption failed (wrong MASTER_KEY?)"))?;
        Ok(serde_json::from_slice(&plain)?)
    }
}

pub fn hash_password(password: &str) -> Result<String> {
    let salt = SaltString::generate(&mut OsRng);
    Argon2::default()
        .hash_password(password.as_bytes(), &salt)
        .map(|h| h.to_string())
        .map_err(|e| anyhow!("hash error: {e}"))
}

pub fn verify_password(password: &str, hash: &str) -> bool {
    PasswordHash::new(hash)
        .map(|parsed| Argon2::default().verify_password(password.as_bytes(), &parsed).is_ok())
        .unwrap_or(false)
}

/// Generate a new API key: "ngw_" + 32 random bytes (base64url).
pub fn generate_api_key() -> String {
    let mut buf = [0u8; 32];
    rand::thread_rng().fill_bytes(&mut buf);
    format!("ngw_{}", URL_SAFE_NO_PAD.encode(buf))
}

pub fn sha256_hex(input: &str) -> String {
    hex::encode(Sha256::digest(input.as_bytes()))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn roundtrip_secret() {
        let b = SecretBox::new(&[7u8; 32]);
        let v = serde_json::json!({"bot_token": "123:abc"});
        let enc = b.encrypt_json(&v).unwrap();
        assert!(enc.starts_with("v1:"));
        assert!(!enc.contains("123:abc"));
        assert_eq!(b.decrypt_json(&enc).unwrap(), v);
        let other = SecretBox::new(&[8u8; 32]);
        assert!(other.decrypt_json(&enc).is_err());
    }

    #[test]
    fn password() {
        let h = hash_password("s3cret").unwrap();
        assert!(verify_password("s3cret", &h));
        assert!(!verify_password("wrong", &h));
    }

    #[test]
    fn api_key() {
        let k = generate_api_key();
        assert!(k.starts_with("ngw_"));
        assert_eq!(sha256_hex(&k).len(), 64);
    }
}

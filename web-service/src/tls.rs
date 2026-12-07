use anyhow::Context;
use base64::engine::general_purpose::STANDARD as base64_engine;
use base64::Engine;
use rustls::crypto::CryptoProvider;
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Once;

/// Builds a `ring`-backed `rustls` crypto provider that prefers 10-round
/// `TLS13_AES_128_GCM_SHA256` ahead of 14-round `TLS13_AES_256_GCM_SHA384`
/// while preserving all remaining TLS 1.3 and TLS 1.2 cipher suites.
pub(crate) fn preferred_crypto_provider() -> CryptoProvider {
    let mut provider = rustls::crypto::ring::default_provider();
    if let Some(pos) = provider
        .cipher_suites
        .iter()
        .position(|suite| *suite == rustls::crypto::ring::cipher_suite::TLS13_AES_128_GCM_SHA256)
    {
        let suite = provider.cipher_suites.remove(pos);
        provider.cipher_suites.insert(0, suite);
    }
    provider
}

/// Installs [`preferred_crypto_provider`] as the process-wide `rustls` default
/// if no provider has been installed yet.
pub(crate) fn install_preferred_crypto_provider() {
    static INSTALL_CRYPTO_PROVIDER: Once = Once::new();
    INSTALL_CRYPTO_PROVIDER.call_once(|| {
        let _ = preferred_crypto_provider().install_default();
    });
}

const DEFAULT_TLS_CERT_REL_PATH: &str = "../tls/local.wavey.ai/generated/fullchain.pem";
const DEFAULT_TLS_KEY_REL_PATH: &str = "../tls/local.wavey.ai/generated/privkey.pem";

pub fn default_tls_paths() -> (PathBuf, PathBuf) {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    (
        root.join(DEFAULT_TLS_CERT_REL_PATH),
        root.join(DEFAULT_TLS_KEY_REL_PATH),
    )
}

pub fn load_default_tls_base64() -> anyhow::Result<(String, String)> {
    let (cert_path, key_path) = default_tls_paths();
    load_tls_base64_from_paths(cert_path, key_path)
        .context("generate local TLS files with bash scripts/generate-local-tls.sh")
}

pub fn load_tls_base64_from_paths(
    cert_path: impl AsRef<Path>,
    key_path: impl AsRef<Path>,
) -> anyhow::Result<(String, String)> {
    let cert_pem = fs::read(cert_path.as_ref())
        .with_context(|| format!("failed to read cert PEM: {}", cert_path.as_ref().display()))?;
    let key_pem = fs::read(key_path.as_ref()).with_context(|| {
        format!(
            "failed to read private key PEM: {}",
            key_path.as_ref().display()
        )
    })?;
    Ok((
        base64_engine.encode(cert_pem),
        base64_engine.encode(key_pem),
    ))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn preferred_crypto_provider_orders_aes_128_gcm_first() {
        let provider = preferred_crypto_provider();
        assert_eq!(
            provider.cipher_suites.first(),
            Some(&rustls::crypto::ring::cipher_suite::TLS13_AES_128_GCM_SHA256)
        );
        assert!(provider
            .cipher_suites
            .contains(&rustls::crypto::ring::cipher_suite::TLS13_AES_256_GCM_SHA384));
        assert!(provider
            .cipher_suites
            .contains(&rustls::crypto::ring::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256));
    }
}

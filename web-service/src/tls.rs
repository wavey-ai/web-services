use crate::config::TlsProfile;
use anyhow::Context;
use base64::engine::general_purpose::STANDARD as base64_engine;
use base64::Engine;
use rustls::crypto::{aws_lc_rs, CryptoProvider};
use std::fs;
use std::path::{Path, PathBuf};
use std::sync::Once;

/// Builds an `aws-lc-rs`-backed `rustls` crypto provider with FIPS 203 hybrid
/// post-quantum key exchange (`X25519MLKEM768` first, then `SECP256R1MLKEM768`,
/// classical `X25519`/`P-256`/`P-384` fallbacks, and pure `MLKEM1024`/`MLKEM768`)
/// and cipher suites ordered according to [`TlsProfile`].
pub fn crypto_provider_for_profile(profile: TlsProfile) -> CryptoProvider {
    let mut provider = aws_lc_rs::default_provider();
    provider.kx_groups = vec![
        aws_lc_rs::kx_group::X25519MLKEM768,
        aws_lc_rs::kx_group::SECP256R1MLKEM768,
        aws_lc_rs::kx_group::X25519,
        aws_lc_rs::kx_group::SECP256R1,
        aws_lc_rs::kx_group::SECP384R1,
        aws_lc_rs::kx_group::MLKEM1024,
        aws_lc_rs::kx_group::MLKEM768,
    ];
    let preferred_order = match profile {
        TlsProfile::PqcStrict => [
            aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384,
            aws_lc_rs::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
            aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256,
        ],
        TlsProfile::LowCpu => [
            aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256,
            aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384,
            aws_lc_rs::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256,
        ],
    };
    for (insert_idx, target) in preferred_order.into_iter().enumerate() {
        if let Some(pos) = provider.cipher_suites.iter().position(|s| *s == target) {
            let suite = provider.cipher_suites.remove(pos);
            provider.cipher_suites.insert(insert_idx, suite);
        }
    }
    provider
}

/// Builds the default PQC (`TlsProfile::PqcStrict`) `aws-lc-rs` crypto provider.
pub fn preferred_crypto_provider() -> CryptoProvider {
    crypto_provider_for_profile(TlsProfile::PqcStrict)
}

/// Installs [`preferred_crypto_provider`] as the process-wide `rustls` default
/// if no provider has been installed yet.
pub fn install_preferred_crypto_provider() {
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
    use rustls::NamedGroup;

    #[test]
    fn preferred_crypto_provider_orders_pqc_and_256_bit_aead_first() {
        let provider = preferred_crypto_provider();
        assert_eq!(provider.kx_groups[0].name(), NamedGroup::X25519MLKEM768);
        assert_eq!(provider.kx_groups[1].name(), NamedGroup::secp256r1MLKEM768);
        assert!(provider
            .kx_groups
            .iter()
            .any(|g| g.name() == NamedGroup::MLKEM1024));
        assert_eq!(
            provider.cipher_suites.first(),
            Some(&aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384)
        );
        assert_eq!(
            provider.cipher_suites.get(1),
            Some(&aws_lc_rs::cipher_suite::TLS13_CHACHA20_POLY1305_SHA256)
        );
        assert!(provider
            .cipher_suites
            .contains(&aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256));
    }

    #[test]
    fn low_cpu_profile_keeps_pqc_kx_with_aes_128_gcm_first() {
        let provider = crypto_provider_for_profile(TlsProfile::LowCpu);
        assert_eq!(provider.kx_groups[0].name(), NamedGroup::X25519MLKEM768);
        assert_eq!(
            provider.cipher_suites.first(),
            Some(&aws_lc_rs::cipher_suite::TLS13_AES_128_GCM_SHA256)
        );
        assert!(provider
            .cipher_suites
            .contains(&aws_lc_rs::cipher_suite::TLS13_AES_256_GCM_SHA384));
    }
}

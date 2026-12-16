//! The TLS crypto provider: aws-lc-rs, selected once for the process.
//!
//! tonic and hyper-rustls take the process-default rustls provider when
//! one is installed and fall back to the one their crate features name
//! when none is. A dependency that names another provider feature
//! (`turbo-client`'s `tls` names `tonic/tls-ring`) makes that fallback
//! the other provider, so every place that builds TLS configuration asks
//! [`tls_provider`] first and takes no provider from crate features.

use std::sync::{Arc, OnceLock};

use rustls::crypto::CryptoProvider;

static SELECTED: OnceLock<Result<Arc<CryptoProvider>, String>> = OnceLock::new();

/// The provider every listener, channel and HTTPS client of this process
/// uses. The first call installs aws-lc-rs as the rustls process default.
/// A process where another provider was installed first is refused by
/// name, on this and every later call.
pub fn tls_provider() -> Result<Arc<CryptoProvider>, String> {
    SELECTED.get_or_init(select).clone()
}

fn select() -> Result<Arc<CryptoProvider>, String> {
    let installed = rustls::crypto::aws_lc_rs::default_provider().install_default();
    let default = CryptoProvider::get_default()
        .ok_or("rustls reports no process-default provider after an install")?;
    match installed {
        Ok(()) => Ok(Arc::clone(default)),
        Err(_) => Err(format!(
            "TLS needs the aws-lc-rs provider, but another rustls provider was installed \
             for this process first (key exchange groups {:?}); remove that \
             `CryptoProvider::install_default` call",
            key_exchange_groups(default)
        )),
    }
}

/// The names of a provider's key exchange groups, in preference order.
pub fn key_exchange_groups(provider: &CryptoProvider) -> Vec<rustls::NamedGroup> {
    provider.kx_groups.iter().map(|g| g.name()).collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_selected_provider_is_aws_lc_rs_and_the_process_default() {
        let provider = tls_provider().unwrap();
        let default = CryptoProvider::get_default().unwrap();
        assert!(Arc::ptr_eq(&provider, default));
        let aws = rustls::crypto::aws_lc_rs::default_provider();
        assert_eq!(key_exchange_groups(&provider), key_exchange_groups(&aws));
        assert!(key_exchange_groups(&provider).contains(&rustls::NamedGroup::X25519MLKEM768));
        let suites =
            |p: &CryptoProvider| -> Vec<_> { p.cipher_suites.iter().map(|s| s.suite()).collect() };
        assert_eq!(suites(&provider), suites(&aws));
        assert!(Arc::ptr_eq(&tls_provider().unwrap(), default));
    }
}

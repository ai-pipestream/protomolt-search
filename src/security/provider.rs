//! The TLS crypto provider: aws-lc-rs, selected once for the process.
//!
//! tonic and hyper-rustls take the process-default rustls provider when
//! one is installed and fall back to the one their crate features name
//! when none is. A dependency that names another provider feature
//! (`turbo-client`'s `tls` names `tonic/tls-ring`) makes that fallback
//! the other provider, so each place in this crate that builds TLS
//! configuration asks [`tls_provider`] first. A generated client's
//! `connect` to an `https://` address builds its own configuration inside
//! tonic and is outside that rule until `ring` leaves the build.

use std::sync::{Arc, OnceLock};

use rustls::crypto::CryptoProvider;

static SELECTED: OnceLock<Result<Arc<CryptoProvider>, String>> = OnceLock::new();

/// The provider every listener, channel and HTTPS client of this process
/// uses. The first call installs aws-lc-rs as the rustls process default.
/// A default installed earlier is accepted when it offers the same key
/// exchange groups and cipher suites as aws-lc-rs; any other is refused by
/// name, on this and every later call.
pub fn tls_provider() -> Result<Arc<CryptoProvider>, String> {
    SELECTED.get_or_init(select).clone()
}

fn select() -> Result<Arc<CryptoProvider>, String> {
    let wanted = rustls::crypto::aws_lc_rs::default_provider();
    // A failed install hands back the provider it was given, so the one
    // that won is read from the process default either way.
    let ours = wanted.clone().install_default().is_ok();
    let installed = CryptoProvider::get_default()
        .cloned()
        .ok_or_else(no_default)?;
    if ours {
        return Ok(installed);
    }
    if key_exchange_groups(&installed) == key_exchange_groups(&wanted)
        && cipher_suites(&installed) == cipher_suites(&wanted)
    {
        return Ok(installed);
    }
    Err(format!(
        "TLS needs the aws-lc-rs provider, but a rustls provider with other algorithms \
         was installed for this process first (key exchange groups {:?}); remove that \
         `CryptoProvider::install_default` call",
        key_exchange_groups(&installed)
    ))
}

fn no_default() -> String {
    "rustls reports no process-default provider after an install".into()
}

fn cipher_suites(provider: &CryptoProvider) -> Vec<rustls::CipherSuite> {
    provider.cipher_suites.iter().map(|s| s.suite()).collect()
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
        let aws = rustls::crypto::aws_lc_rs::default_provider();
        assert_eq!(key_exchange_groups(&provider), key_exchange_groups(&aws));
        assert!(key_exchange_groups(&provider).contains(&rustls::NamedGroup::X25519MLKEM768));
        assert_eq!(cipher_suites(&provider), cipher_suites(&aws));
        let default = CryptoProvider::get_default().unwrap();
        assert_eq!(key_exchange_groups(default), key_exchange_groups(&aws));
    }
}

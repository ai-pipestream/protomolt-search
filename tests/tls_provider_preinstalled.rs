//! An embedder that installed stock aws-lc-rs as the rustls process
//! default before this crate built any TLS is accepted: the selection
//! returns that installed provider. One test, for the install order.
#![cfg(feature = "tls")]

use pipestream_search::security::{key_exchange_groups, tls_provider};

#[test]
fn a_preinstalled_aws_lc_rs_default_is_accepted() {
    rustls::crypto::aws_lc_rs::default_provider()
        .install_default()
        .unwrap();
    let default = rustls::crypto::CryptoProvider::get_default().unwrap();
    let selected = tls_provider().unwrap();
    assert!(std::sync::Arc::ptr_eq(&selected, default));
    assert!(key_exchange_groups(&selected).contains(&rustls::NamedGroup::X25519MLKEM768));
}

//! A process whose rustls default offers other algorithms than the
//! provider this crate selects gets the same named error from the public
//! TLS configuration builders: the server and client configs, the channel
//! helper, the `turbo-kserve` call policy and the analysis endpoint config.
//! One test, so the foreign provider is installed before anything in this
//! process builds TLS.
#![cfg(feature = "tls")]

use pipestream_search::security::{apply_client_tls, tls_provider, ClientTls, ServerTls};
use pipestream_search::turbo_bridge::{KserveCallPolicy, MtlsClientMaterial};

const PEM: &[u8] = b"-----BEGIN CERTIFICATE-----\n-----END CERTIFICATE-----\n";

fn foreign_provider() -> rustls::crypto::CryptoProvider {
    let mut provider = rustls::crypto::aws_lc_rs::default_provider();
    provider
        .kx_groups
        .retain(|group| group.name() == rustls::NamedGroup::secp384r1);
    provider
}

#[test]
fn a_foreign_process_default_refuses_the_tls_builders() {
    foreign_provider().install_default().unwrap();
    let refusal = tls_provider().unwrap_err();
    assert!(refusal.contains("aws-lc-rs"), "{refusal}");
    assert!(refusal.contains("secp384r1"), "{refusal}");
    assert_eq!(tls_provider().unwrap_err(), refusal);

    let server = ServerTls {
        cert_pem: PEM.to_vec(),
        key_pem: PEM.to_vec(),
        client_ca_pem: None,
    };
    assert_eq!(server.server_config(true).unwrap_err(), refusal);

    let client = ClientTls {
        ca_pem: PEM.to_vec(),
        identity_pem: None,
        domain: None,
    };
    assert_eq!(client.client_config().unwrap_err(), refusal);
    let endpoint = tonic::transport::Endpoint::from_static("https://127.0.0.1:1");
    assert_eq!(
        apply_client_tls(endpoint, Some(&client)).unwrap_err(),
        refusal
    );

    let options = pipestream_search::analyzer::RemoteCallOptions {
        tls: Some(client.clone()),
        ..Default::default()
    };
    let status = pipestream_search::analyzer::remote_endpoint_config_for("127.0.0.1:1", &options)
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert_eq!(status.message(), refusal);

    let policy = KserveCallPolicy {
        bearer_token: None,
        mtls: Some(MtlsClientMaterial {
            server_ca_pem: PEM.to_vec(),
            client_identity_pem: None,
            domain_name: None,
        }),
    };
    let status = policy
        .endpoint_config(
            "https://127.0.0.1:1",
            turbo_client::RemotePriority::Interactive,
            None,
        )
        .unwrap_err();
    assert_eq!(status.code(), tonic::Code::FailedPrecondition);
    assert_eq!(status.message(), refusal);

    let default = rustls::crypto::CryptoProvider::get_default().unwrap();
    assert_eq!(
        pipestream_search::security::key_exchange_groups(default),
        vec![rustls::NamedGroup::secp384r1]
    );
}

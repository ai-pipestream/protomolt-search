use std::sync::Arc;
use std::time::{Duration, Instant};

use super::pool::{channel, model_connection, runtime_channel_pool};

/// A server that no other test names. A call that fails anywhere in this process drops the
/// channels to its server from the pools of all runtimes.
fn server(port: u16) -> turbo_client::RemoteEndpointConfig {
    turbo_client::RemoteEndpointConfig::new(format!("http://127.0.0.1:{port}"))
}

#[test]
fn runtime_shutdown_releases_even_an_unpolled_pool_owner() {
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let weak = runtime.block_on(async {
        let first = runtime_channel_pool().unwrap();
        let second = runtime_channel_pool().unwrap();
        assert!(Arc::ptr_eq(&first, &second));
        let _channel = channel(&server(12344)).unwrap();
        assert_eq!(first.lock().unwrap().analysis.len(), 1);
        Arc::downgrade(&first)
    });
    assert!(weak.upgrade().is_some(), "the runtime owns the idle pool");
    drop(runtime);
    // Whoever drops the channels to an unhealthy server holds each pool while it looks.
    let begun = Instant::now();
    while weak.strong_count() > 0 {
        let is_late = begun.elapsed() > Duration::from_secs(10);
        assert!(!is_late, "shutdown must release cached channels");
        std::thread::yield_now();
    }
}

#[test]
fn channels_outside_a_runtime_refuse_instead_of_panicking() {
    let error = channel(&server(12344)).unwrap_err();
    assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    assert!(error.message().contains("Tokio runtime"));
}

/// The channels to the other servers are well, and dialing them anew costs time.
#[tokio::test]
async fn only_the_channels_of_an_unhealthy_server_are_dropped() {
    let (unhealthy, other) = (server(12345), server(12346));
    let left = || {
        let pool = runtime_channel_pool().unwrap();
        let channels = pool.lock().unwrap();
        (channels.analysis.len(), channels.models.len())
    };
    // TLS or the caller can name the same server in other ways.
    for named in [
        "http://127.0.0.1:12345",
        "127.0.0.1:12345",
        "https://127.0.0.1:12345/",
    ] {
        channel(&unhealthy).unwrap();
        channel(&other).unwrap();
        model_connection(&unhealthy).unwrap();
        model_connection(&other).unwrap();
        assert_eq!(left(), (2, 2));
        let before = super::turbo_pool_generation();
        super::evict_unhealthy_turbo_channel(named);
        assert_eq!(left(), (1, 1), "{named}");
        assert!(super::turbo_pool_generation() > before);
    }
}

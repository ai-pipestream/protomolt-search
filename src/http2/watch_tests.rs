use std::future::poll_fn;

use tokio::io::AsyncWriteExt;
use tokio::net::TcpListener;
use tokio::time::advance;

use super::*;

const LIMIT: Duration = Duration::from_secs(20);

/// Both ends of a connection, and a watch on the first that finds nobody to ask.
async fn watched() -> (TcpStream, TcpStream, Watching) {
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let near = TcpStream::connect(listener.local_addr().unwrap());
    let (near, far) = tokio::join!(near, listener.accept());
    let peer = Endpoint::from_static("http://127.0.0.1:1");
    let watch = Watch { peer, limit: LIMIT };
    (near.unwrap(), far.unwrap().0, watch.begin())
}

/// Whether the connection is dead at one look now.
async fn is_dead(watching: &mut Watching, tcp: &TcpStream) -> bool {
    poll_fn(|cx| Poll::Ready(watching.poll_dead(tcp, cx).is_ready())).await
}

#[tokio::test(start_paused = true)]
async fn a_silent_connection_is_dead_once_a_ping_has_waited_for_the_limit() {
    let (tcp, _far, mut watching) = watched().await;
    for second in 1..22 {
        advance(LOOK).await;
        assert!(!is_dead(&mut watching, &tcp).await, "after {second} s");
    }
    advance(LOOK).await;
    assert!(is_dead(&mut watching, &tcp).await);
}

/// The process did not run for a minute, and what its peers said meanwhile may only be on
/// its way to it now.
#[tokio::test(start_paused = true)]
async fn a_host_that_stood_still_has_heard_no_silence() {
    let (tcp, _far, mut watching) = watched().await;
    advance(3 * LIMIT).await;
    assert!(!is_dead(&mut watching, &tcp).await);
    assert_eq!(watching.silent, LOOK);
}

/// Bytes that nobody has read count, too: the reader can be busy.
#[tokio::test(start_paused = true)]
async fn a_word_of_the_peer_ends_the_silence() {
    let (tcp, mut far, mut watching) = watched().await;
    for _ in 1..20 {
        advance(LOOK).await;
        assert!(!is_dead(&mut watching, &tcp).await);
    }
    far.write_all(b"here").await.unwrap();
    far.flush().await.unwrap();
    advance(LOOK).await;
    assert!(!is_dead(&mut watching, &tcp).await);
    assert_eq!(watching.silent, Duration::ZERO);
}

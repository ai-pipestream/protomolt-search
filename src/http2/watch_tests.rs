use std::future::poll_fn;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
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

/// What a proxy has taken needs its time on a slow line behind it. A peer that is gone
/// confirms nothing, and is not waited for.
#[tokio::test]
async fn only_a_proxy_that_answers_is_waited_for() {
    let (_tcp, _far, mut watching) = watched().await;
    watching.on_its_way = 10 * SLOWEST;
    assert_eq!(watching.behind_a_proxy(false).as_secs(), 10);
    assert_eq!(watching.behind_a_proxy(true), Duration::ZERO);
}

/// The other end is there, with room or without.
#[tokio::test]
async fn an_end_that_takes_nothing_still_answers() {
    let (tcp, _far, mut watching) = watched().await;
    tcp.writable().await.unwrap();
    while let Ok(bytes) = tcp.try_write(&[0; 64 << 10]) {
        watching.written += bytes as u64;
    }
    let answers = async {
        while is_unanswered(&tcp) {
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    };
    let answers = tokio::time::timeout(Duration::from_secs(10), answers).await;
    answers.expect("it is taken for a peer that is gone");
    assert!(queued(&tcp).1 > 0);
}

/// It is counted as if the line was the slowest, and no peer takes more than its window.
#[tokio::test(start_paused = true)]
async fn what_is_on_its_way_arrives_in_time() {
    let (tcp, _far, mut watching) = watched().await;
    watching.written = 3 * SLOWEST;
    let mut left = Vec::new();
    for _ in 0..4 {
        advance(LOOK).await;
        assert!(!is_dead(&mut watching, &tcp).await);
        left.push(watching.on_its_way / SLOWEST);
    }
    assert_eq!(left, [3, 2, 1, 0]);
    watching.written += 1 << 40;
    advance(LOOK).await;
    assert!(!is_dead(&mut watching, &tcp).await);
    assert_eq!(watching.on_its_way, u64::from(crate::H2_CONN_WINDOW));
}

/// Bytes that wait behind others show that the line is only slow, as long as some of them
/// arrive. The last ones show nothing: what follows them could be answered.
#[tokio::test(start_paused = true)]
async fn a_queue_that_moves_ends_the_silence_until_it_is_empty() {
    let (tcp, mut far, mut watching) = watched().await;
    tcp.writable().await.unwrap();
    while let Ok(bytes) = tcp.try_write(&[0; 64 << 10]) {
        watching.written += bytes as u64;
    }
    advance(LOOK).await;
    assert!(!is_dead(&mut watching, &tcp).await);
    let waits = queued(&tcp).1;
    assert!(waits > 0 && watching.silent == LOOK);
    let mut left = watching.written;
    let mut buffer = vec![0; 64 << 10];
    while queued(&tcp).1 == waits {
        left -= far.read(&mut buffer).await.unwrap() as u64;
    }
    assert!(queued(&tcp).1 > 0);
    advance(LOOK).await;
    assert!(!is_dead(&mut watching, &tcp).await);
    assert_eq!(watching.silent, Duration::ZERO);
    while left > 0 {
        left -= far.read(&mut buffer).await.unwrap() as u64;
    }
    while queued(&tcp).1 > 0 {
        std::thread::sleep(Duration::from_millis(1));
    }
    advance(LOOK).await;
    assert!(!is_dead(&mut watching, &tcp).await);
    assert_eq!(watching.silent, LOOK);
}

use std::future::poll_fn;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;

use super::*;

/// The verdicts on `later` looks after one that found `before` attempts without an answer,
/// up to the first that decides.
fn verdict(before: u8, later: &[u8]) -> (usize, Verdict) {
    let mut doubt = Doubt::new(before);
    for (look, now) in later.iter().enumerate() {
        match doubt.judge(*now) {
            Verdict::Open => {}
            decided => return (look, decided),
        }
    }
    (later.len(), Verdict::Open)
}

#[tokio::test]
async fn it_takes_three_attempts_and_one_since_the_peer_came() {
    use Verdict::{Alive, Dead, Open};

    // Asked for the first time, a second apart. The third gets its time for an answer.
    assert_eq!(verdict(0, &[1, 2, 3, 3]), (3, Dead));
    assert_eq!(verdict(0, &[1, 2, 2, 2, 2]), (5, Open));
    // It has not been tried since the peer came, however often before.
    assert_eq!(verdict(7, &[7, 7, 7, 7]), (4, Open));
    assert_eq!(verdict(7, &[7, 7, 8, 8]), (3, Dead));
    // An answer sets the count back.
    assert_eq!(verdict(7, &[7, 8, 0]), (2, Alive));
    assert_eq!(verdict(0, &[1, 2, 3, 0]), (3, Alive));
    assert_eq!(verdict(0, &[1, 2, 3, 1]), (3, Alive));
    // Each question was answered between two looks.
    assert_eq!(verdict(0, &[0, 0, 0]), (2, Alive));
    assert_eq!(verdict(0, &[0, 0, 1, 2]), (4, Open));
}

struct Host {
    listener: TcpListener,
    guests: Guests,
}

impl Host {
    async fn new() -> Self {
        Self {
            listener: TcpListener::bind("127.0.0.1:0").await.unwrap(),
            guests: Guests::default(),
        }
    }

    /// Both ends of a new connection.
    async fn guest(&self) -> (TcpStream, Accepted) {
        let guest = TcpStream::connect(self.listener.local_addr().unwrap());
        let (guest, accepted) = tokio::join!(guest, self.listener.accept());
        let (tcp, peer) = accepted.unwrap();
        (guest.unwrap(), self.guests.welcome(tcp, peer.ip()))
    }
}

/// `accepted` once it no longer has a doubt, which takes some seconds.
async fn cleared(accepted: &mut Accepted) {
    let cleared = poll_fn(|cx| match accepted.poll_dead(cx) {
        Poll::Ready(error) => panic!("{error}"),
        Poll::Pending if accepted.doubt.is_none() => Poll::Ready(()),
        Poll::Pending => Poll::Pending,
    });
    let cleared = tokio::time::timeout(Duration::from_secs(20), cleared).await;
    cleared.expect("a peer that is there is still in doubt");
}

#[tokio::test]
async fn a_peer_is_forgotten_with_its_last_connection() {
    let host = Host::new().await;
    let (_, first) = host.guest().await;
    let (_, second) = host.guest().await;
    drop(first);
    assert_eq!(host.guests.open().values().map(Vec::len).sum::<usize>(), 1);
    drop(second);
    assert!(host.guests.open().is_empty());
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn a_dead_connection_ends_once_its_peer_comes_again() {
    let host = Host::new().await;
    let (idle, mut idle_here) = host.guest().await;
    let (reading, mut reading_here) = host.guest().await;
    let (other, mut other_here) = host.guest().await;
    for accepted in [&mut idle_here, &mut reading_here] {
        cleared(accepted).await;
    }
    crate::tcp_state::cut_off(&idle);
    crate::tcp_state::cut_off(&reading);
    // This one has something on its way, so the kernel sends that instead of a question.
    reading_here.write_all(b"an answer").await.unwrap();
    assert!(idle_here.doubt.is_none() && reading_here.doubt.is_none());

    let (_again, mut again_here) = host.guest().await;
    let mut buffer = [0; 1];
    let (idle_ends, reading_ends) = tokio::time::timeout(Duration::from_secs(20), async {
        let mut one = [0; 1];
        tokio::join!(idle_here.read(&mut buffer), reading_here.read(&mut one))
    })
    .await
    .expect("a dead connection stays open");
    for ended in [idle_ends, reading_ends] {
        assert_eq!(ended.unwrap_err().kind(), io::ErrorKind::TimedOut);
    }

    // The peer is there on the other two.
    cleared(&mut other_here).await;
    for (mut far, here) in [(other, &mut other_here), (_again, &mut again_here)] {
        far.write_all(b"!").await.unwrap();
        assert_eq!(here.read(&mut buffer).await.unwrap(), 1);
    }
}

/// It has taken all it has room for and reads nothing.
#[tokio::test]
async fn a_peer_that_takes_nothing_keeps_its_connection() {
    let host = Host::new().await;
    let (mut far, mut here) = host.guest().await;
    let sent = poll_fn(|cx| {
        let mut sent = 0;
        while let Poll::Ready(bytes) = Pin::new(&mut here).poll_write(cx, &[7; 64 << 10]) {
            sent += bytes.unwrap();
        }
        Poll::Ready(sent)
    })
    .await;
    let _again = host.guest().await;
    cleared(&mut here).await;
    let (_, read) = tokio::join!(here.shutdown(), async {
        let mut read = Vec::new();
        far.read_to_end(&mut read).await.unwrap();
        read
    });
    assert!(read.len() >= sent);
}

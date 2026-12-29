//! The two ways a shard is made slow.

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream, UdpSocket};
use tokio::sync::mpsc;
use tokio::time::Instant;

/// A process that is stopped three milliseconds in every four, until this is
/// dropped.
pub struct Busy {
    done: Arc<AtomicBool>,
    thread: Option<std::thread::JoinHandle<()>>,
}

impl Busy {
    pub fn start(pid: i32) -> Self {
        let done = Arc::new(AtomicBool::new(false));
        let stop = Arc::clone(&done);
        let signal = move |signal| {
            // SAFETY: `kill` takes no pointers, and `pid` is a child that
            // this process has not waited for, so the number is still its.
            let sent = unsafe { libc::kill(pid, signal) };
            assert_eq!(sent, 0, "the slow shard is gone");
        };
        let thread = std::thread::spawn(move || {
            while !stop.load(Ordering::Relaxed) {
                signal(libc::SIGSTOP);
                std::thread::sleep(Duration::from_millis(3));
                signal(libc::SIGCONT);
                std::thread::sleep(Duration::from_millis(1));
            }
        });
        Self {
            done,
            thread: Some(thread),
        }
    }
}

impl Drop for Busy {
    fn drop(&mut self) {
        self.done.store(true, Ordering::Relaxed);
        if let Some(thread) = self.thread.take() {
            thread.join().expect("the slow shard ran to the end");
        }
    }
}

/// An address in front of a shard that passes everything on `delay` later,
/// in both directions. It delays, and does not limit how much passes.
pub struct FarLink;

impl FarLink {
    /// The address to use in place of `shard`.
    pub async fn start(shard: &str, delay: Duration) -> String {
        let shard = shard.trim_start_matches("http://").to_string();
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("a free port");
        let addr = listener.local_addr().expect("a bound port");
        // Floors go to the port of the shard's address as datagrams.
        let floors = UdpSocket::bind(addr).await.expect("the port as UDP");
        tokio::spawn(pass_datagrams(floors, shard.clone(), delay));
        tokio::spawn(async move {
            loop {
                let (near, _) = listener.accept().await.expect("accept");
                let far = TcpStream::connect(&shard).await.expect("the shard is up");
                near.set_nodelay(true).expect("nodelay");
                far.set_nodelay(true).expect("nodelay");
                let (from_near, to_near) = near.into_split();
                let (from_far, to_far) = far.into_split();
                tokio::spawn(pass_bytes(from_near, to_far, delay));
                tokio::spawn(pass_bytes(from_far, to_near, delay));
            }
        });
        format!("http://{addr}")
    }
}

async fn pass_bytes(mut from: OwnedReadHalf, mut to: OwnedWriteHalf, delay: Duration) {
    let (tx, mut rx) = mpsc::unbounded_channel::<(Instant, Vec<u8>)>();
    tokio::spawn(async move {
        while let Some((due, bytes)) = rx.recv().await {
            tokio::time::sleep_until(due).await;
            if to.write_all(&bytes).await.is_err() {
                return;
            }
        }
    });
    let mut buffer = vec![0; 64 * 1024];
    while let Ok(read @ 1..) = from.read(&mut buffer).await {
        if tx
            .send((Instant::now() + delay, buffer[..read].to_vec()))
            .is_err()
        {
            return;
        }
    }
}

async fn pass_datagrams(from: UdpSocket, shard: String, delay: Duration) {
    let to = Arc::new(UdpSocket::bind("127.0.0.1:0").await.expect("a free port"));
    let mut buffer = vec![0; 2_048];
    while let Ok((read, _)) = from.recv_from(&mut buffer).await {
        let (to, shard, datagram) = (Arc::clone(&to), shard.clone(), buffer[..read].to_vec());
        tokio::spawn(async move {
            tokio::time::sleep(delay).await;
            // A lost datagram is what the floor lane allows for.
            let _ = to.send_to(&datagram, &shard).await;
        });
    }
}

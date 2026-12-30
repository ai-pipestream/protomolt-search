//! A line between a client and a server that can be slow, be cut off, or lose the
//! connections that are open on it without a word to either end.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::sync::watch;

/// What a line does with the bytes of its connections.
#[derive(Clone, Copy, Default)]
pub struct State {
    /// So many of its connections, the first ones, swallow everything.
    pub dead: usize,
    /// All of its connections hold everything back.
    pub cut: bool,
    /// So many of its connections, the first ones, still hold everything back. TCP waits
    /// before it sends again what was lost, for longer the longer the line was cut off.
    pub late: usize,
}

/// A line to a server.
pub struct Line {
    pub addr: String,
    connections: Arc<AtomicUsize>,
}

impl Line {
    /// Each connection passes on `rate` bytes a second to the server, if there is one, and
    /// does what `state` says.
    pub async fn to(server: &str, rate: Option<usize>, state: watch::Receiver<State>) -> Self {
        let server = server.trim_start_matches("http://").to_string();
        let gate = tokio::net::TcpSocket::new_v4().unwrap();
        // What waits for a slow line waits with the sender.
        gate.set_recv_buffer_size(64 << 10).unwrap();
        gate.bind("127.0.0.1:0".parse().unwrap()).unwrap();
        let gate = gate.listen(64).unwrap();
        let addr = format!("http://{}", gate.local_addr().unwrap());
        let connections = Arc::new(AtomicUsize::new(0));
        let count = Arc::clone(&connections);
        tokio::spawn(async move {
            loop {
                let (near, _) = gate.accept().await.unwrap();
                let number = count.fetch_add(1, Ordering::SeqCst);
                let far = tokio::net::TcpStream::connect(&server).await.unwrap();
                near.set_nodelay(true).unwrap();
                far.set_nodelay(true).unwrap();
                let (from_client, to_client) = near.into_split();
                let (from_server, to_server) = far.into_split();
                tokio::spawn(pass(from_client, to_server, number, rate, state.clone()));
                tokio::spawn(pass(from_server, to_client, number, None, state.clone()));
            }
        });
        Self { addr, connections }
    }

    /// How many it has taken.
    pub fn connections(&self) -> usize {
        self.connections.load(Ordering::SeqCst)
    }
}

async fn pass(
    mut from: OwnedReadHalf,
    mut to: OwnedWriteHalf,
    number: usize,
    rate: Option<usize>,
    mut state: watch::Receiver<State>,
) {
    let mut buffer = vec![0; rate.map_or(64 << 10, |rate| rate / 20)];
    loop {
        let read = from.read(&mut buffer).await.unwrap_or(0);
        let passes = |state: &State| !state.cut && number >= state.late;
        state.wait_for(passes).await.unwrap();
        if number < state.borrow().dead {
            // Neither end hears that the other one has closed it.
            let mut void = tokio::io::sink();
            let _ = tokio::io::copy(&mut from, &mut void).await;
            return std::future::pending().await;
        }
        if read == 0 || to.write_all(&buffer[..read]).await.is_err() {
            return;
        }
        if let Some(rate) = rate {
            tokio::time::sleep(Duration::from_secs_f64(read as f64 / rate as f64)).await;
        }
    }
}

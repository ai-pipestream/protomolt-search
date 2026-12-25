//! A peer that takes a call and never answers it, for calls that have to end
//! at their deadline.

use std::fmt::Debug;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::AsyncReadExt;
use tonic::{Code, Status};

/// How long the first call may take. It is what the test waits on a machine
/// that is not busy.
const FIRST: Duration = Duration::from_millis(500);

/// A call that still runs so long after its deadline does not end at it, and
/// one that reaches no peer in this time does not try to.
const FAR_BEYOND: Duration = Duration::from_secs(60);

/// The deadline `after` from now, in microseconds since the epoch.
pub fn deadline_in(after: Duration) -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    (now + after).as_micros() as u64
}

/// See that `call`, given the address of a peer and a deadline, reaches the
/// peer, hears nothing from it, and ends at the deadline.
///
/// The deadline is a time of day, so it runs while the call is still on its
/// way, and on a busy machine it can pass before the peer has heard anything.
/// The call is right to end then, but that shows nothing about a peer that
/// stalls. So the call is made anew, to a new peer and with twice the time,
/// until a peer was asked. Every one of them has to end at its deadline.
pub async fn ends_at_its_deadline<T: Debug>(call: impl AsyncFn(String, u64) -> Result<T, Status>) {
    let mut limit = FIRST;
    while !asked_and_ended(&call, limit).await {
        limit *= 2;
        assert!(limit < FAR_BEYOND, "no call reached its peer");
    }
}

/// Make `call` with `limit` to go. Whether the peer was asked before the call
/// ended.
async fn asked_and_ended<T: Debug>(
    call: &impl AsyncFn(String, u64) -> Result<T, Status>,
    limit: Duration,
) -> bool {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let peer = async {
        let (mut connection, _) = listener.accept().await.unwrap();
        connection.read_u8().await.unwrap();
        connection
    };
    let made = Instant::now();
    let call = tokio::time::timeout(limit + FAR_BEYOND, call(address, deadline_in(limit)));
    tokio::pin!(call);
    let (connection, ended) = tokio::select! {
        connection = peer => (Some(connection), call.await),
        ended = &mut call => (None, ended),
    };
    let took = made.elapsed();
    let refusal = ended.expect("the call ends at its deadline").unwrap_err();
    assert_eq!(refusal.code(), Code::DeadlineExceeded, "{refusal}");
    assert!(took >= limit, "ended after {took:?} of {limit:?}");
    connection.is_some()
}

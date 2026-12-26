//! A peer that takes a call and never answers it, for calls that have to end
//! at their deadline.

use std::fmt::Debug;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use tokio::io::AsyncReadExt;
use tokio::runtime::{Handle, RuntimeFlavor};
use tonic::{Code, Status};

/// How long the first call may take. It is what the test waits on a machine
/// that is not busy.
const FIRST: Duration = Duration::from_millis(500);

/// A call that reaches no peer in this time does not try to.
const ENOUGH_TO_ASK: Duration = Duration::from_secs(60);

/// Turns of the runtime that a call has to end in once its time is up. It
/// needs a few, for its timers and for the tasks that it waits for. Turns and
/// not time, because on a busy machine a single one can take seconds.
const TURNS_TO_END: usize = 1000;

/// The deadline `after` from now, in microseconds since the epoch.
pub fn deadline_in(after: Duration) -> u64 {
    let now = SystemTime::now().duration_since(UNIX_EPOCH).unwrap();
    (now + after).as_micros() as u64
}

/// See that `call`, given the address of a peer and a deadline, reaches the
/// peer, hears nothing from it, and ends at the deadline. Each call has a new
/// peer.
pub async fn ends_at_its_deadline<T: Debug>(call: impl AsyncFn(String, u64) -> Result<T, Status>) {
    until_one_has_asked(async |limit| asked_and_ended(&call, limit).await).await;
}

/// Make calls until one has asked its peer before its deadline passed.
/// `asked_and_ended` makes one that has `limit` to go, sees that it ends at
/// its deadline, and says whether the peer was asked.
///
/// The deadline is a time of day, so it runs while the call is still on its
/// way, and on a busy machine it can pass before the peer has heard anything.
/// The call is right to end then, but that shows nothing about a peer that
/// stalls, so the next one gets twice the time.
pub async fn until_one_has_asked(asked_and_ended: impl AsyncFn(Duration) -> bool) {
    let mut limit = FIRST;
    while !asked_and_ended(limit).await {
        limit *= 2;
        assert!(limit < ENOUGH_TO_ASK, "no call reached its peer");
    }
}

async fn asked_and_ended<T: Debug>(
    call: &impl AsyncFn(String, u64) -> Result<T, Status>,
    limit: Duration,
) -> bool {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let address = format!("http://{}", listener.local_addr().unwrap());
    let peer = async {
        let (mut connection, _) = listener.accept().await.unwrap();
        // A call that connects and ends before it has said anything has not
        // asked.
        match connection.read_u8().await {
            Ok(_) => connection,
            Err(_) => std::future::pending().await,
        }
    };
    let call = expires_after(limit, async |deadline| call(address, deadline).await);
    tokio::pin!(call);
    tokio::select! {
        _connection = peer => {
            call.await;
            true
        }
        () = &mut call => false,
    }
}

/// See that `call` ends at the deadline it is given, `limit` from now, and
/// with that reason. Everything the call waits for has to run on the runtime of
/// the test, which has one thread.
pub async fn expires_after<T: Debug>(
    limit: Duration,
    call: impl AsyncFnOnce(u64) -> Result<T, Status>,
) {
    let runtime = Handle::current().runtime_flavor();
    assert_eq!(runtime, RuntimeFlavor::CurrentThread);
    let made = Instant::now();
    let call = call(deadline_in(limit));
    // Begun once the call has set its own timer, so it cannot end before that.
    let time_is_up = async {
        tokio::time::sleep(limit).await;
        for _ in 0..TURNS_TO_END {
            tokio::task::yield_now().await;
        }
    };
    let ended = tokio::select! {
        biased;
        ended = call => ended,
        () = time_is_up => panic!("the call goes on after its deadline"),
    };
    let took = made.elapsed();
    let refusal = ended.unwrap_err();
    assert_eq!(refusal.code(), Code::DeadlineExceeded, "{refusal}");
    assert!(took >= limit, "ended after {took:?} of {limit:?}");
}

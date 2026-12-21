//! The artifact fetch against a scripted repository, on the paused
//! clock: what it stages when a body runs long, when it gives up on a
//! quiet server, and how it spaces its attempts.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;

use super::*;
use crate::snapshot::scripted::{chunked_head, chunks, head, Repository, Step, LAST_CHUNK};

const BASE: &str = "http://repository.test/repo";
const ARTIFACT: &str = "http://repository.test/repo/vector.index";
/// The artifact's size by its manifest entry.
const SIZE: usize = 10_000;
/// Where the first reply of a resumed transfer stops.
const CUT: usize = 4_000;
/// The waits before attempts 2 to 8, in milliseconds.
const WAITS_MS: [u64; 7] = [500, 1_000, 2_000, 4_000, 8_000, 16_000, 30_000];

fn payload(len: usize) -> Vec<u8> {
    (0..len).map(|i| (i % 251) as u8).collect()
}

/// An empty staging directory for one test.
fn staging(label: &str) -> PathBuf {
    let dir = std::env::temp_dir().join(format!("snapshot-fetch-{label}-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    dir
}

/// A 200 that declares the whole artifact and delivers its first `CUT`
/// bytes.
fn first_part() -> Step {
    let mut reply = head("200 OK", "", SIZE);
    reply.extend_from_slice(&payload(SIZE)[..CUT]);
    Step::Send(reply)
}

/// A chunked reply that delivers `body[..pause]`, stays quiet for a
/// second, then delivers the rest. Whatever frames the client cuts the
/// body into, none spans the pause.
fn chunked_in_two(status: &str, headers: &str, body: &[u8], pause: usize) -> Vec<Step> {
    let mut first = chunked_head(status, headers);
    first.extend_from_slice(&chunks(&body[..pause]));
    let mut second = chunks(&body[pause..]);
    second.extend_from_slice(LAST_CHUNK);
    vec![
        Step::Send(first),
        Step::Wait(Duration::from_secs(1)),
        Step::Send(second),
    ]
}

/// Longer than any fetch here takes on the paused clock. A fetch that
/// waits on the repository with no limit of its own ends at this one.
const NEVER: Duration = Duration::from_secs(86_400);

/// Fetch the artifact, then wait for every scripted connection to end
/// while the client is still alive: a connection the fetch gave up on
/// has to be closed by the fetch, not by the client going away.
async fn fetch(repository: &Arc<Repository>, destination: &Path) -> Result<(), Status> {
    let fetcher = repository.fetcher();
    let fetch = fetch_artifact(&fetcher, ARTIFACT, "", destination, SIZE as u64);
    let fetched = tokio::time::timeout(NEVER, fetch)
        .await
        .expect("the fetch waits on the repository without a limit");
    assert_released(repository).await;
    fetched
}

async fn assert_released(repository: &Repository) {
    tokio::time::timeout(NEVER, repository.released())
        .await
        .expect("the client still holds a connection the repository stalled");
}

/// The staged file holds exactly `want`. Sizes are compared first, so a
/// failure names two numbers and not ten thousand bytes.
fn assert_staged(destination: &Path, want: &[u8]) {
    let staged = std::fs::read(destination).unwrap();
    assert_eq!(staged.len(), want.len(), "bytes staged");
    assert!(staged == want, "the staged bytes are not the artifact's");
}

/// `error` is the refusal of a body longer than the manifest declares.
fn assert_overrun(error: &Status) {
    assert_eq!(error.code(), Code::InvalidArgument);
    assert_eq!(
        error.message(),
        "GET http://repository.test/repo/vector.index: the repository sent more than the 10000 \
         bytes the manifest declares for this artifact"
    );
}

fn gaps_ms(arrivals: &[Instant]) -> Vec<u64> {
    arrivals
        .windows(2)
        .map(|pair| (pair[1] - pair[0]).as_millis() as u64)
        .collect()
}

#[tokio::test(start_paused = true)]
async fn a_body_with_no_declared_length_is_cut_off_at_the_manifest_size() {
    let dir = staging("chunked-overrun");
    let destination = dir.join("vector.index");
    let long = payload(SIZE + 5_000);
    let repository = Repository::new(vec![chunked_in_two("200 OK", "", &long, SIZE)]);
    let error = fetch(&repository, &destination).await.unwrap_err();
    assert_overrun(&error);
    assert_staged(&destination, &payload(SIZE));
    assert_eq!(repository.requests().len(), 1, "an overrun is not retried");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_declared_length_past_the_manifest_size_is_refused_before_a_byte_is_staged() {
    let dir = staging("declared-overrun");
    let destination = dir.join("vector.index");
    let mut reply = head("200 OK", "", SIZE + 1);
    reply.extend_from_slice(&payload(SIZE + 1));
    let repository = Repository::new(vec![vec![Step::Send(reply)]]);
    let error = fetch(&repository, &destination).await.unwrap_err();
    assert_overrun(&error);
    assert!(!destination.exists(), "nothing is staged");
    assert_eq!(repository.requests().len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_resumed_body_is_held_to_the_bytes_still_missing() {
    let dir = staging("resumed-overrun");
    let destination = dir.join("vector.index");
    // One byte more than the artifact lacks from `CUT` on.
    let rest = &payload(SIZE + 1)[CUT..];
    let range = format!("Content-Range: bytes {CUT}-{}/{}\r\n", SIZE, SIZE + 1);
    let resumed = chunked_in_two("206 Partial Content", &range, rest, SIZE - CUT);
    let repository = Repository::new(vec![vec![first_part()], resumed]);
    let error = fetch(&repository, &destination).await.unwrap_err();
    assert_overrun(&error);
    assert_staged(&destination, &payload(SIZE));
    let requests = repository.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests[1].contains("range: bytes=4000-\r\n"),
        "{}",
        requests[1]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_resumed_declared_length_past_the_bytes_missing_is_refused_before_a_byte() {
    let dir = staging("resumed-declared-overrun");
    let destination = dir.join("vector.index");
    let rest = &payload(SIZE + 1)[CUT..];
    let range = format!("Content-Range: bytes {CUT}-{}/{}\r\n", SIZE, SIZE + 1);
    let mut resumed = head("206 Partial Content", &range, rest.len());
    resumed.extend_from_slice(&rest[..1_000]);
    // The body comes in two pieces, so a limit applied only as frames
    // arrive would stage the first of them.
    let repository = Repository::new(vec![
        vec![first_part()],
        vec![
            Step::Send(resumed),
            Step::Wait(Duration::from_secs(1)),
            Step::Send(rest[1_000..].to_vec()),
        ],
    ]);
    let error = fetch(&repository, &destination).await.unwrap_err();
    assert_overrun(&error);
    assert_staged(&destination, &payload(CUT));
    assert_eq!(repository.requests().len(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_200_to_a_range_request_restarts_the_artifact_with_room_for_all_of_it() {
    let dir = staging("restart");
    let destination = dir.join("vector.index");
    let mut whole = head("200 OK", "", SIZE);
    whole.extend_from_slice(&payload(SIZE));
    let repository = Repository::new(vec![vec![first_part()], vec![Step::Send(whole)]]);
    fetch(&repository, &destination).await.unwrap();
    assert_staged(&destination, &payload(SIZE));
    let requests = repository.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests[1].contains("range: bytes=4000-\r\n"),
        "{}",
        requests[1]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_range_that_starts_early_fills_the_artifact_exactly() {
    let dir = staging("early-range");
    let destination = dir.join("vector.index");
    let early = CUT - 10;
    let range = format!("Content-Range: bytes {early}-{}/{SIZE}\r\n", SIZE - 1);
    let mut resumed = head("206 Partial Content", &range, SIZE - early);
    resumed.extend_from_slice(&payload(SIZE)[early..]);
    let repository = Repository::new(vec![vec![first_part()], vec![Step::Send(resumed)]]);
    fetch(&repository, &destination).await.unwrap();
    assert_staged(&destination, &payload(SIZE));
    assert_eq!(repository.requests().len(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn attempts_wait_twice_as_long_each_time_up_to_thirty_seconds() {
    let dir = staging("spacing");
    let destination = dir.join("vector.index");
    // Every connection is closed without an answer.
    let repository = Repository::new(Vec::new());
    let started = Instant::now();
    let error = fetch(&repository, &destination).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{}", error.message());
    assert!(
        error
            .message()
            .contains("after 8 attempts: attempt 8: GET "),
        "{}",
        error.message()
    );
    assert_eq!(gaps_ms(&repository.arrivals()), WAITS_MS);
    assert_eq!(started.elapsed(), Duration::from_millis(61_500));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_repository_that_never_answers_costs_thirty_seconds_an_attempt() {
    let dir = staging("silent");
    let destination = dir.join("vector.index");
    let repository = Repository::new((0..8).map(|_| vec![Step::Stall]).collect());
    let started = Instant::now();
    let error = fetch(&repository, &destination).await.unwrap_err();
    assert_eq!(error.code(), Code::Unavailable, "{}", error.message());
    assert!(
        error.message().contains("no response within 30 s"),
        "{}",
        error.message()
    );
    let waits: Vec<u64> = WAITS_MS.iter().map(|wait| 30_000 + wait).collect();
    assert_eq!(gaps_ms(&repository.arrivals()), waits);
    assert_eq!(
        started.elapsed(),
        Duration::from_millis(8 * 30_000 + 61_500)
    );
    assert!(!destination.exists());
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_body_that_goes_quiet_is_abandoned_after_thirty_seconds_and_resumed() {
    let dir = staging("quiet-body");
    let destination = dir.join("vector.index");
    let range = format!("Content-Range: bytes {CUT}-{}/{SIZE}\r\n", SIZE - 1);
    let mut resumed = head("206 Partial Content", &range, SIZE - CUT);
    resumed.extend_from_slice(&payload(SIZE)[CUT..]);
    let repository = Repository::new(vec![
        vec![first_part(), Step::Stall],
        vec![Step::Send(resumed)],
    ]);
    let started = Instant::now();
    fetch(&repository, &destination).await.unwrap();
    assert_eq!(started.elapsed(), Duration::from_millis(30_500));
    assert_staged(&destination, &payload(SIZE));
    let requests = repository.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests[1].contains("range: bytes=4000-\r\n"),
        "{}",
        requests[1]
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_slow_body_that_keeps_arriving_is_one_attempt() {
    let dir = staging("slow-body");
    let destination = dir.join("vector.index");
    let body = payload(SIZE);
    let mut steps = vec![Step::Send(head("200 OK", "", SIZE))];
    for piece in body.chunks(1_000) {
        steps.push(Step::Wait(Duration::from_secs(29)));
        steps.push(Step::Send(piece.to_vec()));
    }
    let repository = Repository::new(vec![steps]);
    let started = Instant::now();
    fetch(&repository, &destination).await.unwrap();
    assert_eq!(started.elapsed(), Duration::from_secs(290));
    assert_staged(&destination, &body);
    assert_eq!(repository.requests().len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test(start_paused = true)]
async fn a_quiet_manifest_request_fails_at_thirty_seconds_with_nothing_staged() {
    let dir = staging("quiet-manifest");
    let mut partial = head("200 OK", "", 100);
    partial.extend_from_slice(b"{\"format_version\"");
    for (reply, cause) in [
        (vec![Step::Stall], "no response within 30 s"),
        (
            vec![Step::Send(partial), Step::Stall],
            "no body bytes for 30 s",
        ),
    ] {
        let repository = Repository::new(vec![reply]);
        let fetcher = repository.fetcher();
        let started = Instant::now();
        let tmp_dir = dir.join("staged");
        let staged = stage(&fetcher, BASE, "", &tmp_dir);
        let error = tokio::time::timeout(NEVER, staged)
            .await
            .expect("the manifest request waits without a limit")
            .unwrap_err();
        assert_eq!(error.code(), Code::Unavailable, "{}", error.message());
        assert!(error.message().contains(cause), "{}", error.message());
        assert_eq!(started.elapsed(), Duration::from_secs(30));
        assert_eq!(repository.requests().len(), 1);
        assert!(!tmp_dir.exists());
        // Before the client goes away, so it is the request that closed it.
        assert_released(&repository).await;
        drop(fetcher);
    }
    let _ = std::fs::remove_dir_all(&dir);
}

/// A loopback address whose connects never complete, with what keeps it
/// so: a listener that never accepts and the connections that fill its
/// queue, after which the kernel drops every further SYN. The fillers
/// are blocking connects on the machine's clock, which the paused Tokio
/// clock does not touch.
#[cfg(target_os = "linux")]
fn dead_address() -> (std::net::SocketAddr, impl Sized) {
    let socket = tokio::net::TcpSocket::new_v4().unwrap();
    socket.bind("127.0.0.1:0".parse().unwrap()).unwrap();
    let listener = socket.listen(0).unwrap();
    let addr = listener.local_addr().unwrap();
    let mut fillers = Vec::new();
    for _ in 0..64 {
        match std::net::TcpStream::connect_timeout(&addr, Duration::from_millis(200)) {
            Ok(stream) => fillers.push(stream),
            Err(e) if e.kind() == std::io::ErrorKind::TimedOut => {
                return (addr, (listener, fillers));
            }
            Err(e) => panic!("a connect to the full listener failed without timing out: {e}"),
        }
    }
    panic!("this kernel completes connects to a listener whose queue is full");
}

/// Real sockets on the paused clock: the kernel never answers, so a
/// request ends at the first limit that covers it, and the clock jumps
/// straight there. That is the connect limit at 10 seconds; without it
/// the response limit would end the request at 30.
#[cfg(target_os = "linux")]
#[tokio::test(start_paused = true)]
async fn a_host_that_never_completes_a_connect_costs_ten_seconds_a_request() {
    let (addr, _held) = dead_address();
    let probe = tokio::time::timeout(Duration::from_secs(1), tokio::net::TcpStream::connect(addr));
    let probe = probe.await;
    assert!(
        probe.is_err(),
        "the loopback listener is not dead: {probe:?}"
    );
    let dir = staging("dead-host");
    let mut bases = vec![format!("http://{addr}/repo")];
    #[cfg(feature = "tls")]
    bases.push(format!("https://{addr}/repo"));
    for base in bases {
        let fetcher = Fetcher::for_url(&base).unwrap();
        let tmp_dir = dir.join("staged");
        let started = Instant::now();
        let staged = tokio::time::timeout(NEVER, stage(&fetcher, &base, "", &tmp_dir));
        let error = staged.await.expect("no limit ends the manifest request");
        let error = error.unwrap_err();
        assert_eq!(started.elapsed(), Duration::from_secs(10), "{base}");
        assert_eq!(error.code(), Code::Unavailable, "{}", error.message());
        let cause = "tcp connect error: deadline has elapsed";
        assert!(error.message().contains(cause), "{}", error.message());
        assert!(!tmp_dir.exists());
        let artifact = format!("{base}/vector.index");
        let destination = dir.join("vector.index");
        let started = Instant::now();
        let fetch = fetch_artifact(&fetcher, &artifact, "", &destination, SIZE as u64);
        let fetched = tokio::time::timeout(NEVER, fetch).await;
        let error = fetched
            .expect("no limit ends the artifact attempts")
            .unwrap_err();
        assert_eq!(
            started.elapsed(),
            Duration::from_millis(8 * 10_000 + 61_500)
        );
        assert!(error.message().contains(cause), "{}", error.message());
        assert!(!destination.exists());
    }
    let _ = std::fs::remove_dir_all(&dir);
}

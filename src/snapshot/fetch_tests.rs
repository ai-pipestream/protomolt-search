//! The artifact fetch against a scripted repository, on the paused
//! clock: what it stages when a body runs long, when it gives up on a
//! quiet server, and how it spaces its attempts.

use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use tokio::time::Instant;
use tonic::Code;

use super::*;
use crate::snapshot::scripted::{chunked, head, Repository, Step};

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

/// Longer than any fetch here takes on the paused clock. A fetch that
/// waits on the repository with no limit of its own ends at this one.
const NEVER: Duration = Duration::from_secs(86_400);

async fn fetch(repository: &Arc<Repository>, destination: &PathBuf) -> Result<(), Status> {
    let fetcher = repository.fetcher();
    let fetch = fetch_artifact(&fetcher, ARTIFACT, "", destination, SIZE as u64);
    tokio::time::timeout(NEVER, fetch)
        .await
        .expect("the fetch waits on the repository without a limit")
}

/// Every scripted connection has ended, so the client holds none.
async fn assert_released(repository: &Repository) {
    tokio::time::timeout(NEVER, repository.released())
        .await
        .expect("the client still holds a connection the repository stalled");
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
    let repository = Repository::new(vec![vec![Step::Send(chunked("200 OK", "", &long))]]);
    let error = fetch(&repository, &destination).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{}", error.message());
    assert_eq!(
        error.message(),
        "GET http://repository.test/repo/vector.index: the repository sent more than the 10000 \
         bytes the manifest declares for this artifact"
    );
    let staged = std::fs::read(&destination).unwrap();
    assert!(staged.len() <= SIZE, "{} bytes staged", staged.len());
    assert_eq!(staged, long[..staged.len()]);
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
    assert_eq!(error.code(), Code::InvalidArgument, "{}", error.message());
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
    let repository = Repository::new(vec![
        vec![first_part()],
        vec![Step::Send(chunked("206 Partial Content", &range, rest))],
    ]);
    let error = fetch(&repository, &destination).await.unwrap_err();
    assert_eq!(error.code(), Code::InvalidArgument, "{}", error.message());
    let staged = std::fs::read(&destination).unwrap();
    assert!(
        (CUT..=SIZE).contains(&staged.len()),
        "{} bytes staged",
        staged.len()
    );
    assert_eq!(staged, payload(SIZE)[..staged.len()]);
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
    assert_eq!(std::fs::read(&destination).unwrap(), payload(SIZE));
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
    assert_released(&repository).await;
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
    assert_eq!(std::fs::read(&destination).unwrap(), payload(SIZE));
    let requests = repository.requests();
    assert_eq!(requests.len(), 2);
    assert!(
        requests[1].contains("range: bytes=4000-\r\n"),
        "{}",
        requests[1]
    );
    assert_released(&repository).await;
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
    assert_eq!(std::fs::read(&destination).unwrap(), body);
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
        drop(fetcher);
        assert_released(&repository).await;
    }
    let _ = std::fs::remove_dir_all(&dir);
}

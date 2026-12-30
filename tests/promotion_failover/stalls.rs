//! A primary that stops answering without going away, as a stopped process
//! does: its connections stay open and nothing comes back on them. Its copy
//! still takes over, the copies of other shards still follow their primaries,
//! and a primary that answers slowly is not given up.

use std::time::Instant;

use pipestream_search::http2::Keepalive;
use pipestream_search::pb::AddDocumentsRequest;

use super::*;

/// A listener at `addr` that takes every connection and reads nothing from it:
/// no settings, no ping and no answer go back. The connections stay open until
/// the task is aborted.
pub async fn silence_at(addr: &str) -> JoinHandle<()> {
    let host = addr.strip_prefix("http://").expect("an http:// address");
    let listener = tokio::net::TcpListener::bind(host).await.unwrap();
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Ok((socket, _)) = listener.accept().await {
            held.push(socket);
        }
    })
}

/// The node behind [`serve_node_slow_at`]: it starts each answer to the call
/// `route` `delay` late, and answers everything else at once.
#[derive(Clone)]
struct Slow<S> {
    inner: S,
    route: &'static str,
    delay: Duration,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for Slow<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> tonic::codegen::Service<tonic::codegen::http::Request<B>> for Slow<S>
where
    S: tonic::codegen::Service<
            tonic::codegen::http::Request<B>,
            Response = tonic::codegen::http::Response<tonic::body::Body>,
        > + Clone
        + Send
        + 'static,
    S::Future: Send,
    B: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = tonic::codegen::BoxFuture<S::Response, S::Error>;

    fn poll_ready(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), S::Error>> {
        self.inner.poll_ready(context)
    }

    fn call(&mut self, request: tonic::codegen::http::Request<B>) -> Self::Future {
        let delay = match request.uri().path().ends_with(self.route) {
            true => self.delay,
            false => Duration::ZERO,
        };
        let mut inner = self.inner.clone();
        Box::pin(async move {
            tokio::time::sleep(delay).await;
            inner.call(request).await
        })
    }
}

/// [`serve_node_at`], with a node that starts each answer to `route`, such as
/// `/ReadWal`, `delay` late: a live process, busy, whose connection answers its
/// pings.
async fn serve_node_slow_at(
    node: NodeServiceImpl,
    addr: &str,
    (route, delay): (&'static str, Duration),
) -> JoinHandle<()> {
    let host = addr.strip_prefix("http://").expect("an http:// address");
    let listener = tokio::net::TcpListener::bind(host).await.unwrap();
    let inner = NodeServiceImpl::into_server(node, pipestream_search::MAX_MESSAGE_BYTES);
    tokio::spawn(async move {
        let _ = tonic::transport::Server::builder()
            .add_service(Slow {
                inner,
                route,
                delay,
            })
            .serve_with_incoming(pipestream_search::harness::nodelay_incoming(listener))
            .await;
    })
}

/// `agent`'s own loop, as a node runs it: a worker round and a report every
/// 250 ms, until the task is aborted.
fn rounds_of(agent: &NodeAgent) -> JoinHandle<()> {
    let agent = agent.clone();
    tokio::spawn(async move {
        loop {
            let _ = agent.run_once().await;
            let _ = agent.report_all().await;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
}

/// Add the document `row` to the shard at `addr`, again while it refuses, for at
/// most `limit`. Returns how long it took.
async fn write_when_open(addr: &str, row: usize, limit: Duration) -> Duration {
    let began = Instant::now();
    loop {
        let document = AddDocumentsRequest {
            text: format!("court appeal row {row}"),
            analysis: Some(pipestream_search::analyzer::body_spec()),
            ..Default::default()
        };
        let mut node = client(addr).await;
        let error = match node.add_documents(tokio_stream::iter([document])).await {
            Ok(_) => return began.elapsed(),
            Err(status) => status,
        };
        assert!(began.elapsed() < limit, "{addr} took no write: {error}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// a's server goes silent and a's lease ends. b's agent runs its own loop, its
/// calls to a go unanswered for at most 1.5 s each, and its copy takes writes
/// soon after the plane promotes it. Without a limit on those calls b's loop
/// waits on a for as long as a is stopped, and the copy refuses every write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_takes_over_from_a_primary_that_answers_nothing() {
    let c = cluster("silent-takeover", 1, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c
        .placed_agent_with("b", 60_000, Keepalive::from_millis(500, 1_500))
        .await;
    c.copies(&b, 1).await;
    let rounds = rounds_of(&b);
    beat.stop().await;
    c.stop_server(0).await;
    let silence = silence_at(&c.addrs_a[0]).await;
    tokio::time::sleep(LEASE_ENDS).await;
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary", "{}", refusals(&plan));
    let b_s0 = b.shard_addr("s0").unwrap();
    let took = write_when_open(&b_s0, DOCS, Duration::from_secs(10)).await;
    println!("b's copy took a write {took:?} after its promotion");
    rounds.abort();
    silence.abort();
}

/// Two shards on a, both copied to b. s0's server goes silent, and its calls
/// may wait a minute. b's copy of s1 follows the rows a writes there all the
/// same, while its call to s0 still waits.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_silent_primary_does_not_hold_up_the_copy_of_another_shard() {
    let c = cluster("silent-other", 2, 2, 60_000).await;
    let minute = Keepalive::from_millis(60_000, 60_000);
    let b = c.placed_agent_with("b", 60_000, minute).await;
    c.copies(&b, 2).await;
    let b_s1 = b.shard_addr("s1").unwrap();
    let before = counts(&b_s1).await.0;
    c.stop_server(0).await;
    let silence = silence_at(&c.addrs_a[0]).await;
    ingest_documents(&c.addrs_a[1], DOCS..DOCS + 5).await;
    add_vectors(&c.addrs_a[1], 5).await;
    flush(&c.addrs_a[1]).await;
    let round = tokio::spawn({
        let b = b.clone();
        async move { b.run_once().await }
    });
    let began = Instant::now();
    while counts(&b_s1).await.0 < before + 5 {
        assert!(!round.is_finished(), "the round ended: {:?}", round.await);
        let waited = began.elapsed();
        assert!(waited < Duration::from_secs(20), "s1 waited for s0");
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(!round.is_finished(), "s0's call is still waiting");
    round.abort();
    silence.abort();
}

/// `agent`'s lead loop, as a node runs it beside the worker: a pass every
/// 250 ms, until the task is aborted.
fn leads_of(agent: &NodeAgent) -> JoinHandle<()> {
    let agent = agent.clone();
    tokio::spawn(async move {
        loop {
            let _ = agent.lead_once().await;
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
}

/// a answers every `ReadWal` 2 s late, twice as long as b's limit for an
/// answer, and its connection answers the pings. A primary reads all of the log
/// after the cursor before its first answer, which takes long for a long log:
/// b's copy is not cut off there, and follows a's writes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_follows_a_primary_that_reads_a_long_log() {
    let c = cluster("slow-primary", 1, 2, 60_000).await;
    let b = c
        .placed_agent_with("b", 60_000, Keepalive::from_millis(200, 1_000))
        .await;
    c.copies(&b, 1).await;
    c.stop_server(0).await;
    let slow = ("/ReadWal", Duration::from_secs(2));
    let server = serve_node_slow_at(c.nodes_a[0].clone(), &c.addrs_a[0], slow).await;
    ingest_documents(&c.addrs_a[0], DOCS..DOCS + 5).await;
    add_vectors(&c.addrs_a[0], 5).await;
    flush(&c.addrs_a[0]).await;
    b.run_once().await.unwrap();
    let b_s0 = b.shard_addr("s0").unwrap();
    assert_eq!(counts(&b_s0).await.0, (DOCS + 5) as u64);
    server.abort();
}

/// a's connection answers b's pings, but a's `Health` handler starts no answer
/// for a minute. b gives the call up after its limit of 1 s, and its round ends
/// with that error, not a minute later.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_copy_gives_up_a_read_that_a_stuck_primary_does_not_answer() {
    let c = cluster("stuck-primary", 1, 2, 60_000).await;
    let b = c
        .placed_agent_with("b", 60_000, Keepalive::from_millis(200, 1_000))
        .await;
    c.copies(&b, 1).await;
    c.stop_server(0).await;
    let stuck = ("/Health", Duration::from_secs(60));
    let server = serve_node_slow_at(c.nodes_a[0].clone(), &c.addrs_a[0], stuck).await;
    ingest_documents(&c.addrs_a[0], DOCS..DOCS + 5).await;
    flush(&c.addrs_a[0]).await;
    let began = Instant::now();
    let error = b.run_once().await.unwrap_err();
    assert!(error.contains("no answer within 1000 ms"), "{error}");
    assert!(
        began.elapsed() < Duration::from_secs(10),
        "{:?}",
        began.elapsed()
    );
    server.abort();
}

/// b copies s0 from a, then starts a copy of s1, whose image a sends only after
/// a minute: a long copy from a node that is up. Meanwhile a's lease ends and
/// the plane makes b's copy of s0 the primary. It takes writes while the
/// worker's round still waits for the image of s1.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_promoted_copy_takes_writes_while_a_long_copy_of_another_shard_runs() {
    let c = cluster("long-copy", 2, 2, 4_000).await;
    let beat = Heartbeat::start(&c.a);
    let b = c
        .placed_agent_with("b", 60_000, Keepalive::from_millis(500, 1_500))
        .await;
    c.stop_server(1).await;
    let long = ("/StreamSnapshot", Duration::from_secs(60));
    let s1 = serve_node_slow_at(c.nodes_a[1].clone(), &c.addrs_a[1], long).await;
    reconcile(&c.control).await;
    let round = tokio::spawn({
        let b = b.clone();
        async move { b.run_once().await }
    });
    let leads = leads_of(&b);
    let began = Instant::now();
    while b.stats().copies_completed.load(Ordering::Relaxed) == 0 {
        assert!(
            began.elapsed() < Duration::from_secs(20),
            "s0 was not copied"
        );
        assert!(!round.is_finished(), "the round ended: {:?}", round.await);
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    b.report_all().await.unwrap();
    // a hears of the second copy with one lease and names that one with the next.
    for _ in 0..2 {
        c.a.renew().await.unwrap();
    }
    beat.stop().await;
    c.stop_server(0).await;
    tokio::time::sleep(LEASE_ENDS).await;
    let plan = reconcile(&c.control).await;
    assert_eq!(role(&plan, "s0", "b"), "primary", "{}", refusals(&plan));
    let b_s0 = b.shard_addr("s0").unwrap();
    let took = write_when_open(&b_s0, DOCS, Duration::from_secs(10)).await;
    println!("b's copy took a write {took:?} after its promotion");
    assert!(!round.is_finished(), "the copy of s1 still runs");
    assert_eq!(b.stats().copies_completed.load(Ordering::Relaxed), 1);
    round.abort();
    leads.abort();
    s1.abort();
}

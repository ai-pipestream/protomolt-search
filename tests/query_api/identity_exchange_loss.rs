//! A relay's identity exchange: the rows its parent selects are resolved by
//! the child that sent them, so that child's part cannot be left out, even
//! when the parent accepts a partial answer. A child that is still bringing
//! back rows has its part in the exchange for the rows it does hold.

use super::*;
use common::faulty_node::serve_faulty;
use pipestream_search::analyzer::TURBO_ANALYSIS_BACKEND;
use pipestream_search::harness::{serve_node, start_relay};
use pipestream_search::http2::{dialed, Keepalive};
use pipestream_search::link::NodeLink;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::pb::{
    stream_search_request, stream_search_response, DocumentIdentity, QueryIssueReason,
    ResolveStreamIdentities, StartStreamSearch, StreamIdentityLimits, StreamSearchRequest,
    StreamSearchResponse, StreamSearchSummary,
};
use tonic::Code;

/// The two ids `ResolveIdentities` asks the relay for in each test: one row
/// of each shard. Both have an identity.
const SELECTED: [u64; 2] = [1, SHARD_DOCS as u64 + 1];

/// A way for shard 1 to break off, named by when it does.
type Break = fn(&Faults, Code);

/// Open a `StreamSearch` with an identity exchange on the relay at `relay`,
/// and read it up to the point where its candidates may be asked for.
async fn ready_exchange(
    relay: &str,
    allow_partial: bool,
) -> Result<
    (
        mpsc::Sender<StreamSearchRequest>,
        tonic::Streaming<StreamSearchResponse>,
    ),
    tonic::Status,
> {
    let (tx, rx) = mpsc::channel(4);
    let start = StartStreamSearch {
        vector_field: "vector".into(),
        embedding_model: pipestream_search::harness::TEST_MODEL.into(),
        vector: fleet_corpus()[..DIM].to_vec(),
        allow_partial_results: allow_partial,
        identity_limits: Some(StreamIdentityLimits {
            max_rows: N_DOCS as u32,
            max_response_bytes: 1 << 16,
            timeout_ms: 5_000,
        }),
        ..Default::default()
    };
    let start = stream_search_request::Payload::Start(start);
    tx.send(StreamSearchRequest {
        payload: Some(start),
    })
    .await
    .unwrap();
    let mut client = NodeServiceClient::connect(relay.to_string()).await.unwrap();
    let mut inbound = client
        .stream_search(ReceiverStream::new(rx))
        .await?
        .into_inner();
    loop {
        let message = inbound
            .message()
            .await?
            .expect("the relay ended its stream early");
        match message.payload {
            Some(stream_search_response::Payload::IdentityReady(_)) => return Ok((tx, inbound)),
            Some(stream_search_response::Payload::Batch(_)) => {}
            other => panic!("before the exchange: {other:?}"),
        }
    }
}

/// Ask for [`SELECTED`] and read what the relay answers: the identities and
/// the summary after them.
async fn resolve(
    tx: mpsc::Sender<StreamSearchRequest>,
    mut inbound: tonic::Streaming<StreamSearchResponse>,
) -> Result<(Vec<(u64, Option<DocumentIdentity>)>, StreamSearchSummary), tonic::Status> {
    let ask = ResolveStreamIdentities {
        vector_ids: SELECTED.to_vec(),
    };
    let ask = stream_search_request::Payload::ResolveIdentities(ask);
    tx.send(StreamSearchRequest { payload: Some(ask) })
        .await
        .unwrap();
    let mut found = None;
    loop {
        let Some(message) = inbound.message().await? else {
            panic!("the relay ended its stream without a summary");
        };
        match message.payload {
            Some(stream_search_response::Payload::Identities(rows)) => {
                let rows = rows.rows.into_iter();
                found = Some(rows.map(|row| (row.vector_id, row.identity)).collect());
            }
            Some(stream_search_response::Payload::Summary(summary)) => {
                return Ok((found.expect("a summary before the identities"), summary));
            }
            _ => {}
        }
    }
}

fn want() -> Vec<(u64, Option<DocumentIdentity>)> {
    SELECTED.map(|id| (id, fixture_identity(id))).into()
}

/// Shard 1 breaks off with rows of its own already passed to the parent:
/// once in the middle of its scan, once right after its scan is certified,
/// when the parent has not yet asked for identities. The parent accepts a
/// partial answer, but rows it merged and cannot resolve are no partial
/// answer: the exchange fails, under the code of the child's failure, and
/// no identities are answered. Left out during its scan, the child would
/// leave its rows with the parent and its range out of the relay's, so a
/// parent that selects only the other shard's rows would be answered as if
/// nothing were lost, and one that selects its rows would be told it asked
/// for ids it was never sent.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_lost_during_an_identity_exchange_fails_it() {
    let (addr_0, _shard_0) = start_shard(fleet_shard_spec(0, true, TURBO_ANALYSIS_BACKEND)).await;
    let spec = fleet_shard_spec(1, true, TURBO_ANALYSIS_BACKEND);
    let faults = Faults::default();
    let node = NodeServiceImpl::new(None, spec.config.clone());
    let (addr_1, shard_1) = serve_faulty(node, faults.clone()).await;
    let _shard_1 = ShardGuard::from(shard_1);
    let channel = tonic::transport::Endpoint::from_shared(addr_1.clone()).unwrap();
    let channel = dialed(channel, Keepalive::default().timeout).await;
    load_linked_shard(NodeLink::remote(channel.unwrap()), spec).await;
    let (relay, _, _relay) = start_relay(vec![addr_0, addr_1]).await;

    // Whole, the exchange resolves both rows.
    let (tx, inbound) = ready_exchange(&relay, true).await.unwrap();
    let (found, summary) = resolve(tx, inbound).await.unwrap();
    assert_eq!(found, want());
    assert!(summary.certified(), "{summary:?}");

    let breaks: [(&str, Break); 2] = [
        ("in its scan", Faults::fail_after_rows),
        ("after its scan", Faults::scan_then_fail),
    ];
    for (when, fail) in breaks {
        fail(&faults, Code::Unavailable);
        let refused = match ready_exchange(&relay, true).await {
            Ok((tx, inbound)) => match resolve(tx, inbound).await {
                Ok((found, summary)) => panic!(
                    "shard 1 lost {when}: the exchange went on with identities \
                     {found:?}, status {:?}, issues {:?}",
                    summary.status, summary.issues
                ),
                Err(refused) => refused,
            },
            Err(refused) => refused,
        };
        assert_eq!(refused.code(), Code::Unavailable, "lost {when}: {refused}");
        faults.heal();
    }
}

/// Shard 1 has started again and is still bringing back two rows. The rows
/// it does hold take part in the exchange and get their identities; the
/// summary names the shard. A parent that refuses a partial answer is
/// refused.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_child_bringing_back_rows_resolves_the_rows_it_holds() {
    let dir = dir::tempdir("identity-exchange-coming-back");
    let (addr_0, _shard_0) = start_shard(fleet_shard_spec(0, true, TURBO_ANALYSIS_BACKEND)).await;
    let mut spec = fleet_shard_spec(1, true, TURBO_ANALYSIS_BACKEND);
    spec.config.index_path = Some(dir.join("shard.tv"));
    spec.config.wal = true;
    let config = spec.config.clone();
    let node = NodeServiceImpl::open(config.clone(), None).unwrap();
    let mut link = NodeLink::local(std::sync::Arc::new(node.clone()));
    load_linked_shard(link.clone(), spec).await;
    link.flush(FlushRequest {}).await.unwrap();
    let kept = [N_DOCS, N_DOCS + 1].map(|id| fleet_document(id, true));
    link.add_documents(tokio_stream::iter(kept)).await.unwrap();
    let near = fleet_corpus()[..DIM].to_vec();
    let model = pipestream_search::harness::TEST_MODEL;
    let near = AddVectorsRequest::vectors_only(near, DIM as u32, model);
    pipestream_search::harness::add_vectors(&link, tokio_stream::iter([near]))
        .await
        .unwrap();
    let last = node.flush_before_exit().await;
    last.flushed.unwrap();
    last.kept.unwrap();
    assert_eq!(last.unsealed, 2);
    drop((link, node));
    let node = NodeServiceImpl::open(config, None).unwrap();
    let (addr_1, _shard_1) = serve_node(node).await;
    let (relay, _, _relay) = start_relay(vec![addr_0, addr_1]).await;

    let (tx, inbound) = ready_exchange(&relay, true).await.unwrap();
    let (found, summary) = resolve(tx, inbound).await.unwrap();
    assert_eq!(found, want());
    assert!(!summary.certified(), "{summary:?}");
    let reason = QueryIssueReason::RowsComingBack as i32;
    let named: Vec<_> = summary.issues.iter().map(|i| (i.reason, i.shard)).collect();
    assert_eq!(named, [(reason, Some(1))], "{:?}", summary.issues);

    let refused = match ready_exchange(&relay, false).await {
        Ok((tx, inbound)) => resolve(tx, inbound).await.unwrap_err(),
        Err(refused) => refused,
    };
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    assert!(
        refused.message().contains("bringing back 2 rows"),
        "{refused}"
    );
}

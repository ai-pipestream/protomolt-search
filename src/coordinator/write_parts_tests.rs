use tonic::codegen::http;

use super::*;
use crate::write_outcome::{nothing_stored, routed_write_failure};

fn stored() -> Result<IngestMappedResponse, Status> {
    Ok(IngestMappedResponse {
        added: 3,
        parents: 2,
        first_id: 10,
        ..Default::default()
    })
}

/// The error of a write whose shards answered like this, and what it says of each.
fn error_of(answers: Vec<Result<IngestMappedResponse, Status>>) -> (Status, Vec<Outcome>) {
    let part = |(shard, answer)| Part {
        shard,
        addr: format!("node-{shard}"),
        answer,
    };
    let parts = answers.into_iter().enumerate().map(part).collect();
    let error = stored_by_all(parts).unwrap_err();
    let told = routed_write_failure(&error).unwrap().shards;
    let outcomes = told.iter().map(ShardWriteOutcome::outcome).collect();
    (error, outcomes)
}

#[test]
fn a_write_is_sent_again_only_if_no_shard_has_any_of_it() {
    use Outcome::{NothingStored, Stored, Unknown};
    for refusal in [
        Status::unavailable("it moves"),
        Status::aborted("it is busy"),
        Status::resource_exhausted("it has no room"),
    ] {
        let clean = || Err(nothing_stored(refusal.clone()));
        let broken = || Err(refusal.clone());
        let codes = |answers| {
            let (error, outcomes) = error_of(answers);
            (error.code(), outcomes)
        };
        let again = refusal.code();
        let not_again = Code::FailedPrecondition;
        assert_eq!(codes(vec![clean()]), (again, vec![NothingStored]));
        assert_eq!(
            codes(vec![clean(), clean()]),
            (again, vec![NothingStored, NothingStored])
        );
        assert_eq!(
            codes(vec![stored(), clean()]),
            (not_again, vec![Stored, NothingStored])
        );
        assert_eq!(
            codes(vec![clean(), broken()]),
            (not_again, vec![NothingStored, Unknown])
        );
        assert_eq!(codes(vec![broken()]), (not_again, vec![Unknown]));
    }
}

#[test]
fn an_error_that_lasts_goes_before_one_that_passes() {
    let passes = Err(nothing_stored(Status::unavailable("it moves")));
    let lasts = Err(Status::invalid_argument("no such column"));
    let (error, _) = error_of(vec![passes, stored(), lasts]);
    assert_eq!(error.code(), Code::InvalidArgument);
    let message = error.message();
    assert!(
        message.starts_with("shard 2 (node-2): no such column"),
        "{message}"
    );
    for list in ["their part: 1", "nothing: 0", "not known: 2"] {
        assert!(message.contains(list), "{message}");
    }
}

#[test]
fn the_error_says_where_the_stored_part_is() {
    let refused = Err(nothing_stored(Status::unavailable("it moves")));
    let (error, _) = error_of(vec![stored(), refused]);
    let told = routed_write_failure(&error).unwrap().shards;
    assert_eq!(told[0].addr, "node-0");
    assert_eq!(
        (told[0].added, told[0].parents, told[0].first_id),
        (3, 2, 10)
    );
    assert_eq!(told[1].code, Code::Unavailable as u32);
    assert_eq!(told[1].message, "it moves");
}

/// Answers every call with one error.
#[derive(Clone)]
struct Fails(Status);

impl tonic::server::NamedService for Fails {
    const NAME: &'static str = "ai.protomolt.search.v1.SearchService";
}

impl tower::Service<http::Request<tonic::body::Body>> for Fails {
    type Response = http::Response<tonic::body::Body>;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, _: http::Request<tonic::body::Body>) -> Self::Future {
        std::future::ready(Ok(self.0.clone().into_http()))
    }
}

/// What a client gets of `error` that takes 8 KiB of headers, as gRPC for Java does.
async fn as_received(error: Status) -> Status {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = format!("http://{}", listener.local_addr().unwrap());
    let incoming = tokio_stream::wrappers::TcpListenerStream::new(listener);
    let server = tonic::transport::Server::builder().add_service(Fails(error));
    let server = tokio::spawn(server.serve_with_incoming(incoming));
    let endpoint = tonic::transport::Endpoint::from_shared(addr).unwrap();
    let channel = endpoint.http2_max_header_list_size(8 << 10).connect().await;
    let mut client = crate::pb::search_service_client::SearchServiceClient::new(channel.unwrap());
    let received = client.search(crate::pb::SearchRequest::default()).await;
    server.abort();
    received.unwrap_err()
}

/// The error of a write to `shards` shards, every other one of which fails with `message`.
fn error_of_many(shards: usize, message: &str) -> Status {
    let part = |shard| Part {
        shard,
        addr: format!("http://node-{shard}.search.internal:50051"),
        answer: match shard % 2 {
            0 => Err(Status::unavailable(message)),
            _ => stored(),
        },
    };
    stored_by_all((0..shards).map(part).collect()).unwrap_err()
}

#[tokio::test]
async fn an_error_reaches_a_client_that_takes_8_kib_of_headers() {
    let (plain, long) = ("m".repeat(700), "\u{1f50d} ".repeat(3000));
    // Which of the addresses and the messages of the shards are still there.
    for (shards, message, left) in [
        (2, plain.as_str(), Some((true, true))),
        (10, &plain, Some((true, false))),
        (10, &long, Some((true, false))),
        (200, &plain, Some((false, false))),
        (200, &long, Some((false, false))),
        (5000, &long, None),
    ] {
        let error = as_received(error_of_many(shards, message)).await;
        let what = format!("{shards} shards: {error:?}");
        assert_eq!(error.code(), Code::FailedPrecondition, "{what}");
        assert!(
            error.message().contains("Sending the whole write again"),
            "{what}"
        );
        let told = routed_write_failure(&error).map(|it| it.shards);
        let texts = told.as_ref().map(|told| {
            assert_eq!(told.len(), shards, "{what}");
            assert!(told
                .iter()
                .all(|it| it.added == 3 * u64::from(it.shard % 2)));
            (!told[0].addr.is_empty(), !told[0].message.is_empty())
        });
        assert_eq!(texts, left, "{what}");
    }
}

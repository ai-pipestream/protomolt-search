# Public streaming query contract

`SearchService.QueryStream` is the streaming form of `SearchService.Query`.
It does not define a second search language or a weaker result. It executes the
same `QueryRequest`, publishes complete replacement snapshots while certified
collectors are running, then returns the ordinary unary `QueryResponse`
inside one terminal completion message.

## State machine

Every accepted call emits these shapes in order:

1. Revision 1, phase `ACCEPTED`, with no hits.
2. Zero or more provisional replacement revisions. Lexical collectors
   use phase `LEXICAL`; vector collectors use `DENSE`; composite routes
   may additionally publish a `HYBRID` snapshot.
3. One `FINAL` replacement revision containing the authoritative ordered hits.
4. Exactly one `QueryStreamCompletion`.

Revision numbers strictly increase. A revision is a full snapshot, not a
patch, so a slow client can discard every snapshot older than the greatest
revision it has seen. Ranks are one-based and match list order. The content
fingerprint has an explicit version. Version 2 binds phase, identity disclosure
state and the ordered rows, including imported keys, versions and optional
ordinals; signed zero follows the protobuf wire representation. See
[streamed query identity](query-stream-identity.md) for the exact hash and
identity-read contract. Identical final results have retry-stable fingerprints
even when timing changes which provisional revisions are observed.

The terminal success contains the ordinary `QueryResponse` and identifies the
last revision. That response is the source of truth for projections, score
dimensions, boosts, profile data, paging, and any other phase that is not safe
to expose provisionally.

For a dense leaf using `FP32` precision on a quantized provider, `DENSE` revisions are
the provider-native candidate order and remain provisional. The `FINAL`
revision is the FP32-reranked order from the fixed `selection_k` pool. Clients
must not compare those two score magnitudes as if they were one score space.

## Completion and failure

The terminal message states a `status` ([query status](query-status.md)).
Hits are usable as the complete answer only when it is
`QUERY_STATUS_SUCCESS`: every planned shard finished its exact collector and
provided a compatible scoring fingerprint. EOF is not a completion
certificate.

`QUERY_STATUS_WARN` carries a `QueryResponse` too. Its rows are valid, and
its `coverage` and `issues` say which shards or stages are not behind it.
[Accepting a partial answer](query-status.md#accepting-a-partial-answer) says
which requests get one.

Final success also requires the [query read versions](query-read-versions.md)
captured before selection to remain current after all phases. The query
timeout includes these probes. A mutation can invalidate a request even if a
lexical delegate successfully retried with newer statistics: the whole public
query must restart. On failure, a queued collector update is not flushed as an
extra revision, and no `FINAL` revision or response is published. Previously
sent provisional revisions remain provisional and must be discarded.

A timeout the request does not accept, a transport failure it does not
accept, analyzer drift, a malformed request, or an incomplete provider
certificate produces one well-formed terminal message with:

- `status = QUERY_STATUS_FAILED`;
- no `QueryResponse`;
- the canonical gRPC code and message, and one issue that gives the reason.

`QueryRequest.query_timeout_ms` covers the complete operation from acceptance
through identity reads, final response construction and sending the final
revision. A client that drops the response stream aborts its owned query task,
candidate fetches and lexical collector tasks; the server does not
manufacture a terminal event for a client that is no longer listening.

Once a shard has been left out, no further provisional revision is published:
the next thing the client reads is the `FINAL` revision and the WARN
completion.

## Collector guarantees

Public streaming forces the exact candidate protocols even if the ordinary
service configuration selects a unary route:

- lexical shards emit packed BM25 candidates and adopt the coordinator's
  monotone inclusive floor;
- vector shards emit provider candidates above the same kind of proven floor,
  and a shard that scans every row leaves out those under its own best
  `keep_rows`, which it can tell before the first floor arrives, as a parent
  collapse does with the chunks under its own best `keep_parents`;
- the coordinator owns the authoritative global heap;
- every successful shard terminates with `status = QUERY_STATUS_SUCCESS` and
  a non-empty score-space fingerprint.

The final revision and terminal response use the documented deterministic
order. Tests compare their document ids, f32 score bits, and ranks with unary
`Query`, repeat requests to pin final fingerprints, and exercise invalid
requests, missing shards, deadline cancellation, and client cancellation.

## Current provisional coverage

Single lexical and dense selections expose live provisional heaps. Composite
routes always produce the exact terminal response and may expose only accepted
and final revisions when the existing fusion path cannot publish a meaningful
intermediate order. Parent collapse currently remains on its exact unary route,
so the OpenSearch challenge records its first-hit and terminal times as equal.
Phrase-aware BM25 also remains unary until its strongest-nonoverlapping-phrase
score has an equivalent candidate certificate.

This is deliberate. A route gains provisional results only when their meaning
and final completeness can be stated precisely; the service never labels a
partial shard set as an exact result.

## Client rule

A client can render the newest provisional revision for responsiveness, but it
must keep that presentation marked provisional. Commit the result, cache a
page token, or make an automated decision only from a terminal response
whose status is SUCCESS. A WARN response may be shown, marked as not
complete. On `QUERY_STATUS_FAILED`, discard every provisional revision from
that request.

## The UDP fast lane and its key

Floor raises and cancels are duplicated on UDP to shorten the time a
shard takes to notice them; the gRPC stream stays authoritative. Since
2026-09-02 (`docs/security.md`) the datagrams carry an HMAC-SHA256 tag
and a sequence under `--udp-hmac-key`: a node with the key ignores a
datagram that does not verify or that repeats or precedes the newest
sequence it applied, and a node without the key opens the lane on a
loopback listener only.

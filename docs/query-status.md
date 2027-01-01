# Query status, coverage and issues

Every search and query response states how complete it is. A reader never
infers completeness from an empty error field, from the number of rows, or
from the end of a stream.

`SearchResponse`, `Bm25SearchResponse`, `HybridSearchResponse` and
`QueryResponse` carry the same four fields, defined in
`proto/ai/protomolt/search/v1/query_status.proto`. `QueryStreamCompletion`
carries `status` and `issues` itself, and the `QueryResponse` nested in it
carries all four. `AggregateResponse` carries `status` and `issues`: it counts
every shard, or the call fails:

| Field | Meaning |
| --- | --- |
| `status` | `QUERY_STATUS_SUCCESS`, `QUERY_STATUS_WARN` or `QUERY_STATUS_FAILED`. |
| `coverage` | How many shards were planned, answered in full, answered in part, or are missing, and whether a safety timeout ended any part of the query. |
| `issues` | One entry per cause of a status other than SUCCESS: a reason, the stage, and the shard when the cause is one shard. |
| `shard_stats` | One entry per shard and stage, only when the request set `include_shard_stats`. |

## The three statuses

- **SUCCESS.** Every planned shard and every stage answered in full. A shard
  the request's filter ruled out before the search is not planned, unless a
  read before the search lost it (see the reads that do not know the
  filter, below).
- **WARN.** The rows are valid and correctly ranked among themselves, but
  the answer is not the whole one: a shard is missing or its scan did not
  finish, a replica answered in place of its primary, or the reranker did not
  run for some or all rows. `issues` names each cause.
- **FAILED.** There is no usable answer. A unary RPC reports a failed query as
  a gRPC error, so as the status of a query this value appears only on the
  terminal message of `QueryStream`, next to the error code and message and
  one issue that gives the reason. An entry of `shard_stats` uses it too, for
  a shard the answer has no rows from.

A shard reports SUCCESS for its own scan only when every sealed segment and
the live tail ran to their own end. A walk that was stopped, cancelled or
ended by a timeout is never SUCCESS, whatever it had found.

A coordinator and a relay accept a shard's vector search answer, and the
completion of a BM25 stream, only with its status. One that carries none
fails the query, a vector search with `INTERNAL`. A node or relay built
before these fields existed sends none. A fleet is therefore upgraded as a
whole: while old and new nodes serve together, vector searches and streamed
BM25 rounds fail.

## Reasons

| Reason | An answer may stand without it | Raised when |
| --- | --- | --- |
| `SHARD_TIMEOUT` | yes | A shard did not finish inside the shard timeout. |
| `SHARD_UNAVAILABLE` | yes | A shard could not be reached, refused the call as unavailable, or the call broke on its way: a reset stream or a connection that closed, as when a node dies in the middle of a call. |
| `RESOURCE_EXHAUSTED` | yes | A shard refused the call for lack of capacity. |
| `REPLICA_FAILOVER` | yes | A shard's primary failed and its replica answered for it. The replica can lack the primary's newest rows ([below](#answers-of-a-replica)). |
| `REPLICA_ANSWERED` | yes | A shard's replica answered before its primary, which was slower than the hedge delay. The replica can lack the primary's newest rows ([below](#answers-of-a-replica)). |
| `STARTED_OVER` | yes | A copy of a shard failed in the middle of the search, which then ran once more with the shard's other copy ([below](#a-search-that-starts-over)). `target` is the copy that failed. `REPLICA_FAILOVER` stands beside it when the replica was that other copy. |
| `PRUNED_BY_DROPPED_ROWS` | yes | On the streamed route a shard's copy failed after its rows had raised the floor that pruned the other shards, and the answer keeps only the rows of the shard's other copy. Beside a lost shard, when that copy failed too after part of its scan: the answer may hold fewer than `k` rows or miss rows the other shards held. Without a loss, when this happened in the first pass and again in the one that replaced it, and the second copy's graph walk missed a row the first copy's had found, so that fewer than `k` rows of the answer score above that floor: the answer is short, or ends in rows that score below ones the floor pruned. |
| `SHARD_BEAM_FULL` | yes | A request set `shard_beam_multiple`, and a shard asked for a beam narrower than `k` returned all of it, with its lowest row still in the answer. The shard may hold more of the best `k` than one reply of its beam carries, as when the closest rows sit together on one shard. Its absence proves nothing: a shard whose walk ended before its beam filled, or whose reply ends below the answer's last row because the walk missed rows inside its beam, is not named. |
| `STAGE_TIMEOUT` | yes | The reranker did not answer in time. The order of the stage before it stands. |
| `STAGE_UNAVAILABLE` | yes | The reranker could not be reached. The order of the stage before it stands. |
| `MISSING_CANDIDATE` | yes | The reranker had no text for some shortlisted rows and left them as the stage before it ranked them. |
| `ROWS_COMING_BACK` | yes | A shard has started again and does not hold all its rows yet ([below](#rows-that-are-coming-back)). |
| `WIDENING_SKIPPED` | yes | On the streamed route a shard's graph walk had not settled, the shard waited for the other shards before going on with a wider one, and could not go on: its wait ended, or it failed after it had paused (`docs/hnsw.md`, "Widening together"). Without a first depth the walk it paused went to the depth asked, so it is in the answer whole, the shard counts as complete, and what can be missing is only what a wider beam would have found. For a relay the issue stands for the shards below it; `SearchResponse.widenings_skipped` counts them. Under a first depth (`SEEDED_CAP` on the streamed route) the paused walk is a first beam, shallower than the depth asked, which can miss a share of the shard's rows in the answer (2% to 5% in the reviews' measurements at `k = 3,000`). So this issue never stands in such an answer: a shard that could not go on makes the search run again without the cap, a paused shard that runs out of time is a `SHARD_TIMEOUT`, and a node whose own wait ends goes on alone to the depth asked. |
| `ROWS_BEFORE_CURSOR` | yes | A page asked for with a cursor searched deeper than the page before it, and its search (a graph walk or a staged scan, which are not exact) found rows that rank before the cursor and that the earlier search had missed. As a rule they are on no page of the list; `QueryResponse.rows_before_cursor` counts them, as the difference of two ranks, so a page without this reason is no proof that nothing was passed over. The page itself is whole, keeps its cursor and names no shard (`docs/query-api.md`, "Rows found before the cursor"). |
| `CANCELLED` | no | The caller went away. |
| `INVALID_REQUEST` | no | A shard or stage refused the request itself, for example a filter that does not compile. |
| `UNAUTHORIZED` | no | A shard or stage refused the caller. |
| `INTEGRITY_ERROR` | no | Any other error: a scoring fingerprint that differs between shards, a moved read version, data loss, an internal error. |

The last four reasons never produce WARN. A query that meets one of them
fails as a whole, whatever the request accepts, unless the error is one a
replica may answer for and the replica does (below). So does a query none of
whose planned shards answered: there is nothing to return.

Every shard error keeps its own gRPC code when it fails the query, so a
caller sees `UNAVAILABLE`, `DEADLINE_EXCEEDED` or `PERMISSION_DENIED` as the
shard gave it. A call that broke in transit carries no code of the shard's:
the coordinator tells it from a status the shard sent by the transport error
behind it, and counts it as `UNAVAILABLE`. When such a call fails a query,
`Search`, `Bm25Search`, `HybridSearch`, `Query` and `QueryStream` report
`UNAVAILABLE`, and a relay passes a child's broken call up as `UNAVAILABLE`:
the transport error does not travel with a status. A query none of whose
shards answered fails with `DEADLINE_EXCEEDED` when each of them timed out,
with `RESOURCE_EXHAUSTED` when each of them refused for lack of capacity, and
with `UNAVAILABLE` otherwise. A route that holds the request to every shard
from its first step fails by the same rule for the shard it lacks. Any other
call to a shard the request already went on without is refused with
`UNAVAILABLE`.

Three transport cases read differently from what one might expect. A
`grpc-timeout` that runs out on the calling side is `CANCELLED` with a
transport error behind it, so it counts as unavailable and not as a timeout.
A proxy that ends a response with `RST_STREAM(NO_ERROR)` gives `UNKNOWN`
with no transport error, which reads as `INTEGRITY_ERROR`. A connection
refused for `INADEQUATE_SECURITY` gives `PERMISSION_DENIED`, which reads as
a refusal.

A replica answers for its primary unless the primary refused the request:
an `INVALID_REQUEST` or `UNAUTHORIZED` reason, or `FAILED_PRECONDITION`. Nor
does it for one that is [bringing back rows](#rows-that-are-coming-back).
Such a refusal fails the query without the replica being asked, so a refusal
of the caller or of the request never becomes a WARN. Every other failure is
that copy's own: it is away, slow, out of capacity, broke off in the middle
of the call, or reports a fault such as `ABORTED`, `INTERNAL` or
`DATA_LOSS`. The replica is asked while the shard
timeout the two copies share lasts. Its answer stands for the shard and
carries `REPLICA_FAILOVER` with the primary's error.

The two copies have one clock. A copy that is still silent when the shard
timeout runs out has timed out as a copy of its own, beside whatever the
other copy failed with before. A shard both of whose copies failed is
reported with the error that must fail the query when one of them gave one;
otherwise as timed out when either copy timed out, as out of capacity when
both were, and as unavailable in every other case. A primary that reports
`DATA_LOSS` therefore fails the query also when its replica never answers.

A replica answers for its primary in two kinds of call.

The first is the vector search of a request that is not pinned: a plain
`Search`, collapsing or not, unary or streamed (the default for a plain
`Search`), and the vector leg of a cascade. On the unary route the
replica is asked for the same search once the primary has failed, or beside
a primary that is slower than the hedge delay. On the streamed route the
replica is asked once the primary has failed, before it sent anything or in
the middle of its scan. It runs the whole scan again from the floor the
request had reached. A row id is a physical locator that each copy numbers
on its own, so the answer takes the shard's rows from one copy only: the
rows the primary sent are set aside, and the replica sends again each one
the answer held. They come back only if the replica fails before sending
anything, since floors they raised have already pruned other shards. A
replica that fails after sending leaves its own rows, and when a floor had
already been shared, the loss of the shard comes with a
`PRUNED_BY_DROPPED_ROWS` issue: the answer may be short. A replica that
answers in full opens at the shared floor and sends again every row that can
still enter the answer; a graph walk may still miss one, and an answer left
with fewer than `k` rows above the floor for it, also when a row from below
the floor took the free place, is dropped. The pass runs once more, with the
copy that answered asked first, and no floor of a dropped row prunes it. An
answer that comes out short again, because another copy broke in that pass,
carries the same issue, and a request that refuses a partial answer fails. On either route the
main pass of a `SEEDED_CAP` search asks the copy of each shard that answered
its seed pass first, primary or replica, so the seed's rows and the scanned
rows carry one copy's ids. A stream that also resolves rerank candidates
stays open after its scan, and the other copy cannot answer for rows it did
not scan. When a copy breaks there the pass runs once more as well, with the
shard on its other copy; when that breaks too, the search fails. If the other copy answers after all, by a failover
or by winning a race, or gives the shard back after it won, the pass runs
again without anything of the seed's (`docs/hnsw.md`). A request that refuses a partial answer fails.

With a hedge delay, a streamed shard whose primary has sent nothing when the
delay passes gets its replica opened beside it, and the first copy to send
anything answers for the shard; the other is stopped, and nothing it sends
counts. No streamed row is kept before the race is decided, and rows held
from the primary are set aside when the replica wins, so the shard's rows
still come from one copy. A replica that fails in the race leaves the shard
to its primary, its error weighed with the primary's should that fail too; a
primary that fails in the race is a failover. A copy that won and fails later
fails over to a fresh stream of the copy it beat, on the same rules as above:
a primary to its replica, and a replica to the primary, which was only slower.
When that primary answers in full it sends again every row that can still
enter the answer. A full scan's answer is then whole and carries no issue. A
graph walk that starts under a floor already shared may miss a row, and the
search then runs once more, without racing the replica that broke, so none of
its rows depend on the ones that were dropped: a `SEEDED_CAP` search always,
and without its seed, any other search when fewer than `k` rows reach the
shared floor. A primary that has sent
something and then slows is not raced, nor is a shard whose stream opened on
its replica.
The backend read that opens a `Search` asks the replica of a primary that
fails on its own too, without a hedge, and reports the failover under
`QUERY_STAGE_ADMISSION`. So does the read a `Search` with raw dense controls
makes before it, to check the controls against every shard; the answer tells
of the failover once for both. A cascade has no backend read, and a
`HybridSearch` with raw dense controls reads primaries only.

The second is a version read that pins a request. It asks the replica by the
same rule, and the request then stays with the copy that answered: the
versions it holds are that copy's. A pinned copy that fails later in the
request is a lost shard, and starts the search over in the three calls named
[below](#a-search-that-starts-over). These pin:

- every `Query` and `QueryStream`, before anything else;
- a `Search` that names a vector field, on the unary, the collapsing and
  the streamed route alike;
- when they run outside a request that is already pinned: a vector rescore
  (the seeding of a decomposed hybrid, a vector boost), an aggregation, and
  the selectivity read of a filtered dense plan.

A hybrid search that reads a named vector field, any vector or hybrid
search under a document grant or field permissions, browse and the exact
FP32 scoring pass pin by the same rule. Only a `Query` leads there, and a
`Query` has pinned already: `HybridSearch` names no vector field, `Search`
and `HybridSearch` accept no grant, a grant is served on in-process shards
only, and nothing but a `Query` runs browse or the exact pass.

In no other call does a replica answer for its primary: outside a pinned
request not in a `Bm25Search`, a statistics round, a BM25 rescore or a
lexical boost. With a primary down those fail, and the search starts over.

The row-count probe before a vector fan-out reads a count and no rows, and
reports no failover. It asks both copies of a shard at once in a request
that is not pinned, and the one pinned copy otherwise. A copy that answers
it settles the probe for the shard. A copy that fails it
leaves the shard to the search call that follows, which reports whatever
the shard answers it: at once when a primary refuses the probe, and
otherwise once the other copy has ended too or the shard timeout has
passed. A shard one of whose copies fails the probe while the other stays
silent is therefore waited on twice, in the probe and in its search. A
shard neither of whose copies says anything within the shard timeout has
timed out, so the request goes on without it when it may and fails
otherwise.

A `Query` goes on without a shard its filter rules out
([queries under writes](query-read-versions.md#queries-under-writes)). The other
reads before a search do not know the request's filter. The version
read that pins a `Search` that names a vector field, the backend read of a
`Search`, the read of each shard's vector backend that a `Search` or a
`HybridSearch` with raw dense controls makes, and the row-count probe all ask
a shard the filter
rules out. A filtered-out shard that is down or silent at one of the first
three is counted as planned and missing: a request that refuses a partial
answer fails although the search would not have asked it, a lenient one
answers WARN over a complete answer, and a code that is not degradable
fails a lenient request as well. When its primary is down and its replica
answers the version read or the backend read, the answer is WARN with
`REPLICA_FAILOVER` over a complete answer, and mints no cursor. The probe
leaves a shard that failed to
its search, which skips a shard the filter rules out; it loses a shard
only when no copy says anything.

`FAILED_PRECONDITION` counts as a refusal although two of its uses are
states of the copy: "shard has no index yet" and "shard index disappeared
mid-setup". A primary in one of them fails the query with its replica
unasked.

A replica that answers first in a hedge race is not a failover, whether its
primary was slow or would never have answered: no error of the primary had
arrived. The answer carries `REPLICA_ANSWERED`.

## Answers of a replica

A replica takes its primary's rows in passes, one per `--node-reconcile-ms` or
`--replica-sync-ms`. Between two of them, and for as long as they fail, it lacks the rows
that the primary has taken since. The coordinator can't tell how many, so each answer to
which a replica gave a part is WARN and names the shard: with
`REPLICA_FAILOVER` when the primary failed, and with `REPLICA_ANSWERED` when it
was only slower. That one comes once for each shard, at the first
stage that the replica answered, and not beside a `REPLICA_FAILOVER` of the same shard. An
answer that the primaries gave alone has neither, whether the replicas were asked
or not. That includes a seeded vector search that left out the seed of a replica and ran
again on the primary.

Neither is a missing shard: `coverage` counts the shard as complete, and a request
that refuses a partial answer gets the rows, too. A `Query` whose only issues are
`REPLICA_ANSWERED` gets its cursor. The cursor names the versions of the
copies that were read, and no two copies have the same, so the next page is refused when
another copy answers it.

## Accepting a partial answer

`allow_partial_results` on the request decides what a missing shard or a
reranker that did not run does to the query:

- absent: the coordinator's configured default applies. The serving binary
  defaults to true (`--allow-partial-results`, `allow_partial_results` in the
  configuration file). A coordinator built as a library with
  `CoordinatorServiceImpl::new` refuses a partial answer until
  `with_allow_partial_results(true)`. The embedded engine defaults to true
  (`EmbeddedSearchConfig.allow_partial_results`).
- `true`: the rows of the shards that did answer come back with WARN.
- `false`: the query fails with the error of the shard or stage.

Five reasons give WARN even to a request that refuses a partial answer.
With `STARTED_OVER` and `MISSING_CANDIDATE` every row is still in the answer.
With `REPLICA_FAILOVER` every shard answered, but the replica can still lack
rows that its primary had taken. With `WIDENING_SKIPPED` every shard
answered with a whole graph walk (never a first beam, see the table), and the answer says that a wider one may
have found better rows: a graph walk promises no more than that, so the
request is served and told. With `ROWS_BEFORE_CURSOR` every shard answered
too, and the page holds the rows after its cursor: what it says is that
earlier pages of the list missed rows. `PRUNED_BY_DROPPED_ROWS` is no such reason: a row may be
missing, so the query fails with the error of the copy that broke.

A request that carries a cursor always refuses a partial answer, whatever it
asks.

An answer that went on without a shard never claims `parents_colocated`: the
shard it lacks proved nothing about its parents.

## A search that starts over

The calls of one search read one copy of each shard throughout, since each copy
numbers its versions on its own. When that copy fails in the middle, the rest
of the search can't go on with the other one. `Search`, `Bm25Search`,
`PhraseSearch`, `HybridSearch` and `Query` then run a second time as a whole, with the other copy of each shard
that failed. Nothing of an earlier run is kept, so no answer mixes two copies.

- It happens once when the search has a partial answer, except for two relays that both
  lack a shard (below). A search without an answer goes on: a run ends with the first
  shard that fails it, and the next one may find another shard's copy dead too. Each
  further run reads the other copy of at least one more shard. When a run fails and
  there is none, the search ends: with the partial answer if it had one, and otherwise
  with its error, which names the first failure and the last. When the second run hears every shard and refuses the request
  as invalid, that is the error.
- It happens only when a copy failed: the errors a replica may answer for,
  listed above. A copy that refuses because it is overloaded (`RESOURCE_EXHAUSTED`)
  starts one more run and no others, whatever that one finds. A refused request, a moved version or
  an error of the coordinator's own ends the search at once.
- It happens only when another copy may help. A shard that ends the search and
  has no copy left to try ends it at once, whichever other shard has one,
  unless a partial answer will do. A shard the search goes on without, such as one
  its filter rules out, doesn't count here.
- A shard can also fail once the search's rows are merged: a boost, the values of the
  hits or the texts for a reranker are read then. Its rows can't be taken out of such an
  answer. When both copies failed or there is only one, a search that accepts a partial
  answer runs once more without the shard, and the answer names it as lost. A relay that
  says it has shards left is asked once more instead. It then goes on without the node it lost.
  When that node answers the relay's first calls and fails only late ones, the relay loses
  it again, and is then left out as a whole, with the shards it has left.
  Counts, facets and whatever else needs every shard end with the error, and so does a
  search whose last shard failed. Shards that die one after the other cost a run each. A search
  that shards end because they are overloaded does this for the last time in its third run.
- A column that no shard knows is refused only once the shard that failed was
  asked too: when a search went on without that shard, it starts over before it
  calls the column misspelled.
- A search that accepts a partial answer starts over as well, so it lacks a
  shard only when both copies failed. A shard that has no replica and was lost
  stays out of the second run, so it is not waited for again. A second run that has no
  more shards than the first does not replace its answer.
- A vector search asks the other copy within its run, also between its passes. When
  that one fails as well, no copy is left to start over with.
- A relay that answered a scan without a shard below it counts as a copy that
  failed, when the relay has a replica. The search starts over there, and the
  answer that more shards stand behind in full is returned. Until that shard is back, every
  such search runs twice.
- When both copies are relays that lack shards below them, the answer has what the
  one with more shards left has. Two relays over the same shards are such a pair. A
  relay asked for a whole answer refuses with the reason `relay-lacks-a-child`
  (`psearch-refusal-reason`) and says in `psearch-shards-left` for how many shards
  it could answer. One with none left gives no reason. To count them it waits for
  its other nodes as long as a version check may take. When the other copy was
  asked for a whole answer too and refused, a third run takes the part of the
  better one, unless an earlier run's answer has it already. A relay that failed
  because a node below it stayed silent has used up most of the shard timeout. The
  other copy is told how little is left, so that it can still say what it lacks. If it
  wasn't asked in that run, the next one asks it for its part at once, and a third run
  takes the first copy's part if that has more shards.
- When the primary relay lacks a shard and its replica refuses because of the state
  it is in (`FAILED_PRECONDITION`, as when its shards lack rows), the answer has the
  primary's part. The other way round the primary's refusal ends the search, as
  everywhere. A search that wants every shard is refused, and so is one
  whose request a copy calls invalid or forbidden.
- Each run asks every shard again. A search whose shards fail one after the other
  costs up to one more run for each of them, and up to one shard timeout for each
  primary that stands still. With 16 shards that was up to 12 times the calls of a search
  without a failure.
- The query timeout covers all runs. Each gets what the ones before left,
  and ends early enough for a partial answer of the first to be returned.
- The answer is WARN with one `STARTED_OVER` for each shard whose copy failed,
  beside `REPLICA_FAILOVER` when that copy was the primary: the replica can lack its
  newest rows ([above](#answers-of-a-replica)). It mints no cursor.
  A request that carries a cursor never starts over: its versions are of the
  copies the page before was read from.
- A `QueryStream` starts over only while it has no rows to show. Once it has a
  revision with rows, it ends as its first run did, with the partial answer or
  the error.

A primary that stands still costs the shard timeout first: until then nobody
knows that it will not answer. Under the defaults the shard timeout is as long
as the query timeout, which leaves the second run half a second. Set the shard
timeout well below the query timeout to give it more.

## Cursors

`next_cursor` is minted only on a complete answer, and a resumed page that is
not one is refused with `FAILED_PRECONDITION` ("a cursor continues only a
complete answer, and this page is not one; restart from the first page"). A
page drawn from part of the fleet has no well-defined next page. A SUCCESS
answer is complete, and so is a WARN answer whose only issues are
`REPLICA_ANSWERED` ([above](#answers-of-a-replica)), `WIDENING_SKIPPED` or
`ROWS_BEFORE_CURSOR`: every shard answered that page. A list that ended at
`ROWS_BEFORE_CURSOR` would hide the rows that follow, which is the fault the
reason is there to tell apart.

This includes `REPLICA_FAILOVER`: while a shard's primary is down and its
replica answers, queries return complete rows under WARN and paging is not
available. Paging resumes once the primary answers again.

## Safety timeouts

Two timeouts bound a query. They are the only clocks that end a shard's
search work. Nothing else stops a walk early but a cancellation: by the caller; by
the coordinator when the query fails or when it drops a pass to run it
again; or by a relay that fails its scan, for its children. The streamed BM25
route drops a pass that lost a shard, and stops the other shards' scans
with it.

| Setting | Flag and configuration key | Per request | Default |
| --- | --- | --- | --- |
| Shard timeout | `--shard-timeout-ms`, `shard_timeout_ms` | `shard_timeout_ms` | 120000 |
| Query timeout | `--query-timeout-ms`, `query_timeout_ms` | `query_timeout_ms` | 120000 |

Each takes 1 to 3600000 ms; a value outside that range is refused by name.

- The shard timeout bounds each wait on one shard, primary and replica
  together. A shard it ends is `SHARD_TIMEOUT`, unless one of its copies
  had failed before with an error that fails the query, and a primary that
  runs it out is not followed by its replica in the same run
  ([a second run](#a-search-that-starts-over) is).
- A vector scan that reads under admission waits twice, each time within
  the shard timeout: for every shard's read receipt, and then for each
  shard's rows. That is every vector scan for a caller under a document
  grant or field permissions, and every one that names a vector field.
- A streamed vector search and the dense scan of a decomposed hybrid read,
  at the shard timeout, the deliveries that were already queued then, and
  no later one, so a shard that keeps sending rows cannot hold either past
  the timeout. A certificate among those deliveries counts. The decomposed
  scan then fails the query, and marks each shard still scanning as timed
  out.
- The identity exchange that closes a streamed row search with rerank
  candidates has a time limit of its own, taken when it starts: the shard
  timeout, what is left of the fan-out share, or, once that share is spent,
  half of what the request has left. The streams open with a window of the
  time the request has left, which a shard counts from the end of its scan
  and holds what the exchange needs for, so a shard that finished first can
  still be asked once another shard has run out the shard timeout. The
  coordinator ends the hold when the request ends. A relay asked for
  identities runs its own exchange with its children under the window its
  parent opened it with; the parent's limit and cancel bound it.
- The query timeout bounds the whole request. A caller's shorter gRPC
  deadline replaces it. On `QueryStream` it runs from acceptance of the
  stream through the terminal message.
- `Aggregate` is not bound by the query timeout. Percentiles take up to 64
  rounds over every matching row, each within the shard timeout. The caller's
  gRPC deadline ends a count, and so does an hour, the longest any request has.
- The fan-outs stop a little before the request's budget ends, so the
  response can still be assembled: a tenth of the budget, at most 500 ms.

A shard that hangs therefore costs the smaller of the shard timeout and what
is left of the fan-out's share of the budget. With both timeouts at their
defaults a hung shard uses that whole share, whichever step it hangs in.
`Query` reads every shard's versions before it searches, so a shard that
answers nothing is left out at that step, 119.5 s into the request, and
everything else the query does comes after.

A step that starts with less than the reserve left of the fan-out's share
waits half of what the request still has: 250 ms at first under the
defaults, then half of the rest each time. Every later step is left some
time that way, and none waits to the request's own deadline. A shard that
does not answer a late search step in time is lost like any other, so the
answer is WARN with fewer shards.

Not every late step may lose a shard. Every route that pinned its read
versions ends by reading the version of each shard it still has once more,
and that closing read fails the query on any shard's error, a timeout in its
halved window included. The fetch of identities and stored values, a boost,
a signal stage and the exact FP32 pass fail the query on any shard error as
well, and so does the exchange that closes a streamed row search which
carries rerank candidates: a shard that does not answer it in time fails the
query. So does a route that needs every shard, the quality-profile preflight
of a dense query, a query with no shard left, and an answer whose assembly
runs past the request's own deadline. An operator who wants a query to
outlive a hung shard with time to spare sets the shard timeout well below
the query timeout.

These are safety nets against a shard that never answers. They are not a way
to buy latency: a timed-out shard is always reported, never presented as a
complete answer.

Neither the flag parser nor the configuration file refuses a name it does
not know. A deployment that sets `--shard-deadline-ms`,
`--stream-finish-settle-us`, `--stream-finish-deadline-us` or
`--stream-poll-delay-us`, or a configuration key of those names, starts with
the timeouts above and nothing says the setting was ignored.

### Version check timeout

Under cached word statistics, a shard that a placement filter rules out is asked
only whether its counts still hold ([hybrid read views](hybrid-read-views.md)). A
search takes no row from it, so it does not wait the shard timeout for it.

| Setting | Flag and configuration key | Default |
| --- | --- | --- |
| Version check timeout | `--version-check-timeout-ms`, `version_check_timeout_ms` | 250 |

It takes 1 to 3600000 ms. The check runs beside the scoring calls. A shard that
says nothing in this time is treated like one that can't be reached: its cached
counts stay in use, it is not counted as lost, and the answer is whole. Relays use
the same setting for their children, but wait no longer than half of the shard
timeout their caller has (`ShardLegsRequest.caller_timeout_ms`), so that a frozen
child the search does not need never costs the caller the whole relay.

The default is far above what a healthy shard needs, since the check does no
search work, and far below what a user would notice as a hang. A shard slower than
that does not go unnoticed. Its answer is still awaited in the background, up to
the shard timeout and once per shard, and when it brings another version the cached
counts are dropped, so a later search reads them again. A longer time makes a
frozen machine cost every such search more. A shorter one lets more searches use
the counts from before a write.

## Rows kept from a shard that timed out

On the streaming vector route a shard sends rows as it finds them, and the
coordinator raises the shared floor from rows it has already received. When
such a shard then times out or fails, the rows it had sent stay in the
answer: floors derived from them have already pruned the other shards, so
dropping them would leave a hole no other shard can fill. The shard counts as
`shards_partial`, and its issue's `rows_retained` says how many of its rows
the response keeps.

A query that runs its selection again at a greater depth drops the first
run's rows, those kept from such a shard among them. The shard is not asked
again: it counts as `shards_missing`, its issue's `rows_retained` is zero,
and each of its `shard_stats` entries is `FAILED`. A node a relay went on
without is not asked again either, and its issue stands the same way. The
shards the next run asks again report anew, so each is listed once: their
statistics, and a relay's coverage, are those of the run that stands.

A shard whose stream goes away after it certified its scan, on a stream
that asks it nothing more, has answered in full: a failure that says only
that the shard or the way to it is gone (`UNAVAILABLE`, `DEADLINE_EXCEEDED`,
or any error the transport raised in place of a status the shard sent,
such as the `RESOURCE_EXHAUSTED` of a reset flood guard) changes nothing,
and marks nothing.
This holds on the coordinator's row streams, in the identity exchange once
a shard has sent its last summary, in the dense scan of a decomposed
hybrid, and on a relay's streams to its children. Any other failure read
after the certificate breaks the protocol of the stream and fails the
query, as a second certificate, a row after it, or the close of a stream
that still awaits its identity exchange does.

Each batch of a plain row stream carries the document identity of its rows,
read under the snapshot the stream opened on, so a kept row can be presented
without asking its shard again. A stream that collapses rows into parents
sends none. A later stage that would need the lost shard for a
kept row, a stored value or an FP32 rescore, cannot be served for that row.
The query then [starts over](#a-search-that-starts-over) without the shard and
its rows. A `QueryStream` that has shown rows fails with `UNAVAILABLE` instead,
and names the row and the stage.

## A shard lost on the unary vector route

On the unary vector route a shard returns its rows only when its scan ends,
and the shards prune against one shared floor meanwhile. A shard that is left
out after its floor raised the shared one may have had the others prune rows
that only its own rows outranked. The coordinator records the highest value
each shard raised the floor to. When the shards that answered hold `k` rows
that score above the lost shard's value, none of the rows they dropped under
it could be among the best `k`, and the pass stands. Otherwise the pass is
dropped, and the shards that are left are asked again without the lost one,
inside the time the request has left. Two kinds of pass are asked again
whenever a lost shard raised the floor: a search that collapses rows into
parents, which keeps groups and not rows, and a pass in which a shard
reports a graph walk that ended at the floor or on patience. Such a walk
may have skipped candidates under the floor and never reached rows above it,
and a walk that skipped under the floor and then ran out of patience
reports only the patience. Patience is on under the built-in FAST preset and
off under BALANCED, so under FAST a pass that loses a shard whose floor
counted is asked again as a rule.
A shard left out before any floor of its counted costs the pass nothing.
When no shard is left to ask, the query fails as its shards did.

A shard with a replica has two copies, and both may raise the floor in one
pass: a replica asked after a primary that raised the floor and then
failed, or a hedged replica beside a slow primary. The copy whose answer
stands for the shard searched under the floor the other copy raised, and
its walk may have ended against that floor before it reached the rows that
backed it. Those rows are in the other copy's answer, which the pass does
not have. A floor raised by the copy that did not give the shard's answer
is therefore judged exactly as a lost shard's floor is, by the rule above:
the pass stands when the shards that answered hold `k` rows above it, and
is dropped otherwise. The rule makes no difference between a complete
answer and a relay's partial one, between the two orders of the copies, or
for a replica that answers first in a hedge race. A hedge that wins can
therefore cost a pass: a slow primary may have raised the floor before its
replica answers, and when a walk of that pass ended at the floor or on
patience, or the shards that answered hold fewer than `k` rows above that
value, the pass runs again with the shard asked through the replica alone.
On a graph index a hedge that wins can then take longer than one that
loses.

When such a pass is dropped, the shard is asked in the passes that follow
through the copy that answered, alone. No second copy can then raise a
floor under its answer, so the passes end: each dropped pass either loses a
shard or ties one to a single copy. A replica asked alone for a failed
primary still reports `REPLICA_FAILOVER`, and when the copy asked alone
fails as well, its error is weighed with the one the other copy gave, as
for any pair of failures. A shard tied to one copy has no hedge and no
failover in those passes: when that copy fails, the shard is lost although
its other copy may have been well, and the loss is recorded against the
primary's address.

A relay cannot run its own part again, because its parent has already pruned
against the floors it sent up. A relay that loses a child whose floor was
above every floor the relay had seen, its parent's included, fails its scan
with the code of the child's failure. A parent that has no replica for that
relay goes on without the whole relay and applies the rule above to its own
pass. One hung leaf under a relay can therefore cost the answer every leaf
of that relay, and a second pass over the rest.

## Lexical and hybrid queries

- **BM25.** Scoring uses fleet-wide statistics gathered in a first round. A
  shard that fails in the scoring round is left out, and the statistics of
  the first round stay in force: the remaining rows score exactly as they
  would have in the complete answer. On the streamed BM25 route a pass that
  loses a shard is dropped and run again without it. One case reads the
  statistics again: a shard that refuses the scoring round because its
  statistics moved has the round run once more with fresh statistics, and
  those come from the shards the request still has.
- **Hybrid.** One call per shard serves the vector leg and the BM25 leg
  together. A shard that fails it is missing from both legs, under
  `QUERY_STAGE_HYBRID`, so the fusion never sees one leg of a shard without
  the other. The clustered vector backend answers the vector leg for every
  shard before any shard is asked, and the coordinator places its labels
  on shards from what each shard says of itself in a health read that
  waits the shard timeout. The vector rows of a shard that then fails the
  hybrid call are dropped with its BM25 rows. A shard that is down
  or silent in that read, or was lost before it, is missing from both legs
  as well.
- **Boosts and signals.** A boost or a signal stage scores rows that are
  already merged into the answer. A shard the request went on without
  before that holds none of those rows and is not asked: the stage scores
  the rows of the shards the request still has, under their statistics. A
  row the answer kept from a shard that stopped answering cannot be scored,
  and ends the run. From the stage's first call on, so does a shard that
  fails: the answer could not be presented without a shard whose rows it
  holds. The search then [starts over](#a-search-that-starts-over) without
  that shard where it may.
- **Reranking.** The shortlist is reordered only once the reranker has
  answered. A reranker that times out or cannot be reached leaves every
  score and position of the stage before it as it was, and so does a text
  fetch that needs a shard the request went on without. A shortlisted row
  without text is never sent to the reranker. It keeps its score from the
  stage before and is placed after the reranked rows, in its earlier order,
  under `MISSING_CANDIDATE`. An answer that does not score each row it was
  sent exactly once fails the query as an integrity error. A query that
  runs its selection again at a greater depth forgets what the reranker of
  the dropped run reported.

## Dense execution receipts

A dense query's receipt says how far its scan went, and it is built from the
shards that answered in full. An answer that goes on without a shard never
certifies exhaustive coverage: its receipt reports
`DENSE_COVERAGE_CANDIDATE_SET` even when every shard that answered was
enumerated. A complete answer under `REPLICA_FAILOVER` keeps the coverage
its shards certify.

The dense policy optimizer measures whole answers only. It asks for each
measured query with `allow_partial_results` off, and a measured query that a
replica answered for its primary ends the sweep with `ABORTED`, so no point
is fitted to a fleet that changed under it.

## Rows that are coming back

A shard whose last stop kept rows in the log starts without them and adds
them again in the background ([mutations](mutations.md#rows-that-wait-over-a-stop)).
Until it holds all of them it says so beside every answer that selects or
counts rows: a `RowsComingBack` message in the response metadata
`psearch-rows-coming-back-bin`, with how many rows its last stop kept. The
shard reads that before it answers, and rows only come back, so an answer
without the message lacks none.

- A request that accepts a partial answer gets the rows that are there, with
  WARN and one `ROWS_COMING_BACK` issue for each such shard. The issue names
  the shard and says how many rows it is bringing back. It has no stage, since
  every part of the query goes without them. The shard counts as partial, a
  dense receipt certifies no exhaustive coverage, a document group is not
  `complete`, and no cursor is minted. A browse is served like that too, by id
  or sorted: it lists the rows that are there.
- A request that refuses a partial answer, one that carries a cursor
  included, fails with `UNAVAILABLE` and the same words.
- So does a route that needs every shard ([next section](#routes-that-need-every-shard)),
  whatever the request accepts.
- `Aggregate` needs every shard too. `Suggest` and `TermSuggest` run outside a
  request and carry no status, so they fail with `UNAVAILABLE` as well.

A shard the filter rules out says it as well, when a version read or a
statistics round asks it. The query then reports it, as it does a shard that
is down there.

The shard's replica is not asked in its place, whatever the request accepts. A
replica gets rows from the log up to the last sealed one, so it lacks the same
rows and does not know it. When it answers for a reason of its own, because the
primary is slower than the hedge delay, the answer says nothing of them, as it
says nothing of other rows that a replica is behind with. The health summary
has no mark for a shard that is bringing back rows. `Health`,
`CheckBackendRows` and `ResolveParents` say it too. Other reads of rows by their ids, as the stages
after a selection make, say nothing, since the ids come from an answer that
did. `PreviewDocuments`, which takes ids from its caller, leaves out a row that
is not back.

## Routes that need every shard

A missing shard fails these routes whatever the request accepts, because
their answers are counts or exact sets that part of the fleet cannot give:
decomposed hybrid, the boolean fan-out, aggregations and
percentiles, suggest, rescore, candidate fetch for reranking, membership
reads, the quality-profile preflight of a dense query, and each arm of a
`VariantSearch`. An arm is held to every shard whatever it asks: the
comparison carries no status, and a ranking over part of the fleet would
read as a difference between arms. A replica that answers for a shard of an
`Aggregate` is named in its `issues`, with WARN.

A browse is no such route: it lists rows, and the rows of the shards that
answered stand in their order without the rest. It goes on without a shard
like a scored search, whether it serves filters alone, a sorted lexical leaf
or the unscored rows of a text that [filters stand
for](query-api.md#filters-read-from-the-query-text). An aggregation over a
browse is a count, so the query fails and names the shard the browse went on
without.

A lineage read, as a collapse by `parent_id` or `group_id` makes, does not
ask a shard the request already went on without: the rows left to collapse
are on the other shards, as for a collapse by a value column. A row kept
from such a shard fails the read, since only that shard knows its lineage,
and so does a shard that fails the read itself. The search then
[starts over](#a-search-that-starts-over) without the shard and its rows.
Document expansion has its own [rule](query-api.md#document-mode).

A cascade is no such route either. It finds rows by their vectors, then scores
their words, each row on its own shard. A shard that is lost to the scan is missing
from the answer. One that is lost to the scoring had rows that kept others out, so
the request forgets that run and does both steps again without the shard.

The boolean fan-out and decomposed hybrid hold the whole
request to this from their first step. A shard that fails any call of
theirs, the statistics round included, fails the query with its own error.
A request that already went on without a shard, one that was unreachable
when the query pinned its read versions, fails with that shard's error under
`UNAVAILABLE`, `DEADLINE_EXCEEDED` for a shard that timed out, or
`RESOURCE_EXHAUSTED` for one that was out of capacity.

An answer of the boolean fan-out or decomposed hybrid counts every
shard it asked as complete, since it stands only when each of them answered.
The clustered vector backend is one index over the whole fleet, and it knows
nothing of deletes or of shards that are away. Before it is asked, each
shard says whether it holds deleted rows, or which of its rows pass the
filter. A shard that fails that read, or was lost before it, has its rows
left out of what the backend may return, and is counted as missing. So is a
shard whose rows are not those the backend was built from, with the reason
`QUERY_ISSUE_REASON_BACKEND_OUT_OF_DATE`
([why](clustered-turbovec.md#a-backend-that-is-out-of-date)). Once a
shard says that it is still bringing back rows, every shard lists the rows it
has, and the backend may return only those.

Each shard behind the answer is asked for its rows again when the search has
all its reads. One that was renumbered meanwhile fails the search with
`UNAVAILABLE`. One that is gone by then cannot confirm the rows it gave: a
`Search` or `HybridSearch` runs again without them, the shard is counted as
missing, and a strict request fails. A `Query` keeps them, since it read
every row at the versions it began with.

A `Search` that collapses rows into parents reads each
batch's lineage from its shards: when one fails that read, the pass runs
again without its rows. A later read of a `Query`, such as its closing
version read, fails the request, as it does over the shards' own vectors.

## What a restricted caller sees

`status`, the shard counts and `timed_out` of `coverage`, and the `reason`,
`stage` and `shard` of each issue are disclosed to every caller. An issue's
`target`, `detail` and `rows_retained`, and all of `shard_stats`, are
execution details: a caller under a document grant or field permissions
reads them as empty. See [query disclosure](query-disclosure.md).

A document grant names columns, and at least one shard of the answer has to
hold each of them. When the only shard that holds one is lost, the query
fails with `FAILED_PRECONDITION` instead of going on without it: every
version read checks the columns over the shards it read, and every `Query`
ends with one. A column that a score stage or a lexical projection reads
follows the same rule with `INVALID_ARGUMENT`.

## Health

`ClusterHealth` grades each target and the fleet as `HEALTH_STATUS_OK`,
`HEALTH_STATUS_WARN` or `HEALTH_STATUS_CRITICAL`.

- A target the probe cannot reach is CRITICAL.
- So is a target that answers but cannot be the shard it is listed as. It
  serves another collection, it is a replica whose ids do not start where its
  primary's do, or it holds ids that another shard holds too. An address that
  names the wrong node, in the node list, in the shard map or after a node
  moved, shows up this way. `error` says what the target reported and which
  target contradicts it. When two shards hold the same ids, both are named,
  since the reports do not show which of the two is wrong. A shard without
  rows shares no ids yet and is not named.
- A target is WARN when it answers the probe, but a query on this
  coordinator timed out on its shard, found it unavailable or was served by
  its replica. The issue stands until the shard's primary has answered both a
  health probe and a query cleanly since. `standing_issue` gives the reason.
  Searches don't wait for the probe: a vector search reads the shards before it
  scans them, instead of at the same time, only until that primary has answered
  a query cleanly.
- The fleet takes the worst status among its targets, except that a shard
  with one CRITICAL target and one that is not is WARN: its queries are still
  answered.

A query marks a shard it went on without, a shard whose replica answered
for it, and a shard whose timeout or unavailability failed it, whichever
call that was: the search itself, a statistics or scoring round, a version
or backend read, a fetch, a rescore, an aggregation inside a request, a
membership read, the identity exchange of a stream, also for a shard it can
no longer send its request to. A streamed search marks a shard when it
leaves it out, and every shard that is still scanning when it reaches the
shard timeout, also when the query fails at the first of them or at a
failure it reads at that moment. An identity exchange that runs out its
time marks the shards it had asked and was still waiting for, and no
other. A relay that answers without one of its leaves is marked at its
parent for each timeout, unavailability or failover it reports below it,
and such an answer is not the clean query that clears a mark. A mark is
recorded against the shard's primary address.

What a mark does not say:

- That a query failed or went on without the shard. A revision of
  `QueryStream` reads the shards on its own. When such a read fails for a
  request that accepts a partial answer, the revision is skipped and the
  shard is marked all the same.
- That the shard was slow by the operator's measure. A wait on a shard ends
  with the request's budget when that is shorter than the shard timeout
  (see the safety timeouts), so a caller's short deadline can time out, and
  mark, a healthy shard. A count is the exception: the caller's deadline is
  the only limit on it as a whole, and marks no shard.
- Which shard failed first under admission. When one shard fails a scan
  that reads under admission and the request may not go on without it, the
  read barrier closes for every shard, and the error reaches the
  coordinator through whichever shard's call reports it first. That shard
  is named in the error and marked, and the shard that failed first may
  carry no mark.
- Whether a shard that hung in the reranker's text fetch was slow. The
  fetch runs under the shard timeout, and each of its calls carries the
  time left as its own `grpc-timeout`. That timer and the clock of the
  fetch as a whole run out together. When the call's timer is seen first,
  the call ends as one that broke in transit and the shard is marked
  unavailable; when the clock of the fetch is, the shard carries no mark.
  The query sees the same either way: a reranker stage that timed out.
- Which leaf failed below a relay. The mark names the relay.
- What a dropped pass saw. A relay's lost child or a failover in a pass of
  a unary vector search that is then dropped and asked again is marked
  only when the pass that stands sees it again.
- That a shard's stream went away after its whole answer. Such a failure
  changes nothing (see the rows kept from a shard that timed out) and
  leaves no mark.

The suggest routes run outside a request: they report no status and leave no
mark. They fail while a shard is bringing back rows.

## Relays

A relay reports its own status, coverage and issues to its parent, and the
parent merges them: the coverage counts the leaf shards below the relay, and
each forwarded issue names the relay's shard index and the address of the
child that failed. The parent's `allow_partial_results` travels down with the
call.

What its children say of rows they are bringing back a relay passes on with
every route: its scan (`SearchShard` and `StreamSearch`) has an issue for each
such child, its `Bm25QueryStream` completion and the metadata of every other
answer have the sum of the rows and of the shards they are of. The relay
itself refuses only a scan whose parent refuses a partial answer. For every
other route the parent decides.

A relay sends its coverage with a vector search (`SearchShard` and
`StreamSearch`), with a search for words, with the legs of a hybrid search
(`ShardLegs`), with a listing (`BrowseShard`) and with
the reads a request begins with (`TermStats` and `GetVectorBackend`). A relay the
parent loses as a whole sends none, and neither does one that answers any other
route, such as a boolean query, so the parent counts such a relay as the leaf shards
it last reported with one of those reads, or with a search for words or a listing:
`GetVectorBackendResponse.leaf_shards` is 1 from a node and the children's sum
from a relay, through relays of relays, and a relay refuses a child that
reports 0. The parent keeps the count by the shard's primary address and takes
it again from every such read it makes of the shard: the version reads of a
`Query`, the statistics, the vector backend, and the row-count probe any
coordinator makes before a vector scan, until it knows the shard's rows. The
backend reads refuse a count of 0 but for the probe, which skips it. An answer
without a node counts as many shards below that node as the relay last heard
of, which may be too few, so it never lowers the count. A parent whose first
read of a relay already failed counts it as one shard. The count is every leaf
the relay reported, including leaves its own filter would have left out of the
search. A relay counts a child relay it loses the same way, in the coverage it
sends up.

When the parent accepts a partial answer, a relay goes on without a child that
is away, too busy or silent:

- in the reads a request begins with: `TermStats` and `GetVectorBackend`. So a
  child that is down when a query starts is missing alone, as it is with no relay
  above it. The version the relay gives then marks that child as left out, and a
  call under that version has to name it in `left_out`, or the relay refuses it
  with `UNAVAILABLE`: the child may be back, with rows that no count holds;
- in a listing, on `BrowseShard`;
- in a search for words, on `Bm25Query`, `Bm25PhraseQuery` and `Bm25QueryStream`.
  Once candidates or a floor of the child went up in a stream, other shards may
  have been pruned by them. The relay then ends the stream with WARN, no rows and
  an issue that names the child, and the parent runs the round again without it;
- in the legs of a rank or blend hybrid, on `ShardLegs`. Where the vector leg
  streams beside that call, each of the two may lose another child. The parent then
  runs both again without either of them, as it does for a shard of its own. With a
  clustered vector backend, whose rows are of every shard, the relay is lost as a
  whole;
- in the scoring of a cascade, on `Bm25Rescore`. The parent runs the scan again too,
  as it does for a shard of its own;
- in a vector search, on `SearchShard` unless the child's floor had counted (see
  the unary vector route above), and on a `StreamSearch` that asks for no
  identities: a relay asked for identities holds its children to the exchange, so
  in a streamed row search with rerank candidates one failed leaf costs its parent
  the whole relay.

Once the relay has given rows in a run of the query, its reads and scoring rounds
need every child again: some of those rows may be the child's, and only the relay
knows which. A listing that adds rows to scored ones, as for a text that filters
stand for in part, may lose a child, and the text is then scored again without it.

A decomposed hybrid needs every shard, over a relay too. When every child of a relay failed, its error names them all, and the
parent goes on without the relay. A shard whose copies are two relays is read
whole or not at all in the first reads: the other relay may have what the first
one lacks.

The parent says with each of these calls how long it waits
(`caller_timeout_ms`). A relay gives its children that long less an eighth, and
less a second at most, or its own shard timeout when that is shorter, so that a
child that stands still is given up while the parent still listens. For a
`StreamSearch` with identities only the relay's own shard timeout applies. A
`grpc-timeout` counts in the same way, and a scan fails when it runs out. A
relay reads its children's deliveries before it checks the time, so a child
that keeps sending can hold it past it. A relay of an older version does not
know the field: a silent child there costs the parent the whole relay, and the
answer says so. A relay that reads past the names in the `left_out` of a keyword or
`ShardLegs` call could give rows of a child that is back. An answer therefore states
`left_out_heeded`, and the parent loses a relay whose answer does not.

Before any shard is searched the coordinator asks each for its vector
backend, or for its version, and a child that accepts connections but never
answers holds the query for that long, once. A relay does not know the filter
at that point, so this is so for a child that the filter rules out too, and the
answer then says that it lacks that child. With no relay above it such a shard
costs neither, once the coordinator knows its version.

A child a relay left out of a search stays out for the rest of the query, as a
shard the coordinator asks itself does. Every later request of the query to
that relay names the child in `left_out`, by the address its issue gave: a
second scan, a listing, the vector backend, the statistics, a value or lineage
read, a rescore, a document's chunks, and the version check that closes the
query. The relay asks the other children, hands the list on to the relays below
it, and answers over the rest, so the child's statistics and rows are in no
part of the answer, also when it is back before the query ends. The rest of the
answer is still held to one version: the relay reads the version of every child
it asks, keeps the one the query pinned for the child left out, and its own
version stays the same only when none of the others moved.

A read of rows, statistics or versions fails the query when a child fails in
it for the first time, as it does for a shard the coordinator asks itself once
the rows are merged. A child whose rows the answer keeps (`rows_retained`) is
not named in `left_out`, since those rows still need it: a read after the
search asks it, and fails while it is down.

## Console

The search console shows a banner above the hits of a WARN answer with the
shard counts and one line per issue. A SUCCESS answer shows nothing.

## Evidence

- `tests/query_api/shard_loss.rs`: an unreachable shard on the dense,
  lexical, FP32 and browse routes under each value of `allow_partial_results`,
  unary and streamed; zero shards answering; shard statistics; shards that
  score in different spaces; the dense receipt of an answer that went on
  without a shard; boolean and decomposed hybrid counting every shard and
  failing without one; a membership read waiting no longer than
  the shard timeout; a variant comparison failing without a shard whatever
  its arms accept.
- `tests/query_api/behind_relays.rs`: a shard that is down, frozen, or fails or
  hangs only for the scan, behind no relay, one, two, and one beside a plain
  shard: the same rows, coverage and named shard every way, for vector searches,
  listings, searches for words and hybrid ones, on a coordinator that has heard of its shards and one that has not;
  a shard that is back in the middle; an older relay.
  `tests/relay/hybrid_without_a_child.rs`: the two calls of a hybrid search that
  lose two children, a child that the filter rules out, and what a relay answers
  for both legs. `tests/relay/first_reads_without_a_child.rs`: what the version of such a read
  stands for, and that a relay answers before its parent stops waiting.
- `tests/query_api/listing_loss.rs`: a browse, by id and sorted, that loses a
  shard minting no cursor, the page after a cursor failing, an aggregation
  naming the shard, and shard statistics.
  `tests/turboembed_query/listing_loss.rs`: the same loss at admission, in the
  scoring round and in the browse, over shards and over a relay, for every
  kind of browse.
- `tests/clustered_turbovec.rs`: the clustered backend and the shard
  fan-out report the same coverage.
- `tests/hnsw/widen_skipped.rs`: a shard that fails after it paused its graph
  walk gives WARN with `WIDENING_SKIPPED` and complete coverage, directly and
  behind a relay, also to a search that refuses a partial answer.
  `tests/hnsw/widen_outdated.rs`: a paused shard the node can keep no longer
  goes on alone, through a relay too, and the search is a SUCCESS that counts
  it in `widenings_at_once`.
- `tests/hnsw/pages.rs`: lists of pages over a graph search. Every page is
  full and has a cursor while rows follow, no row comes twice, a page whose
  search found rows before its cursor says so with `ROWS_BEFORE_CURSOR` and
  the count, also to a request that refuses a partial answer, and a list
  paged to its end stops at the search that came back short.
- `tests/hnsw/pages_in_hand.rs`: the short page that such a page's first
  search cut. It is served, with cursor, count and warning, when the search
  for more is refused by a shard or not answered in time, when the
  request's time or `max_k` allows no second search, and then every shard
  stands behind it. A list of groups keeps its cursor while groups follow.
  A list goes on when the walk does not find the cursor's own row again.
- `tests/query_api/shard_faults.rs`: a shard lost in the BM25 scoring round
  with the statistics unchanged; a shard missing from both hybrid legs; a
  shard that hangs past the shard timeout; errors that fail the query
  whatever it accepts; a shard lost after its floor raised the shared one,
  with the rest asked again; boolean and decomposed hybrid failing
  at the statistics call their shard fails; a search call that breaks in
  transit counted as a shard that is away, and a version read, a scoring
  round, a boolean evaluation or a hybrid call that breaks in transit
  failing a strict query as `UNAVAILABLE`.
- `tests/query_api/late_loss.rs`: a lost shard's floor costing a second pass
  only when it could have cost a top row; a boost scoring the rows of the
  shards a query still has; a shard that fails a boost call failing the
  query; a vector search with no shard left failing as its shards did.
- `tests/query_api/clustered_loss.rs`: a shard that fails the hybrid call
  under the clustered backend is missing from both legs; a shard that is
  down, or fails its deleted-row count, its filter bitmap or its label range,
  is left out of a `Search`, a `Query` and a hybrid, and fails
  every strict request, a silent one after one shard timeout; a cascade whose
  shard fails the scoring;
  a shard lost once its live rows were read.
- `tests/query_api/replica_failover.rs`: complete rows under
  `REPLICA_FAILOVER`, health WARN and CRITICAL and the return to OK, and the
  cursor rule; on a plain search and on a `Query`, a replica answering for
  a primary whose call breaks or that reports a fault of its own, and left
  unasked by a primary that refuses the request or runs out the timeout;
  the error of one copy standing when the other never answers, in the
  search call, the version read and the backend read, and for a hedged
  replica beside a silent primary; health WARN for a shard whose timeout
  failed a query, unary and streamed.
- `tests/query_api/health_marks.rs`: health WARN for a shard that refused
  or hung in a scoring round, a boolean evaluation, a hybrid call or either
  leg of a decomposed hybrid and failed the query by it; for a shard that
  fails the read that closes a query; for every shard still scanning at the
  shard timeout; the backend read failing over before a unary search and
  not before a streamed one; a copy that fails the row-count probe leaving
  the shard to its search, at once after a refusal, the primary or the
  replica failing first; a shard whose dense stream fails after its whole
  answer, in a decomposed hybrid, neither marked nor named; a shard that
  finished first resolving its rows after another ran out the shard
  timeout.
- `tests/rerank_stage2/fallback.rs`: a reranker that refuses, hangs or has
  no text for a row.
- `tests/relay/child_loss.rs`: a child's issue forwarded through one and two
  relay levels; a child lost after its floor went up takes its relay out,
  counted as that relay's leaves, and the root asks the other relay again; a
  child whose call breaks in transit counted as a child that is away, on
  both search routes; a replica relay that answers, in full or in part,
  under a floor of its failed primary relay asked again alone; a relay that
  went on without a child marked in the fleet's health, and its shard
  statistics naming its primary, not its replica, with a WARN status; a
  child whose stream fails after its whole answer staying in the answer.
- `tests/relay/leaf_count.rs`: a relay lost as a whole counted as the leaves
  it last reported, lost before its search on both search routes, at a
  dense `Query`'s second backend read, and as a relay over relays, and as
  one shard by a root that has read no backend from it; a lexical answer
  over relays counting one shard a relay before the root reads their
  backends and their leaves after a `Search` or a dense `Query`, and a
  cascade or global-rank hybrid answer counting their leaves on a new
  root, the global rank from the row-count probe alone; a relay
  that loses a child relay counting that relay's leaves, also when it
  knows them only from its own `GetVectorBackend`.
  `src/coordinator/request_scope/coverage_tests.rs`: a shard with no
  coverage of its own counted as its target's leaves, partial with rows
  kept, and sums that stop at the largest count. `src/relay/vector_tests.rs`:
  a relay's leaf shards summed, and a child with none or a sum that
  overflows refused. `src/coordinator/vector_rows.rs` and
  `src/coordinator/health_ledger.rs`: the counts the probe and the ledger
  keep, one before any report.
- `src/coordinator/vector_fanout/hedge_tests.rs`: which copy's answer or
  error stands for a shard, with the copies ending in either order, and
  with one of them still silent at the shard timeout.
  `src/coordinator/vector_fanout/dispatch_tests.rs`: a floor of the copy
  that did not answer judged as a lost shard's floor, and a shard tied to
  one copy asked through that copy alone.
- `tests/parents_colocated/fleet_verdict.rs`: an answer that went on without
  a shard claims no colocation, on both search routes, flat and through a
  relay, and with the shard lost at the backend read before any search
  asks it.
- `src/relay/floors_seen.rs`: which child floors count against a relay.
- `tests/document_mode/relay_loss.rs`: a node that dies in the vector scan
  below one and two relay levels, on both search routes, for rows with a
  projection, a lexical boost, a collapse and document mode: the answer of a
  coordinator that asks the nodes itself, the strict request that fails, and
  the whole answer of the next query; a change on a node still asked that
  fails the partial query; a relay's version, lineage, values, rescoring and
  chunks without a child it is told to leave out.
  `src/coordinator/request_scope/left_out.rs`: which lost nodes a relay is
  told to leave out.
- `src/coordinator/stream_run/kept_row_tests.rs`: a row that raised the
  floor is kept after its shard times out, a shard that keeps sending rows
  past the shard timeout has timed out, and a certificate delivered before
  the shard timeout counts, all under a paused clock.
  `src/coordinator/stream_run/late_delivery_tests.rs`: what a shard left
  out at the shard timeout still delivers cannot break the identity
  exchange; a shard that fails on its stream is marked when it is left
  out; a failure read at the shard timeout leaves the shards still
  scanning marked; a shard the exchange can no longer send its request to
  is named and marked; a shard that fails after it certified its scan, or
  after it closed its identity exchange, has still answered in full; one
  that breaks its stream's protocol after its certificate fails the query.
- `src/coordinator/request_entry_tests.rs` and
  `src/coordinator/stream_cancel_tests.rs`: a unary shard call, a stream
  fan-out and an identity exchange that fail or run out their time mark the
  shard, the exchange only the shards it was waiting for, under a paused
  clock; a shard holds what the exchange needs to the query deadline. `src/coordinator/request_scope_tests.rs`: the losses a relay
  reports mark it, and its partial answer clears no mark.
  `src/coordinator/rpc_query_stream.rs`: a `QueryStream` that fails on a
  call broken in transit completes as `UNAVAILABLE`.
- `src/coordinator/request_entry_tests.rs`,
  `tests/field_grants/streaming_boolean_and_revocation.rs` and
  `tests/field_grants/partial_answers.rs`: what a restricted caller reads,
  of a whole answer and of one a shard timed out of, and a boost under a
  document view going on without that shard.

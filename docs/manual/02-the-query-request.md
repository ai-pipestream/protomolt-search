# The query request

`SearchService.Query` takes a `QueryRequest`. It has three parts that are easy
to confuse, so the contract keeps them separate:

1. **Selection** determines which documents are candidates and produces the base
   relevance signals.
2. **Boosts** rescore that fixed candidate set. A boost can reorder, but it
   cannot add or remove a document.
3. **The scorer** combines named signals into the final order.

## Selection shapes

`QueryRequest.selection` is a tree of four node kinds.

**A lexical leaf** (`SearchQuery.lexical`) is BM25 over analyzed text. It has
the query text and the analysis options, and optionally a phrase constraint,
term prefixes, synonym rules, and a score-function chain.

**A dense leaf** (`SearchQuery.dense`) is vector relevance. It has the query
vector, a score mode, and an execution mode.

**A filter leaf** (`FilterQuery`) determines membership and produces no relevance
score. On its own, or ANDed with other filters, it is a **browse**: the matching
documents in global id order, with no scoring. Under OR a filter is rejected,
because a document admitted with no relevance has no defensible position in a
ranked list.

**A composite** (`CompositeSearchStrategy`) is AND or OR over child nodes plus
an explicit strategy saying how the scoring leaf nodes establish the base order.
The AND/OR is about membership; the strategy is about score combination. The two
are stated separately on purpose.

**A boolean tree** (`BooleanQuery`) is the recursive form: `must`, `should`,
`must_not`, and `minimum_should_match`, nestable to 64 levels. Every clause may
itself be a search, a filter, or another boolean node. Membership is resolved
with exact shard bitmaps, and only the documents that pass get scores. Relevance
is the sum of the matching positive scoring clauses unless a scorer replaces the
combination. `minimum_should_match` of 0 resolves to 1 when there are SHOULD
clauses and no MUST clause, and to 0 otherwise; a value above the SHOULD count
is rejected.

`maximum_should_match` is the upper side: the most SHOULD clauses a document may
match, where 0 is no limit. The two together count clauses:

| Wanted | `minimum_should_match` | `maximum_should_match` |
|---|---|---|
| any of them (OR) | 1 | 0 |
| at least N | N | 0 |
| exactly N | N | N |
| exactly one of two (XOR) | 1 | 1 |
| at most N, none included | 0, beside a MUST clause | N |

A maximum above the SHOULD count, or below the resolved minimum, is rejected.
The bounds decide membership only: a document that passes scores the sum of its
matching clauses, as without them.

## Hybrid composites and their fusion modes

A composite of one dense leaf and one lexical leaf under OR is the hybrid shape.
`SelectionScoreStrategy` picks how the two combine:

- **`rrf`** (global-rank reciprocal rank fusion). Each side is merged across
  shards by raw score into a global ranking, then fused once with
  `w / (rrf_k + rank)`. `rrf_k` defaults to 60. For `k` at or below the per-side
  depth this returns what a single-machine index would.
- **`score_blend`**. Each side is truncated tie-complete to the per-side depth,
  its retained scores are normalized (`MIN_MAX` by default, `Z_SCORE`, or
  `NONE`), and the normalized values combine (`ARITHMETIC` by default,
  `GEOMETRIC`, or `HARMONIC`). Score gaps stand, where RRF flattens every gap
  to the distance between adjacent ranks.
- **`decomposed`**. The exact top-k over the raw weighted sum
  `dense_weight * v(d) + lexical_weight * b(d)`, with no truncation of either
  side. Both weights must be positive. Every document in the corpus is accounted
  for, including documents that are mediocre on each side but strong combined.
- **`cascade`**. The gate side selects its tie-complete top `selection_k`, and
  the other side reranks that pool. `CascadeScore.gate_id` names the gate, which
  must be the dense leaf. The composite's operator must be left unspecified,
  because membership belongs to the gate, and AND and OR both describe
  something else.
  Note the trade: a keyword-strong but vector-weak document does not enter the
  pool and does not appear.
- **`single`**. One scoring leaf; its raw relevance is the order.

Per-side weights follow one rule everywhere: absent means 1.0, an explicit 0
disables that side. Disabling both is rejected.

## k and selection_k

`k` is how many hits come back. `selection_k` is how deep the selection phase
goes: the per-side depth for the composites, the gate depth for cascade, the
pool a boost or a scorer works over. `selection_k` defaults to `k`, and
`k <= selection_k <= max_k` is enforced. `max_k` is a coordinator setting
(`--max-k`, default 10000); a `k` above it is an error, not a clamp.

A `selection_k` that no phase would use is rejected as a silent no-op.

## Paging

Set `QueryRequest.cursor` to a previous response's `next_cursor`, and repeat the
rest of the request unchanged. The token embeds the boundary hit's rank, exact
score bits, and doc id. Resumption re-finds that hit bit for bit; if it is
missing or its score moved, the request fails with FAILED_PRECONDITION and you
start again from the first page. Documents ingested after a page that would rank
before the boundary are skipped, which is what search-after paging means.

How depth grows differs by shape. A single leaf pages by fetching deeper, capped
by `max_k`. An exact leaf's order does not depend on depth. A graph (HNSW) leaf's
does: the deeper search of a later page can find a row that ranks before the
cursor and that the earlier page missed. That row is as a rule on no page, since
a page holds what comes after its cursor. The page tells you: `rows_before_cursor`
counts such rows, and the answer is a WARN with `ROWS_BEFORE_CURSOR`. A count of
zero is no proof that nothing was passed over: a deeper search that loses one row
and finds another shows no difference. The page is
whole all the same and its cursor goes on. A page can come back with fewer than
`k` rows and a cursor: go on with that cursor. Only an empty cursor ends a list.
Rows found late also use up depth, so such a list reaches `max_k` a few rows
earlier. To see those rows, start again from a first page that asks for more
rows. A composite, or any
query with a scorer, pages inside its fixed `selection_k` pool, because RRF
ranks, blend normalization, and the cascade gate all move with the pool. An
exhausted pool gives an error naming `selection_k` as the knob to raise.

A full page always returns a `next_cursor`. An empty `next_cursor` ends the
list: the search came back with fewer rows than it was asked for, so no hit can
follow at the served depth. Go by the cursor and not by the page's length. A
page that rows before its cursor would leave short is searched again deeper, up
to three times, so it is full as a rule; if it is still short after that, it has
a cursor and the list goes on. A token issued by one shape is rejected on
another.

## The streaming query

`SearchService.QueryStream` wraps the same `QueryRequest`; its
`query_timeout_ms` runs from acceptance of the stream through the terminal
message. It sends **complete replacement snapshots**, not patches: each
`QueryStreamRevision` has a strictly increasing revision number and a full
ordered hit list, so a slow client can skip intermediate revisions and apply the
highest one it has.

The last message is one `QueryStreamCompletion`. Its `response` field is
the same `QueryResponse` the unary route would return, and it is the complete
answer only when `status` is `QUERY_STATUS_SUCCESS`. A failure the request
does not accept, analyzer drift, an incomplete provider certificate, or client
cancellation produces `QUERY_STATUS_FAILED` with a gRPC code and message and
no response, so a short result is not mistaken for a finished one. Clients
must not infer completeness from end-of-stream.

## Floor pruning of graph searches

A vector `Search` can let its graph walks stop at a score floor. Nothing
prunes unless the request asks. A request that asks without naming
`floor_prune_mode` gets the seeded cap where it can run, and the answer says
what ran (`floor_prune_mode`) and why (`floor_prune_mode_choice`):

| Asked | Runs | Choice |
|---|---|---|
| nothing, or `floor_prune = false` | no pruning | `UNSPECIFIED` |
| `floor_prune = true`, or `floor_greediness_ppm` / `floor_clamp_min` alone | `SEEDED_CAP` | `DEFAULT` |
| the same with `collapse_parents` | `LOCAL_ONLY` | `LOCAL_FOR_COLLAPSE` |
| the same on an exact fp32 scan | `LOCAL_ONLY` | `LOCAL_FOR_EXACT_SCAN` |
| a named `floor_prune_mode` | that mode, or a refusal where it cannot run | `NAMED` |
| `HybridSearch` with `floor_prune = true` | `LOCAL_ONLY` on the dense leg | not reported |

Reference: docs/hnsw.md, "Shared floor pruning".

## Status, coverage and issues

Every response states a `status`. `QUERY_STATUS_WARN` means the rows are valid
but a shard is missing or partial, a replica answered for its primary, or the
reranker did not run; `coverage` counts the shards and `issues` names each
cause. Four request fields control this:

- `allow_partial_results`: absent takes the coordinator's default (true on the
  serving binary); `false` fails the query instead of returning WARN.
- `shard_timeout_ms` and `query_timeout_ms`: the safety timeouts for one
  shard's part and for the whole request, 120000 each unless configured
  otherwise.
- `include_shard_stats`: return one entry per shard and stage.

`next_cursor` is minted on a SUCCESS answer, and on a WARN answer whose
warnings all leave the page complete (`docs/query-status.md`, "Cursors").

Reference: `docs/query-status.md`.

Reference: `docs/query-api.md`.

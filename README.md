# Protomolt Search

**A search engine for protobufs: the search arm of Protomolt, and a standalone search engine in its own right.**

Protomolt Search is a gRPC-based distributed search engine for protobufs.
(Protobuf is a compact, schema-defined record format. A `.proto` file
describes the fields, and code in almost any language can read and write
them.) Send the engine a protobuf and it indexes the text, metadata, and
embeddings inside it together, deriving the index layout from the schema
itself. You can then search by words, by meaning, by metadata, or by all
three at once, across data spread over as many machines as you need, and
get back the same answer a single machine would have given.

It is the search arm of [Protomolt](https://github.com/ai-pipestream/protomolt),
a gRPC integration platform. **Protomolt is the coordinator between all
the pieces**: it moves work between services and tracks every document
as it flows. gRParse does the parsing and pushes structured protobuf
documents onward, tracked in Protomolt. turboembed adds language
understanding and embeddings. Protomolt Search indexes and searches.
And because the engine searches protobufs, **any document our parser can
handle becomes searchable, and so does any protobuf you send the engine
directly**, no parser required:

```mermaid
flowchart TB
    coord["Protomolt<br/>coordinator: moves work between<br/>services, tracks every document"]
    files["Your files<br/>PDF, Office, email,<br/>HTML, scans"] --> parse["gRParse<br/>document processor:<br/>files become protobuf documents<br/>(text, structure, layout, metadata)"]
    parse -->|pushes protobuf documents| embed["turboembed<br/>language services:<br/>text analysis, embeddings,<br/>learned sparse search, reranking"]
    embed --> search["Protomolt Search (this project)<br/>search engine for protobufs:<br/>indexes text, metadata, embeddings;<br/>searches them together; a sharded<br/>answer equals the one-machine answer"]
    yours["Your own protobufs<br/>(sent directly, no parser needed)"] --> search
    search --> answer["Answers<br/>ranked, filtered,<br/>counted, explained"]
    coord -.-> parse
    coord -.-> embed
    coord -.-> search
```

That combination is the point. A document that arrives through the parser
can be found with the strongest technique from each world at the same
time: classic keyword relevance, exhaustive vector (meaning) search, learned
sparse search, second-stage reranking, and hybrid combinations of all of
them, finished with metadata filters, exact counts, and an explanation
for every score. Every box is also optional. **Protomolt Search stands
alone**: run just this project with your own document pipeline, your own
protobufs, or even plain text with named fields. There is a built-in
analyzer if you have no turboembed, and no Protomolt platform is required.

It is written in Rust, ships as a single server binary plus a small web
console, and also runs embedded inside an app (desktop, Android, iOS)
with no network at all. One naming note so the commands below make
sense: the server binary is currently built under its older name,
`pipestream-search`, so the examples call it that.

New here? Start with [Try it in five minutes](#try-it-in-five-minutes),
then the [user manual](docs/manual/README.md). You do not need to know
any of the jargon below before you start. Each term is explained the
first time it appears.

## Try it in five minutes

### 1. One process, no setup

```bash
cargo build --release

# One process that is both the search node and the front door (the
# "coordinator"). It invents a small demo corpus and runs one search.
./target/release/pipestream-search --role=both \
    --demo-vectors=20000 --dim=128 --bit-width=4 --allow-plaintext \
    --vector-field=embedding \
    --vector-embedding-model=demo-random --vector-embedding-dims=128 \
    --vector-embedding-similarity=dot_product --vector-embedding-normalize=false \
    --nodes=127.0.0.1:50051 --demo-query
```

### 2. Real documents, real cluster (Docker)

A one-command demo over a large corpus of real public documents
(about 50,000 documents, 500,000 searchable passages) on a 4-server
cluster, using the included CourtListener dataset:

```bash
cd deploy/court-e2e
cp .env.example .env            # the defaults work as-is
./e2e.sh                        # add --clean to wipe and start over
```

When it finishes, the cluster stays up and has already verified itself.
A meaning-based search and a keyword search both have to pass before the
script reports success. Details: [deploy/court-e2e/README.md](deploy/court-e2e/README.md).

### 3. Look at it in a browser

The `console` binary is a small web UI and JSON bridge in front of a
running cluster, so you can click around, run searches, and inspect
results without writing any client code. See
[the console](docs/console-facade.md).

When you are ready to run it for real (declare your fields, load your
documents, run a coordinator and a few nodes), walk through
[Getting started](docs/manual/01-getting-started.md).

## What you can search

**Words.** Classic keyword search (the ranking formula is called BM25,
the same family Lucene, Solr, and OpenSearch use), plus exact phrases
("climate change" in that order), near-phrases, prefixes for
autocomplete, synonyms, and "did you mean?" suggestions.

**Meaning.** Every document can carry an embedding: a list of numbers,
produced by a machine-learning model, that captures what the text is
about, so documents about the same idea land near each other even when
they share no words. Protomolt Search stores these compactly (4 bits per
number). An `EXHAUSTIVE` request at the default (`AUTO`) precision
compares your query against every stored vector at 4 bits. That scan
skips nothing, but it ranks by the compressed 4-bit scores, so
its top results are close to the true nearest neighbours under the
original vectors, not the same list: on the synthetic benchmark fixture
in [deploy/opensearch-challenge](deploy/opensearch-challenge/README.md)
(100,000 vectors, 64 dimensions) the plain scan's recall@10 against a
full-precision search was 0.544
([docs/dense-quality-profile.md](docs/dense-quality-profile.md)). For the
true top matches, ask for full precision: `FP32` with `EXHAUSTIVE`
rescores every original vector, and `BALANCED` `FP32` with a measured
dense quality profile reranks a deeper candidate pool to the recall
target you set (on that fixture at k = 10,000, twice the candidates
reached at least 99% on every query). If you want
approximation for speed, an optional graph index (HNSW) is there too, and
the response tells you which technique answered.

**Both at once.** Hybrid search runs the keyword side and the meaning
side together and merges them into one ranked list: documents that are
about the right topic and mention the exact phrase, for example. You
pick how the two lists combine. The manual walks through the choices in
plain terms.

**Streaming answers.** A query can stream its results: you see the
current best results as soon as they are known, revisions replace them
as better ones arrive, and a final message certifies that the answer is
complete: every shard finished, so it is the answer one machine would give
for the same query. Good for interfaces that should feel instant without
ever showing a wrong final answer.

**An explanation for every hit.** Turn on `explain` and each result
carries the arithmetic that produced its score, term by term and stage
by stage, and it adds up to the score you were served. If you have ever
had to defend a ranking to a customer or to your future self, this is
the feature.

## Your metadata is first-class, not an afterthought

Real documents are never just text. A document has an owner, a
department, a date, a status, a location. Because Protomolt documents
arrive as protobuf structures, those facts arrive as named, typed fields
next to the text. In Protomolt Search they live in typed columns: text
labels ("facets"), whole numbers, decimals, dates, key/value maps, and
map points. You declare them up front, like a database schema, so a
misspelled field name is an error at load time instead of a silently
empty result later.

With columns declared you can, in the same request:

- **Filter** with conditions that read like the sentence you would say
  out loud:

  ```
  department == "legal" && year >= 2020
  created >= timestamp("2024-01-01T00:00:00Z") && status == "published"
  ```

  (The little language is Google's CEL, short for Common Expression
  Language. If you can read the two lines above, you already know enough
  to start. The coordinator checks and compiles the condition once. A
  condition the engine cannot run safely and quickly is refused with a
  message saying why, never silently approximated.)

- **Count and summarize** the matches: how many per department
  (facets), counts per year or per size band (histograms and range
  facets), and exact totals, averages, distinct counts, and percentiles
  (aggregations). Exact is literal here: results are computed over the
  entire match set across every server, not estimated from a sample, so
  the same request returns the same numbers every run.

- **Sort and group**: order by date, then by a second field; or show one
  best passage per document with the runners-up tucked inside
  (collapse).

- **Derive columns during indexing**: the same analysis pass that reads
  your text can also record quality signals (how noisy or damaged the
  text looks) and geography (the place a document is about, as a map
  point and a country code) as ordinary columns you can then filter and
  aggregate on.

The protobuf structure does real work here. Hand the engine your
`.proto` schema and it derives the whole index layout from it: which
fields become searchable text, which become metadata columns, which
become the embedding. You describe your record once, in gRParse or in
your own document processor, and every search server derives the
identical plan from that description. No schema yet? Plain text plus
named fields works fine, and you can adopt one later.

## Text understanding is built in, and built here

Search quality lives or dies on how text is broken into searchable
terms: splitting words, folding accents and case ("Résumé" becomes
"resume"), reducing words to a common root ("running" becomes "run").
Protomolt Search does this with its own from-scratch Rust analyzer
([`protomolt-analyzer`](crates/protomolt-analyzer)) that runs inside the
server process. No sidecar service, no JVM, no Python, no network hop.
It handles Unicode word boundaries (the UAX #29 standard, so Japanese,
Thai, emoji, and mixed-script text tokenize sensibly), Porter stemming,
and case and accent normalization. It produces the same terms on a
server, on a laptop, and inside a phone app, so an index means the same
thing everywhere.

When you need more than that (embeddings, richer language models,
learned sparse representations such as SPLADE, a second-stage reranker,
named places and entities), the companion
[turboembed](https://github.com/ai-pipestream/turboembed) service
provides it, in-process or over the network as `turbo-kserve`. An Apache
OpenNLP sidecar remains supported for model-backed analysis. The
boundary is documented in [Native lexical analysis](docs/native-analysis.md).
One rule everywhere: if the analysis you asked for is not available, the
engine refuses by name instead of quietly substituting a different one
and changing what your index means.

## Who owns what, and who may see what

"Who may do what" is a property of the engine, not something each client
application has to re-implement and eventually get wrong:

- **Collections and workspaces.** A collection is one dataset (say,
  "product docs"). One cluster can serve several, each with its own
  servers, statistics, and settings. Collections live in workspaces,
  and access is granted per workspace and collection.
- **Named clients with separate permissions.** Each application or user
  group connects as a named principal with its own token. Permission to
  search, to load data, and to administer are granted separately.
  Having one never implies the others. Each principal can carry its own
  limits (largest result set, how many queries at once, how fast it may
  ingest). Going over a limit is a clear error, never a quietly
  truncated answer.
- **Document-level access.** A grant can restrict a principal to a slice
  of a collection, for example only documents where
  `audience == "shared"`. That restriction is enforced inside the
  engine: matching, ranking statistics, facet counts, snippets, and
  explanations are all computed as if the other documents did not exist,
  and no clever query from the client can widen it.
- **Field-level access.** Grants can go finer still. A principal may be
  allowed to search on a field without being allowed to see its values
  (rank by a private quality score, never disclose it), and raw document
  identity can be withheld independently.
- **Encrypted, authenticated plumbing.** Clients connect over TLS.
  Servers inside the cluster prove membership to each other with
  certificates (mutual TLS), so a client token buys nothing inside the
  cluster. A server accidentally started without encryption on a public
  interface refuses to start rather than serve plaintext by mistake.

An honest boundary, stated here because READMEs should state boundaries:
document-level and field-level grants are fully enforced today on the
embedded, in-process deployment. On network clusters, restricted
collections currently refuse rather than risk a bypass through a direct
node connection, until per-principal delegation to nodes lands. Refusing
loudly is the design's default answer everywhere it cannot yet keep a
promise. The full model is in [Security](docs/manual/12-security.md).

## How it works (the short version)

```
                you (any gRPC or JSON client)
                            │
                    ┌───────▼────────┐
                    │  Coordinator   │  checks permissions, compiles
                    │  (front door)  │  filters, merges, explains
                    └──┬──────┬──────┬─┘
                       │      │      │      ▲ "my 10th-best so far
                    ┌──▼──┐ ┌─▼───┐ ┌▼────┐  │  scores 0.83"
                    │Node │ │Node │ │Node │──┘
                    │  0  │ │  1  │ │  N  │  each node holds one slice
                    └─────┘ └─────┘ └─────┘  ("shard") of the corpus
```

One binary, three hats: a node owns a slice of the data (a shard), a
coordinator is the front door clients talk to, and `--role=both` does
both for small setups. (Two levels of coordination share a word here.
Protomolt the platform coordinates services and tracks documents, as in
the chart at the top. The coordinator in this section is smaller: it is
the search engine's own front door, fanning one query out to the shards
and merging what comes back.) The API between them, and to clients, is gRPC,
defined by ordinary `.proto` schema files in
[`proto/`](proto/ai/protomolt/search/v1/), from which clients can be
generated for essentially any language. If "gRPC" and "`.proto`" mean
nothing to you, think of a typed API contract, like OpenAPI or Swagger
but binary and streaming-friendly. The [console](docs/console-facade.md)
speaks plain JSON over HTTP, and the examples in the manual use JSON with
`grpcurl`, so you can do everything in this README without generating a
single client.

**The trick worth stealing: shards coach each other while a query runs.**
Suppose you asked for the top 10. The moment any shard has found 10
candidates, its 10th-best score becomes a floor. Nothing scoring below
it can possibly make the global top 10, because 10 documents already
beat it. The coordinator collects every shard's floor, takes the
highest, and immediately broadcasts it back to all shards while they are
still scanning. From then on, a vector shard can drop below-floor
candidates before they cost any real work, and a keyword shard can skip
whole index blocks whose best possible score cannot clear the floor. The
shards are, in effect, pruning each other's searches live.

Nothing correct is ever dropped in the process. That is a theorem about
floors (any shard's 10th-best is a lower bound on the whole corpus's
10th-best), not a heuristic, and the test suite proves it by checking
the distributed top 10 against a single-machine top 10 exactly: same
documents, same order, bit-identical scores. This collaborative
streaming floor-sharing, plus keyword scores computed from statistics
gathered across all shards (so scores are comparable and mergeable), is
what makes "the distributed answer is the single-machine answer" true
instead of aspirational. The full design, proof sketch, and measurements
are in [Design](#design) below and [docs/optimizations.md](docs/optimizations.md).
The measured headline there is an 86.6-million-passage corpus served
from 8 shards on one machine. At that scale the run measured latency and
compared scores, not ids: floor sharing on and off returned identical
hits, and over 20 probes the 8-shard top-100 scores matched the
single-shard layout's bit for bit. The id-level equality with a
single-machine index is what the test suite checks, on smaller corpora.

## Also: search inside your app, and on phones

The same engine links into a single process as a Rust library
([`protomolt-search-embedded`](crates/protomolt-search-embedded)): no
sockets, no server, same query API, same on-disk behavior, running on
desktop, Android, and iOS. The longer-term design has a phone own its
shard of a shared index and take part in searches over the union. What
exists today, and what remains to finish that, is in
[Embedded and mobile use](docs/manual/13-embedded-and-mobile.md).

## Documentation map

| If you want to… | Read |
|---|---|
| Learn the product end to end | [The user manual](docs/manual/README.md) (13 short chapters) |
| Get a cluster running | [Getting started](docs/manual/01-getting-started.md), then [Operating a cluster](docs/manual/11-operating-a-cluster.md) |
| Write queries, filters, facets | Manual chapters [2](docs/manual/02-the-query-request.md) to [5](docs/manual/05-facets-range-facets-and-aggregations.md) |
| Tune relevance, debug a ranking | [Explain and profile](docs/manual/06-explain-and-profile.md), [Relevance tuning](docs/manual/08-relevance-tuning.md) |
| Model your metadata | [Columns and mappings](docs/manual/09-columns-and-mappings.md) |
| Load and update data | [Writing data](docs/manual/10-writing-data.md) |
| Lock it down (tokens, grants, TLS) | [Security](docs/manual/12-security.md) |
| Embed it in an app or on a phone | [Embedded and mobile use](docs/manual/13-embedded-and-mobile.md) |
| Understand the internals | [Architecture](docs/architecture.md), [Engine optimizations](docs/optimizations.md), [Query API contract](docs/query-api.md), [Query status, coverage and issues](docs/query-status.md) |
| Find the exact API definition | [`proto/ai/protomolt/search/v1/search.proto`](proto/ai/protomolt/search/v1/search.proto) (the field comments are the contract) |

Everything after this point in this README is the deep reference: the
coordination design and its correctness argument, runbooks, benchmark
harnesses, and subsystem detail. It assumes the vocabulary above.

## Related projects

Protomolt Search is the search arm of a small family. It also stands on
its own: every companion below is an option, not a requirement.

| Project | What it is, in one sentence |
|---|---|
| [Protomolt](https://github.com/ai-pipestream/protomolt) | The gRPC integration platform and coordinator: moves work between services and tracks every document as it flows. |
| [gRParse](https://github.com/ai-pipestream/gRParse) | The document processor: turns PDF, Office, email, HTML, and scanned files into structured protobuf documents and pushes them onward. |
| [turboembed](https://github.com/ai-pipestream/turboembed) | The language services: text analysis, embeddings, learned sparse search (SPLADE), and reranking. |
| [turbovec](https://github.com/RyanCodrai/turbovec) (upstream) and the [ai-pipestream fork](https://github.com/ai-pipestream/turbovec) | The vector library underneath the shipped vector engine: stores embeddings at 4 bits per number (TurboQuant) and scans all of them fast, ranking by the compressed scores. Our fork adds the live floor described above. |
| [turbovec-grpc](https://github.com/ai-pipestream/turbovec-grpc) | That vector library as a network service, for deployments that shard vectors separately. |
| **This repository (Protomolt Search)** | The search engine itself: keyword index, ranking, filters, hybrid merging, distributed coordination, security, storage, operations, console, and the embedded library. Vector engines plug in behind a small contract; turbovec is the one that ships in the box. |

Inside this repository, [`crates/protomolt-analyzer`](crates/protomolt-analyzer)
is the built-in text analyzer and
[`crates/protomolt-search-embedded`](crates/protomolt-search-embedded) is
the in-app engine. Naming and compatibility history lives in
[the naming and migration note](docs/pipestream-search-migration.md).

## License

MIT. See [LICENSE](LICENSE) (individual crates state their license in
their `Cargo.toml`).

---

## Design

```mermaid
flowchart TB
    client([client]) -->|Search| coord["coordinator (SearchService)<br/>FloorTracker: max over shard floors"]
    coord -->|"StartShardSearch + FloorUpdate"| n0["node 0 (NodeService)<br/>shard index · chunked scan"]
    coord -->|"StartShardSearch + FloorUpdate"| n1["node 1 (NodeService)<br/>shard index · chunked scan"]
    coord -->|"StartShardSearch + FloorUpdate"| nn["node N (NodeService)<br/>shard index · chunked scan"]
    n0 -->|"FloorUpdate: k-th best (once heap fills)"| coord
    n1 -->|"FloorUpdate: k-th best"| coord
    nn -->|"FloorUpdate: k-th best"| coord
```

Floor flow for one query:

1. The coordinator opens a bidi `SearchShard` stream to every node and
   sends `StartShardSearch { query, k, request_id }`.
2. Each node scans its shard **in chunks** of `chunk_blocks` SIMD blocks
   (default 64 blocks = 2048 vectors). Each chunk is a
   `search_with_options` call restricted to that chunk's slot range by an
   allowlist mask, seeded with the best floor known at that moment
   (`initial_threshold`).
3. Once a node's running top-k heap is full, it publishes its k-th best
   after each chunk (`FloorUpdate` node → coordinator). The coordinator
   tracks the max over all shards and broadcasts every raise to all nodes
   (`FloorUpdate` coordinator → node). Nodes apply the raised floor to the
   next chunk.
4. Each node ends its stream with `SearchShardDone { hits, stats }` — its
   local top-k plus scan counters. The coordinator merges the shard lists
   (score descending; ties by stable vector id) and answers the
   client.

Chunking exists because turbovec's scan is a single synchronous call with a
call-time-fixed floor; scanning in masked chunks gives the floor flow
intra-query reactivity without patching the kernel. The union of the masked
chunk ranges is exactly the whole shard, so chunking alone changes nothing
about results.

## The lossless invariant, and why it holds

**Claim.** Pruning candidates that score below the max published floor can
never drop a true global top-k hit.

"True global top-k" means the top-k under the score the scan computes: the
4-bit quantized score on the default dense path, the original FP32 score on
an FP32 scan. The invariant makes the sharded answer equal the single-machine
answer for that score. It does not make a quantized ranking equal the FP32
nearest neighbours; see the recall numbers under "Meaning" above.

**Why.** A floor published by a shard is that shard's current k-th best,
emitted only once the shard holds k candidates. The k-th best of any subset
of the corpus is a lower bound on the k-th best of the whole corpus: the
global top-k picks the best k of the union, so its k-th entry scores at
least as high as the k-th entry of any shard's top-k. Therefore every
published floor ≤ the true global k-th best, and so is the max over
published floors. Any candidate scoring strictly below that max also scores
below the global k-th best — at least k other candidates beat it — so it
cannot belong to the global top-k. Candidates scoring exactly at the floor
are kept (turbovec's threshold is inclusive and the k-th-best seeding keeps
boundary ties), so tie scenarios are safe too.

The same argument covers the node's *local* floor (its own heap's k-th
best): it is a lower bound on the shard's final k-th best, hence on the
global one.

Empirically: `tests/lossless.rs` builds a 20k-vector corpus (dim 128,
4-bit), fits calibration on a sample, builds 3 shard indexes plus one
monolithic index with the same seeded calibration, and asserts the
coordinator's top-10 equals the monolithic top-10 **exactly** — same ids,
bitwise-same scores, same order — for several queries, with floor sharing
on and off. `tests/node_loopback.rs` injects a floor mid-scan over real
gRPC and asserts identical results.

## Why scores are comparable across shards at all

Scores are mergeable across shards only when the provider says they share one
scoring identity. `NodeService.GetVectorBackend` reports the provider,
version, metric, quality contract, capabilities, and scoring fingerprint.
`ConfigureVectorBackend` accepts provider-owned opaque state before ingest.
For `embedded-turbovec`, that state contains the fitted TQ+ parameters, so a
given vector is encoded consistently across shard layouts. The product does
not interpret those bytes.

## Running

```bash
cargo build --release

# Single-process demo: both roles, random demo corpus (calibration fitted
# on a 20% sample and seeded), one self-issued search at the end.
./target/release/pipestream-search --role=both \
    --demo-vectors=20000 --dim=128 --bit-width=4 --allow-plaintext \
    --vector-field=embedding \
    --vector-embedding-model=demo-random --vector-embedding-dims=128 \
    --vector-embedding-similarity=dot_product --vector-embedding-normalize=false \
    --nodes=127.0.0.1:50051 --demo-query

# A real shard node over a persisted embedded-TurboVec image.
./target/release/pipestream-search --role=node \
    --vector-backend=embedded-turbovec --index=/data/shard-0.tv \
    --vector-field=embedding \
    --vector-embedding-model=MODEL --vector-embedding-dims=DIMS \
    --vector-embedding-similarity=dot_product --vector-embedding-normalize=true \
    --slot-offset=0 --node-listen=0.0.0.0:50051

# A coordinator over three nodes.
./target/release/pipestream-search --role=coordinator \
    --coord-listen=0.0.0.0:50050 \
    --nodes=node0:50051,node1:50051,node2:50051
```

### Clustered TurboVec backend

The product coordinator can treat a complete `turbovec-grpc` collection as
its vector backend. The recommended distributed shape embeds that crate's
coordinator library in the Pipestream Search process, so there is no localhost
gRPC hop before the real shard fan-out:

```toml
role = "coordinator"
nodes = ["search-node0:50051", "search-node1:50051"] # BM25, columns, documents

[clustered_turbovec]
nodes = [
  "vector-node0:51051 shard-id-0 12",
  "vector-node1:51051 shard-id-1 9",
]
state = "/var/lib/pipestream-search/turbovec-topology.json"
```

An independently managed coordinator remains available when its lifecycle or
authorization must be separate:

```toml
[clustered_turbovec]
coordinator = "http://turbovec-coordinator:50050"
```

Both transports execute the same `turbovec-grpc::CoordinatorService`
candidate-stream contract. Cluster shards must carry stable labels equal to
Pipestream Search document ids. The adapter carries product filters as packed
stable-label bitmap ranges, sends conflated inclusive floor raises, and
requires an exhaustive completion certificate from every shard. Small
candidate-scoped rescoring sets use explicit labels.
`ClusterHealth` reports the selected transport, reachability, servable state,
row count, and topology generation.

This increment serves vector `Search`, dense public selections, and
candidate-scoped dense boosts. Parent collapse and every hybrid mode also use
the provider stream while keeping lineage, product-shard ownership, fusion,
and public ordering in Pipestream Search. The vector collection is built and
mutated through `turbovec-grpc`; Pipestream Search does not duplicate those
writes.
See [the clustered backend design](docs/clustered-turbovec.md).

### Cluster configuration file

For real deployments the binary reads a TOML file (`--config cluster.toml`,
or `PIPESTREAM_SEARCH_CONFIG`). Precedence: **CLI flag > env var > config file >
default**. Every flag takes `--key=value` or `--key value`.

```toml
role = "both"                                  # node | coordinator | both
coord_listen = "0.0.0.0:50050"
nodes = ["host-a:50051", "host-b:50051"]      # fan-out order = tie-break order
chunk_blocks = 64                              # scan chunk size (SIMD blocks)
floor_sharing = true
bm25_stream = true                              # exact lexical candidates; false is the unary A/B route
floor_delta = 0.0                              # min raise before a floor publishes (0 = every raise)
vector_backend = "embedded-turbovec"            # default provider for shards
vector_field = "embedding"                     # required: the name every vector read must give (per shard: [[shards]] vector_field)
shard_timeout_ms = 120000                      # safety timeout on one shard's part of a query
query_timeout_ms = 120000                      # safety timeout on a whole query
allow_partial_results = true                   # answer with QUERY_STATUS_WARN without a shard that cannot answer
hedge_delay_ms = 0                             # hedge slow shards to their replica after this (0 = failover only; set above healthy p99)
max_message_mib = 64                           # gRPC message cap (both directions)
max_search_message_mib = 4                     # request cap of a public call that carries a query
max_concurrent_streams = 256                   # calls one connection to the coordinator holds open at once

[[shards]]                                     # shards this process serves
listen = "0.0.0.0:50051"                       # one NodeService listener per shard
index = "/data/turbovec/shard-0.tv"
slot_offset = 0                                # global id base for this shard

[[shards]]
listen = "0.0.0.0:50052"
index = "/data/turbovec/shard-1.tv"
slot_offset = 20000
```

The plain coordinator `nodes` list and each node's `[[shards]]` set are static.
A `shard_map` is generation-stamped and hot-reloaded atomically; requests pin
one immutable generation, and routed ingest requires the expected generation.
Single-shard shorthand
(`--index`, `--demo-vectors`, `--node-listen`, `--slot-offset`) overrides
the file's `[[shards]]` entirely.

### Operability

- **Pooled connections.** The coordinator keeps one lazily-established
  HTTP/2 channel per node address; every concurrent query multiplexes
  over it, and it reconnects on its own after a node restart.
- **Health.** `NodeService.Health` reports one shard's shape (vector
  count, dim, bit width, BM25 docs, ingest/build activity);
  `SearchService.ClusterHealth` fans it out to every primary and replica
  and reports per-target reachability without failing on down nodes.
- **Replicas, failover, and hedging.** A shard-map entry may name a
  `replica` serving the same data. On a primary error the coordinator
  fails over to it; with `hedge_delay_ms` set, a shard still running
  when the delay expires gets a second identical search on its replica
  and the first success wins. Search is deterministic over the same shard
  data, so either copy returns identical results. Hedging is stall insurance, not a latency
  optimization: set the delay ABOVE the healthy p99, or the timer fires
  on ordinary bottleneck shards and the duplicate scan compounds the
  saturation it was meant to escape. Measured both ways in Round 5 of
  TEST_RESULTS.md (a July run note; read the limits at the top of that
  page) — a 26–37% p99 improvement against a stalled node, a
  25–40% throughput loss when hedging a healthy bandwidth-bound fleet.
- **Replica catch-up.** With a shard map containing replicas,
  `replica_sync_ms` defaults to 1000 and tails each primary's fully clocked WAL
  into its replica. Cursors persist beside the map by default. A WAL generation
  rotation requires installing the new base snapshot rather than guessing at
  missing history.
- **Durable control authority.** Optional `ClusterControl` leases nodes,
  reconciles failure-domain/capacity-aware placement, schedules compaction and
  split/merge work, and publishes only complete generation-stamped topologies.
  See [docs/cluster-control.md](docs/cluster-control.md).
- **Safety timeouts.** `shard_timeout_ms` bounds one query's whole per-shard
  attempt (primary plus any hedge) and `query_timeout_ms` the whole query,
  two minutes each by default. A shard that exceeds its timeout is left out
  of a `QUERY_STATUS_WARN` answer that names it, or fails the query with
  DEADLINE_EXCEEDED when the request sets `allow_partial_results = false`.
  See [docs/query-status.md](docs/query-status.md).
- **Floor delta.** `floor_delta` suppresses floor publishes that improve
  the last published floor by less than the delta — fewer messages on
  real networks at a sliver of pruning reactivity, results unchanged.

## k-sweep benchmark harness

`sweep` is a second binary that builds a deterministic corpus, serves it as
N shards on loopback (real gRPC), and sweeps k with floor sharing on and
off, reporting candidates collected and wall medians/p90 per mode — the
harness for measuring how sharing's payoff varies with k. It also asserts
sharing never changes results at any k.

```bash
cargo run --release --example sweep -- \
    --vectors=60000 --dim=128 --shards=3 \
    --k=10,100,1000,10000 --queries=20 \
    --chunk-blocks=64 --modes=on,off
```

`--write-indexes DIR` additionally persists the shards as `.tv` files and
prints ready-to-paste `[[shards]]` config entries — this is how the indexes
for a real deployment are produced (shared calibration baked in).

`partition_bench` is the layout counterpart: one segment-layout shard with a
`year` column, the same cases on the bucket layout and after a partitioned
`CompactShard`, each with segment pruning on and off, asserting identical
answers throughout. Numbers and the command line:
[docs/benchmarks/partition-pruning-2026-09.md](docs/benchmarks/partition-pruning-2026-09.md).

## BM25 lexical search (hybrid half)

Each shard also carries a **BM25 postings index** next to its vector index:
term → postings (doc id, tf, occurrence offsets in original-text
coordinates), per-doc lengths and corpus totals, plus a doc store of raw
texts (the highlight source). Term identity is supplied by one of two
interchangeable Rust providers: the portable in-process `protomolt-analyzer`
provider implements the zero-model `ingest`/`folded` and `cased` analyzer
specs, while [`turboembed`](https://github.com/ai-pipestream/turboembed)
(`turbo-client` in-process or `turbo-kserve` over gRPC, checked by
`IndexGenerationHandshake`) supplies full linguistic normalization,
`(pos, pos_len)` token lattices (`COLUMN_KIND_POS_LENGTHS = 18`), quantized
SPLADE postings (`COLUMN_KIND_SPLADE = 19`), embeddings, and model-backed NLP
projections. Both providers emit aligned `ViewId::SOURCE` original-text
UTF-16, UTF-8, and Unicode code-point coordinates; Protomolt Search persists
the canonical UTF-8 byte offsets in postings so one index generation cannot
mix coordinate systems.

Glossary-backed phrase and entity search is an additive product capability:
ordinary body terms preserve recall, a dedicated phrase field stores only
explicit registered concepts, and an optional map column exposes concepts and
OpenNLP NER identities to CEL and facets. `PhraseSearch` adds only the strongest
phrase signal per document, so nested concepts do not stack. See
[`docs/phrase-search.md`](docs/phrase-search.md) for vocabulary format,
configuration, scoring, mobile use, WAL durability, and the required reindex
boundary.

Phrase and proximity queries (`PhraseMatch` on `Bm25Search`, on
`HybridSearch`, and on the lexical leaves of `Query`, alone, in a Boolean
query or in a hybrid composite) are served by two opt-in per-field
payloads: a derived bigram column (`--bigram-fields=body`) answers
two-term exact phrases as one term, and token positions
(`--position-fields=body`) answer longer phrases and slop exactly at the
shared heap gate. Positions are token ordinals from the ingest analysis,
never character offsets, and a field that declared neither refuses the
query by name. See [`docs/phrase-proximity.md`](docs/phrase-proximity.md)
for the format, the routing table, the measured cost, and the reindex
boundary.

Prefix terms (`TermPrefix` on `Bm25Search`, on a `QueryField`, and on the
single lexical leaf of `Query`) expand against each shard's byte-sorted
term directory and refuse past a cap naming the count, never truncating.
Facet and map dictionaries are written in byte order too, so CEL string
ordering (`court < "b"`) and `startsWith` compile to one ordinal range;
a file with an older first-seen dictionary serves equality and refuses
ordering by name. See [`docs/prefix-terms.md`](docs/prefix-terms.md).
The same sorted dictionary serves autocomplete: `Suggest` returns the
terms under a prefix ranked by df summed over the shards, exactly the
monolithic answer, and refuses past `max_scan` naming the count. See
[`docs/suggest.md`](docs/suggest.md).

Server-side highlighting (`HighlightSpec` on `Bm25Search` and on the
lexical `Query` leaf) returns sentence-bounded snippets per hit with the
occurrence spans merged, cut by the shard from the stored text and the
sentence spans it kept at ingest (`--sentence-fields=body`); no analyzer
runs on the query path, offsets are UTF-8 byte offsets into the original text,
and a field without spans refuses sentence mode by name (window mode
cuts at whitespace instead). See [`docs/highlighting.md`](docs/highlighting.md).

Collections (`[[collections]]` in the config file, `collection` on every
public request) let one cluster serve many datasets with no shared state
between them: each collection has its own shard set, topology,
statistics, calibration, analysis backend, and control plane, and a node
serves only one (`--collection`, checked at ingest, in the WAL
manifest, and in health). Unknown names refuse, and an unnamed request
gets to a named collection only through a configured default. See
[`docs/collections.md`](docs/collections.md).

Segments are the layout of every persisted shard
(`docs/immutable-segments.md`): the catalog under `<index>.segments/` plus
a heap tail that each flush (or `--seal-tail-docs`, or
`--write-memory-bytes`, one limit over all shards) seals into a new
immutable segment; queries read every segment and the tail as one shard
with global statistics, chained block-max cursors, and union
dictionaries.

Security (`docs/security.md`): `--tls-cert`/`--tls-key` put every
listener on TLS (rustls; plaintext is then refused, and off loopback it
needs `--allow-plaintext`), node listeners require a client certificate
from `--tls-client-ca`, cluster control demands one per call, the
coordinator presents `--tls-client-cert` to its nodes, `--bearer-tokens`
declares public principals with `max_k`, concurrency, and ingest-rate
quotas that refuse by name, and `--udp-hmac-key` signs the UDP floor and
cancel datagrams.

Select native analysis with `--analysis-addr=native` or
`analysis_addr = "native"`. A single-shard `both` process propagates that
setting to its shard. Multi-shard node configurations set `analysis_addr` on
each shard. An absent backend remains an error.

**Ingest** (`NodeService.AddDocuments`, client-streaming): the node carries
the whole call through one analyzer stream. Native analysis uses bounded
in-process channels; OpenNLP uses `AnalyzeStream` and its server-side flow
control. Results are applied in arrival order. A sidecar that predates the
stream RPC is refused rather than silently downgraded. Either provider builds
the same postings and stores the raw text. Doc
ids share the shard's positional id space with vectors (next id =
max(vectors, docs)). Analysis options pass through (`AnalysisSpec`:
tokenizer/stemmer/term-vector mode+source/normalizer rungs, as the
sidecar's enum numbers). Unsupported native options fail explicitly. Per-shard
`analysis_addr` in the config; unset means UNAVAILABLE.

**Query** (`SearchService.Bm25Search`) — distributed correctness via global
statistics followed by an exact candidate stream:

```mermaid
sequenceDiagram
    participant C as coordinator
    participant A as analyzer
    participant S as shards
    C->>A: 1. Analyze(query text, same options)
    A-->>C: query terms
    C->>S: 2. TermStats{terms}
    S-->>C: per-shard df, N, Σlen
    C->>S: 3. Bm25QueryStream{terms, globals, k1, b}
    Note over S: every shard scores with IDENTICAL idf/avgdl
    S-->>C: 4. candidate batches
    C->>S: monotone global k-th floor raises
    S-->>C: 5. completion + fingerprint + local details
    Note over C: only global heap selects winners
```

Shard-local BM25 stats would make scores incomparable across shards; the
global-stats fan-out is what keeps distributed ranking identical to a
monolithic index (proven exactly by
`tests/bm25_search.rs::distributed_bm25_matches_monolithic_exactly`, and
`shard_local_stats_would_differ` guards the regression). The stream is default
on for flat and fused multi-field BM25; `--bm25-stream=false` provides an exact
legacy-unary A/B route. Phrase-aware BM25 remains unary. Hits carry
per-term occurrence offsets; fetch raw text with
`NodeService.GetDocuments` to highlight. BM25 k1/b are configurable
(`bm25_k1`/`bm25_b`, defaults 1.2/0.75) and sent to every shard with the
query so scoring is uniform.

**Block-max pruning** (see `docs/block-max.md`): the v5 `.bm25` format
stores per-term doc/occurrence/skip runs with two-level impact blocks
(Lucene-style block-max), and scoring skips postings that provably
cannot reach the running floor, with bit-identical results. The timings
for each stage are in [docs/block-max.md](docs/block-max.md), "Staging",
and each comes from its own setup. Stage 1 cut the high-df `court` query
on a 1M-document court-shaped corpus at k=10 from 162 to 40 ms. Stage 2
cut a mixed-shape query from 184 to 3.8 ms; the corpus for that run was
not recorded. The doc links no run records, so treat both as run notes. (An earlier
version of this line quoted a ~70x speed-up on high-df terms; no record
for it exists in the repository, so it is removed.) `Bm25SearchRequest.min_score` seeds the
whole fleet with a floor the client already holds (e.g. a previous
query's `kth_best`, re-issued after appends); `min_score` and `kth_best`
are additive, optional, and 0 means unseeded. `--block-max=false`
(`PIPESTREAM_SEARCH_BLOCK_MAX`) forces the exhaustive scorer for A/B; results are
identical either way. `cluster_sweep --bm25-terms` sweeps the
`{seeding} x {block-max}` factorial with a hit-signature gate. The coordinator
owns the only authoritative global lexical heap, and it answers only after
every shard returns `QUERY_STATUS_SUCCESS` with the same non-empty scoring
fingerprint, or names the shard it went on without under
`QUERY_STATUS_WARN`. See [docs/block-max.md](docs/block-max.md) for the proof
and wire contract.

**Persistence**: postings + doc store live in `<index path>.bm25` (custom
versioned binary format, atomic write), flushed with `Flush` and on
graceful shutdown, loaded at startup when present.

### Live interop with `turboembed` (`turbo-client` / `turbo-kserve`)

Analysis and inference run either in-process through `turbo-client` (`--analysis-backend=turbo`)
or against a pooled `turbo-kserve` endpoint (`--analysis-addr=...`, verified at
bind time with `IndexGenerationHandshake`):

```bash
# 1. optional remote turbo-kserve endpoint (or omit --analysis-addr for in-process turbo-client)
turbo-kserve --listen=127.0.0.1:59101 &

# 2. a pipestream-search node+coordinator pointed at it
pipestream-search --role=both --index=/tmp/tv-live/shard-0.tv \
    --vector-field=embedding \
    --vector-embedding-model=MODEL --vector-embedding-dims=DIMS \
    --vector-embedding-similarity=dot_product --vector-embedding-normalize=true \
    --node-listen=127.0.0.1:50051 --coord-listen=127.0.0.1:50050 \
    --nodes=127.0.0.1:50051 --analysis-addr=127.0.0.1:59101 &

# 3. ingest + query + highlight (example in this repo)
cargo run --release --example ingest_demo -- \
    --node=127.0.0.1:50051 --coordinator=127.0.0.1:50050
```

`examples/ingest_demo.rs` ingests 4 documents with a real spec (WHITESPACE
tokenizer, PORTER stemmer, MODE_FULL, SOURCE_STEMS), prints the TermStats
(terms in the postings are real OpenNLP Porter stems), runs Bm25Search,
and slices one highlighted span out of the stored raw text. Captured
output:

```text
ingested 4 documents (total 4, first global id 0)

TermStats (df per term — Porter stems as stored in the postings):
  dog        df=2
  bark       df=2
  run        df=1
  runner     df=1
  fox        df=2
  kitchen    df=1
  (shard docs: 4, total doc length: 35)

query "dogs barking":
  doc 1 score 1.4367  dog@[9,12)  bark@[13,18)
  doc 0 score 1.3703  dog@[4,8)  bark@[13,20)
  highlight: doc 1 span [9,12) of "A single dog barks at every passing runner" = "dog" (term "dog")

query "running":
  doc 0 score 1.1901  run@[35,42)
  highlight: doc 0 span [35,42) of "The dogs are barking loudly at the running foxes" = "running" (term "run")

query "fox":
  doc 0 score 0.6851  fox@[43,48)
  doc 2 score 0.6851  fox@[32,35)
  highlight: doc 0 span [43,48) of "The dogs are barking loudly at the running foxes" = "foxes" (term "fox")
```

This output distinguishes the sidecar from the mock: "dogs"/"barking"
land as stems `dog`/`bark`, "foxes" as `fox` — and doc 2's capitalized
"Running" does not group under `run` (df=1), because the sidecar's
stemmers are case-sensitive on the token surface form exactly as its proto
documents; the mock lowercases it. Offsets slice the original
surface forms out of the stored text (`"running"`, `"foxes"`).

## Court-opinion pipeline (chunk + embed + ingest)

Two-stage-plus-ingest pipeline over the court-opinion corpus
(`/work/court-corpus/opinions-sample.ndjson`, 264k full-length opinions,
`{"id", "cluster_id", "plain_text"}`; not copied into the repo). The
DEFAULT embedding path is the OpenNLP analysis sidecar's static
embeddings; TEI/bge-m3 (`court_embed`) remains the quality path.

### Static-embedding path (default for court)

The native sidecar serves Model2Vec-family static embeddings (distilled
all-MiniLM-L6-v2, WordPiece layout, 256-dim) when started with
`OPENNLP_EMBEDDINGS_DIR` (the binaries spawn it that way; an instance
with the model lives at `/work/court-corpus/models/minilm-l6-v2-static`).
Its sentence detection is NEWLINE-BASED, so "sentences" are
paragraph-ish blocks with exact original-text offsets.

1. **Chunk + vector in one pass** (`court_chunks` v2): per opinion, ONE
   Analyze (sentence detection + whitespace tokens + EmbeddingOptions
   SOURCE_SENTENCES) returns per-block 256-dim vectors. `plan_chunks`
   packs whole blocks to ~`--target-tokens` (256) and splits blocks over
   `--hard-cap-tokens` (1024) at their own token boundaries via a solo
   re-Analyze — never dropping text, so the CONTIGUITY INVARIANT holds
   and is asserted per opinion (concatenated chunk texts reproduce
   `plain_text` byte-for-byte). Packed-chunk vectors are the
   token-weighted pool of the block vectors, L2-normalized (turbovec
   scores true dot products, so vectors must be unit-length). A pooled
   vector is NOT the model's embedding of the chunk text: see the
   pooling note below.
   Outputs `chunks.ndjson` + `embeddings-static.bin`, both resumable.
   On the build machine it ran at about 860 opinions/s (about 9,000
   chunks and vectors per second). docs/optimizations.md gives about
   3,500 opinions/s for the same stage from another run; the two run
   notes conflict, and no settings were kept for either. No run record is
   in the repository, and the TEI path it was once compared with runs a
   different, larger model (bge-m3), so the two speeds say nothing about
   equal-quality embedding.
2. **Ingest** (`court_ingest`): unchanged mechanics — joins chunks and
   embeddings on `(opinion_id, ordinal)`, contiguous blocks to N shards,
   provider fit + BroadcastVectorBackend, AddDocuments with `DocLineage`
   + AddVectors with aligned ids, Flush (e.g.
   `/work/court-corpus/shards-static/`). dim comes from the embeddings
   file header (256 here, 1024 for TEI).

Pooling note: a pooled chunk vector differs from a direct embedding of
the chunk text. Block embeddings are already L2-normalized, and chunk
weights are whitespace token counts while the table averages WordPiece
pieces, which the analysis API does not expose. Two measurements of the
gap:

- 2026-07-27 run note, `court_chunks --verify-pooling` over 500 chunks:
  min cosine 0.86, median 0.95. Only this README records it.
- 2026-12-23, recorded with hashes on issue 392: the first 200 chunks of
  `chunks-full.ndjson` re-embedded whole through model2vec give a median
  cosine of 0.941 to the stored rows; single-sentence chunks match at
  1.0000.

All chunks share the same weighting, so scores stay mutually
comparable, but the vectors must not be described as the model run on
each chunk.

### TEI/bge-m3 path (quality runs)

`court_embed` streams chunks through TEI (`tei-bge-m3` container, native
gRPC `localhost:8095`, bge-m3 fp16, 1024d; vendored proto at
`proto/tei/v1/tei.proto` from huggingface/text-embeddings-inference
v1.9.3). `normalize=true`, `truncate=false` (the chunker bounds inputs
well under TEI's 8192-token cap). It ran at about 300 chunks/s, GPU-bound
(a run note; no record is in the repository), so use it when bge-m3 quality matters more than ingest speed; the two
vector families produce separate shard sets, never mixed.

Court/date metadata join from the CSVs is out of scope (second pass);
only opinion id + cluster id + span lineage is carried. Resume: every
stage skips work already present (`--limit` everywhere for slices).

## Real-data shakedown (wikipedia bge-m3)

`examples/wiki_shakedown.rs` ingests a full corpus end-to-end: the
bge-m3 embeddings + Simple English Wikipedia sentence pairs from the
earlier Lucene/OpenSearch distributed testing
(a local copy of the data from that earlier testing; it is not published
with this repository, so this run cannot be repeated from public sources). Format: per part, a `.bin` of big-endian
`i32 count | i32 dim | count × dim f32` (61077 x 1024 per part, 4
parts) plus a one-sentence-per-line text file. The text files have no
trailing newline, so `wc -l` says 61076; the final newline-less segment
is a record (parser asserts exact vector/text pairing).

The 4 parts are the pre-existing shard partitioning: part N goes to
shard N, doc id `N * 61077 + index`. The run:

```bash
cargo run --release --example wiki_shakedown   # --data-dir, --out-dir, --sidecar-port
```

loads the parts, fits calibration on a sample, pushes it to every shard
with `BroadcastVectorBackend`, starts the GraalVM-native OpenNLP sidecar
(falls back to the in-repo mock with a loud warning), ingests documents
(AddDocuments, PORTER stems) and vectors (AddVectors) with aligned ids,
persists `.tv` + `.bm25` under `--out-dir` for the later two-machine
run, and runs hybrid cascade queries, printing per-leg scores and top
hit texts. Eyeball: the probe doc ranks first by vector score (self
match), BM25-rich siblings outrank vector-only neighbors, and query
terms slice correctly out of the stored text.

dim=1024 is just config (the parser reads it from the header). The ULP
caveat from `tests/score_layout.rs` applies: raw vector scores are
bit-exact only within same-shape kernel paths.

## Hybrid search: cascade (default), global-rank RRF, score blend, two-level RRF

`SearchService.HybridSearch{text, vector, k, analysis, legs}` offers
four modes (`HybridLegOptions.fusion_mode`); unspecified resolves to
**FUSION_MODE_CASCADE**.

### FUSION_MODE_CASCADE (default): vector gate, then BM25 rerank

No score fusion at all — the legs stay separate and only the cutoff is
shared:

1. **Phase 1, candidate generation.** The vector leg runs through the
   EXISTING floor-sharing bidi path (`SearchShard`), so cross-shard
   early termination applies: once any shard holds k candidates, its
   k-th best lower-bounds the global cutoff, every shard learns it, and
   the prefilter skips provably-dead blocks. This is the savings: the
   GLOBAL_RANK path makes every shard full-scan and ship leg_k hits
   (at k=10000 over ~10 shards that is the ~10x-k waste); cascade ships
   roughly k + boundary ties total.
2. **Tie-complete cutoff.** The pool is `{score >= s_k}` where s_k is
   the global k-th vector score — score-defined, hence layout-invariant.
   Floors let docs AT the floor through (only strictly-below is pruned),
   and the shard's running top-k (StartShardSearch.tie_complete) never
   evicts candidates tied at its current k-th score, so the whole
   boundary tie group rides along on every shard. The pool can exceed k
   by the tie-group size (worst case: a shard of identical scores).
3. **Phase 2, BM25 rerank.** The query is analyzed (same AnalysisSpec as
   ingest), each candidate is routed to its owning shard, and just those
   ids are scored against the postings (`NodeService.Bm25Rescore`:
   merge-join over the append-only, doc-id-sorted postings lists — no
   full postings walk) with the global idf stats, so scores are
   cross-shard comparable. Rerank: BM25 desc, vector desc, doc id asc;
   return the top k of the pool. Hits carry `vector_score` and
   `bm25_score` as separate fields plus the final rank — no fused score.
   The rescore is one stage behind a small seam; more rankers plug in
   later.

**Honest trade-off**: cascade makes vector recall a GATE for the BM25
leg — a keyword-strong but vector-weak document never enters the pool
and is not surfaced by HybridSearch in this mode. Use `Bm25Search` for
pure lexical queries and GLOBAL_RANK when you want true fusion. The
k=10000 sweep will benchmark cascade vs GLOBAL_RANK on exactly this
cutoff saving.

### FUSION_MODE_GLOBAL_RANK: exact RRF over global rankings

Shards return raw per-leg top-leg_k lists (`ShardLegs`); the coordinator
merges each leg across shards BY RAW SCORE into global rankings and
applies single-level RRF (`fused = Σ weight/(rrf_k + rank)`, rrf_k=60,
weights default 1.0). With globally comparable scores per leg this is
EXACTLY the monolithic result for k <= leg_k: a shard's leg is a
subsequence of the global leg (local rank <= global rank), so the union
of shard lists contains the exact global top-leg_k and merging by score
reconstructs it. Leg ranks use competition ranking (tied scores share a
rank) so fused scores are layout-invariant.

### FUSION_MODE_SCORE_BLEND: normalize and weighted-combine

Same leg-fetch path as GLOBAL_RANK (raw `ShardLegs`, global merge per
leg); only the fusion function differs. Each merged leg is truncated
TIE-COMPLETE to leg_k (the retained set is `{score >= s_k}`,
score-defined and thus layout-invariant), its retained scores are
normalized (`ScoreNormalization`: min-max onto [0,1] / z-score / none),
and each doc's normalized leg scores combine (`ScoreCombination`:
weighted arithmetic, geometric, or harmonic mean) with
vector_weight/bm25_weight. Rank-free, so score GAPS survive fusion — a
runaway leg leader stays far ahead where RRF compresses every gap to
the distance between adjacent ranks. Normalization statistics are
computed over the GLOBAL retained set, never per shard, which is what
keeps the mode partition-independent (pinned bitwise on the adversarial
partition test for every normalization). Semantics corners are on the
proto enums: absent legs under arithmetic contribute 0 with their
weight still counted (the classic weighted-sum formula);
geometric/harmonic skip non-positive scores and renormalize weights, so
pair them with min-max, not z-score.

### FUSION_MODE_TWO_LEVEL: fallback for incomparable scores

Each shard RRF-fuses its legs locally (`HybridShard`); the coordinator
RRF-merges the shard lists. Rank-based, needs NO comparable scores, but
NOT partition-independent (local ranks are compressed vs global ranks).
Use only when shards cannot share a calibration.

### Shared provider scoring identity and its caveats

`SearchService.BroadcastVectorBackend` fans out one opaque provider
configuration (`NodeService.ConfigureVectorBackend`) to every shard. Configure
before ingest and verify matching `scoring_fingerprint` values with
`NodeService.GetVectorBackend`; scoring-identity changes require a coordinated
generation rebuild and cutover.

Fork caveats (read from the turbovec source, pinned in
`tests/score_layout.rs`): with a shared calibration, encoding is a pure
function of (vector, calibration, dim, bit width), and scores are
bit-identical across indexes of the SAME shape. Across DIFFERENTLY-SIZED
indexes the kernel's accumulation order can shift a score by a couple of
ULPs — so raw vector scores across shards are comparable but only
bit-exact within same-shape kernel paths; ordering is robust except
within ULP-ties (the tests assert exact ids/ranks/BM25 bits and vector
scores within a few ULPs).

**Per-leg k** (GLOBAL_RANK/SCORE_BLEND/TWO_LEVEL): leg_k defaults to
`max(k, rrf_k)`; override in `HybridLegOptions`, clamped to >= k.
Cascade ignores leg_k/weights/rrf_k (its depth is k plus ties).

**Leg disabling**: the weights are presence-aware (`optional`): absent
= 1.0, an EXPLICIT 0 turns the leg off (GLOBAL_RANK/SCORE_BLEND only;
both-off and TWO_LEVEL-off are rejected). A single-leg query is how
"vector primary" or "lexical primary" runs through the hybrid path,
composing with boost and debug — e.g. vector-only SCORE_BLEND with
`normalization=none` ranks by raw vector score, and a boost then adds
`boost_weight * bm25(boost text)` on top.

**Vector-score floor**: `HybridLegOptions.min_vector_score` requires
every returned hit to have a vector-leg score at or above the floor
(docs absent from the vector leg drop too). Applied BEFORE fusion,
truncation, and boost in every mode — deeper qualifying docs are
promoted rather than the list shrinking, blend statistics see only the
filtered set, and in cascade it tightens the phase-1 gate ahead of the
rescore fan-out. Score-defined, hence layout-invariant. 0 = off.

### The console (JSON facade and web UI)

`cargo run --release --bin console -- --coordinator=host:port
[--nodes=host:port,...] [--analysis=host:port] [--listen=127.0.0.1:8600]`
serves the operator's front end for a running cluster; it is a client
only and holds the TLS material and bearer token so a browser carries
neither. `POST /api/rpc/<Service>/<Method>` transcodes proto3 JSON to
any unary method of `SearchService` and `DiagnosticsService` and back,
from the compiled descriptor set, and `/api/stream/...` exposes the
server-streaming ones as server-sent events. The search page builds a
`Query` from a form (lexical, dense, hybrid composite, boolean tree,
browse; CEL filter, sort, collapse, highlight, aggregations, explain,
profile, cursor paging), with typeahead and did-you-mean, the streaming
query, an A/B panel over `VariantSearch`, and a raw view that yields a
working `grpcurl` line. The dashboard streams the metrics registry,
edits runtime knobs, draws the shard map from segment summaries, and
lists recent queries. The search page's rail and hit columns filter on
a click, the URL holds the query, a pinned baseline shows how a change
moved the ranking, and an API page documents and runs every exposed
method from the descriptors. `cargo run --release --example
console_demo` serves it all over a small in-process cluster. Details:
[The console](docs/console-facade.md).

### Boost rescore (any mode)

`HybridSearchRequest.boost{text, window, base_weight, boost_weight}`
adds a second-pass lexical boost after fusion: the top `window` hits
(0 = all) are rescored as `base_weight * base + boost_weight *
bm25(boost text)` and reordered; hits beyond the window keep their
relative order after it. `base` is the mode's ordering score (fused
score, or phase-2 BM25 for cascade). The boost runs candidate-scoped
through the existing `Bm25Rescore` seam with global stats fetched for
the BOOST terms — one TermStats fan-out plus one Bm25Rescore per
owning shard, never a full postings walk. Hits carry `boost_score`
separately so clients see both parts; the debug block reports
`boost_terms` and `boost_ms`.

## Ingest flow (write path)

Shards ingest over gRPC; prebuilt provider images are not required.
Deployment order for a from-scratch cluster is **fit → configure → ingest →
search**:

1. **Fit** provider state on a representative sample. The provider owns the
   fitting algorithm and returned payload.
2. **Configure** every empty shard with the same payload via
   `NodeService.ConfigureVectorBackend`, or copy it from a configured node:
   `pipestream-search configure-backend --fit-from=node0:50051 --apply-to=node1:50051,node2:50051`.
   An identical retry is idempotent. A different configuration or any change
   after vectors exist is rejected.
3. **Ingest** with `NodeService.AddVectors` (client-streaming, flat
   batches). Batches apply under the shard's write lock; searches hold the
   read lock for their whole scan, so no search observes a half-applied
   batch. Ids are server-assigned: the i-th vector of a shard is
   `slot_offset + i` (positional; turbovec's id-mapped index does not
   support the masked, floor-seeded scan this service uses).
4. **Search** as before — the lossless invariant holds for ingested data
   exactly as for prebuilt indexes (proven by `tests/multiprocess.rs`).

**Persistence**: `NodeService.Flush` writes the provider image to its config
`index` path, original FP32 rows to `<index>.exact`, and the live-row overlay
to `<index>.live`, then reopens the exact sidecar through mmap.
`save_on_shutdown = true` (the
default) flushes on SIGINT/SIGTERM. A row whose vector has not come by then
stays in the write log with the unsealed rows beside it, and the next start
brings them back ([docs/mutations.md](docs/mutations.md)). A shard whose index path does not
exist at startup starts empty; after ingest + flush (or graceful
shutdown), a restart with the same config comes back with all vectors
and the provider configuration. An empty but configured shard also persists
on shutdown. Resetting provider identity requires a new generation.

### Bulk load: snapshot repositories

A node fetches a catalog itself ([docs/snapshots.md](docs/snapshots.md)):
`ExportSnapshot(directory)` copies the shard's catalog to a repository
directory (a NAS path) under the shard's read lock and writes
`snapshot-manifest.json` — provider descriptor, slot offset, collection,
row counts, analysis fingerprints, the WAL cutoff the image contains, and
every artifact's size and SHA-256. `InstallSnapshotFrom` pulls such a
repository from a `directory`, an HTTP(S) `url` (with `Range` resume and
an optional bearer), or a `peer_addr` (the peer's `StreamSnapshot`),
verifies every artifact against the manifest, and runs the same install;
a tampered artifact, the wrong manifest digest, another shard's slot
offset, or a layout other than `segments` refuses by name. The streamed
`InstallSnapshot` RPC refuses `UNIMPLEMENTED`. The manifest's cutoff is where `replication::sync_once`
resumes a replica. Covered by `tests/snapshot_repository.rs` and
`tests/snapshot_https.rs`.

Deletes and replacements use one generation-local tombstone overlay shared by
every read path. Updates append the new row, then atomically retire the old
row; one-child resharding compacts tombstones into a new dense generation. See
[docs/mutations.md](docs/mutations.md) for the consistency and cutover rules.
Large compactions can instead publish several bounded, row-aligned immutable
segments under one atomic catalog snapshot; see
[docs/immutable-segments.md](docs/immutable-segments.md).

### Write log and resharding

Design rationale, invariants, and the deferred-work list:
[docs/resharding.md](docs/resharding.md).

Every shard with an `index` path keeps a write-ahead log at
`<index path>.wal/` (on by default; `--wal=false` / `PIPESTREAM_SEARCH_WAL=false`
to disable, always off for `--demo-vectors`). The log is a folder of
hash-bucketed files per generation:

```text
<index path>.wal/gen-<generation:06>/
    manifest.toml       dimension, provider state, slot offset,
                        bucket geometry, format version
    bucket-<NNN>.wal    records routed by fnv1a64(id) >> (64 - bucket_bits)
    markers.wal         FlushMarker / SnapshotMarker records
    kept-rows.toml      after a stop with a row that waits for its vector
```

Frames are `[u32 len][u32 crc32][prost WalRecord]` with a 1-based gapless
sequence per file and a generation-wide logical clock, written after the mutation successfully applies under the shard
lock. Writes are buffered; a seal, a Flush and a generation rotation fsync, and
the log is never on the search path. A restarted node keeps the log through its
last `FlushMarker` for the rows the catalog seals and cuts every later record, by
the logical clock, from every file alike, but for the rows that an orderly
stop kept; with no such marker the log is emptied
if it started over those rows, else refused ([docs/resharding.md](docs/resharding.md)).
Replay ignores a torn tail frame, which the restart removes. Provider state starts incomplete on a from-scratch
shard and the small manifest is rewritten atomically when it locks. A snapshot
install supersedes the log, so the node rotates to `gen-(g+1)` with a
fresh manifest (the installed image's provider state, same bucket geometry)
and a `SnapshotMarker` in its `markers.wal`.

Because records are routed by the SAME partition function the reshard
tool splits by (`bucket = fnv1a64(vector_id) >> (64 - log2(N))`), each
bucket file is a pre-partitioned log slice: a split with
`N <= bucket_count` hands each child a contiguous range of bucket files
without re-hashing a record. Finer splits still work but re-partition
every record — **`bucket_count` (default 64, `--wal-buckets` /
`PIPESTREAM_SEARCH_WAL_BUCKETS`, power of two, max 1024) caps cheap split
granularity**. The count is fixed at WAL creation; a resumed log keeps
its own and warns if the flag disagrees. Choose it with the bulk load's
growth in mind.

This is what makes split/merge of live shards replay-from-log instead of
re-embed:

1. **Snapshot** the shard (ExportSnapshot) — the base catalog.
2. **Catch up** by replaying the WAL generation(s) written after the
   snapshot.
3. **Serve** each reshaped child catalog (the reshard tool writes one per
   child) and point the coordinator at the new topology with `--shard-map`.

The `reshard` example is the offline tool for step 2:

```sh
# Split one shard 1 -> N (N a power of two):
cargo run --release --example reshard -- \
    --log=/data/shard-0.vector.wal --split=2 --out-dir=/data/split \
    --slot-base=0 --slot-stride=25000000 --analysis-addr=http://localhost:50051 \
    --stable-routing

# Merge several shards -> 1 (identical provider state AND bucket count):
cargo run --release --example reshard -- \
    --logs=/data/shard-0.vector.wal,/data/shard-1.vector.wal --out-dir=/data/merged \
    --analysis-addr=http://localhost:50051
```

It writes `<out>/shard-<i>.vector` (+ `.bm25`, documents re-analyzed with
their ingested analysis options), a `shard-map.toml`, and prints the
matching `[[shards]]` node config blocks. Invariants, enforced hard:

- **One provider configuration per split/merge.** The WAL manifest must carry
  locked provider state; merge requires byte-identical backend configuration
  and identical bucket counts across all inputs. Unconfigured shards cannot
  be resharded because their scores cannot be certified comparable.
- **Ids are generation-scoped.** Children re-assign dense local slots in
  original id order and take their slot base from the new shard map
  (stride 25M by default, matching deploy/court-e2e); parent ids never
  leak into a child. Under `--stable-routing`, where the parent goes on
  serving, no child may start at the parent's first id.
- **The shard map is the id-to-shard authority.** `--shard-map=<file>`
  (`PIPESTREAM_SEARCH_SHARD_MAP`) on the coordinator replaces `--nodes` (passing
  both is an error): `generation = N` plus `[[shards]]` with `addr`,
  an optional `replica` (failover and hedged retries; see
  "Operability"), `slot_offset`, and the child's `hash_lo`/`hash_hi`
  range. Routed writes need the `slot_offset` of every entry: the
  coordinator names the shard it means by it, and a node that is another
  shard refuses the write. The coordinator logs the generation at startup; plain `--nodes`
  keeps working as the implicit generation 0.

`--stable-routing` is the hitless 1→N baseline for a source that covers the
whole hash space (of its map or of its placement leaf). It partitions by the
stable product keys recorded by routed mapped ingest and emits `live-cutoff.toml`.
After starting the children, `examples/live_reshard.rs` initializes durable
catch-up state, tails while the parent serves, and performs the final
freeze/catch-up/map-publish cutover. See [docs/resharding.md](docs/resharding.md)
for the exact commands and failure recovery.

Two operational rules follow from the design:

- **A shard without a WAL can serve but can never be split or merged —
  only rebuilt from source.** The log IS the resharding input; keep it
  on for any shard you may ever want to reshape.
- **Compaction is online and keeps full history.** `CompactShard` rebuilds
  a shard dense from its log while writes continue, tails the log into the
  rebuild, cuts over under a brief write lock, and rotates to a rewritten
  full-history generation, so the shard stays reshardable; the superseded
  `gen-*` directory can be archived once the closing flush is confirmed
  ([docs/mutations.md](docs/mutations.md)).

Covered by `tests/reshard.rs`: split 1→2 reconstructs the parent's top-k
bitwise (union of child top-k, ids remapped), a split with
N == bucket_count consumes every bucket exactly once, a finer-than-
buckets split re-partitions correctly, merge 2→1 reproduces the
monolithic top-k and the BM25 doc set, and mixed-provider-configuration or
mixed-bucket-count merges are rejected.

## Two-machine embedded-TurboVec runbook

Topology: host A (this host) runs coordinator + shard 0; host B (`host-b`)
runs shard 1. Static membership — both configs list the same node set.

1. **Build and produce shard indexes** on host A:

   ```bash
   cargo build --release
   ./target/release/sweep --vectors=100000 --shards=2 --k=10 --queries=1 \
       --modes=off --write-indexes=/data/turbovec
   # writes /data/turbovec/shard-0.tv, shard-1.tv (same seeded calibration)
   ```

   (Any source of `.tv` files works as long as every shard was built with
   the SAME seeded calibration — that is what makes scores mergeable.
   Verify matching scoring fingerprints with `NodeService.GetVectorBackend`.
   Alternatively,
   skip files entirely: point each node's `index` at a fresh path, start
   empty, then seed + ingest over gRPC per "Ingest flow" above.)

2. **Copy the binary and shard 1 to host-b:**

   ```bash
   scp target/release/pipestream-search host-b:/usr/local/bin/
   scp /data/turbovec/shard-1.tv host-b:/data/turbovec/
   ```

3. **Config on host-b** (`/etc/turbovec/host-b.toml`):

   ```toml
   role = "node"
   [[shards]]
   listen = "0.0.0.0:50051"
   index = "/data/turbovec/shard-1.tv"
   vector_field = "embedding"
   vector_embedding = { model = "MODEL", dims = DIMS, similarity = "dot_product", normalize = true }
   slot_offset = 50000          # = vectors in shard 0 (contiguous offsets)
   ```

   Start: `pipestream-search --config /etc/turbovec/host-b.toml`

4. **Config on host A** (`/etc/turbovec/host-a.toml`):

   ```toml
   role = "both"
   coord_listen = "0.0.0.0:50050"
   nodes = ["host-a:50051", "host-b:50051"]

   [[shards]]
   listen = "0.0.0.0:50051"
   index = "/data/turbovec/shard-0.tv"
   vector_field = "embedding"
   vector_embedding = { model = "MODEL", dims = DIMS, similarity = "dot_product", normalize = true }
   slot_offset = 0
   ```

   Start: `pipestream-search --config /etc/turbovec/host-a.toml`

5. **Verify.** From host A (or any host that can reach `host-a:50050`),
   issue a real search. The binary's built-in check does one:

   ```bash
   pipestream-search --role=coordinator --nodes=host-a:50051,host-b:50051 \
       --coord-listen=127.0.0.1:59999 --demo-query --query-dim=128 \
       --vector-field=embedding
   ```

   (spins a throwaway coordinator against the running nodes and prints the
   merged top-10). Or call `SearchService.Search` with any gRPC client
   against `host-a:50050` — proto at `proto/ai/protomolt/search/v1/search.proto`.

6. **The large-k two-machine experiment** uses `cluster_sweep`, which
   drives a pre-existing cluster over the network (no in-process shards).
   Floor sharing is a node-side flag, so run TWO clusters side by side —
   same shard files, different ports — and point the binary at both:

   ```bash
   # per shard, on the machine owning it (setsid to survive ssh):
   setsid nohup pipestream-search --role=node --index=/tmp/wiki-shards/shard-N.tv \
       --vector-field=embedding \
       --vector-embedding-model=MODEL --vector-embedding-dims=DIMS \
       --vector-embedding-similarity=dot_product --vector-embedding-normalize=true \
       --slot-offset=OFFSET --node-listen=0.0.0.0:PORT \
       --floor-sharing=true  > node-sharing.log 2>&1 &
   setsid nohup pipestream-search --role=node --index=/tmp/wiki-shards/shard-N.tv \
       --vector-field=embedding \
       --vector-embedding-model=MODEL --vector-embedding-dims=DIMS \
       --vector-embedding-similarity=dot_product --vector-embedding-normalize=true \
       --slot-offset=OFFSET --node-listen=0.0.0.0:PORT2 \
       --floor-sharing=false > node-nosharing.log 2>&1 &

   # then, anywhere with corpus access for probe vectors:
   cluster_sweep \
     --nodes-sharing=host-a:50061,host-a:50062,host-b:50063,host-b:50064 \
     --nodes-nosharing=host-a:50071,host-a:50072,host-b:50073,host-b:50074 \
     --k=10,100,1000,10000 --queries=20
   ```

   It reports candidates, floor counters, and wall p50/p90/p99 per mode
   per k and asserts the sharing on/off correctness gate (identical hit
   signatures) per k. `--nodes-nosharing` is optional: omit it to
   benchmark a single cluster, and add `--warmup=N` (discarded probes,
   default 2), `--concurrency=N` (parallel clients; the qps column
   becomes meaningful), `--label=NAME`, and `--json=bench.jsonl`
   (machine-readable records, appended) for load-test runs:

   ```bash
   cluster_sweep \
     --nodes-sharing=node1:50051,node2:50051,node3:50051,node4:50051 \
     --k=10,100,1000 --queries=100 --warmup=5 --concurrency=8 \
     --probes-from=/corpus/embeddings.bin --label=4shard-200gb \
     --json=bench.jsonl
   ```

   Since turbovec v5 (block-Hadamard rotation) the release binary is
   fully self-contained — no OpenBLAS/libgfortran to ship. (Pre-v5
   builds linked system OpenBLAS and needed `libopenblas.so.0` +
   `libgfortran.so.5` under `LD_LIBRARY_PATH` on bare hosts.)

   Run note (no record in the repository; the wiki data is not published):
   executed 2026-07-27 on the wiki shards (4 x 61077 bge-m3 1024d docs;
   shards 0+1 on host-a, 2+3 on host-b): correctness gate green at every
   k; candidate reduction from sharing fell from ~7% at k=10 to ~3% at
   k=10000 (the leg approaches a full scan), with wall medians ~20-24ms
   and no consistent wall win at this scale.

## Testing and benchmarking

```bash
cargo test            # unit + integration (lossless incl. k=1000, loopback, benchmark)
cargo test --release --test bench_sharing -- --nocapture   # with numbers
```

The benchmark (`tests/bench_sharing.rs`) runs 50 queries against a 60k
corpus on 3 shards, with and without sharing, and reports
`candidates_collected` (every candidate that survived the floors in effect
when its chunk ran — the kernel-visible proxy for skipped work, since the
kernel exposes no block-skip counter) plus wall-time medians. It asserts
identical hit sequences in both modes and strictly fewer collected
candidates with sharing. `tests/lossless.rs` additionally proves exact
losslessness at k=1000 over a 24k corpus.

## Layout

- `proto/ai/protomolt/search/v1/search.proto` — the wire API (heavily
  commented), codegen via `build.rs` + tonic-build.
- `src/chunked.rs` — the chunked scan (mask per chunk, floor seeding,
  running heap, publish/poll points). Pure and unit-tested, including
  k=1000.
- `src/merge.rs` — global top-k merge (total order: score desc, shard, id)
  and the coordinator's floor tracker.
- `src/postings.rs` / `src/bm25.rs` — the BM25 postings index, doc store,
  persistence, and scoring (with externally supplied global stats).
- `src/fusion.rs` — reciprocal rank fusion (used at both fusion levels)
  and score-blend fusion (normalize + weighted-combine) over scored
  legs, with per-leg provenance.
- `src/analyzer.rs` — the analysis-sidecar client (text in, term vectors
  out). No local analysis by design.
- `src/vocab.rs` — the vocabulary index: streaming corpus statistics
  (HLL + count-min + space-saving, two channels) accumulated inline in
  the AddDocuments AnalyzeStream path, snapshot per window to
  `<index path>.vocab/`. Off by default (`--vocab=true`);
  `examples/vocab_drift.rs` reads and merges snapshots. See
  `docs/VOCABULARY-INDEX.md`.
- `src/node.rs` / `src/coordinator.rs` — the two gRPC services. The node
  owns the shard state machine (empty → seeded → live) behind a write
  lock: chunked scans under the read lock, adds/calibration under the
  write lock, flush on demand or shutdown.
- `src/config.rs` / `src/main.rs` — TOML/env/CLI config and process wiring
  (multi-shard, multi-role, graceful shutdown, `calibrate` subcommand).
- `src/harness.rs` — corpus generation, calibration fitting, shard building
  and loopback server startup shared by tests and the sweep binary.
- `examples/sweep.rs` — the k-sweep benchmark harness.
- `examples/dense_profile.rs` — measures a dense quality profile against a
  live coordinator (`docs/dense-quality-profile.md`).
- `tests/` — lossless e2e (k=10 and k=1000), NodeService loopback with
  mid-scan injection, ingest/calibration rules, a multi-process
  ingest-and-restart acceptance test, BM25 tests with a mock analysis
  sidecar (postings, distributed-vs-monolithic equality, local-stats
  regression guard, STEMS identity, flush persistence), hybrid fusion
  tests (determinism, provenance, partition-stable exactness), and the
  skipped-work benchmark.

## Storage and memory model (disk-resident BM25)

Shard storage has two shapes behind one read surface
(`postings::Bm25Index`):

- **Heap builder** (`Bm25Store`) — ingest appends here. `Flush` writes
  the v5 `.bm25` format and immediately reopens the shard disk-resident.
- **Disk-resident** (`Bm25Reader`) — the v5 file is memory-mapped;
  postings slices and document texts are read from the map on demand.
  The OS page cache is the buffer pool (the Lucene model): after
  `Flush` or on startup with a v5 file, a shard holds NO postings or
  document texts in heap — only the per-doc length table (4 B/doc) and
  small lookup structures. Measured: opening a 164 MiB file and
  serving queries grows RSS by ~11 MiB, versus ~159 MiB for the heap
  load (`tests/mmap_store.rs`).

v5 layout (single file, atomic write): header with absolute section
offsets, per-doc lengths, document texts, an on-disk text index
(fixed-stride entries, so text reads never walk the file), lineage,
then per sorted term a fixed-stride doc run, an occurrence run, and a
skip run of two-level impact blocks (see `docs/block-max.md`), and a
fixed-stride term directory (binary search per term to its run offsets
+ df). v3/v4 files still load and serve — into the heap builder on the
append path, upgraded to v5 on the next flush.
A disk-resident shard that receives more documents first reloads into
the heap builder (bulk-load discipline: build in memory, flush back).

This is what makes a corpus larger than machine memory work: the
postings (~130 GB at full CourtListener scale) and doc text (~40 GB)
live in page cache shared across all consumers, not per-process heap.
The product-owned original-FP32 rerank sidecar is mmap-backed after flush or
load and faults only the candidate rows used by reranking. Sealed TurboVec v7
segment images are mmap-backed by default and populate a bounded blocked-layout
cache as searches touch them; writable tails remain heap-owned. See [Mapped vector images](docs/mmap-vectors.md).

## TODO

The dated entries below are a work log. The timings and counts in them are
run notes from the project's own machines unless an entry links a record
under `docs/benchmarks/`; they are not reproducible benchmarks.

- **2026-11-20 — Dense execution policy v2, staged bit-plane selection, and
  `OptimizeDensePolicy`.** `DenseExecutionPolicy` loads version-3 binary
  `DenseExecutionPolicyDocument` protobuf files (`--dense-execution-policy` /
  `dense_execution_policy`, refusing retired version-1 TOML files and
  version-2 documents written before the speed rule; upgrade the full dense
  v2 stack together), binding recall- and latency-qualified `AUTO` points
  (`HNSW_WALK` and `BITPLANE_STAGED`, `approximate_p50_us` at most
  `max_speed_ratio_ppm`, 90%, of `exhaustive_p50_us` over at least 64 sample
  queries, plus sequential single-query QPS) to both deduplicated homogeneous shard
  `DenseHostProfile`s (`hardware_fingerprint` / `hosts`) and ordered per-shard
  `num_vectors`, `deleted_docs`, WAL watermarks, `stats_epoch`, and
  `stats_incarnation` (`corpus_fingerprint`). `SearchService.OptimizeDensePolicy`
  (`examples/dense_optimize.rs`) runs single-flight bounded sweeps over the
  coordinator's `Query` route and installs atomically without blocking serving
  reads; shard additions, removals, restarts, corpus mutations, hardware
  changes, or live capability loss fail `AUTO` closed to `EXHAUSTIVE`
  (`turbovec_dense_policy_drift_total`). Owned `embedded-turbovec` images with
  `>= 32,768` rows and supported `2`-/`4`-bit geometry advertise
  `staged_top_k` (`bitplane-balanced-v1`), intersected across relay children
  and partitioned cleanly inside coalesced shard batches. `DensePolicyPoint`
  reserves tags `9..=11` (`finish_settle_us`, `floor_greediness_ppm`,
  `floor_clamp_min`): a point, and the `policy_point` a receipt echoes, no
  longer carries a finish window or a shared-floor clamp. See
  [Dense execution policy](docs/dense-execution-policy.md).
- **2026-11-20 — Dense execution v2 modes, precision, and receipts
  (simultaneous upgrade).** `DenseExecutionMode` reserves tags `1..=3`
  (`DENSE_EXECUTION_MODE_EXACT`, `DENSE_EXECUTION_MODE_ANN`, and the retired
  `AUTO` tag) and replaces them with `EXHAUSTIVE = 4`, `BALANCED = 5`,
  `FAST = 6`, and `AUTO = 7` (`DENSE_EXECUTION_MODE_AUTO` moves to `7` under
  `WIRE_JSON`), while `UNSPECIFIED = 0` is refused on dense queries.
  `DenseQuery.score_mode` (tag `2`) and
  `DenseExecutionOutcome.exhaustive_completion` (tag `6`) are retired and
  reserved in favor of `DensePrecisionRequest` (`AUTO`, `FP32`, `QUANTIZED`),
  `DenseFilterStrategy` (`DEFAULT`, `SPEED`, `ENUMERATE_SMALL`), and typed
  `DenseCoverage` / `DenseTermination` / per-technique part receipts (remote
  `clustered-turbovec` quantized scans refuse `EXHAUSTIVE` and serve `BALANCED`
  with `CANDIDATE_SET` coverage and zero invented part counts, while single-leaf
  `EXHAUSTIVE` + `FP32` certifies via shard-local sidecars). Retired version-1
  TOML policy files refuse at load; upgrade coordinators, relays, nodes, and
  regenerated gRPC/JSON clients together. See
  [Query API](docs/query-api.md#dense-execution-contract).
- **2026-11-20 — Canonical `search.proto` request forms (simultaneous
  upgrade).** Range facets, score stages, map string/number filters and map
  value reads each collapse to one canonical request/response shape with
  `optional string map_key` presence and exact `FilterBound` edges/bounds,
  reserving every retired field tag and name (including
  `CompactShardResponse.locked_tail_records`). Upgrade coordinators, relays,
  nodes and regenerated gRPC/JSON clients together: `StringRangePredicate` and
  `StringPrefixPredicate` move map context to `optional string map_key` (tags
  `5` and `4`, reserving `key` tag `2`) and the mixed-peer
  `Bm25QueryStreamResponse.done`, `FetchValuesResponse` tag `11`
  (`typed_map_contract_version`), and `QueryStreamRevision` tag `7`
  (`content_fingerprint_version`) guards/version fields are removed, so
  mixed-fleet peers would silently misread map-context string predicates as
  plain facet-column predicates without an error. Under proto3 JSON
  (`WIRE_JSON`), `FilterExpr.mapNumber`/`mapHasKey` and `ValueExpr.map` bind to
  the unified all-plane map variants (tags `15`, `16`, and `16`), and
  range-facet edges/bounds take `FilterBound` messages. Stored index formats
  are unchanged. See [map columns](docs/map-columns.md) and
  [range facets](docs/range-facets.md).
- **2026-09-13 — tonic 0.14 and prost 0.14.** The gRPC stack moves as
  one: tonic 0.14 here and in `turbovec-grpc` (with tonic-health and
  tonic-reflection, its main at 4c8827b), prost and prost-types 0.14,
  prost-reflect 0.16, the prost codec from its new crate `tonic-prost`,
  and code generation through `tonic-prost-build`. No wire change.
- **2026-09-13 — ICU4X 2.3 behind a Unicode 16 freeze.** The analyzer
  and the embedder use ICU4X only through `protomolt-unicode16`, which
  links 2.3.0 on exact pins and gives back the Unicode 16 answer where
  the Unicode 17 data differs (4,803 new scalars, 689 pictographic
  flags, U+0295), keeping the Unicode 17 case folding OpenNLP bundles. A
  digest test in each crate compares every scalar value's output with
  ICU4X 2.0.0; `tools/unicode16-freeze/run.sh` regenerates the tables.
  See [compatibility and index safety](docs/native-analysis.md#compatibility-and-index-safety).
- **2026-09-11 — Raft operator surface (Phase A).** `RaftOperatorService`
  serves member status, add-learner, promote, remove and image
  verification on every listener of a Raft member under cluster trust,
  with member gauges on the metrics page, a log line on rejections, and
  `raft-status`, `raft-add-learner`, `raft-promote`,
  `raft-remove-member`, `raft-verify-image` plus a local
  `raft-bootstrap` taking the policy and limits as proto3 JSON files.
  Seven operator tests, the member gauge test and CLI parse tests pin
  the surface. See [operator surface](docs/raft-hosting.md#operator-surface).
- **Foundation branch: the migration and disaster-recovery exercise, on
  the fleet's own map.** The design's step 5 run on disposable state:
  the fleet's root map as a legacy control plane, retired and imported
  into a bootstrapped three-voter group; every voter publishes the map
  the relay would route on; the leader is lost with a write in flight
  and the write replays; a member is lost and replaced while the image
  has changed bytes; a cold restart; a write on every path; the
  retirement record recovered. Under five seconds, one test in the
  release gate. See [the exercise](docs/raft-migration-exercise.md).
- **Foundation branch: a managed catalog is served wherever its member
  is.** A member that does not lead asks the leader for its admission
  lease over a fourth transport RPC; the leader runs its barrier and
  extends its vote hold, and the member grants on its own applied view
  once it has applied the position the barrier read, inside the interval
  it anchored before asking. Cut from the leader or too far behind, it
  rejects by name. See [a lease forwarded from the
  leader](docs/raft-admission.md#a-lease-forwarded-from-the-leader).
- **Foundation branch: a write's outcome is recorded at durability.** On an
  activated managed source the lease is judged once more when the commit
  returns: still open, the write is accepted; lapsed, the row is marked
  unconfirmed in storage and settled under a fresh lease, accepted while
  the actor's right is current and fenced by name, at the applied control
  revision, when it is gone. The hosted service settles on the same call
  and names an unsettled row as unconfirmed for the exact retry. Every
  version and receipt carries the write epoch; a fenced version stays in
  the history, marked. Catalog format 11. See [write
  outcomes](docs/document-writes.md#write-outcomes) and the residual as it
  now stands in [admission under Raft](docs/raft-admission.md).
- **2026-09-11 — Hosted owner writes through the leased admission.** Member
  processes serve the `DocumentWriteService` proto over activated managed
  catalogs, with every admission drawn from the host's owned lease
  (`RaftHost::lease`, `LeasedAdmission`) and the grant running on a
  blocking worker. Operator options `--raft-managed-catalog` (repeatable),
  `--raft-managed-principal` and the three `--raft-managed-max-*` limits
  recover the handles at start on the applied view, before any leader
  exists, and serve them; a restarted member serves writes again once it
  leads. Eleven three-voter tests plus three single-node tests pin the
  path, including the named rejections, a client that drops its call and
  a transport policy changed under a committed write. The final-check to
  durability residual stays open pending a storage-side fencing token.
  See [hosted owner writes](docs/raft-hosting.md#hosted-owner-writes) and
  [admission under Raft](docs/raft-admission.md).

- **Foundation branch: bounded dense-proof reconciliation.** The embedded row
  reader uses TurboVec s21 without materializing mapped images; the product and
  gRPC facade pin the same engine source. Proofs compare actual encoded rows and
  refuse incomplete, duplicate or out-of-order transcript callbacks. Digest
  budgets below one row refuse. See [proof scope and memory bounds](docs/source-index-maintenance.md).

- **Foundation branch: a peer's rejection is recorded and named.** A
  rejection a peer answers to a raft RPC is kept at the node that sent it
  (`RaftHost::peer_rejections`), an install rejected at the announce is
  counted at the receiver (`RaftHost::snapshot_rejections`), and
  `add_learner` names a learner's rejection with the learner's own code
  instead of waiting out its timeout. A rejected snapshot makes the leader
  back off between attempts, and a serve no longer reads the image's
  digest (the receiver verifies it, by name), so a peer that keeps
  rejecting costs the leader one RPC per attempt. A chunk past the
  announced length drops its transfer with its bytes. The build reports
  its image's length against the node's own receiver bound
  (`RaftHost::last_snapshot_build`). See [raft hosting](docs/raft-hosting.md).
- **Foundation branch: a purge the store bounds is recorded and completed.**
  The library purges the log to a snapshot before the state machine
  installs it. A purge cut at the hosted store's applied position, or one
  that moves no entry because the store had applied no entry, now records the
  library's position in the log and completes to it once the store is
  there, at the next append or at start. A member seeded after its log
  advanced without an apply keeps running and applies the leader's next
  entry; before, that append opened a gap and stopped the member's core.
  See [raft hosting](docs/raft-hosting.md).
- **Foundation branch: the raft log and the snapshot install under crash
  faults.** `tests/control_raft_crash_faults.rs` kills a worker process
  before and after the log's purge transactions (the library's purge, the
  record of a purge the store bounds, its completion at an append) and the
  store's replacement by a received image, with the order between the two
  commits fixed by an install gate, then reads both nodes' on-disk state,
  restarts them and drives an append through the seeded member. Eight
  windows, each checked. See [the harness
  document](docs/control-authority-test-harness.md).
- **Foundation branch: the snapshot bound is the receiver's.** A store
  image over `max_snapshot_bytes` no longer stops the building node: the
  bound applies where an image arrives, so a peer configured below the
  leader's image rejects each install by name before any byte is received, with
  both cores running, and stays unseeded until its bound is raised. See
  [raft hosting](docs/raft-hosting.md).
- **Foundation branch: the fork window in the lib test binary closed.**
  A child spawned by one test thread kept the parent's file locks for a
  moment after `Command::spawn` returned (the kernel resumes a vfork parent
  before the child's close-on-exec sweep), so a sibling test re-taking a
  lock it had dropped could be rejected with no lock fault anywhere. The
  spawn helper now closes the child's inherited regular files before exec,
  inside the existing fork guard. See [the harness
  document](docs/control-authority-test-harness.md).
- **Foundation branch: second review of the deferred purge and the peer
  rejections, with its response.** A purge deferred by the store's
  position now completes at an append only to its recorded position and
  only where the library requested it in this run (the library keeps its
  own purge point and guards it by assertion only); a purge target below
  the purge point and a truncation into a deferred purge are rejected by
  name. A status from a peer is a rejection only when it bears the
  service's mark, so a connection closed between two nodes no longer
  fails a healthy join. The seed repeats a build trigger the library
  dropped for a build in flight. A peer's digest rejection makes the
  leader check its own image and build afresh when the bytes changed on
  its disk, and a continuation of a dropped transfer is rejected by name
  instead of met with a mismatch, so the library's sender returns to its
  core. The hosting document states that the rejection numbers are
  in-process. See [the harness
  document](docs/control-authority-test-harness.md).
- **Foundation branch: the fork window at the integration binaries closed.**
  The `fork-guard` feature, on for every test build through the crate's
  dev-dependency on itself and on for no serving binary, compiles the lock
  handoff into the library and makes the spawn helper public; the seven
  spawn sites in the four integration binaries that fork this same
  executable go through it, and a new target pins the window through the
  control ownership lock: with the guard removed the reopen is rejected on
  every run, with it on none. See [the harness
  document](docs/control-authority-test-harness.md).
- **Foundation branch: snapshot serve under the pointer lock.** Serving
  the published generation to a lagging peer is one step under the pointer
  lock, from reading the pointer to opening the image, so a build
  publishing meanwhile waits instead of removing the generation under the
  serve (which stopped the core with no fault anywhere). A snapshot trigger
  on a store with nothing applied is refused by the host before the library
  sees it. The hosting document names, per snapshot path, what stops a
  core. See [raft hosting](docs/raft-hosting.md).
- **Foundation branch: in-place store swap.** A snapshot install replaces
  the source authority's database in place under its own locks, so a held
  handle neither blocks nor refuses it and serves the installed state
  afterwards. The exclusive-ownership drain and the lost-handle outcome are
  gone; only a real storage failure in the swap is fatal. See
  [raft hosting](docs/raft-hosting.md).
- **Foundation branch: snapshot admission.** The transport stages an
  incoming snapshot under bounded memory, disk, concurrency and idle
  limits, binds the transfer to its authenticated peer, vote, snapshot id
  and meta, validates the complete image (length, digest, store identity
  on a probe copy, applied position, membership) and only then hands it to
  the library's completed-install path, which applies its own term and
  position rules. Invalid incoming data is refused by name with the core
  running; a storage failure in the swap stays fatal. See
  [raft hosting](docs/raft-hosting.md).

- **Foundation branch: adversarial harness integrated.** Kimi's harness
  (611ceb0, written against 331c18f) runs on the repaired branch: the raft
  kit rebuilt on the supported surface, the R1 accessibility reproductions
  as `compile_fail` doctests, R3 and R5 driven through the transport by a
  raw registered peer. Integration found and fixed three defects: a purge
  passing the store after a refused install, a local generation past the
  store's position accepted at start, and a debug assertion reachable from
  a registered peer under an uncommitted vote. Accounting for all sixteen
  reproductions in [the harness document](docs/control-authority-test-harness.md).

- **Foundation branch: relay on the committed map, Raft operator
  configuration.** `AuthorityMapSource` feeds a relay from a source
  authority's `published_map` through the map consumer's rules, waking on
  the applied watch; `--raft-*` options make a serving process a member
  (peers file of node ids and certificates, listen/advertise, timing
  values validated at start), `raft-prepare` creates a member's durable
  state, and `--raft-map-*` routes the relay on the committed map. Read
  only: the relay admits nothing by the map. See
  [raft hosting](docs/raft-hosting.md).

- **Foundation branch: admission lease repaired (Astra review A1/A2 of
  240be9f).** The lease interval is anchored before the read barrier is
  invoked, so it includes every response, catch-up and scheduling delay
  and a grant whose interval already elapsed is refused; a leader
  withholds its vote while an interval may be open (the pinned library
  would grant it); every transport RPC presents the group's timing
  agreement; a source write becomes authorized at its final admission
  check inside the transaction, immediately before commit, with the
  residual to durability named. Pause hooks for the harness on
  `fault-injection`. See [admission under Raft](docs/raft-admission.md).

- **Foundation branch: Raft transport and membership (feature `raft` +
  `tls`).** The library's vote, append and snapshot operations as typed
  RPCs over the cluster's mTLS channels; peer identity bound on both sides
  through a `PeerDirectory` of certificate fingerprints (an address is
  where a node is dialed, never who it is); size and deadline bounds on
  every call; members prepared with a store that refuses to apply until
  the group's verified snapshot seeds it, added as learners, promoted and
  removed through the library's joint procedure. Evidence: three voters
  over loopback mTLS — identity refusals, seeding by snapshot, leader
  isolation with revocation on the surviving quorum, member restart and
  voter replacement. See [raft hosting](docs/raft-hosting.md) and
  [admission under Raft](docs/raft-admission.md).

- **Foundation branch: Raft hosting hardening (Astra review of 331c18f).**
  Raw submission and committed replay are no longer reachable by product
  callers; exact retries advance the applied position in the same
  transaction; snapshots are immutable generations behind one pointer,
  verified on a probe copy (group, position, membership) with bounded
  streaming and receive identity; a refused swap keeps the old handle and
  watch channels move with a successful one. Admission on a hosted store is
  a lease granted by the host after a linearizable read, bounded under the
  election floor — see [admission under Raft](docs/raft-admission.md).

- **Foundation branch: Raft hosting, single-node stage (feature `raft`,
  `openraft = "=0.9.25"` with `storage-v2`).** Typed envelopes for
  proposals, replies, entries, votes, membership and the applied position;
  a redb log store with one write order and saved committed position; a
  state machine that applies committed commands through the store's replay
  paths with the applied position in the same transaction and closes the
  direct command paths; file snapshots checksummed by length and digest (integrity, not a signature), verified
  as a store of the group before an atomic swap; an in-process host with
  proposal admission (holder for Begin, binding for ConfirmReady). Evidence
  is single-node: restart in place, committed-but-unapplied replay,
  snapshot install into a fresh replica. See
  [raft hosting](docs/raft-hosting.md). Next: tonic transport, membership,
  three-voter fault scenarios.

- **Foundation branch: `fault-injection` feature.** Out-of-crate crash
  harnesses (`tests/*.rs`, `--features fault-injection,net`) can arm one
  process exit (code 87) before or after the next transaction commit:
  `SourceAuthorityStore::arm_exit_fault`, `AccessControlledCatalog::arm_bind_exit_fault`,
  `PreparedManagedCatalog::arm_activate_exit_fault`. Never on in a serving
  binary.

- **Foundation branch: the committed map feed (implemented).**
  `published_map` produces a `PublishedMap` from committed rows in one read
  (routes, codes, tree, replicas, nodes, owners with their phase and write
  epoch, canonical digest) at the applied control revision;
  `subscribe_applied` wakes consumers only when a commit moved the revision;
  `MapConsumer::offer` ignores older frames, refuses same-revision
  different-content and generation-conflicting frames by name, and swaps
  atomically otherwise. Reopen reproduces the map byte for byte. See
  [map feed](docs/map-feed.md). Open: transport and relay wiring.

- **Foundation branch: writable managed activation under the committed
  fence (implemented).** `ActivateSourceOwner` moves a READY owner to ACTIVE
  and commits the write epoch (the ownership generation); the owner persists
  it as catalog format 10 through `PreparedManagedCatalog::activate`, and
  `ActiveManagedCatalog::accept` admits every write through
  `SourceAdmission::admit_write` — current permission plus the owner ACTIVE
  under exactly that epoch, held through the source commit. READY alone
  writes nothing on either side; the closed adapters refuse the activated
  file; process exit on either side of the source activation recovers by
  format. No deactivation or replacement exists yet, so lease expiry can
  activate nothing. See [owner admission](docs/source-owner-admission.md).

- **Foundation branch: capacity observations as committed state
  (implemented).** Store format 3 keeps the planner configuration, reporter
  incarnations and observations as rows of the source authority; configure
  is a retained control command, observation transitions (register, report,
  expire) advance the observation epoch and are idempotent by content, and
  `planner_input` transcribes one read of committed rows into Kimi's
  `TierSnapshotInput` with `TierSnapshot::validated` as the only validator.
  Reopen and crash recovery reproduce identical planner inputs and plans;
  policy and tier changes move the plan digest. Node residency is copied
  exactly at install. See
  [capacity observations](docs/capacity-observations.md).

- **Foundation branch: owner admission and readiness (implemented).** The
  source authority store is an `Authorizer` over its committed policy with one
  ordered revision history; a `SourceAdmission` is the single acquisition an
  owner-side commit holds, and every control command waits for admitted work
  to drain. `PreparedSourceOwnerPhase::READY` records the verified managed
  binding; it is reachable only through the adapter holding that binding,
  retryable, terminal for the generation, and recovered across process exit
  on either side of the commit. See
  [owner admission](docs/source-owner-admission.md). Open: writable
  activation and the committed map feed, replacement of a READY owner, Raft.

- **Foundation branch: one bounded control install (implemented).** Store
  format 3 holds a collection's topology, history, nodes, replicas, pending
  actions, completed ids and configuration as rows of the source authority,
  written by one `ControlInstallCommand` in one transaction: actor-scoped,
  retryable by command id in the shared namespace, a stale install and a
  second install of a resource recorded as refusals. Node leases are
  observations and pending actions stay unreconciled; the placement tree,
  derived declaration, geometry and planner policy are explicit. Under Raft
  it is `RaftHost::propose_install`. Recovery recomputes every count.
  `control_snapshot` is the immutable committed view for observation and
  planning. This replaced the legacy retire/checkpoint/chunked-import path,
  which had no clients. See [control state](docs/control-state.md).

- **Foundation branch: exclusive control-store ownership.** The JSON authority
  keeps one persistent file lock across state replacements and every service
  clone. Recovery requires closing all prior holders; private temporary files
  cannot truncate an existing path. See [control ownership](docs/cluster-control.md#exclusive-file-ownership)
  and the [authority convergence boundary](docs/raft-control-design.md#single-authority-convergence-boundary-2026-09-08).
  The [capacity-tier review](docs/capacity-tiers-review.md) records the contract
  corrections required before planner implementation, including the remaining
  fixture and aggregation issues in main's `3456c20` amendment.
  Validation: 730 library tests, 150 integration targets, embedded/mobile and
  unchanged-wire checks passed within the 8 GiB cap, with no swap or OOM.

- **Foundation branch: closed managed-source storage.** An existing controlled
  catalog can bind to an exact committed owner preparation while preserving
  history and actor-scoped retries. Managed reopen stays closed and legacy
  writers refuse it. See [managed source binding](docs/managed-source-binding.md)
  for the durable boundary and remaining readiness/admission work. Validation:
  720 library tests, 150 integration targets, embedded/mobile and wire checks;
  lost-response recovery and metadata-budget refusals are covered.

- **Foundation branch: transactional source-owner preparation.** A separate
  protobuf-defined control store commits owner/workflow state, current policy
  and actor-scoped retry decisions atomically. Preparation and cancellation
  preserve source history and phone residency without activating a writer.
  See [source authority storage](docs/source-authority-storage.md) for the
  contract, full-suite validation and remaining managed-owner/Raft integration.

- **Foundation branch: control-state failure boundaries.** Ambiguous state-file
  publication closes the shared control authority until an explicit existing-file
  reopen. Collection binding and reconciliation keep failed candidate changes
  out of shared memory. Six fault/recovery regressions, the full 150-target
  integration gate and five mobile compilation targets pass under the 8 GiB,
  swap-disabled scope. See [control recovery](docs/cluster-control.md#persistence-failures-and-recovery)
  for the single-authority scope and remaining managed-owner work.

- **Foundation branch: receiving-side logical source writes.** The programmatic
  `DocumentWriteService` adapter authenticates each caller and pins local Ingest
  permission through the catalog transaction. Version-2 requests bind the exact
  source history; actor-scoped retries recover the original durable receipt.
  Blocking work retains its byte and execution permits after RPC cancellation.
  The full local gate passed 688 library tests, 150 integration targets and all
  five mobile compilation checks under an 8 GiB, swap-disabled memory cap.
  This adapter serves explicitly provisioned local catalogs; runtime routing,
  managed owner activation and remote authority enforcement remain integration
  work. See [network source acceptance](docs/network-ingest-authorization.md).

- **Foundation branch: policy publication and completed revocation.** Local
  permission pins retain an admitted policy epoch through synchronous commit.
  Replacement publishes new grants, then drains old admissions
  before returning success; new checks remain available during that drain.
  Concurrent replacements cannot skip an unfinished drain. The full local gate
  at `d0e623fc` passed 1,600 reported Rust tests, nine comparator tests and all
  five mobile checks, with zero swap/OOM in an 8 GiB scope. See
  [source access](docs/source-access.md#policy-admission-validation).

- **Foundation branch: validated main reconciliation.** Checkpoint `12ba5433`
  incorporates main `9c7f0d9`, including WAL-free partitioned compaction and the
  Boolean empty-MUST short circuit. The combined local gate passed 1,592
  reported Rust tests across the library, 149 integration targets, embedded
  package and IVF adapter, plus nine comparator tests and five mobile checks.
  All 648 input hashes remained unchanged; the 8 GiB scope had zero swap/OOM.
  See [protobuf wire semantics](docs/protobuf-wire-semantics.md).

- **Foundation branch: measured proto2/proto3 wire boundaries.** The 26-case
  fixture records strict UTF-8 and 64-bit varint boundaries against pinned C++
  and upb observations. Empty mapped secondary text retains extraction presence
  and source bytes but is omitted from the secondary analyzer input. The full
  gate at `e9854f3` passed 1,582 reported Rust tests, nine comparator tests and
  all five mobile compilation checks, with zero swap/OOM in an 8 GiB scope.
  See [protobuf wire semantics](docs/protobuf-wire-semantics.md) and the
  [fixture contract](tests/fixtures/protobuf-semantics/README.md).

- **Foundation branch: actor-scoped retry ownership.**
  Controlled source acceptance keys receipts by the pinned authenticated principal
  and operation ID. Format 8 retains legacy decisions until explicit Admin
  attribution completes; migration preserves original receipts and lifecycle
  fences. Checkpoints include both retry namespaces. See
  [source access and migration](docs/source-access.md#actor-scoped-retry-ownership).

- **Foundation branch: protobuf wire-type compatibility.** A known field number
  with an incompatible wire type is treated as unknown before changing presence
  or oneof state. Framing and required-field checks remain strict. The reference
  fixtures explicitly distinguish C++ and Python upb map-entry behavior; original
  source bytes survive mapped ingest and flush unchanged. See
  [wire semantics and compatibility](docs/protobuf-wire-semantics.md).

- **2026-09-07 — Embedded collection authorization binding.** Named local
  shards now register their actual collection in the authorized facade and
  coordinator. Default requests resolve to that name before authorization;
  an unrelated unnamed-collection grant cannot read the shard. Startup rejects
  mixed or invalid collection names, including without a document catalog.
  Four regressions failed against the prior runtime and pass with the fix;
  the focused embedded target passes all eight tests. See
  [authenticated delegation](docs/embedded-mobile.md#authenticated-delegation).

- **Foundation branch: access-controlled local source catalogs.**
  Source history has an immutable persisted workspace/collection binding.
  Ingest and administration require separate permissions held through each
  synchronous commit; policy replacement serializes with admitted operations.
  Ordinary opening cannot bypass the controlled API. New Unix source files
  request private `0600` permissions, with a permissive-umask regression test.
  Checkpoint `7be8a3a`
  passed 1,546 tests, all five mobile checks and wire compatibility validation.
  See [source access](docs/source-access.md) for controlled formats and remaining ownership
  and routing integration.

- **Foundation branch: durable admission closure before source retirement.**
  `begin_retirement` atomically captures the accepted watermark and persists
  closure before pending index work drains. New acceptance and preparations
  refuse, while existing source and maintenance intents remain recoverable.
  Restart preserves closure; sealing retains the original begin decision for
  exact retries. Formats 5 and 6 prevent older readers from dropping that
  state. This is a trusted local primitive; distributed owner activation and
  current-policy integration remain separate. See
  [source/index backup](docs/source-index-backup.md).
- **Foundation branch: reconciled source authority and checked transplant build budgets.**
  Checkpoint `21c21a1` reconciles main `16305a3` through `537efd1`. Transplant
  build-memory arithmetic refuses overflow; planning estimates describe the
  requested work, while the hard process/cgroup limit remains the operational
  memory boundary. Local retirement and verified staging do not activate a
  replacement writer. The [source authority activation
  contract](docs/source-authority-activation.md) remains proposed only.
- **Foundation branch: durable source retirement.** A trusted local owner can
  seal a source history at an exact accepted sequence after resolving every
  pending publication and maintenance decision. The terminal seal survives
  restart, backup and restore staging; every source/index write transaction
  checks it after acquiring the database writer. Format 4 prevents older source
  writers from reopening a sealed catalog. Historical reads and backups remain
  available. This retires one local store; replacement authority activation is
  still separate. See [source/index backup](docs/source-index-backup.md).
- **Foundation branch: verified private restore staging.** A trusted local owner
  supplies an incoming bundle root, a new private destination, explicit budgets
  and the expected digest, collection and source history. Staging copies only
  the manifest's named files through descriptor-relative no-follow reads,
  verifies the complete source/journal history and physical segment payloads,
  and retains a read-only source handle and lock. Its completion marker records
  verification, not serving activation; authority cutover, rollback, current
  permissions, single-writer fencing and mobile locality remain unfinished. See
  [source/index backup](docs/source-index-backup.md).
- **Foundation branch: source-history audit before backup.** Bundle creation
  checks older accepted versions, content-addressed blobs, document heads and
  immutable retry receipts. A temporary disk index proves receipt uniqueness
  in bounded batches. Full publication and compaction chains are checked in
  epoch order against accepted history. Missing older versions or decisions
  fail before a completion manifest can be written. See
  [source/index backup](docs/source-index-backup.md).
- **Foundation branch: coherent source/index backup capture.** The local owner
  pins all journal-matching index artifacts with one source read transaction,
  then writes a bounded, checksummed bundle with its protobuf completion
  manifest last. Captures survive compaction retiring the original paths and
  retain unpublished source backlog. Verified private restore staging is
  implemented; authority activation remains separate work. See
  [source/index backup](docs/source-index-backup.md).
- **Foundation branch: pinned source-catalog checkpoints.** A bounded copy
  preserves accepted history, exact retry records and all index journal anchors
  from one read transaction while acceptance continues. Pending decisions,
  detached source anchors and unknown tables refuse capture. This supplies the
  source half used by coherent bundle capture; restore verification and
  activation are covered by the newer entries above. See
  [source/index backup](docs/source-index-backup.md).
- **Foundation branch: public identity through source-owned compaction.**
  A 19-shape query matrix covers unary and streamed results before and after
  real physical row renumbering, including hybrid strategies, collapse and
  sorting. Document visibility, identity disclosure and field-use restrictions
  survive the rewrite with unchanged logical identity/score pairs. The public
  identity resolver was already implemented; stale contract comments are now
  corrected. See [query result identity](docs/query-result-identity.md).
- **Foundation branch: bounded source-owned compaction.** The owner rebuilds
  live rows in bounded batches, preserves stored analysis and typed/source
  semantics, merges compatible segments, and publishes through the maintenance
  journal. The embedded Rust operation owns private files through awaiter
  cancellation. WAL compaction remains separate. See
  [source-index maintenance](docs/source-index-maintenance.md).
- **Foundation branch: journaled source-owned cutover.** The local owner can
  publish rebuilt immutable layouts, activate every serving component together,
  and recover interrupted manifest/activation windows. Copying and preservation
  verification run before mutation fences; stale builds refuse. Tests cover
  physical renumbering, grants, read claims/cursors and later source writes.
  Bounded rebuilding and the embedded operation are covered above; the
  WAL compactor stays gated. See [source-index maintenance](docs/source-index-maintenance.md).
- **Foundation branch: durable maintenance decisions.** A format-2 source
  journal records physical maintenance separately from accepted versions,
  preserving source decisions and retry receipts. Explicit migration refuses
  pending source publications; manifest recovery distinguishes commit, abort
  and unresolved divergence. The owner computes row-preservation proofs and
  checks pruning summaries. The local cutover is covered by the newer entry above. See
  [source-index maintenance](docs/source-index-maintenance.md).
- **Foundation branch: persistent generation declarations.** Source publication
  writes a format-4 catalog retaining all column tables, field capabilities,
  analyzer fingerprints, derived declarations and vector construction state.
  Reopen preserves those semantics with no segments; the rewrite proof now
  verifies final-segment reclamation. Source-owned rebuilding, journal and
  cutover are covered by newer entries above. See
  [source-index maintenance](docs/source-index-maintenance.md).
- **Foundation branch: source rewrite preservation check.** A bounded row-digest
  comparison detects changed identities, source bytes, typed columns, vectors
  and analyzed postings across segment reorderings and tombstone reclamation.
  It uses a disk-backed identity table and no whole-field transpose. This is
  comparison groundwork; [source-aware maintenance](docs/source-index-maintenance.md)
  now has its builder, journal, cutover and generation declarations covered
  by the newer entries above.
- **Foundation branch: persistent source ownership.** Source activation now
  records its history, logical index and collection in a format-3 segment
  manifest, including empty/deleted sources. Reopen and mutation boundaries
  enforce that owner; legacy compaction, index-only snapshots and arbitrary
  local view replacement refuse. Source-aware maintenance and coherent backups
  remain unfinished. See [local source activation](docs/document-writes.md#local-source-activation).
- **Foundation branch: accepted-source activation.** The trusted Rust owner can
  publish a complete candidate through the node's serving-state fence, including
  zero-row sources and deletions. Reopen joins source-journal recovery to the
  active read version; embedded search uses the same path. Configured WAL targets
  refuse even after their writer has failed. Collection-wide searchable receipts
  remain pending; persistent source ownership is described in the newer entry above.
  See [local source activation](docs/document-writes.md#local-source-activation).
- **Foundation branch: durable source projection decisions.** An ordered
  protobuf journal binds private candidates to exact accepted versions and
  validated before/after segment manifests. Recovery distinguishes a committed
  artifact transaction from an aborted preparation and refuses unrelated or
  uncertain manifests. Original retry receipts remain unchanged. Serving-state
  activation is described above; collection-wide searchable receipts still require lifecycle integration.
  See [projection decisions](docs/document-writes.md#durable-projection-decisions).
- **Foundation branch: accepted-source candidate staging.** A protobuf request
  builds private analyzed segments from an exact catalog version using the
  target's ingest pipeline, derived columns and provider calibration. Complete
  candidates retain source bytes and document/chunk identity; failures leave
  the target unchanged. This introduces no searchable receipt or network RPC.
  See [private candidates](docs/document-writes.md#private-analyzed-candidates).
- **Foundation branch: coherent segment activation.** A trusted local node
  transaction prepares both search indexes, exact vectors and tombstones before
  publishing its manifest, then activates them under one read-version fence.
  Uncertain publication blocks flush, seal and snapshot copying until recovery.
  Accepted-source certification and document publication receipts remain pending.
  See [runtime publication](docs/document-writes.md#runtime-publication-constraints).
- **Foundation branch: segment-owned exact-vector reads.** Startup, compaction
  and snapshot install share sealed FP32 mappings, preserve document-only gaps,
  and incorporate catalog tombstones. Segmented flushes no longer rewrite a
  whole-shard FP32 sidecar. See [exact-vector storage](docs/exact-vector-storage.md).
- **Foundation branch: exact-vector append views.** Persisted FP32 rows stay
  mapped while new rows spill separately. Short reads refuse scoring and
  reconstruction; finalized builders cannot mutate published images.
  See [exact-vector storage](docs/exact-vector-storage.md).
- **Foundation branch: exact document-key lookup.** Identified source archives
  now persist a validated reverse index, and held segment snapshots resolve
  complete live row sets under an explicit budget. Compaction rebuilds the
  lookup at the new row positions. See [exact key lookup](docs/protobuf-source-storage.md#exact-key-lookup).
- **Foundation branch: atomic row updates.** The segment catalog can append
  replacement segments and retire old rows with one epoch-checked manifest swap,
  including retirement-only updates. Bitmap changes preserve pinned views and
  reuse open text/vector images. See [atomic row updates](docs/immutable-segments.md#atomic-row-updates-foundation-branch).
- **Foundation branch: complete projection preparation.** A trusted local
  reader prepares one exact accepted version as a bounded protobuf batch with
  catalog-owned row identities. Empty projections and tombstones remain explicit;
  preparation publishes no rows. See [document preparation](docs/document-writes.md#complete-projection-preparation).
- **Foundation branch: catalog history identity.** Source-history pages and
  acceptance receipts carry a persistent catalog identity. Resumed reads and
  version-2 writes reject another history before advancing or mutating state.
  Catalog migration preserves source and retry records; mobile calls retain
  the distinct refusal codes. See [document writes](docs/document-writes.md).
- **Foundation branch: immutable publication recovery.** Held segment views
  keep their epochs through compaction. A manifest sync failure retains files
  needed for recovery and blocks a different publication until resolution.
  Exact-content append retries reaffirm durability without duplicating rows.
  See [publication recovery](docs/immutable-segments.md#publication-recovery-foundation-branch).
- **2026-09-06 — Descriptor-driven scalar map projections.** Explicit protobuf
  map projections now use map-facet or map-numeric columns. All protobuf key
  types, default entries, duplicate-key resolution and enum openness retain
  their semantics through extraction. Schema reports name map queries and
  key/value inputs; persisted bindings and compaction preserve the policy and
  original source. Exact numeric integer maps and message-valued maps remain
  unfinished. See [map projection](docs/map-projection.md).
- **2026-09-06 — Empty map keys and count context.** Ordinary map ingestion
  accepts literal empty keys. Explicit map range inputs and presence-bearing
  count responses prevent scalar/map confusion through nested relays. Explicit
  WAL rebuild, image reopen, compaction, projections and map aggregates retain
  empty values and numeric zero. The subsequent scalar map projection increment
  connects this path to protobuf descriptors; exact numeric integer maps remain
  unfinished. See [map counts](docs/map-columns.md#explicit-map-counts-and-ingestion-2026-09-06).
- **2026-09-06 — Explicit map score input.** Score-stage operations now have
  a protobuf oneof with an explicit map-key input, including the empty key.
  Scoring, bounds, fetched signals and explanations retain that key through
  relays. Legacy wire bytes stay identical; Rust callers use the generated
  operation oneof. See [score input](docs/score-functions.md#explicit-map-input-2026-09-06).
- **2026-09-06 — Map string filters keep their key context.** Empty-key
  ordering and prefixes no longer read a same-named plain column. Explicit
  protobuf filter variants preserve map context through node and relay queries,
  placement and field-use checks. The subsequent count contract enables empty-key
  ingestion. See [map selectors](docs/map-columns.md#explicit-map-string-selectors-2026-09-06).
- **2026-09-06 — Empty map values preserve presence.** A present empty string
  now survives ordinary protobuf ingestion, query projections, facet counts
  and storage rewrites. Missing keys remain absent. This uses the existing
  storage format; descriptor-driven map projection remains unfinished. The later
  selector/count increments enable empty keys. See [map semantics](docs/map-columns.md#empty-string-values-2026-09-06).
- **2026-09-06 — Explicit protobuf index definitions.** Plan and bind an
  occurrence-specific policy using field-number paths, concrete column kinds,
  names, roles and dimensions. Unlisted fields stay source-only; descriptor hints
  do not add projections. Canonical policy survives storage, WAL, snapshots,
  replication and rebuild; new format gates prevent older readers from silently
  dropping it. Replica retries flush already-applied mutations before advancing
  their durable cursor and refuse volatile-only acknowledgment.
  See [index definitions](docs/index-definition.md).
- **2026-09-06 — Identity on streamed revisions.** Provisional and final
  revisions carry imported identities under the admitted version and authority
  view, with explicit resolved/withheld states and a versioned, wire-reproducible
  fingerprint. Identity reads and lexical collectors cancel with the operation.
  See [streamed query identity](docs/query-stream-identity.md).
- **2026-09-06 — Identity on final query results.** Public Query and terminal
  QueryStream responses resolve imported identities for all result adapters and
  collapse inner hits under the selection's version and authority view. Relays
  preserve explicit identity/absence records; older peers refuse. No stored
  format change. See [query result identity](docs/query-result-identity.md).
- **2026-09-06 — Document-authorized Query and QueryStream.** Private in-process
  shards now accept mandatory document views with optional field grants. Tests
  cover provisional membership, rich final answers, paging and policy changes
  after provisional results. Remote restricted queries still refuse. See
  [Document-authorized queries](docs/document-query-authorization.md).
- **2026-09-06 — Field-authorization integration with current main.** The
  integration preserves main's segment replay and bounded split builds while
  adding scoped query admission, read receipts, dense evidence disclosure and
  structured restricted errors. It also incorporates the refreshed lockfiles
  and CI prerequisites, plus the replica-bootstrap test fix through `5ded652`.
  See the current integration validation
  in [Main reconciliation](docs/main-reconciliation-2026-09.md).
- **2026-09-06 — Restricted search error disclosure.** Collection-boundary errors
  with field or document restrictions carry safe messages and a protobuf
  disclosure decision; stream failures cannot carry results or emit later hits.
  Policy changes have a machine-readable reason. Authority errors before a grant
  exists are also sanitized. See [Search error disclosure](docs/error-disclosure.md).
- **2026-09-06 — Query execution disclosure and evidence scope.** The shared
  executor explicitly marks withheld physical metadata under document grants.
  Dense outcomes identify corpus versus selectivity-band benchmark evidence;
  neither promises recall for every authority view. Public document Query
  admission remains gated. See [Query execution disclosure](docs/query-disclosure.md).
- **2026-09-06 — Document-aware dense policy selection.** AUTO qualifies its
  measured point using admitted vector rows, including the mandatory document
  view when the caller supplies no filter. Document-only rows do not inflate
  selectivity, and membership reads validate one physical read set. Public
  document Query disclosure remains under audit. See
  [Query execution disclosure](docs/query-disclosure.md).
- **2026-09-06 — Scoped decomposed selection and lexical rescores.** The first
  lexical pass now applies the mandatory document view, preserving visible rank
  provenance. BM25 candidate rescores enforce that view before scoring and carry
  physical/view receipts through relays; cascade and boosts share the same
  validator. See [hybrid read views](docs/hybrid-read-views.md).

- **2026-09-06 — Hybrid read bindings.** Raw hybrid legs and local two-level
  fusion carry the requested indexed vector field, authority view and full
  physical claim, with receipts checked across every shard. Relays compose the
  raw-leg receipts, including empty children. This closes the field-granted
  composite-query binding gap. See [hybrid read views](docs/hybrid-read-views.md).

- **Query field grants (2026-09-06, feature branch).** Private-shard Query and
  QueryStream admit all requested field inputs before reads and redact automatic
  stored-value scorer details and raw identities from representatives and inner
  hits. Explicit details require disclosure grants; cursors and streams retain
  authority checks. Document-view and network query gates remain. See
  [field grants](docs/field-grants.md).

- **Main reconciliation (2026-09-06, feature branch).** Main through `5fdedf3`
  is integrated with physical read receipts, authority views and durable field
  bindings on the new relay and Boolean routes. Named vector scans use an
  all-node admission barrier. The QuantileCounts tag collision requires rebuilding
  older feature clients. Server and embedded tests and five mobile compile
  targets pass; see the
  [reconciliation and handoff](docs/main-reconciliation-2026-09.md).

- **Scoped vector scans (2026-09-06, feature branch).** Classic, coalesced,
  collapsed and streaming node scans can acknowledge a durable field, authority
  view and physical version before emitting data. Parent-map caching now checks
  generation identity across build, publication and scan locks. Public Query
  integration remains open. See [vector scan views](docs/vector-scan-views.md).

- **Field-aware vector reads (2026-09-06, feature branch).** Membership and
  native/FP32 candidate scoring resolve exact vector names from durable bindings,
  apply authority views and validate physical read receipts, including empty
  results. Private execution enforces field Use; restricted public Query remains
  gated. See [vector read boundaries](docs/vector-field-reads.md).

- **Empty generation bindings (2026-09-06, feature branch).** Flush preserves
  protobuf mapping identity before the first row, with WAL on or off. Empty
  snapshots and full-deletion compaction retain binding and provider state;
  export rechecks publication under its seal and state locks. See
  [publication, recovery and compatibility](docs/empty-generation-binding.md).

- **Stored vector bindings (2026-09-06, feature branch).** Mapped vector identity
  now travels with index images, WAL replay, compaction and replica catch-up,
  with exact receiver acknowledgement and old-reader version gates. Binding
  cannot relabel a populated unbound shard or silently upgrade legacy metadata.
  See [storage and remaining generation/query work](docs/vector-binding-storage.md).
- **Vector field identity (2026-09-06, feature branch).** Indexing plans expose
  a typed vector binding with its indexed name, source path, dimension and plan
  fingerprint. Planning and mapped bind refuse names shared with other planes.
  See [vector field binding](docs/vector-field-binding.md).
- **Embedding binding (#392).** `MappedBind.vector_embedding` is required and
  states the model id, dimension, similarity and normalization of the vector
  field. The shard stores it in its durable binding and refuses another
  embedding, a vector of another dimension, a non-unit vector under
  `normalize`, and any stored binding that carries none. See
  [the embedding](docs/vector-field-binding.md#the-embedding).

- **Scoped lineage reads (2026-09-06, feature branch).** Candidate parent/group
  resolution applies document views and admitted physical versions. Collapse
  requests only its chosen key, with independent field use/disclosure checks.
  Clustered parent resolution retains batching through the same validator.
  See [lineage reads](docs/lineage-reads.md).

- **Scoped browse and aggregation (2026-09-06, feature branch).** Private
  Aggregate enforces document and field grants through percentile selection and
  final disclosure. Browse and aggregate reads share Query's physical-version
  guard; every percentile round requires the initial admitted shard version.
  Restricted public Query remains gated. See [scoped folds](docs/scoped-folds.md).

- **Document-scoped membership (2026-09-06, feature branch).** Boolean filter,
  lexical and vector bitmaps apply the mandatory document view before leaving
  the node. Coordinators verify the view and read version before planning;
  vector-only rows cannot satisfy a document grant. Restricted public queries
  remain gated. See [membership visibility](docs/membership-visibility.md).

- **Query read versions (2026-09-06, feature branch).** Public unary and streamed
  queries capture shard versions before execution, use them for candidate value
  reads and verify them before the final result. Queries pin their admitted
  replica; cursor format 2 rejects changes even with identical boundary scores.
  See [query read versions](docs/query-read-versions.md).

- **Candidate value-read guards (2026-09-06, feature branch).** Stored-value
  fetches apply a planner-owned document view under the read lock and can require
  the selection's shard versions. Coordinators validate response versions and
  field inputs. Restricted public query authorization remains in progress. See
  [candidate value reads](docs/candidate-fetch.md).

- **Private-shard field grants (2026-09-06, feature branch).** Policy format 3
  separates using a field from disclosing its values. BM25, autocomplete and
  did-you-mean check field inputs before execution, redact automatic details
  explicitly, and validate current authority before returning results. Raw
  document keys have an independent disclosure flag. See [field grants](docs/field-grants.md).

- **Document-scoped dictionaries (2026-09-06, feature branch).** Autocomplete,
  did-you-mean and BM25 prefix expansion use only live authorized documents.
  Hidden vocabulary does not consume visible expansion limits; nodes echo the
  applied view before coordinators merge terms. See
  [document grants](docs/document-grants.md#permission-scoped-dictionaries-2026-09-06).

- **Private-shard document grants (2026-09-06, feature branch).** Policy format 2
  binds a mandatory document view to public BM25 execution over private local
  shards, including scoped statistics, cache reuse and disclosure. Unsupported
  routes and network-backed deployments refuse restricted
  decisions. The mobile library exposes an authenticated facade; field grants
  and broader retrieval/delegation remain unfinished. See
  [document grants](docs/document-grants.md).

- **Statistics lifetime fencing (2026-09-06, feature branch).** Statistics and
  lexical membership now identify the node lifetime as well as its mutation
  count. Cache reuse, relay translation, and all lexical scoring routes carry
  that complete claim, including the single retry. Same-address replacements
  refetch; repeated changes refuse. Older responses lacking lifetime identity
  refuse. Upgrade the whole coordinator/node/relay tree together; stored indexes
  are unchanged. See [statistics lifetimes](docs/statistics-lifetimes.md).

- **Visibility-scoped term statistics (2026-09-06, feature branch).** Nodes
  compute corpus counts, lengths and term frequencies for a typed document
  view; relays verify the view fingerprint, and caches separate views. Tests
  compare a restricted corpus through storage lifecycle and relay levels.
  Public document grants remain unfinished. See
  [document visibility](docs/document-visibility.md).

- **Diagnostics authorization (2026-09-05, feature branch).** All six
  coordinator diagnostics routes require admin grants for every served
  collection in addition to the operator flag. Responses and metrics streams
  recheck policy revisions; revocation wakes idle streams and releases their
  producer. Existing operators need explicit grants before upgrading. See
  [diagnostics](docs/diagnostics.md).

- **Bound query cursors (2026-09-05, feature branch).** Unary and streamed
  `Query` now sign protobuf cursor envelopes and bind them to the resolved
  collection, principal/workspace/policy revision, query and routing generation.
  Context changes and tampering refuse before execution. Old paging tokens need
  a fresh first page; indexes need no rebuild. See [paging](docs/query-api.md#paging).

- **Query analyzer identity (2026-09-05, feature branch).** Flat BM25,
  hybrid legs, candidate rescoring, lexical membership and lexical sorting now
  carry the originating analyzer fingerprint. Explicit mapped fields require a
  matching nonzero identity, including before the first indexed row; fused
  fields enforce their own specifications. The coordinator preserves identity
  through boosts, Boolean planning and relays. Legacy zero identities remain
  unknown. See [query analysis](docs/descriptor-mappings.md#query-analysis-identity-2026-09-05-feature-branch).

- **Explicit mapped text analysis (2026-09-05, feature branch).**
  `MappedBind.field_analysis` is required and supplies specifications for every
  projected TEXT path, including native nested/wrapped non-body fields; the
  body-only `MappedBind.analysis` is retired. The full resolved
  contract and digest persist across empty-stream restart, sealing, compaction,
  resharding and replication. Absent fields retain their analysis fingerprints.
  Bindings use BM25 kind 12 and WAL format 4; a stored binding without an
  analysis contract remains readable but matches no bind. See [mapped analysis](docs/descriptor-mappings.md#explicit-mapped-analysis-2026-09-05-feature-branch).

- **Scalar wrapper projection (2026-09-05, feature branch).** Standard scalar
  wrappers project at their declared field paths and retain message presence.
  Type/name/identity hints apply to the containing field; unusable ID projections
  refuse during planning. Empty string facets are present values. Schema report
  version 2 identifies wrapper and Timestamp inputs separately from queryable
  values. Wrapper bindings need new plans and rebuilt columns. Native mapped
  non-body analysis uses the explicit field configuration described above.
  See [scalar wrappers](docs/descriptor-mappings.md#scalar-wrappers-2026-09-05-feature-branch).

- **Timestamp semantics (2026-09-05, feature branch).** DATE plans verify the
  descriptor components instead of trusting a well-known type name. Mapped and
  direct ingest reject instants outside protobuf's domain; valid values retain
  presence and the existing microsecond projection. Source-only inspection
  remains available. See [descriptor mappings](docs/descriptor-mappings.md#timestamp-projection-validation-2026-09-05-feature-branch).

- **Typed column statistics (2026-09-05, feature branch).** Signed and unsigned
  columns now return exact extrema and 128-bit sums alongside the existing
  double summaries. Count plus the exact sum defines an exact rational mean.
  Nodes and roots validate typed summaries; mixed column families, malformed
  partials and count/sum overflow refuse. Use matching server/client builds.
  Stored formats are unchanged. See [column statistics](docs/facets.md#typed-integer-statistics-2026-09-05-feature-branch).

- **Unsigned score stages (2026-09-05, feature branch).** Score chains,
  explanations and stored-value signals now read u64 columns. Values and
  extrema convert to the same double arithmetic, preserving pruning bounds;
  absent values remain identity. Typed projections, filters and sorting retain
  integer distinctions that score arithmetic may round. No wire declaration or
  index format changes. See [unsigned scoring](docs/score-functions.md#unsigned-inputs-2026-09-05-feature-branch).

- **Exact range facets (2026-09-05, feature branch).** Typed signed, unsigned
  and double bounds compare against stored values without integer rounding.
  Range responses retain exact bounds; roots and nested relays verify each
  interval and refuse count overflow. Legacy double edges also compare against
  integers exactly. Index formats are unchanged; deploy matching server and
  client builds for typed edges. See [range facets](docs/range-facets.md).

- **Analyzer channel lifetime (2026-09-05, feature branch).** Sidecar channels
  are pooled within their creating Tokio runtime and released at shutdown.
  Replacing a client runtime no longer reuses a dead worker against a healthy
  sidecar. This fixes a deterministic reproduction of the transport error seen
  during test fixture ingest, without adding request replay. The manifest now
  requires Tokio 1.49; the locked version remains unchanged. See
  [connection lifetime](docs/native-analysis.md#sidecar-connection-lifetime).

- **Unsigned aggregation (2026-09-05, feature branch).** Exact uint counts,
  sums, extrema, distinct unions and percentiles now work over filtered,
  grouped and query-pool selections. Uint sums use u128 partials and refuse
  totals outside u64. Percentile ranks retain exact counts above 2^53; the
  console displays uint values without narrowing them. Statistical folds
  still require explicit double conversion. Index formats are unchanged.
  See [unsigned aggregates](docs/aggregations.md#11-unsigned-aggregates-2026-09-05-feature-branch).

- **Lexical projection type agreement (2026-09-05, feature branch).** BM25
  responses declare each projection's scalar type even when no hits match.
  Unary, streamed and nested relay merges refuse inconsistent types or malformed
  projected rows using the same validators as candidate-value fetches. Empty
  analysis still checks projection types. Use matching server builds; index
  formats are unchanged. See [CEL projections](docs/cel-values.md#4-query-time-projections).

- **Unsigned sort and collapse (2026-09-05, feature branch).** u64 columns and
  lineage IDs retain their full domain in sort results, cursor keys, collapse
  groups and inner hits. Shards advertise scalar types before merging sort or
  fetched projection values, including empty results. Incompatible types refuse.
  Sorted lexical queries now return their requested projections. Regenerate
  clients and use matching node/coordinator builds; index bytes are unchanged.
  See [sorting and collapse](docs/query-api.md#sorting).

- **Unsigned value expressions (2026-09-05, feature branch).** Projections and
  materialized U64 columns now retain uint values through checked arithmetic,
  comparisons and conditional expressions. `double()` converts explicitly;
  wrong target families refuse even when declared inputs are absent. Typed
  results survive mapped ingest, distributed fetch, reopen and compaction.
  Unsigned sorting, collapse and aggregation remain in progress.
  See [CEL values](docs/cel-values.md#unsigned-value-contract-2026-09-05-feature-branch).

- **Unsigned descriptor mappings (2026-09-05, feature branch).** All four
  protobuf unsigned encodings infer unsigned kinds and land in the u64 family.
  Binding checks the new fingerprint and column declarations. Planning refuses
  ambiguous column names across flattened paths and parent/chunk scopes.
  Unsigned value expressions and catalog identity publication remain in progress.
  See [the mapping contract](docs/descriptor-mappings.md#unsigned-numeric-mapping-2026-09-05-feature-branch).

- **Unsigned numeric filters (2026-09-05, feature branch).** CEL decimal and
  hexadecimal uint literals compile to typed protobuf bounds. Comparisons and
  presence tests retain the full u64 domain across heap, mapped and segmented
  shards, placement routing and pruning, with exact mixed numeric comparisons.
  Descriptor mapping and unsigned value expressions remain in progress.
  See [CEL filters](docs/cel-filters.md#numbers-compare-exactly-across-domains).

- **Unsigned numeric storage and ingest (2026-09-05, feature branch).** A
  distinct u64 column kind and protobuf ingest entries preserve the entire
  unsigned domain with explicit presence. Server, Rust and mobile configuration
  declare the same columns. WAL replay and compaction retain exact values;
  both compaction layouts preserve entirely absent column declarations.
  Unsigned mapping and query support remain in progress. See [integer storage](docs/range-facets.md) and the
  [foundation status](docs/search-foundations.md).

- **Landed 2026-09-06: a re-placement split replays from the segments.**
  The split re-analyzed each document's text through the sidecar, a
  re-ingest at 3,700 documents a second with the machine idle. With
  `--from-segments` the child build takes each document's analyzed
  fields from the source's sealed segments (the postings transposed
  per row, one field of one segment at a time), with its columns, text,
  vectors and identities, and the analyzer is not called; the sources
  must be flushed and share one analyzer and one table, refused by name
  otherwise. `--cut-column=year --cut-rows=<n>` cuts each child's spill
  by the year instead of the id hash, so the children come out
  partitioned with year-range summaries and need no compaction. The
  served answers equal the re-analyzing split's bit for bit
  (`tests/replay_from_segments.rs`). [Replay from segments](docs/replay-from-segments.md).

- **Landed 2026-09-06: the fetches and folds through a relay.** A relay
  now serves the follow-ups the public Query route sends its shards
  (`GetDocuments`, `ResolveParents`, `FetchValues`, routed by child slot
  range and answered in the caller's order; `BrowseShard`, the children's
  pages merged in sort order and cut to `k`) and the folds (`AggregateShard`,
  `QuantileCounts` with or without a Boolean plan, `BooleanQuery.aggregate`
  inside `EvaluateBoolean`), folding the children's partials in child order
  through the root's own fold and answering as one shard's partial. The
  read receipt on each is a relay token the relay translates back, the
  visibility fingerprint every child must echo, and the binding checks the
  other read routes apply. `HybridShard` keeps refusing, with the reason:
  two-level fusion is partition dependent by design. Bit for bit through
  one and two levels (`tests/relay.rs`). [Relay coordinators](docs/relay-coordinators.md).

- **Landed 2026-09-06: the read surface through a relay.** `SearchShard`
  (the cascade's gate and the unary vector search), `VectorRescore` and
  `ExactVectorRescore` (decomposed fusion, the FP32 rerank, a boolean
  group's dense clause), the three bitmap routes (filtered top-level
  queries and the recursive boolean planner), and the dictionaries
  (`ExpandTermPrefix`, `SuggestTerms`) forward through a relay
  coordinator, each with an equivalence test through one and two relay
  levels. A relay also serves `DiagnosticsService`, answering the root
  with its children's layouts merged into one. An id in no child's range
  is dropped on the rescore routes, as a node drops one outside its own
  range. Still refused: follow-up fetches by id, per-shard fusion, and
  aggregation. [Relay coordinators](docs/relay-coordinators.md).

- **Full-domain signed numeric columns (2026-09-05).** Integer presence now
  has its own bitmap, so `i64::MIN` survives ingest, materialization, querying,
  reopen and compaction. New files use kind 10; older readers refuse it.
  Existing I64 materialization bindings require a rebuild from original
  documents because the previous implementation could silently drop that value.
  See [integer storage](docs/range-facets.md).

- **Fleet rebuild guidance (2026-09-05).** The rebuild runbook now distinguishes
  the current v7 vector container and shared calibration from the abandoned
  per-block branch, and records staged generation and acceptance requirements.
  See [the rebuild contract](deploy/v7-rebuild/README.md#current-rebuild-contract-2026-09-05).

- **Full-range integer keywords (2026-09-05).** Explicit keyword mappings
  preserve exact decimal strings for every protobuf integer encoding, including
  `uint64` and `fixed64` above `i64::MAX`. Parent IDs preserve their integer
  bits. These remain string facets; full-width unsigned numeric columns are
  unfinished. See [schema reports](docs/schema-report.md).

- **Immutable identity metadata (2026-09-05, `feat/identity-snapshots-2026-09`).**
  Heap, spill, mapped and segmented stores can retain row bindings across
  appends, sealing and replacement without retaining original payloads or
  mapped files. Plain dense results now carry those identities through nested
  relays; see [dense identity](docs/dense-identity.md) for remaining routes. See
  [source storage](docs/protobuf-source-storage.md#immutable-identity-views).

- **Foundations checkpoint on main (2026-09-05).** The ProtoMolt Search
  namespace, source preservation, local document catalog and collection
  capabilities are reconciled with sorting, explain, partitioned compaction,
  diagnostics, the console and the reserved placement contract. See the
  [reconciliation instructions](docs/foundations-checkpoint-2026-09-05.md)
  before integrating either placement branch. Foundations remain in progress.

- **Lexical result identity (2026-09-05, `feat/search-foundations`).**
  BM25 search and rescoring return the imported document key, version and
  chunk ordinal from the scored shard state. Simple lexical `Query` and its
  streamed terminal response preserve those values through merging and paging.
  Compaction and reopening retain the same identities after row renumbering.
  Other selection routes and catalog-backed publication remain; see
  [document writes](docs/document-writes.md).

- **Search protocol namespace (2026-09-05, `feat/search-foundations`).**
  Search-owned public, node, storage, WAL and mobile protobuf contracts now
  use `ai.protomolt.search.*` under `proto/ai/protomolt/search/`. Regenerate
  clients: gRPC full method names and Search message Any URLs changed. See
  [migration](docs/pipestream-search-migration.md).

- **Compaction analysis lock (2026-09-05, `feat/search-foundations`).**
  Final tail analysis runs without the live shard's write lock. A commit
  reservation yields writers asynchronously while reads remain available;
  cutover checks the WAL generation and high watermark before installing.
  This removes an observed analysis
  and ingest lock stall. See [mutations](docs/mutations.md).

- **Independent schema description (2026-09-05, `feat/search-foundations`).**
  `DescribeSchema` inventories source-only protobuf graphs without requiring
  vector, body or ID roles. The public RPC requires collection administration;
  embedded Rust and Android/iOS bridges describe the same graph locally.
  The mobile bridge also exposes `PlanIndex` for local plan-to-ingest workflows.
  Both planning and inspection reject unsupported syntax before reflection,
  avoiding the descriptor library's panic on that input.
  Mapping and query support remain separate. See [schema reports](docs/schema-report.md).

- **Deletion order correctness (2026-09-05, `feat/search-foundations`).**
  Deleting or replacing a lower row no longer discards higher tombstones from
  the live bitmap. Regression coverage spans multiple bitmap words, retries,
  shared read snapshots, search/statistics/fetch and persisted reopening. See
  [mutations](docs/mutations.md).

- **Row identity storage (2026-09-05, `feat/search-foundations`).** Exact
  document keys, source versions and chunk ordinals can be retained with rows
  through images, WAL, compaction and resharding, and returned by node fetch.
  Archive metadata interns keys per source version. Legacy import still lacks
  version authority; atomic publication and identity on all search responses
  remain unfinished. See [original storage](docs/protobuf-source-storage.md).

- **Ordered accepted history (2026-09-05, `feat/search-foundations`).**
  Local projection consumers can page accepted source versions through Rust and
  mobile APIs using a fixed sequence fence and explicit byte budget. Catalog
  format 2 persists the ordered index with each acceptance and upgrades format 1
  transactionally. Searchable publication remains unfinished. See
  [document writes](docs/document-writes.md#ordered-source-history).

- **Logical source authority (2026-09-05, `feat/search-foundations`).**
  Embedded and mobile document acceptance now uses one collection-wide local
  transaction store for exact keys, conditional versions, original sources and
  persistent retry decisions. It retains zero-row sources and distinguishes
  durable from volatile acceptance. Search projection publication and server
  integration remain unfinished. See [document writes](docs/document-writes.md).

- **Schema report (2026-09-05, `feat/search-foundations`).** Successful
  `PlanIndex` responses enumerate the reachable protobuf graph, including
  skipped fields, recursive/map types and registered extensions. Exact paths
  distinguish preserved originals, projected values and query representations,
  with current value-domain restrictions. Valid v3 fingerprints are unchanged.
  See [schema reports](docs/schema-report.md).

- **ProtoMolt namespace alignment (2026-09-05).** Vendored descriptor
  exchange, validation and indexing hints now use `ai.protomolt.proto.*`,
  matching their owner. Search's package migration is recorded above.
  Old descriptor sets declaring the retired hint type require recompilation
  against ProtoMolt's current imports and a new mapped generation. See
  [descriptor mappings](docs/descriptor-mappings.md).

- **Source-preservation increment (2026-09-05, `feat/search-foundations`).**
  Row-bearing mapped ingest retains exact original protobuf and descriptor
  bytes through snapshots, replication, resharding and compaction. Image
  archives and the format-2 WAL intern sources across chunk rows; spill
  builders keep source payloads on disk. No source-fetch RPC was added.
  Zero-row logical documents and transactional write receipts remain
  outstanding. See [source storage](docs/protobuf-source-storage.md).

- **In progress after PRE_ASTRA: workspace capabilities.** Public search,
  ingest and admin operations require separate workspace/collection grants.
  Revisioned policies invalidate pending query streams and deny cached responses
  after revocation. Existing bearer files need explicit policies. Direct-node
  and document/field enforcement remain outstanding. See [Security](docs/security.md).

- **In progress after PRE_ASTRA: search foundations.** Descriptor validation,
  oneof and presence corrections, closed/open enum decoding, required-field
  validation and group projection. The v3 mapping fingerprint covers wire
  interpretation and reachable extensions. Existing v1/v2 mapped indexes
  require a source rebuild before v3 writes. The full protobuf-shape,
  authorization and durable-write work is tracked in
  [Search foundations](docs/search-foundations.md).

- **Landed 2026-09-06: a dense Boolean clause is the bitmap of the live
  vector rows.** The shard-side planner took a dense clause as the universe
  and cut the group to the vector prefix afterwards, so an optional dense
  clause dropped the documents without a vector, a dense MUST_NOT emptied
  the group, and a vectors-only shard's rows were outside the universe. The
  clause now resolves to the rows with a vector (the provider's row ranges,
  no scan) and takes part in MUST, SHOULD, and MUST_NOT under the one group
  rule; the universe is the shard's rows from either store
  (`tests/boolean_pushdown.rs`, the uneven fleet). [Boolean execution](docs/query-api.md).

- **Landed 2026-09-06: the boolean tree is evaluated on the shards.** The
  recursive planner fetched one membership bitmap per clause and held the
  match set as a coordinator id set: at 66 million members a filter clause
  took 50 GB and minutes and could take the coordinator down
  (`docs/benchmarks/fleet-placement-2026-09.md`). The coordinator now
  compiles the tree once and sends it to each consulted shard through
  `EvaluateBoolean`; a shard resolves the clauses over its bitmaps, applies
  the group rule on the words, scores the members for each scoring clause
  (one streaming pass per dense clause, the candidate walk per lexical
  clause), runs a root aggregate over its match set, and answers its best
  `depth` members; the coordinator merges ranked candidates and no
  membership crosses the wire. The root's MUST filter clauses prune shards
  by placement. A relay composes the route; a root aggregate through a
  relay is refused by name. `selection_k` names the pool a scorer or a
  boost reorders. Answers are identical to the AND-composite shapes
  (`tests/boolean_pushdown.rs`, `tests/relay.rs`). [Boolean execution](docs/query-api.md).

- **Landed 2026-09-05: the boolean group's survivors are scored in one call,
  and implied clauses are dropped per shard.** The BM25 candidate scorer
  searched its growing result list on every match, quadratic in the
  candidates of one call, which is why a boolean group sent its survivors to
  the shards in `max_k` pieces; it now lands each match in its candidate's
  slot, the coordinator sends a shard's survivors in `signal_batch` ids per
  call (its own knob, no longer `max_k`), and a dense clause's
  membership is the universe rather than a fetched list of every id. The
  keyword-gated dense cases over 2,000,000 rows drop accordingly
  (`docs/benchmarks/partition-pruning-2026-09.md`, the dated section). Under a placement tree a
  consulted shard is sent the request filter without the clauses its leaf
  implies, one bitmap less per implied clause, with the known handshake
  mapped back. Answers are identical either way (`tests/boolean_masked.rs`,
  `tests/placement.rs`). [Boolean execution](docs/query-api.md),
  [Placement trees](docs/placement.md).

- **Landed 2026-09-05: dense identity on product-owned nodes.** Classic and
  coalesced top-k capture source identity with their scored snapshot. Streaming
  top-k resolves only winners through a bounded exchange on the same stream,
  preserving identities across row reuse without holding shard locks. Dense
  `Query` and its terminal stream carry those identities. Nodes/relays must
  support the opt-in handshake for the new coordinator path; remote-provider
  and remaining query-shape integration are still pending.
  [Dense identity](docs/dense-identity.md).

- **Landed 2026-09-05: console panels for placement, relays, and the dry
  runs.** The dashboard's shard map opens with the placement groups by
  code and marks a relay; a placement dry run panel plans a tree written
  in the shard map's shape through `PlanPlacement`; a balance dry run
  panel renders `PlanBalance` loads, moves, and exclusions; scan bytes
  per second and the kernel's active share join the tiles; the profile
  line shows shards skipped. The facade exposes `ClusterControl` for
  `PlanBalance` only, by a per-method allowlist.
  [The console](docs/console-facade.md).

- **Landed 2026-09-05: the keyword leg through a relay.** `Bm25Query`,
  `Bm25PhraseQuery`, `Bm25QueryStream`, `Bm25Rescore`, and `ShardLegs`
  forward through a relay coordinator: the root's global statistics and
  score stages reach each child unchanged, the relay token translates
  into each child's epoch claim and a moved child's stale-epoch refusal
  keeps its prefix, candidates and cutoffs pass untouched, terminal
  responses merge by value with checked arithmetic, and a rescore routes
  each id to the child that holds it. Column statistics and
  cardinalities refuse by name. Lexical and global-rank and score-blend
  hybrid queries agree with the flat fan-out through one and two relay
  levels (`tests/relay.rs`).
  [Relay coordinators](docs/relay-coordinators.md).

- **Landed 2026-09-05: the restricted relay coordinator.** `--relay`
  serves the node-facing surface over a coordinator's shard set and
  presents itself to a parent as one shard: `StreamSearch` forwarded
  untouched with floors and cancellation relayed on its own signed lane,
  `TermStats` summed with checked arithmetic under a token bound to the
  children's epochs, `Health` over contiguous children, every other route
  refused by name. The map arrives through a revision-carrying interface
  and every decision pins its revision. Flat, one-level, and two-level
  execution agree bit for bit (`tests/relay.rs`).
  [Relay coordinators](docs/relay-coordinators.md).

- **Proposed 2026-09-05: replicated control authority.** The foundations
  work owns OpenRaft state, storage, transport and recovery; Fable owns relay
  consumers of the complete revisioned map. The design covers deterministic
  commands, retry receipts, durable ownership fencing, learner trust, migration
  and recovery gates. Implementation follows design review and the budget
  merge. The current relay build keeps the single authority.
  [Raft control design](docs/raft-control-design.md).

- **Proposed 2026-09-05: scale-out coordination.** A relay coordinator
  that presents itself to its parent as one shard over the existing
  node-facing surface, a standby-then-Raft control plane, a scan rate
  observed on each node and carried on its lease, and a balance dry run
  within a placement leaf's node set. Nothing built; the reserved contract
  is on `feat/scale-out-reservation-2026-09` awaiting contract revisions.
  [Scale-out coordination](docs/scale-out-coordination.md). The replicated control
  authority design is reviewed in
  [raft-control-review-2026-09-05.md](docs/raft-control-review-2026-09-05.md).
  The [2026-09-05 review](docs/scale-out-coordination-review-2026-09-05.md)
  requests contract changes and defines the restricted query relay and scan
  instrumentation that can proceed. Transparent route composition, automatic
  standby promotion and segment movement are not cleared; phone shards stay
  on their originating devices.
- **Landed 2026-09-05: the observed scan rate and the balance dry run.**
  Every kernel call counts the encoded bytes it streamed and its wall
  time, once however many queries shared it (`turbovec_scan_bytes_total`,
  `turbovec_scan_active_nanoseconds_total`); the node keeps a bounded
  window and its lease renewal reports the rate with its freshness and
  the node's residency. `ClusterControl.PlanBalance` plans whole-shard
  moves within a placement leaf's node set from those rates, excludes a
  device node by declaration, and moves nothing.
  [Bandwidth as the budget](docs/bandwidth-budget.md).

- **Branch checkpoint 2026-09-07: missing catalog recovery refuses.**
  Persistent document-catalog reopen no longer creates fresh version/retry
  history when the file is missing. Embedded startup fails before shard storage
  is opened; the mobile ABI reports `NOT_FOUND`. Explicit creation remains a
  separate operation. [Document writes](docs/document-writes.md).
- **Branch checkpoint 2026-09-07: replay authority freshness.**
  Reopening a journal no longer restores permission from a persisted allow
  decision. Admission needs a bounded live authority refresh; disconnects,
  expired proofs and late replies fence it. Format 3 prevents older receivers
  from bypassing the freshness requirement. [Trusted replay](docs/trusted-replay.md).
- **Branch checkpoint 2026-09-07: persisted replay admission.**
  The receiver checks a typed authority decision and the verified TLS peer in
  the frame's durable transaction. Revocation survives reopen, history/epoch
  changes permanently fence an assignment, and device residency forbids replay.
  Control-state publication and index application remain to be connected; no
  replay RPC is exposed. [Trusted replay](docs/trusted-replay.md).
- **Branch checkpoint 2026-09-07: durable receiver replay journal.**
  A protobuf stream binding and hash-linked frames give the receiver persistent
  retry decisions tied to source/target histories, writer epochs and a baseline.
  Acceptance and the journal frontier commit together; receipts do not claim
  search visibility. Bounded reads pin a prefix and preserve exact WAL bytes.
  Network authorization and application proofs remain separate work; no new RPC
  is exposed. [Trusted replay](docs/trusted-replay.md).
- **Branch checkpoint 2026-09-07: derived columns with exact integer maps.**
  Preserves the published map wire/storage identifiers and assigns separate
  derived identifiers. Reads old main derived images and WAL generations,
  retains both map families in source tables and expressions, and refuses
  declaration mismatches before row or log mutation. Derived network WAL
  replay remains unavailable through fresh ingest and is refused before
  transmission. [Compatibility and remaining replay work](docs/derived-columns.md#compatibility-with-the-parallel-integer-map-branch).
- **Branch checkpoint 2026-09-07: the rewrite proof certifies the dense
  image.** The preservation certificate compared stored content and exact
  FP32 rows but not the encoded rows the scorer reads, so a compaction whose
  quantized codes came from other vectors passed unchanged.
  `VectorProvider::row_transcript` now exposes the provider's stored encoding
  of a row (the embedded TurboVec adapter: bit width, dimension, packed codes,
  correction scale), the proof hashes it per identity, certificates are format
  2 (format 1 stays readable in journals and certifies no dense image), and a
  provider without a representation refuses by name. Proof cost is stated
  with measured vocabulary passes per batch (`fields × Σ ceil(rows/batch)`),
  `proof_batch_rows = 0` selects the 1,048,576-row default, and the scratch
  is created 0700/0600 from the first syscall, checked by a child process
  under umask 0. The provider serves transcripts in 1,024-row pieces through
  TurboVec chain s21's `stored_rows`, which converts one 32-row block at a
  time from the layout it already holds: no packed image is materialized
  (`packed_ready()` stays false on mapped segments after a proof) and proof
  memory at a fixed batch does not grow with the image. Tests:
  `segments::rewrite_proof`, `vector::tests`.
  [Source-index maintenance](docs/source-index-maintenance.md).
- **Branch checkpoint 2026-09-07: exact derived absolute value.**
  Declared columns reject `math.abs(i64::MIN)`, which has no exact signed
  64-bit result. Missing input, per-request materialization absence and untaken
  ternary branches keep their prior behavior. [Derived columns](docs/derived-columns.md).
- **Landed 2026-09-08: the fleet boolean proof, the short-circuit, and
  compaction without a log.** The fleet rolled to the merged main under
  operator authorization (reversible: populated WAL generations are not
  re-stamped, the rolled-back binary reads every byte the new one
  writes in a serve-only window); the boolean driver
  (`examples/fleet_boolean.rs`) proves identical ids, scores, and ranks
  per shape before and after, and the lexical+filter boolean shapes run
  532 to 59 ms and 619 to 130 ms warm over 86.6M rows, the filter leaf
  resolved over its narrower sibling's members. The dense+filter
  surcharge the first roll introduced was root-caused (a per-slot
  pruned-range check inside fully pruned spans) and fixed: domain fills
  walk admitted spans by word, wide domains take the plain fill, and an
  empty MUST intersection short-circuits before the dense membership —
  the zero-match shape now beats the old baseline. `CompactShard` now
  compacts a catalog with no WAL: rows come from the sealed segments
  through the transpose, keyed by the partition column, with the
  bounded parallel build (`build_threads`/`build_queue`/`build_memory`
  on the request), post-cutoff writes caught up through the ingest
  apply path, tombstones translated through the id map, declared
  columns and derived fingerprints preserved, and a crash around the
  manifest publish rolled back at open. Tests:
  `tests/compaction_from_segments.rs`, `tests/boolean_filter_domain.rs`.
  [Rollout and proof](docs/benchmarks/fleet-placement-2026-09.md),
  [replay from segments](docs/replay-from-segments.md).

- **Landed 2026-09-07: derived-column proofs, a bounded transplant
  budget, and a narrowed Boolean filter leaf.** Derived columns close
  out: boundary proofs through the evaluator (year 1, epoch zero,
  negative micros, leap days, the i64 ends), `hash.fnv64` pinned to the
  coordinator's routing hash, arithmetic overflow in a declaration
  refusing the document by name rather than storing absence, the
  declaration proven across an empty store, an installed snapshot (a
  mismatched one is refused before the swap), a torn seal, and a WAL
  resume under another declaration, and the inputs-disclosure rule
  proven on every query route. The proof child's 9 dateless rows are
  identified: two CourtListener opinions absent from the source cluster
  metadata. The re-placement split takes `--build-queue` (a bounded
  backlog of sealed bucket images) and `--build-memory` (an enforced
  budget estimated from the spill's per-bucket row counts at 70 KiB a
  row, refusing by name rather than lowering the thread count): the
  proof child builds serial in 11 min 48 s and on four threads in
  8 min 12 s inside an 8 GiB cgroup, catalogs byte-identical. A
  MUST-position Boolean filter leaf resolves over its exact MUST
  siblings' members when narrower: on the 1.95M-row proof shard the
  filter phase drops from 14.5-14.9 ms to 0.0-6.7 ms tracking the
  sibling's width, membership and scores bitwise equal. Tests:
  `tests/derived_columns.rs`, `tests/replay_from_segments.rs`,
  `tests/boolean_filter_domain.rs`.
  [Derived columns](docs/derived-columns.md),
  [Memory](docs/replay-from-segments.md),
  [the boolean cost](docs/benchmarks/fleet-placement-2026-09.md).

- **Landed 2026-09-07: the reconciled child, and the transplant under 8 GiB.**
  `examples/reconcile.rs` reads a re-placement child back against its
  sources' sealed segments document for document (text, lineage, identity,
  original source, every column, the FP32 vector, the placement code, the
  derived values) by content digest, with checks outside the declaration's
  evaluator (`--equal`, `--civil-year`); the court proof child reconciles
  clean, 1,954,825 rows in 209 s. The transplant's 41.5 GB resident peak
  was mapped and cached file pages, not allocations (2.8 GB anonymous): it
  now releases each source segment's pages and each sealed bucket's cache
  as it goes, runs under `MemoryMax=8G` with swap off in the same time with
  the same catalog byte for byte, and `--build-threads=<n>` seals that many
  buckets at once inside the same budget. The shard-side Boolean scorer
  picks the cheaper walk per term (impact cursor per candidate, or a
  merge-join over the term's doc run) with bitwise-identical scores, and
  sizes its accumulators to the members; measured, the route's remaining
  cost is the filter leaf's whole-shard column scan, not the walk. Tests:
  `tests/derived_columns.rs`, `tests/replay_from_segments.rs`,
  `tests/blockmax.rs`. [Reconciling a child](docs/derived-columns.md),
  [Memory](docs/replay-from-segments.md), [Where the boolean cost
  is](docs/benchmarks/fleet-placement-2026-09.md).

- **Landed 2026-09-07: derived columns, the index-time computed column.**
  `DerivedColumns` in the proto and `[[derived]]` in TOML declare CEL value
  columns computed once at ingest from each document's own values (numbers,
  timestamps, facet strings, the stable key through `hash.fnv64()`,
  `calendar.year()`), stored as ordinary typed columns, and usable as the
  physical shard key: a placement predicate and the reshard tool's cut
  column may name one. The declaration's fingerprint pins the store (kind
  17), every segment and the log's manifest (with the complete column
  table); forged values are refused; a changed declaration is a rebuild
  through `reshard --derived-columns --derive`, which stores what direct
  ingest stores; a derived column discloses no more than its inputs.
  `--derived-columns=<file>`. Tests: `tests/derived_columns.rs`.
  [Derived columns](docs/derived-columns.md).

- **Landed 2026-09-06: the tree on the shard, and a re-placement split.**
  `--placement-tree=<map or table>` gives a pinned node its leaf's
  predicates: the pinned code must be a leaf of the tree, and a direct row
  the tree routes elsewhere is refused naming the node that sent it there
  and the leaf it belongs to, on the values the coordinator routes on. The
  offline `reshard --placement-tree=<file>` evaluates a NEW tree at replay,
  rewrites each row's code, and writes one child per leaf shard with the
  new shard map, spilling per child so memory follows the largest child.
  [Placement trees](docs/placement.md).

- **Landed 2026-09-05: placement ingest and shard pruning.** Under a
  placement tree the coordinator evaluates the tree per routed document
  and hashes inside the leaf; a node declares the column
  (`--placement-column`) and pins its leaf (`--placement-leaf`), filling
  the value on direct ingest and refusing another code by name. Every
  filtered fan-out skips the shards whose leaf rules the filter out,
  with `--shard-pruning` as the A/B switch, the coordinator knob
  `shard_pruning` live, and `shards_total` / `shards_skipped` on the
  profile. The answer is identical either way (`tests/placement.rs`).
  [Placement trees](docs/placement.md).

- **Reserved 2026-09-05: placement trees.** `PlacementTree` and
  `PlacementNode` in the proto, the `[placement]` table of the shard map,
  `src/placement.rs` (validation, the prefix code), and
  `SearchService.PlanPlacement` refusing by name until the dry run
  exists. Ingest evaluation, fan-out pruning, the dry run, and the leaf
  reshard follow on their own branches. [Placement trees](docs/placement.md).
- **Landed 2026-09-05: the placement dry run and the placement split.**
  `SearchService.PlanPlacement` reports, per shard and per leaf, the rows a
  proposed tree would place there and the rows that would move, from exact
  filtered counts (`src/placement_plan.rs`); `reshard::split_placement_logs`
  and `reshard --placement-column --placement-ranges` split a shard by the
  code its rows carry, offline, with no CEL at replay. Tests:
  `tests/placement_plan.rs`. [Placement trees](docs/placement.md).
- **Landed 2026-09-05: the diagnostics service.** `DiagnosticsService`
  on every node and coordinator listener: runtime knobs that flip live
  (`floor_sharing`, `segment_pruning`, the floor parameters, `max_k`,
  the hedge delay) beside the startup-only settings, the metrics
  registry as a snapshot and as a stream, per-shard layout diagnostics
  with segment summaries and partition ranges, and the coordinator's
  ring of recent requests; guarded by `admin = true` principals. Details:
  [The diagnostics service](docs/diagnostics.md).
- **Landed 2026-09-05: partitioned compaction and segment summaries.**
  Every sealed segment records, per integer and double column, its value
  range and how many rows carry one; `CompactShardRequest.partition_column`
  orders a shard's rows by an integer column and seals them as segments
  over disjoint ascending value ranges, the rows without the column apart,
  through the ordinary online cutover. Details: [Immutable aligned
  segments](docs/immutable-segments.md), "Segment summaries" and
  "Partitioned layout".
- **Landed 2026-09-05: the console facade and web UI.** The `console`
  binary transcodes proto3 JSON to every unary public RPC and back from
  the compiled descriptor set (`/api/rpc/<Service>/<Method>`), exposes
  the streaming ones as server-sent events, and serves a two-page UI: a
  search page that builds the unified `Query` from a form with typeahead,
  did-you-mean, explain trees, aggregations, collapse, paging, the
  streaming query, and an A/B panel; and a dashboard over the
  diagnostics service. Details: [The console](docs/console-facade.md).
- **Landed 2026-09-05: segment pruning from summaries.** A sealed
  segment's column summary rules it out of a request whose filter it
  cannot match: the vector scan never opens the image, the postings walks
  skip the part, the slot loops skip the rows, and the boolean planner
  skips the segments a required keyword is absent from. Sound by
  construction (`AND` prunes on any child, `OR` on all, `NOT` never;
  facet, map, geo, and string leaves never), off with
  `--segment-pruning=false`, and counted on every route and in
  `QueryProfile`. Results are bitwise unchanged. Details:
  [Segment pruning from summaries](docs/segment-pruning.md).
- **Landed 2026-09-04 (evening): synonyms and did-you-mean.** Query-time
  synonym rules (symmetric or one-way) on the coordinator's table
  (`--synonyms=<toml>`) and on the request, analyzed under the field's spec
  so a rule written as words matches stems; an expansion is an ordinary
  query term with its own statistics, reported per matched term.
  `SearchService.TermSuggest` proposes dictionary terms within an edit bound
  of each analyzed term over the same bounded scan autocomplete uses.
  Details: [Synonyms and did-you-mean](docs/synonyms.md).
- **Landed 2026-09-05: the explain tree.** `QueryRequest.explain` hands
  each hit an `Explanation` tree whose root is the served score and whose
  nodes state their arithmetic: per-term BM25 inputs and contributions on
  a lexical leaf (expansions grouped under their prefix or source term,
  score stages in order), the native or exact FP32 dense score, the
  fusion formula per leg, the boolean clause sum, the scorer's dimensions.
  Assembled from numbers the engine already computed, so hits and order
  are bitwise unchanged with the flag on. Details:
  [The explain tree](docs/explain.md).
- **Landed 2026-09-05: aggregation over a query's pool, cardinality, and
  calendar histograms.** `QueryRequest.aggregate` folds the Aggregate
  route's exact folds over the candidate pool a page was drawn from, on
  a leaf, a composite, a scorer or boost pool, under a collapse, and over
  a browse's exact filter match set, so a hybrid page carries its facet
  counts; `AGGREGATE_OP_CARDINALITY` counts distinct values exactly
  (shard distinct sets unioned, a loud `max_distinct` cap, never a
  sketch); `HistogramSpec.calendar` buckets epoch-micros timestamps at
  minute, hour, day, ISO-week, month, quarter, and year boundaries in a
  fixed UTC offset with hand-rolled proleptic Gregorian arithmetic.
  Details: [Aggregations](docs/aggregations.md), sections 8 to 10.
- **Landed 2026-09-04 (evening): the online shard split.** The node worker
  executes `SPLIT_SHARD`: two children built from the source's own WAL by
  stable-key range, placed on fresh listeners, tailed by key, the source
  fenced for the final drain, completion with the children as primaries, the
  source retired; durable in `split.toml`. Details: [Durable cluster
  control](docs/cluster-control.md), "Shard split".
- **Landed 2026-09-04 (evening): multi-key sort and collapse.** Sort over
  i64, f64, and facet columns and the lineage keys on the browse route and
  on a single lexical leaf (its exact term membership walked without
  scores); collapse with inner hits on every scored shape, a single leaf
  deepening its pool until the page has its groups. Details:
  [Public query contract](docs/query-api.md), "Sorting" and "Collapse".
- **Landed 2026-09-04 (evening): the fleet's measurement pass.** The
  four-machine fleet (86,633,399 court chunks, 8 shards) rebuilt on the
  segment layout, compacted online on the Pi shards, and moved to mTLS with
  bearer principals; measured over TLS at k=10: vector 287 ms p50 (an
  exhaustive scan of every row), BM25 265 ms, hybrid 842 ms, and the dense
  quality profile exact at 5x expansion for k=10 through k=10,000 with the
  selection flat near 300 ms through 10,000 candidates. These are run notes
  from the project's private four-machine fleet: the run records are kept in
  a notes repository that is not public, so the numbers cannot be checked
  from this repository.
- **Landed 2026-09-04: the tools dial a TLS fleet.** The verifier, the
  ingest driver, the console, and the measurement tools take `--tls-ca`,
  `--tls-client-cert`, `--tls-client-key`, `--tls-domain`, and
  `--bearer-token-file` (`security::ToolClient`); the coordinator's node
  channels take their URL scheme from the client material (tonic applies
  TLS to `https` URIs only); `deploy/v7-rebuild/mkcerts.sh` issues a fleet's
  certificates, keys, and principals. Details: [Security](docs/security.md).
- **Landed 2026-09-04: segment-layout ingest at scale.** The driver
  interleaves documents and vectors per block, seals wait for the two to
  align, the FP32 sidecar builds on disk, a node trims its allocator after
  each seal, a publish reopens only the added segment, a node reopening
  without a flush rebuilds its sidecar from the segments, and the driver
  resumes. Details: [Immutable segments](docs/immutable-segments.md),
  [mmap vectors](docs/mmap-vectors.md), and the runbook README.
- **Landed 2026-09-04: autocomplete.** `SearchService.Suggest` and the
  `SuggestTerms` shard scan complete a prefix over any indexed BM25 field's
  byte-sorted dictionary, ranked by summed posting df, ties in term bytes;
  the prefix folds under the field's char filters and is never stemmed,
  `max_scan` refuses past the bound naming the count, and the response says
  when df still counts tombstoned rows. Details and test evidence:
  [Autocomplete over the sorted dictionary](docs/suggest.md).
- **Landed 2026-09-04: measured dense quality profile.** `format_version = 2`
  carries the measured ladder (per-depth mean and worst-query recall,
  per-phase p50) and a default target; every point must be justified by a
  rung. `examples/dense_profile.rs` measures it through the public route;
  `AUTO` with FP32 rerank resolves its depth through the default instead of
  running at `selection_k = k`, or refuses by name.
  Details: [Dense quality profile](docs/dense-quality-profile.md).
- **Landed 2026-09-04: control-plane replica bootstrap.** Nodes register
  (`--node-id`, `--control-addr`, `--failure-domain`, `--data-dir`),
  renew their lease, report every shard under its own listener, and run
  a worker that executes `COPY_REPLICA` (install from the primary's
  `StreamSnapshot`, catch up with `sync_once`, complete with counts that
  match the source) and `DROP_REPLICA`; the coordinator's live shard map
  lists the placed replica. Details: [Durable cluster
  control](docs/cluster-control.md).
- **Landed 2026-09-04: snapshot repository.** `ExportSnapshot` publishes
  a shard's generation as a directory with a hashed manifest (WAL cutoff
  included); `InstallSnapshotFrom` pulls it from a directory, an HTTP(S)
  URL with `Range` resume, or a peer's `StreamSnapshot`, verifies every
  artifact, and runs the same install; both layouts, one code path.
  Details: [Snapshot repositories](docs/snapshots.md).
- **Landed 2026-09-04: online compaction.** `NodeService.CompactShard`
  reclaims tombstones on both layouts while writes continue: a clock-cut
  replay builds the dense image and a rewritten full-history WAL generation,
  a shadow shard tails the live log through the ingest apply functions, and
  the cutover holds the write lock for the last `tail_bound` records
  (13–39 ms on the fixture). Commit marker with rollback at open; ingest
  responses report `wal_generation` and id-addressed mutations may claim it.
  Details: [Deletes, replacements, and compaction](docs/mutations.md).
- **Landed 2026-09-04: latency and error metrics.** Every node,
  coordinator, and cluster-control handler runs through one seam
  (`metrics::timed`) that exports a fixed-bucket latency histogram, error
  counters by gRPC code, and an in-flight gauge per route; response
  streams report `first_response` and `complete` phases. Details:
  [Metrics](docs/metrics.md).
- **Landed 2026-09-03: mmap vector index.** Sealed segment images use the
  `turbovec-pipestream-s20` mapped reader, linear large-k chunk merge, and
  bounded blocked-layout cache;
  mapped and heap searches are bitwise identical.
- **Landed 2026-09-03: provider verification.** Search and routed ingest
  preflight the fleet's provider kind, dimension, and scoring fingerprint;
  health reports mismatches and snapshot install rejects a foreign provider.
  Details and test evidence: [Mapped vector images and provider
  verification](docs/mmap-vectors.md).

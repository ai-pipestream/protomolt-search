# Embedded and mobile Protomolt Search

`protomolt-search-embedded` is the linkable form of the full search product.
It runs a complete private cluster inside one process:

```text
mobile application
       |
       v
EmbeddedSearch / SearchService
       |
       v
local coordinator
       |
       +---- in-process link ---- local shard 0
       +---- in-process link ---- local shard 1
       `---- in-process link ---- local shard N
```

This is a local cluster, not a federated query. The server never receives the
phone's index, documents, queries, vectors, analyzer output, or rankings.
Each shard is the ordinary `NodeServiceImpl`; the coordinator is the ordinary
`CoordinatorServiceImpl`. The coordinator reaches a shard through
`link::NodeLink` (`src/link.rs`): across the network it is the generated gRPC
client over a channel; in the embedded runtime it is `NodeLink::Local`, a
direct call into the same `NodeService` handler. A client-streaming call
frames the caller's messages into the handler's `Streaming` body in memory
(the gRPC five-byte prefix and the protobuf bytes, never a socket), and a
server stream comes back as the handler's own receiver. So the embedded
runtime maintains no second ranking or schema implementation, and it links
no HTTP/2 to get there.

For opt-in shared searches over shards that remain on iOS and Android devices,
see the proposed [device-shard integration contract](device-shards.md).
The current package implements private local search; the collaboration transport
is not implemented.

## Authenticated delegation

`EmbeddedSearch::authorized_service(Arc<Principals>)` exposes a `CollectionSet`
with the public workspace/collection authority. The mobile package re-exports
the principal and authority types. Keep the runtime's owner methods and raw
`search_service()` handle private; they intentionally carry owner access.
Policy format 2 can restrict `Bm25Search`, including prefix expansion, `Suggest`,
`TermSuggest`, `Aggregate`, `Query` and `QueryStream` to a mandatory document
view. Other restricted routes refuse. Policy format 3 adds
[field grants](field-grants.md) on those same private-shard routes. Collaborative
network delegation remains unfinished. See
[document grants](document-grants.md) for the exact supported boundary.

One runtime serves one collection: every shard must declare the same name,
even when no document catalog is configured. Nonempty names follow the public
collection naming rules. Startup rejects mixed or invalid names before opening
storage. For a named runtime, the authorized facade registers that name as its
default; omitting `collection` resolves to it before checking permission. An
unnamed-collection grant cannot reach a named runtime. The coordinator and
facade use the same binding.

The regression tests reproduce the previous cross-workspace read with real
indexed hits, exercise both default and explicit named requests, and reject
mixed and invalid startup configurations. All four failed before the fix and
pass with it; this verifies the embedded binding, not completion of the remaining
authorization or collaboration work.

The follow-up gate passed 79 integration tests across catalog, projection,
staging, wrapper mapping, authorization and collection routing; 71 catalog
unit tests; and 13 embedded-package tests. Together with the eight-test embedded
regression target, 171 tests passed. All five Android/iOS compilation checks,
tests/examples compilation and formatting passed. The focused target peaked at
4.28 GiB with zero swap or OOM events. The follow-up scope's journal records an
8 GiB peak; its driver did not retain final swap/OOM counters, so those counters
are not reported as zero. These are local checks, not device or fleet execution.

The root library also exposes an explicit `embedded` feature alias:
`cargo check --locked --no-default-features --features embedded --lib`.
It enables no transports; `--no-default-features` is required to disable the
default server stack. The embedded package dependency gate checks the resolved
Tokio and tonic features independently.

## Contract

The runtime exposes all public search routes:

- `Search`, `Bm25Search`, `PhraseSearch`, `HybridSearch`, and `VariantSearch`;
- `Query` and terminally certified `QueryStream`;
- `PlanIndex`, source-only `DescribeSchema` and exact `Aggregate`;
- vector-backend/calibration broadcasts and cluster health.

It also provides the local lifecycle needed to own a private index:

- create or open one or more shards;
- ordinary document and vector streams;
- descriptor-planned `IngestMapped` streams;
- delete and atomic replacement overlays;
- per-shard health and flush;
- a generated in-memory `NodeServiceClient` for the remaining admin routes,
  including snapshot and encoded-row operations.

`NodeConfig` owns the same BM25 field, facet, numeric, map, signed integer,
unsigned integer and geo tables on server and device. On the unsigned-numeric
feature branch, `MobileShardConfig.unsigned_integer_fields` declares u64
columns for ordinary protobuf ingest. Unsigned mapped ingest and query
expressions remain in progress. `PlanIndex` runs the same deterministic mapping
derivation, and mapped ingest binds the reviewed plan fingerprint before it
accepts a document. Global BM25 statistics, vector score identity, hybrid
fusion, tie order, live-document admission, CEL, facets, and query-stream
completion all remain coordinator behavior. So does the
[status](query-status.md) of every answer: `EmbeddedSearchConfig` carries
the two safety timeouts in `fanout_limits` (two minutes each, 1 ms to one
hour) and `allow_partial_results` (true), and a request overrides them with
its own `shard_timeout_ms`, `query_timeout_ms` and `allow_partial_results`.
The mobile open request does not carry these settings; a mobile caller sets
them per request.

## No-egress boundary

No-egress is enforced by construction rather than by a convention:

1. `EmbeddedSearchConfig` accepts shard configurations, not node addresses.
2. Every coordinator link is an in-process `NodeLink::Local` to a shard it
   opened itself.
3. An embedded coordinator rejects a missing link instead of falling back
   to TCP, and both DNS resolution and the UDP floor-hint lane are disabled.
4. Every shard and the coordinator are forced to the in-process `native`
   analyzer. A sidecar URL is rejected before any service task starts.
5. Embeddings enter as caller-supplied vectors or fields in mapped protobuf
   documents. Embedded startup never configures a remote embedding provider.

The network stack is a feature of the search crate, `net` (on by default;
`tls` implies it): tonic's HTTP/2 transport, Tokio's sockets and signals,
the clustered TurboVec gRPC client, the serving binary, the test harness,
replication, snapshots, the sidecar client, and the UDP floor lane. The
embedded crate depends on the search crate with `default-features = false`
and on tonic's core only (`Status`, `Request`, the codec), so the mobile link
carries no `h2`, `hyper`, `hyper-util`, `axum`, `tower`, `rustls`, `socket2`,
or `mio`, and Tokio without `net` or `signal`. Resolved on its own,
`cargo tree -p protomolt-search-embedded -e normal` lists `tokio` (`bytes,
fs, io-util, macros, rt, rt-multi-thread, sync, time`) and `tonic`
(`codegen, prost`) and nothing that listens or dials.
`crates/protomolt-search-embedded/tests/dependency_gate.rs` runs that
`cargo tree` and fails the build the moment one of them comes back. The
same handlers serve both builds: `tests/embedded.rs` pins the embedded
results bitwise against the network service.

## Create and open

Use `create` when a host expects a new private index. It refuses to overwrite
an existing provider image, BM25/exact/live sidecar, snapshot generation, or
WAL. Use `open` for normal application startup; an absent path starts empty,
while an existing path loads the same active snapshot and sidecars as the
server binary.

```rust,no_run
use protomolt_search_embedded::{
    analyzer::body_spec, EmbeddedSearch, EmbeddedSearchConfig,
    EmbeddedShardConfig,
};
use protomolt_search_embedded::pb::AddDocumentsRequest;

# async fn example() -> Result<(), Box<dyn std::error::Error>> {
let mut shard = EmbeddedShardConfig::persistent("private-search.index", 0);
shard.node.facet_fields = vec!["kind".into()];
shard.node.integer_fields = vec!["created_at".into()];

let search = EmbeddedSearch::open(EmbeddedSearchConfig::single(shard)).await?;
search
    .add_documents(
        0,
        vec![AddDocumentsRequest {
            text: "New York City hot dog".into(),
            analysis: Some(body_spec()),
            ..Default::default()
        }],
    )
    .await?;
search.flush_all().await?;
# Ok(())
# }
```

The native analyzer requires an explicit `AnalysisSpec`. This is deliberate:
the fingerprinted analyzer is persisted term identity, while the historical
`server` default can name sidecar-only behavior. Use the same explicit spec at
ingest and query time.

`EmbeddedShardConfig::persistent` enables the WAL. `in_memory` is available
for tests and disposable indexes; its flush response reports `written=false`
like an ordinary node.

## Android and iOS packages

The optional [logical document catalog](document-writes.md) adds source/version
acceptance and persistent retry decisions to the local runtime and both mobile
bridges. Configure its collection-wide path independently of shard images.
Its receipts distinguish local source durability from search visibility;
the trusted Rust owner can stage and publish accepted projections. Its
`compact_document_index` operation uses bounded stored-row rebuilding and the
source maintenance journal, with `recover_document_maintenance` for recovery.
These owner operations require a source-owned, sealed index without a WAL;
`EmbeddedShardConfig::persistent` enables a WAL by default, so configure the
source-owned shard explicitly. Cancelling an awaiter leaves an already running
blocking operation owning its private files through completion. These methods
are not yet exposed by the C/Kotlin/Swift bridge. See
[source-index maintenance](source-index-maintenance.md).
The Android package includes all public `search/v1` contracts, including source,
schema-report and document-write imports, alongside `mobile.proto`.

The product-named crate is a small facade over the shared implementation and
emits all three forms needed by its consumers: `rlib` for Rust applications,
`cdylib` for Android, and `staticlib` for Apple:

```toml
[dependencies]
protomolt-search-embedded = { path = "crates/protomolt-search-embedded" }
```

The stable mobile ABI exposes create/open, `PlanIndex`, mapped ingest, `Query`,
pull-based `QueryStream`, `DescribeSchema`, document acceptance and its history
read, flush, and close. Inputs and outputs are protobuf bytes.
`mobile.proto` owns only lifecycle envelopes and imports the ordinary
`search.proto` request and response types, so neither host wrapper contains a
second query or schema model. The Rust library owns its Tokio runtime; Android
and Apple callers do not manage one.

Android uses the platform JNI boundary through one Java class,
`ai.pipestream.search.mobile.ProtomoltSearch`. The class moves whole protobuf
messages per call, not individual hits or fields, and contains no product
logic. The AAR manifest intentionally declares no `INTERNET` permission. Build
the arm64 device and x86-64 emulator package on a host with the Android NDK:

```bash
scripts/build-android-aar.sh target/mobile/ProtomoltSearch.aar
```

Apple imports the same functions as the C module `ProtomoltSearch`; the
included `ProtomoltSearch.swift` is an optional `Data` facade. Build the arm64
device plus arm64/x86-64 simulator package for iOS 15 or newer on macOS with
Xcode:

```bash
scripts/build-apple-xcframework.sh target/mobile/ProtomoltSearch.xcframework
```

Both scripts refuse to overwrite an existing artifact. A `mobile-v*` tag or a
manual `mobile-sdk` GitHub workflow run builds both packages as downloadable
artifacts. The Apple artifact contains the XCFramework, Swift facade, and both
protobuf contracts. A branch push does not claim a mobile release.

Device suites live beside each host package. Android's instrumentation suite
loads the AAR and covers mapped ingest, unary and streaming query, flush,
close/reopen persistence, overwrite refusal, a fixture disk budget, absence of
the `INTERNET` permission, and before/after socket descriptors. Its
`@RequiresDevice` probe records CPU time, wall time, and index bytes for 100
queries. Run it with a connected arm64 device or x86-64 emulator after building
the AAR:

```bash
mobile/android/device-tests/gradlew -p mobile/android/device-tests \
  -PprotomoltAar=../../../target/mobile/ProtomoltSearch.aar \
  connectedDebugAndroidTest
```

Apple's Swift package runs the same lifecycle and socket checks through the
XCFramework. Its XCTest probe records `XCTCPUMetric`, `XCTClockMetric`, and
`XCTStorageMetric`. Build the XCFramework, open
`mobile/apple/device-tests/Package.swift` in Xcode, and run the
`ProtomoltSearchDeviceTests` scheme on both an iPhone and a simulator. Power
baselines are accepted only from repeated physical-device runs on the same
hardware and OS; simulator measurements are functional evidence, not power
evidence.

Run every supported compile gate with:

```bash
scripts/check-mobile.sh
```

The script checks:

```bash
cargo check --locked -p protomolt-search-embedded --target aarch64-linux-android
cargo check --locked -p protomolt-search-embedded --target x86_64-linux-android
cargo check --locked -p protomolt-search-embedded --target aarch64-apple-ios
cargo check --locked -p protomolt-search-embedded --target aarch64-apple-ios-sim
cargo check --locked -p protomolt-search-embedded --target x86_64-apple-ios
```

These remain fast Rust compile gates. The package workflow performs the native
link and archive steps with the real NDK and Xcode toolchains.

## Calling it from an app

The shortest working sequence through the byte ABI is five calls: create or open,
`PlanIndex`, `IngestMapped`, flush, `Query`. The device suites exercise them with a
hardcoded schema; an app with its own schema meets the rules below, each of which
the engine enforces and none of which is otherwise written down for this path.
They were found by building one: `ai-pipestream/protomolt-mobile-samples` is a
SwiftUI and a Compose app over this package, with a host-side Rust program that
makes the same calls against the C symbols.

**The field table.** `MobileShardConfig.bm25_fields` replaces `NodeConfig`'s
default of `["body"]`; it does not add to it. List the body column, list it first,
and then every other text field the plan lands. A text field the plan lands and
the table omits refuses `IngestMapped` with `FAILED_PRECONDITION` ("the plan lands
columns this shard does not declare"). Entry 0 is what an unqualified
`LexicalQuery` searches. A table whose first entry is not the body column is
accepted, and such a query then searches that column without a refusal: `["title",
"body"]` indexes both and answers a body term with no hits.

**Embedding.** `MappedBind.vector_embedding` is required: the model id,
dimension, similarity and normalization of the vector field
([vector field identity](vector-field-binding.md#the-embedding)).

**Analysis.** The native analyzer has no default spec. `MappedBind.field_analysis`
must name every projected text path, the body included; a path it names that the table lacks refuses
("bound analysis field ... is absent from the shard"). Queries carry the same spec.
A host without the Rust `body_spec()` helper builds it from the enum values:
tokenizer 1 (whitespace), stemmer 2 (Porter), term-vector mode 1 (full),
term-vector source 3 (normalized stems), char filters 1, 2, 15, 6 (strip invisible,
whitespace, accent fold, full case fold).

**The fingerprint.** `MappedBind.expected_fingerprint` comes from `PlanIndex` on
the same descriptor set. Derivation is deterministic and cheap enough to repeat on
every open, which also gives an app the fingerprint to show.

**Snippets.** `QueryRequest.highlight` is served for a single lexical selection.
On any other shape, a dense query included, the whole request is refused, so the
field is left off rather than ignored. `profile` and the response's `executed` work
on every shape. Snippet and highlight offsets are UTF-8 byte offsets of the original
stored text. Swift can slice the string's `utf8` view with them directly; Kotlin
and Java strings index UTF-16 units, so convert there first (the console's
`utf16Units` in `src/bin/console-ui/search-hits.js` shows one way).

**Type-ahead.** `LexicalQuery.prefixes` expands a prefix in a dictionary of stems,
so a finished word sent only as a prefix (`sentencing`) misses its own stem
(`sentenc`). Send the text and the last word as a prefix together; the engine
scores the union.

**Files.** `index_path` names an image with sidecars beside it (`.live`,
`.segments/`, `.wal/`), and create refuses to overwrite any of them. An app asking
whether its index exists looks for any file with that prefix, not for the path
itself.

**Java hosts.** Full `protobuf-java` does not compile these contracts: fields
named `descriptor` (`GetVectorBackendResponse`, `SchemaEnum`, `SchemaField`, the
WAL's `SourceReference`) generate a `getDescriptor()` that collides with the
runtime's static one. The lite runtime has no descriptors and compiles.

## Dependency audit

The 2026-09-01 mobile enablement audit refreshed all versions allowed by the
workspace's compatibility constraints and upgraded direct unpinned consumers
to TOML 1.1, Tower 0.5, and bzip2 0.6. Item 10 advanced the embedded
`turbovec-grpc` revision to `0b21a16` and both Rust services to TurboVec
`turbovec-pipestream-s20`, so the product resolves one scoring-engine revision.

The standalone `sidecars/route-cost` crate is now explicitly excluded from the
root workspace, matching its manifest's ownership comment. Its independent
lockfile was also refreshed to Arrow/Parquet 59.3 and all compatible versions,
and its test suite was run under that lock. Forgejo and the mobile packaging
workflow use Rust 1.101.0. Their checkout and artifact actions are on the current
v7 lines and are pinned by full commit SHA rather than mutable tags. Android
packaging pins stable NDK r29; the device harness pins Gradle 9.6.1 by checked
wrapper checksum, AGP 9.2.0, API 37, and protobuf 4.36.1.

Some apparent older versions are compatibility pins, not forgotten updates:

- tonic, tonic-prost and tonic-prost-build 0.14 and prost/prost-types 0.14
  must move together with `turbovec-grpc`; mixing their generated
  message/trait versions breaks the in-process clustered backend contract;
- ICU4X and aho-corasick are exact analyzer pins because their output affects
  persisted term identity. ICU4X 2.3 is linked through `protomolt-unicode16`,
  which gives back the Unicode 16 answers the identities were built with,
  checked for every scalar by the analyzer and embedder digest tests; a
  change that moves any answer is an analyzer-fingerprint and
  corpus-rebuild decision;
- TurboVec's random/statistical dependencies remain engine-owned exact pins
  because they affect persisted encoded bytes.

`cargo update --locked --dry-run -v` is the freshness check. A future major
update must retain the server/embedded parity test and classify analyzer or
index-format changes before accepting the new lockfile.

The release-level gate is `scripts/check-dependencies.sh`. It checks the root,
residual-IVF experiment, route-cost and ANN benchmark lockfiles for compatible
updates; verifies that the locked TurboVec, distributed facade, and experimental
IVF revisions still match their live branch tips; rejects Python bindings from
the search/IVF graph; verifies the exact action SHAs against the newest live
major tags; and audits all four lockfiles against RustSec.

Forgejo runs it in `.forgejo/workflows/dependency-gate.yml`. The daily run on
main fails for anything that is not the newest. A pull request that touches a
manifest, a lockfile or a workflow, and a push to main that does, answer for what
they change (`--against`). A crate, git dependency or action that was as stale in
the commit they start from is listed at the end under `THIS TREE IS NOT UP TO
DATE` and left to the daily run, so a release elsewhere turns neither open pull
requests nor the next merge red. Advisories, turboembed pins that disagree and
Python bindings fail everywhere, and so does a change that cannot be compared. Renovate opens
the pull request that brings the lockfiles up to date (`lockFileMaintenance` in
`renovate.json`).

The 2026-09-01 audit used cargo-audit 0.22.2 and the current RustSec database
(1,235 advisories). It found no vulnerabilities in any lockfile. It did report
informational unmaintained warnings: `paste` through TurboVec's
statrs/nalgebra chain and the test-only CEL oracle, plus `bincode` and
`atomic-polyfill` entries in the independently owned route-cost lockfile.
Those are visible upstream-dependency risks, not silently described as a clean
bill of health; cargo-audit does not classify them as vulnerabilities.

## Verification

`tests/embedded.rs` proves:

- multi-shard embedded results equal the network service response exactly for
  lexical and dense public `Query` shapes;
- `QueryStream` emits exactly one successful terminal completion whose final
  response equals ordinary `Query`;
- descriptor planning and mapped ingest use the configured local schema;
- delete/replace state and rankings survive flush/reopen;
- create refuses existing private data;
- remote analysis configuration is rejected before startup.

### Concurrent stream lifecycle

A stream permits one pending `next` call. A second concurrent read returns
`FAILED_PRECONDITION`. Closing a stream or its owning runtime wakes a pending
read with `CANCELLED` and releases its receiver. Calls using an already removed
handle return `NOT_FOUND`; repeated stream close reports `closed=false`. Run
blocking byte-ABI calls off the application UI thread.

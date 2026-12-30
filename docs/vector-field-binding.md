# Vector field identity in indexing plans

`MappedPlan.vector_binding` describes the one vector plane derived from the
protobuf descriptor. The version-2 `MappedVectorBinding` names its exact indexed
column, source path, declared dimension and containing plan fingerprint. A
hinted name is used verbatim; it is not replaced by the source path or an
implicit body-field alias. In a derived plan, dimension zero means the
descriptor declares none.

## The embedding

A derived plan describes a schema and carries no embedding. A bind states it:
`MappedBind.vector_embedding` is required and names the model id, the
dimension, the similarity and whether the vectors are normalized. The shard
stores those four values in its durable `MappedVectorBinding`, whose declared
dimension is then always the embedding's. Nothing is defaulted:

- No embedding, a model id that is empty, longer than 256 bytes or contains
  whitespace or control characters, dimension zero or an unspecified
  similarity is `INVALID_ARGUMENT`.
- A dimension other than the one the descriptor declares for the field, when it
  declares one, is `INVALID_ARGUMENT` and names both.
- The engine scores inner products. `DOT_PRODUCT` and `MAX_INNER_PRODUCT` are
  served as stated. `COSINE` requires `normalize`, because the inner product
  equals cosine only over unit vectors. There is no L2 value.
- With `normalize`, a document whose vector's squared length is further than
  0.001 from one is refused. A vector of another dimension is always refused.
  Both refusals name the model.
- A later bind that states another model, dimension, similarity or
  normalization is `FAILED_PRECONDITION`: an index only ever holds one
  embedding. Changing it means rebuilding from the original documents.

The same rules hold on every write path. A routed bind is checked by the
coordinator before any document is routed. Catalog staging checks every
projected row. `AddVectors` into a bound shard names the embedding's model
(`embedding_model`, checked on every batch), sends the embedding's dimension
and, under `normalize`, unit vectors. On a node that stores a Matryoshka active
prefix it may instead send that prefix width, which is how the node's own
replicated rows travel; a prefix carries no length to check.

A node stores the embedding at its dimension, or at the Matryoshka active
prefix when one is configured and fits. A vector store of any other width is
`FAILED_PRECONDITION`: at the first bind, at `ConfigureVectorBackend` on a
bound shard, and when a node starts on a bound shard.

The embedding is part of the binding bytes, so every place that compares
bindings compares it: replication, `ApplyWalBinding`, segment manifests,
compaction, snapshots and the receipts a coordinator checks across shards. A
stored vector declaration without an embedding (format version 1) is not read.
A binding that declares no vector field at all stays what it was: it names no
field and no embedding.
`StageDocumentProjectionRequest.vector_embedding` carries the same declaration
for catalog projections, and is absent for a deletion.

The binding is derived after vector inference. Planning now checks column-name
collisions after that inference as well: previously a repeated float field could
start with no column family, become the vector later, and share its flattened
name with a scalar column. Explicitly hinted vector fields were also skipped by
the old collision check. For example, `metadata.embedding` and a scalar named
`metadata_embedding` now refuse instead of identifying two indexed fields with
one grant name.

Vector fields also cannot take the built-in `body`, `parent_id` or `group_id`
names. Mapped ingest rejects a vector name found in the node's configured or
active stored text, scalar, map or geo tables, including columns outside the
mapped descriptor. This prevents a configuration change or extra landing column
from bypassing the plan's uniqueness check.

`mapped_vector::from_plan` checks that the repeated vector field, path, kind,
column family and declared dimension agree. The canonical codec rejects wrong
versions or fingerprints, empty or reserved names, malformed data, duplicate
wire fields and unknown fields. Empty bytes mean no binding declaration, never
an implicit field grant.

## Fingerprint and compatibility

The new message is a derived explanation of already-fingerprinted inputs.
The plan's canonical hash already covers the indexed field name, source path,
kind, column family, declared dimension and reachable schema. Its algorithm is
unchanged; the derived message is not hashed recursively. Valid existing plans
keep their fingerprints. A previously ambiguous plan must choose distinct
indexing names; that intentional mapping change produces a different fingerprint.

The initial planning increment added one field and one message to the public
protobuf contract without changing storage. The subsequent
[stored binding integration](vector-binding-storage.md) adds an index metadata
kind and WAL version gate.

## Required runtime integration

A plan response is not a credential, physical read claim or proof that a server
is serving that plan. `StoredBinding` now retains this vector name alongside the
plan fingerprint and body/analysis metadata. See the stored binding integration
for replay, compaction and replica evidence.
[Rowless generation publication](empty-generation-binding.md) now preserves the
binding through flush and snapshots with WAL disabled.
[Field-aware vector reads](vector-field-reads.md) now check the requested name
against that durable binding for membership and candidate scoring, including
empty results. Private execution enforces field Use and document selection.

Raw vector-only indexing also needs an explicit field definition. Do not guess
that its vector plane is `body`, a materialized scalar or a source-path alias.
Restricted public query routes stay gated until their other selection and
disclosure boundaries are complete. This increment does not complete any of the
three foundation objectives.

## Evidence

`tests/protobuf_semantics.rs` checks inferred-name collisions and the typed
binding's canonical validation. The checked-in vector-binding descriptor fixture
covers explicit ProtoMolt naming/dimensions, scalar aliases and all three
reserved names. `tests/mapped_ingest.rs` checks collisions in all eight configured
column families. A node unit test checks active store tables independently of
startup declarations. Existing mapping, unsigned-type and ingest tests exercise
the unchanged extraction and fingerprint rules.

Validation of this change passed 464 library tests, 639 integration tests across
111 targets, and 12 embedded tests (1,115 passed, one existing ignored test).
The descriptor fixture regenerates byte-for-byte from its checked-in source.
All five Android/iOS target checks, the tests/examples compile check, formatting,
vendored-proto identity and diff checks passed. Descriptor comparison against
`4a58c9e` confirms exactly the new plan field and vector-binding message; every
existing protobuf declaration is unchanged.

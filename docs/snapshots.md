# Snapshot repositories

Landed 2026-09-04. A node can publish its shard as a directory of hashed
artifacts and pull such a directory back from a NAS path, an HTTP(S)
server, or another node — without an operator holding the files. This
is the way a catalog reaches a shard from outside its own log.

## The repository

`NodeService.ExportSnapshot(directory)` flushes the shard and copies its
current generation into `directory`, which must be empty (a non-empty
one is refused naming its entry count). What lands there is the shard's
segment catalog (`docs/immutable-segments.md`):

```
catalog/segments.json
catalog/segments/<id>/segment.json
catalog/segments/<id>/vector.index
catalog/segments/<id>/...
vectors.f32, live-docs.bin, vector.index (when kept)
snapshot-manifest.json
```

A repository is the catalog tree under `catalog/` plus the shard-level
sidecars the node keeps beside the catalog (the serving live bitmap and exact-vector
copy; a plain vector image when the shard had one before its first
document).

`snapshot-manifest.json` (`snapshot_repository::RepositoryManifest`,
format 1) records:

- `layout`, the provider descriptor (`backend_kind`,
  `scoring_fingerprint`, `dim`), `slot_offset`, `collection`;
- `vector_rows`, `document_rows`, `live_rows`, and the per-field
  `analysis_fingerprints`;
- the WAL cutoff the artifacts contain — `wal_generation`,
  `wal_high_watermark`, `wal_clocked` — every record at or before that
  clock is in the image, none after it, and `wal_log_id`, the random
  identity of the log that clock counts in (empty exactly when
  `wal_clocked` is false);
- `wal_first_log_id`, when it is known: the first log of the exported shard.
  A shard without rows that gets the image names it from then on, unless the
  control plane knows it already. That one, and one that has rows, keeps its own;
- `unsealed_rows`, when there are any: how many rows of the shard the image
  lacks, because one of them has a document and still waits for its vector;
- `artifacts`: each file's repository-relative path, byte size, and
  lower-case hex SHA-256.

The file is written last, with fsync, and the export response reports
its own SHA-256 (`manifest_sha256`) — the value a later install can pin.
The manifest encodes deterministically (fixed field order, one trailing
newline), so a manifest that reaches a node as a protobuf frame hashes
to the same digest as the file it was written from.

**The copy holds the seal mutex and shard state read lock.** Queries proceed;
mutation and catalog publication wait. After acquiring both locks, export
checks an internal flag proving the current state was flushed and, when a WAL
exists, that it is clean. A write between flush and copy or a fresh unsealed
tail triggers one more flush, with the writes held off until the copy is
done. The copy then takes the rows that are sealed. That is every row, unless
a document still waits for its vector: this row and the ones behind it stay
in the shard, the manifest counts them in `unsealed_rows`, and
`HealthResponse.open_rows` of the shard names them. A replica gets
them from the log once they are sealed. For an image with every row, send the
vector, or delete the document (on a shard that has held no vector, call
`Flush` to seal it without one), and export again.
A shard that has not sealed a row yet refuses with `FAILED_PRECONDITION`.
The same check protects shards without WAL; their cutoff is zero with
`wal_clocked=false`. `copy_millis` includes lock acquisition and any additional flush retries.
Budget one read plus one write of the generation at the disk's copy rate.

A bound, zero-row generation can export and install before any provider image
exists. Its identity travels in an empty BM25 image or a format 2 segment
catalog. See [empty generation bindings](empty-generation-binding.md) for
validation, recovery and downgrade restrictions. Segment installs also check
the whole-shard FP32 shape against provider images before replacing live data.

A NAS path is the intended repository: export to it from the primary,
install from it on every replica, keep it as the base image a
`replication::sync_once` catch-up resumes from. Nothing in the format
is specific to a filesystem, which is what the HTTP source is for.

## Installing from a repository

`NodeService.InstallSnapshotFrom(source, expected_manifest_sha256?,
bearer_token?, accept_record_loss?)` takes one of three sources:

| source | what the node does |
|---|---|
| `directory` | reads the manifest and copies every artifact into its staging generation directory (`<index>.snap-tmp/`) |
| `url` | GETs `<url>/snapshot-manifest.json`, then each artifact by `GET <url>/<file>`; an artifact whose transfer breaks or stalls resumes with `Range: bytes=<staged>-` (206 with a matching `Content-Range`; a 200 restarts it) up to eight attempts, with a growing wait between them; no artifact is staged past the size the manifest declares for it; `bearer_token` goes out as `Authorization: Bearer` on every request |
| `peer_addr` | opens the peer's `StreamSnapshot` and writes the frames to staging: the manifest first, then each artifact's bytes in manifest order, counted against the manifest |

Then, before the live shard is touched: every staged artifact is hashed
and compared to the manifest's size and SHA-256 (the first mismatch is
refused naming the artifact and both values); the manifest's digest is
compared to `expected_manifest_sha256` when one was given; the
manifest's `slot_offset` and `collection` must be this shard's (a
repository describes one shard); and the layout must be
`segments`. The response carries the manifest, so the caller knows the
WAL cutoff the image contains. The streamed `InstallSnapshot` RPC carries
a bare provider image and refuses `UNIMPLEMENTED` by name; repositories
install through `InstallSnapshotFrom`.

The install swaps images as a whole. The staged catalog is opened and
validated (the catalog verifies its own per-segment hashes and
fingerprints), and the provider identity is checked: a foreign backend kind
or another scoring fingerprint refuses `FAILED_PRECONDITION` naming both.
Then, under the write lock:

1. The log that the shard has from this image on is started in the staging
   directory: a fresh generation with a snapshot marker, so the image is
   recorded as preexisting state that the log does not contain
   (`docs/resharding.md`). Everything in the directory is synced.
2. The directory is renamed to `<index>.snap-install/`. This decides: before
   it the shard has the old image, from here on the new one.
3. The live catalog is renamed to `<index>.segments.snap-old` and the staged
   one to `<index>.segments/`. The shard-level sidecars and the log's new
   generation are moved after it, and a sidecar that the image does not have
   is removed.
4. The shard opens the new files exactly as it does at start, the moves are
   synced, and `<index>.snap-install/` goes.

A node that stops before step 2 comes back with the old image, and the staged
one is removed at the next open. One that stops
after it makes the moves that are left at the next open, before it reads
anything of the shard (`end_interrupted_install`), and comes back with the
new image. When the disk fails in between, this process still serves the old
image, and it refuses writes, flushes and exports until the node starts again. A build
without step 2 could leave a catalog renamed away with nothing in its place;
`recover_segments_swap` still ends that at the next open.

### A backup on a shard that has copies

Installing a backup on a primary gives it a log that names none of its
copies' logs, also when the shard was new and its copies hold no row (the
vector backend's record is enough). Nothing then shows that a copy lacks
nothing the backup lacks: it may hold rows that the restore cut. So the plan
sends the copy no image and no search, and names it in `refused_actions` with
the restore as the likely reason. The copy keeps its files, and an operator can
still force it to lead. An image that was on its way already is refused by the
copy's node, which reports the copy as not ready then. For each copy, once its
rows are not needed: stop the shard there, move its files away, and run
`pipestream-search give-up-copy --data-dir=DIR --collection=NAME --shard=ID`
on that node. The node then takes the primary's image and the copy is ready
again. To skip that step, load the backup before the copies are made.
Releases before this one let the image go over such a copy.

### `StreamSnapshot`

`NodeService.StreamSnapshot` is the peer side of `peer_addr`: the node
exports into a private staging directory (`<index>.snap-export-<pid>-<n>/`)
under its read lock exactly as `ExportSnapshot` does, releases the lock,
streams the manifest frame and then the artifacts in 1 MiB chunks, and
deletes the staging directory when the stream ends (stray ones are
removed at the next open). The lock is held for the local copy, never
for the network transfer; the price is one transient extra copy of the
generation on the exporting node's disk.

### Catch-up from the cutoff

The manifest's cutoff is exactly where replication resumes: a replica
installed from the repository and then driven by
`replication::sync_once` with a cursor of `{wal_generation,
clock: wal_high_watermark, log_id: wal_log_id}` receives the primary's tail after the image
and nothing before it (a replay of the image's own records would refuse
as a vector gap or a partial batch, by the existing positional-tip
rule). `docs/cluster-control.md` "Replica bootstrap" is that sequence
run by a node worker.

## HTTP(S) client

The `url` source is hyper's HTTP/1.1 client over hyper-util's connector,
the client tonic already links; `http-body-util` streams the body to
disk frame by frame. HTTPS goes through `hyper-rustls` over rustls 0.23
with the provider the process selects for all its TLS, aws-lc-rs
(`docs/security.md`, "Crypto provider"); there is no second TLS stack.
The trust store is the public web
roots (`webpki-roots`) plus the cluster CA installed with `--tls-ca`
(`docs/security.md`), parsed with `rustls-pki-types`, so a repository
behind an internal certificate is reachable without pointing the node
at a public CA. The client presents no certificate; the bearer is the
credential. Every one of these dependencies sits behind `net` (hyper,
http-body-util) or `tls` (hyper-rustls, webpki-roots, rustls,
rustls-pki-types); the embedded crate links none of them
(`tests/security.rs` gates the tree). A build without `tls` refuses an
https URL by name; a build without `net` refuses `url` and `peer_addr`
and still installs from a directory.

The client bounds what a repository can make a node do:

- **Size.** An artifact is never staged past the size its manifest
  entry declares. A response whose `Content-Length` is more than the
  response can add to the artifact (the bytes still missing, plus any
  a 206 that starts early repeats; the whole size when a 200 restarts
  it) is refused before a byte of it is written. A body with no
  declared length is cut off at the first frame that would pass that
  size, and that frame is not written. Either is `INVALID_ARGUMENT`
  and is not retried.
- **Time.** A request has 30 seconds to resolve its host, connect,
  finish its TLS handshake and deliver the response head. Inside
  that, the TCP connects get 10 seconds, split evenly across the
  host's addresses of one family (the other family gets 10 seconds
  of its own and starts at most 300 ms after the first), so one dead
  address leaves time for the next. A body that delivers nothing for
  30 seconds is abandoned. For an artifact each of these ends the
  attempt the way a broken connection does, so the next attempt
  resumes from the staged bytes. The manifest is requested once,
  under the same limits.
- **Spacing.** The second attempt at an artifact waits 0.5 seconds,
  and each later attempt waits twice as long as the one before, up to
  30 seconds: 0.5, 1, 2, 4, 8, 16, 30.

A repository that accepts connections and never answers fails the
install at the manifest after 30 seconds; a host whose one address
never completes a connect, after 10. An artifact whose requests stop
being answered fails it 301.5 seconds after its first attempt (eight
30-second timeouts and 61.5 seconds of waits), or 141.5 seconds when
its connects stop completing.

The time limits are per request and per frame. A repository that
delivers a few bytes inside every 30-second window is not cut off, and
no limit bounds the whole install.

Refusals name their cause: HTTP 401/403 as `UNAUTHENTICATED` ("bearer_token
missing or wrong?"), 404 as `NOT_FOUND`, any other status as
`UNAVAILABLE` with the status, a scheme other than http/https as
`INVALID_ARGUMENT`, a TLS failure with the TLS error text and no
status, a body longer than the manifest declares as `INVALID_ARGUMENT`
with the declared size, an artifact that never completes with the
attempt count and the last error (a timeout reads "tcp connect error:
deadline has elapsed", "no response within 30 s" or "no body bytes for
30 s"). Nothing is installed on any refusal, and the staging directory
is removed.

## Costs

- Disk: an export is one extra copy of the generation at the
  repository; a `StreamSnapshot` is one transient copy on the exporting
  node; an install stages one copy before the rename (the client stream
  always did). None of it grows postings or resident memory.
- Locks: the copy holds the read lock (writes wait, queries do not);
  the segment swap and the generation rename hold the write lock for
  the renames and the reopen only.
- Hashing: every artifact is hashed once on export (during the copy)
  and once on install (before the swap), with the crate's own SHA-256.

## Tests

`tests/snapshot_repository.rs`: the export's manifest matches the files
and the response's digest, and a non-empty directory or a shard without
a path refuses; an install from a directory equals the source bitwise
(vector Search, BM25 with facets and a filter, health counts), survives
a reopen from disk, and the refusal table — a flipped byte names the
artifact and its digest, a truncated one its size, the wrong manifest
digest, a missing repository, an empty request, another shard's slot
offset — leaves the target empty with no staging behind; a peer install
equals and leaves no export staging on the peer; a URL install over a
hand-rolled HTTP/1.1 file server equals, resumes with a `Range` request
after the server drops the first artifact at 64 KiB, and refuses a
missing bearer (401), a missing artifact (404), and an `ftp` URL; the
segment layout exports, installs, reopens, installs from a peer, and
refuses both layout mixes; a shard seeded with another calibration
refuses the image from every source naming both fingerprints; and
`sync_once` from the manifest's cutoff catches a replica up to a primary
that kept ingesting, idempotently. `tests/snapshot_https.rs` serves the
same file server under TLS from the test certificates: the install
completes and resumes under the cluster CA, a host the certificate does
not name fails the handshake without an HTTP status, and the wrong
bearer is the same 401. `src/snapshot/fetch_tests.rs` runs the fetch
against a scripted in-memory repository on Tokio's paused clock, so the
times are exact and no test waits: a body past the manifest's size is
refused with nothing beyond that size staged (with and without a
declared length, on a first and on a resumed transfer), a 200 to a
`Range` request restarts the artifact and a 206 that starts early fills
it exactly, an artifact that is never answered costs 30 seconds an
attempt and 301.5 seconds in all, a body that goes quiet is abandoned at
30 seconds and resumed with a `Range` request, a slow body that keeps
arriving is left alone, the waits between attempts are 0.5 to 30
seconds, a manifest request that is not answered or goes quiet fails at
30 seconds without a second request, and every connection the fetch
gave up on is closed while the client is still alive. One more test
uses real sockets on the same paused clock, on Linux only: a loopback
listener that never accepts and whose queue is full, so the kernel
drops every connect. Over http and https the manifest fails at 10
seconds and an artifact at 141.5. The split of the 10 seconds across
several addresses is hyper-util's and has no test here.
`src/snapshot/http.rs` unit-tests the request builder and the HTTPS
connector; `src/snapshot_repository.rs` the manifest encoding, path
validation, and verification.

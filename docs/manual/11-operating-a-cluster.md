# Operating a cluster

## Nodes and the coordinator

One binary, three roles: `node`, `coordinator`, `both`. A node serves one gRPC
listener per shard. A coordinator keeps one lazily established HTTP/2 channel per
node address, multiplexes every concurrent query over it, and reconnects on its
own after a node restart.

`SearchService.ClusterHealth` fans health out to every primary and every
configured replica and reports per-target reachability. An unreachable node is a
reported outcome, not a request failure. It also reports the live topology
generation and, when the reachable shards do not score in one space, names each
provider kind and scoring fingerprint seen and which shards serve them. A fleet
in that state is rejected on search and routed ingest until it is repaired.

Each target and the fleet carry a `HealthStatus`: `OK`, `WARN` or `CRITICAL`. A
target the probe cannot reach is CRITICAL. A reachable target is WARN while a
query issue stands against its shard (a timeout, an unavailable shard, or a
replica that answered for it), and returns to OK once the shard's primary has
answered both a health probe and a query cleanly. The fleet takes the worst
status among its targets, except that a shard with one reachable copy is WARN.

Useful settings:

- `--max-k` (default 10000) is the coordinator's heap guardrail. `k = 0` on any
  route selects it; a `k` above it is rejected, not clamped. `--max-k=0` is
  itself rejected, since it would reject every query.
- `--shard-timeout-ms` and `--query-timeout-ms` (120000 each) are the safety
  timeouts on one query's entire per-shard attempt and on the whole query. A
  shard that exceeds its timeout is left out of a `QUERY_STATUS_WARN` answer
  that names it. With `--allow-partial-results=false`, or
  `allow_partial_results = false` on the request, it fails the query with
  DEADLINE_EXCEEDED instead. They are a guard against a shard that never
  answers, not a latency control; see `docs/query-status.md`.
- `--version-check-timeout-ms` (250) is how long a search waits for a shard that
  its filter rules out to say whether its cached word counts still hold. A frozen
  machine costs such a search no more than this, and the answer stays whole.
- `--result-memory-mib` (512) is what one coordinator or relay process keeps in
  memory for the document identities and texts of the rows that its streamed
  vector searches collect. One search may hold up to 256 MiB of each. All
  searches of the process share this limit, from the moment the coordinator
  reads the rows until the request is answered, and one that finds no room is
  refused with RESOURCE_EXHAUSTED, naming the flag, and the address when it is
  a relay that has no room. The first MiB of each vector search is not counted,
  so ordinary searches are answered even while large ones hold it all. A
  request with several vector parts gets one free MiB for each. Not counted: messages that are still arriving, answers on
  their way to the client, and searches that get one answer per shard. Bytes
  are counted as they are encoded. In memory a row with a short document key
  takes some 60 bytes for its identity where about 25 are counted. The
  `turbovec_result_memory_*` metrics show the limit, what is held and how many
  searches were refused.
- `--stream-backlog-mib` (256) is what one node process keeps in memory for
  results that clients have not read yet. A scan never waits for its client,
  because it holds its shard's lock and every write would wait with it. What
  the client has not read waits in memory instead, and no search fails for that
  as long as its client reads:
  - A scan that knows how much its caller keeps takes the rows that better ones
    push out of the answer back out of what waits. It leaves no more than
    about twice the answer behind, or 256 KiB when that is more.
  - A search whose answer has more than 256 KiB, such as a stream of every row
    of a shard, starts only when the budget has room for that answer, or half
    of the budget for a larger one. It waits its turn before it scans, with no
    thread and no lock. Smaller answers start at once, whatever the budget
    says, and so does a search with access limits: its caller reads no
    shard's rows before all its shards have started, so one that waited could
    be waiting for the others.
  - When more is in use than the budget allows, or a search waits for room, a
    client that has taken nothing for 30 seconds loses its stream, with
    RESOURCE_EXHAUSTED. A client that reads keeps it, however slow it is. The
    time that a search with access limits waits for its other shards to start
    does not count.

  A scan that runs is not held back, so the memory can go over the budget by
  what the running scans still find: at most 12 bytes for each row of a shard,
  20 in a search that keeps documents, and the rows' identities where the
  stream carries them. Lower the budget on a machine with little memory.
- `--http2-keepalive-ms` (10000) and `--http2-keepalive-timeout-ms` (20000) are
  how every listener notices that a client's machine is gone: it pings each
  connection and closes the ones that do not answer in time. A client that is
  alive answers by itself, however slowly it reads.

  The other way round, a coordinator, a node or a tool finds out within about ten
  seconds that a connection it has open is dead: the machine at the other end lost its
  power, or a firewall forgot the connection. When nothing has come for four seconds,
  it asks the same peer over a second connection. If that one gets an answer and the
  first stays silent for some seconds more, it is given up, its calls fail, and the
  next call dials again. If neither gets one, the line can just be cut off for a while,
  and the connection is kept until a ping has been without an answer for 20 seconds (a
  node: `--http2-keepalive-timeout-ms`). A slow line is never given up
  for being slow, as long as this machine can see that its bytes arrive. A tunnel or a
  proxy hides that: it takes megabytes at once and passes them on slowly. After much was
  sent, the connection gets the time that a line of 32 KB a second needs for it, but no
  more than those 20 seconds for a ping. So a message that such a line needs longer for
  fails; raise the limit then, or send smaller messages. A connection that dies behind a
  proxy just after much was sent is found out within that limit instead of ten seconds.
- `--hedge-delay-ms` (0 is off) sends a second identical search to a shard's
  replica when the shard is still running after the delay, and the first success
  wins. Search is exact, so either copy returns identical results. This is stall
  insurance, not a latency optimization: set the delay above the healthy p99.
  Against a stalled node it improved fleet p99 by 26 to 37 percent;
  on a healthy bandwidth-bound fleet it cost 25 to 40 percent
  throughput, because the timer trips on ordinary bottleneck shards and the
  duplicate scan compounds the saturation it was meant to escape.
- `--floor-sharing` (default true) turns cross-shard cutoff sharing on and off.
  `--floor-delta`, `--floor-warmup-chunks`, and `--floor-min-interval-ms` reduce
  how many cutoff messages cross the network. None of them can change results: a
  delayed or skipped raise only defers pruning.
- `--block-max` (default true) enables lexical pruning; `false` forces the
  exhaustive scorer for an A/B. Results are identical either way.
- `--stream-search` (default true) has shards stream the rows above a shared
  cutoff for single vector searches; `false` asks each shard for one answer.
  An exact scan returns the same rows either way; a graph walk follows
  `--stream-hnsw`.
- `--stream-hnsw` (default true) does the same for searches that walk an HNSW
  graph, whose shards then widen their unsettled walks together. It needs
  `--stream-search`; `false` asks each shard for one answer, and each shard
  widens on its own. The two can return slightly different rows: widening
  together scores far fewer rows and finds slightly less (`docs/hnsw.md`,
  "Widening together").
- `--bm25-stream` (default true) uses the coordinator-owned lexical candidate
  stream; `false` is the exact unary A/B route.
- `--max-message-mib` (default 256) caps gRPC messages in both directions.
- `--max-search-message-mib` (default 4) caps the request of a public call
  that carries a query. Routed ingest, `PlanIndex`, `DescribeSchema` and
  `OptimizeDensePolicy` keep `--max-message-mib`. It cannot be set above
  `--max-message-mib`.
- `--max-concurrent-streams` (default 256) caps the HTTP/2 streams one
  connection to the coordinator listener holds open at once.

Every flag also reads one environment variable, `PIPESTREAM_SEARCH_` plus the
flag in upper case with underscores (`--shard-map-reload-ms` reads
`PIPESTREAM_SEARCH_SHARD_MAP_RELOAD_MS`), and a config-file key with
underscores. Settings resolve CLI flag, environment variable, config file,
built-in default.

## Open files

A shard with a write-ahead log keeps one file open for each of the log's
buckets, and up to two beside them. With the default 64 buckets that is:

| The shard | Files open |
|---|---|
| is at rest | 65 or 66 |
| makes its log durable (`Flush`, a seal) | up to 132 |
| is compacted while it takes writes and flushes | up to 264 |

Segments and vector images are mapped, not held open, so their number does not
count. Connections do: one for each client, peer node and coordinator.

A copy that follows the shard reads its log, and each such read opens the log's
files (66) once more for a moment. With one or two copies the numbers above still
hold; three that read while the shard is compacted under writes brought it to 328.

A shell, systemd or a container usually starts a process with a soft limit of
1,024 open files, which a node reaches with fifteen shards at rest or four busy
ones. Past the limit, flushes and new connections fail with `Too many open
files`, and a shard that cannot open a file of its log goes on without the log
(see `retiring the log` on standard error). A serving process and the console
therefore raise their soft limit to the hard limit when they start, and say on
standard error how many files they may hold. A node also warns when its
configured shards may need more; shards that a control plane places on it later
are not part of that sum. Then raise the hard limit (`LimitNOFILE=` under
systemd, `--ulimit nofile=` for a container), or create the logs with fewer
buckets (`--wal-buckets`).

## When a process panics

A panic in a serving `pipestream-search` process ends the process, in every
role and on every thread, with the one exception below. Standard error gets Rust's panic report (the message,
the source location, and a backtrace when `RUST_BACKTRACE=1`), then the line
`a panic ends the serving process: aborting so the supervisor restarts it`, and
the process aborts. It dies on `SIGABRT` (a shell shows status 134, systemd
`status=6/ABRT`), without unwinding and without the shutdown flush. As process
1 of a container, which is how the image's entry point runs it unless the
runtime adds an init (`docker run --init`), the kernel does not deliver a
process its own abort signal; the C library then stops on a faulting
instruction, and the container exits with status 139 (`SIGSEGV`) instead.

A panic means an invariant did not hold, or a storage step could neither finish
nor be undone. The process does not serve past one. Unwinding would end one
request and leave the rest of the process up: a state lock held for writing at
the panic stays poisoned, every later request that takes it panics on the
poison, and the process keeps its listeners and its lease, so nothing would
restart it.

The policy has one exception: a panic that the text analysis library contains.
The library catches a panic in one of its analysis steps (an annotator, a
filter, a projection, a step of its scheduler) and tells the process so on the
thread that panicked, which is the thread the step ran on, its own workers
included. That panic is reported on standard error as usual, followed by
`the analysis library contains this panic: the one document or query fails, the
process keeps serving`, and the process goes on. No engine lock is held while
the library analyzes text, so nothing is left poisoned.

Usually the ingest of that document fails, or the query returns an error. In
three cases the library recovers and the request succeeds anyway: a panic while
it works out a result's provenance, a panic in a batch whose rerun of the one
document succeeds, and a panic in a spliced run whose rerun of the whole
document succeeds. The notice still appears for those.

Every other panic still aborts: one in the engine's own code around the
library, and one on a thread that an annotator starts for itself, which the
library does not watch.

Run every serving process under a supervisor that restarts it after an abnormal
exit (`Restart=on-failure` under systemd, a restart policy on a container). The
restart is a restart after a crash: each shard opens from what is durable.
`Flush` is the durability point, so rows ingested since the last acknowledged
`Flush` are not promised: the tail that was never sealed is lost, and only
rows already published, by a tail seal or by a `Flush` the abort cut short
before its acknowledgement, can outlast it. The open treats whatever the abort
interrupted as it treats a crash at that point.

A supervisor also bounds restarts. systemd by default gives up on a unit that
starts more than five times in ten seconds, which a panic at every start, or a
client that retries a request that panics, can reach. Set `RestartSec` and the
start limit (`StartLimitBurst`, `StartLimitIntervalSec`) for how a crash loop
should look on your hosts.

An abort writes a core file where the host keeps them, and a serving process
can be large. Set the core limit on purpose (`LimitCORE=0` under systemd,
`ulimit -c 0` in a shell) unless you want the file.

A request that reaches a panic is a bug: report it with the panic report from
standard error. Until it is fixed, every such request ends the process it
reaches, and the supervisor's restart count shows it.

The policy is the serving process's own. The operator subcommands (`raft-*`,
`configure-backend`, `calibrate`) run one call and exit, and keep Rust's
default. The `console` binary installs the policy too: it holds no shard and
no lease, but a panic under its channel or health-cache lock would leave the
routes that take that lock failing while it still listens. The embedded
runtime installs nothing: its mobile bridge answers a panic as an internal
error, and the host app decides what follows.

## Replicas

A shard-map entry may name a `replica` serving the same data. On a primary error
the coordinator fails over to it. With a shard map containing replicas,
`--replica-sync-ms` (default 1000) tails each primary's fully clocked
write-ahead log into its replica, with cursors persisted next to the map
(`--replica-state`). A log generation rotation requires installing the new base
snapshot instead of a guess at missing history.

## The shard map and topology generations

`--shard-map=<file>` replaces `--nodes` on the coordinator; passing both is an
error. The file has a `generation` number and, per shard, the primary address,
an optional replica, the slot base, and the stable-key hash range.
`--shard-map-reload-ms` polls for complete newer maps and swaps one immutable
snapshot; an in-flight query keeps the map it started on.

Every `Query` response reports the generation it was served from. Set
`required_topology_generation` to fail before analysis and fan-out when the
generation is not the one you expect, so a retry cannot silently cross a
cutover. Routed ingest requires the generation explicitly and rejects zero.

`FreezeTopologyWrites`, `PublishTopology`, and `AbortTopologyCutover` are the
cutover handshake. Freeze waits for every routed write in the required
generation, then blocks new writes while queries continue. The opaque token
proves this process owns the freeze. If publication fails after the map is
durable, writes stay frozen: restart from the durable map or retry publication
and do not reopen the old generation and losing a tail.

## Relay coordinators

`--relay` on a coordinator makes it serve the node-facing surface over
its shard set and present itself to a parent coordinator as one shard,
which is how a root stands over thousands of shards with a level in
between. A relay serves `StreamSearch`, `TermStats`, and `Health` and
refuses every other node route by name; it takes one unnamed collection
on a dedicated endpoint, needs children with contiguous slot ranges, and
under a placement tree serves one leaf. Its statistics epoch is a token
bound to its children's epochs and to the map revision it was issued
under; a parent that holds an older token is refused and refetches.
Reference: `docs/relay-coordinators.md`.

## Splits, merges, and resharding

Records are routed to write-ahead-log bucket files by the same partition
function a split uses, so a split into at most `--wal-buckets` children hands
each child a contiguous set of bucket files without re-hashing a record. Finer
splits still work and repartition every record.

Enforced rules:

- One provider configuration per split or merge. Merging requires the same
  provider configuration byte for byte, and identical bucket counts across all
  inputs. Shards
  with no locked provider state cannot be resharded, because their scores cannot
  be certified comparable.
- Ids are generation-scoped. Children reassign dense local slots in original id
  order and take their slot base from the new shard map. Parent ids do not leak
  into a child.
- The shard map is the id-to-shard authority. A flip is metadata, not a data
  move.
- A split can be keyed by the placement code a row carries instead of the
  stable-key hash (chapter 10, `docs/placement.md`): one child per code or
  code range, a `default` child for rows with no code, and no CEL at replay.
  `SearchService.PlanPlacement` reports, per shard and leaf, what a proposed
  tree would move before any split runs.
- A shard without a log can serve but can only be rebuilt, not split or merged.
- Resharding requires full history. A generation that began from a snapshot
  install records that in its manifest, and the reshard tool rejects it. Such
  shards serve normally.

The offline flow is snapshot, replay the log written after it, then swap the
reshaped images in and point the coordinator at the new topology. The hitless
1-to-N flow partitions by stable product keys, tails while the parent serves,
and performs a freeze, catch-up, and map-publish cutover.

## Cluster control

Optional, and enabled by giving the coordinator a shard map with a generation number
plus a durable state path (`--control-state`). Every shard-map entry then needs
a complete gap-free hash range.

Nodes register with `--node-id`, `--control-addr`, `--failure-domain`, and
`--data-dir`, renew a lease, report every shard under its own listener, and run
a worker that executes placement actions. `--advertise-addr` is required when a
shard listener binds `0.0.0.0`. `--replica-listen` with port 0 lets the OS
choose, and the bound port is remembered across restarts.

Upgrade the coordinator that holds the control state before its nodes, or
together with them. A node times its lease renewals from the lease length
the control plane states and does not take a lease from a control plane too
old to state one: it logs that the lease states no length and registers again
each second without serving its placed shards.

Every lease renewal carries the node's observed scan rate (encoded
index bytes per second of kernel time, over its last scans) with its
observation time and sample count, and the node's residency: a phone
declares `DEVICE` and is never a source or a destination of any plan.
`ClusterControl.PlanBalance` is a read-only dry run that reports the
whole-shard moves that would lower the slowest node's estimated scan
time, with every excluded node and its reason (`docs/bandwidth-budget.md`).

Policy settings and defaults: `--control-reconcile-ms` 1000,
`--control-lease-ms` 15000, `--control-replication-factor` 2 (the primary
included), `--control-split-rows` 25000000, `--control-merge-rows` 2000000,
`--control-compact-segments` 8, `--control-compact-tombstone-ppm` 100000 (10
percent). A lease under 1000 ms, a replication factor of 0, a tombstone
threshold above 1000000, or a non-positive rows or segments setting is rejected
at startup.

Placement actions are `COPY_REPLICA`, `DROP_REPLICA`, `PROMOTE_REPLICA`,
`SPLIT_SHARD`, `MERGE_SHARDS`, and `COMPACT_SHARD`. Completion is the commit
point: it validates the assigned node, target generation, scoring and analysis
identity, row conservation, a tombstone-free dense rewrite, and exact hash-range
tiling. Invalid or partial output keeps the action and the live topology
unchanged. Only a complete gap-free topology is published, and rollback restores
a historical route set as a new, monotonically increasing generation.

A replica copy is idempotent across a crash at any point: place, install from
the primary's snapshot stream, catch up until the source's watermark is within
`--replica-lag-bound`, then complete with counts that match the source. A source
under continuous ingest is not fully up to date, so give that bound a value.
A stale copy is not completed. Run either the node worker's follow loop or the
coordinator's `--replica-sync-ms` loop for a pair, not both.

An online shard split builds two children from the source's own log by stable-key
range, places them on fresh listeners, tails them by key, fences the source for
the final drain, completes with the children as primaries, and takes the source
out of service. Ingest routed by the old topology between the fence and publication is
rejected, not lost. Queries keep answering throughout.

Placement prefers a different failure domain, then lower disk use. The reconciler
fills replication deficits and can move one large primary when active nodes
differ by at least 15 percentage points of disk use.

Lease credentials are returned only to the node that registered; they are not
part of a published plan.

Run one control service at a time. Each control state has an identity, and a
node follows one state: after it has taken a plan of a new one, it takes no plan
of the old one again, also after a restart (it keeps the identities in
`control-states.toml` under its collection's root). So turn the old service off
before a new one starts. A state file restored from a backup keeps its identity
but is behind what the nodes have seen: they refuse its plans, and each shard's
health says why in `plan_refused`, until their agents start again. Start every
node again after a restore. The primary copy of a shard refuses an image laid
over it by hand with `InstallSnapshotFrom`; drain its node or force another copy
to be the primary first. See `docs/cluster-control.md`, "Which copy takes
writes".

## The console

The `console` binary is the operator's front end: a loopback HTTP
server that transcodes proto3 JSON to the cluster's gRPC and serves a
search page and a dashboard. It holds the TLS material and the bearer
token, so a browser carries neither. The dashboard shows the live
metrics stream, the runtime knobs, the shard map with each shard's
placement group and any relay in it, the recent queries, and the two
dry runs: a proposed placement tree evaluated over the live documents
(`PlanPlacement`), and the balance plan from each node's observed scan
rate (`PlanBalance`, the one cluster-control method the console
exposes). Neither dry run moves anything. Reference:
`docs/console-facade.md`.

## Metrics

`--metrics-listen=host:port` exposes Prometheus text. It is off by default; the
counters still count when it is unset.

It is plain HTTP with no authentication, on its own listener. TLS and bearer
principals cover the gRPC listeners, not this one. Bind it to loopback or a
private scrape network, and leave it unset on a host with no such interface.

Series: `turbovec_requests_total{rpc}`, `turbovec_requests_in_flight{rpc}`,
`turbovec_request_duration_seconds` as bucket, sum, and count with `{rpc}` and,
on streaming routes, `{phase}`, `turbovec_request_errors_total{rpc,code}`, the
scan counters, the ingest counters, and per-shard gauges labeled by slot offset.
Alert on `turbovec_shard_cannot_log_seconds` above 0: the shard refuses every
write until its log can be written again, most often for want of disk space or
of free files.

Requests count at arrival, so a shard erroring under load shows as traffic
and not as silence. One arrival is one count however many layers it passes
through. Histogram buckets are fixed and identical for every route, from 1 ms to
10 s plus an infinity bucket, compared in integer nanoseconds.

Streaming routes include a `phase` label: `first_response` is arrival to the first
message given to the transport, `complete` is arrival to the stream's terminal
event. Both phases count every request, so a `sum by (rpc)` over a streaming
route sums two phases. Select the phase you mean.

Error codes are labeled individually, with an `other` bucket that groups
cancelled, unknown, already-exists, aborted, out-of-range, unimplemented, and
data-loss, including a dropped handler or stream. Every route-and-code row is
declared up front, so a `rate()` does not start from an absent series. Arrivals
minus errors is the success count.

Gauges are sampled at scrape time from live shard state, so they cannot go
stale. In-flight is the exception: arrivals minus departures.

There are, by design, no per-principal or per-collection labels, and no
sidecar or fleet client latency split; that belongs to the per-request profile
blocks.

## The work queue

Cluster control does not push work at nodes. The authority computes placement
actions and publishes them in the plan; each node's worker polls the plan on its
reconcile timer, picks up the actions assigned to it, and reports back through
`CompletePlacementAction`. Actions are idempotent, so a worker that crashed
mid-action resumes from durable state on the node, and does not start over or
apply part of the work.

That shape is why an action can be long-running (a replica copy, a split, a
compaction) without holding an RPC open, and why the authority can be restarted
without losing queued work: the queue is the durable plan, not a process's
memory. `ReconcileCluster` with `dry_run` computes and returns the actions the
authority would queue without persisting them.

Reference: `docs/cluster-control.md`, `docs/resharding.md`, `docs/metrics.md`.

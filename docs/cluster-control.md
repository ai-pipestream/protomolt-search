# Durable cluster control

`ClusterControl` is an optional control service hosted beside
`SearchService`. It owns leases, capacity reports, placement decisions,
topology history, and safe publication. Query ranking and data movement remain
in the existing coordinator and node paths.

Enable it on a coordinator or `both` process with a generation-stamped shard
map and a durable state path. Every shard-map entry must have a complete,
gap-free `hash_lo`/`hash_hi` range when cluster control is enabled:

```sh
protomolt-search \
  --role=coordinator \
  --shard-map=/etc/protomolt-search/shards.toml \
  --control-state=/var/lib/protomolt-search/control.json
```

The default reconciliation interval is one second when control state is
configured. Policy flags are:

- `--control-lease-ms` (default 15000);
- `--control-replication-factor` (default 2, including the primary);
- `--control-split-rows` (default 25000000);
- `--control-merge-rows` (default 2000000 combined rows);
- `--control-compact-segments` (default 8);
- `--control-compact-tombstone-ppm` (default 100000, or 10 percent);
- `--control-reconcile-ms` (zero disables the timer but leaves manual RPCs).

Equivalent `PIPESTREAM_SEARCH_CONTROL_*` environment variables and config-file
keys are supported.

On the first start, the pristine durable store adopts the generation and route
set already loaded from the shard map. On later starts, durable state is the
authority: a newer durable generation is published before serving, while a
state file behind the live generation or conflicting at the same generation is
refused.

### Exclusive file ownership

The foundations branch acquires an exclusive OS lock on `<control-state>.lock`
before reading the JSON authority. The same open lock file is retained by every
clone and by services holding those clones. A second independent open, including
one in another process, refuses until the last holder closes. Lock ownership
survives every atomic replacement of the state file; locking the replaceable
JSON inode itself would not provide that guarantee.

The lock sidecar is persistent. Do not delete, rename or replace it while any
owner may be alive. Parent directory aliases are canonicalized to the same lock;
a symlink or special file at the state or lock leaf refuses. On Unix, newly
created lock/state/candidate files are mode 0600 and newly created container
directories are mode 0700. Bootstrap syncs each newly created directory entry.
State writes use random, exclusive-create candidates, sync before rename and
remove only their own unpublished candidate on a returned failure. They never
truncate an existing temporary file. Process exit can leave a private candidate;
recovery reads the authoritative JSON file and does not guess that an orphan
candidate committed.

This is cooperative ownership of one configured store in its operator-owned
container. It does not fence a copied state file, a noncooperating older binary,
or a separate distributed owner. Stop the old control writer before upgrading
it. Source residency and managed
activation still require their own committed enforcement protocol.

Ownership validation (2026-09-08, working tree above `60525ae`): the initial
regressions reproduced both same-process and cross-process independent opens
accepting the same live authority. The focused gate then passed 28 control tests
and 22 collection/placement tests. Coverage includes clones, repeated state-file
replacement, parent aliases, leaf symlink refusals, private file modes, abrupt
process exit, and cleanup of only the writer's own candidate.

The final combined gate passed 730 library tests and all 150 integration targets
(903 top-level passes plus one nested worker, with one existing external OpenNLP
test ignored), 13 embedded tests, two IVF tests and nine Python reference tests.
All five mobile compilation targets, tests/examples compilation, formatting,
vendored-proto and diff checks passed. All 22 proto files and the reference
fixtures remained byte-identical to `60525ae`. The 665 tracked and untracked
inputs, HEAD and dirty status matched before and after the run. Only this
validation record and the README count were added afterward. The scope reached
its 8 GiB cap; swap and OOM counters remained zero. A separate vector-engine
build was active at launch, so this is correctness evidence, not a performance
measurement.

### Persistence failures and recovery

The foundation branch distinguishes a failure before publishing a replacement
state file from an ambiguous publication. A failure before rename leaves the
prior in-memory and durable state usable. An error from rename or the following
directory sync closes that `DurableControlPlane` instance and every clone.
Later authority reads, mutations, admission and topology publication return
`FAILED_PRECONDITION` naming the uncertain persistence outcome. The configuration
collection label remains readable; it is not a current-authority decision.
The state mutex covers both the failure latch and synchronous map publication.

Collection binding and reconciliation compute a private candidate and publish
it in memory only after persistence succeeds. A late validation error, including
topology-generation overflow, cannot leave uncommitted candidate changes in the
shared state.

`DurableControlPlane::open_existing` is the explicit recovery entry point. It
requires an existing, valid state file and syncs the loaded state before use;
missing, malformed or unsupported-format state refuses instead of creating a
new history. Close every old instance and service clone, including failed ones,
before reopening; the ownership lock stays held until the last clone drops.
That drop releases it at once, also when a child process or a program that
looks at the server's open files still has the lock file open.
Preserve the intended state file and resolve storage errors before reopening it. The
legacy `open` constructor still permits initial bootstrap; that behavior must
not be used to recover missing managed authority state.

This is fail-closed handling for the existing single-authority JSON adapter.
It does not supply replicated control storage, source-owner activation,
distributed fencing or atomicity across the multiple mutations of a control
RPC. Those remain in the accepted [Raft design](raft-control-design.md).

Validation (2026-09-08, working tree above `ddfb7b6`): fault injection first
reproduced usable old memory after a post-rename failure, an uncommitted
collection binding after a pre-rename failure, and changed reconciliation
history after topology-generation overflow. The six regression tests now pass,
including strict reopen refusals and failure propagation across clones. The
newer ownership guard additionally requires closing all those clones before
recovery can open the store.
The focused gate passed 18 control tests and 23 collection/placement tests.

The full gate passed 694 library tests and all 150 integration targets (903
top-level passes plus one nested retry worker); the existing native OpenNLP
test remains ignored because it requires its external analysis service.
Embedded tests (13), IVF tests (2), protobuf reference tests (9), all five
Android/iOS compilation targets, tests/examples compilation, formatting and
vendored-proto checks passed. All 21 proto files and the original protobuf
fixtures remained byte-identical to `ddfb7b6`; 651 input hashes matched before
and after validation. Terra executed the gates and Astra reviewed raw exits,
logs and hashes. The full scope reached its 8 GiB memory limit (41,469 limit
events), with no swap or OOM events. These are correctness checks under a cap,
not performance measurements. Raw evidence uses the local
`/tmp/psearch-control-persistence-{red,red2,green,full}-*` prefixes.

## Node lifecycle

1. `RegisterNode` returns a lease token only to that node.
2. `RenewNodeLease` refreshes the deadline and capacity. Draining nodes keep
   renewing until their shards have moved. Every lease states its length
   (`NodeLease.lease_ms`, never zero) beside its deadline
   (`expires_unix_ms`). The deadline is a reading of the plane's clock, so
   a node never compares it with its own; a node times its renewals from
   the length and does not take a lease that states none (see "Upgrade
   order" below).
3. `ReportShard` publishes ready replica facts and segment/tombstone counts. The
   node numbers its reports and its completed actions together (`number`), in the
   order in which they are true. The plane notes the last number it took and
   refuses what is not above it, because the node has said otherwise since: a
   report that was long on its way could otherwise say that a shard is closed
   which takes writes again, or bring back a copy that the node has removed. The
   plane counts anew with each registration that it grants, and what the node
   said before that fails by its lease token.
4. `DrainNode` stops new placements on the node and moves its shards to other
   nodes (see "Moving a shard" below).
5. An expired primary is replaced by the newest compatible ready replica, once it
   can take no more writes (see "When a node takes writes" below).

Lease tokens are not included in `ClusterPlan`. A reused node id at a different
address is rejected while its lease is live.

Since 2026-09-04 the node side of this is real (`src/node_agent.rs`).
A node process registers when started with:

```sh
protomolt-search --role=node --config /etc/protomolt-search/host-b.toml \
  --node-id=b --control-addr=coordinator:50050 --failure-domain=rack-2 \
  --data-dir=/var/lib/protomolt-search/placed --advertise-addr=10.0.0.2:50051
```

- `--node-id` names the node; `--control-addr` is the coordinator's
  `ClusterControl` endpoint, reached through the same TLS/mTLS material
  as every cluster-internal channel (`docs/security.md`).
- `--failure-domain` goes into the capacity report; placement prefers
  another domain.
- `--data-dir` is where placed replicas live. A node runs one agent per
  collection, and each agent keeps its files under a root of its own:
  `<data-dir>/unnamed/` for the unnamed collection,
  `<data-dir>/collection/<name>/` for a named one. Shard ids are chosen
  by each collection's control plane, so two collections can both have a
  shard `s0`; their roots keep them apart. A placed shard is at
  `<root>/shards/<shard_id>/`: the shard's files (`shard`, `shard.wal/`,
  `shard.snap/` or `shard.segments/`) and `placed.toml`, the record of
  what the plan said and how far the bootstrap got. A root has to be on
  one filesystem: the agent renames directories within it. A shard id or
  a collection name that is not one plain path component (empty, `.`,
  `..`, or with a separator) is refused by name. So is a new placement
  whose shard id, or whose collection's name, differs from one already
  on the node only by letter case (`S0` beside `s0`, `Books` beside
  `books`): on a disk that ignores case, the default on macOS and
  Windows, the two would be one directory. A placed shard's log always
  names its collection; one that names none under a named root fails
  the open.

  The layout before this put every collection's shards directly under
  `<data-dir>` (`<data-dir>/<shard_id>/`, `<data-dir>/<shard_id>.split/`,
  `<data-dir>/retired/`), where collections with a shard of one id
  shared its files. A node that finds that layout ends with an error
  before any listener of its own accepts a connection, before it
  registers and before it opens a configured shard; `NodeAgent::start`
  and `set-slot-limit` fail the same way. See "Moving from the shared
  layout" below.
- `--advertise-addr=host:port` is the address the node registers and
  the host every one of its listeners is advertised under; it defaults
  to the first shard listener when that binds a concrete interface, and
  is required when the listener binds `0.0.0.0`.
- `--replica-listen=ip:port` is the interface and first port placed
  replicas listen on (port 0, the default, lets the OS choose; the port a
  replica bound is remembered in `placed.toml` and reused after a
  restart). With a fixed port, a new placement takes the lowest port from
  it up that binds and that belongs to no other shard of the node, so the
  port of a dropped copy is used again. A port belongs to a shard that is
  served, to one whose `placed.toml` names it (of any collection, open or
  not), and to one that the plan lists there: a route can still lead to it.
  The same holds for a port that the OS chooses.
  A dropped copy gives up both sockets of its port, the gRPC listener and
  the UDP signal lane. The choice looks at the TCP side only: on a port
  whose UDP side something else holds, the copy serves without the
  signal lane and says so in the log. Every placed replica has a
  listener of its own, TLS when the node's listeners have it.
- `--node-report-ms` (default 10000), `--node-reconcile-ms` (default
  2000), `--node-lease-ms` (0: the plane's policy), and
  `--replica-lag-bound` (default 0) are the loops' knobs; the
  `PIPESTREAM_SEARCH_NODE_*` environment variables and config-file keys
  match.

Each configured shard is reported under its `shard_id` (config key per
`[[shards]]` entry; `slot-<offset>` when unset), at its own listener
address, with the hash range the configuration names (`hash_lo`/`hash_hi`,
both or neither) — else the range the plane's records hold for that
shard, else the published topology's route whose primary or replica
address is this listener (`ClusterPlan.topology` carries the routes for
that). A shard with no range from any of those is not reported, and the
log says so once. The plane owns roles: a shard the plane has a record
of is reported with that record's role (a promotion or demotion
happened there); a shard it has never seen reports itself primary if
configured, replica if placed.

The loops: registration retries every second until the plane grants a
lease; a renewal is sent a third of the granted lease length after the
request that granted the lease was sent (the registration, then each
renewal), whatever the two hosts' clocks read, so the time a node takes
to start after it registers comes out of the first wait, and each
renewal's answer sets the length the next wait uses (a lease the plane
no longer holds re-registers; a renewal that fails is sent again after
a second, or a third of the last granted length if that is shorter,
because the node's shards take no more writes when the lease ends); every
served shard is reported on the timer, after
every flush, and right after registration — rows (the larger of the
vector and document tips), tombstones, bytes on disk, immutable
segments, generation, scoring and analysis fingerprints (one per text
field: zeros while no row uses it, and `unnamed` for text whose rows name
no analyzer, so that text is not taken for an unused field), ready; the
worker reads the plan every reconcile interval and executes the actions
whose `target_node_id` is this node, in plan order. A shard report names
the listener serving that shard; the lease owner vouches for its
listeners, and another node's registered address is refused. A report
that fails does not keep the node's other shards from the plane.

The plane can make a copy the primary again while its node removes it. So a
node keeps a record of each copy it removes, `<root>/removals/<shard_id>`,
until the plane knows. When it starts, and on the same timer, it looks in the
plan for a copy that it has removed and that the plane counts as ready. It
reports such a copy as not ready, and the plane promotes another. It does so
only while another active node has a ready copy. Otherwise it reports the copy
as closed: the shard stays on the routes, and searches report it as lost.

A copy whose files are missing without such a record is not reported as gone,
nor is one that could not be opened. Its disk may not be mounted, and it can
have writes that no other copy has yet. The plane goes on to count it as the
node's copy, as a closed one.

### Shards that do not open

A placed shard that does not open is closed by name, and the others of the
node are served. Its record cannot be read or is of another shard or
collection, its directory leads nowhere, something else has its port, or its
files are damaged. A node refuses to start only for what concerns all of its
placed shards: the old shared layout, or a `shards` directory that cannot be
created or read. A configured shard that does not open still fails the start.

The node logs the reason once and reports it (`ShardReplicaState.closed`), and
the plan shows it for that copy. The node does the same for a copy that the
plan has there and that is missing on its disk. Until the shard opens, the node
neither replaces nor removes its files. It tries again in every worker round
where the cause can pass: a record or directory that cannot be read, a wrong
name, a port that is taken. A shard with damaged files is tried again at the
next start of the node.

For the plane, a closed copy is one that is lost:

- A closed replica gets no searches, and another node is chosen for a new copy.
  If no node can take one, `refused_actions` names the shard and the reason.
- A closed primary stays the primary while its node holds a lease or drains.
  Another copy can lack writes that the closed one has, and would be the one
  that counts from then on. Searches go to the replica, with the warning that a
  search gives when a primary does not answer, and without a replica the shard
  is reported as lost. Writes to the shard fail. `refused_actions` names it as a
  promotion that waits, with the reason. When the lease of the node ends, a
  ready replica takes over as for every lost node. Its own node must have reported
  it since that registered last: it can have come back with another disk.
- No split, merge or copy is made from it.

If the files of a missing or closed copy are lost for good, say so on its node,
which can be running:

    pipestream-search give-up-copy --data-dir=DIR --collection=NAME --shard=ID

The command fails while anything is in the shard's place
(`<root>/shards/<shard_id>`); move that away first. It writes a removal record
and a separate give-up mark (`<root>/given_up/<shard_id>`), and the node reports
the copy as `removed` and `given_up` with its next report, also when it had
reported the removal before or the plane had the copy as not ready. Unless
another copy has all that the primary last reported, the furthest ready replica
in its log then takes over (see the moves section). While such a copy is on
record and not removed, the shard waits for it and the plan names its node. If
that node is being emptied it takes no primary and `ForcePromoteReplica` cannot
choose it either: restart its agent, which registers the node as active again,
or force another copy. What only this copy had is lost then. The command cannot count those
records, since it does not see the other copies; it says so, and the plan's
`forced_promotions` entry for the shard states the number, or that it is unknown,
once a replica has taken over.

The mark lives until the plane has the copy no more or the shard is placed on the
node again. After a lost plane state the new plane has no record of the copy, so
the node drops the mark: run `give-up-copy` again once the node has registered
with the new plane, if the shard still waits.

### A configured shard that begins anew

A node opens a configured shard with what is on its disk. When the disk is new,
or not mounted, that is nothing, and the shard begins anew. It must not stand
for the one that the cluster has: searches would find nothing, and the good
copies would take their rows from it. So every shard names the first log that
it ever had (`wal_first_log_id` in health, `ShardReplicaState.first_log_id` in a
report), which a restart and a compaction leave as it is and which a copy takes
over with the image.

- When no copy on the plane's record names the log that a configured shard began
  with, its node closes the shard and reports that (`closed`). Every call to it
  fails with `UNAVAILABLE` and the reason, and a stream of rows that is open ends
  with `FAILED_PRECONDITION`. The rules above hold: a primary stays the primary,
  because its files can be on a disk that is not mounted. Searches go to a copy
  on another node, and writes fail.
- A new shard is one of which the plane has no copy at all. It opens with the first
  report, without an operator. Until then it is closed, and takes no image either.
- The plane can have lost its records together with the disk. That it knows the new
  shard then proves nothing: as soon as a copy with rows and another first log is
  reported by another node, the shard closes, and `refused_actions` asks for
  `ForcePromoteReplica`. A copy whose node is slow to report leaves a time in which
  the new shard is open, because nothing tells it from the first one of a new
  cluster. Rows that it takes until then stay on its disk, and the operator decides
  which of the two copies counts. A shard of which another node has rows by then
  stays open, because nothing says which of the two shards is the wrong one.
- The copy with other rows keeps them, and the plane mixes the two shards nowhere:
  that copy is in no route, does not count towards `replication_factor`, and is
  removed neither after a split nor for any other reason. `refused_actions` names it
  until an operator has decided, and the shard is neither split nor merged meanwhile.
  If its rows are not needed, move its files away and run `give-up-copy` for it on its
  node. If they are the ones that count, give up the other copies, the primary first,
  and make it the primary with `ForcePromoteReplica`. A copy that comes back during a split keeps its
  rows and its place in `refused_actions`, but its name is gone, so it can only be
  given up.
- A copy refuses the image of a shard that began with another log than its own, and one
  that does not say with which log it began.
- With copies of several shards on record, a closed shard is the one that the plane's
  primary is a copy of, and an image has to bring the rows of that one. When only the
  closed shard itself is that primary and no other node has its rows, nothing says which
  one counts. Then the image does: it has to be of one of them, with all its rows and
  those of the lost copy, and the shard goes on as that one.

If the disk was not mounted, mount it and start the node again. If the files are
lost, there are three ways. A copy on another node stands in the way of the last two
as long as the plane has it on record, also when that node is closed or away. If its
files are lost as well, run `give-up-copy` for the shard there first. For a machine
that never comes back, start a node with its node id and an empty disk, and run it on
that one.

- Call `InstallSnapshotFrom` on the closed shard with another copy or a backup, also
  while it is the primary. The image must have every record that the plane knows of:
  it is that of a ready copy which has read as far as every other one, or it is from
  the log that the primary last reported and reaches that place. The shard opens with
  the next report. Any other image is refused with what it lacks. With
  `accept_record_loss` the shard takes that one as well, unless another node has a
  copy. The node asks the control plane about that just before, and refuses while it
  can't be reached. Records that are given up make the shard another one, with a first
  log of its own. If a node that nobody knew of still has them, it keeps them, the
  shard here is closed again, and the operator decides once more.
- Make a copy on another node the primary with `ForcePromoteReplica`. The shard here
  stays closed until it gets the image of that one.
- Run `give-up-copy` for it on its node. A copy on another node that has every row
  takes over, and the shard here stays closed until it gets an image. When no other
  node has a copy, it goes on as an empty shard. That one is open and takes no image.
  If a backup turns up later, stop the node, move the files of the empty shard away,
  start it, and install the backup with `accept_record_loss`.

A shard that had rows before its first log, like one that was built from files,
names none, and neither does one from a version before the names. When such a shard
comes back without its files it does name one, and is closed as well. A copy that
states no name is no copy of a shard that has one, so the two are not mixed either.
Only a new shard that has rows already stays open beside such a copy. A node
cannot tell when only the log of a shard is lost, or when an older copy of its
files is in its place.

### Upgrade order

Upgrade the control plane before its nodes, or together with them. A
node needs the lease length the plane states, and a plane built before
leases stated it sends none. Against such a plane:

- A registration is granted by the plane and not taken by the node. The
  node logs that the lease states no length, serves the placed shards it
  has, sends no report, runs no worker and registers again each second.
  Each of those registrations is a durable write on the plane with a new
  lease token, and the plane holds the node as active, so placement can
  choose it, for as long as it keeps registering.
- A renewal is extended by the plane and logged by the node as a
  failure. The node keeps the lease it holds, keeps serving, and goes on
  renewing on the last length a lease stated. This arises only when an
  older plane replaces a newer one under a running node. If that plane
  no longer holds the node's lease (the swap outlasted it, or the lease
  lapsed later), each renewal is refused and the registration that
  follows is granted and not taken: the node keeps a token the plane
  refuses, so its reports and action completions fail, while the plane
  holds it as active.

Machines can be upgraded one after the other. One that does not know the first log of
its copy yet says nothing of it, and the plane goes on as if it were the right one: the
copy stays in the route. After its upgrade the copy takes the name of the shard over
from the plan, if it is in the same log. An older copy of another shard is told apart
only once its machine is upgraded, too.

### Moving from the shared layout

The error lists everything of the old layout in the data directory and
moves nothing. It prints shell commands (`mkdir -p` for the parents,
then one `mv` each) only where the move is certain: a real directory
named by the shard id its `placed.toml` records, going to
`<root>/shards/<shard_id>`, where that target is not on disk yet, is
outside the directory and no other entry would move there. Run them
with the node stopped.

Everything else is listed with the reason, and no command:

- `<data-dir>/retired/`: the markers of configured shards a split took
  out of service. A marker names no collection, and two collections can
  each have a shard of that id, so it cannot be read from a placed
  shard. Each marker `<data-dir>/retired/<shard_id>` belongs to the
  collection whose configuration lists that configured shard; move it to
  `<root>/retired/<shard_id>` of that collection. A marker left out lets
  the split-out shard serve again.
- `<data-dir>/<shard_id>.split/`: the staging of a split that had not
  finished. Move it to `<root>/splits/<shard_id>` of the collection the
  source shard belongs to; the split goes on from it at the next tick.
  Without it, a split whose children were already placed cannot go on.
- A directory whose name is not the shard id its `placed.toml` records
  (a copy such as `backup-s0`), two directories that record the same
  shard, and a shard whose new place already exists: keep one copy (the
  one the shard id names served before) and remove the other; the move
  of the kept one is then printed.
- A link to a directory of the old layout: move the directory it leads
  to, then remove the link (a moved relative link leads nowhere). A
  link to anything else, such as a collection root on another disk, is
  not of the old layout.
- A placed shard named `unnamed` or `collection` (its new place is
  inside it): move it aside under another name first, then to its
  `<root>/shards/<shard_id>`.

When the right place is in doubt, remove the shard's files and rebuild
it: a reindex after a layout change is acceptable, a shard served under
the wrong collection is not. An entry under `<root>/shards/` that is not
a readable directory (a link left dangling by a move, a file) fails the
open by name.

## Replica bootstrap

`COPY_REPLICA` on a target node runs this sequence, idempotent across a
crash at any point (the durable `placed.toml` says where to resume:
a half-installed shard installs again, and so does one with the image of
another node; a finished copy reports again and re-sends its completion,
which the plane acknowledges):

1. Place: open a new shard under `<root>/shards/<shard_id>/` with the
   source's slot offset, hash range, and collection, on a fresh
   listener; the node's field tables and layout apply.
2. Install: `InstallSnapshotFrom{peer_addr}` against the source's
   listener (`docs/snapshots.md`): the source exports under its read
   lock, the copy stages, verifies, and installs the image, and learns
   the WAL cutoff it contains. No image goes over a copy that the plan
   has as the primary: it has writes of its own. A ready copy that needs
   another image stays ready while that comes, because the source can be
   lost meanwhile. Once the image is there and checked, the copy refuses
   the writes of clients, asks for the plan again, and takes the image
   only if it is still a replica and the plan still has the action: the
   source can be the primary no more, and lack rows by now. A plane that
   doesn't answer leaves the copy as it is. It has the old image or the
   new one at any time, also after a stop, so it can take over at any
   time. Until it has caught up it is reported with the generation it
   had, so no search is routed to it that was not before.
3. Catch up: `replication::sync_once` from that cutoff, repeatedly,
   until the source's watermark is within `--replica-lag-bound` clocks
   of the cursor (0 means exactly caught up, which a source under
   continuous ingest never is — give a bound there). Ready is reported
   then. Both ends must be the same shard, by collection and first id.
   Every call names it, and a node that is another shard, or that does
   not say which one it is, ends the catch-up before a record is read
   from it or written to it (`docs/resharding.md`, "Hot shard map and
   write barrier").
4. Complete: sync once more, compare the copy's rows and tombstones to
   the source's live health — a source that moved is synced again before
   anything is sent — and `CompletePlacementAction` with the copy's
   state at that clock, generation being the action's
   `target_generation`. The plane matches the output against the
   source's last report; a source whose report is behind or ahead of the
   live copy refuses ("copied replica differs from its source"), and the
   worker retries on a later tick, after the source has reported. A
   stale copy is never completed. When the shard moves, this waits until the
   source has closed for the action ([Moving a shard](#moving-a-shard)).

Catch-up advances its cursor only after a persistent `Flush` acknowledgment
for the replayed mutations. It flushes even when rows or the binding were
already accepted by an earlier attempt: an in-memory tip is not a durability
receipt. `Flush.written=false` refuses durable catch-up. Binding replication
also requires exact acknowledgments of analysis, vector and explicit index
policy contracts; an older receiver that omits one refuses by name.

After completion the worker keeps a placed replica following its
primary every reconcile interval (the coordinator's `--replica-sync-ms`
loop can do the same for mapped replicas; run one of the two for a
given pair — a replica's single-writer ingest gate makes a race between
them a loud refusal, not a corruption).

Searches go to a replica when the primary does not answer, or answers late. Once
another copy has become the primary, the ones made before that lack each row that it
takes, the former primary's among them. The published routes name none of these
until a completed `COPY_REPLICA` has made it again
(`is_of_an_earlier_primary` in the control state).

The same holds for a copy whose primary has another log than the one the copy reads.
A backup put back, an image laid in and a compaction each begin one, and the
primary's node refuses the copy every record from then on. The generation doesn't
always show it: a restored log can have the number of the one before, and a primary
that took over reports the number of its image. So the plane compares the two log
positions as well. While neither log names the place where the other stands, as an
identity before a restart, no search goes to the copy and it counts as none of the
shard's copies. The same holds when the primary's log ends before the place where the
copy stands, as after a backup before anything is written to it.

The plane says so only from the primary's second report since the copy came to stand
where it is, because the first can be older than the copy's. A copy made right after a
compaction stands in a log that the plane has not heard of yet, and the move it was
made for goes on. Until then no image goes over such a copy either.

The plan has a `COPY_REPLICA` for the copy's node, with the reason, when the positions
show that the primary has every record of the copy. When they don't, the copy can have
records that a backup lacks. No image goes over it then, another node gets the copy
that the shard lacks, and `refused_actions` names the copy with the command that gives
it up. A copy that other nodes make superfluous is named too. The copy stays `ready`,
which says that it has its data and can be chosen to take over or be forced to, and it
takes over only by the rules for that.

`DROP_REPLICA` closes the copy's listener, removes its directory, and
completes with no output; the plane lists drops for retired copies after
a promotion, and for the copies that other nodes hold of a shard that a
split or a merge has replaced, once the published routes no longer lead
to them and the rows are safe without them: each output has as many
ready copies as the replication factor asks for, or the node has a ready
copy of every output itself. A copy that is to go itself does not count.
The plane takes such a drop back when this no longer holds, and the node
asks for the plan again before it removes anything, as before every other
action: one of the same round can have taken long. It waits while the
plane counts on another copy of the node that has rows of the shard and
is not ready there. Until then the node needs the space for the old copy
and the new ones together. The drop of a retired copy is listed only
while another ready copy of the shard, one that is not to go itself, is
on a node that holds its lease or drains. A copy that becomes the
primary again is no longer dropped. In both cases a copy counts only once its
node has reported or made it since it registered last, and since a drop of it
was called off: a node can come back with another disk, or have removed the
copy already.
`refused_actions` names the drops that wait, and each shard that keeps a
draining node from being emptied because no other active node is there to take
a copy.

A drop is refused, and the action stays pending, when the plane still
lists this node's copy as the shard's primary, or when the shard is
configured statically on the node (remove it from the configuration
instead). `COMPACT_SHARD` and `MERGE_SHARDS` are logged as unhandled by
name and stay pending; `SPLIT_SHARD` runs the sequence below.

## Which copy takes writes

Only the primary takes rows from clients. A copy that the plane has as a replica
refuses them with `FAILED_PRECONDITION` and names the address of the primary, if its
node has heard of that. It refuses them also from a client that comes with an old
route, because a row that is only in a replica goes when that is removed. It takes
what its catch-up brings from the primary, an image, and its own compaction. A
stream that a client has open ends when the primary becomes a replica.

After a promotion the new primary takes writes as soon as its node has seen that in
the plan, up to one reconcile interval later. The node first writes down that the
copy leads and takes rows from clients (`leads` and `open` in the record of the
placed shard). A copy that follows another again writes `open = false` first. So a
former primary that starts again before it reaches the plane keeps its rows (`leads`
stays) and takes none from clients. After a start no node lets clients in before the
plane has given it a lease that names the shard ("When a node takes writes" below).

A copy that has led can have rows that no other copy has, and lack some that the
next primary took under the same ids. So when it is a replica again, the log of the
primary does not make it whole. A copy action for it installs another image first,
whatever the counts say. Until then it gets no further rows and no searches, its
node still reports it as ready (it has its data, so it may be chosen to take over
or be forced), and it states the tip of its own log, as a primary does. When the new
primary read all of that log before it took over (its log names that one up to the
tip), the plane plans the image and the copy is ready again with no step by an
operator. A copy past that tip has records the new primary lacks: no image is
planned for it, the plan names it with the `give-up-copy` way out, and it takes over
only by the rules for any copy, which compare logs and never clocks of two logs.
Nodes of releases before this one state no position for such a copy, so with those
the plane waits for an operator: upgrade the nodes first.

### Roles and turns

The node keeps the role of each placed copy in the shard's fence: it leads, it
follows, or the plane has not placed it yet. Each change of role starts a new turn,
a number the process draws once. The agent asks the shard for its turn as a
catch-up begins, and every write of that catch-up carries it (the gRPC header
`x-protomolt-follow-turn`): appends, deletes, replacements, the binding and the
flush. The shard applies a write of another log only in the turn it follows in now.
One that leads applies none, and one that came with no turn is refused once the
plane has placed the copy. So a catch-up that was slow, or that the opening of the
copy cut off, writes nothing after the role has changed: a row the new primary
took is never covered by a late row of the old one. A shard's health reports its
turn (`follow_turn`).

An image goes over a copy that follows, in its present turn, or by hand. One that
leads refuses `InstallSnapshotFrom`: its rows can be the only copy of what clients
wrote. Drain the node, or make another copy the primary with
`ForcePromoteReplica`, and install the image on this one after it follows. A shard
that is closed because its node lost the files has no such rows and takes an image
that brings them back (see "A configured shard that begins anew").

When the opening cuts a catch-up off, the cursor can stay behind what the copy has
applied. The agent writes down the log the copy followed (its identity and
generation) and what the copy held from it as it opened (`opened_with`: vector
slots, document slots and deleted rows). The copy action of the old primary gives
that node up when it still writes the same log and holds exactly those counts.
Within one log the node only appends, and every record with data moves a count, so
equal counts mean it has nothing that the copy lacks. After a compaction, a
restart that cut records, or a restore, the node writes another log and the
counts say nothing: its copy stays, and the agent's error for the action names
both logs. It waits for an operator then, as it did before this check.

### Control states

Each control state draws an identity when it is made (`control_history` in every
plan), and a restored state file keeps the one it had. A state file without one
was written before identities, and the control service refuses it, naming the
file and the way out (add a new random `state_id` with every service stopped). A node agent follows one
state at a time. It writes the identity of the state it follows, and of those it
has left, to `control-states.toml` under the collection's root, and syncs that
before a plan of a new state decides anything. A plan of a state it has left
decides no role again, also after the agent starts again. A plan of a new state
that does not list a shard yet leaves the role of that shard as it is.

Within one state the agent takes a plan only when its revision is not below the
last one that decided the role of the shard. The revisions are kept in memory. So:

- Turn the old control service off before a new one starts. Two services that
  both answer make each agent follow the first it hears, and leave the other for
  good.
- A state restored from a backup has the identity of the old one, and a lower
  revision than the agents have seen. They take none of its plans while that
  holds, and the health of each shard says why (`plan_refused`). Every report
  and lease renewal raises the restored revision, so the refusal ends by
  itself about as many plans later as the backup is old, and a start of the
  agent ends it at once, since the revisions are in memory. Until then no node
  takes rows for a shard whose primary is another one in the restored state. From
  then on the restored plans decide the roles. A backup from before a takeover so gives
  up the rows that the new primary took since: the restored plan names the
  old primary again. To keep them, force the copy that took them to be the
  primary (`ForcePromoteReplica`) before the agents take the restored plans.
  When the disks were restored together with the state, rows can also be
  lost after it: a copy newer than the backup, of a shard that was split
  since, can go on taking rows that no search reads. The plan names the
  shard as replaced at the generation of the backup, and the plane, which
  refuses the copy's reports, does not learn the newer one. The node's log
  says each round why its removal is refused. Issue #355 tracks keeping the revisions across starts, so that a restore
  cannot do that.

### When a node takes writes

A node can lose the plane while clients still reach it. The plane cannot tell that
from a node that has died, so after the lease it makes another copy the primary. A
row that a client wrote to the old node after that would be missing there for good.
So a node takes the rows of clients only for the shards that its lease names
(`NodeLease.write_grants`), and only until the lease ends:

- The node counts the lease from when it asked for it, on a clock that nobody sets
  and that goes on while the host sleeps, and stops a 500th of the lease early. It
  looks at that clock before a write and again before it says that the write is
  done. So it always stops before the plane, which counts from when it answered,
  gives the shard away. The clocks of the two hosts do not have to agree. In a
  virtual machine that is paused or moved to another host this clock can stand
  still meanwhile, and the node then goes by its lease for that much too long.
- It renews the lease beside everything else that it asks of the plane. A renewal
  without an answer is given up after a third of the lease, and any other call once
  the plane's machine no longer answers pings (`--http2-keepalive-ms`,
  `--http2-keepalive-timeout-ms`).
- It goes on answering searches. A write is refused with `FAILED_PRECONDITION` and
  the reason: there is no lease yet, the lease has ended, or the plane does not
  name this node. The last two tell the client to ask for the present route.
- After a start the node takes no writes before it has a lease, whatever its own
  records say. Another node can have the shard since.
- When the plane stands still for longer than a lease, every shard with a second
  copy stops taking writes until the plane is back. A node tries again every second.

A shard with one copy does not stop. Nobody can take it over, and the right to it
outlasts the lease (`WriteGrant.outlasts_lease`). As soon as another copy exists or
is to be made, the next lease no longer says so. The node names the last lease that
it has heard with each renewal (`grants_revision`), and one that takes this back it
names at once, in another renewal. Until the plane has heard that
one named, no other copy takes over, also when the node's lease has ended: the plan
says that it has to come back first. That can be a node that died in the moment
between the plan for the second copy and its next lease. When it is gone for good, a
node with its id and an empty disk says so: it no longer goes by that lease from its
first renewal on, and `give-up-copy` lets the other copy take over. Without such a
node, stop the old one for certain and force the copy in with `ForcePromoteReplica`.

The plane keeps what it has granted in its state. After a start it counts each lease
from then on anew, because it cannot know how long it was away. So a takeover can
come up to one lease later than without the restart, never earlier.

What a node confirmed before its lease ended, and no other copy has yet, is still
missing after a takeover until the node is back. A shard without a hash range is
unknown to the plane, so it is never given away and needs no lease for its writes.

## Moving a shard

A shard moves when its primary is on a node that is being emptied, or when
rebalancing takes it to a node with more room. The plan has a `COPY_REPLICA` with
`hands_over` for it. A node that is being emptied hands over to a ready replica
if there is one, because that lacks no more than the last rows. The old node stays
the primary and takes writes until the copy has caught up:

1. The target installs the image, unless it has it, and catches up. Once it lacks
   no more than what came in less than one reconcile interval, it reports the
   action's id as `asks_to_close_for`. It does so too once a catch-up takes no less
   time than the one before it: on a slow disk, or under more writes than it can
   copy, another one would bring it no closer. It does not become the primary with
   that, and it is not ready before it lacks nothing.
2. The old node sees this in the plan and stops the writes of clients. Each row
   is in the shard before that, or its write fails, naming the move. The node
   then reports the action's id as `closed_for`.
3. The target gets the last rows and completes the action. The plane refuses that
   while the old node has not reported this very id, or when the counts differ.
4. The target is the primary now, with every row that the old node has taken. The
   old copy is listed for removal and takes no writes until it is gone.

So a shard is closed for one action, by its number, and the plane completes only
that one. To let clients in again, the node first reports 0 as `closed_for`. The
plane gives the action another number with that, so it cannot be completed with
what was said before. When the shard has moved in the meantime, the plane refuses
the report, and the old copy stays closed. If the plane never heard that the shard
was closed, the action keeps its number. A report that says so and arrives only
now is refused, because it has a lower number than the one with 0. No row can come
to the old copy after the target has read the last one, in whatever order the
reports arrive and however old the plan is that a node goes by.

No image goes over a copy that can have records the primary lacks: one made before
the primary took over, unless confirmed reports of both show that the primary has
every record of it, and one that stands past where the primary's log went on from its
log (as after a restore of the primary from an older image). A copy with no row, in a
log that names no record, has none of its own; one with rows in such a log does not
count as empty. The plane plans no copy onto such a node
and calls off one planned earlier; the node checks again, with the source's answer
from before the fetch and the image's own log, and turns the image down when it
cannot show that the image has every record of the copy. A copy that only followed
the source, in a log that the source's log names (as that log, an identity before a
restart, the log a compaction made it from, or one it took in), is turned down only
on evidence: the source's log names the copy's log with an end before the copy's
place. A copy that led, followed another node, or names no source has to be shown to
lack nothing, and so does a follower whose log the source's log no longer names: the
source keeps its latest 32 identities before restarts and 128 other logs, and one
restored from an image older than the copy's log never named it. Such a copy keeps
its files and is reported as no ready copy until an image goes in, so nothing counts
on it. Its report says why (`keeps_its_rows`): the plane then plans no image for it,
gives the copy that the shard lacks to another node, and names it in
`refused_actions` with the command that frees its node. Once the primary's log
covers the copy again, as when the right backup goes in after a wrong one, the plane
plans its image, and the node takes it by the same comparison. A copy that still follows
the primary needs none, as when the node it turned down had taken over for a while and
the former primary leads again: it is a ready copy once it has read on in that
primary's log, which refuses a copy that stands past a cut. A copy that is only not
ready, such as one still catching up, does not say so and is waited for. The node has to
turn an image down only when the plane could not see it coming, as when the primary's
report names no place in a log. Otherwise the plane spares the copy by the same
comparison: it stays ready, no search goes to it, and an operator can force it to lead.

A kept copy never takes over by itself. If the primary is lost for good,
`refused_actions` names the copy, with how far it is known to lack the primary's records
or that this can't be told, and `ForcePromoteReplica` makes it the primary: the operator
says with it that its rows are to be the shard's. Without `accept_record_loss` the call
is refused and says the same about what the copy lacks. `forced_promotions` records how
many records were given up, and leaves the number out when nobody knows it. The number
counts up to the last report of the lost primary, so more can be gone. The copy is ready
from the call on, also one that never caught up with its primary, and no ready copy that
has more takes over from it again. A copy whose node was killed while an image went over
it has no whole shard on record. Unless it was ready before, it is not offered, and the
call is refused. A primary that is there and not ready gets no route, so
`refused_actions` names it.

The plane plans no image for a copy that it sees to stand past the primary's log, so no
check before an image tells the node of that copy. While such a copy still catches up,
its node looks in every round: it compares the copy with what the primary answers now, as
before an image, and reports a copy that can have more as a kept one. If the primary
doesn't answer, its last report counts, and only when that names the copy's log with an
end before the copy's place. So a copy that is only behind isn't taken for a kept one.
The node takes the mark back once the primary has every record of the copy again. When a
primary is lost after such a restore and before it has reported once, nobody has seen its
new log, and the copy looks like one that is only behind.

A backup that an operator puts onto a copy makes it a kept copy as well, whether as an
image or as files. What the node had noted of how far the copy had read is not true of
those rows, and the node knows it: the note says where the copy's own log stood, and the
log that comes with the backup does not reach there (a copy that writes no log is judged
by its number of rows and deletes). So the copy states no place, reads no further and,
when it takes over, its log claims nothing of the lost primary's. Without that, the
primary could come back with rows that no other copy has and get an image over them. Give
such a copy up to have it copied anew, or force it to keep what the backup brought. One
that the plane had already promoted leads with the rows of the backup.

A known limit: a takeover takes in the log that the new primary read, not the
logs that the old primary took in, so a third copy that fell behind before two
takeovers in a row stands in a log that the second new primary does not name, and is
turned down though it lacks nothing; `give-up-copy` is the way out until the takeover
carries those names too. This holds for a drain
too: with no other node free, the node stays undrained, and `refused_actions` and
the plane's log name the copy with the command that lets it go,
`pipestream-search give-up-copy --data-dir=DIR --collection=NAME --shard=ID`, to run
on that copy's node once its files are moved away. The command does nothing while
anything is in the shard's place, keeps no file, and records that the copy is given
up, so the node takes an image of the primary as for a new copy. The node's own
refusal names the command with its data directory and collection.

A refused call gets `UNAVAILABLE`, which says that nothing of it was stored and that
it can be sent again. A delete or a replacement that names a log generation
(`expected_wal_generation`) needs the one of the new node then, whose log counts for
itself. A call that is under way when the target asks has a reconcile
interval to come to its end, and its client gets the answer of any other call. Only
a stream that goes on for longer is cut off in the middle. It gets
`FAILED_PRECONDITION`, and its rows up to then are in the shard.

The shard takes no writes from step 2 until the new routes are out, about three
reconcile intervals, and longer only while missing vectors come in. When the target
is lost in the middle, the old node takes writes again one interval after the plane
has noticed, which is when the lease of the target ends. Searches go on. So that
nothing makes this longer, neither node begins another copy or a split while one of
its moves is at step 2 or 3, and a node that is to receive many shards takes them
over one after the other.

If the target cannot get the last rows, for example because its disk is full, it
reports 0 as `asks_to_close_for`, and the old node takes writes again one interval
later. The target asks anew once it can follow the log, and not before the shard was
open for nine times as long as it had been closed for nothing. Its worker logs the
reason on every tick.

A node that cannot reach the plane neither hands a shard over nor opens one
again, because it cannot know what the other node has done since:

- A shard that is not closed goes on taking writes until the lease ends, and its
  move waits.
- A shard that is at step 2 or 3 at that moment refuses writes until the node
  reaches the plane again, and up to one reconcile interval longer. Then the
  target completes the move, or the node asks to let clients in again. That is
  at most one shard for each node that takes shards over.
- When the plane is there and only the old node cannot reach it, the plane takes
  that for lost when its lease ends. The target is the primary then, and clients
  with the new routes write to it.

When the log of the old shard starts anew before the end, as with a compaction,
the target cannot go on from where it was. It reports 0 as `asks_to_close_for` and
takes another image, and the old node lets clients in until that has caught up.

A client can bring its rows in two calls, the documents and then their vectors.
While a row has only one of them (`open_rows` in the shard's health), no copy
gets that row, and nobody could bring the other part to a closed shard. So at step 2
the old node first refuses calls that would begin new rows. It lets a call that is
under way go on, and takes the vectors that are missing. It closes the shard in the
first round that finds every row whole, or one round later if a call is still under
way. When no row has become whole for a round, what is missing may never come: the
node takes new rows again, and the target reports 0 as `asks_to_close_for` until more
rows become whole. Meanwhile both nodes do their other work, the action keeps its
number, and the target keeps its image. Deleting the documents that wait ends the wait
as well. On a shard that has held no vector, a `Flush` to the old node does it too, and
seals the documents without them. A node that has just started closes no shard before the rows that its log kept
are back, because `open_rows` is not set until then.

A copy to a node that is itself to be emptied is called off, and the shard goes to
another one. So is a copy to a node that has the shard closed or in its own
configuration (`configured` in its report): that node neither replaces nor removes
what it has.

A copy that is ready follows its primary, whether its action is done, still listed or
called off. So one that was only waiting for the last rows of the old node when the
move was called off gets every later write, and searches can go on using it.

The old node writes down the action for which it has stopped the writes,
`<root>/moves/<shard_id>`, before it reports it. It looks at that file before the
shard's listener accepts after a restart, because a client with the old routes
can be there first. When the plan no longer has the move, or its target is lost,
the node asks to let clients in again as above.

When the old node is lost before the end, the ready copy takes over at once, as
for every lost primary, without the rows of the last moments. From then on it
takes neither image nor log of the old copy, because clients write to it. The old
copy can have rows from before its lease ended that no other one has, so it is not
given up yet. If the node is back and is to be emptied, it closes its copy,
and the new primary compares: when the old log has no change that it lacks, it
completes the action, and the old copy is removed. Otherwise the old copy stays,
and the worker's log names the reason.

A node can have removed its copy without the plane's knowledge, or an operator has
stated that the files are lost (`give-up-copy`). It reports the copy as `removed`
then, and nothing waits for it any more. Only an operator's statement also sets
`given_up`; a removal the plane asked for never does, even when the plane has made
that copy the primary again since. A removed primary that is not given up gives
nothing up: a replica takes over only once it has all that the primary last
reported. When a given-up copy is the primary, the plane first looks for a copy on
record, not removed, that has all the primary last reported, ready or not and on
a node that is there or away; while there is one, the shard waits for it and
`refused_actions` names its node. Otherwise the ready replica furthest along in
the log the primary last reported takes over at once, ahead of the first to
report, and `forced_promotions` records it with the records given up, the
primary's last clock minus the replica's, or unknown when the primary stated no
position. With no ready replica in that log, the shard waits without a primary
and `refused_actions` names it. `ForcePromoteReplica` is the way out of each wait.

## Shard split

`SPLIT_SHARD` on the node serving a primary splits it online into two
children that tile its hash range, with queries served throughout and
ingest paused only for the final drain. The sequence, durable in
`<root>/splits/<shard_id>/split.toml` so a crash at any point resumes
the same split:

1. Choose: two children named `<shard_id>-0` and `<shard_id>-1`, the
   range halved at its midpoint, on the id ranges the control plane
   reserved when it queued the split. The plane places them above every
   recorded shard's `slot_limit` and every range another queued split
   holds, each one span of the source's row count rounded up to a mebi;
   child 0 ends at child 1's offset, child 1 one span later. The action
   carries them as `child_slot_ranges`, and the node writes them to
   `split.toml`, so a restart resumes on the same ranges. The node
   refuses the split by name when the action carries no ranges, when a
   range is smaller than the source, when a shard served here states no
   limit, or when a range overlaps one served here. Completion fails
   children that are not on the reserved ranges or that overlap another
   shard or another queued split. A reservation lasts as long as its
   action is queued; there is no way yet to abort a split that cannot
   finish (issue #516), so its ranges stay held until it completes.

   What keeps the ranges apart after planning is the limit: every
   shard's ingest fails an append whose last id would reach its own
   `slot_limit` (`RESOURCE_EXHAUSTED`, naming the shard, the first id
   and the limit), so neither a neighbour that keeps taking writes nor
   child 0 can reach another shard's ids. A shard that states no limit
   could, so the plane does not queue a split while any recorded shard
   has none: the plan lists it in `refused_actions`, naming those
   shards, and the plane logs a warning. A shard that fills its range
   needs a split to take more writes.

   Giving every shard a limit:
   - A configured shard: set `slot_limit` in its `[[shards]]` entry, or
     `--slot-limit`, and restart it.
   - A shard placed by the node agent before limits existed: stop the
     agent, then run
     `pipestream-search set-slot-limit --data-dir=DIR --collection=NAME --shard=ID --slot-limit=N`
     (`--collection=` for the unnamed collection)
     for it and start the agent again. The step refuses a shard with no
     record, a limit at or below its offset, and a change to a limit
     already stated. There is no automatic default.
   - A shard map entry: `slot_limit`, beside `slot_offset`. A limit
     without the offset is refused.

   Startup and the plane's `ReportShard` both fail a limit at or below
   the shard's offset, or below the ids it already holds. Health and
   `ShardReplicaState` carry the limit, and a copy keeps its source's.
   `ReportShard` also fails a report whose range overlaps another
   shard's recorded range or a queued split's reservation (copies of one
   shard share theirs), and a report of a shard that a split or a merge
   has replaced. The plane keeps the latest 1,024 of those in its state,
   each with its name, generation, hash range and first id. So a
   report that was on its way does not bring one back, not even when an
   output has its name. A shard that was lost and is built again is not
   one of them; one that was split and is then built again from its source
   needs another name or other ids. A control plane from before this
   record cannot read a state file that has one. Every plan lists them
   (`replaced_shards`). A node whose placed copy matches one by name, hash
   range and first id, at that generation or below, under a plan that may
   decide the copy's role, takes no more rows from clients into it, since
   no search reads them, and notes so in its `placed.toml` (`replaced`), so
   that a start does not open it again. It removes the copy only when the
   plan lists that removal. Such a copy is one that was away while its
   shard was split, after it had taken over as the primary. The plan
   states the highest generation of the source and of the copies it left
   behind, so a copy above the source (one that took a compacted image
   while the source came back from a disk restored from before the
   compaction) is closed too. A split or a merge gives its outputs a
   generation above every copy of its sources on record, so a shard that
   a merge makes again under the old name, range and first id is above
   that generation, also under a state restored from between the split
   and the merge. A plan that makes the copy the primary and does not name
   its shard, as after `ForcePromoteReplica` under a state from before the
   split, lifts the note, and clients write to it again. A plan that has
   no record of a shard is no proof that it was replaced, and the copy
   keeps its rows: a plane started over empty, or restored from a backup
   older than the shard, has none either. Such a plane records a placed
   copy that it has not seen as a replica, so from the pass after its
   first report the copy takes no rows from clients until an operator
   forces it to be the primary. A coordinator refuses a
   shard map whose entries' stated ranges (`slot_offset` up to
   `slot_limit`) overlap. A snapshot install fails, and the old image
   keeps serving, when the image holds ids past the target's limit.
   A source with tombstones refuses ("compact it first"): the live tail
   moves appends only.
2. Build: `reshard::split_stable_logs_ranged` replays the source's own
   full-history WAL and writes each child's image (vectors, the FP32
   sidecar, postings rebuilt through the node's analysis backend),
   partitioned by the stable routing key's hash into the two ranges; a
   row without a stable key refuses by name (legacy rows are rebuilt
   before a live split). Each image gets its `placed.toml` while it is
   still under `<root>/splits/<shard_id>`, moves to its place in one
   rename, and the child opens on a fresh listener with
   `installed = true`, exactly as a placed replica does. `split.toml`
   says that the children are built only after both are placed. A node
   that stops before that, or that cannot write it, builds them again on
   the next tick and replaces the ones it had placed, which it knows by
   their `placed.toml`. A directory of a child's name that is not of this
   split (a shard that somebody put there, or one without a record) is left
   alone: the split waits, naming it, until it is moved away. The plane
   keeps the children's ids for the split and takes no report of a child
   before the split is complete, so the node reports only its other shards
   until then. `placed.toml` names the split (`split_action`) for as long.
   If the node loses its lease here, another copy of the source is promoted
   and split, and its children have the same names and other ids. A
   `COPY_REPLICA` of such a child to this node then removes the child it
   had and installs the primary's image. A source bound
   to a mapping before the cutoff gives every child its binding here, a
   child without rows included, and that child logs the binding when it
   opens: its log then holds everything a later split or replica needs.
3. Tail: `replication::catch_up_children_once` streams the source's log
   after the baseline cutoff and applies each record to the child its
   key routes to, until the children are within `--replica-lag-bound`.
   Under a steady writer they never reach the default of 0: give a bound
   larger than what a client sends at a time. A mapped binding in that stretch (the source was bound after the
   baseline was cut) goes to every child, rows routed to it or not, and
   the tail's clock moves only after each child has acknowledged the
   analysis, vector and index contracts exactly as logged.
4. Fence and drain: the source's ingest is fenced
   (`NodeServiceImpl::fence_new_rows`), the tail runs once more, and the
   source's watermark must not move past it. A fenced shard refuses every
   later ingest stream, delete, replacement, mapping (`ApplyWalBinding`),
   vector backend, snapshot install and compaction with
   `FAILED_PRECONDITION`, naming the children and the action; queries,
   `Flush` and exports keep answering. A stream says that it is open before
   it asks for the fence, so either it is refused or the split sees it, and
   the split waits until it has ended. A stream can stay open without an end,
   also when its client is gone. So when the next tick still finds it open,
   the source opens again for that tick, and the split tries again at the tick
   after it. Such a stream holds the split off for as long as it is open, and
   what other clients send for every other tick.

   One stream is let in: the vectors of documents that are already there
   (or the documents, when the vectors came first). It is asked at its start
   only, so it can bring more than the missing half, and then the other half
   of those rows is let in as well. The split sees each of these streams too,
   and what they bring goes to the children. A source whose last
   row waits for its other half is not fenced, and a fence that found one
   comes off again, because that half may never come; the next tick goes
   on when the row is whole. A document whose vector never comes holds the
   split off. A `Flush` call on the source ends that, and with it the
   ingest of vectors on this shard.

   The fence is in `split.toml` before the last drain. A node that restarts
   puts it up again before the source's listener accepts, so no write gets
   in between, whether the plane has taken the children or not. The source
   takes writes again when its split cannot go on here: a row was deleted
   or its log was rewritten while it was open, or the plane does not have
   the split any more. A split record that cannot be read keeps the source
   closed, and the refusal names the file.

   A source that its split has closed stays closed for clients when it is no
   longer the primary: what one of them writes there would be in that copy
   alone. One that loses its role while it is open closes for them as every
   copy does. The copy takes what its catch-up brings from the new primary,
   and a whole snapshot.
   Every write of the catch-up says that it is one
   (`x-protomolt-replica-write`), and its sender needs the rights of a WAL
   replay; a closed copy refuses a coordinator of an older version, which
   does not say it. The refusal says that this is a copy. A client's stream
   that was open before ends with it, also one that sends nothing, so that the
   catch-up gets the shard's one place for streams. Some rows of such a stream
   can be in the copy; the client got no yes for them and sends the stream
   again to the new primary. A row that is going in at that moment is in the
   copy before it closes, and every later one is refused. The same goes for the
   mapping that a mapped stream brings with its first message. The copy opens when
   it is the primary again and the plan does not have its split, or when a new
   image takes its place.

   A failed publication or a pending recovery closes a shard as well. A copy
   that is closed for both takes nothing, also not from its primary, and stays
   closed for clients when the other reason is gone.

   Nothing brings such a copy up to date by itself yet. The agent does not
   follow a primary with a shard of the configuration, and with a placed one
   only from the image on that it has from that primary, and not when it has led
   since. The plane lists the copy as ready and plans no new image. Until it
   does, install one by hand: `InstallSnapshotFrom` at the copy, with the address
   of the new primary as `peer_addr`. That brings the rows up to then. Do it
   before the node of the new primary leaves, because the rows that the copy
   lacks are on that node alone.

   The fenced source is reported so the plane's record carries its final
   counts, and the children's rows are checked against them here as well.
5. Complete: `CompletePlacementAction` with the children as ready
   primaries at the action's target generation. The plane's checks (range
   tiling, row conservation, the scoring and analysis identity) replace
   the source's record with the children's and publish the topology; a
   refusal leaves the source fenced and reported, and the next tick
   retries.
6. Retire: the source is no longer served by the agent or reported. A
   placed source is removed like a dropped copy: its directory leaves its
   place in one rename, to `<root>/removed-by-agent/<shard_id>`, and a
   start deletes what is left there. A configured source keeps its files
   and leaves a marker under `<root>/retired/<shard_id>`, a line of text
   that names the action and the children. The agent honors the marker
   across restarts, whatever is in it, until the shard is removed from the
   configuration and the marker deleted. The source's listener stays up as
   long as the shard is configured: it answers queries and refuses writes.

A node that stops after the plane took the children, or that never heard
the plane's answer, ends the split by itself: at its start before the first
report, and on every tick, it looks in the plan for the children of its open
splits, marks them ready and retires the source. A start also ends the record
of a split whose source is already retired or removed, so a later shard can
have that name.

The children are one-segment catalogs built from images, so they carry
`preexisting` rows in their WAL manifests: a later split of a child
waits on image-aware resharding (`docs/resharding.md`). Ingest routed
by the old topology between the fence and the publication is refused,
not lost; the client retries against the new generation. So is a delete,
whose row has another id there: resolve it again.
`tests/split_shard.rs` pins the sequence: the plane plans the split of an
over-full primary, rows ingested after the plan reach the children
through the tail, the hook before completion sees the fence refusal by
name, the plan shows two ready primaries tiling the range and
conserving the rows, the coordinator answers with the same scores from
the published children, and a restart keeps the source retired and
re-serves the children.
`tests/split_shard/sub_range.rs` pins the split of one shard of two: the
children tile the source's own range, the sibling's record and rows are
untouched, and the coordinator serves three shards with the same scores.

Costs: the copy under the source's read lock is the export's copy time
(`ExportSnapshotResponse.copy_millis`; 7-11 ms for the 195 KB test
fixture, one sequential read plus write of the generation at scale);
writes wait for it, queries do not. The transient export staging on the
source and the placed copy on the target are the disk cost. Nothing
grows postings or resident memory.

`tests/replica_bootstrap.rs` pins the sequence: A serves s0 and keeps
ingesting; B registers empty; the plane plans the copy; B's worker
installs from A, catches up, and is refused once because A moved after
its last report (the plan still has the action, the copy already
matches A's live counts); A reports, the retry completes; the plan shows
B ready as s0's replica and the coordinator's live map lists B's
listener; with A stopped, every query answers with the same hits and
scores from B; a restart of B resumes the placed shard at the same
address; A's lease expiry promotes B and the query still answers; B
refuses to drop the copy it serves as primary and A refuses to drop a
configured shard; draining B copies s0 to C, B stops the writes, C completes
the copy and is the primary, and B's worker removes its copy when the drop is
planned. The export under A's read
lock is measured with ingest running, and ingest resumes after it.

Placement prefers a different failure domain, then lower disk utilization.
The reconciler fills replication deficits and can move one large primary when
active-node disk utilization differs by at least 15 percentage points.

## Balance dry run

`PlanBalance` (`docs/bandwidth-budget.md`) answers with the whole-shard
primary moves that would bring the slowest node's estimated unfiltered
scan time down, and moves nothing. Its inputs are the durable state
(nodes, leases, capacities, primary replicas and their rows), the
provider's encoded row bytes read from the live shards' health through
the coordinator (one geometry cluster-wide; a disagreement is refused by
name, and a plane with no coordinator attached refuses), and each
shard's placement leaf from the coordinator's live topology, whose node
set bounds the move when the leaf names nodes.

Per node the plan reports the bytes it serves (rows of its primaries
times the row bytes), its observed rate, and `bytes / rate` as an
estimate; a node with no estimate is listed in `excluded` with one
reason: `unmeasured` (no rate, or too few samples), `stale` (observed
longer ago than `max_rate_age_ms`, default ten minutes),
`device` (a phone: never a source or a destination, before any capacity
logic runs), `residency-unspecified`, `draining`, or `no-lease`. A
destination in the failure domain of one of the shard's ready copies is
skipped. The greedy step takes the slowest eligible node, tries each of
its shards against each eligible node in the shard's pool, keeps the
move that leaves the lowest maximum (ties by node id, then shard id), and
stops when a move would lower the maximum by less than `min_gain` (in
[0, 1], default 0.10) or when `max_moves` (default 8) is reached. The
response carries the topology generation and control revision it was
computed from and the thresholds it used. Cluster trust, like the other
control routes; it is not a public route.

## Promotion

When a shard's primary is not ready or its node's lease has ended, the
plane promotes a replica only if that replica has applied every write
the primary last reported. Each copy states its log position in its
report (`ShardReplicaState.log_position`): a primary states its live
log's identity, WAL generation and the clock of the last record it
holds; a placed replica states the primary's WAL position it has
applied through, which is its catch-up cursor.

Every WAL generation of every copy is a log of its own, named by a
random identity drawn when the generation is created and reported as
`wal_log_id` in health and in a snapshot manifest. Every log numbers
its records from 1: a compaction or a snapshot install starts a new
one, a new primary writes its own, and a node replaced under the same
name and address starts from the beginning again. Equal numbers in two
logs say nothing about each other, so a position names its log.

Every log also names the first one that its shard ever had (`first_log_id` in
its manifest, see [A configured shard that begins anew](#a-configured-shard-that-begins-anew)).

A log that a compaction wrote also names the one it took over from
(`made_from` in its manifest, `wal_made_from` in health): that log's
identity, WAL generation and last clock, and the clock up to which the new
log has no other row. The note is on disk before the compacted log is put
in place, and a position states it with its log. A manifest with a part of
it missing is refused like any other torn manifest, and a report with a
part missing counts as one without.

The first record after a restart goes under a new identity, and the log's
manifest keeps the earlier ones, each with the clock it ended at
(`HealthResponse.wal_earlier_logs`), the last 32 of them.
A replica whose position is within an earlier identity goes on from
there and takes over the new one. A replica that stands past its end has
records this log does not hold: the primary's folder was restored from a
backup or rolled back, or is a copy of one that went on elsewhere.
`ReadWal` refuses it, and it must be copied again.

A replica qualifies when its position is in the log the primary last
reported, its clock is at least as far, and it holds at least as many
rows. Until its next image comes, a replica is still in the log before a
compaction of its primary. It qualifies there when it has read that log to
its end and the primary has reported nothing written since. A replica that
has its image from the compacted log already qualifies when the primary
last reported a position in the log before. A position in any other log is
not comparable, neither ahead nor behind.

A copy that comes to lead reports itself as the primary, at the tip of its own
log, before it takes a row from a client: after a promotion, a forced
promotion, the completion of a move's copy, and as a child of a split. While
the plane does not hear that report, the copy takes no row and tries again on
the next pass. A completion states where the copy stood in its source's log,
and without the report a copy that only followed the source would look as far
along as the new primary.

A primary that restarts lets clients in by its record, before it has reached
the plane, as it did before; it owes no report first, so a node whose control
service is down starts as it did, and so does a shard with one copy. Its log
goes on under a new identity from its first record after the restart. The
identities before it, each with the last clock it held, travel with the log:
in the primary's health and report (`LogPosition.earlier`), and with the
records a copy reads (`ReadWalResponse.earlier`), which the copy states with
its own position. So a copy that read past the restart names the new identity
and the old one with its end, and the plane sees that it has all of a copy
still in the old identity up to that end. A copy that stands in an old
identity past its end has records the live log does not hold (a backup was
restored, or the folder is a copy of one that went on): the plane compares it
with no other, and promotes it over none. A copy that states no earlier
identity takes them from the primary's last report when it is in that log. An
image names them with its cutoff (`SnapshotRepositoryManifest.wal_earlier_logs`),
so a copy made from one states them before its first sync, and a compaction
names them in its note of the log before (`LogOrigin.earlier`), so a copy of
the compacted log is placed against a report in an identity before a restart.

A ready copy that the primary's last report does not place, neither behind
it nor through it, may hold records the primary confirmed that the others
lack. The plane then promotes none of them and names that copy, until a
report places it or an operator forces one. A copy that states no position is
left out, as before.

A ready copy that the plane cannot choose now still counts when it last
reported every record of the primary's last report and more than the copy
the plane would promote: its node expired, signed on again and has not
reported since, or is being emptied. The plane keeps that last report, so
the copy can hold records the primary confirmed that the chosen copy lacks.
When each such copy is on a node being emptied that has reported it since
signing on, the furthest of them takes over: it is there, and the emptying
moves the shard on afterwards. Otherwise the plane promotes none and names
each copy, the records and rows at stake as far as its reports tell, and
why it cannot be chosen now (when its node expired, for one). Once its
node reports it as a candidate, the furthest copy takes over with no
operator. ForcePromoteReplica is the way out when the node is gone for
good, and gives up those records. A copy that was removed or given up, one
in a log that the primary's last report does not place, and one that has
no more than the chosen copy hold nothing back. When only the primary is
lost and the copies are level, one takes over at once, as before.

A compaction names, in the log it writes, the live log up to its end and
each log that one had passed through (its own earlier identities and the
logs it had taken in), next to `made_from`. So after two or more
compactions in a row, a copy still in a log from before the first one is
placed behind the primary's report, and a copy that stands where the
primary last reported takes over.

A log keeps its last 32 identities (`wal::EARLIER_LOGS`): only a restart
followed by a record adds one, and a new generation starts with none.

A copy that takes over first deletes the documents at its end whose vectors never
came. A round of the catch-up brings documents and then their vectors, and never a
document that waits for its client. So such a row is from a round that ended when the
old primary was lost, and nobody can bring its vector any more: the client had its
answer from the old primary, and that row's name is of the old log. While it stayed,
the shard could take no other rows. The node's log says which rows went and how many.
Until they are gone, also after a restart in between, the copy takes no client.
On a shard whose documents have no vectors on the primary either, nothing goes.

A copy that takes over names, in its own log, the log it followed, up to the
clock where it stood there (`WalManifest::took_in`, health `wal_took_in`,
`LogPosition.took_in`). It writes that down before its first report as the
primary and before any row of a client (`NodeAgent::report_before_leading`);
the clock is its own place in the old log, never what the old primary last
reported. The note goes on with the log: a compaction carries it to the new
log, and an image names it together with the identities before restarts
(`SnapshotRepositoryManifest.wal_took_in`), so a copy made from the image
names those logs and the image's own up to its cutoff. A recovery that cuts
the log back before the place where it took a log in drops that note. A log
names the latest 128.

With it the plane places a copy still in the old log against the new
primary's report: at or before that clock it has nothing the new primary
lacks. So when the new primary is lost while one copy has its new image and
another still waits for one, the copy with the image takes over. A copy past
that clock is not placed, and the plane promotes none. After a forced
promotion the note names only what the forced copy had, so a copy that had
more stays unplaced. Until the new primary has reported, the plane's record
of it is its place in the old log, and it took no row of a client before that
report, so that place still says what it has. The plane keeps of a report's
names only those that another copy stands in.

A new primary that took no client row since its takeover says so: its report
carries the clock of its own log since which no record changed the shard
(`LogPosition.quiet_since`, health `wal_quiet_since`). The node reads that from
its files alone. It is the latest place where the log took another in, and only
while no vector, document or binding record came after it, the writer did not
restart, and no identity before a restart ends at or past it. A compaction copies
the clock into the origin it names (`LogOrigin.quiet_since`).

The clock says nothing of what the log had before that place. The plane learns
that once, at the new primary's first report in its own log, and keeps it with
that copy (`took_over` in the stored state): the log the copy followed and the end
of it that the report took in. It keeps it only when its record of the copy then
was confirmed, in another log, not of an earlier primary and keeping no rows of
its own, and the report took the followed log in at or past the confirmed place.
Without each part, or from a plane that never saw that report, it keeps nothing.
The record goes with the stored state, so a plane that opens it, and every member
of a Raft group, which applies the same reports, has the same proof.

When such a primary is lost while its last report still shows that clock (in its
log, or a compaction made from it at that clock), a copy that has the followed
log up to that end has every row, and takes over without an operator: the
former primary, say, after a drain moved the shard and both other copies went.
A copy in the new primary's log at or before that clock, or in a compaction made
from there with no record since, has no more than that, so it does not hold the
shard back either, on a node that is there or one that expired. A record after
the clock ends the proof, and the shard waits as for any takeover. When the plane
kept no proof, the shard waits and the refusal names the copies, as before. A
primary that compacts its own log also names that log among those it took in, and
is quiet there too; it took nothing over, so the plane keeps no proof of it.

The proof would lose a row that the new primary confirmed after its quiet report
and before its next one, were the node lost in between. So a log that took the
shard over takes no record that changes the shard until the plane has heard that
it is quiet no more (`WalWriter::hold_for_the_plane`). The first client write
first makes the log say it is not quiet, whatever comes next, then sends a report
of the shard, which the plane keeps on disk before it answers, and only then goes
in; writes that come at once wait for that one report, and later writes wait for
nothing. When the plane does not answer, the write is refused with nothing stored
and may be tried again. The plane goes by report numbers, so a quiet report that
arrives late is refused. The log is held again when it leads after a restart, or
comes under a plane with a log that took another in, since the plane can still
keep a quiet report of it; a compaction goes on with the hold, and a copy that
follows again lets it go. A shard under no plane is never held. A node lost after
the plane heard and before the write went in leaves the shard waiting, as after a
write. On one host the first write after a takeover took 13 to 24 ms against 4
to 17 ms for the writes after it: one report, once.

After a promotion the other copies still stand in the old
primary's log: none of them can follow the new primary (catch-up
refuses a log of another identity, and so does `ReadWal`) or be
promoted until it is copied from the new primary again. Of the
qualifying replicas on active nodes, the plane sets aside each one that
another has all of and more: in one log the one further along, across a
compaction the one the note shows to hold all the other has. Clocks of two
logs are never compared. A copy whose round of catching up was cut off states
the last record up to which it has everything, and not the end of its last whole
round: its counts of documents, vectors and deletes tell, since each record of
one log adds to one of them. What such a round brought is not flushed. So after
a restart of its node the reported place can go back, at most to the end of the
last whole round: the copy has lost rows and says so, and its next round
brings them again. If that happens after the plane has chosen the copy, it
leads, its log names only what it still has, and a copy that has more is kept and
named in `refused_actions`. Of the rest, which are alike, the one with the most
whole rows past its position wins (`rows_past_position`: the record in which a
round was cut off can have brought some of its rows), then
the one with the most documents, vectors and deletes past it
(`parts_past_position`: a document whose vector had not come, a vector whose
document had not come, and a delete make no row whole, and the client had its
answer for them too), then one with no removal queued, then the higher generation, then the lower node id.
So a copy with more acknowledged records or rows takes over even when its
removal is queued, and the removal waits. One on a node that is being emptied
takes over too when it has more than each of them, and the emptying then moves
the shard on. A copy on a node that is lost with the primary, or that signed on
again without a report since, holds the takeover back when its last report had
more records, or as many and more past them, whole rows first and then
documents, vectors and deletes: `refused_actions` names
it and how much more it had, and it takes over once it is back. A node from
before one of these fields reports 0 for it, so its copy can be passed over
until it is upgraded. When two qualifying copies stand in logs of which
neither has all the other has, the plane chooses neither: the shard waits
and `refused_actions` names both, until a report settles it or an operator
forces one.

With no qualifying replica the shard stays without a primary. The plan
lists a `PROMOTE_REPLICA` entry in `refused_actions` that names the
primary's last position and each replica's position (records behind,
another log, or no position), and the plane logs it as a
warning once, when it first appears or changes. Searches keep going:
the coordinator fails over to the replica. Writes have no primary to
go to.

A copy left in an old primary's log is still counted as a copy, so no
new one is placed for it; until an operator acts the shard has no copy
that can take over, and searches that fail over to such a copy get its
old contents.

The shard keeps its published route meanwhile, and the promotions of
other shards are published without waiting for it.

The ways out:

- Bring the old primary back. As long as no replica has been promoted,
  the plane's record still holds it as the primary, and it takes over
  again when it reports, with no step by anyone.
- `ForcePromoteReplica` with `accept_record_loss = true` makes a named
  replica the primary: a ready one, or one that keeps its rows from an image, which
  never takes over by itself. It is refused while the shard has a
  serving primary: a ready one whose node holds a lease, also while that
  node is emptied (it hands the shard over itself). It is refused, too, while
  the node of the old primary can still take writes because its lease has not
  ended: stop that node first. A node that had the only copy goes on without a
  lease, so make sure that it is gone, or its writes are lost, too. The plan
  keeps a `ForcedPromotion` entry with both positions and the records given up:
  the old primary's clock minus the replica's when both stand in one log,
  unknown otherwise.

A plane that lost its state (a new `--control-state`, or a node's data
directory brought to another plane) has no primary record of any
placed shard. A node reports a placed copy the plane has no record of
as a replica, so each such shard has no primary and no route, and the
plan's `refused_actions` names every one with "has no primary record".
Configured shards are not affected: they report as primaries. The plane
cannot tell a copy that led from a replica whose primary is gone, so it
promotes none of them. For each named shard, pick the copy to keep and
call `ForcePromoteReplica` with `accept_record_loss = true`; with one
copy nothing is given up beyond what the plane could not see.

After any promotion, automatic or forced, the plane's record holds the
old primary as a replica. A report that states another role than the
record is taken with the recorded role, and the log notes the
difference, so a node reporting from a plan older than the promotion
cannot undo it, while its rows, readiness and position are still
recorded. A returning old primary further along in its own log is not
promoted at a later failover: its log is not the one the current
primary reported.

Limits, stated plainly:

1. The plane knows only what the primary last reported. Writes it
   acknowledged after that report cannot be checked, and with
   asynchronous replication a promotion can lose them. The node agent
   reports every `--node-report-ms` (10 seconds unless set) and after
   every flush, so those are the writes of one report interval, or of
   the rest of its lease when it was cut off. Only synchronous
   replication or quorum acknowledgement would close this; neither
   exists yet.
2. Row counts alone would not do: a delete keeps the count and a
   compaction renumbers rows. The log position decides; rows are only
   a cross-check.

## Action protocol

`GetClusterPlan` returns durable, idempotent actions (and, since
2026-09-04, the published topology routes). Node workers execute only
actions assigned to their node:

- `COPY_REPLICA`: bootstrap a copy from the source's snapshot and catch
  its WAL tail up ("Replica bootstrap" above);
- `DROP_REPLICA`: remove a retired copy after promotion;
- `COMPACT_SHARD`: run bounded segment compaction;
- `SPLIT_SHARD`: build every child covering the source range ("Shard
  split" above);
- `MERGE_SHARDS`: combine the named adjacent pair.

`CompletePlacementAction` is the commit point. COPY/COMPACT/MERGE return one
ready output, SPLIT returns every child, and DROP returns no output. Completion
validates the assigned node, target generation, scoring and analysis identity,
row conservation, dense tombstone-free rewrite, and exact hash-range tiling.
Invalid or partial output leaves the action and live topology unchanged.

A copy, a split, a compaction and a merge start from the primary of the shard.
When another copy has become the primary since, or the primary has another
generation, the plane takes the action back, refuses its result and plans it
again: the new primary can have writes that the old one lacks. A copy that
has become the primary itself, because the node of the earlier one was lost, is
still completed. A copy that a lost node was to
make stays listed for that node, and holds off no split, compaction or
rebalance of the shard.

Completion acknowledgements are retained so a crash-window retry does not
repeat the mutation. The control state is written with fsync and atomic rename.
Only a complete gap-free topology is added to history and published to the
live coordinator. A shard on a draining node is routed to until another node
has taken it over. A shard whose primary cannot be reached keeps the route it
has: searches name it as lost, and the routes of the other shards go on to
change. Rollback restores a historical route set as a new, monotonic
topology generation.

## Embedded and mobile

The same authority can run in the application process. A phone remains a
private one-node or multi-shard local cluster: registration, reconciliation,
compaction, and ranking all stay in process, and no phone index or query is
sent to the server. This is local coordination, not federation.

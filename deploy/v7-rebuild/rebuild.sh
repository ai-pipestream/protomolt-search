#!/usr/bin/env bash
#
# v7 rebuild driver: build a fresh multi-field shard set from the raw
# chunk texts + embeddings, with block-aligned shard cuts.
#
# The directory name is historical. The pinned vector backend uses the v7
# container with one shared calibration; the current BM25 writer emits v8.
# Check actual reader compatibility before deciding to rebuild; see README.md.
#
# Usage: rebuild.sh <stage> [stage...]
#
#   plan       print the corpus math, the cut plan, and the disk estimate
#   up         start the analysis sidecar and N EMPTY shard nodes
#   sidecar    start just the analysis sidecar (it is shared by every node)
#   calibrate  fit the seed calibration once into $OUT/calibration.json
#   ingest     run one court_ingest driver per shard, in parallel
#   down       stop the nodes (they flush their indexes on SIGTERM)
#   serve      restart the nodes on the built shards, plus a coordinator
#   stop       stop everything this script started
#   status     show what is running
#
# Every stage is idempotent-ish and safe to run alone; `up` refuses to
# start on top of an existing index unless FORCE=1.
#
# Configuration is environment variables, all with full-corpus defaults:
#
#   OUT, CHUNKS, EMB, CASE_NAMES, SHARDS, DIM, BLOCK, CHUNK_BLOCKS,
#   FIELDS, PORT_BASE, COORD_PORT, SIDECAR_PORT, SIDECAR_BIN,
#   OFFSET_STRIDE, EMBEDDINGS_DIR, BIN, INGEST, PROBE, VERIFY,
#   READY_TIMEOUT_S, EMBED_TIMEOUT_S, LEXICAL_ONLY (readiness.sh),
#   WAVE (shards ingesting at once), DISK_MARGIN_GB, BODY_COLUMNS,
#   VOCAB / VOCAB_WINDOW_DOCS / VOCAB_TOP_K (vocabulary harvesting, off
#   unless VOCAB=1; see docs/VOCABULARY-INDEX.md)
#
# Multi-host fleets (docs: sea-of-slop design-notes/fleet-4-machine-plan):
# the cut plan is global, so every host runs THIS script with the same
# SHARDS/EMB/BLOCK and only starts its own shards. One host per shard:
#
#   LOCAL_SHARDS   space-separated shard indexes this host starts, serves,
#                  and stops (default: all of them, the single-box case)
#   NODE_LIST      the fleet-wide comma-separated node address list, in
#                  shard order, when the nodes are not all on this box
#   SCAN_MEMORY_BYTES  what each local node keeps of its sealed vectors
#                  ready to scan (--scan-memory-bytes). A node's own default
#                  is half of the machine; default here: that half shared
#                  by the LOCAL_SHARDS nodes
#   WRITE_MEMORY_BYTES  what each local node may hold of rows in no segment
#                  yet (--write-memory-bytes); default here: a quarter of
#                  the machine, shared the same way
#   LISTEN_HOST    the address the local nodes bind (default 127.0.0.1);
#                  off-loopback listeners get --allow-plaintext unless
#                  TLS_ARGS carries the certificate flags
#   TLS_ARGS       extra flags for every node, the coordinator, and the
#                  tools (e.g. --tls-cert=... --tls-key=... --tls-client-ca=...
#                  --tls-ca=... --tls-client-cert=... --tls-client-key=...
#                  --udp-hmac-key=...); mkcerts.sh issues the files, and
#                  each process takes the flags it uses (docs/security.md)
#   BEARER_TOKENS  the coordinator's public principals (a TOML file,
#                  --bearer-tokens); unset serves anonymous callers
#   BEARER_TOKEN_FILE  the token the tools (the verifier, the console)
#                  present to the coordinator (--bearer-token-file)
#   SIDECAR_ADDR   the analysis sidecar URL every node, driver, and
#                  coordinator uses (default http://127.0.0.1:$SIDECAR_PORT);
#                  the sidecar is only started here when it is local, and
#                  local or remote it must answer an embed probe ($PROBE)
#                  on every host that runs a stage using it
#   RUN_COORD      1 (default) to start the coordinator in `serve`; 0 on
#                  hosts that only serve shards
#   COORD_HOST     the coordinator's bind address (default 127.0.0.1)
#   INGEST_SHARDS  shard indexes the ingest stage drives from this host
#                  (default: all; the drivers only need the nodes and the
#                  sidecar reachable, so one host can drive the fleet)
#
# Placement leaves (docs/placement.md), 2026-09-05: one run of this script
# builds ONE leaf's shard set from that leaf's input files; a fleet with
# several leaves runs it once per leaf with disjoint OUT, ports, and slot
# ranges, and a root coordinator over a shard map that names them all:
#
#   SLOT_BASE      added to every slot offset (default 0), so a later
#                  leaf's id range sits above an earlier leaf's
#   CONTIGUOUS_SLOTS=1  offset[i] = SLOT_BASE + rows of shards before i
#                  (no stride headroom), which a relay coordinator
#                  requires of its children (docs/relay-coordinators.md)
#   CLUSTER_META   court_ingest --cluster-meta table; when set the nodes
#                  also declare --facet-fields=court --integer-fields=year,decided
#   NODE_EXTRA_ARGS / COORD_EXTRA_ARGS  extra flags appended to every
#                  node / to the coordinator (word-split), e.g.
#                  --placement-column=placement --placement-leaf=<code>
#                  --placement-tree=<the coordinator's shard map>, the
#                  last making the node refuse a direct row outside its
#                  leaf's predicates (docs/placement.md)
#   SHARD_MAP      the coordinator takes --shard-map=<toml> instead of
#                  --nodes=$NODE_LIST
#   CALIBRATION    an existing calibration.json the calibrate stage copies
#                  into $OUT instead of fitting a new one
#
# The vector backend every shard is set up with before its first vector,
# for the calibrate and ingest stages. No default: the settings are part of
# the index and cannot change once a shard holds a vector.
#
#   VECTOR_BACKEND hnsw or turbovec
#   HNSW_M, HNSW_EF_CONSTRUCTION  the graph's neighbors per node and build
#                  beam, required with VECTOR_BACKEND=hnsw
#
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"

OUT=${OUT:-/work/court-corpus/shards-v7}
CHUNKS=${CHUNKS:-/work/court-corpus/chunks-full.ndjson}
EMB=${EMB:-/work/court-corpus/embeddings-full.bin}
CASE_NAMES=${CASE_NAMES:-/work/court-corpus/case-names.tsv}
SHARDS=${SHARDS:-8}
DIM=${DIM:-256}
BLOCK=${BLOCK:-8192}
CHUNK_BLOCKS=${CHUNK_BLOCKS:-8192}
FIELDS=${FIELDS:-body,case_name}
# A/B columns: extra copies of the body text under different analysis,
# as extra BM25 fields over the SAME slot space, so comparing two
# analysis chains is a query-time choice of field rather than a second
# index. Format: name:tokenizer:stemmer:source,... (numeric sidecar enum
# values). Every name listed here must also appear in FIELDS, after
# "body" and before "case_name". A body column costs roughly another
# whole .bm25, so this is for slices, not for the full corpus.
#
#   FIELDS=body,body_norm,case_name BODY_COLUMNS=body_norm:1:2:3
#
# (source 3 = SOURCE_NORMALIZED_STEMS: rungs run, then the stemmer.)
BODY_COLUMNS=${BODY_COLUMNS:-}
# Vocabulary harvesting (docs/VOCABULARY-INDEX.md): VOCAB=1 turns on each
# node's inline vocabulary accumulator, which seals sketch snapshots under
# <index>.vocab/ as ingest proceeds. No cost to the index itself; merge the
# per-shard snapshots afterward with examples/vocab_drift --merge.
VOCAB=${VOCAB:-}
VOCAB_WINDOW_DOCS=${VOCAB_WINDOW_DOCS:-}
VOCAB_TOP_K=${VOCAB_TOP_K:-}
PORT_BASE=${PORT_BASE:-59300}
COORD_PORT=${COORD_PORT:-59291}
SIDECAR_PORT=${SIDECAR_PORT:-59202}
# The pure-Rust turbo-kserve server (`cargo build --release -p turbo-kserve`
# in `ai-pipestream/turboembed`) serves both `AnalysisService` and KServe v2
# embeddings. Alternatively set `SIDECAR_ADDR=turbo` for in-process lexical
# analysis on each node, with either TURBO_EMBED_BUNDLE naming a bundle for
# in-process embedding or LEXICAL_ONLY=1 declaring that no query is embedded.
SIDECAR_BIN=${SIDECAR_BIN:-/work/worktrees/turboembed/turboembed/target/release/turbo-kserve}
# The bundle directory turbo-kserve serves query embeddings from
# (`TURBO_KSERVE_BUNDLE_DIR`). Ingest does not need it -- vectors come from
# the embeddings file -- but every query path does, so the serve stage would
# otherwise come up unable to embed a query.
EMBEDDINGS_DIR=${EMBEDDINGS_DIR:-/work/court-corpus/models}
BIN=${BIN:-$REPO/target/release/pipestream-search}
INGEST=${INGEST:-$REPO/target/release/examples/court_ingest}
PROBE=${PROBE:-$REPO/target/release/examples/analyze_probe}
VERIFY=${VERIFY:-$REPO/target/release/examples/v7_verify}

# Resource cadence for the data plane: shard nodes and the coordinator run
# niced so an interactive shell and the analysis sidecar stay responsive
# while the fleet is ingesting or serving. The sidecar itself is NOT niced
# (it is the ingest throughput ceiling). NICE=0 disables.
NICE=${NICE:-5}
NICE_PREFIX=()
((NICE == 0)) || NICE_PREFIX=(nice -n "$NICE")

RUN="$OUT/run"
LOGS="$OUT/logs"

LISTEN_HOST=${LISTEN_HOST:-127.0.0.1}
COORD_HOST=${COORD_HOST:-127.0.0.1}
RUN_COORD=${RUN_COORD:-1}
TLS_ARGS=${TLS_ARGS:-}
# Read as an array once; a word-split of the same string later would
# re-split on every use.
read -r -a TLS_ARG_LIST <<<"$TLS_ARGS"
BEARER_TOKENS=${BEARER_TOKENS:-}
BEARER_TOKEN_FILE=${BEARER_TOKEN_FILE:-}
SLOT_BASE=${SLOT_BASE:-0}
CONTIGUOUS_SLOTS=${CONTIGUOUS_SLOTS:-}
CLUSTER_META=${CLUSTER_META:-}
SHARD_MAP=${SHARD_MAP:-}
CALIBRATION=${CALIBRATION:-}
read -r -a NODE_EXTRA_ARG_LIST <<<"${NODE_EXTRA_ARGS:-}"
read -r -a COORD_EXTRA_ARG_LIST <<<"${COORD_EXTRA_ARGS:-}"
# Typed columns the nodes declare when the ingest carries cluster
# metadata (court facet, filing year, filing date).
COLUMN_ARGS=()
[[ -n $CLUSTER_META ]] && COLUMN_ARGS=(--facet-fields=court --integer-fields=year,decided)
# What a tool dials the fleet with: the TLS flags it knows (the CA and
# the client identity; it leaves the listener flags alone) plus the
# bearer token for the coordinator's public surface.
CLIENT_ARG_LIST=("${TLS_ARG_LIST[@]}")
[[ -n $BEARER_TOKEN_FILE ]] && CLIENT_ARG_LIST+=(--bearer-token-file="$BEARER_TOKEN_FILE")

die() { echo "rebuild: $*" >&2; exit 1; }
say() { echo "== $*"; }

# The court_ingest flags for the vector backend VECTOR_BACKEND names.
backend_args() {
  : "${VECTOR_BACKEND:?set VECTOR_BACKEND (hnsw or turbovec)}"
  case $VECTOR_BACKEND in
    turbovec) BACKEND_ARGS=(--vector-backend=turbovec) ;;
    hnsw)
      : "${HNSW_M:?set HNSW_M with VECTOR_BACKEND=hnsw}"
      : "${HNSW_EF_CONSTRUCTION:?set HNSW_EF_CONSTRUCTION with VECTOR_BACKEND=hnsw}"
      BACKEND_ARGS=(--vector-backend=hnsw --hnsw-m="$HNSW_M"
        --hnsw-ef-construction="$HNSW_EF_CONSTRUCTION")
      ;;
    *) die "VECTOR_BACKEND=$VECTOR_BACKEND: name hnsw or turbovec" ;;
  esac
}

# --- corpus math ------------------------------------------------------
#
# The embeddings file is fixed stride, so the corpus size is arithmetic on
# its length -- no walk of the 126 GB chunks file. The chunk/embedding
# join is verified per position during ingest, which is the real check.

# A host that only serves shards need not hold the embeddings file: the
# cut plan is a function of its LENGTH, so EMB_BYTES can stand in for it
# (print it on the driver host with `stat -c%s "$EMB"`).
REC=$((12 + DIM * 4))
if [[ -f $EMB ]]; then
  EMB_BYTES=$(stat -c%s "$EMB")
elif [[ -n ${EMB_BYTES:-} ]]; then
  :
else
  die "no embeddings file at $EMB (set EMB_BYTES on hosts that only serve shards)"
fi
(((EMB_BYTES - 12) % REC == 0)) ||
  die "$EMB is $EMB_BYTES bytes: not a 12-byte header plus whole dim-$DIM records"
M=$(((EMB_BYTES - 12) / REC))

FULL_BLOCKS=$((M / BLOCK))
TAIL=$((M % BLOCK))
((FULL_BLOCKS >= SHARDS)) || die "$M chunks is fewer than $BLOCK x $SHARDS: raise BLOCK or drop SHARDS"
BASE_BLOCKS=$((FULL_BLOCKS / SHARDS))
EXTRA=$((FULL_BLOCKS % SHARDS))

# Rows per shard: whole blocks everywhere, with the corpus tail landing on
# the LAST shard. These cuts preserve corpus geometry; shared calibration
# no longer requires block alignment for distributed score equivalence.
declare -a ROWS STARTS OFFSETS
start=0
for ((i = 0; i < SHARDS; i++)); do
  blocks=$((BASE_BLOCKS + (i < EXTRA ? 1 : 0)))
  rows=$((blocks * BLOCK))
  ((i == SHARDS - 1)) && rows=$((rows + TAIL))
  ROWS[i]=$rows
  STARTS[i]=$start
  start=$((start + rows))
done
((start == M)) || die "internal: cut plan covers $start of $M chunks"

MAXROWS=0
for ((i = 0; i < SHARDS; i++)); do ((ROWS[i] > MAXROWS)) && MAXROWS=${ROWS[i]}; done
# Global id space: shard i owns [i*STRIDE, i*STRIDE + rows). A block-
# aligned stride keeps `global_id / BLOCK` a unique (shard, block) pair,
# and the default leaves 100% headroom for later appends.
if [[ -n ${OFFSET_STRIDE:-} ]]; then
  STRIDE=$OFFSET_STRIDE
else
  STRIDE=$(((MAXROWS * 2 + BLOCK - 1) / BLOCK * BLOCK))
fi
((STRIDE % BLOCK == 0)) || die "OFFSET_STRIDE=$STRIDE is not a multiple of $BLOCK"
((STRIDE >= MAXROWS)) || die "OFFSET_STRIDE=$STRIDE is smaller than the largest shard ($MAXROWS)"
((SLOT_BASE % BLOCK == 0)) || die "SLOT_BASE=$SLOT_BASE is not a multiple of $BLOCK"
if [[ $CONTIGUOUS_SLOTS == 1 ]]; then
  # Contiguous: shard i starts where shard i-1's rows end, so a relay
  # coordinator can present the set as one range. No append headroom.
  for ((i = 0; i < SHARDS; i++)); do OFFSETS[i]=$((SLOT_BASE + STARTS[i])); done
else
  for ((i = 0; i < SHARDS; i++)); do OFFSETS[i]=$((SLOT_BASE + i * STRIDE)); done
fi

SPLITS=""
for ((i = 1; i < SHARDS; i++)); do SPLITS="${SPLITS:+$SPLITS,}${STARTS[i]}"; done

# --- disk model -------------------------------------------------------
#
# Bytes per chunk, measured on the 827k canary rebuild (dim 256, 4-bit,
# body + case_name). They scale linearly: the postings, the stored texts,
# and the log are all per-document.
#
# The build directory is what makes a rebuild disk-hungry: while a shard
# ingests, its texts spill and sort runs sit on disk at ~1.5x the size of
# the .bm25 they eventually become, and both exist at once during Flush.
# So the peak is NOT the finished size -- it is
#   (finished shards) + (concurrently building shards, mid-Flush)
# and WAVE is the knob that bounds the second term.
B_TV=${B_TV:-133}
B_BM25=${B_BM25:-5178}
B_WAL=${B_WAL:-2480}
B_BUILD=${B_BUILD:-7630}
# How many shards ingest at once. Fewer = lower peak, same total work.
WAVE=${WAVE:-$SHARDS}
((WAVE >= 1 && WAVE <= SHARDS)) || die "WAVE=$WAVE must be between 1 and $SHARDS"
# Free space a wave must leave behind, so a mis-modelled shard cannot
# fill the filesystem out from under the rest of the box.
DISK_MARGIN_GB=${DISK_MARGIN_GB:-100}

free_gb() { df --output=avail -k "$OUT_PARENT" | tail -1 | awk '{printf "%d", $1/1048576}'; }
OUT_PARENT=$(dirname "$OUT")

# Finished-shard and mid-flush footprints, in bytes, for an average shard.
shard_finished_bytes() { echo $((M / SHARDS * (B_TV + B_BM25 + B_WAL))); }
shard_flushing_bytes() { echo $((M / SHARDS * (B_TV + B_BM25 + B_WAL + B_BUILD))); }
steady_gb() { echo $((M * (B_TV + B_BM25 + B_WAL) / 1000000000)); }
# Worst moment: the last wave flushing while every earlier wave sits
# finished on disk.
peak_gb() {
  echo $(((SHARDS - WAVE) * $(shard_finished_bytes) / 1000000000 +
    WAVE * $(shard_flushing_bytes) / 1000000000))
}

if [[ -z ${NODE_LIST:-} ]]; then
  NODE_LIST=""
  for ((i = 0; i < SHARDS; i++)); do
    NODE_LIST="${NODE_LIST:+$NODE_LIST,}127.0.0.1:$((PORT_BASE + i))"
  done
fi
IFS=',' read -r -a NODE_ADDRS <<<"$NODE_LIST"
((${#NODE_ADDRS[@]} == SHARDS)) ||
  die "NODE_LIST names ${#NODE_ADDRS[@]} nodes but SHARDS=$SHARDS"

# The shards THIS host owns. Default: every shard (one box). A fleet host
# lists its own; the port of shard i is always PORT_BASE + i so a host
# owning shards 5 and 7 listens on PORT_BASE+5 and PORT_BASE+7.
if [[ -n ${LOCAL_SHARDS:-} ]]; then
  read -r -a LOCAL <<<"$LOCAL_SHARDS"
else
  LOCAL=()
  for ((i = 0; i < SHARDS; i++)); do LOCAL+=("$i"); done
fi
for i in "${LOCAL[@]}"; do
  ((i >= 0 && i < SHARDS)) || die "LOCAL_SHARDS names shard $i outside 0..$((SHARDS - 1))"
done
if [[ -n ${INGEST_SHARDS:-} ]]; then
  read -r -a INGEST_LIST <<<"$INGEST_SHARDS"
else
  INGEST_LIST=()
  for ((i = 0; i < SHARDS; i++)); do INGEST_LIST+=("$i"); done
fi

SIDECAR_ADDR=${SIDECAR_ADDR:-http://127.0.0.1:$SIDECAR_PORT}
# The heap tail seals into a segment at this many documents (the node's
# default is 500,000); a small host bounds its ingest memory by lowering it.
SEAL_TAIL_DOCS=${SEAL_TAIL_DOCS:-}
# Rows per driver block: a block's documents, then the same rows' vectors
# (the driver's default is 8192; see README "Running it").
INGEST_BLOCK=${INGEST_BLOCK:-}
# INGEST_RESUME=1 passes --resume: each driver asks its node how many
# rows it holds and continues from there (a driver that died, a node
# restarted mid-ingest).
INGEST_RESUME=${INGEST_RESUME:-}
is_local() { local x; for x in "${LOCAL[@]}"; do [[ $x == "$1" ]] && return 0; done; return 1; }
# Off-loopback plaintext must be asked for by name (docs/security.md);
# TLS flags in TLS_ARGS replace it.
PLAINTEXT_ARGS=()
if [[ $LISTEN_HOST != 127.0.0.1 && $LISTEN_HOST != localhost && $TLS_ARGS != *--tls-cert* ]]; then
  PLAINTEXT_ARGS=(--allow-plaintext)
fi

# --- stages -----------------------------------------------------------

stage_plan() {
  say "corpus"
  printf '  embeddings   %s (%s bytes, dim %d, %d records)\n' "$EMB" "$EMB_BYTES" "$DIM" "$M"
  printf '  chunks       %s\n' "$CHUNKS"
  printf '  case names   %s (%s lines)\n' "$CASE_NAMES" \
    "$([[ -f $CASE_NAMES ]] && wc -l <"$CASE_NAMES" || echo MISSING)"
  say "block math"
  printf '  %d chunks = %d x %d + %d\n' "$M" "$FULL_BLOCKS" "$BLOCK" "$TAIL"
  printf '  %d shards: %d whole blocks each, %d shards get one more, tail on the last\n' \
    "$SHARDS" "$BASE_BLOCKS" "$EXTRA"
  say "cut plan (--split-points=$SPLITS)"
  printf '  %-5s %-12s %-12s %-12s %s\n' shard start rows blocks slot_offset
  for ((i = 0; i < SHARDS; i++)); do
    printf '  %-5d %-12d %-12d %-12s %d\n' "$i" "${STARTS[i]}" "${ROWS[i]}" \
      "$((ROWS[i] / BLOCK))$( ((i == SHARDS - 1 && TAIL > 0)) && echo "+$TAIL")" "${OFFSETS[i]}"
  done
  say "disk (per-chunk constants measured on the 827k canary)"
  printf '  out dir      %s\n' "$OUT"
  printf '  free now     %d GB\n' "$(free_gb)"
  printf '  %-12s %6d B/chunk  %6d GB\n' vectors "$B_TV" "$((M * B_TV / 1000000000))"
  printf '  %-12s %6d B/chunk  %6d GB\n' postings "$B_BM25" "$((M * B_BM25 / 1000000000))"
  printf '  %-12s %6d B/chunk  %6d GB\n' wal "$B_WAL" "$((M * B_WAL / 1000000000))"
  printf '  %-12s %6d B/chunk  %6d GB  (transient: texts + sort runs, freed at Flush)\n' \
    build-dir "$B_BUILD" "$((M * B_BUILD / 1000000000))"
  printf '  steady state after the rebuild: %d GB\n' "$(steady_gb)"
  printf '  peak with WAVE=%d concurrent shards: %d GB\n' "$WAVE" "$(peak_gb)"
  say "nodes"
  printf '  %s\n' "$NODE_LIST"
  printf '  fields=%s stream-search=on chunk-blocks=%d\n' "$FIELDS" "$CHUNK_BLOCKS"
}

stage_up() {
  mkdir -p "$OUT" "$RUN" "$LOGS"
  if ! [[ ${FORCE:-0} == 1 ]]; then
    shopt -s nullglob
    local existing=("$OUT"/shard-*.tv)
    shopt -u nullglob
    ((${#existing[@]} == 0)) ||
      die "$OUT already holds ${#existing[@]} shard indexes; this stage builds FRESH shards (FORCE=1 to override)"
  fi
  sidecar_up
  for i in "${LOCAL[@]}"; do
    [[ -f $RUN/node-$i.pid ]] && kill -0 "$(cat "$RUN/node-$i.pid")" 2>/dev/null &&
      die "node $i already running (pid $(cat "$RUN/node-$i.pid"))"
    start_node "$i"
    say "node $i on $LISTEN_HOST:$((PORT_BASE + i)), offset ${OFFSETS[i]}, ${ROWS[i]} rows expected"
  done
}

# Launch one node and wait for it to listen.
#
# The node ports live inside this box's ephemeral range
# (/proc/sys/net/ipv4/ip_local_port_range is 32768-60999), so an unrelated
# outbound connection can be holding one at exactly the wrong moment and
# the bind fails with EADDRINUSE. It is transient, so retry; the permanent
# fix is to reserve the block:
#   sysctl -w net.ipv4.ip_local_reserved_ports=59290-59310
start_node() {
  local i=$1 port=$((PORT_BASE + i)) attempt
  # The embedding the corpus vectors came from (#392). No default: the
  # script cannot know which model produced the embeddings file.
  : "${EMBED_MODEL:?set EMBED_MODEL to the model that produced the corpus embeddings}"
  : "${EMBED_SIMILARITY:?set EMBED_SIMILARITY (dot_product, max_inner_product or cosine)}"
  : "${EMBED_NORMALIZE:?set EMBED_NORMALIZE (true or false)}"
  # A node reopens a shard with the backend its settings name, so every
  # start (ingest, up, serve, restarts) names the one the shards were set
  # up with.
  : "${VECTOR_BACKEND:?set VECTOR_BACKEND (hnsw or turbovec) to the backend the shards were set up with}"
  # court_ingest says turbovec; the node knows that backend as
  # embedded-turbovec.
  local node_backend
  case $VECTOR_BACKEND in
    hnsw) node_backend=hnsw ;;
    turbovec) node_backend=embedded-turbovec ;;
    *) die "VECTOR_BACKEND=$VECTOR_BACKEND: name hnsw or turbovec" ;;
  esac
  # glibc arenas: a node's ingest allocates a tail from whichever thread
  # serves the stream and frees it at the seal; with one arena per
  # thread the freed memory is not reused across threads and the
  # resident set grows by a tail per seal (measured 4 GB per million
  # rows on 2026-09-04). Two arenas keep it flat.
  export MALLOC_ARENA_MAX=${MALLOC_ARENA_MAX:-2}
  local machine
  machine=$(awk '/^MemTotal:/ { printf "%d", $2 * 1024 }' /proc/meminfo)
  for attempt in 1 2 3 4 5; do
    "${NICE_PREFIX[@]}" "$BIN" --role=node \
      --node-listen="$LISTEN_HOST:$port" \
      --index="$OUT/shard-$i.tv" \
      --vector-backend="$node_backend" \
      --vector-field=vector \
      --vector-embedding-model="$EMBED_MODEL" \
      --vector-embedding-dims="$DIM" \
      --vector-embedding-similarity="$EMBED_SIMILARITY" \
      --vector-embedding-normalize="$EMBED_NORMALIZE" \
      --slot-offset="${OFFSETS[i]}" \
      --chunk-blocks="$CHUNK_BLOCKS" \
      --scan-memory-bytes="${SCAN_MEMORY_BYTES:-$((machine / 2 / ${#LOCAL[@]}))}" \
      --write-memory-bytes="${WRITE_MEMORY_BYTES:-$((machine / 4 / ${#LOCAL[@]}))}" \
      --dim="$DIM" --bit-width=4 \
      --bm25-fields="$FIELDS" \
      --stream-search \
      --analysis-addr="$SIDECAR_ADDR" \
      "${PLAINTEXT_ARGS[@]}" "${TLS_ARG_LIST[@]}" \
      "${COLUMN_ARGS[@]}" "${NODE_EXTRA_ARG_LIST[@]}" \
      ${SEAL_TAIL_DOCS:+--seal-tail-docs="$SEAL_TAIL_DOCS"} \
      ${VOCAB:+--vocab=true} \
      ${VOCAB_WINDOW_DOCS:+--vocab-window-docs="$VOCAB_WINDOW_DOCS"} \
      ${VOCAB_TOP_K:+--vocab-top-k="$VOCAB_TOP_K"} \
      >>"$LOGS/node-$i.log" 2>&1 &
    local pid=$!
    echo "$pid" >"$RUN/node-$i.pid"
    # A node with a catalog verifies every sealed artifact before it
    # listens: about 5 minutes for 60 segments on a Pi (2026-09-04).
    local waited
    for waited in $(seq 1 "${NODE_OPEN_WAIT:-900}"); do
      port_open "$port" && return 0
      kill -0 "$pid" 2>/dev/null || break
      sleep 1
    done
    kill -0 "$pid" 2>/dev/null && die "node $i never opened :$port"
    grep -q 'AddrInUse' "$LOGS/node-$i.log" ||
      die "node $i exited; see $LOGS/node-$i.log"
    say "node $i lost the bind race for :$port (attempt $attempt), retrying"
    sleep 2
  done
  die "node $i could not bind :$port after 5 attempts"
}

stage_sidecar() { sidecar_up; }

stage_calibrate() {
  mkdir -p "$OUT" "$LOGS"
  backend_args
  if [[ $VECTOR_BACKEND == hnsw ]]; then
    say "the hnsw backend has no calibration; nothing to fit"
    return
  fi
  if [[ -f $OUT/calibration.json ]]; then
    say "calibration already at $OUT/calibration.json"
    return
  fi
  if [[ -n $CALIBRATION ]]; then
    [[ -f $CALIBRATION ]] || die "CALIBRATION=$CALIBRATION does not exist"
    cp "$CALIBRATION" "$OUT/calibration.json"
    say "calibration copied from $CALIBRATION (shared across leaves; scores stay comparable)"
    return
  fi
  say "fitting the seed calibration (streams $EMB once)"
  model_args
  "$INGEST" --nodes="$NODE_LIST" --embeddings="$EMB" --chunks="$CHUNKS" \
    --chunk-count="$M" --calibration="$OUT/calibration.json" --fit-only \
    "${MODEL_ARG_LIST[@]}" "${BACKEND_ARGS[@]}" "${CLIENT_ARG_LIST[@]}" 2>&1 |
    tee -a "$LOGS/calibrate.log"
}

# The model court_ingest names on each vector batch: the record beside
# $EMB names it when there is one ($EMB.model), and then nothing is
# passed; otherwise EMBED_MODEL is required and passed as the flag.
model_args() {
  MODEL_ARG_LIST=()
  if [[ ! -f $EMB.model ]]; then
    : "${EMBED_MODEL:?$EMB has no $EMB.model record: set EMBED_MODEL to the model that produced it}"
    MODEL_ARG_LIST=(--embedding-model="$EMBED_MODEL")
  fi
}

stage_ingest() {
  mkdir -p "$LOGS" "$RUN"
  backend_args
  local calibration_args=()
  if [[ $VECTOR_BACKEND == turbovec ]]; then
    [[ -f $OUT/calibration.json ]] || die "run the calibrate stage first"
    calibration_args=(--calibration="$OUT/calibration.json")
  fi
  [[ -f $CASE_NAMES ]] || die "no case-name table at $CASE_NAMES"
  model_args
  say "projected peak $(peak_gb) GB with WAVE=$WAVE, $(free_gb) GB free"
  local first n=${#INGEST_LIST[@]}
  for ((first = 0; first < n; first += WAVE)); do
    local last=$((first + WAVE - 1))
    ((last >= n)) && last=$((n - 1))
    # A wave adds the building shards' spill on top of whatever is
    # already on disk. Refuse to start one that cannot finish rather
    # than discovering it hours in with a full filesystem.
    # The gate counts the shards of this wave that build on THIS host's
    # disk; a driver feeding a node on another host spills there.
    local here=0 j
    for ((j = first; j <= last; j++)); do
      is_local "${INGEST_LIST[j]}" && here=$((here + 1))
    done
    local need=$((here * $(shard_flushing_bytes) / 1000000000))
    local have; have=$(free_gb)
    ((have > need + DISK_MARGIN_GB)) ||
      die "wave $first..$last needs ~$need GB (+$DISK_MARGIN_GB margin) but only $have GB is free"
    say "wave: shards $first..$last (~$need GB of spill, $have GB free)"
    local pids=()
    for ((j = first; j <= last; j++)); do
      i=${INGEST_LIST[j]}
      "$INGEST" --nodes="$NODE_LIST" \
        --chunks="$CHUNKS" --embeddings="$EMB" \
        --case-names="$CASE_NAMES" \
        ${CLUSTER_META:+--cluster-meta="$CLUSTER_META"} \
        ${BODY_COLUMNS:+--body-columns="$BODY_COLUMNS"} \
        --chunk-count="$M" \
        --split-points="$SPLITS" \
        "${calibration_args[@]}" "${BACKEND_ARGS[@]}" \
        --first-shard="$i" --end-shard="$((i + 1))" \
        --analysis-addr="$SIDECAR_ADDR" \
        ${INGEST_BLOCK:+--ingest-block="$INGEST_BLOCK"} \
        ${INGEST_RESUME:+--resume} \
        "${MODEL_ARG_LIST[@]}" "${CLIENT_ARG_LIST[@]}" \
        >>"$LOGS/ingest-$i.log" 2>&1 &
      pids+=($!)
      echo $! >"$RUN/ingest-$i.pid"
      say "  driver for shard $i: ${ROWS[i]} chunks from ${STARTS[i]} (pid ${pids[-1]})"
    done
    local rc=0 p
    for p in "${pids[@]}"; do wait "$p" || rc=$?; done
    ((rc == 0)) || die "an ingest driver failed (rc $rc); see $LOGS/ingest-*.log"
    say "wave $first..$last done, $(free_gb) GB free"
  done
  say "all drivers finished"
  grep -h 'chunks ingested' "$LOGS"/ingest-*.log || true
  grep -h 'remote ingest complete' "$LOGS"/ingest-*.log | sort -u || true
}

stage_down() {
  local pids=() pid
  for i in "${LOCAL[@]}"; do
    [[ -f $RUN/node-$i.pid ]] || continue
    pid=$(cat "$RUN/node-$i.pid")
    if kill -0 "$pid" 2>/dev/null; then
      say "stopping node $i (pid $pid); it flushes on the way out"
      kill "$pid"
      pids+=("$pid")
    fi
    rm -f "$RUN/node-$i.pid"
  done
  # Wait on the recorded pids, never on a pattern: a pgrep for the node's
  # own command line also matches the shell running this script.
  for pid in "${pids[@]:-}"; do
    [[ -n $pid ]] || continue
    while kill -0 "$pid" 2>/dev/null; do sleep 2; done
  done
  say "nodes down"
}

stage_serve() {
  mkdir -p "$RUN" "$LOGS"
  # Check the whole set BEFORE starting anything. A missing .bm25 is the
  # one that matters: the node comes up healthy on vectors alone and puts
  # a silent hole in every lexical query, so catching it here beats
  # discovering it from a ranking. (The binary refuses an interrupted
  # build too; this also catches a .bm25 that was never started.)
  local missing=()
  for i in "${LOCAL[@]}"; do
    if [[ -f $OUT/shard-$i.tv.segments/segments.json ]]; then
      # The segment layout (the default): a published catalog is the
      # shard; its artifacts were hashed at each seal.
      :
    else
      [[ -f $OUT/shard-$i.tv ]] || missing+=("shard-$i.tv")
      [[ -f $OUT/shard-$i.tv.bm25 ]] || missing+=("shard-$i.tv.bm25")
    fi
    [[ -d $OUT/shard-$i.tv.bm25.build ]] && missing+=("shard-$i: build unfinished")
  done
  ((${#missing[@]} == 0)) || die "not ready to serve: ${missing[*]}"
  [[ $RUN_COORD != 1 || -x $VERIFY ]] ||
    die "no v7_verify at $VERIFY, so fleet readiness cannot be verified (cargo build --release --examples, or set VERIFY)"
  sidecar_up
  for i in "${LOCAL[@]}"; do
    start_node "$i"
  done
  say "serving shards ${LOCAL[*]} of $NODE_LIST (mmaps page in on first query)"
  if [[ $RUN_COORD != 1 ]]; then
    say "RUN_COORD=$RUN_COORD: no coordinator on this host; the fleet-wide readiness wait belongs to the coordinator host"
    return
  fi
  local coord_plain=()
  [[ $COORD_HOST != 127.0.0.1 && $COORD_HOST != localhost && $TLS_ARGS != *--tls-cert* ]] &&
    coord_plain=(--allow-plaintext)
  local topology_args=(--nodes="$NODE_LIST")
  [[ -n $SHARD_MAP ]] && topology_args=(--shard-map="$SHARD_MAP")
  "${NICE_PREFIX[@]}" "$BIN" --role=coordinator \
    --coord-listen="$COORD_HOST:$COORD_PORT" \
    "${topology_args[@]}" \
    --chunk-blocks="$CHUNK_BLOCKS" \
    --stream-search \
    --analysis-addr="$SIDECAR_ADDR" \
    "${coord_plain[@]}" "${TLS_ARG_LIST[@]}" "${COORD_EXTRA_ARG_LIST[@]}" \
    ${BEARER_TOKENS:+--bearer-tokens="$BEARER_TOKENS"} \
    >>"$LOGS/coordinator.log" 2>&1 &
  local coord_pid=$!
  echo "$coord_pid" >"$RUN/coordinator.pid"
  wait_port "$COORD_PORT" coordinator
  say "coordinator on $COORD_HOST:$COORD_PORT"
  # Report when the fleet can actually answer, so the next stage does not
  # measure a cluster that is still loading.
  say "waiting up to ${READY_TIMEOUT_S}s for all $SHARDS shards to answer health (they are still opening their postings)"
  wait_fleet_ready "$coord_pid"
  say "fleet ready on :$COORD_PORT"
}

stage_stop() {
  stage_down
  for name in coordinator sidecar; do
    [[ -f $RUN/$name.pid ]] || continue
    local pid; pid=$(cat "$RUN/$name.pid")
    kill -0 "$pid" 2>/dev/null && { say "stopping $name (pid $pid)"; kill "$pid"; }
    rm -f "$RUN/$name.pid"
  done
}

# Deep-verify every shard's .bm25 against its recorded section CRCs.
# A shard without the v8 integrity envelope does not open and fails the
# stage: rebuild it. Reads every byte, so expect roughly a minute per
# 50 GB shard; run it after a build, after copying shards between
# machines, or on bit-rot suspicion. Serving keeps working while it runs
# (read-only mmap).
stage_verify() {
  local bin=${BM25_VERIFY:-$REPO/target/release/examples/bm25_verify}
  [[ -x $bin ]] || die "no bm25_verify at $bin (cargo build --release --examples)"
  local files=()
  for i in "${LOCAL[@]}"; do
    [[ -f $OUT/shard-$i.tv.bm25 ]] || die "missing $OUT/shard-$i.tv.bm25"
    files+=("$OUT/shard-$i.tv.bm25")
  done
  "$bin" "${files[@]}" || die "bm25 integrity verification FAILED"
  say "bm25 shards ${LOCAL[*]} verified"
}

stage_status() {
  for f in "$RUN"/*.pid; do
    [[ -e $f ]] || { say "nothing running"; return; }
    local pid; pid=$(cat "$f")
    printf '  %-16s pid %-8s %s\n' "$(basename "$f" .pid)" "$pid" \
      "$(kill -0 "$pid" 2>/dev/null && echo up || echo DEAD)"
  done
  shopt -s nullglob
  for f in "$OUT"/shard-*.tv "$OUT"/shard-*.tv.bm25; do
    printf '  %-52s %s\n' "$(basename "$f")" "$(du -h "$f" | cut -f1)"
  done
  shopt -u nullglob
}

# shellcheck source=deploy/v7-rebuild/readiness.sh
source "$(dirname "${BASH_SOURCE[0]}")/readiness.sh"

ENGINE_REV=$(git -C "$REPO" rev-parse --short HEAD 2>/dev/null || echo unknown)

# Run one stage under the wall clock: print the elapsed time at stage end
# and append one JSON record to $OUT/timings.jsonl, so every rebuild leaves
# its own duration ledger next to the shards it built. A failed stage dies
# before the append, so the ledger records completed stages only.
run_stage() {
  local stage=$1 started ended
  started=$(date +%s)
  "stage_$stage"
  ended=$(date +%s)
  mkdir -p "$OUT"
  printf '{"stage":"%s","started_at":%d,"ended_at":%d,"elapsed_s":%d,"shards":%d,"corpus_chunks":%d,"engine_rev":"%s","out":"%s"}\n' \
    "$stage" "$started" "$ended" "$((ended - started))" "$SHARDS" "$M" \
    "$ENGINE_REV" "$OUT" >>"$OUT/timings.jsonl"
  say "stage $stage took $((ended - started))s"
}

(($# > 0)) || die "usage: rebuild.sh <plan|up|calibrate|ingest|down|serve|verify|stop|status>..."
for stage in "$@"; do
  case "$stage" in
    plan | up | sidecar | calibrate | ingest | down | serve | verify | stop | status) run_stage "$stage" ;;
    *) die "unknown stage $stage" ;;
  esac
done

#!/usr/bin/env bash
# Release dependency gate for the Rust product and isolated Rust experiments.
#
#   check-dependencies.sh                 the tree must hold the newest of everything
#   check-dependencies.sh --against REV   judge what changed here since REV
#
# Crates, branches and actions get newer without a commit here. With --against,
# a stale item does not fail if it was just as stale in the commit that this
# tree and REV both come from. It is listed at the end instead, and fails the
# daily run on main, which is the one without --against. Everything else fails
# either way.

set -euo pipefail

against=
case "$#:${1:-}" in
  0:) ;;
  2:--against) against=$2 ;;
  *)
    echo "usage: check-dependencies.sh [--against REV]" >&2
    exit 2
    ;;
esac

repo_dir="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$repo_dir"

for command in cargo cargo-audit git rg; do
  command -v "$command" >/dev/null || {
    echo "dependency gate requires $command" >&2
    exit 2
  }
done
if ! audit_version=$(cargo-audit --version 2>/dev/null); then
  echo "dependency gate requires cargo-audit 0.22.2: cargo install cargo-audit --locked --version 0.22.2" >&2
  exit 2
fi
if [[ $audit_version != "cargo-audit 0.22.2" ]]; then
  echo "dependency gate requires cargo-audit 0.22.2, found: $audit_version" >&2
  exit 2
fi

scratch=$(mktemp -d)
trap 'rm -rf "$scratch"' EXIT

# The tree to compare with.
base=
base_dir=$scratch/base
if [[ $# -gt 0 ]]; then
  if ! base=$(git merge-base HEAD "$against"); then
    echo "cannot compare with '$against': git finds no commit that both share" >&2
    exit 2
  fi
  mkdir "$base_dir"
  git archive "$base" | tar -x -C "$base_dir"
  echo "judging what changed since $base"
fi
stale_at_base=()

# Fails with a message for something stale. Given are also the lines that show
# it, and the names of what is stale in this tree and at the base, one a line.
# If the base holds every one of those names too, it is listed instead.
judge_stale() {
  local message=$1 shown=$2 here=$3 there=$4
  local own line
  own=$(comm -23 <(sort -u <<<"$here") <(sort -u <<<"$there"))
  if [[ -n $base && -n $here && -z $own ]]; then
    while IFS= read -r line; do
      stale_at_base+=("$line")
    done <<<"$shown"
    return 0
  fi
  echo "$message" >&2
  if [[ -n $base && -n $own ]]; then
    printf 'brought in here: %s\n' "${own//$'\n'/, }" >&2
  fi
  return 1
}

# What cargo would lock now for one manifest.
compatible_updates() {
  local manifest=$1
  local output
  if ! output=$(cargo update --locked --dry-run -v --manifest-path "$manifest" 2>&1); then
    printf '%s\n' "$output" >&2
    echo "cargo could not check $manifest" >&2
    return 1
  fi
  printf '%s\n' "$output"
}

# "name version -> version" of each crate that cargo would replace.
replacements() {
  sed -nE 's/^ *(Updating|Downgrading) (.+ -> .*)/\2/p' <<<"$1"
}

check_freshness() {
  local label=$1
  local manifest=$2
  local output here
  local there=
  output=$(compatible_updates "$repo_dir/$manifest")
  printf '%s\n' "$output"
  rg -q 'Locking [1-9][0-9]* package' <<<"$output" || return 0
  if [[ -e $base_dir/$manifest ]]; then
    there=$(compatible_updates "$base_dir/$manifest")
    there=$(replacements "$there")
  fi
  here=$(replacements "$output")
  judge_stale \
    "$label lockfile has compatible updates; run cargo update and validate them" \
    "$(sed "s/^/$label: /" <<<"$here")" \
    "$(sed 's/ -> .*//' <<<"$here")" "$(sed 's/ -> .*//' <<<"$there")"
}

# Every manifest that pins turboembed and every lockfile that resolves it must
# agree on one rev. benchmarks/ivf-eval takes the pin through the root crate by
# path, so a pin bump that skips its lockfile still builds; only this check
# catches it (issue #75).
check_turboembed_pin() {
  local manifest rev lockfile stale
  local -a revs=()
  for manifest in "$repo_dir/Cargo.toml" "$repo_dir/benchmarks/ann/Cargo.toml"; do
    while IFS= read -r rev; do
      revs+=("$rev")
    done < <(rg -o 'turboembed\.git", rev = "[0-9a-f]{40}"' "$manifest" |
      rg -o '[0-9a-f]{40}')
  done
  if [[ ${#revs[@]} -eq 0 ]]; then
    echo "turboembed pin could not be read from the manifests" >&2
    return 1
  fi
  if [[ $(printf '%s\n' "${revs[@]}" | sort -u | wc -l) -ne 1 ]]; then
    echo "turboembed is pinned at more than one rev across the manifests:" >&2
    printf '%s\n' "${revs[@]}" | sort -u >&2
    return 1
  fi
  rev=${revs[0]}
  for lockfile in \
    "$repo_dir/Cargo.lock" \
    "$repo_dir/benchmarks/ann/Cargo.lock" \
    "$repo_dir/benchmarks/ivf-eval/Cargo.lock"; do
    stale=$(rg -c 'source = "git\+https://github\.com/ai-pipestream/turboembed\.git' "$lockfile" || true)
    if [[ -z $stale ]] || ! rg -q "turboembed\.git\?rev=$rev#$rev\"" "$lockfile"; then
      echo "$lockfile does not resolve turboembed at the manifest pin $rev" >&2
      return 1
    fi
    if rg 'source = "git\+https://github\.com/ai-pipestream/turboembed\.git' "$lockfile" |
      rg -vq "rev=$rev#$rev\""; then
      echo "$lockfile still resolves turboembed at another rev; run cargo update -p turbo-client in its manifest directory" >&2
      return 1
    fi
  done
  printf 'turboembed pin\t%s\n' "$rev"
}

# The revisions of one repository that a lockfile holds.
locked_revisions() {
  local url=$1
  local lockfile=$2
  [[ -e $lockfile ]] || return 0
  sed -nE 's/^source = "git\+([^?#"]+)[^#"]*#([0-9a-f]{40})"$/\1 \2/p' "$lockfile" |
    awk -v url="$url" '$1 == url { print $2 }' | sort -u
}

check_live_ref() {
  local label=$1
  local url=$2
  local ref=$3
  local lockfile=$4
  local revision locked
  revision=$(git ls-remote "$url" "$ref" | awk 'NR == 1 { print $1 }')
  if [[ ! $revision =~ ^[0-9a-f]{40}$ ]]; then
    echo "$label live ref could not be resolved: $url $ref" >&2
    return 1
  fi
  if ! rg -q "#$revision\"$" "$repo_dir/$lockfile"; then
    locked=$(locked_revisions "$url" "$repo_dir/$lockfile")
    judge_stale \
      "$label lockfile does not pin live $ref at $revision" \
      "$label: ${locked//$'\n'/, } is locked, and $ref is at $revision" \
      "$locked" "$(locked_revisions "$url" "$base_dir/$lockfile")"
    return
  fi
  printf '%s\t%s\n' "$label" "$revision"
}

# What a workflow pins one action to.
action_pins() {
  local url=$1
  local workflow=$2
  local action=${url#https://*/}
  [[ -e $workflow ]] || return 0
  sed -nE "s#^.*uses: .*(${action%.git}@[^[:space:]]+).*#\1#p" "$workflow" | sort -u
}

check_action_pin() {
  local label=$1
  local url=$2
  local ref=$3
  local workflow=$4
  local revision latest_ref pins base_pins
  revision=$(git ls-remote "$url" "$ref" | awk 'NR == 1 { print $1 }')
  if [[ ! $revision =~ ^[0-9a-f]{40}$ ]]; then
    echo "$label live ref could not be resolved: $url $ref" >&2
    return 1
  fi
  latest_ref=$(git ls-remote --tags "$url" 'refs/tags/v*' |
    awk '$2 ~ /^refs\/tags\/v[0-9]+$/ { print $2 }' |
    sort -V | tail -1)
  pins=$(action_pins "$url" "$repo_dir/$workflow")
  base_pins=$(action_pins "$url" "$base_dir/$workflow")
  if [[ $latest_ref != "$ref" ]]; then
    judge_stale \
      "$label is not on the newest major action line: $latest_ref" \
      "$label: ${pins//$'\n'/, } is pinned, and the newest major is $latest_ref" \
      "$pins" "$base_pins"
    return
  fi
  if ! rg -Fq "@$revision" "$repo_dir/$workflow"; then
    judge_stale \
      "$label workflow does not pin live $ref at $revision" \
      "$label: ${pins//$'\n'/, } is pinned, and $ref is at $revision" \
      "$pins" "$base_pins"
    return
  fi
  printf '%s\t%s\n' "$label" "$revision"
}

check_freshness "product" "Cargo.toml"
check_freshness "residual-IVF experiment" "benchmarks/ivf-eval/Cargo.toml"
check_freshness "route-cost sidecar" "sidecars/route-cost/Cargo.toml"
check_freshness "ANN benchmark" "benchmarks/ann/Cargo.toml"
check_turboembed_pin

check_live_ref \
  "production TurboVec fork" \
  "https://github.com/ai-pipestream/turbovec.git" \
  "refs/heads/main" \
  "Cargo.lock"
check_live_ref \
  "distributed TurboVec facade" \
  "https://github.com/ai-pipestream/turbovec-grpc.git" \
  "refs/heads/main" \
  "Cargo.lock"
check_live_ref \
  "experimental upstream residual IVF" \
  "https://github.com/RyanCodrai/turbovec.git" \
  "refs/heads/feat/ivf-residual" \
  "benchmarks/ivf-eval/Cargo.lock"
check_action_pin \
  "Forgejo checkout action" \
  "https://data.forgejo.org/actions/checkout.git" \
  "refs/tags/v7" \
  ".forgejo/workflows/ci.yml"
check_action_pin \
  "Forgejo checkout action (main sync)" \
  "https://data.forgejo.org/actions/checkout.git" \
  "refs/tags/v7" \
  ".forgejo/workflows/sync-main.yml"
check_action_pin \
  "GitHub checkout action" \
  "https://github.com/actions/checkout.git" \
  "refs/tags/v7" \
  ".github/workflows/mobile-sdk.yml"
check_action_pin \
  "GitHub artifact action" \
  "https://github.com/actions/upload-artifact.git" \
  "refs/tags/v7" \
  ".github/workflows/mobile-sdk.yml"

tree_file=$scratch/tree
cargo tree --locked --manifest-path "$repo_dir/benchmarks/ivf-eval/Cargo.toml" \
  -e normal >"$tree_file"
if rg -qi '(^|[^[:alnum:]_-])(pyo3|turbovec-python)([^[:alnum:]_-]|$)' "$tree_file"; then
  echo "Python binding dependency found; the product and IVF experiment must remain pure Rust" >&2
  exit 1
fi

cargo audit --file "$repo_dir/Cargo.lock"
cargo audit --file "$repo_dir/benchmarks/ivf-eval/Cargo.lock"
cargo audit --file "$repo_dir/sidecars/route-cost/Cargo.lock"
cargo audit --file "$repo_dir/benchmarks/ann/Cargo.lock"

if [[ ${#stale_at_base[@]} -eq 0 ]]; then
  echo "dependency gate passed"
  exit 0
fi
cat <<EOF

THIS TREE IS NOT UP TO DATE. What follows was as stale at $base,
which this run compares with. It does not fail here. It fails the daily run on
main, until main has the updates:
EOF
printf '  %s\n' "${stale_at_base[@]}"
echo "dependency gate passed for what changed; ${#stale_at_base[@]} stale items are left to the daily run"

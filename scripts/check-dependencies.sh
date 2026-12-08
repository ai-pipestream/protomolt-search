#!/usr/bin/env bash
# Release dependency gate for the Rust product and isolated Rust experiments.

set -euo pipefail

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

check_freshness() {
  local label=$1
  local manifest=$2
  local output
  output=$(cargo update --locked --dry-run -v --manifest-path "$manifest" 2>&1)
  printf '%s\n' "$output"
  if rg -q 'Locking [1-9][0-9]* package' <<<"$output"; then
    echo "$label lockfile has compatible updates; run cargo update and validate them" >&2
    return 1
  fi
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

check_live_ref() {
  local label=$1
  local url=$2
  local ref=$3
  local lockfile=$4
  local revision
  revision=$(git ls-remote "$url" "$ref" | awk 'NR == 1 { print $1 }')
  if [[ ! $revision =~ ^[0-9a-f]{40}$ ]]; then
    echo "$label live ref could not be resolved: $url $ref" >&2
    return 1
  fi
  if ! rg -q "#$revision\"$" "$lockfile"; then
    echo "$label lockfile does not pin live $ref at $revision" >&2
    return 1
  fi
  printf '%s\t%s\n' "$label" "$revision"
}

check_action_pin() {
  local label=$1
  local url=$2
  local ref=$3
  local workflow=$4
  local revision latest_ref
  revision=$(git ls-remote "$url" "$ref" | awk 'NR == 1 { print $1 }')
  if [[ ! $revision =~ ^[0-9a-f]{40}$ ]]; then
    echo "$label live ref could not be resolved: $url $ref" >&2
    return 1
  fi
  latest_ref=$(git ls-remote --tags "$url" 'refs/tags/v*' |
    awk '$2 ~ /^refs\/tags\/v[0-9]+$/ { print $2 }' |
    sort -V | tail -1)
  if [[ $latest_ref != "$ref" ]]; then
    echo "$label is not on the newest major action line: $latest_ref" >&2
    return 1
  fi
  if ! rg -Fq "@$revision" "$workflow"; then
    echo "$label workflow does not pin live $ref at $revision" >&2
    return 1
  fi
  printf '%s\t%s\n' "$label" "$revision"
}

check_freshness "product" "$repo_dir/Cargo.toml"
check_freshness "residual-IVF experiment" "$repo_dir/benchmarks/ivf-eval/Cargo.toml"
check_freshness "route-cost sidecar" "$repo_dir/sidecars/route-cost/Cargo.toml"
check_freshness "ANN benchmark" "$repo_dir/benchmarks/ann/Cargo.toml"
check_turboembed_pin

check_live_ref \
  "production TurboVec fork" \
  "https://github.com/ai-pipestream/turbovec.git" \
  "refs/heads/main" \
  "$repo_dir/Cargo.lock"
check_live_ref \
  "distributed TurboVec facade" \
  "https://github.com/ai-pipestream/turbovec-grpc.git" \
  "refs/heads/main" \
  "$repo_dir/Cargo.lock"
check_live_ref \
  "experimental upstream residual IVF" \
  "https://github.com/RyanCodrai/turbovec.git" \
  "refs/heads/feat/ivf-residual" \
  "$repo_dir/benchmarks/ivf-eval/Cargo.lock"
check_action_pin \
  "Forgejo checkout action" \
  "https://data.forgejo.org/actions/checkout.git" \
  "refs/tags/v7" \
  "$repo_dir/.forgejo/workflows/ci.yml"
check_action_pin \
  "Forgejo checkout action (main sync)" \
  "https://data.forgejo.org/actions/checkout.git" \
  "refs/tags/v7" \
  "$repo_dir/.forgejo/workflows/sync-main.yml"
check_action_pin \
  "GitHub checkout action" \
  "https://github.com/actions/checkout.git" \
  "refs/tags/v7" \
  "$repo_dir/.github/workflows/mobile-sdk.yml"
check_action_pin \
  "GitHub artifact action" \
  "https://github.com/actions/upload-artifact.git" \
  "refs/tags/v7" \
  "$repo_dir/.github/workflows/mobile-sdk.yml"

tree_file=$(mktemp)
trap 'rm -f "$tree_file"' EXIT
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

echo "dependency gate passed"

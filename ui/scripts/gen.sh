#!/usr/bin/env bash
# Regenerates ui/src/gen (TypeScript stubs) and src/console/console_bff.binpb
# (the BFF descriptor the console compiles in) from ui/proto plus the
# vendored protos, or checks both for drift with --check. With
# --check-bundle it checks instead that the shipped bundle,
# src/bin/console-ui/bff.js, was built from today's protos. Run
# `bun install` in ui/ first so the pinned protoc-gen-es is in node_modules.
set -euo pipefail
case "${1:-}" in
  "" | --check | --check-bundle) ;;
  *)
    echo "usage: gen.sh [--check | --check-bundle]" >&2
    exit 2
    ;;
esac
ui=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)
repo=$(cd -- "$ui/.." && pwd)
buf_version=1.70.0
if [[ "$(buf --version)" != "$buf_version" ]]; then
  echo "BFF stub generation requires buf $buf_version." >&2
  exit 1
fi
plugin="$ui/node_modules/.bin/protoc-gen-es"
[[ -x "$plugin" ]] || { echo "Missing $plugin: run bun install in ui/." >&2; exit 1; }
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
mkdir -p "$work/protos"
cp -r "$repo/proto/." "$work/protos/"
cp -r "$ui/proto/." "$work/protos/"
printf 'version: v2\nmodules:\n  - path: protos\n' > "$work/buf.yaml"
sed -e "s#local: node_modules#local: $ui/node_modules#" -e "s#out: src/gen#out: $work/gen#" \
  "$ui/buf.gen.yaml" > "$work/buf.gen.yaml"
bff=ai/protomolt/console/bff/v1/console_bff.proto
(cd "$work" && buf generate --template buf.gen.yaml --path "protos/$bff")
(cd "$work" && buf build --path "protos/$bff" --exclude-imports -o bff.binpb)
# Vendored proto comments carry em dashes; the generated docs use hyphens.
find "$work/gen" -name '*.ts' -exec perl -CSD -pi -e 's/\x{2014}/-/g' {} +
descriptor="$repo/src/console/console_bff.binpb"
bundle="$repo/src/bin/console-ui/bff.js"

# Every stub carries the description of its .proto file as one string, and
# the bundle holds each of them word for word. A bundle that lacks one was
# built before a message, a field or an enum value of that file changed. A
# changed comment is in no description, and nothing here builds a bundle,
# so the answer does not depend on the version of Bun.
check_bundle() {
  local stub description stubs=0 found=0 stale=0
  while IFS= read -r stub; do
    stubs=$((stubs + 1))
    while IFS= read -r description; do
      [[ -n "$description" ]] || continue
      found=$((found + 1))
      # As a file: the longest description is past what one argument holds.
      grep -qF -f <(printf '%s\n' "$description") "$bundle" || {
        stub=${stub#"$work/gen/"}
        echo "$bundle was built before ${stub%_pb.ts}.proto changed." >&2
        stale=1
      }
    done < <(grep -o 'fileDesc("[^"]*"' "$stub" | sed -e 's/^fileDesc("//' -e 's/"$//')
  done < <(find "$work/gen" -name '*_pb.ts' | sort)
  if [[ "$stubs" -eq 0 || "$found" -ne "$stubs" ]]; then
    echo "Found $found proto descriptions in $stubs stubs; expected one in each." >&2
    exit 1
  fi
  if [[ "$stale" -ne 0 ]]; then
    echo "Rebuild it: (cd ui && bun run build), and commit src/bin/console-ui/bff.js." >&2
    exit 1
  fi
}

case "${1:-}" in
  --check)
    diff -r "$work/gen" "$ui/src/gen" && cmp "$work/bff.binpb" "$descriptor" || {
      echo "ui/src/gen or src/console/console_bff.binpb is stale: run ui/scripts/gen.sh." >&2
      exit 1
    }
    ;;
  --check-bundle)
    check_bundle
    ;;
  "")
    rm -rf "$ui/src/gen"
    cp -r "$work/gen" "$ui/src/gen"
    cp "$work/bff.binpb" "$descriptor"
    ;;
esac

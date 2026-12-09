#!/usr/bin/env bash
# Keeps main equal on Forgejo and GitHub.
#
# Whichever main is behind is fast-forwarded to the other. Nothing is forced
# and nothing is merged: every push is a plain push, which the receiving side
# accepts only as a fast-forward of the main it holds at that moment. A main
# that moves after this script read it is therefore never overwritten; the
# push is refused, and the script reads both mains again and decides again.
#
# When each main has commits the other lacks, neither moves. The script opens
# one GitHub issue labelled `main-split` that names both heads, their merge
# base and each side's own commits, and the run that opens it fails. A later
# run that finds the issue still open warns and succeeds, so one split raises
# one alarm rather than one per run. To repair a split, merge GitHub main into
# Forgejo main through a Forgejo pull request (`git merge -s ours` when both
# sides hold the same change under different hashes); the next run then
# fast-forwards GitHub.
#
# A push to Forgejo made with the job's own token starts no workflow, so after
# fast-forwarding Forgejo main the script starts rust-ci on it.
#
# Environment:
#   SYNC_FORGEJO_URL      git URL of the Forgejo repository
#   SYNC_GITHUB_URL       git URL of the GitHub repository
#   SYNC_FORGEJO_API      Forgejo API URL of the repository (.../api/v1/repos/OWNER/NAME)
#   SYNC_GITHUB_API       GitHub API URL of the repository (https://api.github.com/repos/OWNER/NAME)
#   FORGEJO_TOKEN         Forgejo token that can push main and start workflows
#   GITHUB_FORWARD_TOKEN  GitHub token with contents and issues write on the repository
#   SYNC_BRANCH           the branch kept equal (default main)
#   SYNC_ATTEMPTS         reads before giving up while a main keeps moving (default 3)
#
# Tokens travel in an http.extraHeader that git never prints, not in a URL.
set -euo pipefail

for name in SYNC_FORGEJO_URL SYNC_GITHUB_URL SYNC_FORGEJO_API SYNC_GITHUB_API \
  FORGEJO_TOKEN GITHUB_FORWARD_TOKEN; do
  if [ -z "${!name:-}" ]; then
    echo "::error::$name is empty; nothing was read or moved" >&2
    exit 2
  fi
done

branch=${SYNC_BRANCH:-main}
ref="refs/heads/${branch}"
attempts=${SYNC_ATTEMPTS:-3}
split_label=main-split
export GIT_TERMINAL_PROMPT=0

basic() { # token -> base64 of x-access-token:token
  printf 'x-access-token:%s' "$1" | base64 | tr -d '\n'
}
forgejo_header="Authorization: basic $(basic "$FORGEJO_TOKEN")"
github_header="Authorization: basic $(basic "$GITHUB_FORWARD_TOKEN")"

# Each git command talks to one remote and carries only that remote's token.
on_forgejo() { git -c "http.extraHeader=${forgejo_header}" "$@"; }
on_github() { git -c "http.extraHeader=${github_header}" "$@"; }

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
repo="$work/repo.git"
git init --quiet --bare "$repo"

# Prints the hash a remote's main points at; fails when it cannot be read or
# the remote has no main.
remote_head() { # side url
  local side=$1 url=$2 listing head
  if ! listing=$("on_$side" ls-remote "$url" "$ref"); then
    echo "::error::cannot read ${branch} on ${side}; nothing was moved" >&2
    return 1
  fi
  head=$(printf '%s\n' "$listing" | awk -v ref="$ref" '$2 == ref { print $1 }')
  if [ -z "$head" ]; then
    echo "::error::${side} has no ${branch}; nothing was moved" >&2
    return 1
  fi
  printf '%s' "$head"
}

# Fetches a remote's main into refs/sync/<side> of the scratch repository and
# prints its hash. The `+` lets that local ref follow a remote main that moved
# between attempts; it never applies to a push.
fetch_head() { # side url
  local side=$1 url=$2
  if ! "on_$side" -C "$repo" fetch --quiet --no-tags "$url" "+${ref}:refs/sync/${side}"; then
    echo "::error::cannot fetch ${branch} from ${side}; nothing was moved" >&2
    return 1
  fi
  git -C "$repo" rev-parse "refs/sync/${side}"
}

# curl to an API: writes the body to a file and prints the HTTP status
# (000 when the request never got an answer).
api() { # outfile token-header method url [json-file]
  local out=$1 header=$2 method=$3 url=$4 data=${5:-}
  local args=(-sS -o "$out" -w '%{http_code}' -X "$method" -H "$header"
    -H 'Accept: application/json')
  if [ -n "$data" ]; then
    args+=(-H 'Content-Type: application/json' --data "@${data}")
  fi
  local status
  if ! status=$(curl "${args[@]}" "$url"); then
    status=000
  fi
  printf '%s' "$status"
}

first_issue_url() { # json-file -> the first .../issues/N html_url in it, or nothing
  sed -n 's/.*"html_url": *"\([^"]*\/issues\/[0-9][0-9]*\)".*/\1/p' "$1" | sed -n 1p
}

json_string() { # stdin -> a JSON string literal
  local s
  s=$(tr -d '\000-\010\013\014\016-\037')
  s=${s//\\/\\\\}
  s=${s//\"/\\\"}
  s=${s//$'\t'/\\t}
  s=${s//$'\r'/\\r}
  s=${s//$'\n'/\\n}
  printf '"%s"' "$s"
}

start_forgejo_ci() { # head
  local head=$1 status
  printf '{"ref":"%s"}' "$branch" > "$work/dispatch.json"
  status=$(api "$work/dispatch.out" "Authorization: token ${FORGEJO_TOKEN}" POST \
    "${SYNC_FORGEJO_API}/actions/workflows/ci.yml/dispatches" "$work/dispatch.json")
  if [ "$status" != 204 ]; then
    echo "::error::Forgejo ${branch} was fast-forwarded to ${head}, but rust-ci could not be started (HTTP ${status}). Start it on ${branch} by hand." >&2
    return 1
  fi
  echo "rust-ci started on Forgejo ${branch}"
}

github_api() { # outfile method path [json-file]
  api "$1" "Authorization: token ${GITHUB_FORWARD_TOKEN}" "$2" "${SYNC_GITHUB_API}$3" "${4:-}"
}

# Prints the URL of the open split issue, or nothing; fails when GitHub
# cannot be asked.
open_split_issue() {
  local status
  status=$(github_api "$work/issues.out" GET "/issues?state=open&labels=${split_label}&per_page=1")
  if [ "$status" != 200 ]; then
    echo "::error::cannot list open ${split_label} issues on GitHub (HTTP ${status})" >&2
    return 1
  fi
  first_issue_url "$work/issues.out"
}

report_split() { # forgejo-head github-head
  local forgejo=$1 github=$2 base existing status url
  base=$(git -C "$repo" merge-base "$forgejo" "$github" || true)
  {
    echo "Forgejo ${branch} ${forgejo} and GitHub ${branch} ${github} have split."
    echo "Merge base: ${base:-none (no common history)}"
    echo
    echo "On Forgejo only ($(git -C "$repo" rev-list --count "$forgejo" "^$github")), newest first:"
    git -C "$repo" log --no-decorate --format='%h %s' -n 20 "$forgejo" "^$github"
    echo
    echo "On GitHub only ($(git -C "$repo" rev-list --count "$github" "^$forgejo")), newest first:"
    git -C "$repo" log --no-decorate --format='%h %s' -n 20 "$github" "^$forgejo"
    echo
    echo "Neither ${branch} was moved. Merge GitHub ${branch} into Forgejo ${branch} through a Forgejo pull request (\`git merge -s ours\` when both sides hold the same change under different hashes); the next sync run then fast-forwards GitHub. Close this issue once both ${branch}es are equal."
  } > "$work/split.txt"
  echo "::error::Forgejo ${branch} and GitHub ${branch} have split; neither was moved" >&2
  cat "$work/split.txt" >&2

  existing=$(open_split_issue) || return 1
  if [ -n "$existing" ]; then
    echo "::warning::${branch} is still split; already reported in ${existing}"
    return 0
  fi

  printf '{"name":"%s","color":"b60205","description":"Forgejo and GitHub main have split (scripts/sync-main.sh)"}' \
    "$split_label" > "$work/label.json"
  status=$(github_api "$work/label.out" POST /labels "$work/label.json")
  if [ "$status" != 201 ] && [ "$status" != 422 ]; then
    echo "::error::cannot create the ${split_label} label on GitHub (HTTP ${status})" >&2
    return 1
  fi
  {
    printf '{"title":%s,"labels":["%s"],"body":%s}' \
      "$(printf 'Forgejo %s and GitHub %s have split' "$branch" "$branch" | json_string)" \
      "$split_label" "$(json_string < "$work/split.txt")"
  } > "$work/issue.json"
  status=$(github_api "$work/issue.out" POST /issues "$work/issue.json")
  if [ "$status" != 201 ]; then
    echo "::error::cannot open the split issue on GitHub (HTTP ${status})" >&2
    return 1
  fi
  url=$(first_issue_url "$work/issue.out")
  echo "::error::opened ${url:-a split issue on GitHub}" >&2
  return 1
}

attempt=1
while :; do
  forgejo=$(remote_head forgejo "$SYNC_FORGEJO_URL")
  github=$(remote_head github "$SYNC_GITHUB_URL")
  if [ "$forgejo" = "$github" ]; then
    echo "Forgejo and GitHub ${branch} are both at ${forgejo}"
    exit 0
  fi

  forgejo=$(fetch_head forgejo "$SYNC_FORGEJO_URL")
  github=$(fetch_head github "$SYNC_GITHUB_URL")
  if [ "$forgejo" = "$github" ]; then
    echo "Forgejo and GitHub ${branch} are both at ${forgejo}"
    exit 0
  elif git -C "$repo" merge-base --is-ancestor "$github" "$forgejo"; then
    echo "GitHub ${branch} ${github} is behind Forgejo ${branch} ${forgejo}; fast-forwarding GitHub"
    if on_github -C "$repo" push --quiet "$SYNC_GITHUB_URL" "${forgejo}:${ref}"; then
      echo "GitHub ${branch} fast-forwarded from ${github} to ${forgejo}"
      exit 0
    fi
    echo "GitHub refused the fast-forward; nothing was forced"
  elif git -C "$repo" merge-base --is-ancestor "$forgejo" "$github"; then
    echo "Forgejo ${branch} ${forgejo} is behind GitHub ${branch} ${github}; fast-forwarding Forgejo"
    if on_forgejo -C "$repo" push --quiet "$SYNC_FORGEJO_URL" "${github}:${ref}"; then
      echo "Forgejo ${branch} fast-forwarded from ${forgejo} to ${github}"
      start_forgejo_ci "$github"
      exit 0
    fi
    echo "Forgejo refused the fast-forward; nothing was forced"
  else
    report_split "$forgejo" "$github"
    exit 0
  fi

  attempt=$((attempt + 1))
  if [ "$attempt" -gt "$attempts" ]; then
    echo "::error::${branch} kept moving through ${attempts} attempts; nothing was forced. The next run tries again." >&2
    exit 1
  fi
  echo "Reading both ${branch}es again (attempt ${attempt} of ${attempts})"
done

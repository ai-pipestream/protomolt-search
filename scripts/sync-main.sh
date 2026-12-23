#!/usr/bin/env bash
# Keeps main equal on Forgejo and GitHub.
#
# Whichever main is behind is fast-forwarded to the other. Nothing is forced
# and nothing is merged: every push is a plain push, which the receiving side
# accepts only as a fast-forward of the main it holds at that moment. When a
# push is refused, the script reads that main again: if it moved, someone
# else pushed meanwhile and the script decides again; if it did not move, the
# push was denied and the run fails at once.
#
# When each main has commits the other lacks, neither moves. The script opens
# a GitHub issue labelled `main-split` whose title names the merge base, with
# both heads and each side's own commits in its body, and the run that opens
# it fails. A later run that finds an open issue with the same title warns
# and succeeds, so one split raises one alarm rather than one per run, and a
# split at another base raises its own. To repair a split, merge GitHub main
# into Forgejo main through a Forgejo pull request (`git merge -s ours` when
# both sides hold the same change under different hashes); the next run then
# fast-forwards GitHub.
#
# Forgejo refuses a push to a protected branch made with a workflow's own
# token, so the Forgejo token must belong to a user who can push main. A push
# by a user starts Forgejo's push workflows (rust-ci among them) as any other
# push does.
#
# Environment:
#   SYNC_FORGEJO_URL      git URL of the Forgejo repository
#   SYNC_GITHUB_URL       git URL of the GitHub repository
#   SYNC_GITHUB_API       GitHub API URL of the repository (https://api.github.com/repos/OWNER/NAME)
#   FORGEJO_TOKEN         Forgejo token of a user who can push main
#   GITHUB_FORWARD_TOKEN  GitHub token with contents, issues and workflows write
#   SYNC_BRANCH           the branch kept equal (default main)
#   SYNC_ATTEMPTS         reads before giving up while a main keeps moving (default 3)
#
# Tokens reach git through GIT_CONFIG_* variables, each scoped to its own
# remote's URL, and curl through a header file: never through a URL or a
# command line.
set -euo pipefail

for name in SYNC_FORGEJO_URL SYNC_GITHUB_URL SYNC_GITHUB_API FORGEJO_TOKEN \
  GITHUB_FORWARD_TOKEN; do
  if [ -z "${!name:-}" ]; then
    echo "::error::$name is empty; nothing was read or moved" >&2
    exit 2
  fi
done

branch=${SYNC_BRANCH:-main}
ref="refs/heads/${branch}"
attempts=${SYNC_ATTEMPTS:-3}
case $attempts in
  '' | *[!0-9]* | 0)
    echo "::error::SYNC_ATTEMPTS must be a positive whole number, not '${attempts}'" >&2
    exit 2
    ;;
esac
split_label=main-split
export GIT_TERMINAL_PROMPT=0

work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT
repo="$work/repo.git"
git init --quiet --bare "$repo"

basic() { # token -> base64 of x-access-token:token
  printf 'x-access-token:%s' "$1" | base64 | tr -d '\n'
}
forgejo_header="Authorization: basic $(basic "$FORGEJO_TOKEN")"
github_header="Authorization: basic $(basic "$GITHUB_FORWARD_TOKEN")"
printf 'Authorization: token %s\n' "$GITHUB_FORWARD_TOKEN" > "$work/github-api.header"

# git in the scratch repository, talking to one remote with that remote's
# token only, and giving up on a transfer that stalls for a minute.
with_remote() { # url header git-args...
  local url=$1 header=$2
  shift 2
  GIT_CONFIG_COUNT=3 \
    GIT_CONFIG_KEY_0="http.${url}.extraHeader" GIT_CONFIG_VALUE_0="$header" \
    GIT_CONFIG_KEY_1=http.lowSpeedLimit GIT_CONFIG_VALUE_1=1000 \
    GIT_CONFIG_KEY_2=http.lowSpeedTime GIT_CONFIG_VALUE_2=60 \
    git -C "$repo" "$@"
}
on_forgejo() { with_remote "$SYNC_FORGEJO_URL" "$forgejo_header" "$@"; }
on_github() { with_remote "$SYNC_GITHUB_URL" "$github_header" "$@"; }

name_of() { # side -> how messages name it
  case $1 in forgejo) printf 'Forgejo' ;; github) printf 'GitHub' ;; esac
}

url_of() { # side -> its git URL
  case $1 in forgejo) printf '%s' "$SYNC_FORGEJO_URL" ;; github) printf '%s' "$SYNC_GITHUB_URL" ;; esac
}

# What to check when a side denies a fast-forward, and the secret to fix.
denied_hint() { # side
  case $1 in
    forgejo) printf 'Forgejo refuses pushes to a protected branch made with a workflow token; FORGEJO_TOKEN must be a user token that can push %s. The sync-main workflow takes it from the organisation secret LOCAL_GIT_SYNC_TOKEN, and uses its own token when that secret is missing.' "$branch" ;;
    github) printf 'GITHUB_FORWARD_TOKEN needs contents write, and workflows write for commits that change .github/workflows. The sync-main workflow takes it from the organisation secret GH_FORWARD_TOKEN.' ;;
  esac
}

# Prints the hash a remote's main points at; fails when it cannot be read or
# the remote has no main.
remote_head() { # side
  local side=$1 listing head
  if ! listing=$("on_$side" ls-remote "$(url_of "$side")" "$ref"); then
    echo "::error::cannot read $(name_of "$side") ${branch}; nothing was moved" >&2
    return 1
  fi
  head=$(printf '%s\n' "$listing" | awk -v ref="$ref" '$2 == ref { print $1 }')
  if [ -z "$head" ]; then
    echo "::error::$(name_of "$side") has no ${branch}; nothing was moved" >&2
    return 1
  fi
  printf '%s' "$head"
}

# Fetches a remote's main into refs/sync/<side> of the scratch repository and
# prints its hash. The `+` lets that local ref follow a remote main that moved
# between attempts; it never applies to a push.
fetch_head() { # side
  local side=$1
  if ! "on_$side" fetch --quiet --no-tags "$(url_of "$side")" "+${ref}:refs/sync/${side}"; then
    echo "::error::cannot fetch $(name_of "$side") ${branch}; nothing was moved" >&2
    return 1
  fi
  git -C "$repo" rev-parse "refs/sync/${side}"
}

# Succeeds when `older` is an ancestor of `newer`; stops the run when git
# cannot tell, rather than reading that as a split.
is_ancestor() { # older newer
  local status=0
  git -C "$repo" merge-base --is-ancestor "$1" "$2" || status=$?
  case $status in
    0 | 1) return "$status" ;;
  esac
  echo "::error::cannot compare $1 with $2 (git exit ${status}); nothing was moved" >&2
  exit 1
}

# Pushes `to` as `side`'s main. Exits on success and when the push failed
# with that main left in place; returns when that main moved meanwhile
# (another push, or this one landing despite the error), so the caller reads
# both again.
fast_forward() { # side from to
  local side=$1 from=$2 to=$3 now
  echo "$(name_of "$side") ${branch} ${from} is behind; fast-forwarding it to ${to}"
  if "on_$side" push --quiet "$(url_of "$side")" "${to}:${ref}"; then
    echo "$(name_of "$side") ${branch} fast-forwarded from ${from} to ${to}"
    exit 0
  fi
  now=$(remote_head "$side") || exit 1
  if [ "$now" = "$from" ]; then
    echo "::error::the push to $(name_of "$side") failed and its ${branch} did not move; nothing was forced. If $(name_of "$side") denied it: $(denied_hint "$side")" >&2
    exit 1
  fi
  echo "$(name_of "$side") ${branch} moved to ${now} meanwhile; nothing was forced"
}

# curl to the GitHub API: writes the body to a file and prints the HTTP
# status (000 when the request never got an answer).
github_api() { # outfile method path [json-file]
  local out=$1 method=$2 path=$3 data=${4:-} status
  local args=(-sS --connect-timeout 20 --max-time 120 -o "$out" -w '%{http_code}'
    -X "$method" -H "@${work}/github-api.header" -H 'Accept: application/vnd.github+json')
  if [ -n "$data" ]; then
    args+=(-H 'Content-Type: application/json' --data "@${data}")
  fi
  if ! status=$(curl "${args[@]}" "${SYNC_GITHUB_API}${path}"); then
    status=000
  fi
  printf '%s' "$status"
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

# The html_url of the issue titled `title` in a GitHub issues response, or
# nothing. In GitHub's JSON an issue's own title is the first title after its
# html_url; the titles of pull requests and milestones follow other URLs.
issue_url_titled() { # json-file title
  { grep -oE '"(html_url|title)": *"([^"\\]|\\.)*"' "$1" || true; } |
    awk -v want="$2" '
      /^"html_url"/ {
        url = ""
        if ($0 ~ /\/issues\/[0-9]+"$/) { url = $0; sub(/^"html_url": *"/, "", url); sub(/"$/, "", url) }
        next
      }
      url != "" {
        title = $0; sub(/^"title": *"/, "", title); sub(/"$/, "", title)
        if (title == want) { print url; exit }
        url = ""
      }'
}

split_report() { # forgejo-head github-head base
  local forgejo=$1 github=$2 base=$3 side head other
  echo "Forgejo ${branch} is at ${forgejo} and GitHub ${branch} at ${github}."
  echo "Merge base: ${base:-none (no common history)}"
  for side in forgejo github; do
    if [ "$side" = forgejo ]; then head=$forgejo other=$github; else head=$github other=$forgejo; fi
    echo
    echo "On $(name_of "$side") only ($(git -C "$repo" rev-list --count "$head" "^$other")), newest first:"
    echo '```'
    git -C "$repo" log --no-decorate --format='%h %s' -n 20 "$head" "^$other"
    echo '```'
  done
  echo
  echo "Neither ${branch} was moved. Merge GitHub ${branch} into Forgejo ${branch} through a Forgejo pull request (\`git merge -s ours\` when both sides hold the same change under different hashes); the next sync run then fast-forwards GitHub. Close this issue once both ${branch} branches are equal."
}

# Reports a split. Returns 0 when an open issue already reports this split,
# and 1 once it has opened one or could not.
report_split() { # forgejo-head github-head
  local forgejo=$1 github=$2 base title existing status url
  base=$(git -C "$repo" merge-base "$forgejo" "$github" || true)
  if [ -n "$base" ]; then
    title="Forgejo ${branch} and GitHub ${branch} have split at ${base:0:12}"
  else
    title="Forgejo ${branch} and GitHub ${branch} have split with no common history"
  fi
  split_report "$forgejo" "$github" "$base" > "$work/split.md"
  echo "::error::${title}; neither was moved" >&2
  cat "$work/split.md" >&2

  status=$(github_api "$work/issues.out" GET "/issues?state=open&labels=${split_label}&per_page=100")
  if [ "$status" != 200 ]; then
    echo "::error::cannot list open ${split_label} issues on GitHub (HTTP ${status})" >&2
    return 1
  fi
  existing=$(issue_url_titled "$work/issues.out" "$title")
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
  printf '{"title":%s,"labels":["%s"],"body":%s}' \
    "$(printf '%s' "$title" | json_string)" "$split_label" \
    "$(json_string < "$work/split.md")" > "$work/issue.json"
  status=$(github_api "$work/issue.out" POST /issues "$work/issue.json")
  if [ "$status" != 201 ]; then
    echo "::error::cannot open the split issue on GitHub (HTTP ${status})" >&2
    return 1
  fi
  url=$(issue_url_titled "$work/issue.out" "$title")
  echo "::error::opened ${url:-a split issue on GitHub}" >&2
  return 1
}

attempt=1
while :; do
  forgejo=$(remote_head forgejo)
  github=$(remote_head github)
  if [ "$forgejo" = "$github" ]; then
    echo "Forgejo and GitHub ${branch} are both at ${forgejo}"
    exit 0
  fi

  forgejo=$(fetch_head forgejo)
  github=$(fetch_head github)
  if [ "$forgejo" = "$github" ]; then
    echo "Forgejo and GitHub ${branch} are both at ${forgejo}"
    exit 0
  elif is_ancestor "$github" "$forgejo"; then
    fast_forward github "$github" "$forgejo"
  elif is_ancestor "$forgejo" "$github"; then
    fast_forward forgejo "$forgejo" "$github"
  else
    # A plain call, so errexit holds inside; its return 1 ends the run.
    report_split "$forgejo" "$github"
    exit 0
  fi

  attempt=$((attempt + 1))
  if [ "$attempt" -gt "$attempts" ]; then
    echo "::error::${branch} kept moving through ${attempts} attempts; nothing was forced. The next run tries again." >&2
    exit 1
  fi
  echo "Reading both ${branch} branches again (attempt ${attempt} of ${attempts})"
done

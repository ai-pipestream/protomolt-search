#!/usr/bin/env bash
# Makes the temp dir of one CI job under ROOT and prints its path:
#
#   scripts/ci-temp-dir.sh ROOT
#
# A job removes its directory at the end, but a cancelled or killed one
# doesn't get that far. So a process that lives as long as the job's
# container holds an flock on the directory, and the next job on the host
# removes every directory under ROOT that nobody holds. A directory in use
# is never touched: the kernel drops the lock only when the holder is gone.
set -euo pipefail

root=${1:?usage: ci-temp-dir.sh ROOT}
mkdir -p "$root"

# One job at a time from here: another must not find this job's directory
# between its creation and its lock.
exec {turn}>>"$root/.lock"
flock "$turn"

for left in "$root"/job.*; do
  # Not through a symlink: what it points to is not this script's to remove.
  [[ -d $left && ! -L $left ]] || continue
  exec {held}<"$left"
  if flock -n "$held"; then
    rm -rf -- "$left"
    echo "removed $left, left by a job that is gone" >&2
  fi
  exec {held}<&-
done

dir=$(mktemp -d "$root/job.XXXXXX")
exec {mine}<"$dir"
flock -n "$mine"
# Inherits the lock and keeps it after this script. It must not keep the
# caller's output open, nor its turn, nor end with the step's terminal.
nohup sleep infinity {turn}>&- </dev/null >/dev/null 2>&1 &
echo "$dir"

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

# Files that the caller has open would stay open in the process left behind,
# and with them the caller's own locks. (Bash reads this script from one of
# these numbers too, and moves to another when that is closed.)
for open in /proc/self/fd/*; do
  open=${open##*/}
  if ((open > 2)); then exec {open}<&-; fi
done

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
# The next job may look now: this directory is held.
exec {turn}>&-

# Inherits the lock and keeps it after this script. It must not keep the
# caller's output open, nor end with the step's terminal.
nohup sleep infinity </dev/null >/dev/null 2>&1 &
echo "$dir"

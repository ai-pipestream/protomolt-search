# Repository working rules

Read `/work/worktrees/protomolt-search/AGENTS.md` first for worktree ownership,
host coordination, and the complete gate matrix. Broader workspace policy is in
`/work/worktrees/turbovec-workspace/AGENTS.md`.

## Isolation and publishing

- Work only in your assigned, clean worktree and task branch; respect file fences.
- Never edit another agent's worktree or push to `main` without explicit approval.
- Push `forgejo` FIRST, then `origin`; verify matching remote SHAs afterward.
  Forgejo (`git.rokkon.com/ai-pipestream/protomolt-search`) is the master build;
  GitHub (`github.com/ai-pipestream/protomolt-search`) is the public copy.
  The `sync-main` Forgejo workflow (`scripts/sync-main.sh`) fast-forwards
  whichever `main` is behind, never forces, and opens a `main-split` GitHub
  issue when each side has commits the other lacks. It pushes GitHub with
  the organisation's `GH_FORWARD_TOKEN` and Forgejo with the organisation's
  `LOCAL_GIT_SYNC_TOKEN`, a user token (Forgejo refuses a workflow token's
  push to protected `main`). Nothing synchronizes other branches.
- Set author/committer per command: `Kristian Rickert <kristian@apache.org>`.
  Do not change repository/global Git configuration or add attribution trailers.
- Do not merge, close PRs, or rewrite shared branches without explicit approval.

## Review and merge

- A `BLOCK` means a problem in the code, and the reviewer names it: the file and
  the behaviour that is wrong. CI that has not finished, a reviewer standing aside
  or recusing, and a conflict with main are not a `BLOCK`.
- Open pull requests are brought together on the `develop` branch to integrate and
  test them. `develop` reaches main only through the approval gate.
- Reviews stay on each pull request, not on the `develop` branch.
- This repository has neither a `develop` branch nor an automated approval gate yet.
  Until both exist, pull requests reach main as before, each with the approval that
  "Isolation and publishing" asks for. This section is not approval to merge.

## Builds and tests

- Wrap every Cargo command, including scripts that invoke Cargo, in
  `flock /tmp/psearch-import-evidence/GATE-LOCK`; create its parent directory first.
- Build hosts run every rustc through `scripts/rustc-slot.sh`, a cap on concurrent
  compiles and links among all builds that share a slot directory. Do not override
  `RUSTC_WRAPPER` or `build.rustc-wrapper` to get around it.
- Forgejo CI keeps its slots in `/tmp/forgejo-ci/rustc-slots`, as seen inside a job's
  container. On the host that is `/mnt/usb4-builds/forgejo-ci/rustc-slots` on krick and
  `/tmp/forgejo-ci/rustc-slots` on krick-1. A build on the host shares the cap with CI
  only with `PIPESTREAM_RUSTC_SLOT_DIR` set to that directory, and leaves a CI job the
  four slots it needs only with `PIPESTREAM_RUSTC_SLOTS=8` (CI may use all 12).
- Use an isolated `CARGO_TARGET_DIR=/tmp/target-<agent>-<task>` and
  `CARGO_BUILD_JOBS=2`. Honor the task's exact target path when one is supplied.
- Pass `-- --test-threads=2` to tests. Use workspace/library and targeted integration
  suites rather than an unconstrained all-targets test invocation.
- Record the lock holder in `GATE-LOCK.holder` while running. Do not edit source
  while its gates compile. Delete the task's target directory when finished.
- Verify the committed tip with formatting, vendored-proto and dependency checks,
  both hygiene gates, public/private rustdoc, the four Clippy modes, and tests
  covering the change. See the hub instructions for exact commands.

## Code and documentation ceilings

- `tests/tree_hygiene.rs`: every hand-written `.rs`, `.ts`, `.js` and `.mjs` file
  under `src`, `crates`, `tests`, `examples`, `benchmarks`, `sidecars` and `ui`
  aims for <=450 lines and stays <=600; over 450 is printed as a warning, so
  split well before 600.
  Files already over 600 are listed in `tests/tree_hygiene/oversized.rs` at their
  size: they may shrink (lower the entry, delete it at <=600) but never grow.
  Never add or raise an entry; `code_hygiene` checks the list against the merge base.
- `tests/code_hygiene.rs` enforces function and documentation hygiene. Under `src/`
  and `crates/`: non-test functions <=80 lines and <=7 parameters, test functions
  <=120 lines. Against the merge base, anywhere in the package: no function over
  80 lines, tests included, is added or changed (moved unchanged is fine; renamed
  or edited is a change, so split a long function when you touch it). Keep new
  and modified functions <=7 parameters outside `src/` and `crates/` too; only
  review checks that.
  Its merge-base rules run `git`, see only tracked files (`git add` new files
  first), and need the history back to the branch's fork from `main`. In a
  shallow clone they fail until that history is fetched
  (`git fetch --unshallow origin`, then `git fetch origin main`).
- Add no lint suppressions, compatibility shims, format ladders, environment aliases,
  or copied mode variants. Refactor repeated behavior into cohesive helpers.
- Keep comments concise and explain why. No issue-number or `docs/*.md` breadcrumbs,
  past-state narration, or orphaned rustdoc punctuation in source comments.
- Never weaken assertions, tolerances, or deterministic seeds to make gates pass.
- Keep public server/SDK facades distinct from hidden test internals and crate-private
  implementation modules; preserve existing contracts unless the task changes them.

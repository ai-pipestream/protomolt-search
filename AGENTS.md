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
  push to protected `main`). Nothing synchronizes other branches, so push `develop` to
  both remotes.
- Set author/committer per command: `Kristian Rickert <kristian@apache.org>`.
  Do not change repository/global Git configuration or add attribution trailers.
- Do not merge, close PRs, or rewrite shared branches without explicit approval.

## Review and merge

- A `BLOCK` means a problem in the code, and the reviewer names it: the file and
  the behaviour that is wrong. CI that has not finished, a reviewer standing aside
  or recusing, and a conflict with main are not a `BLOCK`.
- Two ways lead to main:
  - **Straight to main:** a pull request with green checks, two real reviews, no
    open finding and its receipts is merged into main. It needs no second run when
    the last one is recent and main has hardly changed since. A pull request into
    main gets the full checks.
  - **Through `develop`:** changes that need to be tested together, or that touch the
    same code, are merged into `develop`. A pull request into `develop` gets a compile
    check and, when it changes a dependency, the dependency gate. The merged state
    gets two or three review passes, depending on how complex it is. Then one pull
    request brings `develop` to main, and its checks are the one full run. Start
    `feature-suites` on `develop` by hand before that merge.
- Receipts are the tests of the change with their real counts, and the run that shows
  them. A `PASS` says that the reviewer has checked them.
- A draft may be opened early. It gets a compile check, and its `test` job is red.
  Once the draft is marked as ready, push to it, or close and open it, and the tests
  run. A reviewer may fix a draft, and says so in a comment on the pull request first.
- When one pull request breaks `develop`, take it out with a revert and let the others
  go on. It comes back when it is fixed. Before that, merge `develop` into its branch
  and revert the revert there: git counts the old commits as merged, so otherwise only
  the repair would arrive, without a red test for what is missing.
- After every merge into main, main is merged into `develop`, so that `develop` always
  contains main.
- Whoever merges into `develop` closes the issues that the pull request solves, with
  the proof. Work that belongs to the change is finished in it and is not moved to a
  follow-up issue.
- This section is not approval to merge.

## Builds and tests

- Wrap every Cargo command, including scripts that invoke Cargo, in
  `flock /tmp/psearch-import-evidence/GATE-LOCK`; create its parent directory first.
- Build hosts run every rustc through `scripts/rustc-slot.sh` (a host-wide cap on
  concurrent compiles and links, shared with Forgejo CI through `/tmp/rustc-slots`).
  Do not override `RUSTC_WRAPPER` or `build.rustc-wrapper` to get around it.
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

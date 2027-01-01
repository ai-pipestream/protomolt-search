# Contributing

This guide covers the crate layout, the console UI workflow, and the
checks a change passes before it is pushed. The user manual is
[docs/manual/README.md](docs/manual/README.md).

## Crate layout

| Path | What lives there |
|---|---|
| `src/lib.rs` | The `pipestream-search` library: modules and feature gates. |
| `src/main.rs` | The `pipestream-search` server binary (nodes, coordinator). |
| `src/bin/console.rs` | The `console` binary: the operator UI and its BFF. |
| `src/console.rs`, `src/console/` | The console server: HTTP/1.1, the BFF, the raw explorer. |
| `src/bin/console-ui/` | The console's static files, compiled into the binary. |
| `ui/` | The TypeScript client the console pages load as `bff.js`. |
| `proto/` | Vendored public protos. Never edited by hand. |
| `crates/` | `protomolt-analyzer`, `protomolt-embedder`, `protomolt-search-embedded`. |
| `tests/` | Integration suites; `tests/common/` holds shared cluster helpers. |
| `examples/`, `benchmarks/` | Runnable demos and benchmark harnesses. |
| `scripts/` | Dependency, proto and mobile checks; certificate generators. |

Features: `net` (default) builds the gRPC services and the console; `tls`
(default) adds rustls; `raft` adds the replicated control plane;
`embedded` builds the in-process library for mobile and desktop.

## The console boundary

The console is a backend for its own frontend. The browser talks to one
service, `ai.protomolt.console.bff.v1.ConsoleBffService`, declared in
`ui/proto/ai/protomolt/console/bff/v1/console_bff.proto`. It is
read-only: search, the progressive stream, suggestions, collection and
schema views, document snippets, embedding previews and a sanitized
health summary.

| Route | Protocol |
|---|---|
| `POST /bff/v1/ai.protomolt.console.bff.v1.ConsoleBffService/<Method>` | Connect unary, `application/json` |
| same path | Connect server streaming, `application/connect+json` |
| `POST /bff/v1/sse/<Method>` | Server-sent events with `: keepalive` comments |

Every BFF call is refused with 403 when it carries `?target=`, when the
`Host` is not loopback on a loopback bind, or when `Origin` names another
authority. Upstream failures reach the browser as Connect codes without
cluster addresses or internal messages.

The raw explorer (`/api/*`, `/explorer`, `/dashboard`) transcodes every
public RPC, including admin and diagnostics calls. It is off by default.
`--enable-raw-explorer` turns it on, and the console refuses to start
when that flag is combined with `--allow-remote`.
Every raw explorer request, `/api/stream/...` included, passes the same
`Host` and `Origin` check as a BFF call before any call is forwarded,
and answers 403 when the check fails.

## Working on the UI

Requirements: Bun 1.3 or later, and `buf` 1.70.0 to regenerate code.

```sh
cd ui
bun install --frozen-lockfile
bun run typecheck
bun test
bun run build        # writes ../src/bin/console-ui/bff.js
```

The bundle is committed so a plain `cargo build` needs no JavaScript
toolchain. Rebuild and commit it with every change under `ui/src/` that
you make by hand; with one version of Bun the build repeats byte for
byte.

The bundle also holds the description of every `.proto` file the console
reads, so it goes out of date when a message, a field or an enum value
changes there, and the console then cannot show the new one. A pull
request that changes a `.proto` does not rebuild the bundle: two of them
would meet in it. `bun run bundle:check` tells whether the bundle was
built from today's protos. It builds nothing and needs `buf` and
`bun install` only. It runs once for a batch of merged pull requests and
before a release, and whoever runs it rebuilds and commits the bundle
when it fails.

Changing the BFF contract:

1. Edit `ui/proto/ai/protomolt/console/bff/v1/console_bff.proto`.
2. Run `bun run gen`. It regenerates `ui/src/gen/` and the descriptor set
   the server embeds, `src/console/console_bff.binpb`.
3. Add the method to the table in `src/console/bff.rs`. A unit test fails
   when the table and the descriptor disagree.
4. `bun run gen:check` confirms both outputs match the proto.

The page modules (`src/bin/console-ui/*.js`) are plain ES modules. They
import `bff` and `progressive` from `./bff.js`; only the explorer and the
dashboard use the raw `/api` routes.

### Live reload with `--ui-dir`

```sh
cargo run --bin console -- --coordinator=http://127.0.0.1:50050 \
  --nodes=http://127.0.0.1:50051,http://127.0.0.1:50052 \
  --ui-dir src/bin/console-ui
```

With `--ui-dir`, a file present in that directory is read from disk on
each request, so an edit shows on reload. Run `bun run build` (or
`bun build ... --watch`) in `ui/` to refresh `bff.js`. Paths that resolve
outside the directory, symlinks included, are refused with 403.

## Quality gates

Run these before pushing. Cargo commands that build share a target
directory and a lock on shared hosts; see `AGENTS.md`.

```sh
cargo fmt --all -- --check
./scripts/check-vendored-protos.sh
./scripts/check-dependencies.sh
cargo test --locked --test tree_hygiene --test code_hygiene
cargo clippy --locked --workspace --all-targets -- -D warnings
cargo clippy --locked --workspace --all-features --all-targets -- -D warnings
cargo clippy --locked --features raft --lib -- -D warnings
cargo clippy --locked --no-default-features --features embedded --lib -- -D warnings
RUSTDOCFLAGS="-D rustdoc::broken_intra_doc_links" cargo doc --locked --no-deps --workspace
RUSTDOCFLAGS="-D rustdoc::broken_intra_doc_links" \
  cargo doc --locked --no-deps --lib --document-private-items
cargo test --locked --lib console::
cargo test --locked --test console_bff_security
node tests/console_ui.mjs
(cd ui && bun test && bun run gen:check)
# After a change under ui/src/ by hand, rebuild the bundle and commit it:
(cd ui && bun run build)
```

What CI runs on Forgejo:

- `rust-ci` (`.forgejo/workflows/ci.yml`), on every pull request and push
  to main: the root package's library, binary and integration tests with
  the default features, doc tests, the first Clippy command above (it also
  compiles the examples), and the Android and iOS compile gates.
- `feature-suites` (`.forgejo/workflows/feature-suites.yml`), after each
  push to main, nightly and on request: the library tests with
  `raft,tls,fault-injection`, the nine `control_*` Raft and crash-fault
  suites one test at a time, the tests of the workspace crates under
  `crates/`, and the `local-core` parity gate (`turbo_native_parity_gate`).
  A pull request that touches the control plane should run these locally
  first, since its own CI run does not.
- `dependency-gate`, on its own schedule and on lockfile changes.

The hygiene suites enforce the code ceilings:

- hand-written `.rs`, `.ts`, `.js` and `.mjs` files under `src/`,
  `crates/`, `tests/`, `examples/`, `benchmarks/`, `sidecars/` and `ui/`
  aim for 450 lines or fewer and stay at or under 600; one over 450 is
  printed as a warning (`tree_hygiene`). The test, example and benchmark files that were longer
  when the ceiling was set are listed in `tests/tree_hygiene/oversized.rs`
  at their size: a listed file may shrink, never grow, and the list may
  lose or lower entries, never gain or raise one;
- under `src/` and `crates/`, non-test Rust functions stay at or under 80
  lines and 7 parameters and test functions at or under 120 lines;
- anywhere in the package, `tests/` included, a Rust function over 80 lines
  that a branch adds or changes fails, test or not; moving one to another
  file unchanged is not a change, so split a long function when you edit it;
- under `src/` and `crates/`, no new unconditional `#[allow(dead_code)]` or
  `#[allow(clippy::too_many_arguments)]`, and no issue-number, `docs/*.md`
  or past-state breadcrumbs in comments.

The merge-base rules (`code_hygiene` compares with the fork from `main`)
see only files git tracks: `git add` a new file before running them.

Review keeps the rest: no other new `#[allow(...)]`, the parameter limit,
allows and breadcrumbs outside `src/` and `crates/`, and comments that say
what the code does now, not how it got there.

Tests are never weakened to make a change pass. A failing test either
finds a bug or pins behavior that changed on purpose; in the second case
the test changes with the behavior and the commit says why.

## Commits and branches

Work on a branch, never on `main`. Commits carry the author's own name
and email and no generated trailers. `AGENTS.md` lists the remotes and
the push order.

//! `scripts/check-dependencies.sh` holds main to the newest crates, git
//! dependencies and actions once a day, and a pull request or a push to what
//! it changed: what was as stale where the change starts is listed and left to
//! the daily run. Each case runs the real script in a throwaway repository,
//! with stubs for the commands that ask the outside world, so nothing leaves
//! this machine.
#![cfg(unix)]

#[path = "common/scratch.rs"]
mod scratch;

#[path = "common/stubs.rs"]
mod stubs;

#[path = "dependency_gate/rig.rs"]
mod rig;

use rig::{lockfile, product_lock, revision, workflow, Rig, TURBOEMBED};

const GATE_WORKFLOW: &str = include_str!("../.forgejo/workflows/dependency-gate.yml");
const CI: &str = ".forgejo/workflows/ci.yml";
const CHECKOUT: &str = "https://data.forgejo.org/actions/checkout";

#[test]
fn a_tree_with_the_newest_of_everything_passes() {
    let rig = Rig::new("fresh");
    rig.run().assert_fresh();
    rig.run_for_branch().assert_fresh();
}

#[test]
fn a_crate_release_elsewhere_fails_main_and_not_a_branch() {
    let rig = Rig::new("release");
    let crates = [("js-sys", "1.0.0"), ("serde", "1.0.0"), ("rayon", "2.0.0")];
    rig.write("Cargo.lock", &product_lock(&crates, 'a'));
    rig.commit("add a crate");
    rig.world("crates", "js-sys 1.0.1\nserde 1.0.0\nrayon 2.0.0\n");

    rig.run()
        .assert_refused("product lockfile has compatible updates");
    rig.run_for_branch().assert_left_to_main(&[
        "product: js-sys v1.0.0 -> v1.0.1",
        "residual-IVF experiment: js-sys v1.0.0 -> v1.0.1",
        "route-cost sidecar: js-sys v1.0.0 -> v1.0.1",
        "ANN benchmark: js-sys v1.0.0 -> v1.0.1",
    ]);
}

#[test]
fn a_stale_crate_that_the_branch_brings_in_fails() {
    // js-sys is stale on main too; only the branch's own crate is named.
    let newest = "js-sys 1.0.2\nserde 1.0.0\nrayon 2.0.1\n";
    for (case, crates, own) in [
        (
            "added",
            [("js-sys", "1.0.0"), ("rayon", "2.0.0")],
            "rayon v2.0.0",
        ),
        (
            "changed",
            [("js-sys", "1.0.1"), ("rayon", "2.0.1")],
            "js-sys v1.0.1",
        ),
        (
            "downgraded",
            [("js-sys", "1.0.0"), ("serde", "0.9.0")],
            "serde v0.9.0",
        ),
    ] {
        let rig = Rig::new(&format!("stale-{case}"));
        rig.write("Cargo.lock", &product_lock(&crates, 'a'));
        rig.commit(case);
        rig.world("crates", newest);

        let run = rig.run_for_branch();
        run.assert_refused("product lockfile has compatible updates");
        run.assert_refused(&format!("brought in here: {own}\n"));
    }
}

#[test]
fn a_stale_lockfile_that_main_does_not_have_fails() {
    let rig = Rig::new("new-lockfile");
    rig.git(&["checkout", "--quiet", "main"]);
    rig.git(&["rm", "--quiet", "-r", "sidecars"]);
    rig.commit("without the sidecar");
    rig.git(&["checkout", "--quiet", "-B", "branch"]);
    rig.write("sidecars/route-cost/Cargo.toml", "");
    rig.write(
        "sidecars/route-cost/Cargo.lock",
        &lockfile(&[("serde", "0.9.0")], &[]),
    );
    rig.commit("add the sidecar");

    let run = rig.run_for_branch();
    run.assert_refused("route-cost sidecar lockfile has compatible updates");
    run.assert_refused("brought in here: serde v0.9.0\n");
}

#[test]
fn a_git_dependency_that_moved_on_fails_main_and_not_a_branch() {
    let rig = Rig::new("moved-fork");
    rig.world_refs('b', &[("refs/tags/v7", 'c')]);

    let reason = "production TurboVec fork lockfile does not pin live refs/heads/main";
    rig.run().assert_refused(reason);
    rig.run_for_branch().assert_left_to_main(&[&format!(
        "production TurboVec fork: {} is locked, and refs/heads/main is at {}",
        revision('a'),
        revision('b')
    )]);

    // A branch that moves it takes the live one.
    let crates = [("js-sys", "1.0.0"), ("serde", "1.0.0")];
    rig.write("Cargo.lock", &product_lock(&crates, '9'));
    rig.commit("move to another revision");
    rig.run_for_branch().assert_refused(reason);
    rig.write("Cargo.lock", &product_lock(&crates, 'b'));
    rig.commit("move to the live one");
    rig.run_for_branch().assert_fresh();
}

#[test]
fn an_action_that_moved_on_fails_main_and_not_a_branch() {
    for (case, tags, reason) in [
        (
            "release",
            &[("refs/tags/v7", 'b')][..],
            "Forgejo checkout action workflow does not pin live refs/tags/v7",
        ),
        (
            "major",
            &[("refs/tags/v7", 'c'), ("refs/tags/v8", 'b')][..],
            "Forgejo checkout action is not on the newest major action line: refs/tags/v8",
        ),
    ] {
        let rig = Rig::new(&format!("action-{case}"));
        rig.world_refs('a', tags);

        rig.run().assert_refused(reason);
        let run = rig.run_for_branch();
        assert!(run.ok, "{}", run.transcript());
        assert!(
            run.stdout
                .contains("; 4 stale items are left to the daily run"),
            "{}",
            run.transcript()
        );

        rig.write(CI, &workflow(&[(CHECKOUT, '9')]));
        rig.commit("pin another revision");
        rig.run_for_branch().assert_refused(reason);
    }
}

#[test]
fn what_does_not_depend_on_time_fails_a_branch_whoever_brought_it_in() {
    let rig = Rig::new("advisory");
    rig.world("advisories", "serde\n");
    rig.run_for_branch()
        .assert_refused("1 vulnerability found in serde");

    let rig = Rig::new("python");
    rig.world("tree", "ivf-eval v0.1.0\n└── pyo3 v0.22.0\n");
    rig.run_for_branch()
        .assert_refused("Python binding dependency found");

    let rig = Rig::new("pins");
    let other = format!(
        "turbo-client = {{ git = \"{TURBOEMBED}\", rev = \"{}\" }}\n",
        revision('1')
    );
    rig.git(&["checkout", "--quiet", "main"]);
    rig.write("benchmarks/ann/Cargo.toml", &other);
    rig.commit("two pins");
    rig.git(&["checkout", "--quiet", "-B", "branch"]);
    rig.run_for_branch()
        .assert_refused("turboembed is pinned at more than one rev");
}

#[test]
fn a_branch_that_cannot_be_compared_fails() {
    let rig = Rig::new("no-base");
    rig.gate(&["--against", "origin/main"])
        .assert_refused("cannot compare with 'origin/main'");
    rig.gate(&["--against", ""])
        .assert_refused("cannot compare with ''");
    rig.gate(&["--against"]).assert_refused("usage:");
    rig.gate(&["main"]).assert_refused("usage:");

    rig.git(&["checkout", "--quiet", "--orphan", "unrelated"]);
    rig.commit("no commit in common with main");
    rig.run_for_branch()
        .assert_refused("cannot compare with 'main'");

    let rig = Rig::new("unreadable-base");
    rig.git(&["checkout", "--quiet", "main"]);
    rig.write("Cargo.lock", "UNREADABLE");
    rig.commit("break the lockfile");
    rig.git(&["checkout", "--quiet", "-B", "branch"]);
    rig.write("Cargo.lock", &product_lock(&[("serde", "1.0.0")], 'a'));
    rig.commit("repair it");
    rig.run_for_branch().assert_fresh();
    rig.world("crates", "serde 1.0.1\n");
    rig.run_for_branch().assert_refused("base/Cargo.toml\n");
}

#[test]
fn a_lockfile_that_cargo_cannot_read_fails() {
    let rig = Rig::new("unreadable");
    rig.write("sidecars/route-cost/Cargo.lock", "UNREADABLE");
    rig.commit("break a lockfile");
    for run in [rig.run(), rig.run_for_branch()] {
        run.assert_refused("error: failed to parse lock file");
        run.assert_refused("cargo could not check");
    }
}

/// The step of the workflow, run as each event runs it. js-sys is stale in the
/// tree before the change, and rayon comes in stale with the change.
#[test]
fn the_workflow_holds_a_change_to_what_it_brings_in_and_the_daily_run_to_everything() {
    let rig = Rig::new("workflow");
    rig.world("crates", "js-sys 1.0.1\nserde 1.0.0\nrayon 2.0.1\n");
    let before = rig.head();
    let step = |event: &str, before: &str| {
        let run =
            GATE_WORKFLOW.split_once("        run: |\n          set -euo pipefail\n          case");
        let (_, script) = run.expect("the step that chooses");
        rig.step(&format!("case{script}"), event, before)
    };
    let left = [
        "product: js-sys v1.0.0 -> v1.0.1",
        "residual-IVF experiment: js-sys v1.0.0 -> v1.0.1",
        "route-cost sidecar: js-sys v1.0.0 -> v1.0.1",
        "ANN benchmark: js-sys v1.0.0 -> v1.0.1",
    ];

    rig.write("README.md", "a change that brings nothing in\n");
    rig.commit("another file");
    step("pull_request", "").assert_left_to_main(&left);
    step("push", &before).assert_left_to_main(&left);
    for daily in ["schedule", "workflow_dispatch"] {
        step(daily, "").assert_refused("product lockfile has compatible updates");
    }

    let crates = [("js-sys", "1.0.0"), ("serde", "1.0.0"), ("rayon", "2.0.0")];
    rig.write("Cargo.lock", &product_lock(&crates, 'a'));
    rig.commit("add a crate");
    for (event, before) in [("pull_request", ""), ("push", before.as_str())] {
        step(event, before).assert_refused("brought in here: rayon v2.0.0\n");
    }

    // The next push starts where rayon is on main already.
    let before = rig.head();
    rig.write("README.md", "and one more\n");
    rig.commit("another file again");
    let next = step("push", &before);
    assert!(next.ok, "{}", next.transcript());

    // Without the commit to compare with, nothing is let through.
    step("push", "").assert_refused("cannot compare with ''");
    step("push", &revision('0')).assert_refused("cannot compare with '0000");
}

/// What the step reads comes from the event, and the checkout brings the
/// history that holds the commit to compare with.
#[test]
fn the_workflow_hands_the_gate_the_commit_to_compare_with() {
    let (_, steps) = GATE_WORKFLOW.split_once("    steps:\n").unwrap();
    for line in [
        "fetch-depth: 0\n",
        "BASE_REF: ${{ github.base_ref }}\n",
        "PUSHED_ONTO: ${{ github.event.before }}\n",
    ] {
        assert!(steps.contains(line), "{line}");
    }
}

//! `scripts/sync-main.sh` keeps main equal on Forgejo and GitHub: it
//! fast-forwards whichever side is behind, never forces, and reports a split
//! once. Each case runs the real script against two throwaway bare
//! repositories standing in for the remotes, and a stub `curl` standing in
//! for the GitHub API, so nothing leaves this machine. Every run also checks
//! that no token reaches the output, that each remote is addressed with its
//! own token only, and that every push is a plain one.
#![cfg(unix)]

#[path = "common/scratch.rs"]
mod scratch;

#[path = "common/stubs.rs"]
mod stubs;

#[path = "main_sync/rig.rs"]
mod rig;

#[path = "main_sync/split.rs"]
mod split;

use rig::{Rig, Side};

const SYNC_WORKFLOW: &str = include_str!("../.forgejo/workflows/sync-main.yml");

#[test]
fn equal_mains_move_nothing_and_call_no_api() {
    let rig = Rig::new("equal");
    let base = rig.commit(None, "base");
    rig.set_main(Side::Forgejo, &base);
    rig.set_main(Side::Github, &base);

    let run = rig.run();

    assert!(run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Forgejo).as_deref(), Some(base.as_str()));
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(base.as_str()));
    assert_eq!(rig.api_calls(), Vec::<String>::new());
    // Equal heads are seen from the advertised refs alone.
    let commands = rig.git_commands();
    assert!(
        commands.iter().all(|line| !line.contains(" fetch ")),
        "{commands:?}"
    );
}

#[test]
fn a_main_behind_is_fast_forwarded_to_the_other() {
    for behind in [Side::Github, Side::Forgejo] {
        let rig = Rig::new(&format!("behind-{}", behind.name()));
        let base = rig.commit(None, "base");
        let next = rig.commit(Some(&base), "next");
        let head = rig.commit(Some(&next), "head");
        rig.set_main(behind.other(), &head);
        rig.set_main(behind, &base);

        let run = rig.run();

        assert!(run.ok, "{}", run.transcript());
        assert_eq!(rig.main_of(behind).as_deref(), Some(head.as_str()));
        assert_eq!(rig.main_of(behind.other()).as_deref(), Some(head.as_str()));
        assert_eq!(rig.api_calls(), Vec::<String>::new());
        let pushes = rig
            .git_commands()
            .into_iter()
            .filter(|line| line.contains(" push "))
            .count();
        assert_eq!(pushes, 1, "{}", run.transcript());
    }
}

#[test]
fn a_denied_push_that_left_main_in_place_fails_at_once() {
    for behind in [Side::Github, Side::Forgejo] {
        let rig = Rig::new(&format!("denied-{}", behind.name()));
        let base = rig.commit(None, "base");
        let head = rig.commit(Some(&base), "head");
        rig.set_main(behind.other(), &head);
        rig.set_main(behind, &base);
        rig.refuse_pushes(behind);

        let run = rig.run();

        assert!(!run.ok, "{}", run.transcript());
        assert_eq!(rig.main_of(behind).as_deref(), Some(base.as_str()));
        assert_eq!(rig.main_of(behind.other()).as_deref(), Some(head.as_str()));
        assert!(
            run.stderr.contains("failed and its main did not move"),
            "{}",
            run.transcript()
        );
        let (hint, secret) = match behind {
            Side::Forgejo => ("FORGEJO_TOKEN must be a user token", "LOCAL_GIT_SYNC_TOKEN"),
            Side::Github => (
                "GITHUB_FORWARD_TOKEN needs contents write",
                "GH_FORWARD_TOKEN",
            ),
        };
        assert!(run.stderr.contains(hint), "{}", run.transcript());
        // The hint names the secret an operator sets, not only the variable
        // the workflow passes it in.
        let named = format!("organisation secret {secret}");
        assert!(run.stderr.contains(&named), "{}", run.transcript());
        assert!(SYNC_WORKFLOW.contains(&format!("secrets.{secret} ")));
        assert!(!run.stdout.contains("attempt 2"), "{}", run.transcript());
        assert_eq!(rig.api_calls(), Vec::<String>::new());
    }
}

#[test]
fn a_main_that_moves_before_the_push_is_never_overwritten() {
    for behind in [Side::Github, Side::Forgejo] {
        let mut rig = Rig::new(&format!("race-{}", behind.name()));
        let base = rig.commit(None, "base");
        let head = rig.commit(Some(&base), "head");
        let raced = rig.commit(Some(&base), "pushed by someone else meanwhile");
        rig.set_main(behind.other(), &head);
        rig.set_main(behind, &base);
        rig.race_before_push(behind, &[&raced]);

        let run = rig.run();

        // The script read `base`, someone moved that main to `raced`, and the
        // script's plain push was refused; read again, the mains have split.
        assert!(!run.ok, "{}", run.transcript());
        assert_eq!(rig.main_of(behind).as_deref(), Some(raced.as_str()));
        assert_eq!(rig.main_of(behind.other()).as_deref(), Some(head.as_str()));
        assert!(
            run.stdout.contains(&format!("moved to {raced} meanwhile")),
            "{}",
            run.transcript()
        );
        assert!(
            run.stdout.contains("attempt 2 of 3"),
            "{}",
            run.transcript()
        );
        assert!(run.stderr.contains("have split"), "{}", run.transcript());
    }
}

#[test]
fn a_main_that_keeps_moving_gives_up_after_the_last_attempt() {
    let mut rig = Rig::new("keeps-moving");
    let base = rig.commit(None, "base");
    let first = rig.commit(Some(&base), "first");
    let second = rig.commit(Some(&first), "second");
    let third = rig.commit(Some(&second), "third");
    let head = rig.commit(Some(&third), "head");
    rig.set_main(Side::Forgejo, &head);
    rig.set_main(Side::Github, &base);
    rig.race_before_push(Side::Github, &[&first, &second, &third]);
    rig.refuse_pushes(Side::Github);

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(third.as_str()));
    assert_eq!(rig.main_of(Side::Forgejo).as_deref(), Some(head.as_str()));
    assert!(
        run.stderr.contains("main kept moving through 3 attempts"),
        "{}",
        run.transcript()
    );
}

#[test]
fn a_remote_without_main_moves_nothing() {
    for missing in [Side::Github, Side::Forgejo] {
        let rig = Rig::new(&format!("no-main-{}", missing.name()));
        let base = rig.commit(None, "base");
        rig.set_main(missing.other(), &base);

        let run = rig.run();

        assert!(!run.ok, "{}", run.transcript());
        assert_eq!(rig.main_of(missing), None);
        assert_eq!(rig.main_of(missing.other()).as_deref(), Some(base.as_str()));
        assert!(run.stderr.contains("has no main"), "{}", run.transcript());
    }
}

#[test]
fn a_missing_setting_reads_and_moves_nothing() {
    let settings = [
        ("GITHUB_FORWARD_TOKEN", ""),
        ("SYNC_ATTEMPTS", "three"),
        ("SYNC_ATTEMPTS", "0"),
    ];
    for (key, value) in settings {
        let mut rig = Rig::new(&format!("setting-{key}-{value}"));
        rig.set(key, value);
        let base = rig.commit(None, "base");
        let head = rig.commit(Some(&base), "head");
        rig.set_main(Side::Forgejo, &head);
        rig.set_main(Side::Github, &base);

        let run = rig.run();

        assert!(!run.ok, "{}", run.transcript());
        assert_eq!(rig.main_of(Side::Github).as_deref(), Some(base.as_str()));
        assert!(run.stderr.contains(key), "{}", run.transcript());
        assert_eq!(rig.git_commands(), Vec::<String>::new());
    }
}

#[test]
fn a_push_that_lands_despite_an_error_is_read_back_as_done() {
    let mut rig = Rig::new("lands-anyway");
    rig.set("LIE_AFTER_PUSH", "1");
    let base = rig.commit(None, "base");
    let head = rig.commit(Some(&base), "head");
    rig.set_main(Side::Forgejo, &head);
    rig.set_main(Side::Github, &base);

    let run = rig.run();

    assert!(run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(head.as_str()));
    assert!(
        run.stdout.contains(&format!("moved to {head} meanwhile")),
        "{}",
        run.transcript()
    );
    assert!(run.stdout.contains("both at"), "{}", run.transcript());
}

#[test]
fn a_main_that_cannot_be_read_after_a_failed_push_stops_the_run() {
    let mut rig = Rig::new("unreadable-after-push");
    rig.set("FAIL_READS_AFTER_PUSH", "1");
    let base = rig.commit(None, "base");
    let head = rig.commit(Some(&base), "head");
    rig.set_main(Side::Forgejo, &head);
    rig.set_main(Side::Github, &base);
    rig.refuse_pushes(Side::Github);

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(base.as_str()));
    assert!(
        run.stderr.contains("cannot read GitHub main"),
        "{}",
        run.transcript()
    );
    assert!(!run.stdout.contains("attempt 2"), "{}", run.transcript());
}

#[test]
fn a_comparison_git_cannot_make_is_not_read_as_a_split() {
    let mut rig = Rig::new("merge-base-error");
    rig.set("FAIL_MERGE_BASE", "1");
    let base = rig.commit(None, "base");
    let head = rig.commit(Some(&base), "head");
    rig.set_main(Side::Forgejo, &head);
    rig.set_main(Side::Github, &base);

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(base.as_str()));
    assert_eq!(rig.main_of(Side::Forgejo).as_deref(), Some(head.as_str()));
    assert!(
        run.stderr.contains("cannot compare"),
        "{}",
        run.transcript()
    );
    assert_eq!(rig.api_calls(), Vec::<String>::new());
}

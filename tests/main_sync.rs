//! `scripts/sync-main.sh` keeps main equal on Forgejo and GitHub: it
//! fast-forwards whichever side is behind, never forces, and reports a split
//! once. Each case runs the real script against two throwaway bare
//! repositories standing in for the remotes, and a stub `curl` standing in
//! for both APIs, so nothing leaves this machine.
//!
//! The bare repositories accept forced pushes on purpose: a script that
//! forced would succeed against them, so the cases that keep a main in place
//! would catch it.
#![cfg(unix)]

#[path = "common/scratch.rs"]
mod scratch;

#[path = "main_sync/rig.rs"]
mod rig;

use rig::{Rig, Side};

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
fn a_github_main_behind_is_fast_forwarded_to_forgejo() {
    let rig = Rig::new("github-behind");
    let base = rig.commit(None, "base");
    let next = rig.commit(Some(&base), "next");
    let head = rig.commit(Some(&next), "head");
    rig.set_main(Side::Forgejo, &head);
    rig.set_main(Side::Github, &base);

    let run = rig.run();

    assert!(run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(head.as_str()));
    assert_eq!(rig.main_of(Side::Forgejo).as_deref(), Some(head.as_str()));
    // Forgejo main got there by a push of its own, which started rust-ci.
    assert_eq!(rig.api_calls(), Vec::<String>::new());
}

#[test]
fn a_forgejo_main_behind_is_fast_forwarded_and_rust_ci_started() {
    let rig = Rig::new("forgejo-behind");
    let base = rig.commit(None, "base");
    let head = rig.commit(Some(&base), "landed on GitHub first");
    rig.set_main(Side::Forgejo, &base);
    rig.set_main(Side::Github, &head);

    let run = rig.run();

    assert!(run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Forgejo).as_deref(), Some(head.as_str()));
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(head.as_str()));
    assert_eq!(
        rig.api_calls(),
        vec![format!(
            "POST {}/actions/workflows/ci.yml/dispatches token {}",
            rig::FORGEJO_API,
            rig::FORGEJO_TOKEN
        )]
    );
    assert_eq!(rig.posted_body(1), r#"{"ref":"main"}"#);
}

#[test]
fn a_forgejo_fast_forward_whose_rust_ci_cannot_start_fails_the_run() {
    let mut rig = Rig::new("ci-refused");
    rig.set("STUB_DISPATCH_STATUS", "403");
    let base = rig.commit(None, "base");
    let head = rig.commit(Some(&base), "landed on GitHub first");
    rig.set_main(Side::Forgejo, &base);
    rig.set_main(Side::Github, &head);

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Forgejo).as_deref(), Some(head.as_str()));
    assert!(
        run.stderr
            .contains("rust-ci could not be started (HTTP 403)"),
        "{}",
        run.transcript()
    );
}

#[test]
fn split_mains_move_nothing_and_open_one_issue() {
    for label_status in ["201", "422"] {
        let mut rig = Rig::new(&format!("split-{label_status}"));
        rig.set("STUB_LABEL_STATUS", label_status);
        let (base, forgejo, github) = rig.split("only on \"Forgejo\"", "only on GitHub");

        let run = rig.run();

        assert!(!run.ok, "{}", run.transcript());
        assert_eq!(
            rig.main_of(Side::Forgejo).as_deref(),
            Some(forgejo.as_str())
        );
        assert_eq!(rig.main_of(Side::Github).as_deref(), Some(github.as_str()));
        let github_api =
            |rest: &str| format!("{}{rest} token {}", rig::GITHUB_API, rig::GITHUB_TOKEN);
        assert_eq!(
            rig.api_calls(),
            vec![
                format!(
                    "GET {}",
                    github_api("/issues?state=open&labels=main-split&per_page=1")
                ),
                format!("POST {}", github_api("/labels")),
                format!("POST {}", github_api("/issues")),
            ]
        );
        let issue = rig.posted_body(3);
        assert!(
            issue.contains(r#""title":"Forgejo main and GitHub main have split""#),
            "{issue}"
        );
        assert!(issue.contains(r#""labels":["main-split"]"#), "{issue}");
        for needle in [&base, &forgejo, &github] {
            assert!(
                issue.contains(needle.as_str()),
                "{needle} missing from {issue}"
            );
        }
        assert!(issue.contains(r#"only on \"Forgejo\""#), "{issue}");
        assert!(issue.contains("only on GitHub"), "{issue}");
        assert!(run.stderr.contains("issues/42"), "{}", run.transcript());
    }
}

#[test]
fn a_split_already_reported_warns_and_opens_no_other_issue() {
    let mut rig = Rig::new("split-reported");
    rig.set(
        "STUB_OPEN_ISSUES",
        r#"[{"html_url": "https://github.invalid/owner/repo/issues/9"}]"#,
    );
    let (_, forgejo, github) = rig.split("only on Forgejo", "only on GitHub");

    let run = rig.run();

    assert!(run.ok, "{}", run.transcript());
    assert_eq!(
        rig.main_of(Side::Forgejo).as_deref(),
        Some(forgejo.as_str())
    );
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(github.as_str()));
    assert_eq!(rig.api_calls().len(), 1, "{:?}", rig.api_calls());
    assert!(
        run.stdout
            .contains("already reported in https://github.invalid/owner/repo/issues/9"),
        "{}",
        run.transcript()
    );
}

#[test]
fn a_split_that_github_cannot_be_told_about_fails_the_run() {
    let mut rig = Rig::new("split-unreported");
    rig.set("STUB_LIST_STATUS", "401");
    let (_, forgejo, github) = rig.split("only on Forgejo", "only on GitHub");

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_eq!(
        rig.main_of(Side::Forgejo).as_deref(),
        Some(forgejo.as_str())
    );
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(github.as_str()));
    assert!(
        run.stderr
            .contains("cannot list open main-split issues on GitHub (HTTP 401)"),
        "{}",
        run.transcript()
    );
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
        rig.race_before_push(behind, &raced);

        let run = rig.run();

        // The script read `base`, someone moved that main to `raced`, and the
        // script's plain push was refused; read again, the mains have split.
        assert!(!run.ok, "{}", run.transcript());
        assert_eq!(rig.main_of(behind).as_deref(), Some(raced.as_str()));
        assert_eq!(rig.main_of(behind.other()).as_deref(), Some(head.as_str()));
        assert!(
            run.stdout.contains("nothing was forced"),
            "{}",
            run.transcript()
        );
        assert!(
            run.stdout.contains("attempt 2 of 3"),
            "{}",
            run.transcript()
        );
    }
}

#[test]
fn a_remote_without_main_moves_nothing() {
    let rig = Rig::new("no-main");
    let base = rig.commit(None, "base");
    rig.set_main(Side::Forgejo, &base);

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Github), None);
    assert_eq!(rig.main_of(Side::Forgejo).as_deref(), Some(base.as_str()));
    assert!(
        run.stderr.contains("github has no main"),
        "{}",
        run.transcript()
    );
}

#[test]
fn a_missing_token_reads_and_moves_nothing() {
    let mut rig = Rig::new("no-token");
    rig.set("GITHUB_FORWARD_TOKEN", "");
    let base = rig.commit(None, "base");
    let head = rig.commit(Some(&base), "head");
    rig.set_main(Side::Forgejo, &head);
    rig.set_main(Side::Github, &base);

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(base.as_str()));
    assert!(
        run.stderr.contains("GITHUB_FORWARD_TOKEN is empty"),
        "{}",
        run.transcript()
    );
}

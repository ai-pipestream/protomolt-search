//! Mains that each hold commits the other lacks: neither moves, and the
//! split is reported on GitHub once.

use super::rig::{Rig, Side, GITHUB_API, GITHUB_TOKEN};

/// Mains that each hold one commit the other lacks, over a shared base:
/// `(base, forgejo, github)`.
fn split(rig: &Rig, forgejo_message: &str, github_message: &str) -> (String, String, String) {
    let base = rig.commit(None, "base");
    let forgejo = rig.commit(Some(&base), forgejo_message);
    let github = rig.commit(Some(&base), github_message);
    rig.set_main(Side::Forgejo, &forgejo);
    rig.set_main(Side::Github, &github);
    (base, forgejo, github)
}

fn title_at(base: &str) -> String {
    format!("Forgejo main and GitHub main have split at {}", &base[..12])
}

fn call(method: &str, path: &str) -> String {
    format!("{method} {GITHUB_API}{path} token {GITHUB_TOKEN}")
}

fn list_call() -> String {
    call("GET", "/issues?state=open&labels=main-split&per_page=100")
}

fn assert_unmoved(rig: &Rig, forgejo: &str, github: &str) {
    assert_eq!(rig.main_of(Side::Forgejo).as_deref(), Some(forgejo));
    assert_eq!(rig.main_of(Side::Github).as_deref(), Some(github));
}

#[test]
fn a_split_moves_nothing_and_opens_one_issue() {
    for label_status in ["201", "422"] {
        let mut rig = Rig::new(&format!("split-{label_status}"));
        rig.set("STUB_LABEL_STATUS", label_status);
        let subject = "fix: \"quoted\" C:\\new\tdir for @someone in #12\u{1b}[0m";
        let (base, forgejo, github) = split(&rig, subject, "only on GitHub");

        let run = rig.run();

        assert!(!run.ok, "{}", run.transcript());
        assert_unmoved(&rig, &forgejo, &github);
        assert_eq!(
            rig.api_calls(),
            vec![
                list_call(),
                call("POST", "/labels"),
                call("POST", "/issues")
            ]
        );
        let issue = rig.posted_body(3);
        let title = format!(r#"{{"title":"{}","#, title_at(&base));
        assert!(issue.starts_with(&title), "{issue}");
        assert!(issue.contains(r#""labels":["main-split"]"#), "{issue}");
        for needle in [&base, &forgejo, &github] {
            assert!(issue.contains(needle.as_str()), "{needle} missing: {issue}");
        }
        // Subjects sit in code blocks, where GitHub links no @name or #N.
        // A control character is dropped, the rest escaped.
        assert!(!issue.contains('\u{1b}'), "{issue}");
        let shown = subject
            .replace('\u{1b}', "")
            .replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\t', "\\t");
        let fenced = format!(r#"```\n{} {shown}\n```"#, &forgejo[..7]);
        assert!(issue.contains(&fenced), "{fenced} missing: {issue}");
        assert!(issue.contains("only on GitHub\\n```"), "{issue}");
        assert!(
            run.stderr
                .contains("opened https://github.invalid/owner/repo/issues/42"),
            "{}",
            run.transcript()
        );
    }
}

#[test]
fn a_split_already_reported_warns_and_opens_no_other_issue() {
    let mut rig = Rig::new("split-reported");
    let (base, forgejo, github) = split(&rig, "only on Forgejo", "only on GitHub");
    // GitHub's compact form, the issue's author with a URL of its own.
    let open = format!(
        r#"[{{"html_url":"https://github.invalid/owner/repo/issues/9","number":9,"title":"{}","user":{{"html_url":"https://github.invalid/someone"}}}}]"#,
        title_at(&base)
    );
    rig.set("STUB_OPEN_ISSUES", &open);

    let run = rig.run();

    assert!(run.ok, "{}", run.transcript());
    assert_unmoved(&rig, &forgejo, &github);
    assert_eq!(rig.api_calls(), vec![list_call()]);
    assert!(
        run.stdout
            .contains("already reported in https://github.invalid/owner/repo/issues/9"),
        "{}",
        run.transcript()
    );
}

#[test]
fn open_items_about_something_else_do_not_silence_this_split() {
    let mut rig = Rig::new("split-stale-issue");
    let (base, forgejo, github) = split(&rig, "only on Forgejo", "only on GitHub");
    // An issue about another split, a pull request and a milestone that
    // carry this split's title: none of them is an issue reporting it.
    let other = title_at("0123456789abcdef0123456789abcdef01234567");
    let this = title_at(&base);
    let url = "https://github.invalid/owner/repo";
    let listed = format!(
        r#"[{{"html_url": "{url}/issues/9", "title": "{other}"}},
           {{"html_url": "{url}/pull/10", "title": "{this}"}},
           {{"html_url": "{url}/issues/11", "title": "unrelated",
             "milestone": {{"html_url": "{url}/milestone/1", "title": "{this}"}}}}]"#
    );
    rig.set("STUB_OPEN_ISSUES", &listed);

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_unmoved(&rig, &forgejo, &github);
    assert_eq!(rig.api_calls().len(), 3, "{:?}", rig.api_calls());
}

#[test]
fn mains_with_no_common_history_are_a_split() {
    let rig = Rig::new("split-unrelated");
    let forgejo = rig.commit(None, "Forgejo root");
    let github = rig.commit(None, "GitHub root");
    rig.set_main(Side::Forgejo, &forgejo);
    rig.set_main(Side::Github, &github);

    let run = rig.run();

    assert!(!run.ok, "{}", run.transcript());
    assert_unmoved(&rig, &forgejo, &github);
    let issue = rig.posted_body(3);
    assert!(
        issue.contains("have split with no common history"),
        "{issue}"
    );
    assert!(issue.contains("Merge base: none"), "{issue}");
}

#[test]
fn a_split_that_github_will_not_record_fails_the_run() {
    let cases = [
        (
            "STUB_LIST_STATUS",
            "401",
            "cannot list open main-split issues on GitHub (HTTP 401)",
            1,
        ),
        (
            "STUB_LABEL_STATUS",
            "403",
            "cannot create the main-split label on GitHub (HTTP 403)",
            2,
        ),
        (
            "STUB_ISSUE_STATUS",
            "500",
            "cannot open the split issue on GitHub (HTTP 500)",
            3,
        ),
    ];
    for (key, status, message, calls) in cases {
        let mut rig = Rig::new(&format!("split-refused-{status}"));
        rig.set(key, status);
        let (_, forgejo, github) = split(&rig, "only on Forgejo", "only on GitHub");

        let run = rig.run();

        assert!(!run.ok, "{}", run.transcript());
        assert_unmoved(&rig, &forgejo, &github);
        assert!(run.stderr.contains(message), "{}", run.transcript());
        assert_eq!(rig.api_calls().len(), calls, "{:?}", rig.api_calls());
    }
}

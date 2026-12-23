//! The panic policy next to the analysis library: a panic the library
//! contains fails one document, and the process goes on; any other panic
//! still aborts it.
//!
//! The engine's serving paths reach the library through `turbo-client`
//! with its own annotators, and no input that panics one of them is
//! known, so this test runs the library with an annotator of its own that
//! panics on one text, under the same hook the serving binary installs
//! (`fail_stop::install`). Each case runs in a child process of this test
//! binary, because the hook is process-wide and aborts.
#![cfg(unix)]

use std::os::unix::process::ExitStatusExt as _;
use std::process::Stdio;

use pipestream_search::test_support::{without_core_files, ForkGuarded as _};
use turbo_analysis::{Analyzer, Anchor, Annotator, Document, Error, Layer, Overlap, Refs, View};

/// Set in a child to the name of the case it runs.
const CASE: &str = "PANIC_POLICY_CONTAINED_CASE";
const ABORT_NOTICE: &str =
    "a panic ends the serving process: aborting so the supervisor restarts it";
const CONTAINED_NOTICE: &str =
    "the analysis library contains this panic: the one document or query fails, the process keeps serving";

#[derive(Clone, Debug)]
struct Mark(usize);

impl Layer for Mark {
    const ID: &'static str = "test:mark";
    const OVERLAP: Overlap = Overlap::Any;
    fn anchor() -> Anchor {
        Anchor::Text
    }
    fn len(&self) -> usize {
        self.0
    }
    fn check(&self) -> Result<(), String> {
        Ok(())
    }
}

#[derive(Clone, Debug)]
struct Length(usize);

impl Layer for Length {
    const ID: &'static str = "test:length";
    const OVERLAP: Overlap = Overlap::Any;
    fn anchor() -> Anchor {
        Anchor::Text
    }
    fn len(&self) -> usize {
        self.0
    }
    fn check(&self) -> Result<(), String> {
        Ok(())
    }
}

/// Panics on a text that holds "boom", like an annotator with a bug.
struct Fragile;

impl Annotator for Fragile {
    const ID: &'static str = "test:fragile";
    type Reads = (View,);
    type Writes = (Mark,);
    fn annotate(&self, (v,): Refs<'_, Self>) -> Result<Self::Writes, Error> {
        assert!(
            !v.text().contains("boom"),
            "annotator bug on {:?}",
            v.text()
        );
        Ok((Mark(1),))
    }
}

/// A second step in the same stage, so a run without workers puts the
/// two on scoped threads.
struct Measure;

impl Annotator for Measure {
    const ID: &'static str = "test:measure";
    type Reads = (View,);
    type Writes = (Length,);
    fn annotate(&self, (v,): Refs<'_, Self>) -> Result<Self::Writes, Error> {
        Ok((Length(v.text().len()),))
    }
}

/// Run the case in a child of this test binary under the policy, and
/// return its exit status and standard error.
fn child(case: &str) -> (std::process::ExitStatus, String) {
    let out = without_core_files(std::env::current_exe().unwrap())
        .args(["--exact", case, "--nocapture", "--test-threads=1"])
        .env(CASE, case)
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn_guarded()
        .expect("spawn the test binary")
        .wait_with_output()
        .unwrap();
    (
        out.status,
        String::from_utf8_lossy(&out.stderr).into_owned(),
    )
}

/// Whether this process is the child for `case`; installs the policy if so.
fn in_child(case: &str) -> bool {
    let mine = std::env::var(CASE).is_ok_and(|c| c == case);
    if mine {
        pipestream_search::fail_stop::install();
    }
    mine
}

#[test]
fn contained_annotator_panic() {
    if !in_child("contained_annotator_panic") {
        return;
    }
    let analyzer = Analyzer::builder()
        .add(Fragile)
        .add(Measure)
        .build()
        .unwrap();
    for workers in [0usize, 1, 4] {
        let mut docs = vec![
            Document::new("fine"),
            Document::new("boom here"),
            Document::new("also fine"),
        ];
        let status = if workers == 0 {
            analyzer.run(&mut docs)
        } else {
            analyzer.run_with_workers(&mut docs, workers)
        };
        assert!(
            status[0].is_ok() && status[2].is_ok(),
            "{workers}: {status:?}"
        );
        let failed = status[1].as_ref().unwrap_err().to_string();
        assert!(failed.contains("panicked"), "{workers}: {failed}");
    }
    eprintln!("still serving after the contained panics");
}

#[test]
fn a_panic_the_analysis_library_contains_fails_one_document_and_the_process_goes_on() {
    let (status, stderr) = child("contained_annotator_panic");
    assert!(
        status.success(),
        "the process went down: {status}: {stderr}"
    );
    assert!(
        stderr.contains("annotator bug on \"boom here\""),
        "{stderr}"
    );
    assert!(stderr.contains(CONTAINED_NOTICE), "{stderr}");
    assert!(!stderr.contains(ABORT_NOTICE), "{stderr}");
    assert!(
        stderr.contains("still serving after the contained panics"),
        "{stderr}"
    );
}

#[test]
fn loose_panic_after_analysis() {
    if !in_child("loose_panic_after_analysis") {
        return;
    }
    let analyzer = Analyzer::builder()
        .add(Fragile)
        .add(Measure)
        .build()
        .unwrap();
    let mut docs = vec![Document::new("boom")];
    let _ = analyzer.run(&mut docs);
    // The engine's own code, after the library returned: not contained.
    let _ = std::panic::catch_unwind(|| panic!("engine bug outside the library"));
    eprintln!("the engine panic unwound");
}

#[test]
fn a_panic_outside_the_analysis_library_still_aborts_even_after_a_contained_one() {
    let (status, stderr) = child("loose_panic_after_analysis");
    assert_eq!(
        status.signal(),
        Some(libc::SIGABRT),
        "an engine panic must abort, got {status}: {stderr}"
    );
    assert!(
        stderr.contains("engine bug outside the library"),
        "{stderr}"
    );
    assert!(stderr.contains(ABORT_NOTICE), "{stderr}");
    assert!(!stderr.contains("the engine panic unwound"), "{stderr}");
}

/// Panics on a thread it starts for itself, which the library does not
/// watch.
struct Spawner;

impl Annotator for Spawner {
    const ID: &'static str = "test:spawner";
    type Reads = (View,);
    type Writes = (Mark,);
    fn annotate(&self, (v,): Refs<'_, Self>) -> Result<Self::Writes, Error> {
        let text = v.text().to_string();
        let joined = std::thread::spawn(move || {
            assert!(!text.contains("boom"), "annotator thread bug on {text:?}");
        })
        .join();
        Ok((Mark(usize::from(joined.is_ok())),))
    }
}

#[test]
fn annotator_thread_panic() {
    if !in_child("annotator_thread_panic") {
        return;
    }
    let analyzer = Analyzer::builder()
        .add(Spawner)
        .add(Measure)
        .build()
        .unwrap();
    let mut docs = vec![Document::new("boom")];
    let _ = analyzer.run(&mut docs);
    eprintln!("the annotator thread panic was survived");
}

#[test]
fn a_panic_on_a_thread_an_annotator_starts_still_aborts() {
    let (status, stderr) = child("annotator_thread_panic");
    assert_eq!(
        status.signal(),
        Some(libc::SIGABRT),
        "a panic the library does not watch must abort, got {status}: {stderr}"
    );
    assert!(stderr.contains("annotator thread bug"), "{stderr}");
    assert!(stderr.contains(ABORT_NOTICE), "{stderr}");
    assert!(!stderr.contains(CONTAINED_NOTICE), "{stderr}");
    assert!(
        !stderr.contains("the annotator thread panic was survived"),
        "{stderr}"
    );
}

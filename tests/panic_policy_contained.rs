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

/// A gazetteer that panics when the query analyzer looks up the place
/// name "Boomtown" and knows no other place. The one-pass query analyzer
/// runs it inside its gazetteer annotator, so the panic is a real
/// annotator panic, reached through a search.
struct FragileGazetteer;

impl turbo_geo::Gazetteer for FragileGazetteer {
    fn lookup(&self, name: &str) -> Vec<turbo_geo::Entry<'_>> {
        assert!(!name.contains("Boomtown"), "gazetteer bug on {name:?}");
        Vec::new()
    }
    fn by_id(&self, _: &str, _: &str) -> Option<turbo_geo::Entry<'_>> {
        None
    }
    fn by_region(&self, _: turbo_geo::RegionCode) -> Option<turbo_geo::Entry<'_>> {
        None
    }
    fn sources(&self) -> Vec<&str> {
        Vec::new()
    }
    fn fingerprint(&self) -> u64 {
        0
    }
}

/// One turbo-analyzed shard of two documents behind a coordinator whose
/// one-pass query analyzer holds [`FragileGazetteer`].
async fn fragile_cluster() -> pipestream_search::coordinator::CoordinatorServiceImpl {
    use pipestream_search::analyzer::{body_spec, TURBO_ANALYSIS_BACKEND};
    use pipestream_search::coordinator::CoordinatorServiceImpl;
    use pipestream_search::link::NodeLink;
    use pipestream_search::node::{NodeConfig, NodeServiceImpl};
    use pipestream_search::pb::AddDocumentsRequest;
    use std::sync::Arc;

    let config = NodeConfig {
        analysis_addr: Some(TURBO_ANALYSIS_BACKEND.into()),
        ..Default::default()
    };
    let node = Arc::new(NodeServiceImpl::new(None, config));
    let docs =
        ["lithium batteries shipped", "copper wire shipped"].map(|text| AddDocumentsRequest {
            text: text.into(),
            analysis: Some(body_spec()),
            ..Default::default()
        });
    NodeLink::local(Arc::clone(&node))
        .add_documents(tokio_stream::iter(docs))
        .await
        .unwrap();
    let analyzer = turbo_client::OnePassQueryBuilder::new()
        .with_gazetteer(Arc::new(FragileGazetteer))
        .build()
        .unwrap();
    CoordinatorServiceImpl::with_local_nodes(vec![node])
        .with_bm25(Some(TURBO_ANALYSIS_BACKEND.into()), Default::default())
        .with_one_pass_query(analyzer, Default::default())
}

/// A lexical search for `text`.
async fn lexical(
    coordinator: &pipestream_search::coordinator::CoordinatorServiceImpl,
    text: &str,
) -> Result<pipestream_search::pb::QueryResponse, tonic::Status> {
    use pipestream_search::pb::search_service_server::SearchService as _;
    use pipestream_search::pb::{search_query, selection_query, LexicalQuery, QueryRequest};
    use pipestream_search::pb::{SearchQuery, SelectionQuery};
    let query = search_query::Query::Lexical(LexicalQuery {
        text: text.into(),
        analysis: Some(pipestream_search::analyzer::body_spec()),
        ..Default::default()
    });
    let request = QueryRequest {
        k: 10,
        selection: Some(SelectionQuery {
            node: Some(selection_query::Node::Search(SearchQuery {
                id: "lex".into(),
                query: Some(query),
            })),
        }),
        ..Default::default()
    };
    coordinator
        .query(tonic::Request::new(request))
        .await
        .map(tonic::Response::into_inner)
}

#[test]
fn contained_query_annotator_panic() {
    if !in_child("contained_query_annotator_panic") {
        return;
    }
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .unwrap();
    runtime.block_on(async {
        let coordinator = fragile_cluster().await;
        let failed = lexical(&coordinator, "lithium shipped to Boomtown")
            .await
            .unwrap_err();
        assert_eq!(failed.code(), tonic::Code::Internal, "{failed:?}");
        assert!(failed.message().contains("panicked"), "{failed:?}");
        let served = lexical(&coordinator, "lithium shipped").await.unwrap();
        assert_eq!(served.hits.len(), 2, "{served:?}");
        assert_eq!(served.hits[0].doc_id, 0, "{served:?}");
    });
    eprintln!("the next search was served after the contained query panic");
}

#[test]
fn a_query_annotator_panic_fails_that_search_as_internal_and_the_next_is_served() {
    let (status, stderr) = child("contained_query_annotator_panic");
    assert!(
        status.success(),
        "the process went down: {status}: {stderr}"
    );
    assert!(stderr.contains("gazetteer bug on \"Boomtown\""), "{stderr}");
    assert!(stderr.contains(CONTAINED_NOTICE), "{stderr}");
    assert!(!stderr.contains(ABORT_NOTICE), "{stderr}");
    assert!(
        stderr.contains("the next search was served after the contained query panic"),
        "{stderr}"
    );
}

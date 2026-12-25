use std::sync::Arc;
use std::time::Duration;

use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use tonic::Code;

use super::*;

/// The engine refuses this text, as a bundle refuses one it cannot encode.
const REFUSED: &str = "refused";
/// The engine panics on this one.
const PANICS: &str = "panics";

/// A stand-in engine that takes turns through a semaphore of one, as the
/// in-process session does, and records the texts of each run.
#[derive(Clone)]
struct Engine {
    requests: Arc<JoinedRuns>,
    turns: Arc<Semaphore>,
    ran: Arc<Mutex<Vec<Vec<String>>>>,
}

impl Engine {
    fn new() -> Self {
        Self::whose_vectors_are_the_same_in_any_batch(true)
    }

    fn whose_vectors_are_the_same_in_any_batch(same: bool) -> Self {
        Self {
            requests: Arc::new(JoinedRuns::new(same)),
            turns: Arc::new(Semaphore::new(1)),
            ran: Arc::default(),
        }
    }

    async fn embed(
        &self,
        texts: &[&str],
        role: EmbedRole,
        limit: Duration,
    ) -> Result<OwnedMatrix, Status> {
        let turns = Arc::clone(&self.turns);
        let turn = async move {
            tokio::time::timeout(limit, turns.acquire_owned())
                .await
                .map_err(|_| Status::deadline_exceeded("no turn"))?
                .map_err(|_| Status::unavailable("closed"))
        };
        let (ran, turns) = (Arc::clone(&self.ran), Arc::clone(&self.turns));
        let run = move |texts: &[&str], _: EmbedRole| {
            assert_eq!(turns.available_permits(), 0, "a run has its turn");
            ran.lock()
                .unwrap()
                .push(texts.iter().map(|&text| text.to_owned()).collect());
            assert!(!texts.contains(&PANICS), "{PANICS}");
            if texts.contains(&REFUSED) {
                return Err(Status::invalid_argument(REFUSED));
            }
            embedded(texts)
        };
        self.requests.embed(texts, role, turn, run).await
    }

    /// Start a request and let it join the queue behind those before it.
    async fn start(
        &self,
        texts: &[&'static str],
        role: EmbedRole,
    ) -> tokio::task::JoinHandle<Result<OwnedMatrix, Status>> {
        let (engine, texts) = (self.clone(), texts.to_vec());
        let request = tokio::spawn(async move { engine.embed(&texts, role, LONG).await });
        tokio::task::yield_now().await;
        request
    }

    async fn hold_the_turn(&self) -> OwnedSemaphorePermit {
        Arc::clone(&self.turns).acquire_owned().await.unwrap()
    }

    fn runs(&self) -> Vec<Vec<String>> {
        std::mem::take(&mut *self.ran.lock().unwrap())
    }
}

/// Bounds waits that a correct queue ends at once.
const LONG: Duration = Duration::from_secs(60);

/// One row per text, of its length and first letter; none for an empty text.
fn embedded(texts: &[&str]) -> Result<OwnedMatrix, Status> {
    let row = |text: &&str| match text.as_bytes().first() {
        Some(&first) => [text.len() as f32, f32::from(first)],
        None => [0.0; 2],
    };
    let mut rows = OwnedMatrix::from_flat(texts.iter().flat_map(row).collect(), 2)?;
    rows.l2_normalize_rows();
    Ok(rows)
}

fn assert_rows(answer: Result<OwnedMatrix, Status>, texts: &[&str]) {
    let (answer, alone) = (answer.unwrap(), embedded(texts).unwrap());
    assert_eq!(answer.data(), alone.data());
    assert_eq!(answer.empty_rows(), alone.empty_rows());
}

#[tokio::test]
async fn requests_that_wait_with_one_role_are_answered_by_one_run() {
    let engine = Engine::new();
    let turn = engine.hold_the_turn().await;
    let asked: [&[&str]; 3] = [&["court"], &["", "appeal"], &["jury", ""]];
    let mut requests = Vec::new();
    for texts in asked {
        requests.push(engine.start(texts, EmbedRole::Query).await);
    }
    let document = engine.start(&["statute"], EmbedRole::Document).await;
    assert!(engine.runs().is_empty(), "nothing runs out of turn");
    drop(turn);
    for (request, texts) in requests.into_iter().zip(asked) {
        assert_rows(request.await.unwrap(), texts);
    }
    assert_rows(document.await.unwrap(), &["statute"]);
    let runs = engine.runs();
    assert_eq!(runs, [asked.concat(), vec!["statute"]], "a run per role");
}

/// A GPU computes a text a little differently in another batch, and a query's
/// vector must not depend on who else asks.
#[tokio::test]
async fn an_engine_whose_vectors_depend_on_the_batch_runs_each_request_alone() {
    let engine = Engine::whose_vectors_are_the_same_in_any_batch(false);
    let turn = engine.hold_the_turn().await;
    let mut requests = Vec::new();
    for text in ["court", "appeal", "jury"] {
        requests.push((engine.start(&[text], EmbedRole::Query).await, text));
    }
    drop(turn);
    for (request, text) in requests {
        assert_rows(request.await.unwrap(), &[text]);
    }
    assert_eq!(engine.runs(), [["court"], ["appeal"], ["jury"]]);
}

#[tokio::test]
async fn a_text_the_engine_refuses_fails_only_its_own_request() {
    let engine = Engine::new();
    let turn = engine.hold_the_turn().await;
    let good = engine.start(&["court"], EmbedRole::Query).await;
    let bad = engine.start(&[REFUSED], EmbedRole::Query).await;
    let last = engine.start(&["jury"], EmbedRole::Query).await;
    drop(turn);
    assert_rows(good.await.unwrap(), &["court"]);
    let refused = bad.await.unwrap().unwrap_err();
    assert_eq!(refused.code(), Code::InvalidArgument);
    assert_rows(last.await.unwrap(), &["jury"]);
}

#[tokio::test]
async fn a_request_that_does_not_fit_waits_for_its_own_run() {
    let engine = Engine::new();
    let turn = engine.hold_the_turn().await;
    let bulk = vec!["bulk"; MAX_JOINED_TEXTS];
    let first = engine.start(&["court"], EmbedRole::Query).await;
    let large = engine.start(&bulk, EmbedRole::Query).await;
    let last = engine.start(&["jury"], EmbedRole::Query).await;
    drop(turn);
    assert_rows(first.await.unwrap(), &["court"]);
    assert_rows(last.await.unwrap(), &["jury"]);
    assert_rows(large.await.unwrap(), &bulk);
    assert_eq!(engine.runs(), [vec!["court", "jury"], bulk]);
}

/// A request that gives up, or whose caller goes away, is in no later run.
#[tokio::test]
async fn a_request_that_stops_waiting_leaves_the_queue() {
    let engine = Engine::new();
    let turn = engine.hold_the_turn().await;
    let gone = engine.start(&["gone"], EmbedRole::Query).await;
    let late = engine
        .embed(&["late"], EmbedRole::Query, Duration::from_millis(5))
        .await;
    assert_eq!(late.unwrap_err().code(), Code::DeadlineExceeded);
    gone.abort();
    assert!(gone.await.unwrap_err().is_cancelled());
    let last = engine.start(&["jury"], EmbedRole::Query).await;
    drop(turn);
    assert_rows(last.await.unwrap(), &["jury"]);
    assert_eq!(engine.runs(), [["jury"]]);
}

/// The time limit is for waiting: a request that another's run already holds
/// gets its answer.
#[tokio::test]
async fn a_request_in_a_running_batch_outlives_its_time_limit() {
    let requests = JoinedRuns::new(true);
    let (place, answer) = requests.enter(&["court"], EmbedRole::Query);
    let taken = requests.withdraw(place.id).unwrap();
    let other =
        std::thread::spawn(move || answer_together(vec![taken], |texts, _| embedded(texts)));
    other.join().unwrap();
    assert_rows(received(answer.await), &["court"]);
    drop(place);

    let limit = async { Err::<(), _>(Status::deadline_exceeded("no turn")) };
    let own = requests.embed(&["late"], EmbedRole::Query, limit, |texts, _| {
        embedded(texts)
    });
    assert_eq!(own.await.unwrap_err().code(), Code::DeadlineExceeded);
    assert!(requests.queue().is_empty());
}

#[tokio::test]
async fn a_run_that_panics_fails_its_requests_and_no_later_one() {
    let engine = Engine::new();
    let turn = engine.hold_the_turn().await;
    let first = engine.start(&["court"], EmbedRole::Query).await;
    let second = engine.start(&[PANICS], EmbedRole::Query).await;
    drop(turn);
    for request in [first, second] {
        let failed = request.await.unwrap().unwrap_err();
        assert_eq!(failed.code(), Code::Internal);
    }
    let later = engine.start(&["jury"], EmbedRole::Query).await;
    assert_rows(later.await.unwrap(), &["jury"]);
}

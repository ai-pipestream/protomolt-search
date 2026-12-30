//! A server that makes vectors ends, and another one takes its address, with another
//! model of the same name, revision and width (`src/analyzer/embed_remote.rs`). No vector
//! of the other model may come back as one of the first, and a server that keeps its
//! model may not be asked for it again and again.

use std::net::SocketAddr;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use pipestream_search::analyzer::{embed_text_with_model, embed_text_with_options};
use pipestream_search::analyzer::{embedder_identity, RemoteCallOptions};
use tokio::net::TcpListener;
use tokio::runtime::Runtime;
use tonic::Code;

#[path = "common/embedding_server.rs"]
mod embedding_server;
use embedding_server::{EmbeddingServer, Model};
#[path = "common/line.rs"]
mod line;

const DIM: usize = 8;

/// The first server's model, and the one of a server that comes after it.
const FIRST: (&str, usize) = ("a", 0);
const OTHER: (&str, usize) = ("b", 1);

/// A server on a runtime of its own: when that ends, its connections do too.
struct Running {
    runtime: Runtime,
    addr: SocketAddr,
    server: EmbeddingServer,
}

impl Running {
    async fn start(at: Option<SocketAddr>, model: (&'static str, usize)) -> Self {
        let at = at.unwrap_or_else(|| "127.0.0.1:0".parse().unwrap());
        let socket = tokio::net::TcpSocket::new_v4().unwrap();
        socket.set_reuseaddr(true).unwrap();
        socket.bind(at).unwrap();
        Self::on(socket.listen(1024).unwrap().into_std().unwrap(), model)
    }

    fn on(listener: std::net::TcpListener, (digit, axis): (&'static str, usize)) -> Self {
        let server = EmbeddingServer::new("m", DIM);
        server.change(|model| (model.digit, model.axis) = (digit, axis));
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let addr = listener.local_addr().unwrap();
        let served = server.clone();
        runtime.spawn(async move {
            let listener = TcpListener::from_std(listener).unwrap();
            served.serve(listener).await.unwrap();
        });
        Self {
            runtime,
            addr,
            server,
        }
    }

    fn url(&self) -> String {
        format!("http://{}?model=m", self.addr)
    }

    fn asked(&self) -> usize {
        self.server.asked.load(Ordering::SeqCst)
    }

    /// Ends, and has let go of its address when this returns.
    async fn stop(self) {
        let end = move || self.runtime.shutdown_timeout(Duration::from_secs(60));
        tokio::task::spawn_blocking(end).await.unwrap();
    }

    /// Another server at the same address.
    async fn followed_by(self, model: (&'static str, usize)) -> Self {
        let addr = self.addr;
        self.stop().await;
        Self::start(Some(addr), model).await
    }
}

impl EmbeddingServer {
    fn change(&self, to: impl FnOnce(&mut Model)) {
        to(&mut self.model.lock().unwrap());
    }
}

fn along(axis: usize) -> Vec<f32> {
    let mut vector = vec![0.0; DIM];
    vector[axis] = 1.0;
    vector
}

async fn embed(url: &str) -> Result<Vec<f32>, Code> {
    let options = RemoteCallOptions::default();
    let vector = embed_text_with_options(url, "text", &options).await;
    vector.map_err(|status| status.code())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_of_another_model_is_refused_after_a_restart_between_two_calls() {
    let first = Running::start(None, FIRST).await;
    let url = first.url();
    for _ in 0..3 {
        assert_eq!(embed(&url).await, Ok(along(0)));
    }
    assert_eq!(first.asked(), 1);

    let other = first.followed_by(OTHER).await;
    assert_eq!(embed(&url).await, Err(Code::FailedPrecondition));
    // Trying again does not make it the same model.
    assert_eq!(embed(&url).await, Err(Code::FailedPrecondition));

    let back = other.followed_by(FIRST).await;
    assert_eq!(embed(&url).await, Ok(along(0)));
    back.stop().await;
}

/// The model is asked for once on each connection, whatever limits the calls have.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_server_that_keeps_its_model_is_asked_once_for_each_start() {
    let mut server = Running::start(None, FIRST).await;
    let url = server.url();
    for _ in 0..3 {
        assert_eq!(embed(&url).await, Ok(along(0)));
        let mut calls = tokio::task::JoinSet::new();
        for n in 0..32 {
            let url = url.clone();
            let options = RemoteCallOptions {
                timeout: Some(Duration::from_secs(60 + n)),
                interactive: n % 2 == 0,
                ..Default::default()
            };
            calls.spawn(async move { embed_text_with_model(&url, "text", &options).await });
        }
        while let Some(answer) = calls.join_next().await {
            let (vector, made_by) = answer.unwrap().unwrap();
            assert_eq!((vector, made_by.model.as_str()), (along(0), "m"));
        }
        assert_eq!(server.asked(), 1);
        server = server.followed_by(FIRST).await;
    }
    let identity = embedder_identity(&url, &RemoteCallOptions::default()).await;
    assert_eq!(identity.unwrap().dims, DIM as u32);
    server.stop().await;
}

/// The server loads another model and keeps its connections: the answer's revision tells.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_vector_of_another_revision_is_refused_on_the_same_connection() {
    let server = Running::start(None, FIRST).await;
    let url = server.url();
    assert_eq!(embed(&url).await, Ok(along(0)));
    server.server.change(|model| {
        (model.revision, model.digit, model.axis) = ("2", OTHER.0, OTHER.1);
    });
    for _ in 0..3 {
        assert_eq!(embed(&url).await, Err(Code::FailedPrecondition));
    }
    server.server.change(|model| {
        (model.revision, model.digit, model.axis) = ("1", FIRST.0, FIRST.1);
    });
    assert_eq!(embed(&url).await, Ok(along(0)));
    server.stop().await;
}

/// Half of the calls name the model that they want, the others go by the first one.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn no_vector_of_another_model_gets_through_restarts_under_load() {
    let mut server = Running::start(None, FIRST).await;
    let url = server.url();
    assert_eq!(embed(&url).await, Ok(along(0)));
    let named = format!(
        "{url}&sha256={}&dim={DIM}&revision=1&pooling=mean&normalize=l2",
        FIRST.0.repeat(64)
    );
    let over = Arc::new(AtomicBool::new(false));
    let answered = Arc::new(AtomicUsize::new(0));
    let mut callers = tokio::task::JoinSet::new();
    for n in 0..16 {
        let url = if n % 2 == 0 { &url } else { &named }.clone();
        let (over, answered) = (over.clone(), answered.clone());
        callers.spawn(async move {
            while !over.load(Ordering::SeqCst) {
                match embed(&url).await {
                    Ok(vector) => {
                        assert_eq!(vector, along(0), "of the other model");
                        answered.fetch_add(1, Ordering::SeqCst);
                    }
                    Err(_) => tokio::time::sleep(Duration::from_millis(1)).await,
                }
            }
        });
    }
    for _ in 0..10 {
        server = server.followed_by(OTHER).await;
        tokio::time::sleep(Duration::from_millis(50)).await;
        server = server.followed_by(FIRST).await;
        // The first model is back, and so are its vectors.
        let before = answered.load(Ordering::SeqCst);
        while answered.load(Ordering::SeqCst) < before + 100 && !callers.is_empty() {
            assert!(callers.try_join_next().is_none(), "a caller has ended");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
    }
    over.store(true, Ordering::SeqCst);
    while let Some(caller) = callers.join_next().await {
        caller.unwrap();
    }
    server.stop().await;
}

/// The first vector may be wanted long after the model was asked for.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_model_that_was_only_asked_for_is_the_one_that_makes_the_vectors() {
    let first = Running::start(None, FIRST).await;
    let url = first.url();
    let options = RemoteCallOptions::default();
    embedder_identity(&url, &options).await.unwrap();

    let other = first.followed_by(OTHER).await;
    assert_eq!(embed(&url).await, Err(Code::FailedPrecondition));
    let refused = embedder_identity(&url, &options).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition);
    other.stop().await;
}

/// The server ends while it works on a text, and the next one gets the text again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_whose_connection_is_cut_is_made_again() {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    listener.set_nonblocking(true).unwrap();
    let first = Running::on(listener.try_clone().unwrap(), FIRST);
    let url = first.url();
    assert_eq!(embed(&url).await, Ok(along(0)));

    first.server.silent.store(true, Ordering::SeqCst);
    let before = first.server.called.load(Ordering::SeqCst);
    let waiting = tokio::spawn(async move { embed(&url).await });
    while first.server.called.load(Ordering::SeqCst) == before {
        tokio::time::sleep(Duration::from_millis(1)).await;
    }
    first.stop().await;
    // Whoever connects meanwhile waits for the next server.
    let second = Running::on(listener, FIRST);
    assert_eq!(waiting.await.unwrap(), Ok(along(0)));
    assert_eq!(second.asked(), 1);
    second.stop().await;
}

/// A server on its way out, or a proxy before it, ends a connection in good order: calls
/// that it has are answered, and new ones have to go elsewhere.
#[tokio::test(flavor = "multi_thread", worker_threads = 3)]
async fn no_call_fails_when_a_server_ends_in_good_order() {
    let socket = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    socket.set_nonblocking(true).unwrap();
    let url = format!("http://{}?model=m", socket.local_addr().unwrap());
    let server = EmbeddingServer::new("m", DIM);
    // Whoever connects between two servers waits for the second one.
    let start = || {
        let listener = TcpListener::from_std(socket.try_clone().unwrap()).unwrap();
        let (end, ended) = tokio::sync::oneshot::channel::<()>();
        let served = server.clone().serve_until(listener, async {
            let _ = ended.await;
        });
        (end, tokio::spawn(served))
    };
    let mut running = start();
    let over = Arc::new(AtomicBool::new(false));
    let answered: Vec<_> = (0..16).map(|_| Arc::new(AtomicUsize::new(0))).collect();
    let mut callers = tokio::task::JoinSet::new();
    for answered in &answered {
        let (url, over, answered) = (url.clone(), over.clone(), answered.clone());
        callers.spawn(async move {
            while !over.load(Ordering::SeqCst) {
                assert_eq!(embed(&url).await, Ok(along(0)));
                answered.fetch_add(1, Ordering::SeqCst);
            }
        });
    }
    for ended in 0..20 {
        // A call that began before the last end is over, so none meets two of them.
        let before: Vec<_> = answered.iter().map(|n| n.load(Ordering::SeqCst)).collect();
        let goes_on =
            |(n, before): (&Arc<AtomicUsize>, &usize)| n.load(Ordering::SeqCst) > before + 1;
        while !answered.iter().zip(&before).all(goes_on) {
            assert!(callers.try_join_next().is_none(), "a caller has ended");
            tokio::time::sleep(Duration::from_millis(1)).await;
        }
        assert!(server.asked.load(Ordering::SeqCst) > ended);
        let (end, served) = running;
        end.send(()).unwrap();
        running = start();
        served.await.unwrap().unwrap();
    }
    over.store(true, Ordering::SeqCst);
    while let Some(caller) = callers.join_next().await {
        caller.unwrap();
    }
}

/// The connection dies without a word, and the calls have no time limit. They end all the
/// same, and are made again with the server that is there now.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_over_a_connection_that_died_silently_is_made_again() {
    let again = |model, expected| async move {
        let first = Running::start(None, FIRST).await;
        let (state, seen) = tokio::sync::watch::channel(line::State::default());
        let line = line::Line::to(&first.addr.to_string(), None, seen).await;
        let url = format!("{}?model=m", line.addr);
        assert_eq!(embed(&url).await, Ok(along(0)));
        state.send_modify(|state| state.dead = line.connections());
        let second = first.followed_by(model).await;
        let answer = tokio::time::timeout(Duration::from_secs(40), embed(&url)).await;
        assert_eq!(
            answer.expect("a call waits for a dead connection"),
            expected
        );
        second.stop().await;
    };
    let refused = Err(Code::FailedPrecondition);
    tokio::join!(again(FIRST, Ok(along(0))), again(OTHER, refused));
}

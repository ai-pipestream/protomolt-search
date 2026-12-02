//! A node whose RPCs a test can make fail or hang by name. The listener and
//! the coordinator's pooled connection stay as they are: what fails is the
//! call, never the transport, so a fault is the same on every run.

use std::collections::HashMap;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use pipestream_search::harness::nodelay_incoming;
use pipestream_search::node::NodeServiceImpl;
use pipestream_search::MAX_MESSAGE_BYTES;
use tokio::task::JoinHandle;
use tonic::codegen::{http, Service};
use tonic::{Code, Status};

#[derive(Clone, Copy)]
enum Fault {
    Refuse(Code),
    Hang,
}

#[derive(Default)]
struct Plan {
    every_call: Option<Fault>,
    by_rpc: HashMap<&'static str, Fault>,
    calls: HashMap<String, usize>,
}

/// What a test tells a [`serve_faulty`] node to do with the calls it gets.
#[derive(Clone, Default)]
pub struct Faults(Arc<Mutex<Plan>>);

impl Faults {
    fn plan(&self) -> std::sync::MutexGuard<'_, Plan> {
        self.0.lock().expect("fault plan poisoned")
    }

    /// Refuse every call with `code` until [`Faults::heal`].
    pub fn take_down(&self, code: Code) {
        self.plan().every_call = Some(Fault::Refuse(code));
    }

    /// Refuse every call of the RPC named `rpc` with `code` until
    /// [`Faults::heal`].
    pub fn refuse(&self, rpc: &'static str, code: Code) {
        self.plan().by_rpc.insert(rpc, Fault::Refuse(code));
    }

    /// Leave every call of the RPC named `rpc` unanswered until
    /// [`Faults::heal`]. A call already left unanswered stays so.
    pub fn hang(&self, rpc: &'static str) {
        self.plan().by_rpc.insert(rpc, Fault::Hang);
    }

    /// Answer every call again.
    pub fn heal(&self) {
        let mut plan = self.plan();
        plan.every_call = None;
        plan.by_rpc.clear();
    }

    /// How many calls of the RPC named `rpc` arrived, refused ones included.
    pub fn calls(&self, rpc: &str) -> usize {
        self.plan().calls.get(rpc).copied().unwrap_or(0)
    }

    fn arriving(&self, rpc: &str) -> Option<Fault> {
        let mut plan = self.plan();
        *plan.calls.entry(rpc.to_string()).or_default() += 1;
        plan.by_rpc.get(rpc).copied().or(plan.every_call)
    }
}

#[derive(Clone)]
struct Faulty<S> {
    node: S,
    faults: Faults,
}

impl<S: tonic::server::NamedService> tonic::server::NamedService for Faulty<S> {
    const NAME: &'static str = S::NAME;
}

impl<S, B> Service<http::Request<B>> for Faulty<S>
where
    S: Service<http::Request<B>, Response = http::Response<tonic::body::Body>>,
    S::Future: Send + 'static,
    S::Error: Send + 'static,
{
    type Response = S::Response;
    type Error = S::Error;
    type Future = Pin<Box<dyn Future<Output = Result<Self::Response, Self::Error>> + Send>>;

    fn poll_ready(
        &mut self,
        context: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        self.node.poll_ready(context)
    }

    fn call(&mut self, request: http::Request<B>) -> Self::Future {
        let rpc = request.uri().path().rsplit('/').next().unwrap_or_default();
        match self.faults.arriving(rpc) {
            Some(Fault::Refuse(code)) => {
                let refused = Status::new(code, format!("{rpc} refused by the test"));
                Box::pin(async move { Ok(refused.into_http()) })
            }
            Some(Fault::Hang) => Box::pin(std::future::pending()),
            None => Box::pin(self.node.call(request)),
        }
    }
}

/// Serve `node` on 127.0.0.1:0 with `faults` deciding which calls it
/// answers. Returns its `http://` address and the server task.
pub async fn serve_faulty(
    node: NodeServiceImpl,
    faults: Faults,
) -> (String, JoinHandle<Result<(), tonic::transport::Error>>) {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    node.spawn_floor_listener(addr);
    let service = Faulty {
        node: NodeServiceImpl::into_server(node, MAX_MESSAGE_BYTES),
        faults,
    };
    let handle = tokio::spawn(
        tonic::transport::Server::builder()
            .add_service(service)
            .serve_with_incoming(nodelay_incoming(listener)),
    );
    (format!("http://{addr}"), handle)
}

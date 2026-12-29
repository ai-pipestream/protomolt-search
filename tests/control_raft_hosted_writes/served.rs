//! Three voters, whose leader serves the write service over a managed catalog.

use pipestream_search::pb::{
    DocumentWriteReceipt as Receipt, ReadAcceptedDocumentsResponse as History,
};
use pipestream_search::raft::HostConfig;
use pipestream_search::security::Principals;
use tokio::task::JoinHandle;
use tonic::Status;

use super::*;

pub(crate) struct Served {
    pub(crate) cluster: Voters,
    pub(crate) leader: u64,
    /// The members that do not lead.
    pub(crate) others: Vec<u64>,
    pub(crate) host: Arc<RaftHost>,
    pub(crate) catalog: Arc<ActiveManagedCatalog>,
    pub(crate) client: DocumentWriteServiceClient<tonic::transport::Channel>,
    server: TestServer,
    history_id: Vec<u8>,
    _dir: kit::TestDir,
}

impl Served {
    pub(crate) async fn begin(name: &str, config: &HostConfig) -> Self {
        Self::begin_with(name, config, principals(), limits()).await
    }

    pub(crate) async fn begin_with(
        name: &str,
        config: &HostConfig,
        principals: Principals,
        limits: DocumentWriteServiceLimits,
    ) -> Self {
        let mut cluster = raft_kit::three_voters_with(name, &hosted_policy(), config).await;
        let leader = cluster.leader().await;
        let mut others = cluster.nodes();
        others.retain(|node| *node != leader);
        let dir = kit::TestDir::new(&format!("{name}-catalog"));
        let catalog = Arc::new(bridge_active(&mut cluster, leader, &dir, "hosted-prepare").await);
        let host = take_host(&mut cluster, leader);
        let catalogs = vec![Arc::clone(&catalog)];
        let service =
            HostedDocumentWriteService::new(principals, Arc::clone(&host), catalogs, limits);
        let (mut client, server) = serve(service.unwrap()).await;
        let request = GetDocumentWriteTargetRequest {
            collection: kit::COLLECTION.into(),
        };
        let target = client.get_write_target(auth(request, "alice")).await;
        Self {
            cluster,
            leader,
            others,
            host,
            catalog,
            client,
            server,
            history_id: target.unwrap().into_inner().history_id,
            _dir: dir,
        }
    }

    /// The first version of `document`.
    pub(crate) fn write_of(&self, document: &[u8], operation: &[u8]) -> DocumentWriteRequest {
        network_write(self.history_id.clone(), document, operation, 0)
    }

    pub(crate) async fn accept(
        &mut self,
        request: &DocumentWriteRequest,
    ) -> Result<Receipt, Status> {
        let call = self.client.accept_document(auth(request.clone(), "alice"));
        call.await.map(tonic::Response::into_inner)
    }

    /// The same call on a task of its own.
    pub(crate) fn accepting(
        &self,
        request: &DocumentWriteRequest,
    ) -> JoinHandle<Result<Receipt, Status>> {
        let (mut client, request) = (self.client.clone(), auth(request.clone(), "alice"));
        tokio::spawn(async move {
            let answer = client.accept_document(request).await;
            answer.map(tonic::Response::into_inner)
        })
    }

    /// Wait until the first write of the test is durable.
    pub(crate) async fn first_write_is_durable(&self) {
        let history_id = self.history_id.clone();
        wait_for_accepted_sequence(&self.host, &self.catalog, history_id, 2).await;
    }

    pub(crate) async fn history(&self) -> History {
        let request = history_request(self.history_id.clone());
        let read = self.host.with_admission("alice", |admission| {
            self.catalog.read_accepted(admission, &request)
        });
        read.await.unwrap()
    }

    /// Cut the links between the leader and the others.
    pub(crate) fn cut_the_leader_off(&self) {
        self.host.isolate(self.others.iter().copied());
        for other in &self.others {
            self.cluster.host(*other).isolate([self.leader]);
        }
    }

    pub(crate) fn heal(&self) {
        self.host.heal();
        for other in &self.others {
            self.cluster.host(*other).heal();
        }
    }

    pub(crate) async fn end(mut self) {
        drop(self.client);
        self.server.shutdown().await;
        return_host(&mut self.cluster, self.leader, self.host);
        self.cluster.shutdown().await;
    }
}

//! Vectors for documents that are there already, from a caller that is the only writer.

/// `vectors` for the documents that the node behind `client` holds without theirs:
/// the first message names the row that they begin at. For a caller that is the only
/// writer, so those documents are its own. Others keep `AddDocumentsResponse.first_row`.
pub async fn beside<S>(
    client: &impl StatesHealth,
    vectors: S,
) -> tonic::Request<impl tokio_stream::Stream<Item = crate::pb::AddVectorsRequest> + Send + 'static>
where
    S: tonic::IntoStreamingRequest<Message = crate::pb::AddVectorsRequest>,
    S::Stream: Send + 'static,
{
    let mut row = first_that_waits(client).await;
    vectors.into_streaming_request().map(|vectors| {
        tokio_stream::StreamExt::map(vectors, move |batch| match batch.vectors.is_empty() {
            true => batch,
            false => batch.beside(row.take()),
        })
    })
}

/// The first document without a vector. A shard that has just started names it once the
/// rows from its log are back, and states until then that it has fewer vectors. Panics
/// where they don't come back.
async fn first_that_waits(client: &impl StatesHealth) -> Option<crate::pb::RowRef> {
    let asked = std::time::Instant::now();
    loop {
        let health = client.health_now().await;
        let sealed = health.sealed_rows.map_or(0, |sealed| sealed.rows);
        let has_open_rows = health.document_slots > health.num_vectors.max(sealed);
        let comes_back = health.dim != 0 && has_open_rows;
        if health.waits_for_vector.is_some() || !comes_back {
            return health.waits_for_vector;
        }
        let waited = asked.elapsed();
        assert!(
            waited.as_secs() < 60,
            "rows stay in the log of {:?}",
            health.shard
        );
        tokio::time::sleep(std::time::Duration::from_millis(5)).await;
    }
}

/// Send `vectors` [`beside`] the documents that wait for them.
pub async fn add_vectors<S>(
    client: &impl StatesHealth,
    vectors: S,
) -> Result<tonic::Response<crate::pb::AddVectorsResponse>, tonic::Status>
where
    S: tonic::IntoStreamingRequest<Message = crate::pb::AddVectorsRequest>,
    S::Stream: Send + 'static,
{
    client.send_vectors(beside(client, vectors).await).await
}

/// A client whose node says what it holds. Panics where the node does not answer.
#[allow(async_fn_in_trait)]
pub trait StatesHealth {
    async fn health_now(&self) -> crate::pb::HealthResponse;

    async fn send_vectors<S>(
        &self,
        vectors: tonic::Request<S>,
    ) -> Result<tonic::Response<crate::pb::AddVectorsResponse>, tonic::Status>
    where
        S: tokio_stream::Stream<Item = crate::pb::AddVectorsRequest> + Send + 'static;
}

macro_rules! states_health {
    ($($client:ty),*) => {$(
        impl StatesHealth for $client {
            async fn health_now(&self) -> crate::pb::HealthResponse {
                let health = self.clone().health(crate::pb::HealthRequest {}).await;
                health.expect("health").into_inner()
            }

            async fn send_vectors<S>(
                &self,
                vectors: tonic::Request<S>,
            ) -> Result<tonic::Response<crate::pb::AddVectorsResponse>, tonic::Status>
            where
                S: tokio_stream::Stream<Item = crate::pb::AddVectorsRequest> + Send + 'static,
            {
                self.clone().add_vectors(vectors).await
            }
        }
    )*};
}

states_health!(
    crate::link::NodeLink,
    crate::pb::node_service_client::NodeServiceClient<tonic::transport::Channel>,
    crate::pb::node_service_client::NodeServiceClient<crate::http2::Channel>
);

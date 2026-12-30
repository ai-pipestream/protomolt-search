//! A client of one `turbo-kserve` endpoint.
//!
//! `turbo_client::RemoteClient` dials by itself and gives a server that takes a connection
//! and then says nothing as long as it likes. This one makes the same calls over the pooled
//! channels of this process, or over the one its caller names, each of which ends such a dial
//! and begins another one ([`crate::http2::watching`]).

use std::collections::HashMap;
use std::error::Error;
use std::time::Duration;

use crate::http2::Channel;
use tonic::{Request, Status};
use turbo_client::proto::grpc_inference_service_client::GrpcInferenceServiceClient;
use turbo_client::proto::infer_parameter::ParameterChoice;
use turbo_client::proto::model_infer_request::InferInputTensor;
use turbo_client::proto::result::analysis_service_client::AnalysisServiceClient;
use turbo_client::proto::result::{RerankAndHighlightRequest, RerankAndHighlightResponse};
use turbo_client::proto::vocabulary::turbo_vocabulary_service_client::TurboVocabularyServiceClient;
use turbo_client::proto::{
    InferParameter, InferTensorContents, ModelInferRequest, ModelInferResponse,
    ModelMetadataRequest,
};
use turbo_client::{BundleScoringSpec, ClientError, RemoteEndpointConfig, RemotePriority};

use super::pool;
use super::status::client_err_to_status;
use crate::turbo_bridge::embed::EmbedRole;

/// The largest answer that is taken from a model: rows of numbers, or the passages of one
/// request. An analysis can be longer, and has the limit of the other calls.
const MAX_ANSWER_BYTES: usize = 64 << 20;

/// How to reach one endpoint, and the calls it takes. Cheap to make: the connections are
/// the pool's.
#[derive(Clone)]
pub struct RemoteClient {
    /// Decorates requests with the bearer token, the priority and the deadline. It never
    /// dials.
    requests: turbo_client::RemoteClient,
}

impl RemoteClient {
    pub fn new(config: RemoteEndpointConfig) -> Self {
        Self {
            requests: turbo_client::RemoteClient::new(config),
        }
    }

    pub fn config(&self) -> &RemoteEndpointConfig {
        self.requests.config()
    }

    /// `payload` with bearer auth, priority metadata, and timeout. Refuses to send a token
    /// in the clear.
    pub fn prepare_request<T>(
        &self,
        payload: T,
        priority: Option<RemotePriority>,
        timeout: Option<Duration>,
    ) -> Result<Request<T>, ClientError> {
        self.requests.prepare_request(payload, priority, timeout)
    }

    pub(super) fn channel(&self) -> Result<Channel, Status> {
        pool::channel(self.config())
    }

    pub(super) fn analysis(&self) -> Result<AnalysisServiceClient<Channel>, Status> {
        Ok(AnalysisServiceClient::new(self.channel()?)
            .max_decoding_message_size(crate::MAX_MESSAGE_BYTES)
            .max_encoding_message_size(crate::MAX_MESSAGE_BYTES))
    }

    pub(crate) fn vocabulary(&self) -> Result<TurboVocabularyServiceClient<Channel>, Status> {
        let client = TurboVocabularyServiceClient::new(self.channel()?);
        Ok(client.max_decoding_message_size(MAX_ANSWER_BYTES))
    }

    pub(crate) async fn rerank_and_highlight(
        &self,
        request: RerankAndHighlightRequest,
        timeout: Option<Duration>,
    ) -> Result<RerankAndHighlightResponse, ClientError> {
        let interactive = Some(RemotePriority::Interactive);
        let request = self.prepare_request(request, interactive, timeout)?;
        let client = AnalysisServiceClient::new(self.channel()?);
        let mut client = client.max_decoding_message_size(MAX_ANSWER_BYTES);
        let answer = client.rerank_and_highlight(request).await?;
        Ok(answer.into_inner())
    }

    /// What the server at the other end of `channel` says of a model.
    pub(super) async fn model_spec(
        &self,
        channel: Channel,
        model_name: &str,
    ) -> Result<BundleScoringSpec, Unanswered> {
        let request = ModelMetadataRequest {
            name: model_name.to_owned(),
            version: String::new(),
        };
        let request = self.prepare_request(request, Some(RemotePriority::Interactive), None)?;
        let answer = inference(channel)
            .model_metadata(request)
            .await
            .map_err(unanswered)?;
        let mut properties = answer.into_inner().properties;
        let mut take = |name: &str| {
            let property = properties.remove(&format!("model_info.{name}"));
            property.unwrap_or_default()
        };
        Ok(BundleScoringSpec {
            dim: take("dim").parse().unwrap_or(0),
            model_id: take("model_id"),
            revision: take("revision"),
            manifest_sha256: take("manifest_sha256"),
            task: take("task"),
            pooling: take("pooling"),
            normalize: take("normalize"),
        })
    }

    pub(super) async fn embed_texts(
        &self,
        channel: Channel,
        model_name: &str,
        texts: &[&str],
        role: EmbedRole,
        priority: RemotePriority,
        timeout: Option<Duration>,
    ) -> Result<Embeddings, Unanswered> {
        let request = infer_request(model_name, texts, role);
        let request = self.prepare_request(request, Some(priority), timeout)?;
        let answer = inference(channel)
            .model_infer(request)
            .await
            .map_err(unanswered)?;
        Ok(rows_of(answer.into_inner())?)
    }
}

/// The embeddings of some texts, as one answer has them.
pub(super) struct Embeddings {
    /// Row after row.
    pub(super) values: Vec<f32>,
    pub(super) dim: usize,
    /// The revision of the model that made them.
    pub(super) revision: String,
}

fn inference(channel: Channel) -> GrpcInferenceServiceClient<Channel> {
    GrpcInferenceServiceClient::new(channel).max_decoding_message_size(MAX_ANSWER_BYTES)
}

/// Why a call to an embedding server got nothing.
pub(super) enum Unanswered {
    /// The connection ended under the call, or takes no more of them: the server said nothing.
    Lost(String),
    Refused(ClientError),
}

impl From<ClientError> for Unanswered {
    fn from(error: ClientError) -> Self {
        Self::Refused(error)
    }
}

impl From<Unanswered> for Status {
    fn from(error: Unanswered) -> Self {
        client_err_to_status(match error {
            Unanswered::Lost(why) => ClientError::Unavailable(why),
            Unanswered::Refused(error) => error,
        })
    }
}

/// A connection that ends under a call leaves it `UNKNOWN` or `CANCELLED`, which would pass
/// for a fault of the server or of the caller.
fn unanswered(status: Status) -> Unanswered {
    let mut causes = std::iter::successors(status.source(), |&cause| cause.source());
    let lost = causes
        .next()
        .is_some_and(|cause| cause.is::<tonic::transport::Error>())
        && !causes.any(|cause| cause.is::<tonic::TimeoutExpired>());
    if lost {
        return Unanswered::Lost(format!("no answer: {}", status.message()));
    }
    Unanswered::Refused(status.into())
}

fn infer_request(model_name: &str, texts: &[&str], role: EmbedRole) -> ModelInferRequest {
    let prompt = role.wire_name().map(|role| {
        let role = ParameterChoice::StringParam(role.to_owned());
        let parameter = InferParameter {
            parameter_choice: Some(role),
        };
        ("prompt_role".to_owned(), parameter)
    });
    let texts = InferInputTensor {
        name: "texts".into(),
        datatype: "BYTES".into(),
        shape: vec![texts.len() as i64],
        parameters: HashMap::new(),
        contents: Some(InferTensorContents {
            bytes_contents: texts.iter().map(|text| text.as_bytes().to_vec()).collect(),
            ..Default::default()
        }),
    };
    ModelInferRequest {
        model_name: model_name.to_owned(),
        parameters: prompt.into_iter().collect(),
        inputs: vec![texts],
        ..Default::default()
    }
}

fn rows_of(answer: ModelInferResponse) -> Result<Embeddings, ClientError> {
    let revision = answer.model_version;
    let Some(rows) = answer.outputs.into_iter().next() else {
        let error = "ModelInferResponse contained no output tensor";
        return Err(ClientError::Internal(error.into()));
    };
    let dim = rows.shape.get(1).map_or(0, |&dim| dim.max(0) as usize);
    let raw = answer.raw_output_contents.into_iter().next();
    let Some(raw) = raw.filter(|raw| !raw.is_empty()) else {
        let contents = rows.contents.map(|contents| contents.fp32_contents);
        return Ok(Embeddings {
            values: contents.unwrap_or_default(),
            dim,
            revision,
        });
    };
    let (values, rest) = raw.as_chunks::<4>();
    if !rest.is_empty() {
        return Err(ClientError::Internal(format!(
            "FP32 raw_output_contents byte length {} is no multiple of 4",
            raw.len()
        )));
    }
    Ok(Embeddings {
        values: values.iter().map(|&it| f32::from_le_bytes(it)).collect(),
        dim,
        revision,
    })
}

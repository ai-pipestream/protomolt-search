//! A client of one `turbo-kserve` endpoint.
//!
//! `turbo_client::RemoteClient` dials by itself and gives a server that takes a connection
//! and then says nothing as long as it likes. This one makes the same calls over the pooled
//! channels of this process, each of which ends such a dial and begins another one
//! ([`crate::http2::watching`]).

use std::collections::HashMap;
use std::time::Duration;

use tonic::transport::Channel;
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
use turbo_client::{
    BundleScoringFingerprint, BundleScoringSpec, ClientError, IndexGenerationHandshake,
    RemoteEndpointConfig, RemotePriority,
};

use super::pool;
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

    fn inference(&self) -> Result<GrpcInferenceServiceClient<Channel>, Status> {
        let client = GrpcInferenceServiceClient::new(self.channel()?);
        Ok(client.max_decoding_message_size(MAX_ANSWER_BYTES))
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

    /// What the endpoint says of a model, if its fingerprint is the one of `handshake`.
    pub(super) async fn verify_model_handshake(
        &self,
        model_name: &str,
        handshake: &IndexGenerationHandshake,
    ) -> Result<(BundleScoringSpec, BundleScoringFingerprint), ClientError> {
        let request = ModelMetadataRequest {
            name: model_name.to_owned(),
            version: String::new(),
        };
        let request = self.prepare_request(request, Some(RemotePriority::Interactive), None)?;
        let answer = self.inference()?.model_metadata(request).await?;
        let mut properties = answer.into_inner().properties;
        let mut take = |name: &str| {
            let property = properties.remove(&format!("model_info.{name}"));
            property.unwrap_or_default()
        };
        let spec = BundleScoringSpec {
            dim: take("dim").parse().unwrap_or(0),
            model_id: take("model_id"),
            revision: take("revision"),
            manifest_sha256: take("manifest_sha256"),
            task: take("task"),
            pooling: take("pooling"),
            normalize: take("normalize"),
        };
        let fingerprint = spec.fingerprint();
        handshake.verify_bundle(&fingerprint)?;
        Ok((spec, fingerprint))
    }

    /// The embeddings of `texts`, row after row, and how long each is.
    pub(super) async fn embed_texts(
        &self,
        model_name: &str,
        texts: &[&str],
        role: EmbedRole,
        priority: RemotePriority,
        timeout: Option<Duration>,
    ) -> Result<(Vec<f32>, usize), ClientError> {
        if texts.is_empty() {
            return Ok((Vec::new(), 0));
        }
        let request = infer_request(model_name, texts, role);
        let request = self.prepare_request(request, Some(priority), timeout)?;
        let answer = self.inference()?.model_infer(request).await?;
        rows_of(answer.into_inner())
    }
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

fn rows_of(answer: ModelInferResponse) -> Result<(Vec<f32>, usize), ClientError> {
    let Some(rows) = answer.outputs.into_iter().next() else {
        let error = "ModelInferResponse contained no output tensor";
        return Err(ClientError::Internal(error.into()));
    };
    let dim = rows.shape.get(1).map_or(0, |&dim| dim.max(0) as usize);
    let raw = answer.raw_output_contents.into_iter().next();
    let Some(raw) = raw.filter(|raw| !raw.is_empty()) else {
        let contents = rows.contents.map(|contents| contents.fp32_contents);
        return Ok((contents.unwrap_or_default(), dim));
    };
    let (values, rest) = raw.as_chunks::<4>();
    if !rest.is_empty() {
        return Err(ClientError::Internal(format!(
            "FP32 raw_output_contents byte length {} is no multiple of 4",
            raw.len()
        )));
    }
    Ok((
        values.iter().map(|&it| f32::from_le_bytes(it)).collect(),
        dim,
    ))
}

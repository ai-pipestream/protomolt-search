//! Embedding by a `turbo-kserve` server, and the proof of which model made each vector.
//!
//! An answer names only the revision of its model, which another model can have as well.
//! What the server states of its model (`ModelMetadata`) is therefore asked for once on
//! each connection and holds for the calls over that connection alone. A server that comes
//! back, with whatever model, is reached by a new one.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, OnceLock};

use tonic::transport::Channel;
use tonic::Status;
use turbo_client::{BundleScoringFingerprint, BundleScoringSpec, IndexGenerationHandshake};

use super::embed::{parse_embed_endpoint, reported, EmbedderIdentity};
use super::pool::{model_connection, remote_client_for};
use super::remote_client::Unanswered;
use super::status::{client_err_to_status, inspect_remote_status};
use super::{RemoteCallOptions, RemoteClient};
use crate::http2::OnlyConnection;
use crate::turbo_bridge::embed::{unit_rows, EmbedOptions};
use crate::turbo_bridge::tensor::OwnedMatrix;

/// What a server stated of a model, once it did. The lock is held while it is asked, so
/// that calls side by side ask once.
type Stated = Arc<tokio::sync::Mutex<Option<BundleScoringSpec>>>;

/// One connection to an embedding server, and what the server stated over it.
pub(super) struct ModelConnection {
    channel: Channel,
    only: Arc<OnlyConnection>,
    stated: Mutex<HashMap<String, Stated>>,
}

impl ModelConnection {
    pub(super) fn new(channel: Channel, only: Arc<OnlyConnection>) -> Self {
        Self {
            channel,
            only,
            stated: Mutex::default(),
        }
    }

    pub(super) fn is_over(&self) -> bool {
        self.only.is_over()
    }

    fn stated(&self, model: &str) -> Stated {
        let mut stated = self.stated.lock().expect("stated models poisoned");
        stated.entry(model.to_owned()).or_default().clone()
    }

    /// The status of a call that got no answer over this connection. When that was for the
    /// connection, no later call takes it: a server that ends in good order still answers
    /// the calls it has, while it takes no new ones.
    fn failed(&self, error: Unanswered) -> Status {
        if matches!(error, Unanswered::Lost(_)) {
            self.only.ends();
        }
        error.into()
    }

    /// The next call asks again.
    fn forget(&self, model: &str) {
        let mut stated = self.stated.lock().expect("stated models poisoned");
        stated.remove(model);
    }
}

/// The first model this process met under each address and name. It takes no vector of
/// another one from there.
type Pins = Mutex<HashMap<(String, String), BundleScoringFingerprint>>;

fn check_pin(addr: &str, model: &str, spec: &BundleScoringSpec) -> Result<(), Status> {
    static PINS: OnceLock<Pins> = OnceLock::new();
    let found = spec.fingerprint();
    let mut pins = PINS
        .get_or_init(Pins::default)
        .lock()
        .expect("pins poisoned");
    let pinned = *pins
        .entry((addr.to_owned(), model.to_owned()))
        .or_insert(found);
    let expected = IndexGenerationHandshake {
        analysis: None,
        bundle: Some(pinned),
    };
    expected.verify_bundle(&found).map_err(|error| {
        Status::failed_precondition(format!(
            "the embedding server at {addr} runs {:?} revision {:?} now, which is not the \
             model that this process has used it for: {}",
            spec.model_id,
            spec.revision,
            error.message()
        ))
    })
}

/// A model of a server, and how to call it.
struct Remote<'a> {
    addr: String,
    model: String,
    /// The caller says which model it must be.
    expected: Option<IndexGenerationHandshake>,
    client: RemoteClient,
    options: &'a RemoteCallOptions,
}

/// One unit-length row per text, and the model that made them.
pub(super) async fn embed(
    addr: &str,
    texts: &[&str],
    options: &EmbedOptions,
) -> Result<(OwnedMatrix, EmbedderIdentity), Status> {
    let remote = Remote::new(addr, &options.call)?;
    let mut connection = model_connection(remote.client.config())?;
    let mut answer = remote.embed_over(&connection, texts, options).await;
    if cut_off(&connection, &answer) {
        connection = model_connection(remote.client.config())?;
        answer = remote.embed_over(&connection, texts, options).await;
    }
    answer.map_err(|status| inspect_remote_status(&remote.addr, status))
}

/// The model that the server at `addr` says it runs.
pub(super) async fn identity(
    addr: &str,
    options: &RemoteCallOptions,
) -> Result<EmbedderIdentity, Status> {
    let remote = Remote::new(addr, options)?;
    let mut connection = model_connection(remote.client.config())?;
    let mut spec = remote.ask(&connection).await;
    if cut_off(&connection, &spec) {
        connection = model_connection(remote.client.config())?;
        spec = remote.ask(&connection).await;
    }
    let spec = spec.map_err(|status| inspect_remote_status(&remote.addr, status))?;
    // Whoever asks first holds later vectors to this answer. A named model is checked with
    // every call.
    if remote.expected.is_none() {
        check_pin(&remote.addr, &remote.model, &spec)?;
    }
    remote.identity_of(&spec)
}

/// The connection ended before the answer, or takes no more calls, as when a server restarts:
/// another one is worth a try. Embedding a text twice does no harm.
fn cut_off<T>(connection: &ModelConnection, answer: &Result<T, Status>) -> bool {
    answer.is_err() && connection.is_over()
}

impl<'a> Remote<'a> {
    fn new(addr: &str, options: &'a RemoteCallOptions) -> Result<Self, Status> {
        let (addr, model, named) = parse_embed_endpoint(addr);
        let expected = options.expected_handshake.clone().or(named);
        Ok(Self {
            client: remote_client_for(&addr, options)?,
            addr,
            model,
            expected: expected.filter(|expected| expected.bundle.is_some()),
            options,
        })
    }

    async fn embed_over(
        &self,
        connection: &ModelConnection,
        texts: &[&str],
        options: &EmbedOptions,
    ) -> Result<(OwnedMatrix, EmbedderIdentity), Status> {
        let spec = self.verified(connection).await?;
        let identity = self.identity_of(&spec)?;
        let (priority, timeout) = (self.options.priority(), self.options.timeout);
        let channel = connection.channel.clone();
        let answer = self
            .client
            .embed_texts(channel, &self.model, texts, options.role, priority, timeout)
            .await
            .map_err(|error| connection.failed(error))?;
        // A server can load another model without ending its connections.
        if answer.revision != spec.revision {
            connection.forget(&self.model);
            return Err(Status::failed_precondition(format!(
                "the embedding server at {} answered with revision {:?} of model {:?} and \
                 stated revision {:?} before",
                self.addr, answer.revision, spec.model_id, spec.revision
            )));
        }
        if answer.dim != spec.dim as usize {
            return Err(Status::failed_precondition(format!(
                "embedding response dimension {} differs from model metadata {}",
                answer.dim, spec.dim
            )));
        }
        let rows = unit_rows(answer.values, texts.len(), answer.dim)?;
        Ok((rows, identity))
    }

    /// The model at the other end of `connection`, if it is the one it has to be.
    async fn verified(&self, connection: &ModelConnection) -> Result<BundleScoringSpec, Status> {
        if let Some(expected) = &self.expected {
            let spec = self.ask(connection).await;
            connection.forget(&self.model);
            let spec = spec?;
            let found = expected.verify_bundle(&spec.fingerprint());
            return found.map(|()| spec).map_err(client_err_to_status);
        }
        let known = self.known(connection);
        match self.options.timeout {
            Some(timeout) => tokio::time::timeout(timeout, known)
                .await
                .unwrap_or_else(|_| Err(Status::deadline_exceeded("model handshake timed out"))),
            None => known.await,
        }
    }

    async fn known(&self, connection: &ModelConnection) -> Result<BundleScoringSpec, Status> {
        let stated = connection.stated(&self.model);
        let mut stated = stated.lock().await;
        if let Some(spec) = stated.as_ref() {
            return Ok(spec.clone());
        }
        let spec = self.ask(connection).await?;
        check_pin(&self.addr, &self.model, &spec)?;
        *stated = Some(spec.clone());
        Ok(spec)
    }

    async fn ask(&self, connection: &ModelConnection) -> Result<BundleScoringSpec, Status> {
        let channel = connection.channel.clone();
        let spec = self.client.model_spec(channel, &self.model).await;
        spec.map_err(|error| connection.failed(error))
    }

    fn identity_of(&self, spec: &BundleScoringSpec) -> Result<EmbedderIdentity, Status> {
        let identity = EmbedderIdentity {
            model: spec.model_id.clone(),
            dims: spec.dim,
        };
        reported(&self.addr, identity)
    }
}

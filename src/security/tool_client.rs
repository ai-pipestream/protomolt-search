//! The tools' side: flags, endpoints, and the bearer header.

use tonic::Status;

use super::tls::{
    apply_client_tls, install_client_bearer_token, install_client_tls, secure_url, ClientTls,
};

/// What a tool (the verifier, the ingest driver, the console) takes on
/// its command line to reach a fleet on TLS: the cluster CA it trusts
/// (`--tls-ca`), the identity it presents to node listeners
/// (`--tls-client-cert`, `--tls-client-key`), the name to verify server
/// certificates against when it is not the address (`--tls-domain`), and
/// the bearer token the coordinator's public surface asks for
/// (`--bearer-token-file`, or `--bearer-token` for a literal). Without
/// `--tls-ca` the tool speaks plaintext; flags the tool does
/// not know are left to the tool.
#[derive(Clone, Debug, Default)]
pub struct ToolClient {
    tls: Option<ClientTls>,
    bearer: Option<tonic::metadata::MetadataValue<tonic::metadata::Ascii>>,
    raw_token: Option<String>,
}

impl ToolClient {
    /// Read the flags from the process arguments.
    pub fn from_env_args() -> Result<Self, String> {
        Self::from_args(std::env::args())
    }

    /// Read the flags from `args` (each `--key=value`).
    pub fn from_args<I: IntoIterator<Item = String>>(args: I) -> Result<Self, String> {
        let mut ca = None;
        let mut cert = None;
        let mut key = None;
        let mut domain = None;
        let mut token = None;
        for arg in args {
            let Some((k, v)) = arg.strip_prefix("--").and_then(|a| a.split_once('=')) else {
                continue;
            };
            match k {
                "tls-ca" => ca = Some(std::path::PathBuf::from(v)),
                "tls-client-cert" => cert = Some(std::path::PathBuf::from(v)),
                "tls-client-key" => key = Some(std::path::PathBuf::from(v)),
                "tls-domain" => domain = Some(v.to_string()),
                "bearer-token" => token = Some(v.to_string()),
                "bearer-token-file" => {
                    let text = std::fs::read_to_string(v)
                        .map_err(|e| format!("read bearer token file {v}: {e}"))?;
                    token = Some(text.trim().to_string());
                }
                _ => {}
            }
        }
        let tls = match ca {
            Some(ca) => Some(ClientTls::load(
                &ca,
                cert.as_deref(),
                key.as_deref(),
                domain,
            )?),
            None => {
                if cert.is_some() || key.is_some() || domain.is_some() {
                    return Err(
                        "--tls-client-cert / --tls-client-key / --tls-domain need --tls-ca"
                            .to_string(),
                    );
                }
                None
            }
        };
        let (bearer, raw_token) = match token {
            Some(token) => {
                if token.len() < 16 {
                    return Err("a bearer token is at least 16 bytes".to_string());
                }
                let header = format!("Bearer {token}")
                    .parse()
                    .map_err(|e| format!("bearer token is not a header value: {e}"))?;
                (Some(header), Some(token))
            }
            None => (None, None),
        };
        Ok(ToolClient {
            tls,
            bearer,
            raw_token,
        })
    }

    /// Whether the tool dials TLS.
    pub fn is_tls(&self) -> bool {
        self.tls.is_some()
    }

    /// Whether the tool sends a bearer token.
    pub fn has_bearer(&self) -> bool {
        self.bearer.is_some()
    }

    /// Raw bearer token secret (without the `"Bearer "` prefix), if configured.
    pub fn raw_bearer_token(&self) -> Option<&str> {
        self.raw_token.as_deref()
    }

    /// Install the TLS and bearer material process-wide, for the library's own
    /// channels (an in-process coordinator, `turbo-kserve` offload, replica and
    /// snapshot helpers).
    pub fn install(&self) {
        install_client_tls(self.tls.clone());
        install_client_bearer_token(self.raw_token.clone());
    }

    /// `host:port` (or a schemed address) as the URL the tool dials:
    /// `https://` on TLS, `http://` otherwise, whatever scheme was given.
    pub fn url(&self, addr: &str) -> String {
        secure_url(addr, self.tls.as_ref())
    }

    /// An endpoint for `addr` under the tool's TLS material.
    pub fn endpoint(&self, addr: &str) -> Result<tonic::transport::Endpoint, String> {
        let endpoint = tonic::transport::Endpoint::from_shared(self.url(addr))
            .map_err(|e| format!("bad address {addr:?}: {e}"))?;
        apply_client_tls(endpoint, self.tls.as_ref())
    }

    /// A channel to `addr` whose handshake is deferred to the first call.
    pub fn channel(&self, addr: &str) -> Result<tonic::transport::Channel, String> {
        let limit = crate::http2::Keepalive::default().timeout;
        Ok(crate::http2::watching(self.endpoint(addr)?, limit))
    }

    /// A connected channel to `addr`.
    pub async fn connect(&self, addr: &str) -> Result<tonic::transport::Channel, String> {
        let channel = self.dial(addr).await;
        channel.map_err(|e| format!("connect {}: {e}", self.url(addr)))
    }

    /// The same, with the error of the connection for a caller that looks into it.
    pub async fn dial(
        &self,
        addr: &str,
    ) -> Result<tonic::transport::Channel, Box<dyn std::error::Error + Send + Sync>> {
        let limit = crate::http2::Keepalive::default().timeout;
        Ok(crate::http2::watched(self.endpoint(addr)?, limit).await?)
    }

    /// The interceptor that adds the bearer header to each call (a no-op
    /// without a token), for `Client::with_interceptor`.
    pub fn bearer(&self) -> Bearer {
        Bearer(self.bearer.clone())
    }
}

/// A `tonic` interceptor that sets `authorization: Bearer <token>` on
/// every request; without a token it changes nothing.
#[derive(Clone, Debug, Default)]
pub struct Bearer(Option<tonic::metadata::MetadataValue<tonic::metadata::Ascii>>);

impl tonic::service::Interceptor for Bearer {
    fn call(&mut self, mut request: tonic::Request<()>) -> Result<tonic::Request<()>, Status> {
        if let Some(value) = &self.0 {
            request
                .metadata_mut()
                .insert("authorization", value.clone());
        }
        Ok(request)
    }
}

/// The client type a tool holds for the coordinator's public surface: a
/// channel with the bearer interceptor.
pub type PublicChannel =
    tonic::service::interceptor::InterceptedService<tonic::transport::Channel, Bearer>;

/// Read `--embedding-model=<name>` from the process arguments: the model
/// a tool's query vectors came from. Every vector read names it and each
/// shard refuses a model other than the one its field holds, so a tool
/// that reads vectors requires the flag. There is no default: a guessed
/// name would be checked as if it were known.
pub fn embedding_model_flag() -> Result<String, String> {
    std::env::args()
        .find_map(|arg| arg.strip_prefix("--embedding-model=").map(str::to_string))
        .filter(|model| !model.trim().is_empty())
        .ok_or_else(|| {
            "--embedding-model=<name> is required: the embedding model the query vectors \
             came from (each shard checks it against the model its vector field holds)"
                .to_string()
        })
}

/// The embedding a tool's in-process nodes hold, for a tool that starts
/// its own shards over vectors it read from a file: `--embedding-model`,
/// `--embedding-similarity` (`dot_product`, `max_inner_product` or
/// `cosine`) and `--embedding-normalize` (`true` or `false`), at the
/// `dims` the file's vectors have. All three are required, as a node's
/// `--vector-embedding-*` flags are: the tool cannot know what produced
/// the file, so it does not guess.
pub fn embedding_flags(dims: usize) -> Result<crate::pb::VectorEmbedding, String> {
    let flag = |key: &str| {
        let prefix = format!("--{key}=");
        std::env::args()
            .find_map(|arg| arg.strip_prefix(&prefix).map(str::to_string))
            .filter(|value| !value.trim().is_empty())
            .ok_or_else(|| format!("--{key}=<value> is required to start in-process nodes"))
    };
    let similarity = crate::config::embedding::similarity(
        &flag("embedding-similarity")?,
        "--embedding-similarity",
    )?;
    let normalize = match flag("embedding-normalize")?.as_str() {
        "true" => true,
        "false" => false,
        other => {
            return Err(format!(
                "--embedding-normalize={other} is not true or false"
            ))
        }
    };
    let embedding = crate::pb::VectorEmbedding {
        model: embedding_model_flag()?,
        dims: u32::try_from(dims).map_err(|_| format!("{dims} dimensions do not fit a u32"))?,
        similarity: similarity as i32,
        normalize,
    };
    crate::mapped_vector::check_embedding(&embedding).map_err(|e| format!("--embedding-*: {e}"))?;
    Ok(embedding)
}

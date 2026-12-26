//! The vector backend a run sets up on every shard before the first vector.
//!
//! `--vector-backend` names it, `hnsw` or `turbovec`; nothing is assumed when
//! it is missing. HNSW also needs `--hnsw-m` and `--hnsw-ef-construction`.
//! After setting it up, every shard of the run is asked what it holds, and a
//! shard that reports another setup stops the run: a resumed shard keeps the
//! setup it was first given, and that must be this run's.

use pipestream_search::hnsw::{HnswConfig, HNSW};
use pipestream_search::pb::{GetVectorBackendRequest, VectorBackendConfig};
use pipestream_search::vector::{embedded_turbovec_config, EMBEDDED_TURBOVEC};

use super::*;

/// What every shard of the run is set up with.
pub(crate) enum Backend {
    /// The quantized scan with one shared calibration.
    TurboVec { shift: Vec<f32>, scale: Vec<f32> },
    /// The graph, with the settings the flags name.
    Hnsw(HnswConfig),
}

/// A flag that must be given, with a value.
fn named(key: &str) -> Result<String, String> {
    let prefix = format!("--{key}=");
    std::env::args()
        .find_map(|a| a.strip_prefix(&prefix).map(str::to_string))
        .filter(|value| !value.trim().is_empty())
        .ok_or_else(|| format!("--{key}=<value> is required"))
}

fn named_u32(key: &str) -> Result<u32, String> {
    named(key)?.parse().map_err(|e| format!("--{key}: {e}"))
}

impl Backend {
    /// The backend the flags name. `calibrate` is called only for TurboVec,
    /// which needs the shared calibration; the graph has none.
    pub(crate) fn from_args(
        calibrate: impl FnOnce() -> Result<(Vec<f32>, Vec<f32>), Box<dyn std::error::Error>>,
    ) -> Result<Self, Box<dyn std::error::Error>> {
        match named("vector-backend")?.as_str() {
            "turbovec" => {
                let (shift, scale) = calibrate()?;
                Ok(Self::TurboVec { shift, scale })
            }
            "hnsw" => {
                let config = HnswConfig {
                    m: named_u32("hnsw-m")?,
                    ef_construction: named_u32("hnsw-ef-construction")?,
                    ..HnswConfig::default()
                };
                config.backend_config()?;
                Ok(Self::Hnsw(config))
            }
            other => Err(format!("--vector-backend={other}: name hnsw or turbovec").into()),
        }
    }

    /// The setup request's backend config.
    pub(crate) fn config(&self) -> Result<VectorBackendConfig, String> {
        let config = match self {
            Self::TurboVec { shift, scale } => embedded_turbovec_config(4, shift, scale),
            Self::Hnsw(hnsw) => hnsw.backend_config(),
        }
        .map_err(|e| e.to_string())?;
        Ok(VectorBackendConfig {
            backend_kind: config.backend_kind,
            config_format: config.config_format,
            payload: config.payload,
        })
    }

    /// The backend's name, as a node's `--vector-backend` takes it.
    pub(crate) fn kind(&self) -> &'static str {
        match self {
            Self::TurboVec { .. } => EMBEDDED_TURBOVEC,
            Self::Hnsw(_) => HNSW,
        }
    }

    /// The backend and its settings, for the reports.
    pub(crate) fn describe(&self) -> String {
        match self {
            Self::TurboVec { .. } => "turbovec, 4 bits a dimension, one shared calibration".into(),
            Self::Hnsw(c) => format!(
                "hnsw, m {}, ef_construction {}, build_mode {}, seed {:#x}, locality_order {}",
                c.m,
                c.ef_construction,
                c.build_mode.as_str(),
                c.seed,
                c.locality_order.as_str()
            ),
        }
    }
}

/// Every shard at `addrs` must report the setup `backend` sends. The first
/// that holds another, or none, stops the run by name.
pub(crate) async fn check_reported(
    security: &ToolClient,
    addrs: &[String],
    backend: &Backend,
) -> Result<(), Box<dyn std::error::Error>> {
    check_shards(security, addrs, backend, false).await?;
    eprintln!(
        "vector backend on {} shards: {}",
        addrs.len(),
        backend.describe()
    );
    Ok(())
}

/// Before a resumed run sends its setup: a shard that already holds another
/// setup stops the run by name, before anything is sent to it. A shard that
/// holds none is set up as usual.
pub(crate) async fn check_held(
    security: &ToolClient,
    addrs: &[String],
    backend: &Backend,
) -> Result<(), Box<dyn std::error::Error>> {
    check_shards(security, addrs, backend, true).await
}

async fn check_shards(
    security: &ToolClient,
    addrs: &[String],
    backend: &Backend,
    none_is_ok: bool,
) -> Result<(), Box<dyn std::error::Error>> {
    let expected = backend.config()?;
    for addr in addrs {
        let mut client = NodeServiceClient::new(security.connect(addr).await?);
        let reported = client
            .get_vector_backend(GetVectorBackendRequest::default())
            .await?
            .into_inner()
            .config;
        if reported.as_ref() == Some(&expected) || (none_is_ok && reported.is_none()) {
            continue;
        }
        let held = reported.map_or_else(|| "no backend".to_string(), |c| c.backend_kind);
        return Err(format!(
            "shard at {addr} reports {held} with other settings; this run sets up {}",
            backend.describe()
        )
        .into());
    }
    Ok(())
}

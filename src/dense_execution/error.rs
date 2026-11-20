//! Domain errors of the dense execution contract. The core carries no
//! transport type; the coordinator maps these at its RPC boundary.

/// Why a dense request or its receipt was refused.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum DenseError {
    /// The request itself is malformed.
    Invalid(String),
    /// The live fleet cannot serve the request as asked.
    Unservable(String),
    /// The shards' evidence contradicts the plan that asked for it.
    Contradiction(String),
}

impl DenseError {
    pub(crate) fn message(&self) -> &str {
        match self {
            Self::Invalid(why) | Self::Unservable(why) | Self::Contradiction(why) => why,
        }
    }
}

impl std::fmt::Display for DenseError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(self.message())
    }
}

impl std::error::Error for DenseError {}

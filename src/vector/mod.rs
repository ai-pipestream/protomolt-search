//! Backend-neutral vector index contract.
//!
//! The search product owns document identity, filtering, hybrid semantics,
//! generation cutover, and public quality claims. A vector backend owns its
//! encoding, native score, query execution, and persisted image. Runtime code
//! outside this module talks only to [`VectorIndex`]; the concrete TurboVec
//! dependency is contained in the private `embedded_turbovec` module.

mod backend;
mod embedded_turbovec;
mod filter;
mod index;
mod options;
mod provider;
mod results;
mod scan_memory;
#[cfg(test)]
mod tests;

pub use backend::*;
pub use filter::*;
pub use index::*;
pub use options::*;
pub use provider::*;
pub use results::*;
pub use scan_memory::{ScanMemory, ScanMemoryUse};

/// Stable identifier for the currently shipped embedded backend.
pub const EMBEDDED_TURBOVEC: &str = "embedded-turbovec";

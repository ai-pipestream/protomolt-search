//! Changes to the manifest of a generation that is being written.

use std::io;

use super::layout::FORMAT_VERSION;
use super::manifest::{validate_derived, write_manifest, WalManifest};
use super::writer::WalWriter;
use crate::vector::VectorBackendConfig;

impl WalWriter {
    /// Write down how the log's vectors are stored: a replay builds them
    /// under this state, and a log that does not say it can be neither
    /// compacted nor split. On disk when this returns true.
    ///
    /// What else the log holds does not matter, because only a vector
    /// depends on the state. False, with nothing changed, when vectors
    /// stand under another state already.
    pub fn settle_vector_state(
        &mut self,
        dim: u32,
        config: &VectorBackendConfig,
    ) -> io::Result<bool> {
        let held = &self.manifest;
        if held.states_vectors_as(dim, config) {
            return Ok(true);
        }
        let stands = held.dim != 0 && held.backend_config().is_ok();
        if stands && (self.holds_vectors || held.preexisting_vectors > 0) {
            return Ok(false);
        }
        let mut settled = held.clone();
        settled.dim = dim;
        settled.set_backend_config(config.clone());
        write_manifest(&self.dir, &settled)?;
        self.manifest = settled;
        Ok(true)
    }

    /// Record `embedding` (canonical `VectorEmbedding` bytes) as the one
    /// the log's vectors come from, records or not. The caller proves the
    /// log holds no vector record: a node opening a shard that seals no
    /// vector, whose log the open cut back to the sealed rows.
    pub fn restate_embedding(&mut self, embedding: Vec<u8>) -> io::Result<()> {
        if self.manifest.vector_embedding == embedding {
            return Ok(());
        }
        let mut updated = self.manifest.clone();
        updated.vector_embedding = embedding;
        write_manifest(&self.dir, &updated)?;
        self.manifest = updated;
        Ok(())
    }

    /// Change what the manifest says about the rows of the log and rewrite
    /// `manifest.toml` atomically when anything did. Returns false once a
    /// vector or document is logged: those records were written under the
    /// manifest as it is. [`Self::settle_vector_state`] has its own rule.
    pub fn update_manifest(&mut self, update: impl FnOnce(&mut WalManifest)) -> bool {
        if self.records_appended > 0 {
            return false;
        }
        let mut updated = self.manifest.clone();
        update(&mut updated);
        updated.format_version = FORMAT_VERSION;
        if let Err(error) = validate_derived(&updated) {
            eprintln!(
                "wal: refusing manifest update in {}: {error}",
                self.dir.display()
            );
            return false;
        }
        if updated == self.manifest {
            return true;
        }
        match write_manifest(&self.dir, &updated) {
            Ok(()) => {
                self.manifest = updated;
                true
            }
            Err(e) => {
                eprintln!(
                    "wal: manifest rewrite in {} failed: {e}",
                    self.dir.display()
                );
                false
            }
        }
    }
}

//! Changes to the manifest of a generation that is being written.

use std::io;

use super::layout::FORMAT_VERSION;
use super::manifest::{validate_derived, write_manifest, WalManifest};
use super::stage::Staged;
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
        self.state_vectors_as(dim, config)?;
        Ok(true)
    }

    fn state_vectors_as(&mut self, dim: u32, config: &VectorBackendConfig) -> io::Result<()> {
        let mut settled = self.manifest.clone();
        settled.dim = dim;
        settled.set_backend_config(config.clone());
        write_manifest(&self.dir, &settled)?;
        self.manifest = settled;
        self.owed_state = None;
        Ok(())
    }

    /// The shard has applied a write with vectors of `dim`, and stores them under `config`,
    /// which it may know only since the first of them. The manifest says so now, or the log
    /// owes it: it takes no other record, and nothing of it becomes durable, before that.
    pub(crate) fn commit_vectors(
        &mut self,
        staged: Staged,
        dim: u32,
        config: &VectorBackendConfig,
    ) {
        // The vectors of this write don't bind the log to a state yet.
        let held_some = std::mem::replace(&mut self.holds_vectors, staged.held_vectors());
        let settled = self.settle_vector_state(dim, config);
        self.holds_vectors |= held_some;
        let Err(error) = settled else {
            return self.commit(staged);
        };
        // The rows are stored all the same.
        self.count_calls(&staged);
        drop(staged);
        self.trouble
            .began(&self.dir, "say how vectors are stored in", &error);
        self.owed_state = Some((dim, config.clone()));
    }

    pub(super) fn settle_owed_state(&mut self) -> io::Result<()> {
        match self.owed_state.clone() {
            Some((dim, config)) => self.state_vectors_as(dim, &config),
            None => Ok(()),
        }
    }

    /// Whether the log can hold vectors of `dim`: a replay builds vectors from their
    /// values, so not beside those of another dimension.
    pub(crate) fn takes_dimension(&self, dim: u32) -> bool {
        let held = self
            .owed_state
            .as_ref()
            .map_or(self.manifest.dim, |it| it.0);
        let holds_some = self.holds_vectors || self.manifest.preexisting_vectors > 0;
        held == 0 || held == dim || !holds_some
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

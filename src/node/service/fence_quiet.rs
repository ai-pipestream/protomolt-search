//! The first write of a client to a log that took the shard over waits until the
//! control plane has heard that the log takes records again
//! (`WalWriter::hold_for_the_plane`). Later writes find no hold and wait for
//! nothing. Writes that come at once share one call to the plane.

use super::*;

impl NodeServiceImpl {
    /// Before a write that `brings`: when the shard's log is held for the plane,
    /// say no more that it is quiet, tell the plane, and lift the hold once the
    /// plane has answered. Refused, with nothing stored and a reason to try again,
    /// when the plane does not answer, and with the fence's refusal when the shard
    /// takes no such write now.
    pub(in crate::node) async fn plane_hears_of_writes(
        &self,
        brings: Brings,
    ) -> Result<(), Status> {
        if !matches!(brings, Brings::Part(_) | Brings::Other) || !self.log_is_held() {
            return Ok(());
        }
        // A write that the shard refuses anyway tells nobody: the refusal is the answer.
        self.check_fence_for(brings).map_err(nothing_stored)?;
        let plane = self.ingest_fence.borrow().plane.clone();
        let Some(plane) = plane else {
            // No plane holds a report of this log.
            self.change_log(WalWriter::release_for_the_plane);
            return Ok(());
        };
        let telling = plane.grants.telling(&plane.shard_id);
        let calls = telling.calls();
        let _one_call = telling.one.lock().await;
        // The shard can have stopped taking such writes while this one waited.
        self.check_fence_for(brings).map_err(nothing_stored)?;
        // Writes that waited while a call failed share its failure, and make no
        // call one after the other to a plane that answers nothing.
        let shared = telling.failed_since(calls);
        let failed = |error: String| {
            nothing_stored(Status::unavailable(format!(
                "the control plane did not hear that shard {:?} takes writes again after its \
                 takeover: {error}; nothing is stored. Try again",
                plane.shard_id
            )))
        };
        if let Some(error) = shared {
            return Err(failed(error));
        }
        let Some(number) = self.hold_number() else {
            return Ok(());
        };
        self.change_log(WalWriter::end_quiet);
        let told = plane.grants.tell(&plane.shard_id).await;
        telling.note(told.as_ref().err().cloned());
        let () = told.map_err(failed)?;
        // The answer lifts the hold that asked, not one set since.
        self.change_log(|wal| wal.plane_has_heard_of(number));
        match self.hold_number() {
            None => Ok(()),
            Some(_) => Err(failed(
                "the shard began to lead again while it asked".into(),
            )),
        }
    }

    /// What a client write does first, and no more: as a node lost after that.
    #[cfg(test)]
    pub(crate) async fn tell_before_a_write(&self) -> Result<(), Status> {
        self.plane_hears_of_writes(Brings::Other).await
    }

    /// For a test that runs no plane: as if the plane had heard of the writes.
    #[cfg(test)]
    pub(crate) fn stand_in_for_the_plane(&self) {
        self.change_log(WalWriter::plane_has_heard);
    }

    /// Whether a control plane names the writers of this shard: only then can it
    /// keep a quiet report of the log.
    pub(in crate::node) fn under_a_plane(&self) -> bool {
        self.ingest_fence.borrow().plane.is_some()
    }

    fn log_is_held(&self) -> bool {
        self.hold_number().is_some()
    }

    fn hold_number(&self) -> Option<u64> {
        let shard = crate::node::read_shard(&self.state);
        shard.wal.as_ref().and_then(WalWriter::hold_number)
    }

    fn change_log(&self, change: impl FnOnce(&mut WalWriter)) {
        if let Some(wal) = self.write_awaited().wal.as_mut() {
            change(wal);
        }
    }
}

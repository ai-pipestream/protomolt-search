//! The policy a coordinator serves, replaceable while it serves.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, RwLock};

use super::DenseExecutionPolicy;

/// The serving policy and the file it is persisted to. Clones of one
/// coordinator share the slot, so an install is seen by every request that
/// starts after it; a request in flight keeps the policy it read.
#[derive(Debug, Default)]
pub struct PolicySlot {
    current: RwLock<Option<Arc<DenseExecutionPolicy>>>,
    path: Option<PathBuf>,
    /// One optimize sweep at a time: two would measure each other's load.
    sweeping: AtomicBool,
    /// Serializes the write and the swap of one install.
    installing: Mutex<()>,
}

/// The single-flight claim of one optimize sweep, released on drop.
#[derive(Debug)]
pub struct SweepGuard<'a>(&'a AtomicBool);

impl Drop for SweepGuard<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl PolicySlot {
    pub fn new(policy: Option<DenseExecutionPolicy>, path: Option<PathBuf>) -> Self {
        Self {
            current: RwLock::new(policy.map(Arc::new)),
            path,
            ..Default::default()
        }
    }

    pub fn current(&self) -> Option<Arc<DenseExecutionPolicy>> {
        self.current
            .read()
            .expect("dense policy slot poisoned")
            .clone()
    }

    pub fn path(&self) -> Option<&Path> {
        self.path.as_deref()
    }

    /// Claim the slot's one sweep, or `None` while another runs.
    pub fn begin_sweep(&self) -> Option<SweepGuard<'_>> {
        self.sweeping
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
            .then_some(SweepGuard(&self.sweeping))
    }

    /// Persist `policy` to the slot's file (atomically; the previous file
    /// stays until the new one is complete), then serve it. Installs are
    /// serialized, so the file and the served policy always agree.
    pub fn install(&self, policy: DenseExecutionPolicy) -> Result<(), String> {
        let path = self.path.as_deref().ok_or(
            "this coordinator has no --dense-execution-policy path to install a policy to",
        )?;
        let _installing = self
            .installing
            .lock()
            .expect("dense policy install poisoned");
        policy.save(path)?;
        *self.current.write().expect("dense policy slot poisoned") = Some(Arc::new(policy));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::PolicySlot;

    #[test]
    fn one_sweep_holds_the_slot_until_it_ends() {
        let slot = PolicySlot::default();
        let first = slot.begin_sweep().expect("an idle slot admits a sweep");
        assert!(slot.begin_sweep().is_none(), "a second sweep is refused");
        drop(first);
        assert!(slot.begin_sweep().is_some(), "the slot is free again");
    }
}

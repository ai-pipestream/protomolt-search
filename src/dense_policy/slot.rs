//! The policy a coordinator serves, replaceable while it serves.

use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, RwLock};

use super::DenseExecutionPolicy;

/// The serving policy and the file it is persisted to. Clones of one
/// coordinator share the slot, so an install is seen by every request that
/// starts after it; `optimize_lock` guards single-flight `OptimizeDensePolicy`
/// sweeps across all clones, and `install_lock` serializes background disk
/// persistence with the in-memory `Arc` swap without blocking `current()`.
/// The slot also counts the `AUTO` requests that found its policy drifted,
/// apart from those any other slot's policy drifted under.
#[derive(Debug, Default)]
pub struct PolicySlot {
    current: RwLock<Option<Arc<DenseExecutionPolicy>>>,
    path: Option<PathBuf>,
    optimize_lock: tokio::sync::Mutex<()>,
    install_lock: tokio::sync::Mutex<()>,
    drifts: AtomicU64,
}

impl PolicySlot {
    pub fn new(policy: Option<DenseExecutionPolicy>, path: Option<PathBuf>) -> Self {
        Self {
            current: RwLock::new(policy.map(Arc::new)),
            path,
            optimize_lock: tokio::sync::Mutex::new(()),
            install_lock: tokio::sync::Mutex::new(()),
            drifts: AtomicU64::new(0),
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

    /// Count one `AUTO` request that found the policy served from this slot
    /// no longer describes the live fleet: on the process metric and on this
    /// slot, always together.
    pub(crate) fn record_drift(&self) {
        self.drifts.fetch_add(1, Ordering::Relaxed);
        crate::metrics::record_dense_policy_drift();
    }

    /// Drifts recorded on this slot.
    pub(crate) fn drifts(&self) -> u64 {
        self.drifts.load(Ordering::Relaxed)
    }

    /// Claim single-flight execution for an `OptimizeDensePolicy` sweep.
    pub fn try_lock_optimize(&self) -> Option<tokio::sync::MutexGuard<'_, ()>> {
        self.optimize_lock.try_lock().ok()
    }

    /// Persist `policy` to the slot's file on the blocking pool under an async
    /// install mutex, then swap the serving `Arc` under a short `RwLock` write
    /// guard so disk and memory stay ordered without blocking `AUTO` readers.
    /// The save and the swap run in a task of their own: a caller that goes
    /// away mid-install cannot leave the file ahead of the serving policy.
    pub async fn install(self: &Arc<Self>, policy: DenseExecutionPolicy) -> Result<(), String> {
        let path = self.path.clone().ok_or(
            "this coordinator has no --dense-execution-policy path to install a policy to",
        )?;
        let slot = Arc::clone(self);
        tokio::spawn(async move {
            let _install_guard = slot.install_lock.lock().await;
            let policy = Arc::new(policy);
            let to_save = Arc::clone(&policy);
            tokio::task::spawn_blocking(move || to_save.save(&path))
                .await
                .map_err(|error| format!("join dense execution policy save task: {error}"))??;
            *slot.current.write().expect("dense policy slot poisoned") = Some(policy);
            Ok(())
        })
        .await
        .map_err(|error| format!("join dense execution policy install task: {error}"))?
    }
}

#[cfg(test)]
mod tests {
    use std::future::Future;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::task::Poll;
    use std::time::Duration;

    use super::super::tests::{document, point};
    use super::{DenseExecutionPolicy, PolicySlot};

    #[tokio::test]
    async fn an_install_whose_caller_went_away_still_serves_what_it_saved() {
        let dir = std::env::temp_dir().join(format!("dense-slot-drop-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("policy.binpb");
        let slot = Arc::new(PolicySlot::new(None, Some(path.clone())));
        let policy =
            DenseExecutionPolicy::from_document(document(vec![point(10, 40, 990_000)])).unwrap();
        let fingerprint = policy.fingerprint().to_string();

        // Start the install, then drop the caller before it finishes.
        let mut install = Box::pin(slot.install(policy));
        let first = std::future::poll_fn(|cx| Poll::Ready(install.as_mut().poll(cx))).await;
        assert!(first.is_pending());
        drop(install);

        tokio::time::timeout(Duration::from_secs(30), async {
            while slot.current().is_none() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("the abandoned install never swapped the serving policy");
        assert_eq!(slot.current().unwrap().fingerprint(), fingerprint);
        assert_eq!(
            DenseExecutionPolicy::load(&path).unwrap().fingerprint(),
            fingerprint
        );
        std::fs::remove_dir_all(dir).unwrap();
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn concurrent_slot_installs_keep_serving_and_persisted_fingerprints_identical() {
        let dir = std::env::temp_dir().join(format!("dense-slot-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let path = dir.join("policy.binpb");
        let slot = Arc::new(PolicySlot::new(None, Some(path.clone())));
        let running = Arc::new(AtomicBool::new(true));
        let reader_slot = Arc::clone(&slot);
        let reader_flag = Arc::clone(&running);
        let reader = tokio::spawn(async move {
            while reader_flag.load(Ordering::Relaxed) {
                if let Some(p) = reader_slot.current() {
                    assert!(!p.fingerprint().is_empty());
                }
                tokio::task::yield_now().await;
            }
        });
        let mut writers = Vec::with_capacity(32);
        for idx in 0..32u32 {
            let slot = Arc::clone(&slot);
            writers.push(tokio::spawn(async move {
                let mut doc = document(vec![point(10, 20 + idx, 990_000)]);
                doc.policy_id = format!("slot-{idx}");
                let policy = DenseExecutionPolicy::from_document(doc).unwrap();
                slot.install(policy).await.unwrap();
            }));
        }
        for task in writers {
            task.await.unwrap();
        }
        running.store(false, Ordering::Relaxed);
        reader.await.unwrap();
        let serving = slot.current().unwrap();
        let reloaded = DenseExecutionPolicy::load(&path).unwrap();
        assert_eq!(serving.fingerprint(), reloaded.fingerprint());
        assert_eq!(serving.document(), reloaded.document());
        std::fs::remove_dir_all(dir).unwrap();
    }
}

//! The points at which a test can hold an agent.

use super::{Hook, NodeAgent, TestPoint};

impl NodeAgent {
    /// Await the test hook installed before an image is laid in, if any.
    pub(super) async fn before_install(&self) {
        let hook = self.inner.before_install.lock().expect("hook lock").clone();
        if let Some(hook) = hook {
            hook().await;
        }
    }

    pub(super) fn set_before_install(&self, hook: Option<Hook>) {
        *self.inner.before_install.lock().expect("hook lock") = hook;
    }

    /// Await, once, the test hook set at `point`, if any.
    pub(super) async fn at_point(&self, point: TestPoint) {
        let hook = self
            .inner
            .at_points
            .lock()
            .expect("hook lock")
            .remove(&point);
        if let Some(hook) = hook {
            hook().await;
        }
    }

    pub(super) fn set_at_point(&self, point: TestPoint, hook: Hook) {
        self.inner
            .at_points
            .lock()
            .expect("hook lock")
            .insert(point, hook);
    }
}

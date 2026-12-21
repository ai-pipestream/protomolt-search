//! The membership loops: registration, lease renewal, shard reports, and
//! the worker, each until shutdown.

use std::future::Future;
use std::time::Duration;

use tokio::sync::watch;

use super::NodeAgent;

/// The shortest wait between renewals: what a lease that states no
/// length is renewed on, so the loop never spins.
const MIN_RENEW_MS: u64 = 200;

/// How long after one renewal is sent the next one is: a third of the
/// granted lease, which leaves two more attempts before the plane's
/// deadline. The length is the plane's own statement of it; the lease's
/// expiry is a reading of the plane's clock and is never compared with
/// this host's.
pub(super) fn renew_interval(lease_ms: u64) -> Duration {
    Duration::from_millis((lease_ms / 3).max(MIN_RENEW_MS))
}

impl NodeAgent {
    /// Start the membership loops: register (retrying until the plane
    /// answers), renew a third of the granted lease after each renewal,
    /// report on the timer and after every flush, and run the worker
    /// every reconcile interval. Each loop ends when `shutdown` turns
    /// true.
    pub fn start(&self, shutdown: watch::Receiver<bool>) -> Vec<tokio::task::JoinHandle<()>> {
        let agent = self.clone();
        vec![tokio::spawn(async move { agent.run(shutdown).await })]
    }

    async fn run(self, mut shutdown: watch::Receiver<bool>) {
        // Registration first; the other loops wait for it.
        if !self.register_until_answered(&mut shutdown).await {
            return;
        }
        let node_id = &self.inner.config.node_id;
        if let Err(error) = self.open_placed().await {
            eprintln!("node {node_id:?}: {error}");
        }
        if let Err(error) = self.report_all().await {
            eprintln!("node {node_id:?}: report: {error}");
        }
        let report_every = Duration::from_millis(self.inner.config.report_ms.max(100));
        let reconcile_every = Duration::from_millis(self.inner.config.reconcile_ms.max(100));
        let lease_loop = self.spawn_lease_loop(shutdown.clone());
        let report_loop = self.spawn_report_loop(report_every, shutdown.clone());
        let worker_loop = self.spawn_worker_loop(reconcile_every, shutdown);
        let _ = tokio::join!(lease_loop, report_loop, worker_loop);
        self.stop();
    }

    /// Register, retrying every second; `false` when shutdown came first.
    async fn register_until_answered(&self, shutdown: &mut watch::Receiver<bool>) -> bool {
        let config = &self.inner.config;
        loop {
            if *shutdown.borrow() {
                return false;
            }
            match self.register().await {
                Ok(lease) => {
                    eprintln!(
                        "node {:?}: registered at {} (lease {} ms)",
                        config.node_id, config.node_addr, lease.lease_ms
                    );
                    return true;
                }
                Err(error) => {
                    eprintln!("node {:?}: {error}; retrying", config.node_id);
                    tokio::select! {
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
                        _ = shutdown.changed() => return false,
                    }
                }
            }
        }
    }

    fn spawn_lease_loop(&self, shutdown: watch::Receiver<bool>) -> tokio::task::JoinHandle<()> {
        let agent = self.clone();
        tokio::spawn(async move { agent.renew_until(shutdown).await })
    }

    /// Renew until shutdown. Each wait is taken from the lease held at
    /// that moment, so a plane that starts granting another length is
    /// renewed on that length from the next round, and it runs from when
    /// the previous renewal was sent, so a slow answer does not stretch
    /// the gap.
    async fn renew_until(self, mut shutdown: watch::Receiver<bool>) {
        let mut sent = tokio::time::Instant::now();
        loop {
            let lease_ms = self.lease().map_or(0, |lease| lease.lease_ms);
            tokio::select! {
                _ = shutdown.changed() => return,
                _ = tokio::time::sleep_until(sent + renew_interval(lease_ms)) => {}
            }
            sent = tokio::time::Instant::now();
            if let Err(error) = self.renew().await {
                eprintln!("node {:?}: {error}", self.inner.config.node_id);
            }
        }
    }

    fn spawn_report_loop(
        &self,
        every: Duration,
        shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let agent = self.clone();
        let notify = self.flush_notify();
        tokio::spawn(every_tick(every, shutdown, Some(notify), move || {
            let agent = agent.clone();
            async move {
                if let Err(error) = agent.report_all().await {
                    eprintln!("node {:?}: report: {error}", agent.inner.config.node_id);
                }
            }
        }))
    }

    fn spawn_worker_loop(
        &self,
        every: Duration,
        shutdown: watch::Receiver<bool>,
    ) -> tokio::task::JoinHandle<()> {
        let agent = self.clone();
        tokio::spawn(every_tick(every, shutdown, None, move || {
            let agent = agent.clone();
            async move {
                if let Err(error) = agent.run_once().await {
                    eprintln!("node {:?}: worker: {error}", agent.inner.config.node_id);
                }
            }
        }))
    }
}

/// Run `tick` on every interval tick after the first (and on every
/// `wake` notification, when given) until `shutdown` changes.
async fn every_tick<F, Fut>(
    every: Duration,
    mut shutdown: watch::Receiver<bool>,
    wake: Option<std::sync::Arc<tokio::sync::Notify>>,
    mut tick: F,
) where
    F: FnMut() -> Fut,
    Fut: Future<Output = ()>,
{
    let mut interval = tokio::time::interval(every);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    interval.tick().await;
    loop {
        match &wake {
            Some(notify) => tokio::select! {
                _ = shutdown.changed() => return,
                _ = interval.tick() => {}
                _ = notify.notified() => {}
            },
            None => tokio::select! {
                _ = shutdown.changed() => return,
                _ = interval.tick() => {}
            },
        }
        tick().await;
    }
}

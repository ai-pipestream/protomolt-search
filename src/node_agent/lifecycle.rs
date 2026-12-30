//! The membership loops: registration, lease renewal, shard reports, and
//! the worker, each until shutdown.

use std::future::Future;
use std::time::Duration;

use tokio::sync::watch;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::NodeAgent;

/// The shortest wait between renewals, so no granted length spins the
/// loop.
const MIN_RENEW_MS: u64 = 200;

/// The longest wait after a renewal that failed, as after a registration.
const TRIED_AGAIN: Duration = Duration::from_secs(1);

/// How long after the request that granted a lease was sent the next
/// renewal is: a third of the granted length, which puts two attempts
/// inside the lease. The length is the plane's own statement of it; the
/// lease's expiry is a reading of the plane's clock and is never
/// compared with this host's.
pub(super) fn renew_interval(lease_ms: u64) -> Duration {
    Duration::from_millis((lease_ms / 3).max(MIN_RENEW_MS))
}

impl NodeAgent {
    /// Open the placed shards, and register meanwhile (retrying until the
    /// plane grants a lease). From then on renew it, a third of the granted
    /// lease after the request that granted it. After both, start the other
    /// membership loops: report on the timer and after every flush, and run the
    /// worker every reconcile interval. Each loop ends when `shutdown` turns true.
    ///
    /// What concerns every placed shard fails here, before one opens: a data
    /// directory in the layout from before collection roots, or one that
    /// cannot be created or read. A shard that does not open leaves the others
    /// serving, also while the plane is away, and the first report names it.
    pub fn start(&self, shutdown: watch::Receiver<bool>) -> Result<Vec<JoinHandle<()>>, String> {
        let shard_ids = self.placed_names()?;
        let agent = self.clone();
        let run = async move {
            let opening = tokio::spawn(agent.clone().open_at_start(shard_ids));
            agent.run(opening, shutdown).await;
            agent.stop();
        };
        Ok(vec![tokio::spawn(run)])
    }

    async fn open_at_start(self, shard_ids: Vec<String>) {
        let opened = self.open_each(shard_ids).await;
        let template = &self.inner.config.template;
        if template.vector_mmap && !opened.is_empty() {
            eprintln!("{}", template.scan_memory.startup_report());
        }
    }

    async fn run(&self, opening: JoinHandle<()>, mut shutdown: watch::Receiver<bool>) {
        let granted = self.register_until_granted(&mut shutdown).await;
        // The shards take no more writes when the lease ends, so the renewals wait
        // for nothing. The other loops wait for both.
        let lease_loop =
            granted.map(|(sent, lease_ms)| self.spawn_lease_loop(sent, lease_ms, shutdown.clone()));
        opening.await.expect("the placed shards are opened");
        let Some(lease_loop) = lease_loop else {
            return;
        };
        if let Err(error) = self.first_report().await {
            eprintln!("node {:?}: report: {error}", self.inner.config.node_id);
        }
        let report_every = Duration::from_millis(self.inner.config.report_ms.max(100));
        let reconcile_every = Duration::from_millis(self.inner.config.reconcile_ms.max(100));
        let report_loop = self.spawn_report_loop(report_every, shutdown.clone());
        let lead_loop = self.spawn_lead_loop(reconcile_every, shutdown.clone());
        let worker_loop = self.spawn_worker_loop(reconcile_every, shutdown);
        let _ = tokio::join!(lease_loop, report_loop, lead_loop, worker_loop);
    }

    /// End what splits and moves left when the node stopped, and report every
    /// served shard after it: a source that its children have replaced is none
    /// of them any more.
    pub(super) async fn first_report(&self) -> Result<usize, String> {
        let served = self.shard_ids();
        let plan = self.plan().await?;
        let splits = self.settle_splits(&plan).await;
        let moves = self.settle_moves(&plan).await;
        let reported = self.report_all_with(&served, &plan).await;
        splits.and(moves).and(reported)
    }

    /// Register, retrying every second until the plane grants a lease.
    /// Returns when the granted registration was sent, which is where
    /// the lease's first renewal is timed from, and the granted length;
    /// `None` when shutdown came first.
    async fn register_until_granted(
        &self,
        shutdown: &mut watch::Receiver<bool>,
    ) -> Option<(Instant, u64)> {
        let config = &self.inner.config;
        loop {
            if *shutdown.borrow() {
                return None;
            }
            let sent = Instant::now();
            match self.register().await {
                Ok(lease) => {
                    eprintln!(
                        "node {:?}: registered at {} (lease {} ms)",
                        config.node_id, config.node_addr, lease.lease_ms
                    );
                    return Some((sent, lease.lease_ms));
                }
                Err(error) => {
                    eprintln!("node {:?}: {error}; retrying", config.node_id);
                    tokio::select! {
                        _ = tokio::time::sleep(TRIED_AGAIN) => {}
                        _ = shutdown.changed() => return None,
                    }
                }
            }
        }
    }

    fn spawn_lease_loop(
        &self,
        sent: Instant,
        lease_ms: u64,
        shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
        let agent = self.clone();
        tokio::spawn(async move { agent.renew_until(sent, lease_ms, shutdown).await })
    }

    /// Renew until shutdown, starting from a lease of `lease_ms` granted
    /// to the registration sent at `sent`. The first wait runs from that
    /// registration, so a slow answer comes out of it. Each later wait
    /// runs from when the previous renewal was sent, so a slow answer
    /// does not stretch the gap, on the length that renewal was granted,
    /// so a plane that starts granting another length is renewed on it
    /// from the next round. A renewal that fails is tried again after
    /// [`TRIED_AGAIN`], because the shards take no more writes when the lease
    /// ends. Shutdown is looked at first, so a renewal that is already due is
    /// not sent by a node that is stopping.
    async fn renew_until(
        self,
        mut sent: Instant,
        mut lease_ms: u64,
        mut shutdown: watch::Receiver<bool>,
    ) {
        let mut wait = renew_interval(lease_ms);
        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => return,
                _ = tokio::time::sleep_until(sent + wait) => {}
            }
            sent = Instant::now();
            match self.renew().await {
                Ok(lease) => {
                    lease_ms = lease.lease_ms;
                    wait = renew_interval(lease_ms);
                }
                Err(error) => {
                    eprintln!("node {:?}: {error}", self.inner.config.node_id);
                    wait = renew_interval(lease_ms).min(TRIED_AGAIN);
                }
            }
        }
    }

    fn spawn_report_loop(
        &self,
        every: Duration,
        shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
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

    /// [`NodeAgent::lead_once`] on every tick: a promoted copy takes writes
    /// while the worker still waits for another node.
    fn spawn_lead_loop(&self, every: Duration, shutdown: watch::Receiver<bool>) -> JoinHandle<()> {
        let agent = self.clone();
        tokio::spawn(every_tick(every, shutdown, None, move || {
            let agent = agent.clone();
            async move {
                if let Err(error) = agent.lead_once().await {
                    eprintln!("node {:?}: lead: {error}", agent.inner.config.node_id);
                }
            }
        }))
    }

    fn spawn_worker_loop(
        &self,
        every: Duration,
        shutdown: watch::Receiver<bool>,
    ) -> JoinHandle<()> {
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

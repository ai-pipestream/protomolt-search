//! The membership loops: registration, lease renewal, shard reports, and
//! the worker, each until shutdown.

use std::future::Future;
use std::time::Duration;

use tokio::sync::watch;
use tokio::time::Instant;

use super::NodeAgent;

/// The shortest wait between renewals, so no granted length spins the
/// loop.
const MIN_RENEW_MS: u64 = 200;

/// How long after the request that granted a lease was sent the next
/// renewal is: a third of the granted length, which puts two attempts
/// inside the lease. The length is the plane's own statement of it; the
/// lease's expiry is a reading of the plane's clock and is never
/// compared with this host's.
pub(super) fn renew_interval(lease_ms: u64) -> Duration {
    Duration::from_millis((lease_ms / 3).max(MIN_RENEW_MS))
}

impl NodeAgent {
    /// Start the membership loops: register (retrying until the plane
    /// grants a lease), renew a third of the granted lease after the
    /// request that granted it, report on the timer and after every
    /// flush, and run the worker every reconcile interval. Each loop
    /// ends when `shutdown` turns true. A data directory in the layout
    /// from before collection roots fails here, before the agent
    /// registers ([`super::check_data_dir_layout`]).
    pub fn start(
        &self,
        shutdown: watch::Receiver<bool>,
    ) -> Result<Vec<tokio::task::JoinHandle<()>>, String> {
        super::check_data_dir_layout(&self.inner.config.data_dir)?;
        let agent = self.clone();
        Ok(vec![tokio::spawn(async move { agent.run(shutdown).await })])
    }

    async fn run(self, mut shutdown: watch::Receiver<bool>) {
        // Registration first; the other loops wait for it.
        let Some((sent, lease_ms)) = self.register_until_granted(&mut shutdown).await else {
            return;
        };
        let node_id = &self.inner.config.node_id;
        match self.open_placed().await {
            Ok(opened) if opened.is_empty() => {}
            Ok(_) => {
                let template = &self.inner.config.template;
                if template.vector_mmap {
                    eprintln!("{}", template.scan_memory.startup_report());
                }
            }
            Err(error) => eprintln!("node {node_id:?}: {error}"),
        }
        if let Err(error) = self.first_report().await {
            eprintln!("node {node_id:?}: report: {error}");
        }
        let report_every = Duration::from_millis(self.inner.config.report_ms.max(100));
        let reconcile_every = Duration::from_millis(self.inner.config.reconcile_ms.max(100));
        let lease_loop = self.spawn_lease_loop(sent, lease_ms, shutdown.clone());
        let report_loop = self.spawn_report_loop(report_every, shutdown.clone());
        let worker_loop = self.spawn_worker_loop(reconcile_every, shutdown);
        let _ = tokio::join!(lease_loop, report_loop, worker_loop);
        self.stop();
    }

    /// End what splits left when the node stopped, and report every served
    /// shard after it: a source that its children have replaced is none of
    /// them any more.
    async fn first_report(&self) -> Result<usize, String> {
        let served = self.shard_ids();
        let plan = self.plan().await?;
        let settled = self.settle_splits(&plan).await;
        let reported = self.report_all_with(&served, &plan).await;
        settled.and(reported)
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
                        _ = tokio::time::sleep(Duration::from_secs(1)) => {}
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
    ) -> tokio::task::JoinHandle<()> {
        let agent = self.clone();
        tokio::spawn(async move { agent.renew_until(sent, lease_ms, shutdown).await })
    }

    /// Renew until shutdown, starting from a lease of `lease_ms` granted
    /// to the registration sent at `sent`. The first wait runs from that
    /// registration, so the time the node took to start afterwards
    /// comes out of it and a slow start renews at once. Each later wait
    /// runs from when the previous renewal was sent, so a slow answer
    /// does not stretch the gap, on the length that renewal was granted,
    /// so a plane that starts granting another length is renewed on it
    /// from the next round. A renewal that fails keeps the last granted
    /// length. Shutdown is looked at first, so a renewal that is already
    /// due is not sent by a node that is stopping.
    async fn renew_until(
        self,
        mut sent: Instant,
        mut lease_ms: u64,
        mut shutdown: watch::Receiver<bool>,
    ) {
        loop {
            tokio::select! {
                biased;
                _ = shutdown.changed() => return,
                _ = tokio::time::sleep_until(sent + renew_interval(lease_ms)) => {}
            }
            sent = Instant::now();
            match self.renew().await {
                Ok(lease) => lease_ms = lease.lease_ms,
                Err(error) => eprintln!("node {:?}: {error}", self.inner.config.node_id),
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

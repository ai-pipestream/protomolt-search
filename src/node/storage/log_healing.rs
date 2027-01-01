//! A log that can't be written goes on by itself once the cause is gone.

use std::io;
use std::sync::Weak;
use std::time::Duration;

use crate::node::storage::TailSealer;
use crate::node::*;

/// Between two looks at a shard's log.
const LOOKS_EVERY: Duration = Duration::from_secs(1);

impl NodeServiceImpl {
    /// Have the shard's log go on after a failure, without a write that asks for it. The task
    /// ends with the shard.
    pub fn spawn_log_healing(&self) -> tokio::task::JoinHandle<()> {
        let sealer = Arc::downgrade(&self.sealer);
        tokio::spawn(async move {
            let mut looks = tokio::time::interval(LOOKS_EVERY);
            looks.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                looks.tick().await;
                let shard = Weak::clone(&sealer);
                let look = move || shard.upgrade().map(|shard| look_after(&shard));
                let looked = tokio::task::spawn_blocking(look).await;
                if matches!(looked, Ok(None)) {
                    return;
                }
            }
        })
    }
}

/// One look at the log of `shard`. A try that fails changes nothing, and health goes on
/// saying why the log takes no record. Blocking.
pub(in crate::node) fn look_after(shard: &TailSealer) {
    let trouble = || {
        let guard = read_shard(&shard.state);
        guard.wal.as_ref().and_then(WalWriter::cannot_log)
    };
    if trouble().is_some_and(|it| !it.is_lost) {
        let _ = go_on(&shard.state);
    }
    if trouble().is_some_and(|it| it.is_lost) {
        let _ = shard.hand_log_over();
    }
}

fn go_on(shard: &SharedShard) -> io::Result<()> {
    let (dir, anew) = {
        let mut guard = write_shard(shard);
        let Some(wal) = guard.wal.as_mut() else {
            return Ok(());
        };
        wal.catch_up()?;
        (wal.dir().to_path_buf(), wal.begin_anew()?)
    };
    // The disk's part goes without the shard's lock, so searches go on.
    wal::try_disk(&dir)?;
    let written = anew.map(wal::Anew::write).transpose()?;
    let mut guard = write_shard(shard);
    match guard.wal.as_mut() {
        Some(wal) if wal.dir() == dir => wal.go_on(written),
        _ => Ok(()),
    }
}

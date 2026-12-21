//! The panic policy of a serving process: a panic ends the process.
//!
//! A panic that unwinds ends one task and leaves the process serving. A
//! lock the panicking thread held for writing stays poisoned, so every
//! later request that takes it panics too, and a hard stop on a storage
//! path (a rollback that cannot finish, a log that cannot be trusted)
//! stops one request instead of the shard. The process keeps its listeners
//! and its lease meanwhile, so nothing restarts it.
//!
//! Under the policy the panic is reported and the process aborts before
//! any unwinding. No guard is dropped over half-written state, and the
//! supervisor sees a dead process to restart, which opens every shard from
//! what is durable.
//!
//! This is wiring for a binary's entry point. The library never installs
//! it: an embedding host and a test keep their own handling.

use std::io::Write as _;

/// What the process says, after the panic report, before it aborts.
pub(crate) const NOTICE: &str =
    "a panic ends the serving process: aborting so the supervisor restarts it";

/// End this process on its first panic, on whichever thread: the panic is
/// reported as it was before, then the process aborts without unwinding.
pub fn install() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        report(panic);
        // The abort does not wait on a standard error that is gone.
        let _ = writeln!(std::io::stderr(), "{NOTICE}");
        std::process::abort();
    }));
}

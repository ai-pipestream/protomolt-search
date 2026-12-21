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
//! what is durable. A `catch_unwind` on the panic's way never runs either:
//! a layer that would have contained the panic ends with the process.
//!
//! This is wiring for a binary's entry point. Nothing in the library
//! installs it, so an embedding host keeps its own handling.

use std::io::Write as _;

/// What the process says, after the panic report, before it aborts.
pub(crate) const NOTICE: &str =
    "a panic ends the serving process: aborting so the supervisor restarts it";

/// End this process on its first panic, on whichever thread: the hook in
/// place reports the panic, then the process aborts without unwinding.
pub fn install() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        report(panic);
        // A notice that cannot be written does not stop the abort.
        let _ = writeln!(std::io::stderr(), "{NOTICE}");
        std::process::abort();
    }));
}

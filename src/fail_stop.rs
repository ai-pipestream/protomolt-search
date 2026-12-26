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
//! One kind of panic is left to unwind: a panic inside the text analysis
//! library (`turbo-analysis`) at a point where the library catches it and
//! turns it into the error of the one document or query that caused it.
//! The library says so through `turbo_analysis::panic_is_contained`, asked
//! on the thread that panicked: its own workers count, a thread an
//! annotator starts for itself does not, and a panic there aborts. No
//! engine lock is held across those calls, so nothing is left poisoned and
//! the process keeps serving. Contained is not the same as failed: in a few
//! documented cases (provenance, a batch or spliced rerun that succeeds)
//! the library recovers and the request succeeds. The panic is still
//! reported on standard error, followed by [`CONTAINED`].
//!
//! This is wiring for a binary's entry point. Nothing in the library
//! installs it, so an embedding host keeps its own handling.

use std::io::Write as _;

/// What the process says, after the panic report, before it aborts.
pub(crate) const NOTICE: &str =
    "a panic ends the serving process: aborting so the supervisor restarts it";

/// What the process says, after the panic report, when the analysis
/// library contains the panic and the process goes on serving.
pub(crate) const CONTAINED: &str =
    "the analysis library contains this panic: the one document or query fails, the process keeps serving";

/// End this process on its first panic, on whichever thread: the hook in
/// place reports the panic, then the process aborts without unwinding.
/// A panic the analysis library contains is reported and left to it.
pub fn install() {
    let report = std::panic::take_hook();
    std::panic::set_hook(Box::new(move |panic| {
        report(panic);
        if turbo_analysis::panic_is_contained() {
            let _ = writeln!(std::io::stderr(), "{CONTAINED}");
            return;
        }
        // A notice that cannot be written does not stop the abort.
        let _ = writeln!(std::io::stderr(), "{NOTICE}");
        std::process::abort();
    }));
}

/// The environment variable that leads a build with the test-only
/// `panic-probe` feature to panic when it opens a shard.
#[cfg(feature = "panic-probe")]
pub const PANIC_PROBE_ENV: &str = "PIPESTREAM_PANIC_PROBE";

/// Panic, on the caller's thread, when [`PANIC_PROBE_ENV`] is set: the
/// panic tests/panic_policy.rs leads the serving binary to, at the point
/// in its start where a shard's open runs. The binary has no input that
/// panics it, as it should not; this is how the test reaches the policy.
#[cfg(feature = "panic-probe")]
pub fn panic_probe() {
    if std::env::var_os(PANIC_PROBE_ENV).is_some() {
        panic!("panic probe: {PANIC_PROBE_ENV} is set");
    }
}

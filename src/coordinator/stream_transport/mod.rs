//! Validated shard stream setup, signaling, and identity exchange.

use super::*;

mod copies;
mod failover;
mod fanout;
mod identities;
mod open;
#[cfg(test)]
pub(crate) mod open_hooks;
mod race;
mod reader;
mod signals;

pub(crate) use copies::{CopyRole, ShardCopies};
#[cfg(feature = "net")]
pub(crate) use fanout::ShardDeadline;
pub(crate) use fanout::{closed_after_summary, shard_failure, Inbound, StreamFanout};
pub(super) use open::check_open_mask;
pub(crate) use open::StreamOpen;

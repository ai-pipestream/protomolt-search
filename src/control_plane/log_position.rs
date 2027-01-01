//! How far each copy of a shard has read which log, and what two such positions
//! say about each other.

use serde::{Deserialize, Serialize};

use crate::pb::LogPosition;
use crate::wal::{EarlierLog, MadeFrom};

/// Whether a copy at `position` has every record that one at `other` has, as far as
/// the two positions tell.
#[cfg(feature = "net")]
pub(crate) fn has_all_of(position: &LogPosition, other: &LogPosition) -> bool {
    StoredLogPosition::from(position.clone()).has_all_of(&other.clone().into())
}

/// Whether the log at `one` went on from that of a copy at `other` before where that
/// copy stands ([`StoredLogPosition::went_on_before`]).
#[cfg(feature = "net")]
pub(crate) fn went_on_before(one: &LogPosition, other: &LogPosition) -> bool {
    let [one, other] = [one, other].map(|it| StoredLogPosition::from(it.clone()));
    one.went_on_before(&other)
}

/// Whether the log at `one` names the log of a copy at `other`
/// ([`StoredLogPosition::names_the_log_of`]).
#[cfg(feature = "net")]
pub(crate) fn names_the_log_of(one: &LogPosition, other: &LogPosition) -> bool {
    let other = StoredLogPosition::from(other.clone());
    StoredLogPosition::from(one.clone()).names_the_log_of(&other)
}

/// Whether the log at `position` names no record ([`StoredLogPosition::names_no_record`]).
#[cfg(feature = "net")]
pub(crate) fn names_no_record(position: &LogPosition) -> bool {
    StoredLogPosition::from(position.clone()).names_no_record()
}

/// Whether a copy at `one` has every record that one at `other` has, both read with the
/// earlier identities of `target`, the log of the primary: the comparison the plane makes
/// before it plans an image over a copy, and the node of that copy before the image goes
/// over it.
#[cfg(feature = "net")]
pub(crate) fn has_all_of_in_log(
    one: &LogPosition,
    other: &LogPosition,
    target: &LogPosition,
) -> bool {
    let [one, other, target] = [one, other, target].map(|it| StoredLogPosition::from(it.clone()));
    one.has_all_of_in_log(&other, &target)
}

/// Whether the rows of the two positions are of one shard: their logs are one, also over a
/// restart up to where the identity before it ended, a compaction made one from the
/// other, both are from a third, or one has every record of the other (as a log that
/// took the other in up to its end).
///
/// A position past the end of an identity that the other log names is not related: that
/// log went on from a restored copy of the identity at its end, and the records past it
/// are of a log that went another way.
#[cfg(feature = "net")]
pub(crate) fn are_of_one_shard(one: &LogPosition, other: &LogPosition) -> bool {
    let [one, other] = [one, other].map(|it| StoredLogPosition::from(it.clone()));
    let origin = |it: &StoredLogPosition| {
        let from = it.made_from.as_ref();
        from.map(|from| (from.log_id.clone(), from.wal_generation))
    };
    !one.log_id.is_empty()
        && !other.log_id.is_empty()
        && (one.same_clocks(&other)
            || one.has_all_of(&other)
            || other.has_all_of(&one)
            || one.compaction_of(&other).is_some()
            || other.compaction_of(&one).is_some()
            || origin(&one).is_some_and(|from| Some(from) == origin(&other)))
}

/// A WAL position: comparable only within one log, named by its random
/// identity, with the log that a compaction made that one from, and the other
/// logs it has taken in.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(super) struct StoredLogPosition {
    pub(super) log_id: String,
    pub(super) wal_generation: u64,
    pub(super) clock: u64,
    /// The log that a compaction made this one from.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) made_from: Option<MadeFrom>,
    /// The identities the log wrote under before its restarts, with the last
    /// clock of each: up to there a position in one is the same place in this
    /// log.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) earlier: Vec<EarlierLog>,
    /// The other logs that a copy in a log of its own has every record of, each
    /// up to its end: the one it followed before it took over, and those an
    /// image or a compaction named.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub(super) took_in: Vec<EarlierLog>,
    /// The clock of this log since which it holds no record that changes what the
    /// shard serves, at a place where it took other logs in, as its node showed it.
    /// `None` when that was not shown.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(super) quiet_since: Option<u64>,
}

impl StoredLogPosition {
    /// Whether the two positions number the same log.
    pub(super) fn same_log(&self, other: &Self) -> bool {
        self.log_id == other.log_id && self.wal_generation == other.wal_generation
    }

    /// The compaction that made the log of this position from the one of
    /// `other`, if one did.
    ///
    /// The log before can be named by an identity it wrote under before a
    /// restart, at or before the end of that one.
    pub(super) fn compaction_of(&self, other: &Self) -> Option<&MadeFrom> {
        let from = self.made_from.as_ref()?;
        let before = |it: &EarlierLog| it.log_id == other.log_id && other.clock <= it.end_clock;
        let named = from.log_id == other.log_id || from.earlier.iter().any(before);
        (named && from.wal_generation == other.wal_generation).then_some(from)
    }

    /// Whether compactions made the logs of both positions from one, and this
    /// one had every record then that the other one had.
    fn made_from_as_much_as(&self, other: &Self) -> bool {
        let (Some(from), Some(others)) = (&self.made_from, &other.made_from) else {
            return false;
        };
        let names = |one: &MadeFrom, other: &MadeFrom| {
            let before =
                |it: &EarlierLog| it.log_id == other.log_id && other.end_clock <= it.end_clock;
            one.log_id == other.log_id || one.earlier.iter().any(before)
        };
        from.wal_generation == others.wal_generation
            && (names(from, others) || names(others, from))
            && from.end_clock >= others.end_clock
    }

    /// Whether fewer rows here can hold as much as more of them at `other`: a
    /// compaction drops the rows deleted before it. In one log the two have the
    /// same rows up to the lower clock, however that log was made.
    pub(super) fn can_have_fewer_rows(&self, other: &Self) -> bool {
        !self.same_clocks(other)
            && (self.compaction_of(other).is_some()
                || self.made_from_as_much_as(other)
                || self.took_in_all_of(other))
    }

    /// Each log that a copy here has every record of, up to where: the one it is
    /// in, that one under an identity before a restart, and while nothing came
    /// since, the one a compaction made it from.
    fn stands(&self) -> Vec<EarlierLog> {
        let at = |log_id: &str, end_clock| EarlierLog {
            log_id: log_id.to_string(),
            end_clock,
        };
        let mut logs = vec![at(&self.log_id, self.clock)];
        let before = self.earlier.iter().filter(|it| self.clock <= it.end_clock);
        logs.extend(before.map(|it| at(&it.log_id, self.clock)));
        if let Some(from) = self
            .made_from
            .as_ref()
            .filter(|from| self.clock <= from.clock)
        {
            logs.push(at(&from.log_id, from.end_clock));
            let before = from
                .earlier
                .iter()
                .filter(|it| from.end_clock <= it.end_clock);
            logs.extend(before.map(|it| at(&it.log_id, from.end_clock)));
        }
        logs
    }

    /// Whether the log of this position has taken in every record that a copy at
    /// `other` has: `other` stands in a log that this one names, not past where
    /// it took that one in.
    pub(super) fn took_in_all_of(&self, other: &Self) -> bool {
        let has = |log: &EarlierLog| {
            let mut logs = self.took_in.iter();
            logs.any(|it| it.log_id == log.log_id && log.end_clock <= it.end_clock)
        };
        other.stands().iter().any(has)
    }

    /// Forget the logs this one has taken in that none of `others` stands in. A
    /// primary names them all again with each report.
    pub(super) fn keep_logs_of<'a>(&mut self, others: impl Iterator<Item = &'a Self>) {
        let logs: std::collections::BTreeSet<String> = others
            .flat_map(Self::stands)
            .map(|log| log.log_id)
            .collect();
        self.took_in.retain(|log| logs.contains(&log.log_id));
    }

    /// Whether the two positions number one log: the same identity, or one of
    /// them in an identity that the other's log wrote under before a restart,
    /// at or before the end of it.
    pub(super) fn same_clocks(&self, other: &Self) -> bool {
        let goes_on = |new: &Self, old: &Self| {
            let mut names = new.earlier.iter();
            new.wal_generation == old.wal_generation
                && names.any(|it| it.log_id == old.log_id && old.clock <= it.end_clock)
        };
        self.same_log(other) || goes_on(self, other) || goes_on(other, self)
    }

    /// Whether a copy at `other` can't read on in this log: it stands in none of this
    /// log's identities, or past the end of one, so nothing that this log takes reaches
    /// it. When `other` names this log instead, this position was stated before the log
    /// went on, and says nothing of where the copy stands now.
    pub(super) fn has_left_behind(&self, other: &Self) -> bool {
        !self.same_clocks(other) && !other.names_the_log_of(self)
    }

    /// Whether this log ends before where a copy at `other` stands: the two are one log and
    /// the copy is further in it, or the copy's log went on from this one.
    pub(super) fn ends_before(&self, other: &Self) -> bool {
        match self.same_clocks(other) {
            true => self.clock < other.clock,
            false => other.names_the_log_of(self),
        }
    }

    /// The same position, with the earlier identities of `log`, which is in
    /// the same log: a copy that follows a primary stands in its log, and has
    /// its lineage.
    pub(super) fn with_lineage_of(&self, log: &Self) -> Self {
        let lineage = self.same_log(log) && self.earlier.is_empty();
        Self {
            earlier: if lineage {
                log.earlier.clone()
            } else {
                self.earlier.clone()
            },
            ..self.clone()
        }
    }

    /// [`Self::has_all_of`] with the earlier identities of `target` on both sides: a copy
    /// in the log of `target` stands in that log's earlier identities too.
    pub(super) fn has_all_of_in_log(&self, other: &Self, target: &Self) -> bool {
        (self.with_lineage_of(target)).has_all_of(&other.with_lineage_of(target))
    }

    /// Whether this log went on from the log of a copy at `other` before where that
    /// copy stands: it names that log (as an identity before a restart, the log a
    /// compaction made it from, or one it took in) with an end before `other`'s
    /// clock. The copy then has records past that end, which this log lacks.
    pub(super) fn went_on_before(&self, other: &Self) -> bool {
        let end = |log_id: &str, end_clock: u64| log_id == other.log_id && end_clock < other.clock;
        let from = self.made_from.iter();
        let made_from = from.clone().any(|it| end(&it.log_id, it.end_clock));
        let before_it = from.flat_map(|it| it.earlier.iter());
        made_from
            || (self.earlier.iter().chain(before_it)).any(|it| end(&it.log_id, it.end_clock))
            || self.took_in.iter().any(|it| end(&it.log_id, it.end_clock))
    }

    /// The record up to which this log is the one of a copy at `other` that stands past it,
    /// as after the files of a primary were put back from older ones: the log went on from
    /// there under another name, with the same clock.
    pub(super) fn parted_from(&self, other: &Self) -> Option<u64> {
        let is_before = |it: &&EarlierLog| it.log_id == other.log_id && it.end_clock < other.clock;
        let named = self.earlier.iter().find(is_before)?;
        (self.wal_generation == other.wal_generation).then_some(named.end_clock)
    }

    /// Whether this log names the log of a copy at `other`: it is that log, or names
    /// it as an identity before a restart, the log a compaction made it from (or one
    /// of that one's identities), or one it took in. Each of those a log goes on
    /// from keeps the name, until a list drops it at its length
    /// ([`crate::wal::EARLIER_LOGS`], [`crate::wal::REMEMBERED`]); a log restored from
    /// an image older than the copy's log never had it.
    pub(super) fn names_the_log_of(&self, other: &Self) -> bool {
        let is = |log_id: &str| log_id == other.log_id;
        let from = self.made_from.iter();
        is(&self.log_id)
            || from.clone().any(|it| is(&it.log_id))
            || (self
                .earlier
                .iter()
                .chain(from.flat_map(|it| it.earlier.iter())))
            .any(|it| is(&it.log_id))
            || self.took_in.iter().any(|it| is(&it.log_id))
    }

    /// Whether the log of a copy here names no record: none in it, no compaction
    /// made it and it took in no other. A restart goes on with the clock of the
    /// identity before it, so a clock of zero is none in those too. Its files can
    /// still hold rows (from an older version, or with a lost state file), so this
    /// alone does not make a copy empty: the caller asks for its rows too.
    pub(super) fn names_no_record(&self) -> bool {
        self.clock == 0 && self.made_from.is_none() && self.took_in.is_empty()
    }

    /// Whether a copy here has every record that one at `other` has. Two logs
    /// compare only over a restart of one of them, a compaction that made the
    /// one from the other, or two that made them from one log.
    pub(super) fn has_all_of(&self, other: &Self) -> bool {
        if self.same_clocks(other) {
            return self.clock >= other.clock;
        }
        // This copy has read the log before to its end, and the compacted one
        // has taken nothing since.
        let was_complete =
            |from: &MadeFrom| self.clock >= from.end_clock && other.clock <= from.clock;
        // This copy is in the compacted log, and has read there what came from
        // the log before, which the other one is still in.
        let took_over = |from: &MadeFrom| self.clock >= from.clock && other.clock <= from.end_clock;
        // This copy has read what came from the log that both were made from, and
        // the other one has taken nothing since.
        let is_past = |from: &MadeFrom| self.clock >= from.clock;
        let is_unchanged = |from: &MadeFrom| other.clock <= from.clock;
        other.compaction_of(self).is_some_and(was_complete)
            || self.compaction_of(other).is_some_and(took_over)
            || (self.made_from_as_much_as(other)
                && self.made_from.as_ref().is_some_and(is_past)
                && other.made_from.as_ref().is_some_and(is_unchanged))
            || self.took_in_all_of(other)
    }
}

impl From<LogPosition> for StoredLogPosition {
    fn from(position: LogPosition) -> Self {
        Self {
            log_id: position.log_id,
            wal_generation: position.wal_generation,
            clock: position.clock,
            made_from: position.made_from.and_then(MadeFrom::stated),
            earlier: (position.earlier.into_iter())
                .map(|it| EarlierLog {
                    log_id: it.log_id,
                    end_clock: it.end_clock,
                })
                .collect(),
            took_in: position.took_in.into_iter().map(Into::into).collect(),
            quiet_since: position.quiet_since,
        }
    }
}

impl From<StoredLogPosition> for LogPosition {
    fn from(position: StoredLogPosition) -> Self {
        Self {
            log_id: position.log_id,
            wal_generation: position.wal_generation,
            clock: position.clock,
            made_from: position.made_from.map(Into::into),
            earlier: (position.earlier.into_iter())
                .map(|it| crate::pb::LogEnd {
                    log_id: it.log_id,
                    end_clock: it.end_clock,
                })
                .collect(),
            took_in: position.took_in.into_iter().map(Into::into).collect(),
            quiet_since: position.quiet_since,
        }
    }
}

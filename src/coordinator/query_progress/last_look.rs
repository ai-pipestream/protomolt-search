//! What the last queries heard of the shards' versions, and when the next one may
//! search at those versions before it has asked again.

use std::sync::Mutex;

use super::super::dense_execution::BackendsAtPin;
use super::*;

/// How many queries it takes to earn a search that may turn out to be for nothing. So of
/// what the shards do, one part in this many is lost to dropped searches at the most.
const QUERIES_A_DROPPED_SEARCH: u32 = 64;

/// How many such searches can be saved up. A single write drops all that are under way.
const MOST_SAVED: u32 = 16;

/// The copy that was read of each shard, and the version it told.
pub(super) type Versions = Vec<(String, StatsClaim)>;

/// The versions every shard told when a query last asked, for a fleet of which each
/// shard answered.
#[derive(Clone, Default)]
pub(super) struct Look {
    pub(super) versions: Versions,
    /// What the shards said of their vector backends there, when a query asked.
    pub(super) backends: Option<Arc<BackendsAtPin>>,
}

struct Looks {
    last: Look,
    /// Whether that look told what the one before it did.
    agreed: bool,
    /// What the queries earned, in parts of a search.
    saved: u32,
}

/// Shared by every request of one coordinator.
pub(in crate::coordinator) struct LastLooks(Mutex<Looks>);

impl Default for LastLooks {
    fn default() -> Self {
        Self(Mutex::new(Looks {
            last: Look::default(),
            agreed: false,
            saved: MOST_SAVED * QUERIES_A_DROPPED_SEARCH,
        }))
    }
}

impl LastLooks {
    fn looks(&self) -> std::sync::MutexGuard<'_, Looks> {
        self.0.lock().expect("last looks poisoned")
    }

    /// The versions to search at, when the last two looks agree on them.
    pub(super) fn steady(&self) -> Option<Look> {
        let looks = self.looks();
        looks.agreed.then(|| looks.last.clone())
    }

    /// Note what a query heard. `None` when a shard did not answer for itself: nothing
    /// can be guessed of it until two more looks agree.
    pub(super) fn heard(&self, look: Option<Look>) {
        let mut looks = self.looks();
        looks.earn(1);
        let Some(mut look) = look else {
            looks.last = Look::default();
            looks.agreed = false;
            return;
        };
        looks.agreed = look.versions == looks.last.versions;
        if looks.agreed {
            // A query without a vector clause asks for no backends.
            look.backends = look.backends.or_else(|| looks.last.backends.take());
        }
        looks.last = look;
    }

    /// Whether a query may search before it has asked. It pays for the search, which is
    /// lost when the versions moved: on a busy fleet the shards had other work to do.
    pub(super) fn pay(&self) -> bool {
        let mut looks = self.looks();
        let left = looks.saved.checked_sub(QUERIES_A_DROPPED_SEARCH);
        looks.saved = left.unwrap_or(looks.saved);
        left.is_some()
    }

    /// Give back what a query paid for a search that counts.
    pub(super) fn pay_back(&self) {
        self.looks().earn(QUERIES_A_DROPPED_SEARCH);
    }
}

impl Looks {
    fn earn(&mut self, parts: u32) {
        self.saved = (self.saved + parts).min(MOST_SAVED * QUERIES_A_DROPPED_SEARCH);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn look(epoch: u64) -> Option<Look> {
        let claim = StatsClaim::from_wire(epoch, &[1; 32]).unwrap();
        Some(Look {
            versions: vec![("http://a".into(), claim)],
            backends: None,
        })
    }

    fn epoch(looks: &LastLooks) -> Option<u64> {
        looks.steady().map(|look| look.versions[0].1.epoch)
    }

    #[test]
    fn a_version_is_guessed_once_two_looks_agree_on_it() {
        let looks = LastLooks::default();
        assert_eq!(epoch(&looks), None);
        looks.heard(look(1));
        assert_eq!(epoch(&looks), None, "one look");
        looks.heard(look(1));
        assert_eq!(epoch(&looks), Some(1));
        looks.heard(look(2));
        assert_eq!(epoch(&looks), None, "it moved");
        looks.heard(look(2));
        assert_eq!(epoch(&looks), Some(2));
        looks.heard(None);
        looks.heard(look(2));
        assert_eq!(epoch(&looks), None, "a shard was away in between");
    }

    /// How many queries may search ahead now, one beside the other.
    fn paid(looks: &LastLooks) -> u32 {
        (0..).take_while(|_| looks.pay()).count() as u32
    }

    #[test]
    fn a_search_for_nothing_is_earned_by_other_queries() {
        let looks = LastLooks::default();
        assert_eq!(paid(&looks), MOST_SAVED, "one write drops them all");
        (1..QUERIES_A_DROPPED_SEARCH).for_each(|n| looks.heard(look(n.into())));
        assert_eq!(paid(&looks), 0, "one query is missing");
        looks.heard(None);
        assert_eq!(paid(&looks), 1);
    }

    #[test]
    fn a_search_that_counts_costs_nothing() {
        let looks = LastLooks::default();
        assert_eq!(paid(&looks), MOST_SAVED);
        looks.pay_back();
        for _ in 0..100 {
            assert!(looks.pay());
            looks.pay_back();
        }
        assert_eq!(paid(&looks), 1);
        (0..2 * MOST_SAVED).for_each(|_| looks.pay_back());
        assert_eq!(paid(&looks), MOST_SAVED, "no more is saved up");
    }
}

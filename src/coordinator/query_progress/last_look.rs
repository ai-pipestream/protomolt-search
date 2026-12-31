//! What the last queries heard of the shards' versions, and when the next one may
//! search at those versions before it has asked again.

use std::sync::Mutex;

use super::super::dense_execution::BackendsAtPin;
use super::*;

/// The most looks in a row that have to agree after guesses that failed.
const MOST_LOOKS: u32 = 64;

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
    /// How many looks in a row told what the one before them did.
    agreed: u32,
    /// How many have to, before a query searches at what they told.
    wanted: u32,
}

/// Shared by every request of one coordinator.
pub(in crate::coordinator) struct LastLooks(Mutex<Looks>);

impl Default for LastLooks {
    fn default() -> Self {
        Self(Mutex::new(Looks {
            last: Look::default(),
            agreed: 0,
            wanted: 1,
        }))
    }
}

impl LastLooks {
    fn looks(&self) -> std::sync::MutexGuard<'_, Looks> {
        self.0.lock().expect("last looks poisoned")
    }

    /// The versions to search at, when they held still for long enough.
    pub(super) fn steady(&self) -> Option<Look> {
        let looks = self.looks();
        (looks.agreed >= looks.wanted).then(|| looks.last.clone())
    }

    /// Note what a query heard. `None` when a shard did not answer for itself: nothing
    /// can be guessed of it, so the count starts anew.
    pub(super) fn heard(&self, look: Option<Look>) {
        let mut looks = self.looks();
        let Some(mut look) = look else {
            looks.last = Look::default();
            looks.agreed = 0;
            return;
        };
        if look.versions == looks.last.versions {
            looks.agreed = looks.agreed.saturating_add(1);
            // A query without a vector clause asks for no backends.
            look.backends = look.backends.or_else(|| looks.last.backends.take());
        } else {
            looks.agreed = 0;
        }
        looks.last = look;
    }

    /// Note whether the versions a query searched at were still those of the shards. A
    /// search dropped for nothing costs every shard more than the wait it was to save,
    /// so each miss doubles the looks that have to agree, and each hit halves them.
    pub(super) fn guessed(&self, right: bool) {
        let mut looks = self.looks();
        looks.wanted = match right {
            true => (looks.wanted / 2).max(1),
            false => (looks.wanted * 2).min(MOST_LOOKS),
        };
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

    #[test]
    fn each_miss_doubles_the_looks_that_have_to_agree() {
        let looks = LastLooks::default();
        let looks_until_steady = |version| {
            looks.heard(look(version));
            let mut agreed = 0;
            while epoch(&looks).is_none() {
                looks.heard(look(version));
                agreed += 1;
            }
            agreed
        };
        assert_eq!(looks_until_steady(1), 1);
        looks.guessed(false);
        looks.guessed(false);
        assert_eq!(looks_until_steady(2), 4);
        (0..9).for_each(|_| looks.guessed(false));
        assert_eq!(looks_until_steady(3), MOST_LOOKS);
        looks.guessed(true);
        assert_eq!(looks_until_steady(4), MOST_LOOKS / 2);
        (0..9).for_each(|_| looks.guessed(true));
        assert_eq!(looks_until_steady(5), 1);
    }
}

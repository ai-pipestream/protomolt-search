//! Which children's floors a relay's parent may have pruned against.

/// The highest floor a relay has seen in one scan, from a child or from
/// its parent, and the children whose floors raised it. The parent prunes
/// its other shards against a floor the relay sends up only when that
/// floor is above the parent's own, so the relay cannot answer without a
/// child whose floor raised this one.
pub(super) struct FloorsSeen {
    floor: f32,
    raised: Vec<bool>,
}

impl FloorsSeen {
    pub(super) fn new(children: usize) -> Self {
        Self {
            floor: f32::NEG_INFINITY,
            raised: vec![false; children],
        }
    }

    /// Note a floor `child` published, on its way up to the parent.
    pub(super) fn child_sent(&mut self, child: usize, floor: f32) {
        if floor > self.floor {
            self.floor = floor;
            self.raised[child] = true;
        }
    }

    /// Note a floor the parent sent down: its own is at least that high.
    pub(super) fn parent_sent(&mut self, floor: f32) {
        self.floor = self.floor.max(floor);
    }

    /// Whether a floor of `child` may have pruned rows elsewhere.
    pub(super) fn counted(&self, child: usize) -> bool {
        self.raised[child]
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_childs_floor_counts_only_when_it_is_above_every_floor_seen_before_it() {
        let mut floors = FloorsSeen::new(3);
        floors.child_sent(0, 0.4);
        floors.child_sent(1, 0.4);
        floors.child_sent(2, f32::NAN);
        assert!(floors.counted(0));
        assert!(!floors.counted(1), "an equal floor raises nothing");
        assert!(!floors.counted(2));
        floors.child_sent(1, 0.5);
        assert!(floors.counted(1));
    }

    #[test]
    fn a_childs_floor_at_or_under_the_parents_own_does_not_count() {
        let mut floors = FloorsSeen::new(2);
        floors.parent_sent(0.6);
        floors.child_sent(0, 0.6);
        floors.child_sent(1, 0.2);
        assert!(!floors.counted(0) && !floors.counted(1));
        floors.child_sent(1, 0.7);
        assert!(floors.counted(1), "above the parent's floor");
    }

    #[test]
    fn the_parent_sending_a_childs_floor_back_down_leaves_it_counted() {
        let mut floors = FloorsSeen::new(2);
        floors.child_sent(0, 0.3);
        floors.parent_sent(0.3);
        floors.parent_sent(f32::NAN);
        assert!(floors.counted(0));
        floors.child_sent(1, 0.3);
        assert!(!floors.counted(1));
    }
}

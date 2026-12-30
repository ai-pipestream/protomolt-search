//! What a node says to the plane can get lost, be long on its way, or come twice,
//! and so can the answer. The node only hears no answer.

use super::*;

/// What a node has said.
#[derive(Clone)]
pub(super) enum Said {
    Report(Box<ReportShardRequest>),
    /// The action and what the node has made of it.
    Done(Box<PlacementAction>, CompletePlacementActionRequest),
}

/// The way from the nodes to the plane.
pub(super) struct Wire {
    /// What is still on it.
    late: Vec<Said>,
    fates: Dice,
    /// Everything arrives at once from now on.
    pub(super) is_good: bool,
}

impl Wire {
    pub(super) fn new(seed: u64) -> Wire {
        Wire {
            late: Vec::new(),
            fates: Dice(seed),
            is_good: false,
        }
    }
}

impl Cluster {
    /// The plane's answer, if the node gets one.
    pub(super) fn say(&mut self, said: Said) -> Result<(), tonic::Status> {
        let no_answer = || Err(tonic::Status::unavailable("no answer"));
        let fate = match self.wire.is_good {
            true => usize::MAX,
            false => self.wire.fates.below(30),
        };
        match fate {
            0 => no_answer(),
            1 => self.hear(said).and_then(|()| no_answer()),
            2 | 3 => {
                self.wire.late.push(said);
                no_answer()
            }
            4 => {
                self.wire.late.push(said.clone());
                self.hear(said)
            }
            _ => self.hear(said),
        }
    }

    /// Whether the answer to a node gets lost.
    pub(super) fn is_unheard(&mut self) -> bool {
        !self.wire.is_good && self.wire.fates.one_in(20)
    }

    /// Something that was long on its way comes to the plane.
    pub(super) fn a_late_one_arrives(&mut self) {
        if self.wire.late.is_empty() || !self.wire.fates.one_in(4) {
            return;
        }
        let nth = self.wire.fates.below(self.wire.late.len());
        let late = self.wire.late.remove(nth);
        if let Err(error) = self.hear(late) {
            self.tally.overtaken += u64::from(error.code() == tonic::Code::Aborted);
        }
    }

    /// The plane goes over its record after each report and each completion, as the
    /// service does.
    fn hear(&mut self, said: Said) -> Result<(), tonic::Status> {
        let answer = match said {
            Said::Report(report) => self.plane.report(*report, self.now),
            Said::Done(action, request) => {
                let by = request.node_id.clone();
                let answer = self.plane.complete_action(request, self.now);
                answer.map(|()| self.check_the_move(&by, &action))
            }
        };
        self.plane.reconcile(false, self.now).unwrap();
        self.mend_new_primaries();
        answer
    }
}

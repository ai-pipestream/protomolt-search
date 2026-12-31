//! Ordered impact cursors and conservative per-field bounds.

use super::{block_max, frontier_max, idf, tf_norm, Bm25Params, FieldQuery, Phrase, PruneStats};

pub(super) struct Pair<'a> {
    pub order: usize,
    pub field: usize,
    pub scale: f64,
    /// The term's multiplier within a phrase group; `None` outside it.
    pub group_weight: Option<f64>,
    pub params: Bm25Params,
    pub avgdl: f64,
    pub cursor: crate::postings::ImpactCursor<'a>,
    pub block_max: f64,
    pub block: u32,
    pub l1_max: f64,
    pub l1_group: u32,
    pub term_max: f64,
}

/// `value` under a phrase group's multiplier. The multiplication order is
/// the exhaustive scorer's, and rounding is monotone, so a scaled bound
/// bounds every scaled contribution.
fn weighted(value: f64, group_weight: Option<f64>) -> f64 {
    group_weight.map_or(value, |weight| value * weight)
}

impl Pair<'_> {
    pub fn refresh(&mut self) {
        if self.cursor.block() == self.block {
            return;
        }
        self.block = self.cursor.block();
        self.block_max = weighted(
            block_max(&self.cursor, self.scale, self.params, self.avgdl),
            self.group_weight,
        );
        if self.cursor.l1_group() != self.l1_group {
            self.l1_group = self.cursor.l1_group();
            self.l1_max = weighted(
                frontier_max(
                    self.cursor.l1_frontier(),
                    self.scale,
                    self.params,
                    self.avgdl,
                ),
                self.group_weight,
            );
        }
    }

    pub fn contribution(&self, lengths: &[u32]) -> f64 {
        let contribution = self.scale
            * tf_norm(
                self.params,
                self.cursor.tf(),
                lengths[self.field],
                self.avgdl,
            );
        weighted(contribution, self.group_weight)
    }
}

/// Open a cursor per `(field, term)` pair the shard holds, a phrase group's
/// pairs last: bounds are summed in this order, and a document's score adds
/// its group's strongest term after everything else.
pub(super) fn open<'a>(
    fields: &[FieldQuery<'a>],
    phrase: Option<Phrase<'_>>,
    prune: &mut PruneStats,
) -> Option<Vec<Pair<'a>>> {
    if fields
        .iter()
        .any(|field| field.weight < 0.0 || field.weight.is_nan())
    {
        return None;
    }
    let mut pairs = Vec::new();
    let mut order = 0;
    for (field, query) in fields.iter().enumerate() {
        debug_assert_eq!(query.terms.len(), query.stats.dfs.len());
        let group = phrase.filter(|phrase| phrase.field == field);
        for (term, text) in query.terms.iter().enumerate() {
            let position = order;
            order += 1;
            if query.stats.dfs[term] == 0 || query.index.df(text) == 0 {
                continue;
            }
            let cursor = query.index.impacts(text)?;
            let avgdl = query.stats.avgdl();
            let scale = query.weight * idf(query.stats.doc_count, query.stats.dfs[term]);
            let group_weight = group.map(|group| group.weights[term]);
            let bound = |frontier| {
                weighted(
                    frontier_max(frontier, scale, query.params, avgdl),
                    group_weight,
                )
            };
            let l1_max = bound(cursor.l1_frontier());
            let term_max = bound(cursor.term_frontier());
            prune.blocks_total += u64::from(cursor.n_blocks());
            pairs.push(Pair {
                order: position,
                field,
                scale,
                group_weight,
                params: query.params,
                avgdl,
                block: cursor.block(),
                block_max: weighted(block_max(&cursor, scale, query.params, avgdl), group_weight),
                l1_group: cursor.l1_group(),
                l1_max,
                term_max,
                cursor,
            });
        }
    }
    pairs.sort_by_key(|pair| pair.group_weight.is_some());
    Some(pairs)
}

//! What sealed rows say about the analysis of their text fields.

use crate::postings::{Bm25Index, Bm25Reader};

/// The analysis of each text field of a store, or of several that agree.
///
/// A row can name no analyzer for its text, and then the backend's own one
/// cut it. That is another thing than a field that no row uses, although
/// the fingerprint is 0 for both.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub(crate) struct TextAnalysis {
    /// The fingerprint that the rows name for each field, 0 for none.
    fingerprints: Vec<u64>,
    /// Whether the field has text of which no row named the analyzer.
    unnamed: Vec<bool>,
}

impl TextAnalysis {
    pub(crate) fn of(store: &Bm25Reader) -> Self {
        let fields = 0..store.field_count();
        let fingerprints: Vec<u64> = fields.map(|f| store.analysis_fingerprint(f)).collect();
        let unnamed = fingerprints.iter().enumerate();
        let unnamed = unnamed.map(|(f, &named)| named == 0 && has_text(&store.field(f)));
        Self {
            unnamed: unnamed.collect(),
            fingerprints,
        }
    }

    /// The analysis that a declaration names. It has no text, so a field
    /// without a fingerprint counts as one that no row uses.
    pub(crate) fn declared(fingerprints: Vec<u64>) -> Self {
        Self {
            unnamed: vec![false; fingerprints.len()],
            fingerprints,
        }
    }

    /// Take what one more store says. A field that it does not use agrees
    /// with any analysis, and the first store that uses a field decides for
    /// the others. Returns `false`, and changes nothing, when the two do not
    /// agree on a field or have another number of them.
    pub(crate) fn admit(&mut self, other: &Self) -> bool {
        let fields = self.fingerprints.len();
        if fields != other.fingerprints.len() || !(0..fields).all(|f| self.agrees(other, f)) {
            return false;
        }
        for f in 0..fields {
            // They are the same, or one is 0.
            self.fingerprints[f] = self.fingerprints[f].max(other.fingerprints[f]);
            self.unnamed[f] |= other.unnamed[f];
        }
        true
    }

    fn agrees(&self, other: &Self, f: usize) -> bool {
        let of = |held: &Self| (held.fingerprints[f], held.unnamed[f]);
        let unused = (0, false);
        of(self) == of(other) || of(self) == unused || of(other) == unused
    }

    /// The fingerprint of each field, 0 where no row names one.
    pub(crate) fn fingerprints(&self) -> &[u64] {
        &self.fingerprints
    }

    /// Whether field `f` has text of which no row named the analyzer.
    pub(crate) fn leaves_unnamed(&self, f: usize) -> bool {
        self.unnamed.get(f).copied().unwrap_or(false)
    }
}

/// Whether any row has a term in `field`.
pub(crate) fn has_text(field: &impl Bm25Index) -> bool {
    field.total_doc_length() > 0
}

#[cfg(test)]
mod tests {
    use super::TextAnalysis;

    const UNUSED: (u64, bool) = (0, false);
    const UNNAMED: (u64, bool) = (0, true);

    fn analysis(fields: &[(u64, bool)]) -> TextAnalysis {
        let (fingerprints, unnamed) = fields.iter().copied().unzip();
        TextAnalysis {
            fingerprints,
            unnamed,
        }
    }

    #[test]
    fn a_field_that_one_side_does_not_use_takes_the_analysis_of_the_other() {
        for used in [(5, false), UNNAMED, UNUSED] {
            for sides in [[used, UNUSED], [UNUSED, used], [used, used]] {
                let [mut known, other] = sides.map(|field| analysis(&[(7, false), field]));
                assert!(known.admit(&other), "{sides:?}");
                assert_eq!(known, analysis(&[(7, false), used]), "{sides:?}");
            }
        }
    }

    #[test]
    fn two_analyses_of_a_field_do_not_agree() {
        for sides in [[(5, false), (6, false)], [(5, false), UNNAMED]] {
            for [first, second] in [sides, [sides[1], sides[0]]] {
                let [mut known, other] = [first, second].map(|field| analysis(&[UNUSED, field]));
                assert!(!known.admit(&other), "{sides:?}");
                assert_eq!(known, analysis(&[UNUSED, first]), "{sides:?}");
            }
        }
    }

    #[test]
    fn stores_with_another_number_of_fields_do_not_agree() {
        let two = analysis(&[(5, false), (7, false)]);
        for other in [&[(5, false)][..], &[(5, false), (7, false), UNUSED]] {
            let mut known = two.clone();
            assert!(!known.admit(&analysis(other)));
            assert_eq!(known, two);
        }
    }
}

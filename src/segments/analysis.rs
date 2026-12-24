//! What a segment says about the analysis of its text fields.

/// Add the fingerprints that one more segment names for its text fields to
/// the `known` ones. A field whose rows named no analysis, or that no row
/// used, is 0 and agrees with any other, as inside one store. Two segments
/// that name different ones do not agree: `known` stays as it was, and the
/// answer is `false`.
pub(crate) fn agree_on_analysis(known: &mut [u64], named: &[u64]) -> bool {
    let agree = |(known, named): (&u64, &u64)| known == named || *known == 0 || *named == 0;
    if known.len() != named.len() || !known.iter().zip(named).all(agree) {
        return false;
    }
    for (known, &named) in known.iter_mut().zip(named) {
        if *known == 0 {
            *known = named;
        }
    }
    true
}

#[cfg(test)]
mod tests {
    use super::agree_on_analysis;

    #[test]
    fn segments_with_another_number_of_fields_do_not_agree() {
        for named in [&[5][..], &[5, 7, 9]] {
            let mut known = [5, 7];
            assert!(!agree_on_analysis(&mut known, named));
            assert_eq!(known, [5, 7]);
        }
    }
}

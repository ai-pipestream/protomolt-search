use super::*;

/// Numbers in a fixed order, the same on every machine.
struct Draw(u64);

impl Draw {
    fn next(&mut self) -> u32 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 32) as u32
    }

    /// A value of any sign and a size between 2⁻²⁰ and 2²⁰, so that a sum
    /// taken in another order ends in other bits.
    fn value(&mut self) -> f32 {
        let exponent = 107 + self.next() % 41;
        f32::from_bits(self.next() & 0x807f_ffff | exponent << 23)
    }

    fn values(&mut self, count: usize) -> Vec<f32> {
        (0..count).map(|_| self.value()).collect()
    }
}

/// The definition: one product after the other, rounded twice.
fn by_hand(row: &[f32], query: &[f32]) -> f32 {
    let mut sum = -0.0;
    for at in 0..row.len() {
        let product = row[at] * query[at];
        sum += product;
    }
    sum
}

/// The scores of `count` rows of `rows`, by key.
fn batched(rows: &[f32], query: &[f32], count: usize) -> Vec<f32> {
    let mut scores = Vec::new();
    let mut scored = |key: usize, score| {
        assert_eq!(key, 7 * scores.len(), "each row once and in order");
        scores.push(score);
    };
    let mut batches = RowBatches::new(query);
    for row in 0..count {
        let row_values = &rows[row * query.len()..][..query.len()];
        batches.push(7 * row, row_values, &mut scored);
    }
    batches.finish(&mut scored);
    assert_eq!(scores.len(), count);
    scores
}

/// NaN has many patterns, and which of them an operation gives is not fixed.
fn assert_same(left: f32, right: f32, told: &str) {
    let same = left.to_bits() == right.to_bits() || (left.is_nan() && right.is_nan());
    assert!(same, "{told}: {left:?} and {right:?}");
}

#[test]
fn rows_scored_together_have_the_bits_of_each_alone() {
    let mut draw = Draw(1);
    let dims = (0..=67).chain([128, 255, 384, 769, 1536]);
    for dim in dims {
        let rows = draw.values(dim * 35);
        let query = draw.values(dim);
        for count in 0..=35 {
            for (row, score) in batched(&rows, &query, count).into_iter().enumerate() {
                let values = &rows[row * dim..][..dim];
                let told = format!("row {row} of {count}, {dim} values");
                assert_same(score, dot(values, &query), &told);
                assert_same(score, by_hand(values, &query), &told);
            }
        }
    }
}

/// The scores the test above compares really depend on the order.
#[test]
fn another_order_gives_other_bits() {
    let mut draw = Draw(2);
    let (row, query) = (draw.values(384), draw.values(384));
    let backwards = |values: &[f32]| values.iter().rev().copied().collect::<Vec<_>>();
    let there = dot(&row, &query);
    let back = dot(&backwards(&row), &backwards(&query));
    assert_ne!(there.to_bits(), back.to_bits());
    let fused = row.iter().zip(&query);
    let fused = fused.fold(-0.0f32, |sum, (a, b)| a.mul_add(*b, sum));
    assert_ne!(there.to_bits(), fused.to_bits());
}

/// Values that rounding, overflow and signs treat in their own way, in every
/// place of a row and of a batch.
#[test]
fn odd_values_score_as_they_do_alone() {
    let odd = [
        0.0,
        -0.0,
        f32::NAN,
        f32::INFINITY,
        f32::NEG_INFINITY,
        f32::MAX,
        f32::MIN,
        f32::MIN_POSITIVE,
        f32::from_bits(1),
        -f32::from_bits(1),
        f32::from_bits(0x007f_ffff),
        f32::EPSILON,
    ];
    let mut draw = Draw(3);
    for dim in [1, 3, 4, 5, 16, 18] {
        for round in 0..200 {
            let mut some_odd = |count| -> Vec<f32> {
                let one = |_| match draw.next() % 3 {
                    0 => odd[draw.next() as usize % odd.len()],
                    _ => draw.value(),
                };
                (0..count).map(one).collect()
            };
            let (rows, query) = (some_odd(dim * 19), some_odd(dim));
            for (row, score) in batched(&rows, &query, 19).into_iter().enumerate() {
                let alone = by_hand(&rows[row * dim..][..dim], &query);
                assert_same(
                    score,
                    alone,
                    &format!("round {round}, row {row}, {dim} values"),
                );
            }
        }
    }
}

/// Subnormal products count, however small, and a sum of nothing but minus
/// zeros keeps its sign.
#[test]
fn the_smallest_values_are_not_dropped() {
    let tiny = f32::from_bits(1);
    for dim in [4, 6, 384] {
        let rows = vec![tiny; dim * 9];
        let scores = batched(&rows, &vec![1.0; dim], 9);
        assert!(scores.iter().all(|s| s.to_bits() == dim as u32), "{dim}");
        let scores = batched(&vec![-0.0; dim * 9], &vec![1.0; dim], 9);
        assert!(scores.iter().all(|s| s.to_bits() == 1 << 31), "{dim}");
    }
}

/// Fixed scores, so that machines of every kind are held to the same ones.
#[test]
fn the_scores_are_the_same_on_every_machine() {
    let mut draw = Draw(4);
    let dim = 387;
    let rows = draw.values(dim * 19);
    let query = draw.values(dim);
    let scores = batched(&rows, &query, 19);
    let bits: Vec<u32> = scores.iter().map(|score| score.to_bits()).collect();
    assert_eq!(bits, SCORES, "{bits:#010x?}");
}

const SCORES: [u32; 19] = [
    0x5274756e, 0xd25e46f7, 0x53aad372, 0x523f2561, 0xd3a874a7, 0xd34676d7, 0xd3ef9580, 0x52fd2d27,
    0xd33834c4, 0xd1e7cb6b, 0xd1272f66, 0x50f5811d, 0x532215a8, 0x53a0d5f8, 0xd2c3b285, 0x53f0db60,
    0x5420fc2a, 0x5238b749, 0xd4143aa0,
];

/// Bytes read from a file score as the values they are.
#[test]
fn unaligned_bytes_score_as_values() {
    let mut draw = Draw(5);
    let (row, query) = (draw.values(387), draw.values(387));
    let mut bytes = vec![0u8];
    bytes.extend(row.iter().flat_map(|value| value.to_le_bytes()));
    assert_same(dot_bytes(&bytes[1..], &query), dot(&row, &query), "bytes");
}

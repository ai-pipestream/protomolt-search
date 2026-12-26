//! Rows packed for a stream: records of one size, each a little-endian u64
//! row id and f32 score, and what the stream adds to them.

/// Drop the rows that score under `floor`, with their entries in `beside`
/// when that list has one a row. Returns how many were dropped.
pub(in crate::node) fn drop_rows_under<T>(
    floor: f32,
    stride: usize,
    rows: &mut Vec<u8>,
    beside: &mut Vec<T>,
) -> u64 {
    let held = rows.len();
    let mut entries = std::mem::take(beside).into_iter();
    let mut end = 0;
    for at in (0..held).step_by(stride) {
        let entry = entries.next();
        let score = rows[at + 8..at + 12].try_into().expect("4-byte score");
        if f32::from_le_bytes(score) >= floor {
            rows.copy_within(at..at + stride, end);
            end += stride;
            beside.extend(entry);
        }
    }
    rows.truncate(end);
    // What is dropped is dropped to give its memory back.
    rows.shrink_to_fit();
    beside.shrink_to_fit();
    ((held - end) / stride) as u64
}

#[cfg(test)]
mod tests {
    use super::drop_rows_under;

    fn pack(rows: &[(u64, f32)], tail: usize) -> Vec<u8> {
        rows.iter()
            .flat_map(|(id, score)| {
                let tail = vec![*id as u8; tail];
                [&id.to_le_bytes()[..], &score.to_le_bytes(), &tail].concat()
            })
            .collect()
    }

    #[test]
    fn rows_under_the_floor_go_with_what_stands_beside_them() {
        let all = [(1, 0.5), (2, -1.0), (3, 0.25), (4, 0.5), (5, 0.2)];
        let left = [(1, 0.5), (3, 0.25), (4, 0.5)];
        for tail in [0, 8] {
            let stride = 12 + tail;
            let mut rows = pack(&all, tail);
            let mut names = vec!["a", "b", "c", "d", "e"];
            assert_eq!(drop_rows_under(0.25, stride, &mut rows, &mut names), 2);
            assert_eq!(rows, pack(&left, tail));
            assert_eq!(names, ["a", "c", "d"]);
            let mut none: Vec<()> = Vec::new();
            assert_eq!(drop_rows_under(9.0, stride, &mut rows, &mut none), 3);
            assert!(rows.is_empty() && none.is_empty());
        }
    }
}

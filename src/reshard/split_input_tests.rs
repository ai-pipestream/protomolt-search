//! The inputs of a split of a source that is still taking writes.

use std::path::PathBuf;

use super::split_inputs::{replay_clocked, SplitInputs};
use crate::pb::wal::{wal_record, LoggedBinding};
use crate::postings::StoredBinding;
use crate::wal::WalWriter;

struct Directory(PathBuf);

impl Drop for Directory {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// The cutoff tells the live tail to start past the Bind record, so the
/// children must get the binding from the baseline.
#[test]
fn a_bind_logged_while_the_split_starts_is_in_the_baseline() {
    let dir = Directory(
        std::env::temp_dir().join(format!("reshard-late-binding-{}", std::process::id())),
    );
    let _ = std::fs::remove_dir_all(&dir.0);
    let config = crate::node::NodeConfig::default();
    let mut manifest = crate::node::wal_manifest(None, &config, 0, (0, 0));
    manifest.dim = 8;
    let backend = crate::vector::embedded_turbovec_config(4, &[0.0; 8], &[1.0; 8]).unwrap();
    manifest.set_backend_config(backend);
    let mut log = WalWriter::create(&dir.0, manifest).unwrap();
    log.flush().unwrap();
    let gens = [log.dir().to_path_buf()];

    let mut inputs = SplitInputs::check(&gens, "stable split", false).unwrap();
    assert_eq!(inputs.binding, None);
    log.append(wal_record::Op::Bind(LoggedBinding {
        plan_fingerprint: "plan".into(),
        body_path: "body".into(),
        ..Default::default()
    }))
    .unwrap();
    log.flush().unwrap();

    let (_, cutoffs) = replay_clocked(&mut inputs, &gens, false).unwrap();
    assert_eq!(cutoffs[0].high_watermark, 1, "the Bind is below the cutoff");
    let bound = StoredBinding {
        plan_fingerprint: "plan".into(),
        body_path: "body".into(),
        ..Default::default()
    };
    assert_eq!(inputs.binding, Some(bound));
}

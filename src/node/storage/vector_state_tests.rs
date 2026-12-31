//! A shard whose log holds a vector already, under one calibration.

use crate::harness::{embedded_backend_request, seeded_index};
use crate::node::*;

const DIM: usize = 8;
const SHIFT: [f32; DIM] = [0.25; DIM];
const HELD: [f32; DIM] = [1.5; DIM];
const OTHER: [f32; DIM] = [2.5; DIM];

fn calibration(scale: &[f32]) -> VectorBackendConfig {
    let index = seeded_index(DIM, 4, &SHIFT, scale);
    index.backend_config().unwrap()
}

struct Shard {
    directory: PathBuf,
    path: PathBuf,
    node: NodeServiceImpl,
}

impl Shard {
    fn with_a_logged_vector(name: &str) -> Self {
        let name = format!("{name}-{}", std::process::id());
        let directory = std::env::temp_dir().join(name);
        std::fs::create_dir_all(&directory).unwrap();
        let path = directory.join("shard");
        let config = NodeConfig {
            index_path: Some(path.clone()),
            wal: true,
            ..Default::default()
        };
        let node = NodeServiceImpl::open(config, None).unwrap();
        let vector = LoggedAddVectors {
            first_id: 0,
            batch: Some(AddVectorsRequest::vectors_only(
                vec![0.5; DIM],
                DIM as u32,
                "",
            )),
            ..Default::default()
        };
        let mut guard = write_shard(&node.state);
        let wal = guard.wal.as_mut().unwrap();
        let settled = wal.settle_vector_state(DIM as u32, &calibration(&HELD));
        assert!(settled.unwrap());
        wal.append(wal_record::Op::AddVectors(vector)).unwrap();
        drop(guard);
        Self {
            directory,
            path,
            node,
        }
    }
}

impl Drop for Shard {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.directory);
    }
}

/// No replay could build the vectors of the log under two calibrations.
#[test]
fn a_calibration_that_the_log_refuses_is_not_taken() {
    let shard = Shard::with_a_logged_vector("refused-calibration");
    let other = embedded_backend_request(DIM, 4, &SHIFT, &OTHER);
    let refused = shard.node.apply_backend_config(other).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("rebuild the shard"), "{refused}");
    assert!(!shard.path.exists(), "the next start would take it");
    {
        let guard = read_shard(&shard.node.state);
        assert!(guard.index.is_none() && guard.exact_vectors.is_none());
        let manifest = guard.wal.as_ref().unwrap().manifest();
        assert_eq!(manifest.backend_config(), Ok(calibration(&HELD)));
    }

    let same = embedded_backend_request(DIM, 4, &SHIFT, &HELD);
    assert!(!shard.node.apply_backend_config(same).unwrap());
    assert!(shard.path.exists());
}

/// A replay builds vectors from their values, so it can take those of
/// another calibration, and cannot take those of another dimension.
#[test]
fn a_log_with_vectors_refuses_those_of_another_dimension() {
    let shard = Shard::with_a_logged_vector("other-dimension");
    let of = |dim: usize| AddVectorsRequest {
        vectors: vec![0.5; dim],
        dim: dim as u32,
        ..Default::default()
    };
    let refused = shard.node.apply_batch(of(2 * DIM), None).unwrap_err();
    assert_eq!(refused.code(), tonic::Code::FailedPrecondition);
    assert!(refused.message().contains("rebuild the shard"), "{refused}");
    assert!(read_shard(&shard.node.state).index.is_none());
    shard.node.apply_batch(of(DIM), None).unwrap();
    let guard = read_shard(&shard.node.state);
    assert!(guard.wal.as_ref().unwrap().cannot_log().is_none());
}

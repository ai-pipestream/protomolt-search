//! A snapshot of a shard that has a calibration, documents and no vector.

use pipestream_search::pb::install_snapshot_from_request::Source;
use pipestream_search::pb::InstallSnapshotFromRequest;

use super::*;

/// The receiver served rows before. With retained prefixes too: only a row
/// with a vector has one to retain.
#[tokio::test]
async fn a_receiver_of_documents_alone_opens_again() {
    for prefixes in [&[][..], &[4][..]] {
        let directory = directory("documents-alone");
        let of = |shard: &str| NodeConfig {
            matryoshka_prefix_dims: prefixes.to_vec(),
            ..config(&directory.join(shard), &["body"], true)
        };
        let (source_addr, mut source) = serve_config(of("source")).await;
        calibrate(&mut source).await;
        flush(&mut source).await;
        let sealed = add_document(&mut source, document(2000, None)).await;
        sealed.unwrap();
        flush(&mut source).await;

        let (_, mut receiver) = serve_config(of("receiver")).await;
        calibrate(&mut receiver).await;
        for year in [1990, 1991, 1992] {
            let added = add_document(&mut receiver, document(year, None)).await;
            added.unwrap();
            add_vector(&mut receiver).await;
        }
        flush(&mut receiver).await;
        let install = InstallSnapshotFromRequest {
            source: Some(Source::PeerAddr(source_addr)),
            ..Default::default()
        };
        receiver.install_snapshot_from(install).await.unwrap();
        for when in ["installed", "opened again", "opened a second time"] {
            assert_eq!(rows(&mut receiver).await, (1, 1), "{prefixes:?}, {when}");
            let found = hits(&mut receiver, "body", "document", &body_spec()).await;
            assert_eq!(found.unwrap(), [0], "{prefixes:?}, {when}");
            flush(&mut receiver).await;
            receiver = serve_config(of("receiver")).await.1;
        }
    }
}

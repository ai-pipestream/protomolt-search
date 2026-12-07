//! Per-shard response reader tasks feeding the merged inbound lane.

use super::*;
use crate::coordinator::request_entry::FanoutTerms;

type StreamInboundSender = mpsc::Sender<(usize, Result<Option<StreamSearchResponse>, Status>)>;

pub(super) struct StreamReader {
    pub(super) shard: usize,
    pub(super) client: crate::link::NodeLink,
    pub(super) requests: mpsc::Receiver<StreamSearchRequest>,
    pub(super) merged: StreamInboundSender,
    pub(super) admission: Option<Arc<crate::vector_read::VectorReadBarrier>>,
    pub(super) terms: FanoutTerms,
    /// When an admitted shard's read receipt must be in.
    pub(super) receipt_by: tokio::time::Instant,
}

impl StreamReader {
    pub(super) async fn run(self) {
        let Self {
            shard,
            mut client,
            requests,
            merged,
            admission,
            terms,
            receipt_by,
        } = self;
        let admitted = admission.as_deref().map(|barrier| (barrier, receipt_by));
        let read = forward_stream_reader(&mut client, shard, requests, &merged, admitted);
        if let Err(error) = read.await {
            if let Some(admission) = &admission {
                terms.settle(admission, shard, &error);
            }
            let _ = merged.send((shard, Err(error))).await;
        }
    }
}

/// Open the stream and hand every message to the merged lane. An admitted
/// stream first delivers its receipt within the shard timeout and then
/// waits for every other shard's. The wait for its rows is the collector's,
/// which alone knows which rows it holds when time runs out.
async fn forward_stream_reader(
    client: &mut crate::link::NodeLink,
    shard: usize,
    requests: mpsc::Receiver<StreamSearchRequest>,
    merged: &StreamInboundSender,
    admitted: Option<(&crate::vector_read::VectorReadBarrier, tokio::time::Instant)>,
) -> Result<(), Status> {
    let open = client.stream_search(Request::new(ReceiverStream::new(requests)));
    let mut inbound = match admitted {
        None => open.await?.into_inner(),
        Some((admission, receipt_by)) => {
            let receipt = async {
                let mut inbound = open.await?.into_inner();
                admission.receipt(shard, &mut inbound).await?;
                Ok::<_, Status>(inbound)
            };
            let inbound = tokio::time::timeout_at(receipt_by, receipt)
                .await
                .unwrap_or_else(|_| {
                    Err(Status::deadline_exceeded(format!(
                        "shard {shard} sent no read receipt within the shard timeout"
                    )))
                })?;
            admission.wait().await?;
            inbound
        }
    };
    loop {
        match crate::vector_read::next(&mut inbound).await? {
            Some(message) => {
                if merged.send((shard, Ok(Some(message)))).await.is_err() {
                    return Ok(());
                }
            }
            None => {
                let _ = merged.send((shard, Ok(None))).await;
                return Ok(());
            }
        }
    }
}

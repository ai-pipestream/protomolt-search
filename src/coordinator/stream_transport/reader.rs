//! Per-shard response reader tasks feeding the merged inbound lane.

use super::*;
use crate::coordinator::request_entry::FanoutTerms;
use crate::query_status::went_away;

type StreamInboundSender = mpsc::Sender<super::CopyDelivery>;

pub(super) struct StreamReader {
    pub(super) tag: super::CopyTag,
    /// Where the copy is served.
    pub(super) addr: String,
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
            tag,
            addr,
            mut client,
            requests,
            merged,
            admission,
            terms,
            receipt_by,
        } = self;
        let admitted = admission.as_deref().map(|barrier| (barrier, receipt_by));
        let read = forward_stream_reader(&mut client, tag, requests, &merged, admitted);
        if let Err(error) = read.await {
            if let Some(admission) = &admission {
                terms.settle(admission, tag.shard(), &error);
            }
            let _ = merged.send((tag, Err(naming(&addr, error)))).await;
        }
    }
}

/// A refusal for want of memory names the process that has to be given more:
/// its caller has limits of the same names. A connection that a peer closed
/// for its load may have the same code. That is no refusal, and only the
/// error behind its status tells ([`went_away`]), so it stays as it is.
fn naming(addr: &str, error: Status) -> Status {
    if error.code() != tonic::Code::ResourceExhausted || went_away(&error) {
        return error;
    }
    Status::with_details_and_metadata(
        error.code(),
        format!("node {addr}: {}", error.message()),
        error.details().to_vec().into(),
        error.metadata().clone(),
    )
}

/// Open the stream and hand every message to the merged lane. An admitted
/// stream first delivers its receipt within the shard timeout and then
/// waits for every other shard's. The wait for its rows is the collector's,
/// which alone knows which rows it holds when time runs out.
async fn forward_stream_reader(
    client: &mut crate::link::NodeLink,
    tag: super::CopyTag,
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
                admission.receipt(tag.shard(), &mut inbound).await?;
                Ok::<_, Status>(inbound)
            };
            let inbound = tokio::time::timeout_at(receipt_by, receipt)
                .await
                .unwrap_or_else(|_| {
                    Err(Status::deadline_exceeded(format!(
                        "shard {} sent no read receipt within the shard timeout",
                        tag.shard()
                    )))
                })?;
            admission.wait().await?;
            inbound
        }
    };
    loop {
        match crate::vector_read::next(&mut inbound).await? {
            Some(message) => {
                if merged.send((tag, Ok(Some(message)))).await.is_err() {
                    return Ok(());
                }
            }
            None => {
                let _ = merged.send((tag, Ok(None))).await;
                return Ok(());
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_refusal_for_want_of_memory_names_its_node() {
        let mut refusal = Status::resource_exhausted("4 MiB is not free");
        refusal.metadata_mut().insert("kept", "1".parse().unwrap());
        let named = naming("http://relay", refusal);
        assert_eq!(named.code(), tonic::Code::ResourceExhausted);
        assert_eq!(named.message(), "node http://relay: 4 MiB is not free");
        assert!(named.metadata().contains_key("kept"));
        assert!(!went_away(&named));
    }

    #[test]
    fn a_connection_closed_for_its_load_is_still_a_lost_shard() {
        let mut closed = Status::resource_exhausted("too many resets");
        closed.set_source(Arc::new(std::io::Error::other("ENHANCE_YOUR_CALM")));
        let named = naming("http://relay", closed.clone());
        assert!(went_away(&named));
        let lost = crate::pb::QueryIssueReason::ShardUnavailable;
        assert_eq!(crate::query_status::shard_reason(&named), lost);
    }

    #[test]
    fn another_failure_is_passed_on_as_it_is() {
        let other = naming("http://relay", Status::internal("broken"));
        assert_eq!(other.message(), "broken");
    }
}

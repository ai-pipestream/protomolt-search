//! How a node's own answer is cut short, failed or held back on its way
//! out, and what its frames are read for.

use http_body_util::BodyExt;
use pipestream_search::pb::{
    bm25_query_stream_response, search_shard_response, stream_search_request,
    stream_search_response, Bm25QueryStreamResponse, SearchShardResponse, StartStreamSearch,
    StreamSearchRequest, StreamSearchResponse,
};
use prost::Message;
use tonic::body::Body;
use tonic::codegen::http;
use tonic::{Code, Status};

use super::{AfterFloor, FloorFirst, FAILED_AFTER_ROWS, FAILED_AT_END, FLOOR_THEN_REFUSED};
use pipestream_search::pb::FloorUpdate;

/// The trailers of a call failed with `code` and `message`.
pub(super) fn failed_trailers(code: Code, message: &'static str) -> http_body::Frame<bytes::Bytes> {
    let mut trailers = http::HeaderMap::new();
    trailers.insert("grpc-status", (code as i32).into());
    trailers.insert("grpc-message", http::HeaderValue::from_static(message));
    http_body::Frame::trailers(trailers)
}

/// `answer` with its trailers replaced by those of a call failed with
/// `code`.
pub(super) fn failed_at_end(answer: http::Response<Body>, code: Code) -> http::Response<Body> {
    answer.map(|body| {
        let failed = body.map_frame(move |frame| match frame.into_trailers() {
            Ok(_) => failed_trailers(code, FAILED_AT_END),
            Err(frame) => frame,
        });
        Body::new(failed)
    })
}

/// Where [`rows_then_failed`] cuts an answer.
#[derive(Clone, Copy, PartialEq)]
pub(super) enum Cut {
    /// Before a `StreamSearch` summary or a BM25 completion.
    BeforeSummary,
    /// Right after a `StreamSearch` scan's certificate, before any candidate
    /// is asked for.
    AfterReady,
}

/// Whether `message`, of an answer to the RPC named `rpc`, certifies the scan
/// its rows came from: a `StreamSearch` summary or a BM25 completion.
fn certifies(rpc: &str, message: &[u8]) -> bool {
    if rpc == "Bm25QueryStream" {
        return Bm25QueryStreamResponse::decode(message).is_ok_and(|answer| {
            matches!(
                answer.payload,
                Some(bm25_query_stream_response::Payload::Completion(_))
            )
        });
    }
    StreamSearchResponse::decode(message).is_ok_and(|answer| {
        matches!(
            answer.payload,
            Some(stream_search_response::Payload::Summary(_))
        )
    })
}

/// Whether `message`, of a `StreamSearch` answer, says that the scan's
/// candidates are ready to be asked for.
fn says_ready(message: &[u8]) -> bool {
    StreamSearchResponse::decode(message).is_ok_and(|answer| {
        matches!(
            answer.payload,
            Some(stream_search_response::Payload::IdentityReady(_))
        )
    })
}

/// A streamed answer to the RPC named `rpc`, cut at `cut` and failed there
/// with `code`.
pub(super) fn rows_then_failed(
    (rpc, cut): (String, Cut),
    answer: http::Response<Body>,
    code: Code,
) -> http::Response<Body> {
    answer.map(|mut body| {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            let mut ready = false;
            while let Some(Ok(frame)) = body.frame().await {
                let Ok(data) = frame.into_data() else { break };
                let rows = leading_messages(&data, |message| {
                    let passes = !ready && !certifies(&rpc, message);
                    ready |= cut == Cut::AfterReady && says_ready(message);
                    passes
                });
                let cut = rows < data.len() || ready;
                let sent = Ok::<_, Status>(http_body::Frame::data(data.slice(..rows)));
                if tx.send(sent).await.is_err() {
                    return;
                }
                if cut {
                    break;
                }
            }
            let _ = tx.send(Ok(failed_trailers(code, FAILED_AFTER_ROWS))).await;
        });
        let frames = tokio_stream::wrappers::ReceiverStream::new(rx);
        Body::new(http_body_util::StreamBody::new(frames))
    })
}

/// `answer` with everything after its leading floor updates held back by
/// `delay`: the floors go out as the node sends them, and the rest of the
/// answer waits, though the node sent it in the same frame.
pub(super) fn slow_answer(
    answer: http::Response<Body>,
    delay: std::time::Duration,
) -> http::Response<Body> {
    answer.map(|mut body| {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            let mut held = false;
            while let Some(frame) = body.frame().await {
                let frame = match frame.map(http_body::Frame::into_data) {
                    Ok(Ok(data)) if !held && leading_floors(&data) < data.len() => {
                        held = true;
                        let floors = leading_floors(&data);
                        let sent = Ok(http_body::Frame::data(data.slice(..floors)));
                        if floors > 0 && tx.send(sent).await.is_err() {
                            return;
                        }
                        tokio::time::sleep(delay).await;
                        Ok(http_body::Frame::data(data.slice(floors..)))
                    }
                    Ok(Ok(data)) => Ok(http_body::Frame::data(data)),
                    Ok(Err(frame)) => Ok(frame),
                    Err(error) => Err(error),
                };
                if tx.send(frame).await.is_err() {
                    return;
                }
            }
        });
        let frames = tokio_stream::wrappers::ReceiverStream::new(rx);
        Body::new(http_body_util::StreamBody::new(frames))
    })
}

/// How many bytes of whole `SearchShard` floor updates `frame` opens with.
fn leading_floors(frame: &[u8]) -> usize {
    leading_messages(frame, |message| {
        SearchShardResponse::decode(message).is_ok_and(|answer| {
            matches!(
                answer.payload,
                Some(search_shard_response::Payload::FloorUpdate(_))
            )
        })
    })
}

/// How many bytes of whole messages that `wanted` accepts `frame` opens with.
fn leading_messages(frame: &[u8], mut wanted: impl FnMut(&[u8]) -> bool) -> usize {
    let mut at = 0;
    while let Some(prefix) = frame.get(at + 1..at + 5) {
        let end = at + 5 + u32::from_be_bytes(prefix.try_into().expect("4 bytes")) as usize;
        if !frame.get(at + 5..end).is_some_and(&mut wanted) {
            break;
        }
        at = end;
    }
    at
}

/// The `Start` that `frame`, the first frame of a `StreamSearch` call,
/// carries whole, whatever follows it in the frame.
pub(super) fn opening_start(frame: &[u8]) -> StartStreamSearch {
    let prefix: [u8; 4] = frame[1..5].try_into().expect("a 5-byte prefix");
    let end = 5 + u32::from_be_bytes(prefix) as usize;
    let message = frame
        .get(5..end)
        .expect("the whole Start in the first frame");
    let request = StreamSearchRequest::decode(message).expect("a Start");
    let Some(stream_search_request::Payload::Start(start)) = request.payload else {
        panic!("a StreamSearch call opens with its Start");
    };
    start
}

/// The start of an answer whose body fails before any message or trailer,
/// which makes the server reset the call's stream.
pub(super) fn broken_answer() -> http::Response<Body> {
    let broken = Status::internal("the answer broke in transit");
    let frames = [Err::<http_body::Frame<bytes::Bytes>, Status>(broken)];
    let body = http_body_util::StreamBody::new(tokio_stream::iter(frames));
    http::Response::builder()
        .header("content-type", "application/grpc")
        .body(Body::new(body))
        .expect("a static header is valid")
}
/// `answer`, a `StreamSearch` answer, cut after its first row batch and
/// failed with `code`. Messages are forwarded whole however the node's
/// frames split them.
pub(super) fn failed_after_rows(answer: http::Response<Body>, code: Code) -> http::Response<Body> {
    answer.map(|mut body| {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            let mut pending = bytes::BytesMut::new();
            while let Some(frame) = body.frame().await {
                let data = match frame.map(http_body::Frame::into_data) {
                    Ok(Ok(data)) => data,
                    // The node's own trailers: it ended before any row.
                    Ok(Err(_)) => break,
                    Err(error) => {
                        let _ = tx.send(Err(error)).await;
                        return;
                    }
                };
                pending.extend_from_slice(&data);
                while let Some(prefix) = pending.get(1..5) {
                    let len = u32::from_be_bytes(prefix.try_into().expect("4 bytes")) as usize;
                    if pending.len() < 5 + len {
                        break;
                    }
                    let message = pending.split_to(5 + len).freeze();
                    let rows = StreamSearchResponse::decode(&message[5..]).is_ok_and(|answer| {
                        matches!(
                            answer.payload,
                            Some(stream_search_response::Payload::Batch(_))
                        )
                    });
                    if tx.send(Ok(http_body::Frame::data(message))).await.is_err() {
                        return;
                    }
                    if rows {
                        let _ = tx.send(Ok(failed_trailers(code, FAILED_AFTER_ROWS))).await;
                        return;
                    }
                }
            }
            let _ = tx.send(Ok(failed_trailers(code, FAILED_AFTER_ROWS))).await;
        });
        let frames = tokio_stream::wrappers::ReceiverStream::new(rx);
        Body::new(http_body_util::StreamBody::new(frames))
    })
}

/// Whether `message` of a `SearchShard` answer is its last one, with the rows.
fn is_list(message: &[u8]) -> bool {
    use search_shard_response::Payload;
    let answer = SearchShardResponse::decode(message).expect("an answer");
    matches!(answer.payload, Some(Payload::Done(_)))
}

/// `answer`, a `StreamSearch` answer, up to and with its first batch of
/// rows, and then nothing more, not even its end. A scan that has no row to
/// send first stalls before what would end it or pause it: its summary, its
/// pause or its trailers. A `SearchShard` answer stalls before its list. Messages are
/// forwarded whole however the node's frames split them.
pub(super) fn stalled_after_rows(rpc: &str, answer: http::Response<Body>) -> http::Response<Body> {
    use stream_search_response::Payload;
    let one_list = rpc == "SearchShard";
    answer.map(|mut body| {
        let (tx, rx) = tokio::sync::mpsc::channel(8);
        tokio::spawn(async move {
            let mut pending = bytes::BytesMut::new();
            'frames: while let Some(Ok(frame)) = body.frame().await {
                let Ok(data) = frame.into_data() else { break };
                pending.extend_from_slice(&data);
                while let Some(prefix) = pending.get(1..5) {
                    let len = u32::from_be_bytes(prefix.try_into().expect("4 bytes")) as usize;
                    if pending.len() < 5 + len {
                        break;
                    }
                    let message = pending.split_to(5 + len).freeze();
                    if one_list && is_list(&message[5..]) {
                        break 'frames;
                    }
                    let payload = match one_list {
                        true => None,
                        false => {
                            StreamSearchResponse::decode(&message[5..])
                                .expect("an answer")
                                .payload
                        }
                    };
                    if let Some(Payload::Summary(_) | Payload::Unsettled(_)) = payload {
                        break 'frames;
                    }
                    let _ = tx
                        .send(Ok::<_, Status>(http_body::Frame::data(message)))
                        .await;
                    if let Some(Payload::Batch(_)) = payload {
                        break 'frames;
                    }
                }
            }
            // Holds the call open until the caller drops it.
            tx.closed().await
        });
        let frames = tokio_stream::wrappers::ReceiverStream::new(rx);
        Body::new(http_body_util::StreamBody::new(frames))
    })
}

impl FloorFirst {
    /// The HTTP response of the answer: one message, then the trailers of
    /// a failed call or nothing at all.
    pub(super) async fn answer(self) -> http::Response<Body> {
        use tokio_stream::StreamExt;
        self.peer.wait_for_calls("SearchShard", self.calls).await;
        let message = SearchShardResponse {
            payload: Some(search_shard_response::Payload::FloorUpdate(FloorUpdate {
                floor: self.floor,
            })),
        };
        let mut frame = vec![0u8];
        frame.extend((message.encoded_len() as u32).to_be_bytes());
        message.encode(&mut frame).expect("a Vec grows as needed");
        let floor = Ok::<_, Status>(http_body::Frame::data(bytes::Bytes::from(frame)));
        let body = match self.after {
            AfterFloor::Refuse(code) => {
                let frames = [floor, Ok(failed_trailers(code, FLOOR_THEN_REFUSED))];
                Body::new(http_body_util::StreamBody::new(tokio_stream::iter(frames)))
            }
            AfterFloor::Hang => {
                let frames = tokio_stream::iter([floor]).chain(tokio_stream::pending());
                Body::new(http_body_util::StreamBody::new(frames))
            }
        };
        http::Response::builder()
            .header("content-type", "application/grpc")
            .body(body)
            .expect("a static header is valid")
    }
}

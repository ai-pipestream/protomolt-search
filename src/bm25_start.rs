//! The message that opens a `Bm25QueryStream`: a BM25 query or a glossary
//! phrase query, read the same way by a node and a relay.

use tonic::Status;

use crate::pb::bm25_query_stream_request::Payload;
use crate::pb::{Bm25PhraseQueryRequest, Bm25QueryRequest, Bm25QueryStreamRequest};

/// A scan one `Bm25QueryStream` was opened with.
#[derive(Clone, Debug)]
pub(crate) enum Bm25Start {
    Query(Bm25QueryRequest),
    /// The phrase request with its `query` taken out, so its presence is
    /// settled once.
    Phrase(Bm25QueryRequest, Box<Bm25PhraseQueryRequest>),
}

impl Bm25Start {
    /// Read a stream's first message.
    pub(crate) fn read(first: Option<Bm25QueryStreamRequest>) -> Result<Self, Status> {
        match first.and_then(|message| message.payload) {
            Some(Payload::Start(query)) => Ok(Self::Query(query)),
            Some(Payload::PhraseStart(phrase)) => Self::phrase(phrase),
            _ => Err(Status::invalid_argument(
                "first Bm25QueryStreamRequest must be a Bm25QueryRequest start or a \
                 Bm25PhraseQueryRequest phrase_start",
            )),
        }
    }

    pub(crate) fn phrase(mut phrase: Bm25PhraseQueryRequest) -> Result<Self, Status> {
        let query = phrase
            .query
            .take()
            .ok_or_else(|| Status::invalid_argument("phrase query is missing its BM25 query"))?;
        Ok(Self::Phrase(query, Box::new(phrase)))
    }

    pub(crate) fn query(&self) -> &Bm25QueryRequest {
        match self {
            Self::Query(query) | Self::Phrase(query, _) => query,
        }
    }

    pub(crate) fn query_mut(&mut self) -> &mut Bm25QueryRequest {
        match self {
            Self::Query(query) | Self::Phrase(query, _) => query,
        }
    }

    pub(crate) fn into_message(self) -> Bm25QueryStreamRequest {
        let payload = match self {
            Self::Query(query) => Payload::Start(query),
            Self::Phrase(query, phrase) => Payload::PhraseStart(Bm25PhraseQueryRequest {
                query: Some(query),
                ..*phrase
            }),
        };
        Bm25QueryStreamRequest {
            payload: Some(payload),
        }
    }
}

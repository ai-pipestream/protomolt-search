use super::*;
use crate::pb::{AddDocumentsResponse, AddVectorsResponse, RowRef};
use crate::wal::faults::{self, Step};
use crate::write_outcome::has_stored_nothing;

/// A shard and the one who writes to it.
struct Written {
    dir: PathBuf,
    node: (NodeServiceImpl, String, Server),
    calls: u64,
}

impl Written {
    async fn new(label: &str) -> Self {
        let dir = directory(&format!("again-in-two-{label}"));
        let node = open_node(&dir.join("shard")).await;
        configure(&node.1).await.unwrap();
        let calls = 0;
        Self { dir, node, calls }
    }

    fn name(&mut self) -> u64 {
        self.calls += 1;
        self.calls
    }

    /// The documents and the vectors that wait for each other or do not.
    async fn slots(&self) -> (u64, u64) {
        let health = health(&self.node.0).await;
        (health.document_slots, health.num_vectors)
    }

    async fn documents(
        &mut self,
        first_try: u64,
        rows: std::ops::Range<u64>,
        own: Option<RowRef>,
    ) -> Result<AddDocumentsResponse, tonic::Status> {
        let (open, sent) = named(self.name(), first_try, documents(rows, own));
        drop(open);
        let mut client = client_of(&self.node.1).await.unwrap();
        client.add_documents(sent).await.map(Response::into_inner)
    }

    async fn vectors(
        &mut self,
        first_try: u64,
        rows: std::ops::Range<u64>,
        row: Option<RowRef>,
    ) -> Result<AddVectorsResponse, tonic::Status> {
        let (open, sent) = named(self.name(), first_try, vectors(rows, row));
        drop(open);
        let mut client = client_of(&self.node.1).await.unwrap();
        client.add_vectors(sent).await.map(Response::into_inner)
    }

    /// The first rows of a call come and its line breaks. Returns the number of the call.
    async fn broken_documents(&mut self, rows: std::ops::Range<u64>, own: Option<RowRef>) -> u64 {
        let number = self.name();
        let (_open, sent) = named(number, 0, documents(rows, own));
        let mut client = client_of(&self.node.1).await.unwrap();
        self.broken(async move { client.add_documents(sent).await.map(drop) })
            .await;
        number
    }

    async fn broken_vectors(&mut self, rows: std::ops::Range<u64>, row: Option<RowRef>) -> u64 {
        let number = self.name();
        let (_open, sent) = named(number, 0, vectors(rows, row));
        let mut client = client_of(&self.node.1).await.unwrap();
        self.broken(async move { client.add_vectors(sent).await.map(drop) })
            .await;
        number
    }

    /// Cut `call` off once the node has taken all that came of it.
    async fn broken(
        &self,
        call: impl std::future::Future<Output = Result<(), tonic::Status>> + Send + 'static,
    ) {
        let before = self.slots().await;
        let call = tokio::spawn(call);
        let wait = std::time::Duration::from_millis(5);
        let is_there = async {
            loop {
                let (documents, vectors) = self.slots().await;
                if documents - before.0 + vectors - before.1 >= BEFORE {
                    break;
                }
                tokio::time::sleep(wait).await;
            }
            call.abort();
            while is_busy(&self.node.0).await {
                tokio::time::sleep(wait).await;
            }
        };
        tokio::time::timeout(HANG, is_there).await.unwrap();
    }

    async fn after(mut self, between: Between) -> Self {
        self.node = pass(between, &self.dir.join("shard"), self.node).await;
        self
    }

    /// Each document has the vector of the same number.
    async fn assert_paired(&self) {
        let mut client = client_of(&self.node.1).await.unwrap();
        client.flush(FlushRequest::default()).await.unwrap();
        let (_, log) = crate::wal::latest_gen(&crate::wal::wal_dir(&self.dir.join("shard")))
            .unwrap()
            .unwrap();
        let mut texts = std::collections::HashMap::new();
        let mut pairs = 0;
        for record in crate::wal::read_clocked_records(&log, 0).unwrap() {
            match record.op {
                Some(wal_record::Op::AddDocuments(add)) => {
                    for (at, document) in add.documents.iter().enumerate() {
                        let number: u64 = document.text.parse().unwrap();
                        texts.insert(add.first_id + at as u64, number);
                    }
                }
                Some(wal_record::Op::AddVectors(add)) => {
                    let vector = add.batch.unwrap().vectors;
                    if let Some(number) = texts.get(&add.first_id) {
                        assert_eq!(vector, unit_vectors(1, DIM, *number), "row {number}");
                        pairs += 1;
                    }
                }
                _ => {}
            }
        }
        assert!(pairs >= ALL, "{pairs}");
    }

    fn end(self) {
        self.node.2.abort();
        std::fs::remove_dir_all(&self.dir).unwrap();
    }
}

fn documents(rows: std::ops::Range<u64>, own: Option<RowRef>) -> Vec<AddDocumentsRequest> {
    let mut rows: Vec<_> = rows.map(document).collect();
    rows[0].open_from = own;
    rows
}

fn vectors(rows: std::ops::Range<u64>, row: Option<RowRef>) -> Vec<AddVectorsRequest> {
    let mut rows: Vec<_> = rows.map(vector).collect();
    rows[0].first_row = row;
    rows
}

/// Both calls lose their line, and each goes on behind its rows. The shard takes the rest of
/// the documents although some wait, because they are of the same call.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn both_calls_go_on_and_each_vector_finds_its_document() {
    for between in [Between::Nothing, Between::Restart] {
        let mut shard = Written::new(&format!("both-{between:?}")).await;
        let row = shard.documents(0, 9..10, None).await.unwrap().first_row;
        shard.vectors(0, 9..10, row).await.unwrap();

        let first = shard.broken_documents(0..BEFORE, None).await;
        let mut shard = shard.after(between).await;
        let answer = shard.documents(first, 0..ALL, None).await.unwrap();
        assert_eq!(
            (answer.already_stored, answer.added),
            (BEFORE, ALL - BEFORE)
        );
        let row = answer.first_row;
        assert_eq!(row.as_ref().unwrap().id, 1, "the first one of both tries");

        let first = shard.broken_vectors(0..BEFORE, row.clone()).await;
        let mut shard = shard.after(between).await;
        let answer = shard.vectors(first, 0..ALL, row).await.unwrap();
        assert_eq!(
            (answer.already_stored, answer.added),
            (BEFORE, ALL - BEFORE)
        );
        assert_eq!(shard.slots().await, (1 + ALL, 1 + ALL));
        shard.assert_paired().await;
        shard.end();
    }
}

/// The writer has another block of documents before this one, which it names again.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_writer_that_is_some_blocks_ahead_goes_on_too() {
    let mut shard = Written::new("ahead").await;
    let row = shard.documents(0, 9..10, None).await.unwrap().first_row;
    shard.vectors(0, 9..10, row).await.unwrap();
    let own = shard.documents(0, 10..12, None).await.unwrap().first_row;
    let first = shard.broken_documents(0..BEFORE, own.clone()).await;
    let answer = shard.documents(first, 0..ALL, own.clone()).await.unwrap();
    assert_eq!(
        (answer.already_stored, answer.added),
        (BEFORE, ALL - BEFORE)
    );
    shard.vectors(0, 10..12, own).await.unwrap();
    shard.vectors(0, 0..ALL, answer.first_row).await.unwrap();
    assert_eq!(shard.slots().await, (3 + ALL, 3 + ALL));
    shard.assert_paired().await;
    shard.end();
}

/// A shard without vectors takes the documents of several writers in turn. Then the ones of a
/// call are not in a row any more, and one stream of vectors would miss some of them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_call_with_documents_of_others_in_between_gets_no_name() {
    let mut shard = Written::new("apart").await;
    let first = shard.broken_documents(0..BEFORE, None).await;
    let others = tokio_stream::iter(documents(20..22, None));
    let mut client = client_of(&shard.node.1).await.unwrap();
    let answer = client.add_documents(others).await.unwrap().into_inner();
    assert!(answer.first_row.is_some());
    let answer = shard.documents(first, 0..ALL, None).await.unwrap();
    assert_eq!(
        (answer.already_stored, answer.added),
        (BEFORE, ALL - BEFORE)
    );
    assert_eq!(answer.first_row, None);
    // Its last rows are the last ones of the shard now.
    let mut shard = shard.after(Between::Restart).await;
    let answer = shard.documents(first, 0..ALL, None).await.unwrap();
    assert_eq!((answer.already_stored, answer.added), (ALL, 0));
    assert_eq!(answer.first_row, None);
    let refused = shard.vectors(0, 0..ALL, None).await.unwrap_err();
    assert_eq!(refused.code(), Code::FailedPrecondition, "{refused}");
    shard.end();
}

/// Once the shard has vectors, documents of others that wait hold up the rest of a call too,
/// although it has as many rows of its own there.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_rest_of_a_call_waits_for_the_documents_of_others() {
    let mut shard = Written::new("waits").await;
    let first = shard.broken_documents(0..BEFORE, None).await;
    let mut client = client_of(&shard.node.1).await.unwrap();
    let others = tokio_stream::iter(documents(20..22, None));
    client.add_documents(others).await.unwrap();
    let row = health(&shard.node.0).await.waits_for_vector;
    let own = tokio_stream::iter(vectors(0..BEFORE, row));
    client.add_vectors(own).await.unwrap();

    let refused = shard.documents(first, 0..ALL, None).await.unwrap_err();
    assert_eq!(refused.code(), Code::Unavailable, "{refused}");
    let row = health(&shard.node.0).await.waits_for_vector;
    let theirs = tokio_stream::iter(vectors(20..22, row));
    client.add_vectors(theirs).await.unwrap();
    let answer = shard.documents(first, 0..ALL, None).await.unwrap();
    assert_eq!(
        (answer.already_stored, answer.added),
        (BEFORE, ALL - BEFORE)
    );
    assert_eq!(answer.first_row, None);
    shard.end();
}

/// The shard stores vectors of its own for documents that were given up. The call that comes
/// behind them has not brought those.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn vectors_for_documents_that_were_given_up_are_not_of_the_call() {
    let mut shard = Written::new("given-up").await;
    shard.documents(0, 20..22, None).await.unwrap();
    let row = shard.documents(0, 0..ALL, None).await.unwrap().first_row;
    let delete = crate::pb::DeleteDocumentsRequest {
        doc_ids: vec![0, 1],
        expected_wal_generation: None,
    };
    let mut client = client_of(&shard.node.1).await.unwrap();
    client.delete_documents(delete).await.unwrap();
    // The two that the shard makes come with the first one of the call.
    let first = shard.broken_vectors(0..1, row.clone()).await;
    let answer = shard.vectors(first, 0..ALL, row).await.unwrap();
    assert_eq!((answer.already_stored, answer.added), (1, ALL - 1));
    assert_eq!(shard.slots().await, (2 + ALL, 2 + ALL));
    shard.end();
}

/// The log takes one row of the second try and no more. The writer hears how many rows of the
/// call are stored, by which try, and that nothing invites it to send all of it as a new call.
/// The third try goes on behind them.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_try_that_the_log_cuts_short_leaves_its_rows_for_the_next() {
    let mut shard = Written::new("log-cut-short").await;
    let first = shard.broken_documents(0..BEFORE, None).await;
    let fail_after_one_row = |shard: &Written| {
        faults::fail(&shard.dir, Step::Write, 2, 1);
    };
    let refused_with = |refused: tonic::Status| {
        assert_eq!(refused.code(), Code::Aborted, "{refused}");
        assert!(!has_stored_nothing(&refused), "{refused:?}");
        let says = format!("{} rows of this call are stored, {BEFORE} by", BEFORE + 1);
        assert!(refused.message().starts_with(&says), "{refused}");
    };
    fail_after_one_row(&shard);
    refused_with(shard.documents(first, 0..ALL, None).await.unwrap_err());
    let answer = shard.documents(first, 0..ALL, None).await.unwrap();
    assert_eq!((answer.already_stored, answer.added), (BEFORE + 1, 1));
    let row = answer.first_row;

    let first = shard.broken_vectors(0..BEFORE, row.clone()).await;
    fail_after_one_row(&shard);
    let refused = shard.vectors(first, 0..ALL, row.clone()).await;
    refused_with(refused.unwrap_err());
    let answer = shard.vectors(first, 0..ALL, row).await.unwrap();
    assert_eq!((answer.already_stored, answer.added), (BEFORE + 1, 1));
    assert_eq!(shard.slots().await, (ALL, ALL));
    shard.assert_paired().await;
    shard.end();
}

/// The log takes the first vectors of the shard, but can't write down how they are stored yet.
/// They count for their call all the same, also when it is the writer's first one.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn first_vectors_count_for_their_call_while_the_log_owes_how_they_are_stored() {
    for has_documents in [true, false] {
        let label = format!("again-in-two-owed-{has_documents}");
        let dir = directory(&label);
        let node = open_node(&dir.join("shard")).await;
        let mut shard = Written {
            dir,
            node,
            calls: 0,
        };
        let mut row = None;
        if has_documents {
            row = shard.documents(0, 0..ALL, None).await.unwrap().first_row;
        }
        // Without documents the first vector opens its file first.
        let steps = usize::from(!has_documents);
        faults::fail(&shard.dir, Step::Open, steps, 1);
        let first = shard.vectors(0, 0..ALL, row.clone()).await.unwrap();
        assert!(!faults::clear(&shard.dir), "{label}: it has failed");
        assert_eq!((first.already_stored, first.added), (0, ALL), "{label}");
        let first = shard.calls;
        let again = shard.vectors(first, 0..ALL, row).await.expect(&label);
        assert_eq!((again.already_stored, again.added), (ALL, 0), "{label}");
        assert_eq!(shard.slots().await.1, ALL, "{label}");
        shard.end();
    }
}

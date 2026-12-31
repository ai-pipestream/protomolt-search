//! Writes that are repeated while the log fails, lines break and answers are lost, at random.

use super::*;
use crate::wal::faults::{self, Step};
use crate::write_outcome::has_stored_nothing;

const ROWS: u64 = 8;

/// Splitmix64.
struct Random(u64);

impl Random {
    fn below(&mut self, end: u64) -> u64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut it = self.0;
        it = (it ^ (it >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        it = (it ^ (it >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        (it ^ (it >> 31)) % end
    }
}

/// What the runs of all seeds have met, so that a test that meets nothing doesn't pass.
#[derive(Debug, Default)]
struct Met {
    refused_whole: usize,
    refused_in_part: usize,
    broken: usize,
    lost_answers: usize,
    lost_logs: usize,
}

/// The node has `stored` rows of the call that it answers with `refusal`.
fn check_refusal(refusal: &tonic::Status, stored: u64, met: &mut Met, label: &str) {
    let says = refusal.message();
    if stored == 0 {
        met.refused_whole += 1;
        assert_eq!(refusal.code(), Code::Unavailable, "{label}: {refusal}");
        assert!(has_stored_nothing(refusal), "{label}: {refusal:?}");
    } else {
        met.refused_in_part += 1;
        assert_eq!(refusal.code(), Code::Aborted, "{label}: {refusal}");
        assert!(!has_stored_nothing(refusal), "{label}: {refusal:?}");
        let count = format!("{stored} rows of this call are stored");
        assert!(says.starts_with(&count), "{label}: {refusal}");
    }
}

/// Let the log of `node` go on, as the task does that a server has for it.
async fn heal(node: &NodeServiceImpl) {
    let healing = node.spawn_log_healing();
    let healed = async {
        while health(node).await.log_trouble.is_some() {
            tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        }
    };
    tokio::time::timeout(HANG, healed).await.unwrap();
    healing.abort();
}

/// No file of the log can be synced, and none can be read back. The shard has every row, so
/// it goes on in a new log, which knows the calls.
pub(super) async fn lose_the_log(dir: &Path, node: &(NodeServiceImpl, String, Server)) {
    let logs = crate::wal::wal_dir(&dir.join("shard"));
    let log = crate::wal::newest_gen(&logs).unwrap().unwrap().dir;
    assert!(faults::fail_every_file(&log) > 0);
    let mut client = client_of(&node.1).await.unwrap();
    client.flush(FlushRequest::default()).await.unwrap_err();
    for entry in std::fs::read_dir(&log).unwrap() {
        let path = entry.unwrap().path();
        let mut bytes = std::fs::read(&path).unwrap();
        if path.extension().is_some_and(|it| it == "wal") && !bytes.is_empty() {
            *bytes.last_mut().unwrap() ^= 0xff;
            std::fs::write(&path, bytes).unwrap();
        }
    }
    faults::clear(dir);
    heal(&node.0).await;
    let next = crate::wal::newest_gen(&logs).unwrap().unwrap().dir;
    assert_ne!(next, log, "a new one");
}

/// Between two tries: a start after a stop or a crash, or a flush whose sync fails.
async fn pass_time(
    random: &mut Random,
    dir: &Path,
    node: (NodeServiceImpl, String, Server),
    met: &mut Met,
) -> (NodeServiceImpl, String, Server) {
    let index = dir.join("shard");
    match random.below(8) {
        0 => pass(Between::Restart, &index, node).await,
        1 => pass(Between::Crash, &index, node).await,
        2 | 3 => {
            faults::fail(dir, Step::Sync, random.below(3) as usize, 1);
            let mut client = client_of(&node.1).await.unwrap();
            let _ = client.flush(FlushRequest::default()).await;
            faults::clear(dir);
            // Otherwise it takes no write until it is healed or starts again.
            if random.below(2) == 0 {
                heal(&node.0).await;
            }
            node
        }
        4 => {
            lose_the_log(dir, &node).await;
            met.lost_logs += 1;
            node
        }
        _ => node,
    }
}

macro_rules! repeats {
    ($call:ident, $rows:expr, $seed:expr, $met:expr) => {{
        let label = format!("failing-log-{}-{}", stringify!($call), $seed);
        let mut random = Random($seed);
        let dir = directory(&label);
        let index = dir.join("shard");
        let mut node = open_node(&index).await;
        configure(&node.1).await.expect(&label);
        let mut client = client_of(&node.1).await.unwrap();
        let (open, sent) = named(1, 0, $rows(9..10));
        drop(open);
        client.$call(sent).await.expect(&label);
        client.flush(FlushRequest::default()).await.expect(&label);

        let (mut is_over, lost_before) = (false, $met.lost_logs);
        for number in 2.. {
            assert!(number < 200, "{label}: the call never ends");
            let first_try = if number == 2 { 0 } else { 2 };
            let had = stored(&node.0).await - 1;
            let breaks = random.below(3) == 0;
            let sent_rows = if breaks { 1 + random.below(ROWS) } else { ROWS };
            // A try that brings less than an earlier one is no repetition of it.
            let sent_rows = sent_rows.max(had);
            if random.below(2) == 0 {
                faults::fail(&dir, Step::Write, random.below(ROWS + 2) as usize, 1);
            }
            let (open, sent) = named(number, first_try, $rows(0..sent_rows));
            let mut client = client_of(&node.1).await.unwrap();
            let call = async move { client.$call(sent).await.map(Response::into_inner) };
            if breaks {
                let call = tokio::spawn(call);
                let arrive = async {
                    while !call.is_finished() && stored(&node.0).await < 1 + sent_rows {
                        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                    }
                    call.abort();
                    while is_busy(&node.0).await {
                        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
                    }
                };
                tokio::time::timeout(HANG, arrive).await.expect(&label);
                drop(open);
                $met.broken += 1;
            } else {
                drop(open);
                match call.await {
                    Ok(answer) => {
                        let counts = (answer.already_stored, answer.added);
                        assert_eq!(counts, (had, ROWS - had), "{label}");
                        is_over = random.below(2) == 0;
                        $met.lost_answers += usize::from(!is_over);
                    }
                    Err(refusal) => {
                        let stored = stored(&node.0).await - 1;
                        check_refusal(&refusal, stored, $met, &label);
                    }
                }
            }
            faults::clear(&dir);
            if is_over {
                break;
            }
            node = pass_time(&mut random, &dir, node, $met).await;
        }
        let mut client = client_of(&node.1).await.unwrap();
        heal(&node.0).await;
        client.flush(FlushRequest::default()).await.expect(&label);
        let expected: Vec<_> = std::iter::once(9).chain(0..ROWS).collect();
        // A log that began over the rows doesn't have them.
        if $met.lost_logs == lost_before {
            assert_eq!(logged(&index), expected, "{label}");
        }
        assert_eq!(stored(&node.0).await, 1 + ROWS, "{label}");
        node.2.abort();
        std::fs::remove_dir_all(&dir).unwrap();
    }};
}

/// Every row is there once in the end, and each refusal says how many are there already.
/// `FROM` and `SEEDS` choose others.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_repeated_write_is_stored_once_whatever_fails() {
    let number = |name: &str| std::env::var(name).ok().and_then(|it| it.parse().ok());
    let from: u64 = number("FROM").unwrap_or(1);
    let documents = |rows: std::ops::Range<u64>| rows.map(document).collect::<Vec<_>>();
    let vectors = |rows: std::ops::Range<u64>| rows.map(vector).collect::<Vec<_>>();
    let mut met = Met::default();
    for seed in from..from + number("SEEDS").unwrap_or(8) {
        repeats!(add_documents, documents, seed, &mut met);
        repeats!(add_vectors, vectors, seed, &mut met);
        repeats!(ingest_mapped, mapped, seed, &mut met);
    }
    eprintln!("{met:?}");
    let all = [
        met.refused_whole,
        met.refused_in_part,
        met.broken,
        met.lost_answers,
        met.lost_logs,
    ];
    assert!(all.iter().all(|count| *count > 0), "{met:?}");
}

/// Older versions went on without a log after a failure. The next start begins one, which
/// can't tell whether the shard has every row of a call: a call that comes again is refused,
/// and nothing is stored twice.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_that_begins_after_a_loss_knows_no_call() {
    let dir = directory("again-after-loss");
    let index = dir.join("shard");
    let node = open_node(&index).await;
    let documents = |rows: std::ops::Range<u64>| rows.map(document).collect::<Vec<_>>();
    let mut client = client_of(&node.1).await.unwrap();
    let (open, sent) = named(1, 0, documents(0..3));
    drop(open);
    client.add_documents(sent).await.unwrap();
    client.flush(FlushRequest::default()).await.unwrap();
    node.2.abort();
    drop((client, node.0));
    let log = crate::wal::gen_dir(&crate::wal::wal_dir(&index), 0);
    std::fs::rename(&log, log.with_extension("broken")).unwrap();

    let node = open_node(&index).await;
    let mut client = client_of(&node.1).await.unwrap();
    for (number, first_try, is_new) in [(2, 1, false), (3, 0, true), (4, 1, false), (5, 3, true)] {
        let (open, sent) = named(number, first_try, documents(0..3));
        drop(open);
        let answer = client.add_documents(sent).await;
        match is_new {
            true => drop(answer.unwrap()),
            false => assert_eq!(answer.unwrap_err().code(), Code::FailedPrecondition),
        }
    }
    assert_eq!(stored(&node.0).await, 6);
    node.2.abort();
    std::fs::remove_dir_all(&dir).unwrap();
}

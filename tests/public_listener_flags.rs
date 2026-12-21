//! The coordinator listener's request bounds as flags of the real binary.
//! `--max-concurrent-streams` is advertised in the HTTP/2 settings and a
//! stream past it is refused while the others stay open, and
//! `--max-search-message-mib` is the ceiling a query meets on the wire.
//!
//! The stream cap's client writes HTTP/2 frames by hand. A gRPC client
//! library honours the advertised setting and queues the extra call
//! itself, so it can never show the server refusing one.

use std::io::{BufRead, BufReader, Read, Write};
use std::net::TcpStream;
use std::process::{Child, Command, Stdio};
use std::time::Duration;

const BIN: &str = env!("CARGO_BIN_EXE_pipestream-search");
const CAP: u32 = 2;
/// Every blocking read gives up here, so a server that never answers fails
/// the test instead of hanging it. No assertion waits for this to pass.
const WATCHDOG: Duration = Duration::from_secs(60);

const DATA: u8 = 0x0;
const HEADERS: u8 = 0x1;
const RST_STREAM: u8 = 0x3;
const SETTINGS: u8 = 0x4;
const GOAWAY: u8 = 0x7;
const ACK: u8 = 0x1;
const END_STREAM: u8 = 0x1;
const END_HEADERS: u8 = 0x4;
const SETTINGS_MAX_CONCURRENT_STREAMS: u16 = 0x3;
const REFUSED_STREAM: u32 = 0x7;

/// Kills the coordinator when the test ends, however it ends.
struct Coordinator(Child);

impl Drop for Coordinator {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

/// An anonymous coordinator under `flag` on a port the system picked, and
/// that address. Its one node address is never dialled: nothing here runs
/// a query.
fn start_coordinator(flag: &str) -> (Coordinator, String) {
    let mut child = Command::new(BIN)
        .args([
            "--role=coordinator",
            "--coord-listen=127.0.0.1:0",
            "--nodes=127.0.0.1:9",
            flag,
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn pipestream-search");
    let mut stderr = BufReader::new(child.stderr.take().unwrap());
    let coordinator = Coordinator(child);
    let mut seen = String::new();
    loop {
        let mut line = String::new();
        if stderr.read_line(&mut line).unwrap() == 0 {
            panic!("the coordinator exited before it listened:\n{seen}");
        }
        if let Some(rest) = line.strip_prefix("SearchService listening on ") {
            let addr = rest.split_whitespace().next().unwrap().to_string();
            // The coordinator keeps logging; a closed pipe would end it.
            std::thread::spawn(move || std::io::copy(&mut stderr, &mut std::io::sink()));
            return (coordinator, addr);
        }
        seen.push_str(&line);
    }
}

struct Frame {
    kind: u8,
    flags: u8,
    stream: u32,
    payload: Vec<u8>,
}

/// One HTTP/2 connection, a frame at a time.
struct Connection(TcpStream);

impl Connection {
    /// Connect and send the client preface with empty settings.
    fn open(addr: &str) -> Self {
        let stream = TcpStream::connect(addr).unwrap();
        stream.set_read_timeout(Some(WATCHDOG)).unwrap();
        let mut connection = Connection(stream);
        connection
            .0
            .write_all(b"PRI * HTTP/2.0\r\n\r\nSM\r\n\r\n")
            .unwrap();
        connection.send(SETTINGS, 0, 0, &[]);
        connection
    }

    fn send(&mut self, kind: u8, flags: u8, stream: u32, payload: &[u8]) {
        let length = u32::try_from(payload.len()).unwrap().to_be_bytes();
        let mut frame = Vec::with_capacity(9 + payload.len());
        frame.extend_from_slice(&length[1..]);
        frame.extend_from_slice(&[kind, flags]);
        frame.extend_from_slice(&stream.to_be_bytes());
        frame.extend_from_slice(payload);
        self.0.write_all(&frame).unwrap();
    }

    fn read(&mut self) -> Frame {
        let mut head = [0u8; 9];
        self.0
            .read_exact(&mut head)
            .expect("the server sent a frame");
        let length = u32::from_be_bytes([0, head[0], head[1], head[2]]) as usize;
        let mut payload = vec![0u8; length];
        self.0.read_exact(&mut payload).unwrap();
        let frame = Frame {
            kind: head[3],
            flags: head[4],
            stream: u32::from_be_bytes([head[5], head[6], head[7], head[8]]) & 0x7fff_ffff,
            payload,
        };
        assert_ne!(frame.kind, GOAWAY, "the server closed the connection");
        frame
    }

    /// The next frame that answers a request stream: its response head or
    /// its reset. Connection-level frames are passed over.
    fn next_stream_frame(&mut self) -> Frame {
        loop {
            let frame = self.read();
            if frame.stream != 0 && matches!(frame.kind, HEADERS | RST_STREAM) {
                return frame;
            }
        }
    }

    /// Read the server's settings, acknowledge them, and return the
    /// stream cap they advertise.
    fn server_stream_cap(&mut self) -> Option<u32> {
        let settings = loop {
            let frame = self.read();
            if frame.kind == SETTINGS && frame.flags & ACK == 0 {
                break frame;
            }
        };
        self.send(SETTINGS, ACK, 0, &[]);
        let (entries, _) = settings.payload.as_chunks::<6>();
        entries.iter().find_map(|[id_hi, id_lo, value @ ..]| {
            let id = u16::from_be_bytes([*id_hi, *id_lo]);
            (id == SETTINGS_MAX_CONCURRENT_STREAMS).then_some(u32::from_be_bytes(*value))
        })
    }

    /// Open `stream` as a unary search call and leave its request body
    /// unsent, which holds the stream open on the server.
    fn open_call(&mut self, stream: u32) {
        self.send(HEADERS, END_HEADERS, stream, &search_call_head());
    }

    /// End `stream`'s request with no message in it.
    fn end_call(&mut self, stream: u32) {
        self.send(DATA, END_STREAM, stream, &[]);
    }
}

/// A literal header field without indexing, its name taken from the HPACK
/// static table. Every length here fits the one-byte form.
fn literal(block: &mut Vec<u8>, static_name: u8, value: &str) {
    if static_name < 15 {
        block.push(static_name);
    } else {
        block.extend_from_slice(&[0x0f, static_name - 15]);
    }
    block.push(u8::try_from(value.len()).unwrap());
    block.extend_from_slice(value.as_bytes());
}

/// The HPACK block of one gRPC request head, written without the dynamic
/// table or Huffman coding.
fn search_call_head() -> Vec<u8> {
    // Static table entries: 3 is `:method: POST`, 6 is `:scheme: http`.
    let mut block = vec![0x83, 0x86];
    literal(
        &mut block,
        4,
        "/ai.protomolt.search.v1.SearchService/Search",
    );
    literal(&mut block, 1, "localhost");
    literal(&mut block, 31, "application/grpc");
    // `te` is not in the static table: a literal name, then its value.
    block.extend_from_slice(&[0x00, 2, b't', b'e', 8]);
    block.extend_from_slice(b"trailers");
    block
}

#[test]
fn a_stream_past_the_cap_is_refused_and_a_finished_one_frees_its_place() {
    let (_coordinator, addr) = start_coordinator(&format!("--max-concurrent-streams={CAP}"));
    let mut connection = Connection::open(&addr);
    assert_eq!(
        connection.server_stream_cap(),
        Some(CAP),
        "the listener advertises --max-concurrent-streams"
    );
    connection.open_call(1);
    connection.open_call(3);
    connection.open_call(5);
    let refused = connection.next_stream_frame();
    assert_eq!(
        (refused.stream, refused.kind),
        (5, RST_STREAM),
        "the first answer is the refusal of the stream past the cap"
    );
    assert_eq!(
        u32::from_be_bytes(refused.payload[..4].try_into().unwrap()),
        REFUSED_STREAM
    );
    // Ending one admitted call answers it and frees its place.
    connection.end_call(1);
    let answered = connection.next_stream_frame();
    assert_eq!((answered.stream, answered.kind), (1, HEADERS));
    assert_ne!(answered.flags & END_STREAM, 0, "a refusal is one frame");
    connection.open_call(7);
    connection.end_call(7);
    let admitted = connection.next_stream_frame();
    assert_eq!((admitted.stream, admitted.kind), (7, HEADERS));
}

#[tokio::test]
async fn a_query_meets_the_configured_ceiling_on_the_wire() {
    use pipestream_search::pb::search_service_client::SearchServiceClient;
    use pipestream_search::pb::Bm25SearchRequest;

    const MIB: usize = 1024 * 1024;
    let (_coordinator, addr) = start_coordinator("--max-search-message-mib=1");
    let mut client = SearchServiceClient::connect(format!("http://{addr}"))
        .await
        .unwrap();
    // Under the default ceiling, over the configured one.
    let query = Bm25SearchRequest {
        text: "a".repeat(MIB),
        k: 1,
        ..Default::default()
    };
    let error = client.bm25_search(query).await.unwrap_err();
    assert_eq!(error.code(), tonic::Code::OutOfRange, "{error:?}");
    let names = format!("the limit is: {MIB} bytes");
    assert!(error.message().contains(&names), "{}", error.message());
}

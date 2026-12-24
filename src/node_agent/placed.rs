//! Serving shards the worker placed under `--data-dir`, each on a
//! listener of its own.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use crate::node::NodeServiceImpl;

use super::{connections, split_fence, NodeAgent, PlacedShard, ServedShard};

/// A placed shard found at start: its directory name, and its record or
/// the reason it cannot be read.
pub(super) type Scanned = (String, Result<PlacedShard, String>);

/// Whether an entry under `shards/` can be read, or why not.
type Readable = Result<(), String>;

impl NodeAgent {
    /// Reopen and serve every shard the worker placed under the data
    /// directory before (a restart resumes them where they were). A shard
    /// that does not open (an unreadable record or entry, damaged files, a
    /// listener that does not bind) is closed by name ([`Self::closed_shards`])
    /// and the others still open. Fails, opening nothing, on what concerns
    /// the whole data directory: the old shared layout, a shards directory
    /// that cannot be read or holds a file, or a record of another
    /// collection under this root. Returns the shards opened.
    pub async fn open_placed(&self) -> Result<Vec<String>, String> {
        let found = self.scan_placed()?;
        let mut opened = Vec::new();
        for (shard_id, record) in found {
            let placed = match record {
                Ok(placed) => placed,
                Err(reason) => {
                    self.close_shard(&shard_id, reason, None);
                    continue;
                }
            };
            let port = (placed.port != 0).then_some(placed.port);
            if placed.shard_id != shard_id {
                let reason = format!(
                    "its placed.toml names shard {:?}, not the directory's name",
                    placed.shard_id
                );
                self.close_shard(&shard_id, reason, port);
                continue;
            }
            match self.serve_placed(placed).await {
                Ok(_) => opened.push(shard_id),
                Err(reason) => self.close_shard(&shard_id, reason, port),
            }
        }
        Ok(opened)
    }

    /// The placed shards under this agent's root, by directory name, each
    /// with its record or the reason it cannot be read. Fails on what
    /// concerns the whole data directory (see [`Self::open_placed`]).
    pub(super) fn scan_placed(&self) -> Result<Vec<Scanned>, String> {
        let data_dir = &self.inner.config.data_dir;
        super::layout::check_data_dir_layout(data_dir)?;
        let shards = self.root()?.join(super::state::SHARDS_DIR);
        std::fs::create_dir_all(&shards)
            .map_err(|e| format!("create {}: {e}", shards.display()))?;
        let mut found = Vec::new();
        for (dir, readable) in placed_dirs(&shards)? {
            let shard_id = dir
                .file_name()
                .map(|name| name.to_string_lossy().into_owned())
                .unwrap_or_default();
            let record = readable.and_then(|()| match PlacedShard::load(&dir) {
                Ok(Some(placed)) => Ok(placed),
                Ok(None) => Err(format!("{} is gone", PlacedShard::path(&dir).display())),
                Err(error) => Err(error),
            });
            if let Ok(placed) = &record {
                self.refuse_other_collection(&dir, placed)?;
            }
            found.push((shard_id, record));
        }
        found.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(found)
    }

    /// A record of another collection under this agent's root was put
    /// there by hand, and the whole directory is suspect.
    fn refuse_other_collection(
        &self,
        dir: &std::path::Path,
        placed: &PlacedShard,
    ) -> Result<(), String> {
        if placed.collection == self.inner.config.collection {
            return Ok(());
        }
        Err(format!(
            "{} names collection {:?}, but it is under the root of collection {:?}; \
             move it under {}",
            PlacedShard::path(dir).display(),
            placed.collection,
            self.inner.config.collection,
            super::collection_root(&self.inner.config.data_dir, &placed.collection)?
                .join(super::state::SHARDS_DIR)
                .display()
        ))
    }

    /// Open (or create) the placed shard's files and put them on a
    /// listener of their own; idempotent for a shard already served.
    pub(super) async fn serve_placed(&self, mut placed: PlacedShard) -> Result<String, String> {
        if placed.collection != self.inner.config.collection {
            return Err(format!(
                "shard {:?} of collection {:?} cannot be placed by the agent of collection {:?}",
                placed.shard_id, placed.collection, self.inner.config.collection
            ));
        }
        if let Some(shard) = self.shards().get(&placed.shard_id) {
            if shard.placed.is_none() {
                return Err(format!(
                    "shard {:?} is configured statically on node {:?}; the plan cannot place \
                     a copy of it here",
                    placed.shard_id, self.inner.config.node_id
                ));
            }
            return Ok(shard.addr.clone());
        }
        let dir = self.shard_dir(&placed.shard_id)?;
        self.refuse_case_twins(&placed.shard_id)?;
        let node = self.open_placed_node(&placed, &dir)?;
        let listener = self.bind_replica_listener(&placed).await?;
        let bound = listener
            .local_addr()
            .map_err(|e| format!("listener addr: {e}"))?;
        placed.port = bound.port();
        placed.write(&dir)?;
        let scheme = if self.inner.config.tls.is_some() {
            "https"
        } else {
            "http"
        };
        let host = &self.inner.config.advertise_host;
        let addr = format!("{scheme}://{host}:{}", bound.port());
        let connections = connections::ConnectionCloser::new();
        let server = self.spawn_server(node.clone(), connections.incoming(listener))?;
        // After the server, which can refuse: a lane without a shard
        // would hold the port's UDP side for the life of the process.
        let signal_lane = node.spawn_floor_listener(bound);
        eprintln!(
            "node {:?}: shard {:?} placed at {addr} ({})",
            self.inner.config.node_id,
            placed.shard_id,
            dir.display()
        );
        let shard = ServedShard {
            shard_id: placed.shard_id.clone(),
            node,
            addr: addr.clone(),
            hash_range: Some((placed.hash_lo, placed.hash_hi)),
            placed: Some(placed),
            server: Some(server),
            connections: Some(connections),
            signal_lane,
        };
        self.reopened(&shard.shard_id);
        self.shards().insert(shard.shard_id.clone(), shard);
        Ok(addr)
    }

    /// The placed shard's node, opened from the template configuration
    /// with its own index path, slot offset, collection, and WAL.
    fn open_placed_node(
        &self,
        placed: &PlacedShard,
        dir: &std::path::Path,
    ) -> Result<NodeServiceImpl, String> {
        let mut config = self.inner.config.template.clone();
        config.index_path = Some(dir.join("shard"));
        config.slot_offset = placed.slot_offset;
        config.slot_limit = placed.slot_limit;
        config.collection = placed.collection.clone();
        config.wal = true;
        // The agent creates a placed shard's log under the collection's
        // name, so a log naming none under a named root was put there by
        // hand, and adopting it would claim it for this collection.
        if !placed.collection.is_empty() {
            if let Some(log) = crate::node::unnamed_log(&dir.join("shard"))? {
                return Err(format!(
                    "WAL at {} names no collection, but it is under the root of collection \
                     {:?}; a placed shard's log always names its collection",
                    log.display(),
                    placed.collection
                ));
            }
        }
        std::fs::create_dir_all(dir).map_err(|e| format!("create {}: {e}", dir.display()))?;
        let node = NodeServiceImpl::open(config, self.inner.config.phrase_index.clone())?
            .with_flush_notify(Arc::clone(&self.inner.flush_notify));
        let data_dir = &self.inner.config.data_dir;
        if let Some(reason) = split_fence(data_dir, &placed.collection, &placed.shard_id)? {
            node.fence_ingest(reason);
        }
        Ok(node)
    }

    /// The shard's listener: on the port it bound before, else on the
    /// lowest port at or above the configured base that no shard of this
    /// agent holds and that binds (or on any, when the base port is 0). A
    /// port something else holds, another collection's agent on this node
    /// or another process, is passed over.
    async fn bind_replica_listener(
        &self,
        placed: &PlacedShard,
    ) -> Result<tokio::net::TcpListener, String> {
        let base = self.inner.config.replica_listen;
        let refusal = |port: u16, error: std::io::Error| {
            format!(
                "bind replica listener {}:{port} for shard {:?}: {error}",
                base.ip(),
                placed.shard_id
            )
        };
        if placed.port != 0 || base.port() == 0 {
            return tokio::net::TcpListener::bind(SocketAddr::new(base.ip(), placed.port))
                .await
                .map_err(|error| refusal(placed.port, error));
        }
        let mut held = self.listener_ports();
        held.extend(self.reserved_ports(&placed.shard_id));
        for port in (base.port()..=u16::MAX).filter(|port| !held.contains(port)) {
            match tokio::net::TcpListener::bind(SocketAddr::new(base.ip(), port)).await {
                Ok(listener) => return Ok(listener),
                Err(error) if error.kind() == std::io::ErrorKind::AddrInUse => {}
                Err(error) => return Err(refusal(port, error)),
            }
        }
        Err(format!(
            "bind replica listener for shard {:?}: every port from {} up is in use",
            placed.shard_id,
            base.port()
        ))
    }

    /// The listener ports of this agent's served shards, placed and
    /// configured. A dropped shard is not among them: its port is free.
    fn listener_ports(&self) -> BTreeSet<u16> {
        self.shards()
            .values()
            .filter_map(|shard| listener_port(&shard.addr))
            .collect()
    }

    fn spawn_server(
        &self,
        node: NodeServiceImpl,
        incoming: impl tokio_stream::Stream<Item = std::io::Result<connections::ClosableStream>>
            + Send
            + 'static,
    ) -> Result<tokio::task::JoinHandle<()>, String> {
        let max = self.inner.config.max_message_bytes;
        let builder = match &self.inner.config.tls {
            None => tonic::transport::Server::builder(),
            #[cfg(feature = "tls")]
            Some(tls) => tonic::transport::Server::builder()
                .tls_config(tls.server_config(true)?)
                .map_err(|e| format!("replica listener TLS: {e}"))?,
            #[cfg(not(feature = "tls"))]
            Some(_) => return Err("this build has no TLS support (feature `tls` is off)".into()),
        };
        let server = builder
            .initial_stream_window_size(crate::H2_STREAM_WINDOW)
            .initial_connection_window_size(crate::H2_CONN_WINDOW)
            .add_service(NodeServiceImpl::into_server(node, max))
            .serve_with_incoming(incoming);
        Ok(tokio::spawn(async move {
            if let Err(e) = server.await {
                eprintln!("replica listener ended: {e}");
            }
        }))
    }

    /// Stop serving a removed placed shard and delete its directory. Its
    /// listener, its accepted connections and its signal lane are closed
    /// when this returns, so the next shard can take both sockets of its
    /// port at once, and a client connected before the drop gets a
    /// transport error rather than an answer from the dropped shard.
    pub(super) async fn remove_placed(
        &self,
        shard: ServedShard,
        shard_id: &str,
    ) -> Result<PathBuf, String> {
        if let Some(connections) = &shard.connections {
            connections.close();
        }
        for task in [shard.server, shard.signal_lane].into_iter().flatten() {
            task.abort();
            // The aborted task owns its socket, which is closed once the
            // task has ended (aborted, or already over after a panic).
            let _ = task.await;
        }
        drop(shard.node);
        let dir = self.shard_dir(shard_id)?;
        std::fs::remove_dir_all(&dir).map_err(|e| format!("remove {}: {e}", dir.display()))?;
        Ok(dir)
    }
}

impl NodeAgent {
    /// A new placement fails when its shard id, or the agent's
    /// collection name, differs from another on this node only by letter
    /// case.
    fn refuse_case_twins(&self, shard_id: &str) -> Result<(), String> {
        let config = &self.inner.config;
        if !config.collection.is_empty() {
            let named = config.data_dir.join(super::state::NAMED_ROOTS);
            super::state::refuse_case_twin(&named, &config.collection, "collection")?;
        }
        let shards = self.root()?.join(super::state::SHARDS_DIR);
        super::state::refuse_case_twin(&shards, shard_id, "shard id")
    }
}

/// The directories under `shards` that hold a placed record, each with
/// whether it can be read. An entry that cannot be read (a dangling link,
/// as a disk that is not mounted leaves) is a shard that cannot open, and
/// is closed by name. A file under `shards` is not a shard and fails the
/// open. A directory without a record is a placement that stopped before
/// writing it, and is passed over as before.
fn placed_dirs(shards: &std::path::Path) -> Result<Vec<(PathBuf, Readable)>, String> {
    let mut dirs = Vec::new();
    for entry in std::fs::read_dir(shards).map_err(|e| format!("read {}: {e}", shards.display()))? {
        let path = entry
            .map_err(|e| format!("read {}: {e}", shards.display()))?
            .path();
        let meta = match std::fs::metadata(&path) {
            Ok(meta) => meta,
            Err(error) => {
                let reason = format!(
                    "placed shard entry {} cannot be read: {error}",
                    path.display()
                );
                dirs.push((path, Err(reason)));
                continue;
            }
        };
        if !meta.is_dir() {
            return Err(format!(
                "placed shard entry {} is not a directory; only shard directories belong \
                 under {}",
                path.display(),
                shards.display()
            ));
        }
        if PlacedShard::path(&path).exists() {
            dirs.push((path, Ok(())));
        } else {
            eprintln!(
                "{}: no placed record (a placement that stopped before writing it); not opened",
                path.display()
            );
        }
    }
    Ok(dirs)
}

/// The port of a listener address (`http(s)://host:port`).
pub(super) fn listener_port(addr: &str) -> Option<u16> {
    addr.rsplit_once(':')?.1.parse().ok()
}

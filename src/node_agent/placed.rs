//! Serving shards the worker placed under `--data-dir`, each on a
//! listener of its own.

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::Arc;

use crate::node::NodeServiceImpl;

use super::{connections, NodeAgent, PlacedShard, ServedShard};

impl NodeAgent {
    /// Reopen and serve every shard the worker placed under the data
    /// directory before (a restart resumes them where they were).
    pub async fn open_placed(&self) -> Result<Vec<String>, String> {
        let data_dir = &self.inner.config.data_dir;
        refuse_shared_layout(data_dir)?;
        let shards = self.root()?.join(super::state::SHARDS_DIR);
        std::fs::create_dir_all(&shards)
            .map_err(|e| format!("create {}: {e}", shards.display()))?;
        let mut opened = Vec::new();
        let mut entries: Vec<PathBuf> = std::fs::read_dir(&shards)
            .map_err(|e| format!("read {}: {e}", shards.display()))?
            .flatten()
            .map(|entry| entry.path())
            .filter(|path| PlacedShard::path(path).exists())
            .collect();
        entries.sort();
        for dir in entries {
            let placed = PlacedShard::load(&dir)?.expect("checked above");
            if placed.collection != self.inner.config.collection {
                return Err(format!(
                    "{} names collection {:?}, but it is under the root of collection {:?}; \
                     move it under {}",
                    PlacedShard::path(&dir).display(),
                    placed.collection,
                    self.inner.config.collection,
                    super::collection_root(data_dir, &placed.collection)?
                        .join(super::state::SHARDS_DIR)
                        .display()
                ));
            }
            self.serve_placed(placed).await?;
            opened.push(
                dir.file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_default(),
            );
        }
        Ok(opened)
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
        Ok(
            NodeServiceImpl::open(config, self.inner.config.phrase_index.clone())?
                .with_flush_notify(Arc::clone(&self.inner.flush_notify)),
        )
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
        let held = self.listener_ports();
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

/// Fail the start of an agent whose data directory still holds the
/// layout in which every collection's shards sat directly under it
/// (`<data-dir>/<shard_id>/placed.toml`, `<data-dir>/<shard_id>.split`,
/// `<data-dir>/retired`): collections that both had a shard of one id
/// shared its files. Nothing is moved here; the error says where each
/// directory goes, and the operator moves it.
fn refuse_shared_layout(data_dir: &std::path::Path) -> Result<(), String> {
    use super::state::{NAMED_ROOTS, UNNAMED_ROOT};
    let entries = match std::fs::read_dir(data_dir) {
        Ok(entries) => entries,
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => return Ok(()),
        Err(error) => return Err(format!("read data dir {}: {error}", data_dir.display())),
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.map_err(|e| format!("read data dir {}: {e}", data_dir.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        let is_dir = entry
            .file_type()
            .map_err(|e| format!("read data dir {}: {e}", data_dir.display()))?
            .is_dir();
        if name == UNNAMED_ROOT || name == NAMED_ROOTS || !is_dir {
            continue;
        }
        found.extend(old_layout_moves(data_dir, &name)?);
    }
    if found.is_empty() {
        return Ok(());
    }
    found.sort();
    Err(format!(
        "data dir {} holds placed shards in the old shared layout; each collection now keeps \
         its files under {}/<name> ({} for the unnamed collection). Stop the node and move: \
         {}",
        data_dir.display(),
        data_dir.join(NAMED_ROOTS).display(),
        data_dir.join(UNNAMED_ROOT).display(),
        found.join("; ")
    ))
}

/// The moves for one directory `name` of the old shared layout: a placed
/// shard, a split's staging (`<id>.split`), or the markers of retired
/// configured shards, each marker on its own. Empty for a directory of
/// none of these.
fn old_layout_moves(data_dir: &std::path::Path, name: &str) -> Result<Vec<String>, String> {
    use super::state::{RETIRED_DIR, SHARDS_DIR, SPLITS_DIR};
    let path = data_dir.join(name);
    if let Some(placed) = PlacedShard::load(&path)? {
        let to = super::collection_root(data_dir, &placed.collection)?
            .join(SHARDS_DIR)
            .join(&placed.shard_id);
        return Ok(vec![format!("{} -> {}", path.display(), to.display())]);
    }
    if let Some(shard_id) = name.strip_suffix(".split") {
        let to = old_layout_target(data_dir, shard_id, SPLITS_DIR)?;
        return Ok(vec![format!("{} -> {to}", path.display())]);
    }
    if name != RETIRED_DIR {
        return Ok(Vec::new());
    }
    let mut moves = Vec::new();
    for marker in std::fs::read_dir(&path).map_err(|e| format!("read {}: {e}", path.display()))? {
        let marker = marker.map_err(|e| format!("read {}: {e}", path.display()))?;
        let shard_id = marker.file_name().to_string_lossy().into_owned();
        let to = old_layout_target(data_dir, &shard_id, RETIRED_DIR)?;
        moves.push(format!("{} -> {to}", marker.path().display()));
    }
    Ok(moves)
}

/// Where the split staging or retired marker of `shard_id` goes, under
/// `kind` of its collection's root. The old files do not name a
/// collection, so it is read from the split's shards: the source when it
/// was placed here, else a child the split placed here. With neither,
/// the text says how the operator finds it.
fn old_layout_target(
    data_dir: &std::path::Path,
    shard_id: &str,
    kind: &str,
) -> Result<String, String> {
    let mut candidates = vec![shard_id.to_string()];
    if let Some(split) = super::SplitState::load(&data_dir.join(format!("{shard_id}.split")))? {
        candidates.extend(split.children.into_iter().map(|child| child.shard_id));
    }
    for candidate in candidates {
        let dir = data_dir.join(&candidate);
        if dir == data_dir || !dir.starts_with(data_dir) {
            continue;
        }
        if let Some(placed) = PlacedShard::load(&dir)? {
            let root = super::collection_root(data_dir, &placed.collection)?;
            return Ok(root.join(kind).join(shard_id).display().to_string());
        }
    }
    Ok(format!(
        "<root of the collection of shard {shard_id:?}>/{kind}/{shard_id} (no placed shard \
         here names it: it is the collection this node's configuration gives shard \
         {shard_id:?}, or the control plane's map shows)"
    ))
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

/// The port of a listener address (`http(s)://host:port`).
pub(super) fn listener_port(addr: &str) -> Option<u16> {
    addr.rsplit_once(':')?.1.parse().ok()
}

//! Serving shards the worker placed under `--data-dir`, each on a
//! listener of its own.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::node::NodeServiceImpl;

use super::closed::ClosedShard;
use super::files::{create_dir_durably, move_to, remove_dir};
use super::split::restore_placed_fences;
use super::{connections, NodeAgent, PlacedShard, ServedShard};

/// How often a node says that it waits for work on a removed shard.
const TELL_EVERY: Duration = Duration::from_secs(30);

impl NodeAgent {
    /// Place a shard: [`Self::serve`] it, unless one of that name is closed.
    pub(super) async fn serve_placed(&self, placed: PlacedShard) -> Result<String, String> {
        self.check_not_closed(&placed.shard_id)?;
        let served = self.serve(placed).await;
        served.map_err(|closed| closed.reason)
    }

    /// Open (or create) the placed shard's files and put them on a
    /// listener of their own; idempotent for a shard already served.
    pub(super) async fn serve(&self, mut placed: PlacedShard) -> Result<String, ClosedShard> {
        if placed.collection != self.inner.config.collection {
            return Err(format!(
                "shard {:?} of collection {:?} cannot be placed by the agent of collection {:?}",
                placed.shard_id, placed.collection, self.inner.config.collection
            )
            .into());
        }
        if let Some(shard) = self.shards().get(&placed.shard_id) {
            if shard.placed.is_none() {
                return Err(format!(
                    "shard {:?} is configured statically on node {:?}; the plan cannot place \
                     a copy of it here",
                    placed.shard_id, self.inner.config.node_id
                )
                .into());
            }
            return Ok(shard.addr.clone());
        }
        let dir = self.shard_dir(&placed.shard_id)?;
        self.refuse_case_twins(&placed.shard_id)?;
        self.forget_removal(&placed.shard_id)?;
        if placed.port != 0 {
            // Before the files, which can take long to open for nothing.
            drop(self.bind_replica_listener(&placed).await?);
        }
        let node = self.open_placed_node(&placed, &dir)?;
        restore_placed_fences(&self.inner.config.data_dir, &placed, &node);
        node.go_by_grants(&placed.shard_id, &self.inner.grants);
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
        let restoration = node.spawn_row_restoration();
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
            restoration,
        };
        self.shards().insert(shard.shard_id.clone(), shard);
        Ok(addr)
    }

    /// The placed shard's node, opened from the template configuration
    /// with its own index path, slot offset, collection, and WAL.
    fn open_placed_node(
        &self,
        placed: &PlacedShard,
        dir: &Path,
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
        let server = crate::http2::serving(builder, self.inner.config.keepalive)
            .add_service(NodeServiceImpl::into_server(node, max))
            .serve_with_incoming(incoming);
        Ok(tokio::spawn(async move {
            if let Err(e) = server.await {
                eprintln!("replica listener ended: {e}");
            }
        }))
    }

    /// Stop serving a removed placed shard, and delete its directory and the
    /// records of its split, which has ended without its source, and its move.
    pub(super) async fn remove_placed(
        &self,
        shard: ServedShard,
        shard_id: &str,
    ) -> Result<PathBuf, String> {
        let removed = self.move_away(shard, shard_id).await?;
        self.record_removal(shard_id)?;
        remove_dir(&self.split_dir(shard_id)?)?;
        self.forget_move(shard_id)?;
        remove_dir(&removed)?;
        self.shard_dir(shard_id)
    }

    /// Stop serving a placed shard and take its directory out of its place in
    /// one step, so that a delete which stops half way leaves nothing that a
    /// start would serve. What the shard still writes ends first, since it
    /// would come after the delete, or into the shard that gets the place next.
    /// Returns what is to delete.
    pub(super) async fn move_away(
        &self,
        shard: ServedShard,
        shard_id: &str,
    ) -> Result<PathBuf, String> {
        shard.stop_for_good(shard_id).await;
        let dir = self.shard_dir(shard_id)?;
        let rest = self.root()?.join(super::state::REMOVED_DIR);
        create_dir_durably(&rest)?;
        let removed = rest.join(shard_id);
        remove_dir(&removed)?;
        move_to(&dir, &removed)?;
        crate::postings::fsync_parent(&dir)
            .map_err(|e| format!("fsync the place of {}: {e}", dir.display()))?;
        Ok(removed)
    }
}

impl ServedShard {
    /// [`Self::stop`], and wait until nothing holds the shard any more. The
    /// caller must not hold it either.
    pub(super) async fn stop_for_good(self, shard_id: &str) {
        let released = self.node.state.released();
        self.stop().await;
        tokio::pin!(released);
        let mut waited = Duration::ZERO;
        while tokio::time::timeout(TELL_EVERY, &mut released)
            .await
            .is_err()
        {
            waited += TELL_EVERY;
            eprintln!(
                "shard {shard_id:?} is not served any more, and its files stay until what still \
                 works on them has ended ({} s so far)",
                waited.as_secs()
            );
        }
    }

    /// Stop serving a shard that was taken out of the served ones. Its
    /// listener, its accepted connections and its signal lane are closed
    /// when this returns, so the next shard can take both sockets of its
    /// port at once, and a client connected before gets a transport error
    /// rather than an answer from the shard that is gone.
    pub(super) async fn stop(self) {
        if let Some(connections) = &self.connections {
            connections.close();
        }
        let tasks = [self.server, self.signal_lane, self.restoration];
        for task in tasks.into_iter().flatten() {
            task.abort();
            // The aborted task owns its socket, which is closed once the
            // task has ended (aborted, or already over after a panic).
            let _ = task.await;
        }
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

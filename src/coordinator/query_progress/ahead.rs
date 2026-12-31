//! A query that searches at the versions its shards told last, while it asks whether
//! they are still there. When they are, it has saved the wait for that answer.
//! Otherwise that search is dropped, and the query runs at the versions it now heard.

use std::future::Future;

use super::super::request_scope::RequestScope;
use super::last_look::{Look, Versions};
use super::*;

type Answer = Result<crate::pb::QueryResponse, Status>;

/// The query at the versions of a look, apart from the request until they stand.
struct Ahead {
    look: Look,
    reader: CoordinatorServiceImpl,
    scope: Arc<RequestScope>,
    /// The rows it finds on its way, which no client may see yet.
    progress: Option<watch::Receiver<Option<QueryProgress>>>,
}

impl Ahead {
    /// The answer of `run`, whose versions stand: from here on what it finds is shown.
    async fn shown_by(
        &mut self,
        publisher: Option<&QueryProgressPublisher>,
        run: impl Future<Output = Answer>,
    ) -> Answer {
        let (Some(publisher), Some(found)) = (publisher, &mut self.progress) else {
            return run.await;
        };
        let mut reader = self.reader.clone();
        reader.query_progress = None;
        publisher.reads_with(reader);
        let show = |found: &mut watch::Receiver<Option<QueryProgress>>| {
            let next = found.borrow_and_update().clone();
            if next.is_some() {
                publisher.sender.send_replace(next);
            }
        };
        tokio::pin!(run);
        show(found);
        loop {
            tokio::select! {
                biased;
                changed = found.changed() => match changed {
                    Ok(()) => show(found),
                    Err(_) => return run.await,
                },
                answer = &mut run => return answer,
            }
        }
    }
}

impl CoordinatorServiceImpl {
    /// This request at the versions its shards are at, what it is to check when one of
    /// them named no rows, and the answer of `run` when it was found at them already.
    ///
    /// `run` starts at the versions told last when they held still, unless the query
    /// needs more from a shard than its version before it can search. Its answer counts
    /// only when every shard, asked after the query arrived, says that it is the same
    /// copy in the same life at the same version. `resumed` tells a query whose cursor
    /// names its versions, `dense` one that plans a vector clause.
    pub(super) async fn pin_or_run_ahead<Run: Future<Output = Answer>>(
        &self,
        dense: bool,
        resumed: bool,
        run: impl FnOnce(Self, Versions) -> Run,
    ) -> Result<(Self, Versions, Option<Answer>), Status> {
        let guessed = self.last_looks.steady().filter(|_| !resumed);
        let ahead = guessed.and_then(|look| self.ahead_at(look, dense));
        let Some(mut ahead) = ahead.filter(|_| self.last_looks.pay()) else {
            let (pinned, reads) = self.look(dense).await?;
            return Ok((pinned, reads, None));
        };
        let scope = Arc::clone(&ahead.scope);
        let _results = scope.until_answered();
        let mut run = Box::pin(run(ahead.reader.clone(), ahead.look.versions.clone()));
        let mut looking = Box::pin(self.look(dense));
        let mut answer = None;
        let (pinned, reads) = loop {
            tokio::select! {
                biased;
                looked = &mut looking => break looked?,
                found = &mut run, if answer.is_none() => answer = Some(found),
            }
        };
        let stands = self.told_as_before(&ahead.look, dense, &pinned, &reads);
        crate::metrics::record_query_ahead(!stands);
        if !stands {
            // Dropped here, it stops on the shards before the query asks them again.
            return Ok((pinned, reads, None));
        }
        self.last_looks.pay_back();
        let publisher = self.query_progress.as_deref();
        let answer = match answer {
            Some(found) => ahead.shown_by(publisher, std::future::ready(found)).await,
            None => ahead.shown_by(publisher, run).await,
        };
        self.entered()?.take_over(&scope);
        Ok((pinned, reads, Some(answer)))
    }

    /// Pin what the shards tell now, and note it for the next query.
    async fn look(&self, dense: bool) -> Result<(Self, Versions), Status> {
        let looked = self.pin_for_plan(dense).await;
        let told = looked.as_ref().ok().and_then(|(pinned, reads)| {
            pinned.told_by_every_shard(self).then(|| Look {
                versions: reads.clone(),
                backends: pinned.backends_at_pin.clone(),
            })
        });
        self.last_looks.heard(told);
        looked
    }

    /// Whether each shard that `asked` asks told this pinned request its version
    /// itself, with the rows it stands for, and nothing was amiss.
    fn told_by_every_shard(&self, asked: &Self) -> bool {
        let silent = self.unheard.as_deref();
        silent.is_none_or(|unheard| unheard.iter().all(Option::is_none))
            && self.node_addrs == asked.node_addrs
            && self.names_pinned_rows()
            && self
                .request_scope
                .as_ref()
                .is_some_and(|it| it.untroubled())
    }

    /// Whether `pinned` with its `reads` heard what `look` did.
    fn told_as_before(&self, look: &Look, dense: bool, pinned: &Self, reads: &Versions) -> bool {
        let backends = (&look.backends, &pinned.backends_at_pin);
        pinned.told_by_every_shard(self)
            && look.versions == *reads
            && (!dense || matches!(backends, (Some(then), Some(now)) if now.agree_with(then)))
    }

    /// This request at the versions of `look`, when it can search there.
    fn ahead_at(&self, look: Look, dense: bool) -> Option<Ahead> {
        let mut told = look.versions.iter().map(|(address, _)| address);
        let same_copies = told.by_ref().eq(&self.node_addrs);
        let ready = same_copies
            && (look.backends.is_some() || !dense)
            && self.lookups_for(true).is_empty()
            && !self.has_clustered_vectors();
        let scope = self.request_scope.as_ref()?;
        if !ready || !scope.untroubled() {
            return None;
        }
        let scope = Arc::new(scope.run_ahead());
        let mut reader = self.at_versions(&look.versions);
        reader.request_scope = Some(Arc::clone(&scope));
        reader.backends_at_pin = look.backends.clone().filter(|_| dense);
        reader.reads_at_pin = true;
        let progress = self.query_progress.is_some().then(|| {
            let (sender, found) = watch::channel(None);
            reader = reader.clone().with_query_progress(sender);
            found
        });
        Some(Ahead {
            look,
            reader,
            scope,
            progress,
        })
    }
}

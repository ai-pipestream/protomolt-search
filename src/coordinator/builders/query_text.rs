//! What a coordinator reads in the text of a query, and by which clock.

use std::time::SystemTime;

use super::*;
use crate::turbo_bridge::query_reader::{QueryMoment, QueryReader};
use crate::turbo_bridge::NlpColumnSpec;

impl CoordinatorServiceImpl {
    /// Read filters and synonyms from the text of a query, the filters for
    /// `columns`. `new_builder` makes the analyzer's configuration, and the
    /// coordinator adds the moment that "today" and "last week" count from:
    /// the start of the query by [`Self::with_query_clock`], in UTC. Fails
    /// when the configuration is not a usable one.
    pub fn with_one_pass_query(
        mut self,
        new_builder: impl Fn() -> turbo_client::OnePassQueryBuilder + Send + Sync + 'static,
        columns: NlpColumnSpec,
    ) -> Result<Self, Status> {
        let reader = QueryReader::new(new_builder, columns, (self.query_clock)().into())?;
        self.one_pass_query = Some(Arc::new(reader));
        Ok(self)
    }

    pub(crate) fn one_pass_query(&self) -> Option<&QueryReader> {
        self.one_pass_query.as_deref()
    }

    /// The clock that tells when a query runs. The system's unless set.
    pub fn with_query_clock(
        mut self,
        clock: impl Fn() -> SystemTime + Send + Sync + 'static,
    ) -> Self {
        self.query_clock = Arc::new(clock);
        self
    }

    /// The moment of a query that starts now, if its text is read for filters.
    /// Nothing else depends on the time.
    pub(crate) fn query_moment(&self) -> Option<QueryMoment> {
        self.one_pass_query
            .is_some()
            .then(|| (self.query_clock)().into())
    }
}

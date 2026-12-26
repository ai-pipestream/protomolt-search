//! Reads the filters in the text of a query, dates such as "last week"
//! against the moment the query runs at.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{SystemTime, UNIX_EPOCH};

use tonic::Status;
use turbo_client::{
    OnePassQueryAnalyzer, OnePassQueryBuilder, OnePassQueryPlan, StructuredFilterPayload,
};
use turbo_query::{Date, DateTime, Origin, TimeGrain};

use super::NlpColumnSpec;

/// The moment a query runs at, in whole seconds since 1970 in UTC. The
/// coordinator reads its clock once per query, and the pages after the first
/// take the first page's moment from their cursor.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct QueryMoment(pub(crate) i64);

impl From<SystemTime> for QueryMoment {
    fn from(time: SystemTime) -> Self {
        let seconds = |span: std::time::Duration| i64::try_from(span.as_secs()).unwrap_or(i64::MAX);
        Self(match time.duration_since(UNIX_EPOCH) {
            Ok(since) => seconds(since),
            Err(before) => -seconds(before.duration()),
        })
    }
}

/// Makes the builder every analyzer of a [`QueryReader`] comes from.
type NewBuilder = Box<dyn Fn() -> OnePassQueryBuilder + Send + Sync>;

/// The one-pass query analyzer of a coordinator and the columns its filters
/// are for.
///
/// An analyzer reads relative dates against the moment it was built for, and
/// building one takes far longer than reading a query. One for a day serves
/// every query of that day but those that count in hours, minutes or seconds,
/// so the ones of the last [`KEPT_DAYS`] days asked for are kept.
pub(crate) struct QueryReader {
    new_builder: NewBuilder,
    pub(crate) columns: NlpColumnSpec,
    /// The day asked for last comes first.
    days: Mutex<Vec<Arc<DayAnalyzer>>>,
}

/// Today, and yesterday for the later pages of what was asked before midnight.
const KEPT_DAYS: usize = 2;

struct DayAnalyzer {
    day: Date,
    analyzer: OnePassQueryAnalyzer,
}

impl QueryReader {
    /// Fails when `new_builder` or `columns` is no usable configuration.
    pub(crate) fn new(
        new_builder: impl Fn() -> OnePassQueryBuilder + Send + Sync + 'static,
        columns: NlpColumnSpec,
        now: QueryMoment,
    ) -> Result<Self, Status> {
        columns.validate()?;
        let new_builder: NewBuilder = Box::new(new_builder);
        let today = DayAnalyzer::build(&new_builder, date_time(now)?.date())?;
        Ok(Self {
            new_builder,
            columns,
            days: Mutex::new(vec![Arc::new(today)]),
        })
    }

    /// Read `text` as asked at `moment`.
    pub(crate) fn read(&self, text: &str, moment: QueryMoment) -> Result<OnePassQueryPlan, Status> {
        let now = date_time(moment)?;
        let plan = analyze(&self.of_day(now.date())?.analyzer, text)?;
        if plan
            .filters
            .iter()
            .any(|f| counts_from_the_time(&f.payload))
        {
            return analyze(&build(&self.new_builder, now)?, text);
        }
        Ok(plan)
    }

    /// The analyzer for `day`, which becomes the day asked for last.
    fn of_day(&self, day: Date) -> Result<Arc<DayAnalyzer>, Status> {
        let kept = self.days().iter().find(|kept| kept.day == day).cloned();
        let analyzer = match kept {
            Some(kept) => kept,
            None => Arc::new(DayAnalyzer::build(&self.new_builder, day)?),
        };
        let mut days = self.days();
        if days.first().is_none_or(|last| last.day != day) {
            days.retain(|kept| kept.day != day);
            days.insert(0, Arc::clone(&analyzer));
            days.truncate(KEPT_DAYS);
        }
        Ok(analyzer)
    }

    fn days(&self) -> MutexGuard<'_, Vec<Arc<DayAnalyzer>>> {
        self.days.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl DayAnalyzer {
    /// Reads as at noon. Midnight is the one moment of December 31 at which
    /// "December 31" can only be that day; after it the phrase is as unclear
    /// as "Monday", and it is better unclear for all of the day.
    fn build(new_builder: &NewBuilder, day: Date) -> Result<Self, Status> {
        let noon = DateTime::midnight(day).plus_seconds(12 * 60 * 60);
        let noon = noon.ok_or_else(|| Status::internal(format!("{day} has no noon")))?;
        let analyzer = build(new_builder, noon)?;
        Ok(Self { day, analyzer })
    }
}

fn build(new_builder: &NewBuilder, now: DateTime) -> Result<OnePassQueryAnalyzer, Status> {
    new_builder()
        .with_reference_datetime(now)
        .build()
        .map_err(|error| Status::internal(format!("build the query analyzer: {error}")))
}

fn analyze(analyzer: &OnePassQueryAnalyzer, text: &str) -> Result<OnePassQueryPlan, Status> {
    analyzer
        .analyze(text)
        .map_err(|error| crate::analyzer::analysis_error_status("one-pass query analysis", &error))
}

fn date_time(moment: QueryMoment) -> Result<DateTime, Status> {
    DateTime::from_local_seconds(moment.0).ok_or_else(|| {
        Status::internal(format!(
            "no date is {} seconds from 1970; the clock of this coordinator is wrong",
            moment.0
        ))
    })
}

/// Whether a phrase counts from the time of day ("2 hours ago"), which the
/// analyzer of the whole day does not know.
fn counts_from_the_time(payload: &StructuredFilterPayload) -> bool {
    match payload {
        StructuredFilterPayload::Temporal(t) => {
            t.origin == Origin::Relative && t.grain < TimeGrain::Day
        }
        _ => false,
    }
}

#[cfg(test)]
#[path = "query_reader_tests.rs"]
mod tests;

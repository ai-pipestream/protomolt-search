//! What one public request asks of its own execution, resolved against the
//! coordinator's configured defaults and the caller's gRPC deadline.

use std::time::Duration;

use tonic::Status;

use crate::query_status::MAX_TIMEOUT_MS;

/// The most time held back from the fan-outs of a request for assembling
/// its response; a short request holds back a tenth of its budget instead.
pub(crate) const ASSEMBLY_RESERVE: Duration = Duration::from_millis(500);

/// The most a relay keeps back of the time its parent waits; of a short wait it
/// keeps back an eighth instead.
const RELAY_RESERVE: Duration = Duration::from_secs(1);

/// The budget of a request that has no limit but its caller's deadline.
const LONGEST_BUDGET: Duration = Duration::from_millis(MAX_TIMEOUT_MS as u64);

/// What a request asks of its own execution. An absent field takes the
/// coordinator's configured value.
#[derive(Clone, Copy, Debug, Default)]
pub(crate) struct RequestAsks {
    pub(crate) allow_partial_results: Option<bool>,
    pub(crate) shard_timeout_ms: Option<u32>,
    pub(crate) query_timeout_ms: Option<u32>,
    /// The query timeout, which is for searches, does not bound this request: only the
    /// caller's gRPC deadline does.
    pub(crate) without_query_timeout: bool,
    pub(crate) include_shard_stats: bool,
    /// A request that resumes from a cursor is strict: a page of a partial
    /// answer cannot be continued.
    pub(crate) has_cursor: bool,
}

/// A request's resolved policy.
#[derive(Clone, Copy, Debug)]
pub(crate) struct RequestPolicy {
    pub(crate) allow_partial: bool,
    pub(crate) include_shard_stats: bool,
    pub(crate) shard_timeout: Duration,
    /// The whole request's budget: the query timeout, or the caller's
    /// shorter gRPC deadline.
    pub(crate) budget: Duration,
    /// The part of the budget no fan-out may use: the response is made in it.
    reserve: Duration,
    /// As [`RequestAsks::without_query_timeout`].
    pub(crate) without_query_timeout: bool,
}

fn timeout_of(asked: Option<u32>, configured: Duration, name: &str) -> Result<Duration, Status> {
    match asked {
        None => Ok(configured),
        Some(ms) if (1..=MAX_TIMEOUT_MS).contains(&ms) => Ok(Duration::from_millis(u64::from(ms))),
        Some(ms) => Err(Status::invalid_argument(format!(
            "{name} must be 1 to {MAX_TIMEOUT_MS}, got {ms}"
        ))),
    }
}

impl RequestPolicy {
    /// Resolve a request's asks against the coordinator's configured
    /// defaults and the caller's gRPC deadline.
    pub(crate) fn resolve(
        asks: RequestAsks,
        defaults: super::FanoutLimits,
        allow_partial_default: bool,
        grpc_budget: Option<Duration>,
    ) -> Result<Self, Status> {
        let shard_timeout = timeout_of(
            asks.shard_timeout_ms,
            defaults.shard_timeout,
            "shard_timeout_ms",
        )?;
        let query_timeout = if asks.without_query_timeout {
            LONGEST_BUDGET
        } else {
            timeout_of(
                asks.query_timeout_ms,
                defaults.query_timeout,
                "query_timeout_ms",
            )?
        };
        let budget = grpc_budget.map_or(query_timeout, |grpc| grpc.min(query_timeout));
        Ok(Self {
            allow_partial: !asks.has_cursor
                && asks.allow_partial_results.unwrap_or(allow_partial_default),
            include_shard_stats: asks.include_shard_stats,
            shard_timeout,
            budget,
            reserve: (budget / 10).min(ASSEMBLY_RESERVE),
            without_query_timeout: asks.without_query_timeout,
        })
    }

    /// The policy a relay serves one call of its parent under. The parent
    /// says whether a child may be left out; the relay's own shard timeout
    /// bounds each child, and so does the time the parent waits, when it said so,
    /// less what the relay needs to answer in time.
    pub(crate) fn relayed(
        allow_partial: bool,
        shard_timeout: Duration,
        parent_waits: Option<Duration>,
    ) -> Self {
        let (budget, reserve) = match parent_waits {
            Some(waits) => (waits.min(LONGEST_BUDGET), (waits / 8).min(RELAY_RESERVE)),
            None => (LONGEST_BUDGET, ASSEMBLY_RESERVE),
        };
        Self {
            allow_partial,
            include_shard_stats: false,
            shard_timeout,
            budget,
            reserve,
            without_query_timeout: false,
        }
    }

    /// The part of the budget the fan-outs may use; the rest assembles the
    /// response.
    pub(crate) fn fanout_budget(&self) -> Duration {
        self.budget - self.reserve
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::coordinator::FanoutLimits;

    fn resolve(asks: RequestAsks, grpc: Option<Duration>) -> Result<RequestPolicy, Status> {
        RequestPolicy::resolve(asks, FanoutLimits::default(), true, grpc)
    }

    #[test]
    fn a_request_that_asks_nothing_runs_under_the_two_minute_defaults() {
        let policy = resolve(RequestAsks::default(), None).unwrap();
        assert_eq!(policy.shard_timeout, Duration::from_millis(120_000));
        assert_eq!(policy.budget, Duration::from_millis(120_000));
        assert!(policy.allow_partial);
        assert!(!policy.include_shard_stats);
    }

    #[test]
    fn the_configured_timeouts_and_partial_rule_stand_until_a_request_overrides_them() {
        let configured = FanoutLimits {
            shard_timeout: Duration::from_millis(700),
            query_timeout: Duration::from_millis(900),
            ..Default::default()
        };
        let policy = RequestPolicy::resolve(RequestAsks::default(), configured, false, None);
        let policy = policy.unwrap();
        assert_eq!(policy.shard_timeout, Duration::from_millis(700));
        assert_eq!(policy.budget, Duration::from_millis(900));
        assert!(!policy.allow_partial);
        let asks = RequestAsks {
            allow_partial_results: Some(true),
            shard_timeout_ms: Some(40),
            query_timeout_ms: Some(60),
            without_query_timeout: false,
            include_shard_stats: true,
            has_cursor: false,
        };
        let policy = RequestPolicy::resolve(asks, configured, false, None).unwrap();
        assert_eq!(policy.shard_timeout, Duration::from_millis(40));
        assert_eq!(policy.budget, Duration::from_millis(60));
        assert!(policy.allow_partial);
        assert!(policy.include_shard_stats);
    }

    #[test]
    fn a_timeout_outside_one_millisecond_to_one_hour_is_refused_by_name() {
        for ms in [0, MAX_TIMEOUT_MS + 1] {
            let shard = RequestAsks {
                shard_timeout_ms: Some(ms),
                ..Default::default()
            };
            let error = resolve(shard, None).unwrap_err();
            assert_eq!(error.code(), tonic::Code::InvalidArgument);
            assert!(error.message().starts_with("shard_timeout_ms must be 1 to"));
            let query = RequestAsks {
                query_timeout_ms: Some(ms),
                ..Default::default()
            };
            let error = resolve(query, None).unwrap_err();
            assert!(error.message().starts_with("query_timeout_ms must be 1 to"));
        }
        let longest = RequestAsks {
            shard_timeout_ms: Some(MAX_TIMEOUT_MS),
            query_timeout_ms: Some(1),
            ..Default::default()
        };
        let policy = resolve(longest, None).unwrap();
        assert_eq!(policy.shard_timeout, Duration::from_secs(3_600));
        assert_eq!(policy.budget, Duration::from_millis(1));
    }

    #[test]
    fn a_shorter_grpc_deadline_is_the_budget_and_a_longer_one_is_not() {
        let shorter = resolve(RequestAsks::default(), Some(Duration::from_secs(3))).unwrap();
        assert_eq!(shorter.budget, Duration::from_secs(3));
        assert_eq!(shorter.shard_timeout, Duration::from_secs(120));
        let longer = resolve(RequestAsks::default(), Some(Duration::from_secs(900))).unwrap();
        assert_eq!(longer.budget, Duration::from_secs(120));
    }

    #[test]
    fn the_fanouts_get_the_budget_less_a_tenth_capped_at_half_a_second() {
        let long = resolve(RequestAsks::default(), None).unwrap();
        assert_eq!(long.fanout_budget(), Duration::from_millis(119_500));
        let short = resolve(RequestAsks::default(), Some(Duration::from_secs(1))).unwrap();
        assert_eq!(short.fanout_budget(), Duration::from_millis(900));
    }

    #[test]
    fn a_request_resumed_from_a_cursor_refuses_a_partial_answer_whatever_it_asks() {
        let asks = RequestAsks {
            allow_partial_results: Some(true),
            has_cursor: true,
            ..Default::default()
        };
        assert!(!resolve(asks, None).unwrap().allow_partial);
    }

    #[test]
    fn a_relayed_call_takes_the_parents_rule_and_the_relays_own_shard_timeout() {
        let policy = RequestPolicy::relayed(true, Duration::from_secs(7), None);
        assert!(policy.allow_partial);
        assert_eq!(policy.shard_timeout, Duration::from_secs(7));
        assert_eq!(
            policy.budget,
            Duration::from_millis(u64::from(MAX_TIMEOUT_MS))
        );
        assert!(!RequestPolicy::relayed(false, Duration::from_secs(7), None).allow_partial);
    }

    #[test]
    fn a_relay_keeps_back_an_eighth_of_its_parents_wait_and_at_most_a_second() {
        let children = |waits| {
            let waits = Some(Duration::from_millis(waits));
            RequestPolicy::relayed(true, Duration::from_secs(120), waits).fanout_budget()
        };
        assert_eq!(children(600), Duration::from_millis(525));
        assert_eq!(children(120_000), Duration::from_secs(119));
    }
}

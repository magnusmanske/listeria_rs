//! A concurrency limit that adapts to how an endpoint copes.
//!
//! Like TCP's congestion control (AIMD), the limit grows by one after a
//! limit's worth of successful requests made while at least half of it was
//! in use, and
//! halves when the endpoint shows strain: it throttles, fails, or times out.
//! It never leaves `min..=max`. Strain usually hits every request in flight
//! at once, so the limit halves at most once per [`DECREASE_COOLDOWN`].

use crate::telemetry;
use std::sync::{Arc, Mutex, MutexGuard, PoisonError};
use std::time::{Duration, Instant};
use tokio::sync::Notify;

/// The shortest time between two decreases of the limit.
pub const DECREASE_COOLDOWN: Duration = Duration::from_secs(10);

/// What a request says about the endpoint's load.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Outcome {
    /// The endpoint answered.
    Success,
    /// The endpoint throttled, failed or timed out.
    Overload,
    /// Says nothing about the load, e.g. a malformed query.
    Neutral,
}

#[derive(Debug)]
struct State {
    limit: usize,
    in_flight: usize,
    /// Successes counted towards the next increase.
    successes: usize,
    last_decrease: Option<Instant>,
}

/// A concurrency limit for one endpoint; see the [module documentation](self).
#[derive(Debug)]
pub struct AdaptiveLimiter {
    /// Names the endpoint in logs.
    name: String,
    min: usize,
    max: usize,
    state: Mutex<State>,
    released: Notify,
}

impl AdaptiveLimiter {
    /// A limiter starting at `initial`, kept within `min..=max` (`min` is at
    /// least 1, `max` at least `min`).
    #[must_use]
    pub fn new(name: &str, initial: usize, min: usize, max: usize) -> Self {
        let min = min.max(1);
        let max = max.max(min);
        let limit = initial.clamp(min, max);
        telemetry::set_sparql_concurrency_limit(name, limit);
        Self {
            name: name.to_string(),
            min,
            max,
            state: Mutex::new(State {
                limit,
                in_flight: 0,
                successes: 0,
                last_decrease: None,
            }),
            released: Notify::new(),
        }
    }

    fn state(&self) -> MutexGuard<'_, State> {
        // The state stays consistent even if a holder panicked.
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }

    /// The current limit.
    pub fn limit(&self) -> usize {
        self.state().limit
    }

    /// Waits until a request may be made, and returns the permit for it.
    pub async fn acquire(self: &Arc<Self>) -> Permit {
        loop {
            // Register for a wake-up before checking, so a release between
            // the check and the wait is not missed.
            let released = self.released.notified();
            tokio::pin!(released);
            released.as_mut().enable();
            if let Some(permit) = self.try_acquire() {
                return permit;
            }
            released.await;
        }
    }

    fn try_acquire(self: &Arc<Self>) -> Option<Permit> {
        let mut state = self.state();
        if state.in_flight >= state.limit {
            return None;
        }
        state.in_flight += 1;
        Some(Permit {
            limiter: Arc::clone(self),
            busy: state.in_flight * 2 >= state.limit,
            outcome: None,
        })
    }

    /// Notes that the endpoint showed strain, as a request that is retried
    /// does, without giving up a permit.
    pub fn record_overload(&self) {
        let mut state = self.state();
        let now = Instant::now();
        if state
            .last_decrease
            .is_some_and(|last| now.duration_since(last) < DECREASE_COOLDOWN)
        {
            return;
        }
        state.last_decrease = Some(now);
        state.successes = 0;
        let limit = (state.limit / 2).max(self.min);
        if limit != state.limit {
            log::info!(
                "SPARQL concurrency for {} down from {} to {limit}",
                self.name,
                state.limit
            );
            state.limit = limit;
            telemetry::set_sparql_concurrency_limit(&self.name, limit);
        }
    }

    fn record_success(&self, busy: bool) {
        if !busy {
            // Most of the limit went unused, so this success says nothing
            // about whether the endpoint could take more.
            return;
        }
        let mut state = self.state();
        state.successes += 1;
        let can_grow = state.limit < self.max;
        if can_grow && state.successes >= state.limit {
            state.successes = 0;
            state.limit += 1;
            log::info!("SPARQL concurrency for {} up to {}", self.name, state.limit);
            drop(state);
            self.released.notify_one();
        }
    }

    fn release(&self) {
        self.state().in_flight -= 1;
        self.released.notify_one();
    }
}

/// Permission to make one request; given back when dropped. Report how the
/// request went with [`Permit::record`] first.
#[derive(Debug)]
pub struct Permit {
    limiter: Arc<AdaptiveLimiter>,
    /// Whether at least half the limit was in use when this request started.
    busy: bool,
    outcome: Option<Outcome>,
}

impl Permit {
    pub const fn record(&mut self, outcome: Outcome) {
        self.outcome = Some(outcome);
    }
}

impl Drop for Permit {
    fn drop(&mut self) {
        match self.outcome {
            Some(Outcome::Success) => self.limiter.record_success(self.busy),
            Some(Outcome::Overload) => self.limiter.record_overload(),
            Some(Outcome::Neutral) | None => {}
        }
        self.limiter.release();
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn limiter(initial: usize, max: usize) -> Arc<AdaptiveLimiter> {
        Arc::new(AdaptiveLimiter::new("test", initial, 1, max))
    }

    async fn finish(limiter: &Arc<AdaptiveLimiter>, outcome: Outcome) {
        let mut permit = limiter.acquire().await;
        permit.record(outcome);
    }

    #[tokio::test]
    async fn test_limit_is_clamped() {
        assert_eq!(limiter(50, 8).limit(), 8);
        assert_eq!(Arc::new(AdaptiveLimiter::new("t", 0, 0, 0)).limit(), 1);
    }

    #[tokio::test]
    async fn test_successes_at_the_limit_raise_it() {
        let limiter = limiter(1, 3);
        finish(&limiter, Outcome::Success).await;
        assert_eq!(limiter.limit(), 2);
        // Two requests in flight use the whole limit of 2; two successes
        // raise it.
        let mut first = limiter.acquire().await;
        let mut second = limiter.acquire().await;
        first.record(Outcome::Success);
        second.record(Outcome::Success);
        drop(first);
        assert_eq!(limiter.limit(), 2);
        drop(second);
        assert_eq!(limiter.limit(), 3);
        // Never past the maximum.
        for _ in 0..10 {
            let mut permits = vec![limiter.acquire().await, limiter.acquire().await];
            for permit in &mut permits {
                permit.record(Outcome::Success);
            }
        }
        assert_eq!(limiter.limit(), 3);
    }

    #[tokio::test]
    async fn test_successes_with_most_of_the_limit_unused_do_not_raise_it() {
        let limiter = limiter(4, 10);
        for _ in 0..20 {
            finish(&limiter, Outcome::Success).await;
        }
        assert_eq!(limiter.limit(), 4);
    }

    #[tokio::test]
    async fn test_overload_halves_the_limit_once_per_cooldown() {
        let limiter = limiter(8, 10);
        finish(&limiter, Outcome::Overload).await;
        assert_eq!(limiter.limit(), 4);
        finish(&limiter, Outcome::Overload).await;
        limiter.record_overload();
        assert_eq!(limiter.limit(), 4);
    }

    #[tokio::test]
    async fn test_overload_stops_at_the_minimum() {
        let limiter = Arc::new(AdaptiveLimiter::new("t", 3, 2, 5));
        limiter.record_overload();
        assert_eq!(limiter.limit(), 2);
    }

    #[tokio::test]
    async fn test_neutral_outcomes_change_nothing() {
        let limiter = limiter(1, 5);
        finish(&limiter, Outcome::Neutral).await;
        let permit = limiter.acquire().await;
        drop(permit);
        assert_eq!(limiter.limit(), 1);
    }

    #[tokio::test]
    async fn test_requests_wait_for_a_free_slot() {
        let limiter = limiter(1, 1);
        let permit = limiter.acquire().await;
        let waiting = tokio::spawn({
            let limiter = Arc::clone(&limiter);
            async move { limiter.acquire().await.busy }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        assert!(!waiting.is_finished());
        drop(permit);
        assert!(waiting.await.unwrap());
    }

    #[tokio::test]
    async fn test_a_raised_limit_lets_a_waiting_request_through() {
        let limiter = limiter(1, 2);
        let mut permit = limiter.acquire().await;
        let waiting = tokio::spawn({
            let limiter = Arc::clone(&limiter);
            async move {
                let _permit = limiter.acquire().await;
            }
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        permit.record(Outcome::Success);
        drop(permit);
        waiting.await.unwrap();
        assert_eq!(limiter.limit(), 2);
    }
}

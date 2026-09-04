//! Retry policy for `SQLITE_BUSY` contention.

use std::time::Duration;

/// Exponential-backoff policy for retrying jobs that fail with
/// `SQLITE_BUSY` (see [`Isle::call_retry`](crate::Isle::call_retry)).
///
/// Retries apply **only** to `SQLITE_BUSY` — contention with a
/// *different* connection, which clears once that connection releases
/// its lock.  `SQLITE_LOCKED` (a conflict within the same connection)
/// and every other error are returned immediately, because retrying
/// them cannot succeed.
///
/// The backoff doubles after each attempt, capped at
/// [`max_backoff`](Self::max_backoff).  No jitter is applied — with a
/// single serialized writer per isle there is no thundering herd to
/// spread out.
///
/// # Example
///
/// ```rust
/// use rusqlite_isle::RetryPolicy;
/// use std::time::Duration;
///
/// let policy = RetryPolicy::default()
///     .max_retries(5)
///     .initial_backoff(Duration::from_millis(20))
///     .max_backoff(Duration::from_millis(500));
/// # let _ = policy;
/// ```
#[derive(Debug, Clone, Copy)]
pub struct RetryPolicy {
    pub(crate) max_retries: u32,
    pub(crate) initial_backoff: Duration,
    pub(crate) max_backoff: Duration,
}

impl Default for RetryPolicy {
    /// 3 retries, starting at 50 ms and doubling up to 1 s.
    fn default() -> Self {
        Self {
            max_retries: 3,
            initial_backoff: Duration::from_millis(50),
            max_backoff: Duration::from_secs(1),
        }
    }
}

impl RetryPolicy {
    /// Maximum number of retries after the initial attempt
    /// (`max_retries(0)` disables retrying).
    ///
    /// Default: 3.
    pub fn max_retries(mut self, retries: u32) -> Self {
        self.max_retries = retries;
        self
    }

    /// Backoff before the first retry; doubles after each attempt.
    ///
    /// Default: 50 ms.
    pub fn initial_backoff(mut self, backoff: Duration) -> Self {
        self.initial_backoff = backoff;
        self
    }

    /// Upper bound for the doubling backoff.
    ///
    /// Default: 1 s.
    pub fn max_backoff(mut self, backoff: Duration) -> Self {
        self.max_backoff = backoff;
        self
    }

    /// The backoff that follows `current` (doubled, capped).
    pub(crate) fn next_backoff(&self, current: Duration) -> Duration {
        (current * 2).min(self.max_backoff)
    }
}

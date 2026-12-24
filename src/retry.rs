use anyhow::{Context, Result};
use std::time::Duration;
use tokio::{
    sync::Semaphore,
    time::{sleep, timeout_at, Instant},
};
use tracing::{info, warn};
use uuid::Uuid;

pub const MAX_ATTEMPTS: u32 = 5;
// Avoid spending the end of a cycle on a connection with little time left to read.
const MIN_ATTEMPT_BUDGET: Duration = Duration::from_secs(10);

#[derive(Default)]
pub struct RetryStats {
    pub attempts_used: u32,
    pub slot_wait_ms: u128,
    pub stop_reason: &'static str,
}

impl RetryStats {
    // Check on both sides of slot acquisition because waiting consumes the same budget.
    fn can_start(&mut self, deadline: Instant) -> bool {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining >= MIN_ATTEMPT_BUDGET {
            return true;
        }
        self.stop_reason = if remaining.is_zero() {
            "deadline"
        } else {
            "insufficient_budget"
        };
        false
    }
}

fn retry_delay(attempt: u32) -> Duration {
    // UUID's random bits avoid synchronized retries without another RNG dependency.
    let jitter_ms = (Uuid::new_v4().as_u128() % 3001) as u64;
    Duration::from_millis(2000 * u64::from(attempt) + jitter_ms)
}

// The operation must bound its own I/O by deadline, then finish cleanup. Do not
// cancel the entire operation here: that could leave a scan/connection active.
pub async fn retry_read<T>(
    deadline: Instant,
    slots: &Semaphore,
    stats: &mut RetryStats,
    mut operation: impl AsyncFnMut(Instant) -> Result<T>,
) -> Result<T> {
    let mut last_error = None;
    for attempt in 1..=MAX_ATTEMPTS {
        if !stats.can_start(deadline) {
            break;
        }
        let wait_started = Instant::now();
        let slot = timeout_at(deadline, slots.acquire()).await;
        stats.slot_wait_ms += wait_started.elapsed().as_millis();
        let slot = match slot {
            Ok(slot) => slot.context("Polling semaphore closed")?,
            Err(error) => {
                stats.stop_reason = "deadline";
                return Err(error).context("Polling budget expired waiting for polling slot");
            }
        };
        if !stats.can_start(deadline) {
            break;
        }
        stats.attempts_used += 1;
        info!(
            attempt,
            budget_remaining_ms = deadline
                .saturating_duration_since(Instant::now())
                .as_millis(),
            "Starting read attempt"
        );
        let result = operation(deadline).await;
        // Release the slot between attempts so another inverter can poll
        // while this one backs off. Cleanup finishes inside operation.
        drop(slot);
        match result {
            Ok(value) => {
                stats.stop_reason = "success";
                return Ok(value);
            }
            Err(error) => {
                warn!(attempt, error = %format_args!("{error:#}"), "Read attempt failed");
                last_error = Some(error);
            }
        }
        if Instant::now() >= deadline {
            stats.stop_reason = "deadline";
            break;
        }
        if attempt == MAX_ATTEMPTS {
            stats.stop_reason = "attempt_limit";
            break;
        }
        let delay = retry_delay(attempt);
        if Instant::now() + delay + MIN_ATTEMPT_BUDGET > deadline {
            stats.stop_reason = "insufficient_budget";
            break;
        }
        info!(delay_ms = delay.as_millis(), "Backing off before retry");
        sleep(delay).await;
    }
    Err(last_error.unwrap_or_else(|| anyhow::anyhow!("Polling budget expired")))
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::bail;
    use std::cell::Cell;
    use tokio::time::sleep_until;

    #[tokio::test(start_paused = true)]
    async fn retrying_inverter_does_not_block_healthy_one() {
        let attempts = Cell::new(0);
        let healthy = Cell::new(false);
        let active = Cell::new(false);
        let slots = Semaphore::new(1);
        let mut retrying_stats = RetryStats::default();
        let mut healthy_stats = RetryStats::default();
        let deadline = Instant::now() + Duration::from_secs(45);
        let retrying = retry_read(deadline, &slots, &mut retrying_stats, |_| async {
            assert!(!active.replace(true));
            attempts.set(attempts.get() + 1);
            sleep(Duration::from_secs(1)).await;
            assert!(active.replace(false));
            if attempts.get() < 3 {
                bail!("Simulated connection contention");
            }
            assert!(healthy.get());
            Ok("example-a")
        });
        let working = retry_read(deadline, &slots, &mut healthy_stats, |_| async {
            assert!(!active.replace(true));
            // This inverter must run after the first failure, during its backoff.
            assert_eq!(attempts.get(), 1);
            sleep(Duration::from_secs(1)).await;
            healthy.set(true);
            assert!(active.replace(false));
            Ok("example-b")
        });
        let (retrying, working) = tokio::join!(retrying, working);
        assert_eq!(retrying.unwrap(), "example-a");
        assert_eq!(working.unwrap(), "example-b");
        assert_eq!(attempts.get(), 3);
        assert_eq!(retrying_stats.stop_reason, "success");
        assert_eq!(healthy_stats.slot_wait_ms, 1000);
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn retries_stop_at_attempt_limit_or_budget() {
        for (budget, expected, reason) in [
            (1, 0, "insufficient_budget"),
            (90, MAX_ATTEMPTS, "attempt_limit"),
        ] {
            let mut attempts = 0;
            let slots = Semaphore::new(1);
            let mut stats = RetryStats::default();
            let started = Instant::now();
            let result: Result<()> = retry_read(
                started + Duration::from_secs(budget),
                &slots,
                &mut stats,
                async |_| {
                    attempts += 1;
                    bail!("Unavailable");
                },
            )
            .await;
            assert!(result.is_err());
            assert_eq!(attempts, expected);
            assert_eq!(stats.attempts_used, expected);
            assert!(started.elapsed() < Duration::from_secs(budget));
            assert_eq!(stats.stop_reason, reason);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn slot_wait_uses_budget_and_does_not_start_a_late_attempt() {
        for release_after in [15, 25] {
            let slots = Semaphore::new(1);
            let held = slots.acquire().await.unwrap();
            let mut stats = RetryStats::default();
            let started = Instant::now();
            let waiting = async {
                let result: Result<()> = retry_read(
                    started + Duration::from_secs(20),
                    &slots,
                    &mut stats,
                    |_| async { panic!("No useful read budget remains after waiting") },
                )
                .await;
                assert!(result.is_err());
                assert_eq!(
                    started.elapsed(),
                    Duration::from_secs(release_after.min(20))
                );
            };
            let releasing = async {
                sleep(Duration::from_secs(release_after)).await;
                drop(held);
            };
            tokio::join!(waiting, releasing);
            assert_eq!(stats.attempts_used, 0);
            assert_eq!(stats.slot_wait_ms, u128::from(release_after.min(20)) * 1000);
            assert_eq!(
                stats.stop_reason,
                if release_after < 20 {
                    "insufficient_budget"
                } else {
                    "deadline"
                }
            );
            assert_eq!(slots.available_permits(), 1);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn retry_budget_is_not_reset_after_a_failed_attempt() {
        let slots = Semaphore::new(1);
        let mut stats = RetryStats::default();
        let started = Instant::now();
        let deadline = started + Duration::from_secs(45);
        let result: Result<()> = retry_read(
            deadline,
            &slots,
            &mut stats,
            |attempt_deadline| async move {
                assert_eq!(attempt_deadline, deadline);
                sleep_until(attempt_deadline).await;
                // Operations finish bounded cleanup before releasing the slot.
                sleep(Duration::from_secs(2)).await;
                bail!("Read timed out, cleanup finished");
            },
        )
        .await;
        assert!(result.is_err());
        assert_eq!(stats.attempts_used, 1);
        assert_eq!(stats.stop_reason, "deadline");
        assert_eq!(started.elapsed(), Duration::from_secs(47));
        assert_eq!(slots.available_permits(), 1);
    }

    #[tokio::test(start_paused = true)]
    async fn backoff_is_skipped_when_it_would_leave_too_little_read_time() {
        let slots = Semaphore::new(1);
        let mut stats = RetryStats::default();
        let started = Instant::now();
        let result: Result<()> = retry_read(
            started + Duration::from_secs(20),
            &slots,
            &mut stats,
            |_| async {
                sleep(Duration::from_secs(9)).await;
                bail!("Failed with eleven seconds remaining");
            },
        )
        .await;
        assert!(result.is_err());
        // Even the shortest backoff (2 s) would leave less than the 10 s minimum.
        assert_eq!(started.elapsed(), Duration::from_secs(9));
        assert_eq!(stats.attempts_used, 1);
        assert_eq!(stats.stop_reason, "insufficient_budget");
    }
}

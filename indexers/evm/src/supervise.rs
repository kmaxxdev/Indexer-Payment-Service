//! Keeping the follower alive: exponential backoff, retry-until-it-works for the startup steps, and
//! a supervisor that restarts a task whenever it ends (error, unexpected return or panic). The
//! follower is the only thing that moves the cursor, so it must never end quietly while `/health`
//! still answers ok.

use std::future::Future;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::Duration;

/// Exponential backoff: `min`, 2×, 4×… capped at `max`. `reset` starts over at `min`.
#[derive(Clone, Debug)]
pub struct Backoff {
    min: Duration,
    max: Duration,
    cur: Duration,
}

impl Backoff {
    pub fn new(min: Duration, max: Duration) -> Self {
        let min = min.max(Duration::from_millis(1));
        Self { min, max: max.max(min), cur: min }
    }

    /// The wait before the next attempt; doubles the one after it.
    pub fn next_delay(&mut self) -> Duration {
        let d = self.cur;
        self.cur = (self.cur * 2).min(self.max);
        d
    }

    pub fn reset(&mut self) {
        self.cur = self.min;
    }
}

/// Run `f` until it succeeds, waiting `backoff` between attempts. Never gives up: the caller has no
/// useful way to go on without the value (the follower cannot start without its cursor).
pub async fn retry_forever<T, F, Fut>(what: &str, mut backoff: Backoff, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<T>>,
{
    let mut attempt: u64 = 0;
    loop {
        attempt += 1;
        match f().await {
            Ok(v) => {
                if attempt > 1 {
                    tracing::info!(attempt, "{what}: succeeded after retries");
                }
                return v;
            }
            Err(e) => {
                let wait = backoff.next_delay();
                tracing::error!(attempt, retry_in_ms = wait.as_millis() as u64, "{what} failed: {e:#}");
                tokio::time::sleep(wait).await;
            }
        }
    }
}

/// A task that ran at least this long before it ended was healthy: its next restart starts the
/// backoff over instead of waiting longer and longer.
const HEALTHY_RUN: Duration = Duration::from_secs(60);

/// Run the task `make` builds, forever: whenever it ends (an error, an unexpected `Ok`, or a
/// panic) log it, call `on_exit`, count it in `restarts`, wait `backoff` and start a new one.
/// Never returns; abort the spawned supervisor to stop it.
pub async fn supervise<F, Fut, E>(name: &str, mut backoff: Backoff, restarts: Arc<AtomicU64>, on_exit: E, mut make: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = anyhow::Result<()>> + Send + 'static,
    E: Fn(),
{
    loop {
        let started = tokio::time::Instant::now();
        let outcome = tokio::spawn(make()).await;
        on_exit();
        match outcome {
            Ok(Ok(())) => tracing::error!("{name} exited without an error — restarting"),
            Ok(Err(e)) => tracing::error!("{name} failed: {e:#} — restarting"),
            Err(e) if e.is_panic() => tracing::error!("{name} panicked — restarting"),
            Err(e) => tracing::error!("{name} was cancelled ({e}) — restarting"),
        }
        let n = restarts.fetch_add(1, Ordering::Relaxed) + 1;
        if started.elapsed() >= HEALTHY_RUN {
            backoff.reset();
        }
        let wait = backoff.next_delay();
        tracing::warn!(restarts = n, retry_in_ms = wait.as_millis() as u64, "{name}: restart scheduled");
        tokio::time::sleep(wait).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    #[test]
    fn backoff_doubles_up_to_the_cap_and_resets() {
        let mut b = Backoff::new(Duration::from_secs(1), Duration::from_secs(5));
        let got: Vec<u64> = (0..5).map(|_| b.next_delay().as_secs()).collect();
        assert_eq!(got, vec![1, 2, 4, 5, 5]);
        b.reset();
        assert_eq!(b.next_delay(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn retry_forever_keeps_trying_until_the_step_works() {
        let calls = AtomicUsize::new(0);
        let t0 = tokio::time::Instant::now();
        let v = retry_forever("cursor", Backoff::new(Duration::from_secs(1), Duration::from_secs(4)), || {
            let n = calls.fetch_add(1, Ordering::SeqCst);
            async move {
                if n < 5 {
                    anyhow::bail!("redis down (attempt {n})")
                }
                Ok(42u64)
            }
        })
        .await;
        assert_eq!(v, 42);
        assert_eq!(calls.load(Ordering::SeqCst), 6, "five failures, then the sixth attempt works");
        // waited 1 + 2 + 4 + 4 + 4 s of (paused, auto-advanced) time between the attempts
        assert_eq!(t0.elapsed(), Duration::from_secs(15));
    }

    #[tokio::test(start_paused = true)]
    async fn supervise_restarts_a_task_that_errors_returns_or_panics() {
        let starts = Arc::new(AtomicUsize::new(0));
        let exits = Arc::new(AtomicUsize::new(0));
        let restarts = Arc::new(AtomicU64::new(0));
        let (s, e, r) = (starts.clone(), exits.clone(), restarts.clone());
        let sup = tokio::spawn(async move {
            supervise(
                "follower",
                Backoff::new(Duration::from_secs(1), Duration::from_secs(8)),
                r,
                move || {
                    e.fetch_add(1, Ordering::SeqCst);
                },
                move || {
                    let n = s.fetch_add(1, Ordering::SeqCst);
                    async move {
                        match n {
                            0 => anyhow::bail!("startup error"),
                            1 => Ok(()),
                            2 => panic!("boom"),
                            // the fourth one runs "forever"
                            _ => {
                                tokio::time::sleep(Duration::from_secs(1_000_000)).await;
                                Ok(())
                            }
                        }
                    }
                },
            )
            .await
        });
        tokio::time::sleep(Duration::from_secs(60)).await;
        assert_eq!(starts.load(Ordering::SeqCst), 4, "restarted after the error, the Ok and the panic");
        assert_eq!(exits.load(Ordering::SeqCst), 3);
        assert_eq!(restarts.load(Ordering::SeqCst), 3);
        assert!(!sup.is_finished(), "the supervisor never ends on its own");
        sup.abort();
    }
}

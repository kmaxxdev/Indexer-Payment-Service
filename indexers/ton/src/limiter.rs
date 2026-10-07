//! The one tonapi request budget of this process: a token bucket (`TONAPI_RPS` tokens a second,
//! a burst of one second's worth) that every tonapi call takes a token from — webhook-triggered
//! walks, the backfill, the subscription pushes and webhook management alike. tonapi limits a key
//! (all keys of a project) by requests per second, so the webhook worker and the backfill must
//! never add up to more than the plan.
//!
//! Callers belong to a [`Class`]. `Hook` (a deposit notification) goes first: while a hook call
//! waits, `Subscribe` and `Backfill` calls stand back, so a long backfill pass or a big
//! subscription push never delays a deposit. The class of a call is the task-local [`CLASS`] set
//! with [`scoped`] (the backfill loop), so the detection code does not need to know about it.
//!
//! A 429 from tonapi blocks the whole bucket for the Retry-After time ([`Limiter::throttled`]).

use std::collections::VecDeque;
use std::future::Future;
use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};
use std::sync::Mutex;
use std::time::Duration;

use tokio::time::Instant;

/// Who is spending the request.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Class {
    /// A walk triggered by a webhook notification (a deposit is probably waiting).
    Hook = 0,
    /// Subscription pushes and webhook management on rt.tonapi.io.
    Subscribe = 1,
    /// The periodic backfill (recent + not-yet-subscribed addresses, the slow sweep).
    Backfill = 2,
}

impl Class {
    pub const ALL: [Class; 3] = [Class::Hook, Class::Subscribe, Class::Backfill];

    pub fn name(self) -> &'static str {
        match self {
            Class::Hook => "hook",
            Class::Subscribe => "subscribe",
            Class::Backfill => "backfill",
        }
    }

    fn high(self) -> bool {
        self == Class::Hook
    }
}

tokio::task_local! {
    static CLASS: Class;
}

/// The class of the calling task (`Hook` outside any [`scoped`] block).
pub fn current_class() -> Class {
    CLASS.try_with(|c| *c).unwrap_or(Class::Hook)
}

/// Run `f` with every tonapi call inside it counted as `class`.
pub async fn scoped<F: Future>(class: Class, f: F) -> F::Output {
    CLASS.scope(class, f).await
}

/// A token bucket with the clock passed in (tested without sleeping).
#[derive(Debug)]
pub struct Bucket {
    rate: f64,
    burst: f64,
    tokens: f64,
    last: Instant,
    blocked_until: Option<Instant>,
}

impl Bucket {
    /// Starts with one token, not a full burst, so a restart loop cannot burst.
    pub fn new(rate: f64, burst: f64, now: Instant) -> Self {
        let rate = if rate.is_finite() && rate > 0.0 { rate } else { 1.0 };
        let burst = burst.max(1.0);
        Self { rate, burst, tokens: 1.0, last: now, blocked_until: None }
    }

    fn refill(&mut self, now: Instant) {
        let dt = now.saturating_duration_since(self.last).as_secs_f64();
        self.tokens = (self.tokens + dt * self.rate).min(self.burst);
        self.last = now;
    }

    /// Take one token, or say how long until one is there.
    pub fn try_take(&mut self, now: Instant) -> Result<(), Duration> {
        if let Some(until) = self.blocked_until {
            if now < until {
                return Err(until - now);
            }
            self.blocked_until = None;
            self.last = self.last.max(until);
        }
        self.refill(now);
        if self.tokens >= 1.0 {
            self.tokens -= 1.0;
            Ok(())
        } else {
            Err(Duration::from_secs_f64((1.0 - self.tokens) / self.rate))
        }
    }

    /// No token before `until`, and the bucket starts empty from then on.
    pub fn block(&mut self, now: Instant, until: Instant) {
        self.refill(now);
        self.tokens = 0.0;
        self.blocked_until = Some(self.blocked_until.map_or(until, |b| b.max(until)));
    }
}

const WINDOW: Duration = Duration::from_secs(60);

pub struct Limiter {
    rps: f64,
    bucket: Mutex<Bucket>,
    high_waiting: AtomicUsize,
    taken: [AtomicU64; 3],
    throttled: AtomicU64,
    /// Calls of the last minute (for "requests per second used").
    recent: Mutex<VecDeque<(Instant, Class)>>,
}

/// Decrements the high-priority waiter count even if the waiting future is dropped.
struct HighWaiter<'a>(&'a AtomicUsize);

impl Drop for HighWaiter<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::SeqCst);
    }
}

impl Limiter {
    pub fn new(rps: f64) -> Self {
        let rps = if rps.is_finite() && rps > 0.0 { rps } else { 1.0 };
        Self {
            rps,
            bucket: Mutex::new(Bucket::new(rps, rps, Instant::now())),
            high_waiting: AtomicUsize::new(0),
            taken: Default::default(),
            throttled: AtomicU64::new(0),
            recent: Mutex::new(VecDeque::new()),
        }
    }

    pub fn rps(&self) -> f64 {
        self.rps
    }

    fn gap(&self) -> Duration {
        Duration::from_secs_f64(1.0 / self.rps)
    }

    /// Wait for a token. `Subscribe` / `Backfill` callers wait while any `Hook` caller waits.
    pub async fn acquire(&self, class: Class) {
        let _high = class.high().then(|| {
            self.high_waiting.fetch_add(1, Ordering::SeqCst);
            HighWaiter(&self.high_waiting)
        });
        loop {
            if !class.high() && self.high_waiting.load(Ordering::SeqCst) > 0 {
                tokio::time::sleep(self.gap()).await;
                continue;
            }
            let now = Instant::now();
            let taken = self.bucket.lock().unwrap().try_take(now);
            match taken {
                Ok(()) => {
                    self.record(class, now);
                    return;
                }
                Err(wait) => tokio::time::sleep(wait).await,
            }
        }
    }

    fn record(&self, class: Class, now: Instant) {
        self.taken[class as usize].fetch_add(1, Ordering::Relaxed);
        let mut recent = self.recent.lock().unwrap();
        recent.push_back((now, class));
        while recent.front().is_some_and(|(t, _)| now.saturating_duration_since(*t) > WINDOW) {
            recent.pop_front();
        }
    }

    /// tonapi answered 429: nobody calls again for `wait`.
    pub fn throttled(&self, wait: Duration) {
        self.throttled.fetch_add(1, Ordering::Relaxed);
        let now = Instant::now();
        self.bucket.lock().unwrap().block(now, now + wait);
    }

    /// Tokens taken by `class` since start.
    pub fn taken(&self, class: Class) -> u64 {
        self.taken[class as usize].load(Ordering::Relaxed)
    }

    pub fn throttled_count(&self) -> u64 {
        self.throttled.load(Ordering::Relaxed)
    }

    /// Requests per second over the last minute: (total, per class in [`Class::ALL`] order).
    pub fn used_rps(&self) -> (f64, [f64; 3]) {
        let now = Instant::now();
        let recent = self.recent.lock().unwrap();
        let mut per = [0u64; 3];
        for (t, c) in recent.iter() {
            if now.saturating_duration_since(*t) <= WINDOW {
                per[*c as usize] += 1;
            }
        }
        let secs = WINDOW.as_secs_f64();
        let total = per.iter().sum::<u64>() as f64 / secs;
        (total, per.map(|n| n as f64 / secs))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Arc;

    #[test]
    fn bucket_paces_to_the_rate_after_a_one_second_burst() {
        let t0 = Instant::now();
        let mut b = Bucket::new(10.0, 10.0, t0);
        // one token at start, then empty
        assert!(b.try_take(t0).is_ok());
        let wait = b.try_take(t0).unwrap_err();
        assert!((wait.as_secs_f64() - 0.1).abs() < 1e-6, "{wait:?}");
        // idle for a minute: at most a burst of 10, never 600
        let t1 = t0 + Duration::from_secs(60);
        let mut n = 0;
        while b.try_take(t1).is_ok() {
            n += 1;
        }
        assert_eq!(n, 10);
        // in any window of 10 s the bucket gives at most burst + 10 s × rate
        let mut t = t1;
        let mut given = 0;
        while t < t1 + Duration::from_secs(10) {
            match b.try_take(t) {
                Ok(()) => given += 1,
                Err(w) => t += w,
            }
        }
        assert!(given <= 100, "{given}");
        assert!(given >= 99, "{given}");
    }

    #[test]
    fn a_429_blocks_the_bucket_and_does_not_bank_tokens() {
        let t0 = Instant::now();
        let mut b = Bucket::new(1.0, 1.0, t0);
        b.block(t0, t0 + Duration::from_secs(5));
        assert_eq!(b.try_take(t0 + Duration::from_secs(1)).unwrap_err(), Duration::from_secs(4));
        // right at the end of the block the bucket is empty: one more second
        assert!(b.try_take(t0 + Duration::from_secs(5)).is_err());
        assert!(b.try_take(t0 + Duration::from_secs(6)).is_ok());
        // a nonsense rate falls back to 1 rps instead of dividing by zero
        let mut z = Bucket::new(0.0, 0.0, t0);
        assert!(z.try_take(t0).is_ok());
        assert_eq!(z.try_take(t0).unwrap_err(), Duration::from_secs(1));
    }

    #[tokio::test(start_paused = true)]
    async fn the_limiter_holds_every_caller_to_the_rate() {
        let lim = Arc::new(Limiter::new(10.0));
        let t0 = Instant::now();
        let mut tasks = Vec::new();
        for i in 0..50 {
            let lim = lim.clone();
            let class = if i % 2 == 0 { Class::Hook } else { Class::Backfill };
            tasks.push(tokio::spawn(async move { lim.acquire(class).await }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let took = t0.elapsed().as_secs_f64();
        // 1 token at start + 49 more at 10/s
        assert!((4.8..=5.2).contains(&took), "{took}");
        assert_eq!(lim.taken(Class::Hook) + lim.taken(Class::Backfill), 50);
        let (total, per) = lim.used_rps();
        assert!((total - 50.0 / 60.0).abs() < 1e-9);
        assert!((per[Class::Hook as usize] - 25.0 / 60.0).abs() < 1e-9);
    }

    #[tokio::test(start_paused = true)]
    async fn hook_calls_go_before_waiting_backfill_calls() {
        let lim = Arc::new(Limiter::new(1.0));
        let order = Arc::new(Mutex::new(Vec::new()));
        let mut tasks = Vec::new();
        // a backfill queue is already waiting …
        for i in 0..5 {
            let (lim, order) = (lim.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                lim.acquire(Class::Backfill).await;
                order.lock().unwrap().push(format!("b{i}"));
            }));
        }
        tokio::time::sleep(Duration::from_millis(1500)).await;
        // … when three webhook walks arrive
        for i in 0..3 {
            let (lim, order) = (lim.clone(), order.clone());
            tasks.push(tokio::spawn(async move {
                lim.acquire(Class::Hook).await;
                order.lock().unwrap().push(format!("h{i}"));
            }));
        }
        for t in tasks {
            t.await.unwrap();
        }
        let order = order.lock().unwrap().clone();
        assert_eq!(order.len(), 8);
        // the first two backfill calls got tokens before the hooks arrived (t=0 and t=1 s);
        // every hook call then went before the three backfill calls still waiting
        let first_hook = order.iter().position(|s| s.starts_with('h')).unwrap();
        let last_hook = order.iter().rposition(|s| s.starts_with('h')).unwrap();
        assert_eq!(first_hook, 2, "{order:?}");
        assert_eq!(last_hook, 4, "{order:?}");
    }

    #[tokio::test(start_paused = true)]
    async fn a_throttle_pauses_everyone() {
        let lim = Limiter::new(10.0);
        lim.acquire(Class::Backfill).await;
        let t0 = Instant::now();
        lim.throttled(Duration::from_secs(3));
        lim.acquire(Class::Hook).await;
        assert!(t0.elapsed() >= Duration::from_secs(3));
        assert_eq!(lim.throttled_count(), 1);
        assert_eq!(current_class(), Class::Hook);
        assert_eq!(scoped(Class::Backfill, async { current_class() }).await, Class::Backfill);
    }
}

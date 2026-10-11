//! The backfill queue. Every source of backfill work (a `/watch` push of fresh addresses, a reload
//! that found new ones, a gap recovery, the retry of a backfill that did not finish) only queues a
//! job here; ONE worker runs them, one at a time, and merges whatever piled up meanwhile into as
//! few scans as possible (`coalesce`). So a burst of new deposit addresses costs one pass over the
//! window instead of one per address, and the backfills never take more than their lane's share of
//! the request budget (`provider::BACKFILL_QPS_SHARE`) away from the live follower.
//!
//! A backfill that could not read or deliver everything is queued again after a growing delay
//! (`retry_delay`), with the addresses still watched by the live follower all along.

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use tokio::sync::Notify;

use crate::follower::{self, BackfillFrom};
use crate::tron::Addr20;
use crate::App;

/// One unit of backfill work: these addresses of this tenant, from there.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Job {
    pub tenant_idx: usize,
    pub addrs: Vec<Addr20>,
    pub from: BackfillFrom,
    /// How many times this work has already failed (drives `retry_delay`).
    pub attempt: u32,
}

/// Wait before retrying an incomplete backfill: 30 s, 60 s, 2 min … capped at 15 min. Forever —
/// the work stays owed until it is done, and the cap keeps a long node outage cheap.
pub fn retry_delay(attempt: u32) -> Duration {
    Duration::from_secs(30u64.saturating_mul(1u64 << attempt.saturating_sub(1).min(5)).min(900))
}

/// Merge queued jobs: one per (tenant, mode). Gap and Since start from the earliest block asked
/// for; Window jobs share the window. Modes are not mixed, because a gap start can be later than
/// the window start and would shorten a window job merged into it.
pub fn coalesce(jobs: Vec<Job>) -> Vec<Job> {
    // (tenant, mode rank) → (start, addresses, attempt)
    let mut merged: BTreeMap<(usize, u8), (BackfillFrom, HashSet<Addr20>, u32)> = BTreeMap::new();
    for j in jobs {
        let rank = match j.from {
            BackfillFrom::Gap(_) => 0,
            BackfillFrom::Since(_) => 1,
            BackfillFrom::Window => 2,
        };
        let e = merged.entry((j.tenant_idx, rank)).or_insert((j.from, HashSet::new(), j.attempt));
        e.0 = match (e.0, j.from) {
            (BackfillFrom::Gap(a), BackfillFrom::Gap(b)) => BackfillFrom::Gap(a.min(b)),
            (BackfillFrom::Since(a), BackfillFrom::Since(b)) => BackfillFrom::Since(a.min(b)),
            (f, _) => f,
        };
        e.1.extend(j.addrs);
        e.2 = e.2.max(j.attempt);
    }
    merged
        .into_iter()
        .map(|((tenant_idx, _), (from, addrs, attempt))| {
            let mut addrs: Vec<Addr20> = addrs.into_iter().collect();
            addrs.sort_unstable();
            Job { tenant_idx, addrs, from, attempt }
        })
        .collect()
}

/// Queued backfill work plus the counts `/status` shows.
#[derive(Default)]
pub struct BackfillQueue {
    jobs: Mutex<Vec<Job>>,
    notify: Notify,
    /// Addresses whose backfill is running now.
    pub running: AtomicUsize,
    /// Addresses waiting out the delay before a retry of an incomplete backfill.
    pub retry_waiting: AtomicUsize,
    /// Incomplete backfills so far (each one queued a retry).
    pub incomplete: AtomicUsize,
}

impl BackfillQueue {
    /// Queue backfill work for the worker.
    pub fn push(&self, job: Job) {
        if job.addrs.is_empty() {
            return;
        }
        self.jobs.lock().unwrap_or_else(|p| p.into_inner()).push(job);
        self.notify.notify_one();
    }

    /// Addresses queued and not yet started.
    pub fn queued(&self) -> usize {
        self.jobs.lock().unwrap_or_else(|p| p.into_inner()).iter().map(|j| j.addrs.len()).sum()
    }

    /// Everything queued so far; waits while the queue is empty.
    pub async fn next_batch(&self) -> Vec<Job> {
        loop {
            let notified = self.notify.notified();
            {
                let mut q = self.jobs.lock().unwrap_or_else(|p| p.into_inner());
                if !q.is_empty() {
                    return std::mem::take(&mut *q);
                }
            }
            notified.await;
        }
    }

    /// Queue `job` again after `retry_delay(job.attempt)`; it counts as waiting until then.
    pub fn retry_later(self: &Arc<Self>, job: Job) {
        let n = job.addrs.len();
        if n == 0 {
            return;
        }
        self.incomplete.fetch_add(1, Ordering::Relaxed);
        self.retry_waiting.fetch_add(n, Ordering::Relaxed);
        let q = self.clone();
        let wait = retry_delay(job.attempt);
        tracing::warn!(tenant_idx = job.tenant_idx, addresses = n, mode = ?job.from, attempt = job.attempt, retry_in_secs = wait.as_secs(), "backfill: retry scheduled");
        tokio::spawn(async move {
            tokio::time::sleep(wait).await;
            q.retry_waiting.fetch_sub(n, Ordering::Relaxed);
            q.push(job);
        });
    }
}

/// The single backfill worker: drain, merge, run each merged job, queue a retry for what did not
/// finish. Runs under the supervisor (lib.rs).
pub async fn worker(app: Arc<App>) -> anyhow::Result<()> {
    loop {
        let batch = app.backfills.next_batch().await;
        for job in coalesce(batch) {
            // An address the tenant stopped watching (DELETE /watch) meanwhile is not backfilled.
            let bit = 1u64 << job.tenant_idx;
            let addrs: Vec<Addr20> =
                job.addrs.into_iter().filter(|a| app.matcher.owners(a) & bit != 0).collect();
            if addrs.is_empty() {
                continue;
            }
            app.backfills.running.store(addrs.len(), Ordering::Relaxed);
            let retry = follower::backfill(app.clone(), job.tenant_idx, addrs, job.from).await;
            app.backfills.running.store(0, Ordering::Relaxed);
            if let Some(r) = retry {
                let mut addrs: Vec<Addr20> = r.addrs.into_iter().collect();
                addrs.sort_unstable();
                app.backfills.retry_later(Job { tenant_idx: job.tenant_idx, addrs, from: r.from, attempt: job.attempt + 1 });
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn job(t: usize, addrs: &[u8], from: BackfillFrom, attempt: u32) -> Job {
        Job { tenant_idx: t, addrs: addrs.iter().map(|b| [*b; 20]).collect(), from, attempt }
    }

    #[test]
    fn a_burst_of_pushes_becomes_one_scan_per_tenant_and_mode() {
        let got = coalesce(vec![
            job(0, &[1], BackfillFrom::Window, 0),
            job(0, &[2], BackfillFrom::Window, 0),
            job(0, &[2, 3], BackfillFrom::Window, 0),
            job(1, &[9], BackfillFrom::Window, 0),
            job(0, &[4], BackfillFrom::Since(900), 1),
            job(0, &[5], BackfillFrom::Since(700), 3),
            job(0, &[6], BackfillFrom::Gap(500), 1),
            job(0, &[7], BackfillFrom::Gap(450), 2),
        ]);
        assert_eq!(
            got,
            vec![
                job(0, &[6, 7], BackfillFrom::Gap(450), 2),
                job(0, &[4, 5], BackfillFrom::Since(700), 3),
                job(0, &[1, 2, 3], BackfillFrom::Window, 0),
                job(1, &[9], BackfillFrom::Window, 0),
            ]
        );
    }

    #[test]
    fn retries_back_off_to_a_cap() {
        let got: Vec<u64> = (1..=8).map(|a| retry_delay(a).as_secs()).collect();
        assert_eq!(got, vec![30, 60, 120, 240, 480, 900, 900, 900]);
        assert_eq!(retry_delay(0).as_secs(), 30);
    }

    #[tokio::test(start_paused = true)]
    async fn an_incomplete_backfill_is_queued_again_after_its_delay() {
        let q = Arc::new(BackfillQueue::default());
        q.retry_later(job(0, &[1, 2], BackfillFrom::Since(900), 1));
        tokio::task::yield_now().await;
        assert_eq!(q.retry_waiting.load(Ordering::Relaxed), 2);
        assert_eq!(q.queued(), 0);
        tokio::time::sleep(Duration::from_secs(31)).await;
        assert_eq!(q.retry_waiting.load(Ordering::Relaxed), 0);
        assert_eq!(q.next_batch().await, vec![job(0, &[1, 2], BackfillFrom::Since(900), 1)]);
        assert_eq!(q.incomplete.load(Ordering::Relaxed), 1);
    }
}

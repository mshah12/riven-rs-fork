//! Phase 6: scheduled-job promotion that does not depend on a worker fetch.
//!
//! Root cause (Dec 26, 2026 audit): apalis-redis 1.0 `push_tasks` clamps
//! every task's `run_at` to at least now, so `batch_push.lua` puts *every*
//! task — immediate ones included — in the queue's scheduled sorted set and
//! only signals when a task was enqueued directly (never, in practice).
//! The only promotion path was step 1 of apalis's `fetch_next.lua`, which
//! runs only when a worker is woken *and* its concurrency layer admits a
//! new task (`CallAll` gates `poll_next` behind `svc.poll_ready`). A
//! scheduled push wakes nobody, there is no timer at the due time, and a
//! queue whose slots are all held by long jobs (download walks have no
//! outer timeout; scrape orchestrators hold a slot for the whole fan-in)
//! never fetches — so due jobs strand in the scheduled set until some
//! unrelated fetch happens. `fetch_next.lua` also promotes *all* due ids
//! with one unbounded `unpack` and promotes ids whose data/meta were
//! cleared, which then kill the worker with "Invalid job data format".
//!
//! Fix: an independent promoter loop ticks every second over every queue
//! this process owns and atomically moves due, well-formed scheduled ids
//! to the active list in capped batches. It races safely with apalis's
//! own promotion: both are single Lua scripts and both remove the id from
//! the scheduled set, so an id can only be promoted once. Due ids missing
//! data or metadata are left in place and reported as stranded instead of
//! being promoted into a worker-killing invalid job.

use std::sync::Arc;
use std::time::Duration;

use apalis_redis::Config;
use chrono::Utc;
use tokio_util::sync::CancellationToken;

use crate::JobQueue;

/// Promoter tick. Scheduled delays in this codebase are >= 20s
/// (admission stagger) or minutes/hours (cooldowns, reindex), and
/// immediate pushes land in the scheduled set with score = now, so a 1s
/// tick bounds added latency for immediate jobs to ~1s while costing one
/// small Lua call per queue per second.
pub const PROMOTION_TICK: Duration = Duration::from_secs(1);

/// Max ids promoted per queue per tick. Bounds Lua `unpack`/loop work;
/// at a 1s tick this still drains 12k due jobs/minute/queue, far above
/// any real burst (387-episode add), without one giant script blocking
/// Redis.
pub const PROMOTION_BATCH: usize = 200;

/// A due job older than this with data+meta present counts as stranded
/// for health reporting: with a 1s promoter it should have moved long
/// before, so its presence means promotion or the worker is broken.
pub const STRANDED_DUE_AGE_SECS: i64 = 30;

/// KEYS: scheduled, active, signal, data hash, meta prefix.
/// ARGV: now (unix secs), batch cap.
/// Returns {promoted, stranded_missing, examined}.
const PROMOTE_LUA: &str = r#"
local ids = redis.call("zrangebyscore", KEYS[1], 0, ARGV[1], "LIMIT", 0, ARGV[2])
local promoted = 0
local stranded = 0
for _, id in ipairs(ids) do
    if redis.call("hexists", KEYS[4], id) == 1 and redis.call("exists", KEYS[5] .. ":" .. id) == 1 then
        redis.call("rpush", KEYS[2], id)
        redis.call("zrem", KEYS[1], id)
        promoted = promoted + 1
    else
        stranded = stranded + 1
    end
end
if promoted > 0 then
    redis.call("del", KEYS[3])
    redis.call("lpush", KEYS[3], 1)
end
return {promoted, stranded, #ids}
"#;

/// KEYS: scheduled, active, data hash, meta prefix.
/// ARGV: now (unix secs), stranded age threshold secs, scan cap.
/// Returns {scheduled, due, stranded_missing, stranded_old, active,
///          next_due_score_or_-1, oldest_due_score_or_-1}.
const HEALTH_LUA: &str = r#"
local now = tonumber(ARGV[1])
local scheduled = redis.call("zcard", KEYS[1])
local due = redis.call("zcount", KEYS[1], 0, now)
local active = redis.call("llen", KEYS[2])
local stranded_missing = 0
local stranded_old = 0
local oldest_due = -1
local due_ids = redis.call("zrangebyscore", KEYS[1], 0, now, "WITHSCORES", "LIMIT", 0, ARGV[3])
for i = 1, #due_ids, 2 do
    local id = due_ids[i]
    local score = tonumber(due_ids[i + 1])
    if oldest_due < 0 then oldest_due = score end
    if redis.call("hexists", KEYS[3], id) == 0 or redis.call("exists", KEYS[4] .. ":" .. id) == 0 then
        stranded_missing = stranded_missing + 1
    elseif now - score > tonumber(ARGV[2]) then
        stranded_old = stranded_old + 1
    end
end
local next_entry = redis.call("zrange", KEYS[1], 0, 0, "WITHSCORES")
local next_due = -1
if #next_entry >= 2 then next_due = tonumber(next_entry[2]) end
return {scheduled, due, stranded_missing, stranded_old, active, next_due, oldest_due}
"#;

/// Cap on due ids the health script inspects for missing data/meta.
/// Counts beyond this are reported as at-least (the due total itself is
/// exact via ZCOUNT).
const HEALTH_SCAN_CAP: usize = 5_000;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduledQueueHealth {
    pub queue: String,
    pub scheduled: i64,
    pub due: i64,
    /// Due ids with no task data or no metadata: promoting them would
    /// kill the worker, so they stay scheduled until cleared.
    pub stranded_missing: i64,
    /// Due, well-formed ids older than `STRANDED_DUE_AGE_SECS`.
    pub stranded_old: i64,
    pub active: i64,
    /// Seconds until the earliest scheduled job is due; negative when
    /// one is already due, `None` when nothing is scheduled.
    pub next_due_in_secs: Option<i64>,
    /// Age of the oldest due job, if any.
    pub oldest_due_age_secs: Option<i64>,
}

impl ScheduledQueueHealth {
    pub fn stranded(&self) -> i64 {
        self.stranded_missing + self.stranded_old
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DueClass {
    NotDue,
    Promotable,
    StrandedMissing,
    StrandedOld,
}

/// Pure classification mirroring the Lua scripts, kept testable without
/// Redis. `score` is the scheduled run-at unix timestamp.
pub fn classify_due(now: i64, score: i64, has_data: bool, has_meta: bool) -> DueClass {
    if score > now {
        return DueClass::NotDue;
    }
    if !has_data || !has_meta {
        return DueClass::StrandedMissing;
    }
    if now - score > STRANDED_DUE_AGE_SECS {
        return DueClass::StrandedOld;
    }
    DueClass::Promotable
}

fn health_from_row(queue: String, now: i64, row: [i64; 7]) -> ScheduledQueueHealth {
    let [
        scheduled,
        due,
        stranded_missing,
        stranded_old,
        active,
        next_due,
        oldest_due,
    ] = row;
    ScheduledQueueHealth {
        queue,
        scheduled,
        due,
        stranded_missing,
        stranded_old,
        active,
        next_due_in_secs: (next_due >= 0).then_some(next_due - now),
        oldest_due_age_secs: (oldest_due >= 0).then_some(now - oldest_due),
    }
}

async fn promote_queue(
    redis: &mut redis::aio::ConnectionManager,
    config: &Config,
    now: i64,
) -> redis::RedisResult<(i64, i64, i64)> {
    redis::Script::new(PROMOTE_LUA)
        .key(config.scheduled_jobs_set())
        .key(config.active_jobs_list())
        .key(config.signal_list())
        .key(config.job_data_hash())
        .key(config.job_meta_hash())
        .arg(now)
        .arg(PROMOTION_BATCH)
        .invoke_async(redis)
        .await
}

async fn health_queue(
    redis: &mut redis::aio::ConnectionManager,
    queue: &str,
    now: i64,
) -> redis::RedisResult<ScheduledQueueHealth> {
    let config = Config::default().queue(queue);
    let row: [i64; 7] = redis::Script::new(HEALTH_LUA)
        .key(config.scheduled_jobs_set())
        .key(config.active_jobs_list())
        .key(config.job_data_hash())
        .key(config.job_meta_hash())
        .arg(now)
        .arg(STRANDED_DUE_AGE_SECS)
        .arg(HEALTH_SCAN_CAP)
        .invoke_async(redis)
        .await
        .map(|v: Vec<i64>| {
            let mut row = [0i64; 7];
            row.copy_from_slice(&v[..7.min(v.len())]);
            row
        })?;
    Ok(health_from_row(queue.to_owned(), now, row))
}

impl JobQueue {
    /// One promotion pass over every owned queue. Returns
    /// (promoted, stranded_missing) totals.
    pub async fn promote_due_scheduled_once(&self) -> (i64, i64) {
        let now = Utc::now().timestamp();
        let mut redis = self.redis.clone();
        let (mut promoted, mut stranded) = (0i64, 0i64);
        for queue in self.queue_names() {
            let config = Config::default().queue(&queue);
            match promote_queue(&mut redis, &config, now).await {
                Ok((p, s, _examined)) => {
                    if p > 0 {
                        tracing::debug!(queue, promoted = p, "promoted due scheduled jobs");
                    }
                    promoted += p;
                    stranded += s;
                }
                Err(error) => {
                    tracing::warn!(queue, %error, "scheduled promotion failed");
                }
            }
        }
        (promoted, stranded)
    }

    /// Per-queue scheduled/due/stranded counts for queue-health surfaces.
    pub async fn scheduled_queue_health(&self) -> Vec<ScheduledQueueHealth> {
        let now = Utc::now().timestamp();
        let mut redis = self.redis.clone();
        let mut out = Vec::new();
        for queue in self.queue_names() {
            match health_queue(&mut redis, &queue, now).await {
                Ok(health) => out.push(health),
                Err(error) => {
                    tracing::warn!(queue, %error, "scheduled queue health failed");
                }
            }
        }
        out
    }
}

/// Background promoter. Independent of worker wake/concurrency state, so
/// due jobs move to the active list even when every worker slot is held
/// or the queue is completely idle.
pub async fn run_scheduled_promoter(queue: Arc<JobQueue>, cancel: CancellationToken) {
    let mut tick = tokio::time::interval(PROMOTION_TICK);
    tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    let mut ticks: u64 = 0;
    loop {
        tokio::select! {
            _ = tick.tick() => {}
            _ = cancel.cancelled() => break,
        }
        ticks += 1;
        let (_promoted, stranded) = queue.promote_due_scheduled_once().await;
        if stranded > 0 && ticks % 60 == 1 {
            tracing::warn!(
                stranded,
                "due scheduled jobs missing data/meta; left stranded (see scheduledQueues health)"
            );
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn future_job_is_not_due_even_without_data() {
        assert_eq!(classify_due(100, 101, false, false), DueClass::NotDue);
        assert_eq!(classify_due(100, 200, true, true), DueClass::NotDue);
    }

    #[test]
    fn due_well_formed_job_is_promotable() {
        assert_eq!(classify_due(100, 100, true, true), DueClass::Promotable);
        assert_eq!(
            classify_due(100 + STRANDED_DUE_AGE_SECS, 100, true, true),
            DueClass::Promotable
        );
    }

    #[test]
    fn due_job_missing_data_or_meta_is_stranded_not_promoted() {
        assert_eq!(
            classify_due(100, 100, false, true),
            DueClass::StrandedMissing
        );
        assert_eq!(
            classify_due(100, 100, true, false),
            DueClass::StrandedMissing
        );
        // Missing beats old: it must never be promoted however old it is.
        assert_eq!(
            classify_due(100_000, 100, false, false),
            DueClass::StrandedMissing
        );
    }

    #[test]
    fn due_well_formed_job_past_threshold_is_stranded_old() {
        assert_eq!(
            classify_due(101 + STRANDED_DUE_AGE_SECS, 100, true, true),
            DueClass::StrandedOld
        );
    }

    #[test]
    fn promote_script_is_capped_and_guards_data_and_meta() {
        // Regression guards for the apalis fetch_next.lua failure modes:
        // unbounded promotion and promoting data-less ids.
        assert!(PROMOTE_LUA.contains("\"LIMIT\""), "batch must be capped");
        assert!(PROMOTE_LUA.contains("hexists"), "must check task data");
        assert!(PROMOTE_LUA.contains("exists"), "must check metadata");
        assert!(PROMOTE_LUA.contains("zrem"), "must leave scheduled set");
        assert!(!PROMOTE_LUA.contains("unpack"), "no unbounded unpack");
    }

    #[test]
    fn health_row_maps_next_due_and_oldest_age() {
        let h = health_from_row("riven:index".into(), 1_000, [3, 1, 1, 0, 2, 900, 900]);
        assert_eq!(h.scheduled, 3);
        assert_eq!(h.due, 1);
        assert_eq!(h.stranded(), 1);
        assert_eq!(h.next_due_in_secs, Some(-100));
        assert_eq!(h.oldest_due_age_secs, Some(100));

        let empty = health_from_row("riven:scrape".into(), 1_000, [0, 0, 0, 0, 0, -1, -1]);
        assert_eq!(empty.next_due_in_secs, None);
        assert_eq!(empty.oldest_due_age_secs, None);
    }

    /// Live-Redis regression: due well-formed job promotes, future job
    /// stays, due data-less job stays stranded. Run with
    /// RIVEN_TEST_REDIS_URL set (scratch queue keys only).
    #[tokio::test]
    async fn promotion_moves_only_due_well_formed_jobs() {
        let Ok(url) = std::env::var("RIVEN_TEST_REDIS_URL") else {
            return;
        };
        let mut redis = crate::connect_managed(&url).await.unwrap();
        let queue = format!("riven:phase6-test:{}", std::process::id());
        let config = Config::default().queue(&queue);
        let now = Utc::now().timestamp();
        let seed = |id: &'static str, score: i64, data: bool, meta: bool| {
            let config = config.clone();
            let mut redis = redis.clone();
            async move {
                let _: () = redis::cmd("ZADD")
                    .arg(config.scheduled_jobs_set())
                    .arg(score)
                    .arg(id)
                    .query_async(&mut redis)
                    .await
                    .unwrap();
                if data {
                    let _: () = redis::cmd("HSET")
                        .arg(config.job_data_hash())
                        .arg(id)
                        .arg("{}")
                        .query_async(&mut redis)
                        .await
                        .unwrap();
                }
                if meta {
                    let _: () = redis::cmd("HSET")
                        .arg(format!("{}:{id}", config.job_meta_hash()))
                        .arg("status")
                        .arg("Pending")
                        .query_async(&mut redis)
                        .await
                        .unwrap();
                }
            }
        };
        seed("due-ok", now - 5, true, true).await;
        seed("future", now + 3600, true, true).await;
        seed("due-nodata", now - 5, false, true).await;

        let (promoted, stranded, examined) = promote_queue(&mut redis, &config, now).await.unwrap();
        assert_eq!((promoted, stranded, examined), (1, 1, 2));

        let active: Vec<String> = redis::cmd("LRANGE")
            .arg(config.active_jobs_list())
            .arg(0)
            .arg(-1)
            .query_async(&mut redis)
            .await
            .unwrap();
        assert_eq!(active, vec!["due-ok".to_string()]);

        let health = health_queue(&mut redis, &queue, now).await.unwrap();
        assert_eq!(health.scheduled, 2);
        assert_eq!(health.due, 1);
        assert_eq!(health.stranded_missing, 1);
        assert_eq!(health.active, 1);

        // Second pass is a no-op for the promoted id (no duplicates).
        let (promoted, _, _) = promote_queue(&mut redis, &config, now).await.unwrap();
        assert_eq!(promoted, 0);

        let _: () = redis::cmd("DEL")
            .arg(config.scheduled_jobs_set())
            .arg(config.active_jobs_list())
            .arg(config.signal_list())
            .arg(config.job_data_hash())
            .arg(format!("{}:due-ok", config.job_meta_hash()))
            .arg(format!("{}:future", config.job_meta_hash()))
            .arg(format!("{}:due-nodata", config.job_meta_hash()))
            .query_async(&mut redis)
            .await
            .unwrap();
    }
}

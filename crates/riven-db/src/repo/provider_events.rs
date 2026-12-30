//! Phase 4: persisted provider event counters + link-health status.
//!
//! One append-only `provider_events` table (migration 043). Riven records
//! fresh 429 / quota-exhaustion signals, verify-before-commit outcomes and
//! dead-data blacklists; the external link-rot backend inserts
//! `link_health_run` (one per run) plus one `link_health_repaired` /
//! `link_health_deferred` row per title. Counters are plain aggregates
//! over recorded rows — nothing is derived or invented, so a counter is
//! zero until the event actually happens after this ships.

use anyhow::Result;
use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DbBackend, Statement};

use crate::{orm, try_orm};

pub const KIND_RATE_LIMIT_429: &str = "rate_limit_429";
pub const KIND_QUOTA_EXHAUSTED: &str = "quota_exhausted";
pub const KIND_DEAD_DATA: &str = "dead_data";
pub const KIND_VERIFY_DEAD: &str = "verify_dead";
pub const KIND_VERIFY_PASSED: &str = "verify_passed";
/// Probe could not read the copy (connect/timeout, no probeable file):
/// no verdict on the data, and the copy must not commit unverified.
pub const KIND_VERIFY_INCONCLUSIVE: &str = "verify_inconclusive";
pub const KIND_LINK_HEALTH_RUN: &str = "link_health_run";
pub const KIND_LINK_HEALTH_REPAIRED: &str = "link_health_repaired";
pub const KIND_LINK_HEALTH_DEFERRED: &str = "link_health_deferred";
pub const KIND_ATTEMPT_SUCCEEDED: &str = "attempt_succeeded";
pub const KIND_ATTEMPT_FAILED: &str = "attempt_failed";
pub const KIND_ATTEMPT_DEFERRED: &str = "attempt_deferred";
pub const KIND_ATTEMPT_QUOTA_BLOCKED: &str = "attempt_quota_blocked";
pub const KIND_WALK_STARTED: &str = "walk_started";
pub const KIND_WALK_FAILED: &str = "walk_failed";
pub const KIND_WALK_DEFERRED: &str = "walk_deferred";
pub const KIND_WALK_QUOTA_BLOCKED: &str = "walk_quota_blocked";

pub const ALL_KINDS: [&str; 17] = [
    KIND_RATE_LIMIT_429,
    KIND_QUOTA_EXHAUSTED,
    KIND_DEAD_DATA,
    KIND_VERIFY_DEAD,
    KIND_VERIFY_PASSED,
    KIND_VERIFY_INCONCLUSIVE,
    KIND_LINK_HEALTH_RUN,
    KIND_LINK_HEALTH_REPAIRED,
    KIND_LINK_HEALTH_DEFERRED,
    KIND_ATTEMPT_SUCCEEDED,
    KIND_ATTEMPT_FAILED,
    KIND_ATTEMPT_DEFERRED,
    KIND_ATTEMPT_QUOTA_BLOCKED,
    KIND_WALK_STARTED,
    KIND_WALK_FAILED,
    KIND_WALK_DEFERRED,
    KIND_WALK_QUOTA_BLOCKED,
];

/// Retention for event rows. Counters show 24h + retained total; a
/// `link_health_run` insert prunes rows older than this so the table
/// cannot grow without bound.
const RETENTION_DAYS: i64 = 90;
const DETAIL_MAX_CHARS: usize = 200;

fn sanitize_detail(detail: Option<&str>) -> Option<String> {
    detail.map(|d| d.chars().take(DETAIL_MAX_CHARS).collect())
}

/// Record one event, best-effort: never fails the caller (a counter must
/// not break a download/blacklist), no-ops before `connect()` (unit
/// tests), and rejects unknown kinds so a typo cannot create a phantom
/// counter the dashboard never shows.
pub async fn record_provider_event(
    provider: Option<&str>,
    kind: &str,
    detail: Option<&str>,
    media_item_id: Option<i64>,
) {
    if !ALL_KINDS.contains(&kind) {
        tracing::warn!(kind, "ignoring provider event with unknown kind");
        return;
    }
    let Some(db) = try_orm() else { return };
    let result = db
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "INSERT INTO provider_events (provider, kind, detail, media_item_id) \
             VALUES ($1, $2, $3, $4)",
            [
                provider.map(str::to_owned).into(),
                kind.to_owned().into(),
                sanitize_detail(detail).into(),
                media_item_id.into(),
            ],
        ))
        .await;
    if let Err(error) = result {
        tracing::warn!(kind, %error, "failed to record provider event");
        return;
    }
    if kind == KIND_LINK_HEALTH_RUN {
        let _ = db
            .execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "DELETE FROM provider_events \
                 WHERE created_at < now() - ($1 || ' days')::interval",
                [RETENTION_DAYS.to_string().into()],
            ))
            .await;
    }
}

#[derive(Debug, Clone)]
pub struct ProviderEventCounter {
    pub provider: String,
    pub kind: String,
    pub last_24h: i64,
    pub total: i64,
    pub last_at: Option<DateTime<Utc>>,
}

/// Per-provider, per-kind counters (24h + retained total). Providers with
/// no events yet are absent — the dashboard merges with provider metrics
/// and shows honest zeros.
pub async fn provider_event_counters() -> Result<Vec<ProviderEventCounter>> {
    let rows = orm()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT COALESCE(provider, 'unknown') AS provider, kind, \
             count(*) FILTER (WHERE created_at > now() - INTERVAL '24 hours') AS last_24h, \
             count(*) AS total, max(created_at) AS last_at \
             FROM provider_events WHERE kind NOT LIKE 'attempt_%' AND kind NOT LIKE 'walk_%' GROUP BY provider, kind \
             ORDER BY provider, kind",
            [],
        ))
        .await?;
    let mut out = Vec::new();
    for row in &rows {
        out.push(ProviderEventCounter {
            provider: row.try_get("", "provider")?,
            kind: row.try_get("", "kind")?,
            last_24h: row.try_get("", "last_24h")?,
            total: row.try_get("", "total")?,
            last_at: row.try_get("", "last_at")?,
        });
    }
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct LinkHealthStatus {
    pub last_run_at: Option<DateTime<Utc>>,
    pub last_run_detail: Option<String>,
    pub repaired_24h: i64,
    pub repaired_total: i64,
    pub deferred_24h: i64,
    pub deferred_total: i64,
}

/// Link-health panel data: most recent recorded run plus repaired /
/// deferred counts. All-zero/None until the backend records its first
/// run — never backfilled from logs.
pub async fn link_health_status() -> Result<LinkHealthStatus> {
    let rows = orm()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT \
             (SELECT max(created_at) FROM provider_events WHERE kind = $1) AS last_run_at, \
             (SELECT detail FROM provider_events WHERE kind = $1 \
              ORDER BY created_at DESC, id DESC LIMIT 1) AS last_run_detail, \
             (SELECT count(*) FROM provider_events WHERE kind = $2 \
              AND created_at > now() - INTERVAL '24 hours') AS repaired_24h, \
             (SELECT count(*) FROM provider_events WHERE kind = $2) AS repaired_total, \
             (SELECT count(*) FROM provider_events WHERE kind = $3 \
              AND created_at > now() - INTERVAL '24 hours') AS deferred_24h, \
             (SELECT count(*) FROM provider_events WHERE kind = $3) AS deferred_total",
            [
                KIND_LINK_HEALTH_RUN.into(),
                KIND_LINK_HEALTH_REPAIRED.into(),
                KIND_LINK_HEALTH_DEFERRED.into(),
            ],
        ))
        .await?;
    let row = rows.first().expect("aggregate query returns one row");
    Ok(LinkHealthStatus {
        last_run_at: row.try_get("", "last_run_at")?,
        last_run_detail: row.try_get("", "last_run_detail")?,
        repaired_24h: row.try_get("", "repaired_24h")?,
        repaired_total: row.try_get("", "repaired_total")?,
        deferred_24h: row.try_get("", "deferred_24h")?,
        deferred_total: row.try_get("", "deferred_total")?,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kinds_are_the_dashboard_contract() {
        assert_eq!(ALL_KINDS.len(), 17);
        for kind in ALL_KINDS {
            assert!(kind.chars().all(|c| c.is_ascii_lowercase() || c == '_' || c.is_ascii_digit()));
        }
        assert!(ALL_KINDS.contains(&"rate_limit_429"));
        assert!(ALL_KINDS.contains(&"link_health_repaired"));
        assert!(ALL_KINDS.contains(&"link_health_deferred"));
    }

    #[test]
    fn detail_is_capped() {
        let long = "x".repeat(500);
        assert_eq!(sanitize_detail(Some(&long)).unwrap().chars().count(), DETAIL_MAX_CHARS);
        assert_eq!(sanitize_detail(None), None);
    }
}


/// Phase 5: record one per-title attempt/walk row. Best-effort like
/// record_provider_event; detail never carries URLs/credentials.
#[allow(clippy::too_many_arguments)]
pub async fn record_attempt_event(
    provider: Option<&str>, kind: &str, detail: Option<&str>,
    media_item_id: Option<i64>, info_hash: Option<&str>,
    profile: Option<&str>, walk_id: Option<&str>,
) {
    if !ALL_KINDS.contains(&kind) { return; }
    let Some(db) = try_orm() else { return };
    let _ = db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
        "INSERT INTO provider_events (provider, kind, detail, media_item_id, info_hash, profile, walk_id) \
         VALUES ($1,$2,$3,$4,$5,$6,$7::uuid)",
        [provider.map(str::to_owned).into(), kind.to_owned().into(),
         sanitize_detail(detail).into(), media_item_id.into(),
         info_hash.map(|h| h.to_ascii_lowercase()).into(),
         profile.map(str::to_owned).into(), walk_id.map(str::to_owned).into()])).await;
    // Hourly retention prune, not dependent on external link-health.
    use std::sync::atomic::{AtomicI64, Ordering};
    static LAST_PRUNE: AtomicI64 = AtomicI64::new(0);
    let now = chrono::Utc::now().timestamp();
    if now - LAST_PRUNE.load(Ordering::Relaxed) > 3600
        && LAST_PRUNE.compare_exchange(LAST_PRUNE.load(Ordering::Relaxed), now, Ordering::Relaxed, Ordering::Relaxed).is_ok() {
        let _ = db.execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
            "DELETE FROM provider_events WHERE created_at < now() - ($1 || ' days')::interval",
            [RETENTION_DAYS.to_string().into()])).await;
    }
}

#[derive(Debug, Clone)]
pub struct ProviderAttempt {
    pub id: i64, pub at: DateTime<Utc>, pub provider: Option<String>,
    pub kind: String, pub detail: Option<String>, pub info_hash: Option<String>,
    pub profile: Option<String>, pub walk_id: Option<String>,
}

pub async fn provider_attempt_history(item_id: i64, limit: i64, before_id: Option<i64>) -> Result<Vec<ProviderAttempt>> {
    let rows = orm().query_all_raw(Statement::from_sql_and_values(DbBackend::Postgres,
        "SELECT id, created_at, provider, kind, detail, info_hash, profile, walk_id::text AS walk_id \
         FROM provider_events WHERE media_item_id=$1 AND ($2::bigint IS NULL OR id<$2) \
         ORDER BY id DESC LIMIT $3",
        [item_id.into(), before_id.into(), limit.clamp(1,500).into()])).await?;
    let mut out=Vec::new();
    for r in &rows { out.push(ProviderAttempt{
        id:r.try_get("","id")?, at:r.try_get("","created_at")?,
        provider:r.try_get("","provider")?, kind:r.try_get("","kind")?,
        detail:r.try_get("","detail")?, info_hash:r.try_get("","info_hash")?,
        profile:r.try_get("","profile")?, walk_id:r.try_get("","walk_id")?}); }
    Ok(out)
}

#[derive(Debug, Clone)]
pub struct QueueHealthItem {
    pub id: i64, pub title: String, pub item_type: String, pub state: String,
    pub parent_title: Option<String>, pub failed_attempts: i32,
    pub candidates: i64, pub non_blacklisted: i64,
    pub last_walk_at: Option<DateTime<Utc>>, pub last_walk_kind: Option<String>,
    pub last_walk_detail: Option<String>, pub category: String,
}

pub fn classify_queue_health(state:&str, last_walk_kind:Option<&str>, non_blacklisted:i64, candidates:i64) -> &'static str {
    match last_walk_kind {
        Some("walk_quota_blocked") => return "blocked_quota",
        Some("walk_deferred") => return "blocked_rate_limit",
        _ => {}
    }
    if state=="failed" { return "failed"; }
    if non_blacklisted==0 { return if candidates==0 {"no_candidates"} else {"all_blacklisted"}; }
    "waiting"
}

pub async fn queue_health(limit: i64) -> Result<Vec<QueueHealthItem>> {
    let rows = orm().query_all_raw(Statement::from_sql_and_values(DbBackend::Postgres,
        "SELECT m.id, m.title, m.item_type::text AS item_type, m.state::text AS state, \
         COALESCE(gp.title,p.title) AS parent_title, m.failed_attempts, \
         (SELECT count(*) FROM media_item_streams ms WHERE ms.media_item_id=m.id) AS candidates, \
         (SELECT count(*) FROM media_item_streams ms JOIN streams s ON s.id=ms.stream_id \
           WHERE ms.media_item_id=m.id AND NOT EXISTS (SELECT 1 FROM media_item_blacklisted_streams b \
             WHERE b.stream_id=s.id \
             AND (b.expires_at IS NULL OR b.expires_at>now()))) AS non_blacklisted, \
         lw.created_at AS last_walk_at, lw.kind AS last_walk_kind, lw.detail AS last_walk_detail \
         FROM media_items m \
         LEFT JOIN media_items p ON p.id=m.parent_id \
         LEFT JOIN media_items gp ON gp.id=p.parent_id \
         LEFT JOIN LATERAL (SELECT created_at,kind,detail FROM provider_events pe \
           WHERE pe.media_item_id=m.id AND pe.kind LIKE 'walk_%' ORDER BY pe.id DESC LIMIT 1) lw ON true \
         WHERE m.is_requested AND m.item_type::text IN ('movie','episode') \
           AND m.state::text IN ('indexed','scraped','ongoing','partially_completed','failed') \
         ORDER BY m.failed_attempts DESC, m.updated_at ASC LIMIT $1",
        [limit.clamp(1,200).into()])).await?;
    let mut out=Vec::new();
    for r in &rows {
        let state:String=r.try_get("","state")?;
        let kind:Option<String>=r.try_get("","last_walk_kind")?;
        let nb:i64=r.try_get("","non_blacklisted")?; let cand:i64=r.try_get("","candidates")?;
        out.push(QueueHealthItem{
            id:r.try_get("","id")?, title:r.try_get("","title")?,
            item_type:r.try_get("","item_type")?, category:classify_queue_health(&state,kind.as_deref(),nb,cand).into(),
            state, parent_title:r.try_get("","parent_title")?,
            failed_attempts:r.try_get("","failed_attempts")?, candidates:cand, non_blacklisted:nb,
            last_walk_at:r.try_get("","last_walk_at")?, last_walk_kind:kind,
            last_walk_detail:r.try_get("","last_walk_detail")?});
    }
    Ok(out)
}

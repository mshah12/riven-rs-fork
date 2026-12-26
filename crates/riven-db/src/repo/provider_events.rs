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
pub const KIND_LINK_HEALTH_RUN: &str = "link_health_run";
pub const KIND_LINK_HEALTH_REPAIRED: &str = "link_health_repaired";
pub const KIND_LINK_HEALTH_DEFERRED: &str = "link_health_deferred";

pub const ALL_KINDS: [&str; 8] = [
    KIND_RATE_LIMIT_429,
    KIND_QUOTA_EXHAUSTED,
    KIND_DEAD_DATA,
    KIND_VERIFY_DEAD,
    KIND_VERIFY_PASSED,
    KIND_LINK_HEALTH_RUN,
    KIND_LINK_HEALTH_REPAIRED,
    KIND_LINK_HEALTH_DEFERRED,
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
             FROM provider_events GROUP BY provider, kind \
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
        assert_eq!(ALL_KINDS.len(), 8);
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

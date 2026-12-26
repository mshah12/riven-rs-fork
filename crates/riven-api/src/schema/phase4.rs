//! Phase 4 ops API: persisted provider event counters + link-health
//! status (migration 043). Read-only aggregates over recorded events;
//! counters start at zero when this ships and are never backfilled.
use async_graphql::*;
use riven_db::repo;

#[derive(SimpleObject)]
pub struct ProviderEventCounter {
    pub provider: String,
    pub kind: String,
    pub last_24h: i64,
    pub total: i64,
    pub last_at: Option<String>,
}

#[derive(SimpleObject)]
pub struct LinkHealthStatus {
    pub last_run_at: Option<String>,
    pub last_run_detail: Option<String>,
    pub repaired_24h: i64,
    pub repaired_total: i64,
    pub deferred_24h: i64,
    pub deferred_total: i64,
}

#[derive(Default)]
pub struct Phase4Query;

#[Object]
impl Phase4Query {
    async fn provider_event_counters(&self) -> Result<Vec<ProviderEventCounter>> {
        Ok(repo::provider_event_counters()
            .await?
            .into_iter()
            .map(|c| ProviderEventCounter {
                provider: c.provider,
                kind: c.kind,
                last_24h: c.last_24h,
                total: c.total,
                last_at: c.last_at.map(|at| at.to_rfc3339()),
            })
            .collect())
    }

    async fn link_health_status(&self) -> Result<LinkHealthStatus> {
        let s = repo::link_health_status().await?;
        Ok(LinkHealthStatus {
            last_run_at: s.last_run_at.map(|at| at.to_rfc3339()),
            last_run_detail: s.last_run_detail,
            repaired_24h: s.repaired_24h,
            repaired_total: s.repaired_total,
            deferred_24h: s.deferred_24h,
            deferred_total: s.deferred_total,
        })
    }
}

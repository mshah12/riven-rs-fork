//! Phase 5 ops API: queue health + per-title attempt history.
use async_graphql::*;
use riven_db::repo;

#[derive(SimpleObject)]
pub struct ProviderAttempt {
    pub id: i64, pub at: String, pub provider: Option<String>,
    pub kind: String, pub detail: Option<String>, pub info_hash: Option<String>,
    pub profile: Option<String>, pub walk_id: Option<String>,
}
#[derive(SimpleObject)]
pub struct QueueHealthItem {
    pub id: i64, pub title: String, pub item_type: String, pub state: String,
    pub parent_title: Option<String>, pub failed_attempts: i32,
    pub candidates: i64, pub non_blacklisted: i64,
    pub last_walk_at: Option<String>, pub last_walk_kind: Option<String>,
    pub last_walk_detail: Option<String>, pub category: String,
}
#[derive(Default)] pub struct Phase5Query;
#[Object] impl Phase5Query {
    async fn provider_attempt_history(&self, item_id: i64, limit: Option<i64>, before_id: Option<i64>) -> Result<Vec<ProviderAttempt>> {
        Ok(repo::provider_attempt_history(item_id, limit.unwrap_or(100), before_id).await?.into_iter().map(|a| ProviderAttempt{
            id:a.id, at:a.at.to_rfc3339(), provider:a.provider, kind:a.kind,
            detail:a.detail, info_hash:a.info_hash, profile:a.profile, walk_id:a.walk_id}).collect())
    }
    async fn queue_health(&self, limit: Option<i64>) -> Result<Vec<QueueHealthItem>> {
        Ok(repo::queue_health(limit.unwrap_or(50)).await?.into_iter().map(|q| QueueHealthItem{
            id:q.id, title:q.title, item_type:q.item_type, state:q.state,
            parent_title:q.parent_title, failed_attempts:q.failed_attempts,
            candidates:q.candidates, non_blacklisted:q.non_blacklisted,
            last_walk_at:q.last_walk_at.map(|a|a.to_rfc3339()),
            last_walk_kind:q.last_walk_kind, last_walk_detail:q.last_walk_detail,
            category:q.category}).collect())
    }
}

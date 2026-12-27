//! Phase 3 ops API: request timeline, duplicate versions, provider metrics.
use std::sync::Arc;
use std::sync::atomic::Ordering;

use async_graphql::*;
use riven_db::repo;
use riven_queue::JobQueue;
use crate::schema::auth::{Capability, require};

#[derive(SimpleObject)]
pub struct TimelineEvent { pub id:Option<i64>, pub at:String, pub kind:String, pub title:String, pub detail:String, pub provider:Option<String>, pub walk_id:Option<String> }
#[derive(SimpleObject)]
pub struct DuplicateVersion {
    pub entry_id:i64, pub media_item_id:i64, pub item_title:String, pub info_hash:String,
    pub original_filename:Option<String>, pub file_size:i64, pub provider:Option<String>,
    pub resolution:Option<String>, pub ranking_profile_name:Option<String>, pub path:String,
    pub created_at:String, pub is_keeper:bool,
}
#[derive(SimpleObject)]
pub struct ProviderMetric {
    pub provider:String, pub entries:i64, pub total_gb:f64,
    pub blacklisted_active:i64, pub blacklisted_dead_data:i64, pub blacklisted_quota_era:i64,
}

#[derive(Default)] pub struct Phase3Query;
#[Object] impl Phase3Query {
    async fn request_timeline(&self, item_id:i64) -> Result<Vec<TimelineEvent>> {
        Ok(repo::request_timeline(item_id).await?.into_iter().map(|e|TimelineEvent{
            id:e.id,at:e.at.to_rfc3339(),kind:e.kind,title:e.title,detail:e.detail,provider:e.provider,walk_id:e.walk_id}).collect())
    }
    async fn duplicate_versions(&self, item_id:Option<i64>) -> Result<Vec<DuplicateVersion>> {
        Ok(repo::duplicate_versions(item_id).await?.into_iter().map(|d|DuplicateVersion{
            entry_id:d.entry_id,media_item_id:d.media_item_id,item_title:d.item_title,info_hash:d.info_hash,
            original_filename:d.original_filename,file_size:d.file_size,provider:d.provider,
            resolution:d.resolution,ranking_profile_name:d.ranking_profile_name,path:d.path,
            created_at:d.created_at.to_rfc3339(),is_keeper:d.is_keeper}).collect())
    }
    async fn provider_metrics(&self) -> Result<Vec<ProviderMetric>> {
        Ok(repo::provider_metrics().await?.into_iter().map(|m|ProviderMetric{
            provider:m.provider,entries:m.entries,total_gb:m.total_gb,
            blacklisted_active:m.blacklisted_active,blacklisted_dead_data:m.blacklisted_dead_data,
            blacklisted_quota_era:m.blacklisted_quota_era}).collect())
    }
}

#[derive(Default)] pub struct Phase3Mutations;
#[Object] impl Phase3Mutations {
    /// Collapse identical-hash copies, keeping canonical path/provider-best.
    async fn dedupe_identical_versions(&self, ctx:&Context<'_>, item_id:i64) -> Result<i64> {
        require(ctx, Capability::DeleteItems)?;
        let queue = ctx.data::<Arc<JobQueue>>()?;
        let deleted = repo::dedupe_identical(item_id).await?;
        // Keeper transplant/profile-union only happens in a group where a
        // locked loser is deleted, so deleted > 0 covers every change.
        if deleted > 0 {
            queue.filesystem_settings_revision.fetch_add(1, Ordering::SeqCst);
        }
        Ok(deleted as i64)
    }
}

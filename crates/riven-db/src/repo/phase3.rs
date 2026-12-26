//! Phase 3: request timeline, duplicate versions, provider metrics.
//! Derived from existing state (media_items, candidates, blacklist,
//! filesystem_entries) — no new event table, so history is honest about
//! what was recorded and never invents provider attempts.

use anyhow::Result;
use chrono::{DateTime, Utc};
use sea_orm::{ConnectionTrait, DbBackend, Statement};

use crate::orm;

#[derive(Debug, Clone)]
pub struct TimelineEvent {
    pub id: Option<i64>,
    pub at: DateTime<Utc>,
    pub kind: String,
    pub title: String,
    pub detail: String,
    pub provider: Option<String>,
    pub walk_id: Option<String>,
}

#[derive(Debug, Clone)]
pub struct DuplicateVersion {
    pub entry_id: i64,
    pub media_item_id: i64,
    pub item_title: String,
    pub info_hash: String,
    pub original_filename: Option<String>,
    pub file_size: i64,
    pub provider: Option<String>,
    pub resolution: Option<String>,
    pub ranking_profile_name: Option<String>,
    pub path: String,
    pub created_at: DateTime<Utc>,
    pub is_keeper: bool,
}

#[derive(Debug, Clone)]
pub struct ProviderMetric {
    pub provider: String,
    pub entries: i64,
    pub total_gb: f64,
    pub blacklisted_active: i64,
    pub blacklisted_dead_data: i64,
    pub blacklisted_quota_era: i64,
}

fn provider_rank(provider: Option<&str>) -> i32 {
    match provider.map(|p| p.to_ascii_lowercase()).as_deref() {
        Some(p) if p.contains("realdebrid") || p.contains("real-debrid") => 0,
        Some(p) if p.contains("premiumize") => 1,
        Some(p) if p.contains("torbox") => 2,
        Some(_) => 3,
        None => 4,
    }
}

pub async fn request_timeline(item_id: i64) -> Result<Vec<TimelineEvent>> {
    let rows = orm().query_all_raw(Statement::from_sql_and_values(DbBackend::Postgres,
        "SELECT title, state::text AS state, is_requested, created_at, indexed_at, scraped_at, \
         last_scrape_attempt_at, scraped_times, failed_attempts, \
         (SELECT count(*) FROM media_item_streams ms WHERE ms.media_item_id = m.id) AS candidates \
         FROM media_items m WHERE m.id = $1", [item_id.into()])).await?;
    let Some(row) = rows.first() else { return Ok(Vec::new()) };
    let mut events = Vec::new();
    let created: DateTime<Utc> = row.try_get("", "created_at")?;
    let requested: bool = row.try_get("", "is_requested")?;
    events.push(TimelineEvent{id:None,provider:None,walk_id:None,at:created,kind:"requested".into(),
        title:if requested{"Requested".into()}else{"Added to library".into()},
        detail:row.try_get::<String>("","title")?});
    if let Some(at)=row.try_get::<Option<DateTime<Utc>>>("","indexed_at")? {
        events.push(TimelineEvent{id:None,provider:None,walk_id:None,at,kind:"indexed".into(),title:"Indexed".into(),detail:"Metadata matched".into()});
    }
    let candidates:i64=row.try_get("","candidates")?;
    if let Some(at)=row.try_get::<Option<DateTime<Utc>>>("","scraped_at")? {
        events.push(TimelineEvent{id:None,provider:None,walk_id:None,at,kind:"scraped".into(),title:"Scraped".into(),
            detail:format!("{candidates} candidate streams recorded")});
    }
    if let Some(at)=row.try_get::<Option<DateTime<Utc>>>("","last_scrape_attempt_at")? {
        let times:i32=row.try_get("","scraped_times")?; let failed:i32=row.try_get("","failed_attempts")?;
        events.push(TimelineEvent{id:None,provider:None,walk_id:None,at,kind:"attempt".into(),title:"Latest scrape attempt".into(),
            detail:format!("{times} scrape(s), {failed} failed attempt(s), {candidates} candidates")});
    }
    for entry in super::list_blacklisted_streams(item_id).await? {
        if entry.active {
            events.push(TimelineEvent{id:None,provider:None,walk_id:None,at:entry.created_at,kind:"blocked".into(),
                title:"Candidate blocked".into(),
                detail:format!("{} on {} — {}", entry.reason.as_str(), entry.provider.as_deref().unwrap_or("unknown provider"),
                    entry.title.as_deref().unwrap_or("stream"))});
        }
    }
    for entry in super::get_media_entries(item_id).await? {
        events.push(TimelineEvent{id:None,provider:None,walk_id:None,at:entry.created_at,kind:"landed".into(),title:"Landed".into(),
            detail:format!("{} · {} · {:.1} GB", entry.provider.as_deref().unwrap_or("unknown provider"),
                entry.resolution.as_deref().unwrap_or("unknown quality"), entry.file_size as f64/1e9)});
    }
    let state:String=row.try_get("","state")?;
    let blocked = match state.as_str() {
        "failed" => Some("Failed after repeated attempts — retry or manual scrape"),
        "paused" => Some("Paused — unpause to resume"),
        "unreleased" => Some("Not released yet"),
        "indexed" => Some("Waiting to scrape"),
        "scraped" => Some("Candidates found, waiting to download — provider quota or verification may be blocking"),
        "ongoing"|"partially_completed" => Some("In progress — some episodes/seasons still missing"),
        _ => None,
    };
    if let Some(detail)=blocked {
        events.push(TimelineEvent{id:None,provider:None,walk_id:None,at:Utc::now(),kind:"status".into(),title:format!("Status: {state}"),detail:detail.into()});
    } else if state=="completed" {
        events.push(TimelineEvent{id:None,provider:None,walk_id:None,at:Utc::now(),kind:"status".into(),title:"Status: completed".into(),detail:"In library and playable".into()});
    }
    // Phase 5: real recorded attempts/walks (latest 200), excluding
    // dead_data whose blacklist event above is richer.
    for a in super::provider_attempt_history(item_id, 200, None).await.unwrap_or_default() {
        if a.kind=="dead_data" { continue; }
        let title = match a.kind.as_str() {
            "attempt_succeeded"=>"Provider attempt succeeded",
            "attempt_failed"=>"Provider attempt failed",
            "attempt_deferred"=>"Provider attempt deferred",
            "attempt_quota_blocked"=>"Provider quota blocked",
            "walk_started"=>"Download walk started",
            "walk_failed"=>"Download walk failed",
            "walk_deferred"=>"Download walk deferred",
            "walk_quota_blocked"=>"Download walk quota blocked",
            "link_health_repaired"=>"Link health repaired",
            "link_health_deferred"=>"Link health deferred",
            _=>"Provider event",
        }.to_string();
        events.push(TimelineEvent{id:Some(a.id),at:a.at,kind:a.kind,title,
            detail:a.detail.unwrap_or_default(),provider:a.provider,walk_id:a.walk_id});
    }
    events.sort_by_key(|e|(e.at,e.id.unwrap_or(0)));
    Ok(events)
}

const DUP_SQL: &str = "SELECT fe.id AS entry_id, fe.media_item_id, m.title AS item_title, \
    lower(s.info_hash) AS info_hash, fe.original_filename, fe.file_size, fe.provider, \
    fe.resolution, fe.ranking_profile_name, fe.path, fe.created_at \
    FROM filesystem_entries fe JOIN streams s ON s.id = fe.stream_id \
    JOIN media_items m ON m.id = fe.media_item_id \
    WHERE fe.entry_type='media' AND fe.stream_id IS NOT NULL \
    AND ($1::bigint IS NULL OR fe.media_item_id = $1) \
    AND EXISTS (SELECT 1 FROM filesystem_entries fe2 JOIN streams s2 ON s2.id=fe2.stream_id \
      WHERE fe2.entry_type='media' AND fe2.media_item_id=fe.media_item_id AND fe2.id<>fe.id \
      AND lower(s2.info_hash)=lower(s.info_hash) \
      AND fe2.original_filename IS NOT DISTINCT FROM fe.original_filename \
      AND fe2.file_size=fe.file_size) \
    ORDER BY fe.media_item_id, lower(s.info_hash), fe.created_at";

pub async fn duplicate_versions(item_id: Option<i64>) -> Result<Vec<DuplicateVersion>> {
    let rows=orm().query_all_raw(Statement::from_sql_and_values(DbBackend::Postgres,DUP_SQL,
        [item_id.into()])).await?;
    let mut out=Vec::new();
    for row in &rows {
        out.push(DuplicateVersion{
            entry_id:row.try_get("","entry_id")?, media_item_id:row.try_get("","media_item_id")?,
            item_title:row.try_get("","item_title")?, info_hash:row.try_get("","info_hash")?,
            original_filename:row.try_get("","original_filename")?, file_size:row.try_get("","file_size")?,
            provider:row.try_get("","provider")?, resolution:row.try_get("","resolution")?,
            ranking_profile_name:row.try_get("","ranking_profile_name")?, path:row.try_get("","path")?,
            created_at:row.try_get("","created_at")?, is_keeper:false});
    }
    // Keeper per group: canonical untagged path first, else oldest.
    let mut seen=std::collections::HashSet::new();
    let mut order:Vec<usize>=(0..out.len()).collect();
    order.sort_by_key(|&i|(out[i].ranking_profile_name.is_some(), out[i].created_at));
    for i in order {
        let key=(out[i].media_item_id,out[i].info_hash.clone(),out[i].original_filename.clone(),out[i].file_size);
        if seen.insert(key) { out[i].is_keeper=true; }
    }
    Ok(out)
}

/// Collapse identical copies for one item. Keeper path/id never changes
/// (Plex resume/artwork survive); best provider transplanted onto keeper,
/// library_profiles unioned, losers deleted. Never blacklists.
pub async fn dedupe_identical(item_id: i64) -> Result<u64> {
    let groups=duplicate_versions(Some(item_id)).await?;
    let mut deleted=0u64;
    let mut keys=std::collections::HashSet::new();
    for g in &groups { keys.insert((g.info_hash.clone(),g.original_filename.clone(),g.file_size)); }
    for key in keys {
        let members:Vec<&DuplicateVersion>=groups.iter().filter(|g|g.info_hash==key.0&&g.original_filename==key.1&&g.file_size==key.2).collect();
        let Some(keeper)=members.iter().find(|g|g.is_keeper) else{continue};
        let best=members.iter().min_by_key(|g|provider_rank(g.provider.as_deref())).unwrap();
        if best.entry_id!=keeper.entry_id {
            orm().execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
                "UPDATE filesystem_entries k SET provider=b.provider, plugin=b.plugin, \
                 download_url=b.download_url, provider_download_id=b.provider_download_id, \
                 stream_url=NULL, updated_at=NOW() FROM filesystem_entries b \
                 WHERE k.id=$1 AND b.id=$2",[keeper.entry_id.into(),best.entry_id.into()])).await?;
        }
        // Union library_profiles (JSON array) from losers into keeper.
        orm().execute_raw(Statement::from_sql_and_values(DbBackend::Postgres,
            "UPDATE filesystem_entries k SET library_profiles = (SELECT COALESCE(jsonb_agg(DISTINCT v),'[]'::jsonb) \
             FROM filesystem_entries fe, LATERAL jsonb_array_elements(COALESCE(fe.library_profiles,'[]'::jsonb)) v \
             WHERE fe.id = ANY($2)) WHERE k.id=$1 AND EXISTS (SELECT 1 FROM filesystem_entries fe WHERE fe.id=ANY($2) AND fe.library_profiles IS NOT NULL)",
            [keeper.entry_id.into(), members.iter().map(|g|g.entry_id).collect::<Vec<_>>().into()])).await?;
        let losers:Vec<i64>=members.iter().filter(|g|!g.is_keeper).map(|g|g.entry_id).collect();
        deleted+=losers.len() as u64;
        super::delete_filesystem_entries(&losers).await?;
    }
    Ok(deleted)
}

pub async fn provider_metrics() -> Result<Vec<ProviderMetric>> {
    let rows=orm().query_all_raw(Statement::from_sql_and_values(DbBackend::Postgres,
        "SELECT COALESCE(fe.provider,'unknown') AS provider, count(*) AS entries, \
         COALESCE(sum(fe.file_size),0)::float8/1e9 AS total_gb, \
         (SELECT count(*) FROM media_item_blacklisted_streams b WHERE b.provider=fe.provider AND (b.expires_at IS NULL OR b.expires_at>NOW())) AS bl_active, \
         (SELECT count(*) FROM media_item_blacklisted_streams b WHERE b.provider=fe.provider AND b.reason='dead-data') AS bl_dead, \
         (SELECT count(*) FROM media_item_blacklisted_streams b WHERE b.provider=fe.provider AND b.reason='quota-era') AS bl_quota \
         FROM filesystem_entries fe WHERE fe.entry_type='media' GROUP BY fe.provider ORDER BY entries DESC",[])).await?;
    let mut out=Vec::new();
    for row in &rows { out.push(ProviderMetric{
        provider:row.try_get("","provider")?, entries:row.try_get("","entries")?,
        total_gb:row.try_get("","total_gb")?, blacklisted_active:row.try_get("","bl_active")?,
        blacklisted_dead_data:row.try_get("","bl_dead")?, blacklisted_quota_era:row.try_get("","bl_quota")?}); }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::provider_rank;
    #[test] fn provider_order_rd_pm_tb() {
        assert!(provider_rank(Some("realdebrid"))<provider_rank(Some("premiumize")));
        assert!(provider_rank(Some("premiumize"))<provider_rank(Some("torbox")));
        assert!(provider_rank(Some("torbox"))<provider_rank(None));
    }
}

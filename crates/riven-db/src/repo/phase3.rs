//! Phase 3: request timeline, duplicate versions, provider metrics.
//! Derived from existing state (media_items, candidates, blacklist,
//! filesystem_entries) — no new event table, so history is honest about
//! what was recorded and never invents provider attempts.

use std::collections::{BTreeMap, BTreeSet};

use anyhow::Result;
use chrono::{DateTime, Utc};
use riven_core::settings::LibraryProfileMembership;
use sea_orm::{ConnectionTrait, DbBackend, FromQueryResult, Statement, TransactionTrait};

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
    let rows = orm()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT title, state::text AS state, is_requested, created_at, indexed_at, scraped_at, \
         last_scrape_attempt_at, scraped_times, failed_attempts, \
         (SELECT count(*) FROM media_item_streams ms WHERE ms.media_item_id = m.id) AS candidates \
         FROM media_items m WHERE m.id = $1",
            [item_id.into()],
        ))
        .await?;
    let Some(row) = rows.first() else {
        return Ok(Vec::new());
    };
    let mut events = Vec::new();
    let created: DateTime<Utc> = row.try_get("", "created_at")?;
    let requested: bool = row.try_get("", "is_requested")?;
    events.push(TimelineEvent {
        id: None,
        provider: None,
        walk_id: None,
        at: created,
        kind: "requested".into(),
        title: if requested {
            "Requested".into()
        } else {
            "Added to library".into()
        },
        detail: row.try_get::<String>("", "title")?,
    });
    if let Some(at) = row.try_get::<Option<DateTime<Utc>>>("", "indexed_at")? {
        events.push(TimelineEvent {
            id: None,
            provider: None,
            walk_id: None,
            at,
            kind: "indexed".into(),
            title: "Indexed".into(),
            detail: "Metadata matched".into(),
        });
    }
    let candidates: i64 = row.try_get("", "candidates")?;
    if let Some(at) = row.try_get::<Option<DateTime<Utc>>>("", "scraped_at")? {
        events.push(TimelineEvent {
            id: None,
            provider: None,
            walk_id: None,
            at,
            kind: "scraped".into(),
            title: "Scraped".into(),
            detail: format!("{candidates} candidate streams recorded"),
        });
    }
    if let Some(at) = row.try_get::<Option<DateTime<Utc>>>("", "last_scrape_attempt_at")? {
        let times: i32 = row.try_get("", "scraped_times")?;
        let failed: i32 = row.try_get("", "failed_attempts")?;
        events.push(TimelineEvent {
            id: None,
            provider: None,
            walk_id: None,
            at,
            kind: "attempt".into(),
            title: "Latest scrape attempt".into(),
            detail: format!(
                "{times} scrape(s), {failed} failed attempt(s), {candidates} candidates"
            ),
        });
    }
    for entry in super::list_blacklisted_streams(item_id).await? {
        if entry.active {
            events.push(TimelineEvent {
                id: None,
                provider: None,
                walk_id: None,
                at: entry.created_at,
                kind: "blocked".into(),
                title: "Candidate blocked".into(),
                detail: format!(
                    "{} on {} — {}",
                    entry.reason.as_str(),
                    entry.provider.as_deref().unwrap_or("unknown provider"),
                    entry.title.as_deref().unwrap_or("stream")
                ),
            });
        }
    }
    for entry in super::get_media_entries(item_id).await? {
        events.push(TimelineEvent {
            id: None,
            provider: None,
            walk_id: None,
            at: entry.created_at,
            kind: "landed".into(),
            title: "Landed".into(),
            detail: format!(
                "{} · {} · {:.1} GB",
                entry.provider.as_deref().unwrap_or("unknown provider"),
                entry.resolution.as_deref().unwrap_or("unknown quality"),
                entry.file_size as f64 / 1e9
            ),
        });
    }
    let state: String = row.try_get("", "state")?;
    let blocked = match state.as_str() {
        "failed" => Some("Failed after repeated attempts — retry or manual scrape"),
        "paused" => Some("Paused — unpause to resume"),
        "unreleased" => Some("Not released yet"),
        "indexed" => Some("Waiting to scrape"),
        "scraped" => Some(
            "Candidates found, waiting to download — provider quota or verification may be blocking",
        ),
        "ongoing" | "partially_completed" => {
            Some("In progress — some episodes/seasons still missing")
        }
        _ => None,
    };
    if let Some(detail) = blocked {
        events.push(TimelineEvent {
            id: None,
            provider: None,
            walk_id: None,
            at: Utc::now(),
            kind: "status".into(),
            title: format!("Status: {state}"),
            detail: detail.into(),
        });
    } else if state == "completed" {
        events.push(TimelineEvent {
            id: None,
            provider: None,
            walk_id: None,
            at: Utc::now(),
            kind: "status".into(),
            title: "Status: completed".into(),
            detail: "In library and playable".into(),
        });
    }
    // Phase 5: real recorded attempts/walks (latest 200), excluding
    // dead_data whose blacklist event above is richer.
    for a in super::provider_attempt_history(item_id, 200, None)
        .await
        .unwrap_or_default()
    {
        if a.kind == "dead_data" {
            continue;
        }
        let title = match a.kind.as_str() {
            "attempt_succeeded" => "Provider attempt succeeded",
            "attempt_failed" => "Provider attempt failed",
            "attempt_deferred" => "Provider attempt deferred",
            "attempt_quota_blocked" => "Provider quota blocked",
            "walk_started" => "Download walk started",
            "walk_failed" => "Download walk failed",
            "walk_deferred" => "Download walk deferred",
            "walk_quota_blocked" => "Download walk quota blocked",
            "link_health_repaired" => "Link health repaired",
            "link_health_deferred" => "Link health deferred",
            _ => "Provider event",
        }
        .to_string();
        events.push(TimelineEvent {
            id: Some(a.id),
            at: a.at,
            kind: a.kind,
            title,
            detail: a.detail.unwrap_or_default(),
            provider: a.provider,
            walk_id: a.walk_id,
        });
    }
    events.sort_by_key(|e| (e.at, e.id.unwrap_or(0)));
    Ok(events)
}

// Cross-item TV duplicates are intentionally NOT matched here (`fe2.media_item_id =
// fe.media_item_id` is required):
// 1. All TV download persistence paths (`persist_episode`, `persist_season`, and
//    `persist_show` via `persist_matched_episodes`) create `entry_type = 'media'`
//    rows exclusively against the leaf *episode* `media_item_id` — never against
//    the parent season or show — so season-pack and single-episode copies of the
//    same episode already share one `media_item_id`.
// 2. Partial unique indexes (`idx_media_items_show_tvdb_unique`, `idx_seasons_unique`,
//    `idx_episodes_unique`) enforce a single canonical episode row per identified
//    `(show, season_number, episode_number)`; any unidentified (`tvdb_id IS NULL`)
//    or null-numbered rows cannot be proven to represent the same episode safely.
// 3. Multi-episode files (e.g. `S01E01E02.mkv`) legitimately produce entries with
//    identical `(info_hash, original_filename, file_size)` under *different*
//    episode `media_item_id`s, so collapsing across `media_item_id` would destroy
//    sibling episode coverage.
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
    ORDER BY fe.media_item_id, lower(s.info_hash), fe.created_at, fe.id";

pub async fn duplicate_versions(item_id: Option<i64>) -> Result<Vec<DuplicateVersion>> {
    let rows = orm()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            DUP_SQL,
            [item_id.into()],
        ))
        .await?;
    let mut out = Vec::new();
    for row in &rows {
        out.push(DuplicateVersion {
            entry_id: row.try_get("", "entry_id")?,
            media_item_id: row.try_get("", "media_item_id")?,
            item_title: row.try_get("", "item_title")?,
            info_hash: row.try_get("", "info_hash")?,
            original_filename: row.try_get("", "original_filename")?,
            file_size: row.try_get("", "file_size")?,
            provider: row.try_get("", "provider")?,
            resolution: row.try_get("", "resolution")?,
            ranking_profile_name: row.try_get("", "ranking_profile_name")?,
            path: row.try_get("", "path")?,
            created_at: row.try_get("", "created_at")?,
            is_keeper: false,
        });
    }
    // Keeper per group: canonical untagged path first, else oldest, tie-broken by entry_id.
    let mut seen = std::collections::HashSet::new();
    let mut order: Vec<usize> = (0..out.len()).collect();
    order.sort_by_key(|&i| {
        (
            out[i].ranking_profile_name.is_some(),
            out[i].created_at,
            out[i].entry_id,
        )
    });
    for i in order {
        let key = (
            out[i].media_item_id,
            out[i].info_hash.clone(),
            out[i].original_filename.clone(),
            out[i].file_size,
        );
        if seen.insert(key) {
            out[i].is_keeper = true;
        }
    }
    Ok(out)
}

#[derive(Debug, Clone, FromQueryResult)]
struct LockedMediaCandidate {
    entry_id: i64,
    media_item_id: i64,
    info_hash: String,
    original_filename: Option<String>,
    file_size: i64,
    ranking_profile_name: Option<String>,
    created_at: DateTime<Utc>,
    provider: Option<String>,
    plugin: Option<String>,
    download_url: Option<String>,
    stream_url: Option<String>,
    provider_download_id: Option<String>,
    usenet_info_hash: Option<String>,
    usenet_file_index: Option<i32>,
    library_profiles: Option<serde_json::Value>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct TransplantFields {
    source_entry_id: i64,
    provider: Option<String>,
    plugin: Option<String>,
    download_url: Option<String>,
    provider_download_id: Option<String>,
    usenet_info_hash: Option<String>,
    usenet_file_index: Option<i32>,
    stream_url: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct GroupDedupePlan {
    keeper_id: i64,
    transplant: Option<TransplantFields>,
    merged_library_profiles: Option<serde_json::Value>,
    update_library_profiles: bool,
    displaced_usenet_hash: Option<String>,
    loser_ids: Vec<i64>,
}

fn non_empty_url(url: Option<&str>) -> Option<&str> {
    url.filter(|u| !u.trim().is_empty())
}

fn parse_usenet_marker(url: &str) -> Option<(String, i32)> {
    let rest = url.strip_prefix("usenet://")?;
    let rest = rest.split(['?', '#']).next().unwrap_or(rest);
    let (hash, idx_str) = rest.split_once('/')?;
    if hash.is_empty() || idx_str.contains('/') {
        return None;
    }
    Some((hash.to_string(), idx_str.parse::<i32>().ok()?))
}

fn is_usenet_candidate(c: &LockedMediaCandidate) -> bool {
    c.usenet_info_hash.is_some()
        || c.provider
            .as_deref()
            .is_some_and(|p| p.eq_ignore_ascii_case("usenet"))
        || c.stream_url
            .as_deref()
            .is_some_and(|u| u.starts_with("usenet://"))
        || c.download_url
            .as_deref()
            .is_some_and(|u| u.starts_with("usenet://"))
}

fn build_transplant_fields(c: &LockedMediaCandidate) -> TransplantFields {
    if is_usenet_candidate(c) {
        let parsed = c
            .stream_url
            .as_deref()
            .and_then(parse_usenet_marker)
            .or_else(|| c.download_url.as_deref().and_then(parse_usenet_marker));
        let usenet_info_hash = c
            .usenet_info_hash
            .clone()
            .or_else(|| parsed.as_ref().map(|(h, _)| h.clone()));
        let usenet_file_index = c.usenet_file_index.or_else(|| parsed.map(|(_, idx)| idx));
        let stream_url = c
            .stream_url
            .as_deref()
            .filter(|u| u.starts_with("usenet://"))
            .map(str::to_owned)
            .or_else(|| {
                c.download_url
                    .as_deref()
                    .filter(|u| u.starts_with("usenet://"))
                    .map(str::to_owned)
            })
            .or_else(|| {
                usenet_info_hash
                    .as_ref()
                    .zip(usenet_file_index)
                    .map(|(h, idx)| format!("usenet://{h}/{idx}"))
            });
        let download_url = non_empty_url(c.download_url.as_deref())
            .map(str::to_owned)
            .or_else(|| stream_url.clone());

        TransplantFields {
            source_entry_id: c.entry_id,
            provider: c.provider.clone(),
            plugin: c.plugin.clone(),
            download_url,
            provider_download_id: c.provider_download_id.clone(),
            usenet_info_hash,
            usenet_file_index,
            stream_url,
        }
    } else {
        TransplantFields {
            source_entry_id: c.entry_id,
            provider: c.provider.clone(),
            plugin: c.plugin.clone(),
            download_url: non_empty_url(c.download_url.as_deref()).map(str::to_owned),
            provider_download_id: c.provider_download_id.clone(),
            // Clear stale usenet identity when transplanting a debrid/HTTP provider onto keeper,
            // and clear stream_url so the link resolver mints a fresh CDN link on next open.
            usenet_info_hash: None,
            usenet_file_index: None,
            stream_url: None,
        }
    }
}

/// Select the keeper index in a duplicate group: untagged canonical path first,
/// then oldest `created_at`, tie-broken deterministically by `entry_id`.
fn select_keeper_index(members: &[&LockedMediaCandidate]) -> usize {
    (0..members.len())
        .min_by_key(|&i| {
            (
                members[i].ranking_profile_name.is_some(),
                members[i].created_at,
                members[i].entry_id,
            )
        })
        .expect("duplicate group is non-empty")
}

/// Pick provider-identity fields to transplant onto `keeper`, if any loser is
/// strictly better ranked AND carries a usable `download_url`.
///
/// Skipping URL-less candidates (rather than `COALESCE`-ing `download_url` across
/// rows) prevents pairing `best.provider`/`best.plugin` with `keeper`'s mismatched
/// provider URL, and preferring `keeper` on equal rank avoids clobbering a live
/// `download_url`/`stream_url` on ties.
fn select_transplant(
    keeper: &LockedMediaCandidate,
    members: &[&LockedMediaCandidate],
) -> Option<TransplantFields> {
    let keeper_rank = provider_rank(keeper.provider.as_deref());
    members
        .iter()
        .copied()
        .filter(|c| c.entry_id != keeper.entry_id)
        .filter(|c| provider_rank(c.provider.as_deref()) < keeper_rank)
        .filter_map(|c| {
            let fields = build_transplant_fields(c);
            // Never overwrite keeper with a null/empty download_url.
            fields.download_url.is_some().then_some((c, fields))
        })
        .min_by_key(|(c, _)| {
            (
                provider_rank(c.provider.as_deref()),
                c.ranking_profile_name.is_some(),
                c.created_at,
                c.entry_id,
            )
        })
        .map(|(_, fields)| fields)
}

/// Union `library_profiles` across every member (keeper + losers) into the
/// canonical sorted, deduplicated JSON string array produced by
/// [`LibraryProfileMembership::into_json`]. Returns `None` only when every
/// member's `library_profiles` column is SQL `NULL`; malformed non-array JSON
/// values or non-string array elements are ignored without error.
pub(crate) fn merge_library_profiles<'a>(
    profiles: impl IntoIterator<Item = Option<&'a serde_json::Value>>,
) -> Option<serde_json::Value> {
    let mut any_non_null = false;
    let mut keys = Vec::new();
    for value in profiles {
        let Some(val) = value else { continue };
        any_non_null = true;
        if let Some(arr) = val.as_array() {
            for elem in arr {
                if let Some(s) = elem.as_str() {
                    keys.push(s.to_owned());
                }
            }
        }
    }
    if !any_non_null {
        return None;
    }
    Some(LibraryProfileMembership::new(keys).into_json())
}

fn plan_dedupe(candidates: &[LockedMediaCandidate]) -> Vec<GroupDedupePlan> {
    let mut groups: BTreeMap<(i64, String, Option<String>, i64), Vec<&LockedMediaCandidate>> =
        BTreeMap::new();
    for c in candidates {
        groups
            .entry((
                c.media_item_id,
                c.info_hash.clone(),
                c.original_filename.clone(),
                c.file_size,
            ))
            .or_default()
            .push(c);
    }

    let mut plans = Vec::new();
    for members in groups.into_values() {
        if members.len() < 2 {
            continue;
        }
        let keeper_idx = select_keeper_index(&members);
        let keeper = members[keeper_idx];
        let transplant = select_transplant(keeper, &members);
        let displaced_usenet_hash = match (&keeper.usenet_info_hash, &transplant) {
            (Some(old_hash), Some(t)) if t.usenet_info_hash.as_ref() != Some(old_hash) => {
                Some(old_hash.clone())
            }
            _ => None,
        };
        let merged_library_profiles =
            merge_library_profiles(members.iter().map(|m| m.library_profiles.as_ref()));
        let update_library_profiles = merged_library_profiles != keeper.library_profiles;
        let loser_ids: Vec<i64> = members
            .iter()
            .filter(|m| m.entry_id != keeper.entry_id)
            .map(|m| m.entry_id)
            .collect();

        plans.push(GroupDedupePlan {
            keeper_id: keeper.entry_id,
            transplant,
            merged_library_profiles,
            update_library_profiles,
            displaced_usenet_hash,
            loser_ids,
        });
    }
    plans
}

/// Collapse identical copies for one item atomically inside a single DB
/// transaction. Keeper path/id never changes (Plex resume/artwork survive);
/// strictly better provider fields are transplanted onto keeper,
/// `library_profiles` are unioned across keeper and losers, and losers are
/// deleted. Never blacklists.
pub async fn dedupe_identical(item_id: i64) -> Result<u64> {
    let tx = orm().begin().await?;

    // Lock all media stream entries for this item in primary-key order so
    // concurrent download/refresh/delete paths cannot mutate or remove rows
    // between group derivation, transplant, profile union, and loser deletion.
    let candidates = LockedMediaCandidate::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT fe.id AS entry_id, fe.media_item_id, lower(s.info_hash) AS info_hash, \
                fe.original_filename, fe.file_size, fe.ranking_profile_name, fe.created_at, \
                fe.provider, fe.plugin, fe.download_url, fe.stream_url, \
                fe.provider_download_id, fe.usenet_info_hash, fe.usenet_file_index, \
                fe.library_profiles \
         FROM filesystem_entries fe \
         JOIN streams s ON s.id = fe.stream_id \
         WHERE fe.media_item_id = $1 \
           AND fe.entry_type = 'media' \
           AND fe.stream_id IS NOT NULL \
         ORDER BY fe.id \
         FOR UPDATE OF fe",
        [item_id.into()],
    ))
    .all(&tx)
    .await?;

    let plans = plan_dedupe(&candidates);
    if plans.is_empty() {
        tx.commit().await?;
        return Ok(0);
    }

    let mut all_losers: Vec<i64> = Vec::new();
    let mut usenet_hashes: BTreeSet<String> = BTreeSet::new();

    for plan in plans {
        if plan.loser_ids.is_empty() {
            continue;
        }
        if let Some(hash) = plan.displaced_usenet_hash {
            usenet_hashes.insert(hash);
        }
        match (plan.transplant, plan.update_library_profiles) {
            (Some(t), true) => {
                tx.execute_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    "UPDATE filesystem_entries \
                     SET provider = $2, plugin = $3, download_url = $4, \
                         provider_download_id = $5, usenet_info_hash = $6, \
                         usenet_file_index = $7, stream_url = $8, \
                         library_profiles = $9, updated_at = NOW() \
                     WHERE id = $1 AND entry_type = 'media'",
                    [
                        plan.keeper_id.into(),
                        t.provider.into(),
                        t.plugin.into(),
                        t.download_url.into(),
                        t.provider_download_id.into(),
                        t.usenet_info_hash.into(),
                        t.usenet_file_index.into(),
                        t.stream_url.into(),
                        plan.merged_library_profiles.into(),
                    ],
                ))
                .await?;
            }
            (Some(t), false) => {
                tx.execute_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    "UPDATE filesystem_entries \
                     SET provider = $2, plugin = $3, download_url = $4, \
                         provider_download_id = $5, usenet_info_hash = $6, \
                         usenet_file_index = $7, stream_url = $8, \
                         updated_at = NOW() \
                     WHERE id = $1 AND entry_type = 'media'",
                    [
                        plan.keeper_id.into(),
                        t.provider.into(),
                        t.plugin.into(),
                        t.download_url.into(),
                        t.provider_download_id.into(),
                        t.usenet_info_hash.into(),
                        t.usenet_file_index.into(),
                        t.stream_url.into(),
                    ],
                ))
                .await?;
            }
            (None, true) => {
                tx.execute_raw(Statement::from_sql_and_values(
                    DbBackend::Postgres,
                    "UPDATE filesystem_entries \
                     SET library_profiles = $2, updated_at = NOW() \
                     WHERE id = $1 AND entry_type = 'media'",
                    [plan.keeper_id.into(), plan.merged_library_profiles.into()],
                ))
                .await?;
            }
            (None, false) => {}
        }
        all_losers.extend(plan.loser_ids);
    }

    all_losers.sort_unstable();
    all_losers.dedup();

    // Inline DELETE ... RETURNING inside the transaction so row deletion commits
    // atomically with the keeper updates. Orphaned usenet_meta cleanup and item
    // state recomputation run on the pool immediately after commit — safe for
    // transplanted usenet hashes because keeper already holds `usenet_info_hash`
    // in the committed snapshot when `delete_orphaned_usenet_metas` checks
    // `NOT EXISTS (SELECT 1 FROM filesystem_entries ...)`.
    let deleted_rows = tx
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "DELETE FROM filesystem_entries \
             WHERE id = ANY($1) AND entry_type = 'media' \
             RETURNING media_item_id, usenet_info_hash",
            [all_losers.into()],
        ))
        .await?;

    let deleted = deleted_rows.len() as u64;
    let mut media_item_ids: BTreeSet<i64> = BTreeSet::new();
    for row in &deleted_rows {
        media_item_ids.insert(row.try_get::<i64>("", "media_item_id")?);
        if let Some(hash) = row.try_get::<Option<String>>("", "usenet_info_hash")? {
            usenet_hashes.insert(hash);
        }
    }

    tx.commit().await?;

    if !usenet_hashes.is_empty() {
        let hashes: Vec<String> = usenet_hashes.into_iter().collect();
        super::delete_orphaned_usenet_metas(&hashes).await?;
    }
    if !media_item_ids.is_empty() {
        let item_ids: Vec<i64> = media_item_ids.into_iter().collect();
        super::state::recompute(&item_ids).await?;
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
    let mut out = Vec::new();
    for row in &rows {
        out.push(ProviderMetric {
            provider: row.try_get("", "provider")?,
            entries: row.try_get("", "entries")?,
            total_gb: row.try_get("", "total_gb")?,
            blacklisted_active: row.try_get("", "bl_active")?,
            blacklisted_dead_data: row.try_get("", "bl_dead")?,
            blacklisted_quota_era: row.try_get("", "bl_quota")?,
        });
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use chrono::TimeZone;
    use serde_json::json;

    use super::*;

    fn candidate(entry_id: i64, secs: i64) -> LockedMediaCandidate {
        LockedMediaCandidate {
            entry_id,
            media_item_id: 100,
            info_hash: "deadbeef".into(),
            original_filename: Some("Movie.2026.2160p.mkv".into()),
            file_size: 10_000_000_000,
            ranking_profile_name: None,
            created_at: Utc.timestamp_opt(1_700_000_000 + secs, 0).unwrap(),
            provider: Some("torbox".into()),
            plugin: Some("stremthru".into()),
            download_url: Some(format!("https://dl.example/{entry_id}")),
            stream_url: Some(format!("https://cdn.example/{entry_id}")),
            provider_download_id: None,
            usenet_info_hash: None,
            usenet_file_index: None,
            library_profiles: None,
        }
    }

    #[test]
    fn provider_order_rd_pm_tb() {
        assert!(provider_rank(Some("realdebrid")) < provider_rank(Some("premiumize")));
        assert_eq!(
            provider_rank(Some("Real-Debrid")),
            provider_rank(Some("realdebrid"))
        );
        assert!(provider_rank(Some("premiumize")) < provider_rank(Some("torbox")));
        assert!(provider_rank(Some("torbox")) < provider_rank(Some("usenet")));
        assert!(provider_rank(Some("usenet")) < provider_rank(None));
    }

    #[test]
    fn keeper_prefers_untagged_then_oldest_then_lowest_id() {
        let mut tagged_older = candidate(1, 0);
        tagged_older.ranking_profile_name = Some("ultra_hd".into());
        let untagged_newer = candidate(2, 50);
        let untagged_newest = candidate(3, 100);

        let plans = plan_dedupe(&[tagged_older, untagged_newest, untagged_newer]);
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].keeper_id, 2);
        assert_eq!(plans[0].loser_ids, vec![1, 3]);

        // Tie on both untagged status and created_at breaks by lowest entry_id.
        let tie_high = candidate(20, 10);
        let tie_low = candidate(10, 10);
        let tie_plans = plan_dedupe(&[tie_high, tie_low]);
        assert_eq!(tie_plans[0].keeper_id, 10);
        assert_eq!(tie_plans[0].loser_ids, vec![20]);
    }

    #[test]
    fn equal_rank_tie_prefers_keeper_and_never_clobbers_url() {
        let mut keeper = candidate(1, 0);
        keeper.provider = Some("realdebrid".into());
        keeper.download_url = Some("https://rd.example/good".into());
        keeper.stream_url = Some("https://cdn.rd.example/active".into());

        let mut loser_null_url = candidate(2, 10);
        loser_null_url.provider = Some("realdebrid".into());
        loser_null_url.download_url = None;

        let mut loser_other_url = candidate(3, 20);
        loser_other_url.provider = Some("Real-Debrid".into());
        loser_other_url.download_url = Some("https://rd.example/other".into());

        // Put losers before keeper in slice order to prove iteration order cannot
        // cause an equal-rank loser to overwrite keeper.
        let mut older_keeper = keeper;
        older_keeper.entry_id = 5;
        loser_null_url.created_at = Utc.timestamp_opt(1_700_000_100, 0).unwrap();
        loser_other_url.created_at = Utc.timestamp_opt(1_700_000_200, 0).unwrap();

        let plans = plan_dedupe(&[loser_null_url, loser_other_url, older_keeper]);
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].keeper_id, 5);
        assert_eq!(plans[0].transplant, None);
    }

    #[test]
    fn null_or_empty_download_url_on_better_rank_never_clobbers_keeper() {
        let mut keeper = candidate(1, 0);
        keeper.provider = Some("torbox".into());
        keeper.download_url = Some("https://tb.example/good".into());

        let mut rd_null = candidate(2, 10);
        rd_null.provider = Some("realdebrid".into());
        rd_null.download_url = None;

        let mut rd_blank = candidate(3, 20);
        rd_blank.provider = Some("realdebrid".into());
        rd_blank.download_url = Some("   ".into());

        // Only broken RD candidates exist -> skip transplant completely.
        let plans = plan_dedupe(&[keeper.clone(), rd_null.clone(), rd_blank.clone()]);
        assert_eq!(plans[0].keeper_id, 1);
        assert_eq!(plans[0].transplant, None);

        // Add a valid Premiumize candidate (rank 1 < TorBox rank 2): broken RD
        // rows are skipped and Premiumize is transplanted cleanly.
        let mut pm_valid = candidate(4, 30);
        pm_valid.provider = Some("premiumize".into());
        pm_valid.plugin = Some("stremthru".into());
        pm_valid.download_url = Some("https://pm.example/valid".into());
        pm_valid.provider_download_id = Some("pm-4".into());

        let plans_with_pm = plan_dedupe(&[keeper, rd_null, rd_blank, pm_valid]);
        let t = plans_with_pm[0]
            .transplant
            .as_ref()
            .expect("valid PM transplants");
        assert_eq!(t.source_entry_id, 4);
        assert_eq!(t.provider.as_deref(), Some("premiumize"));
        assert_eq!(t.download_url.as_deref(), Some("https://pm.example/valid"));
        assert_eq!(t.provider_download_id.as_deref(), Some("pm-4"));
        assert_eq!(t.stream_url, None);
    }

    #[test]
    fn usenet_best_transplants_usenet_fields_and_preserves_stream_url() {
        let mut keeper = candidate(1, 0);
        keeper.provider = None;
        keeper.plugin = Some("unknown".into());
        keeper.download_url = None;
        keeper.stream_url = None;

        let mut usenet_loser = candidate(2, 10);
        usenet_loser.provider = Some("usenet".into());
        usenet_loser.plugin = Some("usenet".into());
        usenet_loser.download_url = Some("usenet://abc123hash/3".into());
        usenet_loser.stream_url = Some("usenet://abc123hash/3".into());
        usenet_loser.provider_download_id = None;
        usenet_loser.usenet_info_hash = Some("abc123hash".into());
        usenet_loser.usenet_file_index = Some(3);

        let plans = plan_dedupe(&[keeper, usenet_loser]);
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].displaced_usenet_hash, None);
        let t = plans[0].transplant.as_ref().expect("usenet beats None");
        assert_eq!(t.source_entry_id, 2);
        assert_eq!(t.provider.as_deref(), Some("usenet"));
        assert_eq!(t.plugin.as_deref(), Some("usenet"));
        assert_eq!(t.download_url.as_deref(), Some("usenet://abc123hash/3"));
        assert_eq!(t.stream_url.as_deref(), Some("usenet://abc123hash/3"));
        assert_eq!(t.usenet_info_hash.as_deref(), Some("abc123hash"));
        assert_eq!(t.usenet_file_index, Some(3));
        assert_eq!(t.provider_download_id, None);
    }

    #[test]
    fn debrid_best_over_usenet_keeper_clears_stale_usenet_fields() {
        let mut usenet_keeper = candidate(1, 0);
        usenet_keeper.provider = Some("usenet".into());
        usenet_keeper.plugin = Some("usenet".into());
        usenet_keeper.download_url = Some("usenet://nzbhash99/0".into());
        usenet_keeper.stream_url = Some("usenet://nzbhash99/0".into());
        usenet_keeper.usenet_info_hash = Some("nzbhash99".into());
        usenet_keeper.usenet_file_index = Some(0);

        let mut rd_loser = candidate(2, 10);
        rd_loser.provider = Some("realdebrid".into());
        rd_loser.plugin = Some("stremthru".into());
        rd_loser.download_url = Some("https://rd.example/dl".into());
        rd_loser.stream_url = Some("https://cdn.rd.example/temp".into());
        rd_loser.provider_download_id = Some("rd-dl-2".into());
        rd_loser.usenet_info_hash = None;
        rd_loser.usenet_file_index = None;

        let plans = plan_dedupe(&[usenet_keeper, rd_loser]);
        assert_eq!(plans.len(), 1);
        assert_eq!(
            plans[0].displaced_usenet_hash.as_deref(),
            Some("nzbhash99"),
            "displaced keeper usenet hash must be tracked for post-commit orphan cleanup"
        );
        let t = plans[0].transplant.as_ref().expect("RD beats usenet");
        assert_eq!(t.provider.as_deref(), Some("realdebrid"));
        assert_eq!(t.plugin.as_deref(), Some("stremthru"));
        assert_eq!(t.download_url.as_deref(), Some("https://rd.example/dl"));
        assert_eq!(t.provider_download_id.as_deref(), Some("rd-dl-2"));
        assert_eq!(t.usenet_info_hash, None);
        assert_eq!(t.usenet_file_index, None);
        assert_eq!(t.stream_url, None);
    }

    #[test]
    fn profile_union_preserves_coverage_handles_malformed_and_roundtrips() {
        // Keeper + losers union is sorted, deduplicated, and round-trips through from_json.
        let mut keeper = candidate(1, 0);
        keeper.library_profiles = Some(json!(["kids", "default"]));
        let mut loser1 = candidate(2, 10);
        loser1.library_profiles = Some(json!(["anime", "kids"]));
        let mut loser2 = candidate(3, 20);
        loser2.library_profiles = None;

        let plans = plan_dedupe(&[keeper, loser1, loser2]);
        assert!(plans[0].update_library_profiles);
        assert_eq!(
            plans[0].merged_library_profiles,
            Some(json!(["anime", "default", "kids"]))
        );
        assert_eq!(
            LibraryProfileMembership::from_json(plans[0].merged_library_profiles.as_ref()),
            LibraryProfileMembership(vec!["anime".into(), "default".into(), "kids".into()])
        );

        // Keeper profiles are preserved when losers are NULL or empty.
        let preserved =
            merge_library_profiles([Some(&json!(["curated", "kids"])), None, Some(&json!([]))]);
        assert_eq!(preserved, Some(json!(["curated", "kids"])));

        // All NULL stays None (no spurious write).
        assert_eq!(merge_library_profiles([None, None]), None);

        // Non-array JSON values ('null'::jsonb, objects, scalars) and non-string
        // elements never error and still yield a valid array from_json accepts.
        let malformed = merge_library_profiles([
            Some(&json!(null)),
            Some(&json!({"unexpected": true})),
            Some(&json!(42)),
            Some(&json!(["valid_profile", 123, null, {"bad": 1}])),
        ]);
        assert_eq!(malformed, Some(json!(["valid_profile"])));
        assert_eq!(
            LibraryProfileMembership::from_json(malformed.as_ref()),
            LibraryProfileMembership(vec!["valid_profile".into()])
        );
    }

    #[test]
    fn plan_dedupe_skips_singletons_and_isolates_groups() {
        let singleton = candidate(1, 0);
        let mut g1_a = candidate(2, 10);
        g1_a.info_hash = "hash_one".into();
        let mut g1_b = candidate(3, 20);
        g1_b.info_hash = "hash_one".into();

        // Different original_filename (None vs Some) must not merge with g1.
        let mut different_name = candidate(4, 30);
        different_name.info_hash = "hash_one".into();
        different_name.original_filename = None;

        let plans = plan_dedupe(&[singleton, g1_a, g1_b, different_name]);
        assert_eq!(plans.len(), 1);
        assert_eq!(plans[0].keeper_id, 2);
        assert_eq!(plans[0].loser_ids, vec![3]);
    }
}

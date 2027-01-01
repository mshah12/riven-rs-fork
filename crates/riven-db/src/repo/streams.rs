use anyhow::Result;
use chrono::Utc;
use riven_core::blacklist::BlacklistReason;
use riven_core::entities::{
    filesystem_entries, media_item_blacklisted_streams, media_item_streams, media_items, streams,
};
use riven_core::types::FileSystemEntryType;
use sea_orm::ActiveValue::{Set, Unchanged};
use sea_orm::sea_query::{Expr, OnConflict};
use sea_orm::{
    ActiveModelTrait, ColumnTrait, Condition, ConnectionTrait, DbBackend, EntityTrait,
    FromQueryResult, QueryFilter, QueryOrder, QuerySelect, Statement, TransactionTrait,
};
use std::collections::{BTreeSet, HashSet};

use crate::entities::*;
use crate::orm;
use riven_rank::ResolutionRanks;

pub async fn upsert_stream(
    info_hash: &str,
    magnet: &str,
    parsed_data: Option<serde_json::Value>,
    rank: Option<i64>,
    file_size_bytes: Option<u64>,
) -> Result<Stream> {
    let row = StreamUpsert {
        info_hash: info_hash.to_owned(),
        magnet: magnet.to_owned(),
        parsed_data,
        rank,
        file_size_bytes,
    };
    upsert_streams(std::slice::from_ref(&row))
        .await?
        .pop()
        .ok_or_else(|| anyhow::anyhow!("upsert_stream returned no row"))
}

/// One row for [`upsert_streams`].
pub struct StreamUpsert {
    pub info_hash: String,
    pub magnet: String,
    pub parsed_data: Option<serde_json::Value>,
    pub rank: Option<i64>,
    pub file_size_bytes: Option<u64>,
}

/// Batch form of [`upsert_stream`] — one statement for the whole set instead of
/// one round trip per stream. A manual scrape can produce hundreds of results,
/// and at that size the per-row latency dominates the work.
///
/// Returns the upserted rows, in unspecified order. Postgres caps a statement
/// at 65535 bound parameters and this binds five per row, so the input is
/// chunked rather than trusted to be small.
///
/// Rows repeating an `info_hash` are collapsed to the first occurrence:
/// `ON CONFLICT DO UPDATE` rejects a statement that would touch the same target
/// row twice, so a duplicate would otherwise fail the whole batch.
pub async fn upsert_streams(rows: &[StreamUpsert]) -> Result<Vec<Stream>> {
    // Five columns are Set per row, so five bound parameters per row.
    const PARAMS_PER_ROW: usize = 5;
    const MAX_ROWS_PER_STATEMENT: usize = 65535 / PARAMS_PER_ROW;

    let mut seen: HashSet<&str> = HashSet::with_capacity(rows.len());
    let deduped: Vec<&StreamUpsert> = rows
        .iter()
        .filter(|row| seen.insert(row.info_hash.as_str()))
        .collect();

    let mut out = Vec::with_capacity(deduped.len());
    for chunk in deduped.chunks(MAX_ROWS_PER_STATEMENT) {
        let models = chunk.iter().map(|row| streams::ActiveModel {
            info_hash: Set(row.info_hash.clone()),
            magnet: Set(row.magnet.clone()),
            parsed_data: Set(row.parsed_data.clone()),
            rank: Set(row.rank),
            file_size_bytes: Set(row
                .file_size_bytes
                .map(|s| i64::try_from(s).unwrap_or(i64::MAX))),
            ..Default::default()
        });

        // The same conflict clause as the single-row `upsert_stream`, reading
        // the incoming values from EXCLUDED. Unlike that one this does go
        // through the builder: `OnConflict::value` takes an arbitrary
        // expression, so the CASE and COALESCE columns are expressible here.
        out.extend(
            streams::Entity::insert_many(models)
                .on_conflict(
                    OnConflict::column(streams::Column::InfoHash)
                        .value(
                            streams::Column::Magnet,
                            Expr::cust(
                                "CASE WHEN EXCLUDED.magnet <> '' \
                                 THEN EXCLUDED.magnet ELSE streams.magnet END",
                            ),
                        )
                        .value(
                            streams::Column::ParsedData,
                            Expr::cust("COALESCE(EXCLUDED.parsed_data, streams.parsed_data)"),
                        )
                        .value(
                            streams::Column::Rank,
                            Expr::cust("COALESCE(EXCLUDED.rank, streams.rank)"),
                        )
                        .value(
                            streams::Column::FileSizeBytes,
                            Expr::cust(
                                "COALESCE(EXCLUDED.file_size_bytes, streams.file_size_bytes)",
                            ),
                        )
                        .value(streams::Column::UpdatedAt, Expr::cust("NOW()"))
                        .to_owned(),
                )
                .exec_with_returning(orm())
                .await?,
        );
    }
    Ok(out)
}

/// Delete streams referenced by nothing — not a candidate list, not a
/// blacklist, not any item's active_stream, and not a filesystem entry. These
/// are stale cached scrape results that accumulate over time; they are
/// recreated on the next scrape, so deletion is fully recoverable. Run
/// periodically by the queue Scheduler. Returns the number of rows removed.
pub async fn delete_orphan_streams() -> Result<u64> {
    // Kept as a raw Statement: the DELETE has four correlated NOT EXISTS
    // subqueries against other tables, outside what the builder DELETE expresses.
    let result = orm()
        .execute_raw(Statement::from_string(
            DbBackend::Postgres,
            "DELETE FROM streams s \
             WHERE NOT EXISTS (SELECT 1 FROM media_item_streams m WHERE m.stream_id = s.id) \
               AND NOT EXISTS (SELECT 1 FROM media_item_blacklisted_streams b WHERE b.stream_id = s.id AND (b.expires_at IS NULL OR b.expires_at > now())) \
               AND NOT EXISTS (SELECT 1 FROM media_items i WHERE i.active_stream_id = s.id) \
               AND NOT EXISTS (SELECT 1 FROM filesystem_entries f WHERE f.stream_id = s.id)",
        ))
        .await?;
    Ok(result.rows_affected())
}

/// Record the actual file size for a stream (learned from a download attempt).
pub async fn update_stream_file_size(info_hash: &str, file_size_bytes: u64) -> Result<()> {
    streams::Entity::update_many()
        .col_expr(
            streams::Column::FileSizeBytes,
            Expr::value(i64::try_from(file_size_bytes).unwrap_or(i64::MAX)),
        )
        .col_expr(streams::Column::UpdatedAt, Expr::cust("NOW()"))
        .filter(streams::Column::InfoHash.eq(info_hash))
        .exec(orm())
        .await?;
    Ok(())
}

pub async fn link_stream_to_item(media_item_id: i64, stream_id: i64) -> Result<bool> {
    Ok(link_streams_to_item(media_item_id, &[stream_id]).await? > 0)
}

/// Batch form of [`link_stream_to_item`]: one insert for every link, and a
/// single state recompute afterwards rather than one per link.
///
/// Returns the number of links actually created (existing links conflict away).
pub async fn link_streams_to_item(media_item_id: i64, stream_ids: &[i64]) -> Result<u64> {
    if stream_ids.is_empty() {
        return Ok(0);
    }

    // Two columns Set per row, so two bound parameters per row.
    const MAX_ROWS_PER_STATEMENT: usize = 65535 / 2;

    let mut inserted = 0u64;
    for chunk in stream_ids.chunks(MAX_ROWS_PER_STATEMENT) {
        let models = chunk
            .iter()
            .map(|&stream_id| media_item_streams::ActiveModel {
                media_item_id: Set(media_item_id),
                stream_id: Set(stream_id),
            });
        // `do_nothing` + RETURNING gives back only the rows that were really
        // inserted, so existing links don't count towards the recompute below.
        // A chunk where every link already existed surfaces as
        // `RecordNotInserted` — the ON CONFLICT no-op, not an error.
        match media_item_streams::Entity::insert_many(models)
            .on_conflict(
                OnConflict::columns([
                    media_item_streams::Column::MediaItemId,
                    media_item_streams::Column::StreamId,
                ])
                .do_nothing()
                .to_owned(),
            )
            .exec_with_returning(orm())
            .await
        {
            Ok(rows) => inserted += rows.len() as u64,
            Err(sea_orm::DbErr::RecordNotInserted) => {}
            Err(error) => return Err(error.into()),
        }
    }

    if inserted > 0 {
        super::state::recompute(&[media_item_id]).await?;
    }
    Ok(inserted)
}

pub async fn get_streams_for_item(media_item_id: i64) -> Result<Vec<Stream>> {
    Ok(streams::Entity::find()
        .inner_join(media_item_streams::Entity)
        .filter(media_item_streams::Column::MediaItemId.eq(media_item_id))
        .into_model::<Stream>()
        .all(orm())
        .await?)
}

fn build_stream_query(ranks: &ResolutionRanks, limit_one: bool) -> String {
    format!(
        r#"SELECT s.* FROM streams s
           JOIN media_item_streams ms ON s.id = ms.stream_id
           WHERE ms.media_item_id = $1
             AND s.id NOT IN (
                 SELECT stream_id FROM media_item_blacklisted_streams
                 WHERE media_item_id = $1 AND (expires_at IS NULL OR expires_at > now())
             )
           ORDER BY
               s.rank DESC NULLS LAST,
               CASE COALESCE(s.parsed_data->>'resolution', 'unknown')
                   WHEN '2160p' THEN {r2160p}
                   WHEN '1440p' THEN {r1440p}
                   WHEN '1080p' THEN {r1080p}
                   WHEN '720p'  THEN {r720p}
                   WHEN '480p'  THEN {r480p}
                   WHEN '360p'  THEN {r360p}
                   WHEN 'unknown' THEN {unknown}
                   ELSE 0
               END DESC,
               s.id ASC
           LIMIT {limit}"#,
        r2160p = ranks.r2160p,
        r1440p = ranks.r1440p,
        r1080p = ranks.r1080p,
        r720p = ranks.r720p,
        r480p = ranks.r480p,
        r360p = ranks.r360p,
        unknown = ranks.unknown,
        limit = if limit_one { 1 } else { 500 }
    )
}

/// Scrape-time clear: drop non-permanent entries (fresh scrape re-judges
/// them) and any expired entry, including backfilled unknown rows whose
/// legacy `permanent` flag is still true.
pub async fn clear_blacklisted_streams(media_item_id: i64) -> Result<()> {
    media_item_blacklisted_streams::Entity::delete_many()
        .filter(media_item_blacklisted_streams::Column::MediaItemId.eq(media_item_id))
        .filter(
            Condition::any()
                .add(media_item_blacklisted_streams::Column::Permanent.eq(false))
                .add(media_item_blacklisted_streams::Column::ExpiresAt.lte(Utc::now())),
        )
        .exec(orm())
        .await?;
    super::state::recompute(&[media_item_id]).await?;
    Ok(())
}

/// One blacklist row joined with its stream, for audit display.
#[derive(Debug, Clone)]
pub struct BlacklistedStream {
    pub media_item_id: i64,
    pub stream_id: i64,
    pub info_hash: String,
    /// Release title from parsed data, when the scraper recorded one.
    pub title: Option<String>,
    pub reason: BlacklistReason,
    pub provider: Option<String>,
    pub permanent: bool,
    pub created_at: chrono::DateTime<Utc>,
    pub expires_at: Option<chrono::DateTime<Utc>>,
    /// False once `expires_at` has passed: the row is audit history only
    /// and no longer excludes the stream.
    pub active: bool,
}

/// Blacklist a stream (by info hash) for an item with an audit reason.
/// The reason decides permanence/TTL (see `riven_core::blacklist`):
/// dead-data / wrong-sequel / ai-upscale / manual are permanent and
/// survive the scrape-time clear; quota-era auto-expires in 24h and
/// unknown in 7d. Re-blacklisting refreshes reason/provider/timestamp,
/// so a resurfaced unknown row re-judged as dead becomes permanent.
/// Returns `false` if no matching stream row.
pub async fn blacklist_stream_by_hash_with_reason(
    media_item_id: i64,
    info_hash: &str,
    reason: BlacklistReason,
    provider: Option<&str>,
) -> Result<bool> {
    Ok(
        blacklist_streams_by_hashes_with_reason(media_item_id, &[info_hash], reason, provider)
            .await?
            > 0,
    )
}

/// Batch form of [`blacklist_stream_by_hash_with_reason`]: one lookup and
/// one upsert. Returns how many supplied hashes matched a stream.
pub async fn blacklist_streams_by_hashes_with_reason(
    media_item_id: i64,
    info_hashes: &[&str],
    reason: BlacklistReason,
    provider: Option<&str>,
) -> Result<usize> {
    if info_hashes.is_empty() {
        return Ok(0);
    }

    let stream_ids: Vec<i64> = streams::Entity::find()
        .filter(streams::Column::InfoHash.is_in(info_hashes.iter().copied()))
        .select_only()
        .column(streams::Column::Id)
        .into_tuple()
        .all(orm())
        .await?;
    if stream_ids.is_empty() {
        return Ok(0);
    }

    let now = Utc::now();
    let models = stream_ids
        .iter()
        .map(|&stream_id| media_item_blacklisted_streams::ActiveModel {
            media_item_id: Set(media_item_id),
            stream_id: Set(stream_id),
            permanent: Set(reason.is_permanent()),
            reason: Set(reason.as_str().to_owned()),
            provider: Set(provider.map(str::to_owned)),
            created_at: Set(now),
            expires_at: Set(reason.expires_at(now)),
        });
    media_item_blacklisted_streams::Entity::insert_many(models)
        .on_conflict(
            OnConflict::columns([
                media_item_blacklisted_streams::Column::MediaItemId,
                media_item_blacklisted_streams::Column::StreamId,
            ])
            .update_columns([
                media_item_blacklisted_streams::Column::Permanent,
                media_item_blacklisted_streams::Column::Reason,
                media_item_blacklisted_streams::Column::Provider,
                media_item_blacklisted_streams::Column::CreatedAt,
                media_item_blacklisted_streams::Column::ExpiresAt,
            ])
            .to_owned(),
        )
        .exec_without_returning(orm())
        .await?;

    if reason == BlacklistReason::DeadData {
        super::record_provider_event(
            provider,
            super::KIND_DEAD_DATA,
            Some(&format!("{} stream(s) blacklisted dead-data", stream_ids.len())),
            Some(media_item_id),
        )
        .await;
    }

    // Blacklisting changes `has_non_blacklisted_stream`, which can flip the item
    // out of `Scraped`; recompute so the derived state can't go stale.
    super::state::recompute(&[media_item_id]).await?;
    Ok(stream_ids.len())
}

/// Permanently blacklist a stream confirmed broken (dead data).
/// Kept for existing health-check / download callers.
pub async fn blacklist_stream_permanent_by_hash(
    media_item_id: i64,
    info_hash: &str,
) -> Result<bool> {
    blacklist_stream_by_hash_with_reason(media_item_id, info_hash, BlacklistReason::DeadData, None)
        .await
}

/// Batch form of [`blacklist_stream_permanent_by_hash`].
pub async fn blacklist_streams_permanent_by_hashes(
    media_item_id: i64,
    info_hashes: &[&str],
) -> Result<usize> {
    blacklist_streams_by_hashes_with_reason(
        media_item_id,
        info_hashes,
        BlacklistReason::DeadData,
        None,
    )
    .await
}

/// Every blacklist row for an item (active and expired), newest first.
pub async fn list_blacklisted_streams(media_item_id: i64) -> Result<Vec<BlacklistedStream>> {
    let rows = media_item_blacklisted_streams::Entity::find()
        .filter(media_item_blacklisted_streams::Column::MediaItemId.eq(media_item_id))
        .order_by_desc(media_item_blacklisted_streams::Column::CreatedAt)
        .all(orm())
        .await?;
    let stream_ids: Vec<i64> = rows.iter().map(|r| r.stream_id).collect();
    let streams_by_id: std::collections::HashMap<i64, streams::Model> = streams::Entity::find()
        .filter(streams::Column::Id.is_in(stream_ids))
        .all(orm())
        .await?
        .into_iter()
        .map(|s| (s.id, s))
        .collect();
    let now = Utc::now();
    Ok(rows
        .into_iter()
        .map(|row| {
            let stream = streams_by_id.get(&row.stream_id);
            BlacklistedStream {
                media_item_id: row.media_item_id,
                stream_id: row.stream_id,
                info_hash: stream.map(|s| s.info_hash.clone()).unwrap_or_default(),
                title: stream
                    .and_then(|s| s.parsed_data.as_ref())
                    .and_then(|d| d.get("raw_title"))
                    .and_then(|v| v.as_str())
                    .map(str::to_owned),
                reason: BlacklistReason::parse(&row.reason),
                provider: row.provider,
                permanent: row.permanent,
                created_at: row.created_at,
                expires_at: row.expires_at,
                active: riven_core::blacklist::is_active(row.expires_at, now),
            }
        })
        .collect())
}

/// The active blacklist entry for one stream of an item, if any. This is
/// what a manual pick is rejected by; expired rows return `None`.
pub async fn get_active_blacklist_entry(
    media_item_id: i64,
    info_hash: &str,
) -> Result<Option<BlacklistedStream>> {
    Ok(list_blacklisted_streams(media_item_id)
        .await?
        .into_iter()
        .find(|entry| entry.active && entry.info_hash.eq_ignore_ascii_case(info_hash)))
}

/// Remove one blacklist row (by stream id), making the stream eligible
/// again immediately. Returns `false` if no such row.
pub async fn unblacklist_stream(media_item_id: i64, stream_id: i64) -> Result<bool> {
    let result = media_item_blacklisted_streams::Entity::delete_many()
        .filter(media_item_blacklisted_streams::Column::MediaItemId.eq(media_item_id))
        .filter(media_item_blacklisted_streams::Column::StreamId.eq(stream_id))
        .exec(orm())
        .await?;
    if result.rows_affected > 0 {
        super::state::recompute(&[media_item_id]).await?;
    }
    Ok(result.rows_affected > 0)
}

/// Load resolution ranks from the `rank_settings` DB key.
/// Called once at `JobQueue` startup and on settings reload — callers pass the
/// cached value into stream queries so each query doesn't re-hit the DB.
pub async fn load_resolution_ranks() -> ResolutionRanks {
    match super::get_setting("rank_settings").await {
        Ok(Some(value)) => value
            .get("resolution_ranks")
            .and_then(|v| serde_json::from_value::<ResolutionRanks>(v.clone()).ok())
            .unwrap_or_default(),
        _ => ResolutionRanks::default(),
    }
}

pub async fn get_non_blacklisted_streams(
    media_item_id: i64,
    ranks: &ResolutionRanks,
) -> Result<Vec<Stream>> {
    // Raw Statement: dynamic ranking SQL with the resolution CASE expression.
    let sql = build_stream_query(ranks, false);
    Ok(Stream::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [media_item_id.into()],
    ))
    .all(orm())
    .await?)
}

/// Fetch only the highest-ranked non-blacklisted stream for an item.
pub async fn get_best_stream(
    media_item_id: i64,
    ranks: &ResolutionRanks,
) -> Result<Option<Stream>> {
    let sql = build_stream_query(ranks, true);
    Ok(Stream::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [media_item_id.into()],
    ))
    .one(orm())
    .await?)
}

pub async fn get_filesystem_entries(media_item_id: i64) -> Result<Vec<FileSystemEntry>> {
    Ok(filesystem_entries::Entity::find()
        .filter(filesystem_entries::Column::MediaItemId.eq(media_item_id))
        .into_model::<FileSystemEntry>()
        .all(orm())
        .await?)
}

pub async fn get_media_entries(media_item_id: i64) -> Result<Vec<FileSystemEntry>> {
    Ok(filesystem_entries::Entity::find()
        .filter(filesystem_entries::Column::MediaItemId.eq(media_item_id))
        .filter(filesystem_entries::Column::EntryType.eq(FileSystemEntryType::Media))
        .into_model::<FileSystemEntry>()
        .all(orm())
        .await?)
}

/// Like `get_media_entries` but walks the full media tree rooted at `root_id`.
/// Needed for season-level IDs where entries are stored on child episodes.
pub async fn get_media_entries_recursive(root_id: i64) -> Result<Vec<FileSystemEntry>> {
    // Raw Statement: recursive CTE walking the media tree. The enum column is
    // re-aliased as ::text (last duplicate name wins) so it decodes.
    Ok(
        FileSystemEntry::find_by_statement(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "WITH RECURSIVE media_tree AS (
             SELECT id FROM media_items WHERE id = $1
             UNION
             SELECT child.id
             FROM media_items child
             INNER JOIN media_tree parent ON child.parent_id = parent.id
         )
         SELECT fe.*, fe.entry_type::text AS entry_type
         FROM filesystem_entries fe
         INNER JOIN media_tree mt ON fe.media_item_id = mt.id
         WHERE fe.entry_type = 'media'",
            [root_id.into()],
        ))
        .all(orm())
        .await?,
    )
}

pub async fn get_media_entry_paths_for_items(root_ids: &[i64]) -> Result<Vec<String>> {
    if root_ids.is_empty() {
        return Ok(Vec::new());
    }

    // Raw Statement: recursive CTE with id = ANY($1).
    let rows = orm()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "WITH RECURSIVE media_tree AS (
                 SELECT id FROM media_items WHERE id = ANY($1)
                 UNION
                 SELECT child.id
                 FROM media_items child
                 INNER JOIN media_tree parent ON child.parent_id = parent.id
             )
             SELECT fe.path
             FROM filesystem_entries fe
             INNER JOIN media_tree mt ON fe.media_item_id = mt.id
             WHERE fe.entry_type = 'media'
             ORDER BY fe.path",
            [root_ids.to_vec().into()],
        ))
        .await?;

    let mut paths = Vec::with_capacity(rows.len());
    for row in rows {
        paths.push(row.try_get::<String>("", "path")?);
    }
    Ok(paths)
}

/// Look up a filesystem entry by VFS path regardless of entry_type. Used by
/// the VFS layer to resolve subtitle entries (which share path-space with the
/// media file they sit beside).
pub async fn get_filesystem_entry_by_path(path: &str) -> Result<Option<FileSystemEntry>> {
    Ok(filesystem_entries::Entity::find()
        .filter(filesystem_entries::Column::Path.eq(path))
        .into_model::<FileSystemEntry>()
        .one(orm())
        .await?)
}

/// Insert or replace a subtitle filesystem entry for `(media_item_id, language)`.
/// Subtitle content is stored inline in `subtitle_content`; the VFS serves it
/// directly without going through the streaming code path.
pub async fn upsert_subtitle_entry(
    media_item_id: i64,
    path: &str,
    language: &str,
    subtitle_content: &str,
    source_provider: &str,
    source_id: Option<&str>,
    parent_original_filename: Option<&str>,
) -> Result<FileSystemEntry> {
    let file_size = i64::try_from(subtitle_content.len()).unwrap_or(i64::MAX);

    // Delete+insert, not ON CONFLICT: the unique index is partial
    // (entry_type='subtitle') and Postgres only matches ON CONFLICT against
    // full-relation indexes.
    filesystem_entries::Entity::delete_many()
        .filter(filesystem_entries::Column::MediaItemId.eq(media_item_id))
        .filter(filesystem_entries::Column::Language.eq(language))
        .filter(filesystem_entries::Column::EntryType.eq(FileSystemEntryType::Subtitle))
        .exec(orm())
        .await?;

    let inserted = filesystem_entries::ActiveModel {
        media_item_id: Set(media_item_id),
        entry_type: Set(FileSystemEntryType::Subtitle),
        path: Set(path.to_owned()),
        file_size: Set(file_size),
        language: Set(Some(language.to_owned())),
        subtitle_content: Set(Some(subtitle_content.to_owned())),
        source_provider: Set(Some(source_provider.to_owned())),
        source_id: Set(source_id.map(str::to_owned)),
        parent_original_filename: Set(parent_original_filename.map(str::to_owned)),
        ..Default::default()
    }
    .insert(orm())
    .await?;

    get_media_entry_by_id_any(inserted.id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("inserted subtitle entry {} not found", inserted.id))
}

/// Fetch a filesystem entry by id regardless of entry_type, as the public
/// `FileSystemEntry` struct. Used to re-fetch after inserts.
async fn get_media_entry_by_id_any(entry_id: i64) -> Result<Option<FileSystemEntry>> {
    Ok(filesystem_entries::Entity::find_by_id(entry_id)
        .into_model::<FileSystemEntry>()
        .one(orm())
        .await?)
}

pub async fn get_media_entry_by_id(entry_id: i64) -> Result<Option<FileSystemEntry>> {
    Ok(filesystem_entries::Entity::find()
        .filter(filesystem_entries::Column::Id.eq(entry_id))
        .filter(filesystem_entries::Column::EntryType.eq(FileSystemEntryType::Media))
        .into_model::<FileSystemEntry>()
        .one(orm())
        .await?)
}

/// Return the most likely next playback target for episodic content.
/// Movies and non-episodic items return `None`.
pub async fn get_next_playback_entry(entry_id: i64) -> Result<Option<FileSystemEntry>> {
    // Raw Statement: multi-table self-join across episodes/seasons with the
    // next-episode ordering logic. The enum column is re-aliased as ::text
    // (last duplicate name wins) so it decodes.
    Ok(
        FileSystemEntry::find_by_statement(Statement::from_sql_and_values(
            DbBackend::Postgres,
            r#"SELECT next_fe.*, next_fe.entry_type::text AS entry_type
           FROM filesystem_entries current_fe
           INNER JOIN media_items current_ep
               ON current_ep.id = current_fe.media_item_id
              AND current_ep.item_type = 'episode'
           INNER JOIN media_items current_season
               ON current_season.id = current_ep.parent_id
              AND current_season.item_type = 'season'
           INNER JOIN media_items next_season
               ON next_season.parent_id = current_season.parent_id
              AND next_season.item_type = 'season'
           INNER JOIN media_items next_ep
               ON next_ep.parent_id = next_season.id
              AND next_ep.item_type = 'episode'
           INNER JOIN filesystem_entries next_fe
               ON next_fe.media_item_id = next_ep.id
              AND next_fe.entry_type = 'media'
           WHERE current_fe.id = $1
             AND current_fe.entry_type = 'media'
             AND (
                   next_season.season_number > current_season.season_number
                OR (
                       next_season.season_number = current_season.season_number
                   AND next_ep.episode_number > current_ep.episode_number
                )
             )
           ORDER BY
               next_season.season_number ASC NULLS LAST,
               next_ep.episode_number ASC NULLS LAST,
               next_fe.id ASC
           LIMIT 1"#,
            [entry_id.into()],
        ))
        .one(orm())
        .await?,
    )
}

pub async fn list_filesystem_profile_entry_candidates()
-> Result<Vec<FilesystemProfileEntryCandidate>> {
    // Raw Statement: large multi-CASE projection across self-joins. item_type
    // is consumed only inside CASE expressions (not selected), so no enum cast
    // is needed on the output.
    Ok(FilesystemProfileEntryCandidate::find_by_statement(Statement::from_string(
        DbBackend::Postgres,
        r#"SELECT
               fe.id,
               fe.library_profiles,
               item.item_type = 'movie' AS is_movie,
               CASE
                   WHEN item.item_type = 'movie' THEN item.genres
                   ELSE show_item.genres
               END AS genres,
               CASE
                   WHEN item.item_type = 'movie' THEN item.network
                   ELSE show_item.network
               END AS network,
               -- Cast the enum to text: SeaORM's generated SELECTs cast enum
               -- columns to text automatically, but a raw `find_by_statement`
               -- does not, and decoding a bare `content_rating` enum into
               -- `Option<ContentRating>` (which reads via String) fails with a
               -- type mismatch, aborting the whole rematch query.
               (CASE
                   WHEN item.item_type = 'movie' THEN item.content_rating
                   ELSE show_item.content_rating
               END)::text AS content_rating,
               CASE
                   WHEN item.item_type = 'movie' THEN item.language
                   ELSE show_item.language
               END AS language,
               CASE
                   WHEN item.item_type = 'movie' THEN item.country
                   ELSE show_item.country
               END AS country,
               CASE
                   WHEN item.item_type = 'movie' THEN COALESCE(item.year, EXTRACT(YEAR FROM item.aired_at)::integer)
                   ELSE COALESCE(show_item.year, EXTRACT(YEAR FROM show_item.aired_at)::integer)
               END AS year,
               CASE
                   WHEN item.item_type = 'movie' THEN item.rating
                   ELSE show_item.rating
               END AS rating,
               CASE
                   WHEN item.item_type = 'movie' THEN item.is_anime
                   ELSE COALESCE(show_item.is_anime, false)
               END AS is_anime
           FROM filesystem_entries fe
           INNER JOIN media_items item ON item.id = fe.media_item_id
           LEFT JOIN media_items season_item
               ON item.parent_id = season_item.id
              AND season_item.item_type = 'season'
           LEFT JOIN media_items show_item
               ON (
                   (item.item_type = 'show' AND item.id = show_item.id)
                   OR (item.item_type = 'season'
                       AND item.parent_id = show_item.id
                       AND show_item.item_type = 'show')
                   OR (item.item_type = 'episode'
                       AND season_item.parent_id = show_item.id
                       AND show_item.item_type = 'show')
               )
           WHERE fe.entry_type = 'media'
           ORDER BY fe.id"#,
    ))
    .all(orm())
    .await?)
}

#[derive(Debug, Default)]
pub struct FilesystemLibraryFilterOptions {
    pub genres: Vec<String>,
    pub networks: Vec<String>,
    pub languages: Vec<String>,
    pub countries: Vec<String>,
    pub content_ratings: Vec<String>,
}

/// Return the exact metadata values present in the current filesystem library.
/// Values are only deduplicated; their spelling and casing are left untouched.
pub async fn list_filesystem_library_filter_options() -> Result<FilesystemLibraryFilterOptions> {
    let candidates = list_filesystem_profile_entry_candidates().await?;
    let mut genres = BTreeSet::new();
    let mut networks = BTreeSet::new();
    let mut languages = BTreeSet::new();
    let mut countries = BTreeSet::new();
    let mut content_ratings = BTreeSet::new();

    for candidate in candidates {
        if let Some(values) = candidate
            .genres
            .as_ref()
            .and_then(serde_json::Value::as_array)
        {
            genres.extend(
                values
                    .iter()
                    .filter_map(serde_json::Value::as_str)
                    .map(str::to_string),
            );
        }
        networks.extend(candidate.network);
        languages.extend(candidate.language);
        countries.extend(candidate.country);
        if let Some(rating) = candidate.content_rating
            && let Ok(serde_json::Value::String(value)) = serde_json::to_value(rating)
        {
            content_ratings.insert(value);
        }
    }

    Ok(FilesystemLibraryFilterOptions {
        genres: genres.into_iter().collect(),
        networks: networks.into_iter().collect(),
        languages: languages.into_iter().collect(),
        countries: countries.into_iter().collect(),
        content_ratings: content_ratings.into_iter().collect(),
    })
}

/// Return the ranking profile names that already have a downloaded entry for this item.
pub async fn get_downloaded_profile_names(media_item_id: i64) -> Result<Vec<String>> {
    let rows: Vec<Option<String>> = filesystem_entries::Entity::find()
        .filter(filesystem_entries::Column::MediaItemId.eq(media_item_id))
        .filter(filesystem_entries::Column::EntryType.eq(FileSystemEntryType::Media))
        .filter(filesystem_entries::Column::RankingProfileName.is_not_null())
        .select_only()
        .column(filesystem_entries::Column::RankingProfileName)
        .distinct()
        .into_tuple()
        .all(orm())
        .await?;
    Ok(rows.into_iter().flatten().collect())
}

/// For a Season item, return the profile names that any episode under it
/// already has a downloaded entry for.
///
/// Deliberately "any episode", not "every expected episode". Requiring full
/// per-episode coverage makes the season-level download loop treat a profile
/// as unfinished for as long as a single episode lacks it, so it re-drives
/// episodes that are already `completed`; those get demoted back to
/// `scraped`, which keeps the season `partially_completed`, which feeds them
/// straight back into the retry loop. Episodes requested individually still
/// get every enabled profile via `get_downloaded_profile_names`, so the
/// looser season check costs nothing at request time.
pub async fn get_downloaded_profile_names_for_season(season_id: i64) -> Result<Vec<String>> {
    let rows: Vec<Option<String>> = filesystem_entries::Entity::find()
        .inner_join(riven_core::entities::media_items::Entity)
        .filter(riven_core::entities::media_items::Column::ParentId.eq(season_id))
        .filter(filesystem_entries::Column::EntryType.eq(FileSystemEntryType::Media))
        .filter(filesystem_entries::Column::RankingProfileName.is_not_null())
        .select_only()
        .column(filesystem_entries::Column::RankingProfileName)
        .distinct()
        .into_tuple()
        .all(orm())
        .await?;
    Ok(rows.into_iter().flatten().collect())
}

/// Episode ids under a season that already have an entry for the given
/// ranking profile.
///
/// A season-pack (or single-episode) stream frequently covers a mix of
/// already-satisfied and still-missing episodes — e.g. the same release
/// group posts one file per episode, and the top-ranked one by tie-break
/// happens to be an episode already downloaded. Persisting into an
/// already-satisfied episode is harmless on its own (it just upserts the
/// same row), but if the caller counts that as "this stream made progress"
/// it stops trying further candidates — permanently starving every other
/// missing episode, since the same top-ranked-but-already-done stream wins
/// the tie-break on every future retry too. Callers use this set to skip
/// persisting into episodes that don't need it, so a stream that only
/// touches already-done episodes is correctly reported as making no
/// progress.
pub async fn get_episode_ids_with_profile_for_season(
    season_id: i64,
    profile_name: &str,
) -> Result<HashSet<i64>> {
    let rows = orm()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT DISTINCT fe.media_item_id AS episode_id
             FROM filesystem_entries fe
             JOIN media_items ep ON ep.id = fe.media_item_id
             WHERE ep.parent_id = $1
               AND fe.entry_type = 'media'
               AND fe.ranking_profile_name = $2",
            [season_id.into(), profile_name.into()],
        ))
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| row.try_get::<i64>("", "episode_id").ok())
        .collect())
}

/// Same as [`get_episode_ids_with_profile_for_season`], but for a multi-season
/// pack matched against a whole show.
pub async fn get_episode_ids_with_profile_for_show(
    show_id: i64,
    profile_name: &str,
) -> Result<HashSet<i64>> {
    let rows = orm()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT DISTINCT fe.media_item_id AS episode_id
             FROM filesystem_entries fe
             JOIN media_items ep ON ep.id = fe.media_item_id
             JOIN media_items season ON season.id = ep.parent_id
             WHERE season.parent_id = $1
               AND fe.entry_type = 'media'
               AND fe.ranking_profile_name = $2",
            [show_id.into(), profile_name.into()],
        ))
        .await?;
    Ok(rows
        .into_iter()
        .filter_map(|row| row.try_get::<i64>("", "episode_id").ok())
        .collect())
}

/// Upsert a media filesystem entry, replacing the former SELECT + INSERT/UPDATE
/// two-round-trip pattern with a single statement.
///
/// Requires the partial unique index `idx_fs_entries_media_path_unique` on
/// `(media_item_id, path) WHERE entry_type = 'media'` (migration 011).
pub struct MediaEntryInput<'a> {
    pub media_item_id: i64,
    pub path: &'a str,
    pub file_size: i64,
    pub original_filename: &'a str,
    pub download_url: Option<&'a str>,
    pub stream_url: Option<&'a str>,
    pub plugin: &'a str,
    pub provider: Option<&'a str>,
    pub stream_id: Option<i64>,
    pub resolution: Option<&'a str>,
    pub ranking_profile_name: Option<&'a str>,
    pub library_profiles: Option<&'a serde_json::Value>,
    pub usenet_info_hash: Option<&'a str>,
    pub usenet_file_index: Option<i32>,
}

pub async fn create_media_entry(input: MediaEntryInput<'_>) -> Result<FileSystemEntry> {
    let MediaEntryInput {
        media_item_id,
        path,
        file_size,
        original_filename,
        download_url,
        stream_url,
        plugin,
        provider,
        stream_id,
        resolution,
        ranking_profile_name,
        library_profiles,
        usenet_info_hash,
        usenet_file_index,
    } = input;
    let media_metadata = parse_filename_metadata(original_filename);

    // Raw Statement: ON CONFLICT targets a *partial* unique index
    // (`WHERE entry_type = 'media'`) and the DO UPDATE mixes EXCLUDED with
    // COALESCE(EXCLUDED, existing) per-column — not expressible via ActiveModel
    // upsert. Re-fetch the row through `get_media_entry_by_id` afterward.
    let row = orm()
        .query_one_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "INSERT INTO filesystem_entries \
             (media_item_id, entry_type, path, file_size, original_filename, download_url, stream_url, \
              plugin, provider, media_metadata, stream_id, resolution, ranking_profile_name, library_profiles, \
              usenet_info_hash, usenet_file_index) \
             VALUES ($1, 'media', $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) \
             ON CONFLICT (media_item_id, path) WHERE entry_type = 'media' \
             DO UPDATE SET \
                 file_size             = EXCLUDED.file_size, \
                 original_filename     = EXCLUDED.original_filename, \
                 download_url          = COALESCE(EXCLUDED.download_url, filesystem_entries.download_url), \
                 stream_url            = COALESCE(EXCLUDED.stream_url, filesystem_entries.stream_url), \
                 plugin                = EXCLUDED.plugin, \
                 provider              = EXCLUDED.provider, \
                 media_metadata        = EXCLUDED.media_metadata, \
                 stream_id             = COALESCE(EXCLUDED.stream_id, filesystem_entries.stream_id), \
                 resolution            = COALESCE(EXCLUDED.resolution, filesystem_entries.resolution), \
                 ranking_profile_name  = COALESCE(EXCLUDED.ranking_profile_name, filesystem_entries.ranking_profile_name), \
                 library_profiles      = EXCLUDED.library_profiles, \
                 usenet_info_hash      = COALESCE(EXCLUDED.usenet_info_hash, filesystem_entries.usenet_info_hash), \
                 usenet_file_index     = COALESCE(EXCLUDED.usenet_file_index, filesystem_entries.usenet_file_index), \
                 updated_at            = NOW() \
             RETURNING id",
            [
                media_item_id.into(),
                path.into(),
                file_size.into(),
                original_filename.into(),
                download_url.into(),
                stream_url.into(),
                plugin.into(),
                provider.into(),
                media_metadata.into(),
                stream_id.into(),
                resolution.into(),
                ranking_profile_name.into(),
                library_profiles.cloned().into(),
                usenet_info_hash.into(),
                usenet_file_index.into(),
            ],
        ))
        .await?
        .ok_or_else(|| anyhow::anyhow!("create_media_entry returned no row"))?;
    let entry_id: i64 = row.try_get::<i64>("", "id")?;

    let entry = get_media_entry_by_id_any(entry_id)
        .await?
        .ok_or_else(|| anyhow::anyhow!("created media entry {entry_id} not found"))?;

    super::state::recompute(&[media_item_id]).await?;

    Ok(entry)
}

use riven_rank::derive_media_metadata as parse_filename_metadata;

/// Outcome of [`replace_media_entries`]: the kept (new) entries and the
/// VFS paths of the copies they replaced.
pub struct ReplaceMediaEntriesOutcome {
    pub entries: Vec<FileSystemEntry>,
    pub replaced_paths: Vec<String>,
}

/// Validate a replacement set: non-empty, every input for the same item,
/// distinct non-empty paths. Returns the shared `media_item_id`.
///
/// Pure so the guard rails are unit-testable without a database — a bad
/// set must be rejected before any row is touched, because the delete
/// half of a replace is destructive by design.
fn validate_replace_inputs(inputs: &[MediaEntryInput<'_>]) -> Result<i64> {
    let Some(first) = inputs.first() else {
        anyhow::bail!("replace_media_entries requires at least one entry");
    };
    let item_id = first.media_item_id;
    let mut paths: HashSet<&str> = HashSet::with_capacity(inputs.len());
    for input in inputs {
        if input.media_item_id != item_id {
            anyhow::bail!(
                "replace_media_entries inputs span multiple items ({} and {})",
                item_id,
                input.media_item_id
            );
        }
        if input.path.is_empty() {
            anyhow::bail!("replace_media_entries input has an empty path");
        }
        if !paths.insert(input.path) {
            anyhow::bail!("replace_media_entries duplicate path {}", input.path);
        }
    }
    Ok(item_id)
}

/// Directory + filename stem of a VFS path (`/movies/X/X [ultra_hd].mkv`
/// -> `/movies/X/X [ultra_hd]`). Subtitle rows live at
/// `{media stem}.{language}.srt`, so the stem is what ties a subtitle to
/// the copy it sits beside.
fn path_stem(path: &str) -> &str {
    let file = path.rsplit('/').next().unwrap_or(path);
    let stem_len = file.rfind('.').filter(|&i| i > 0).unwrap_or(file.len());
    &path[..path.len() - (file.len() - stem_len)]
}

/// Does `tag` look like a subtitle language tag (`en`, `pt-BR`,
/// `english`)? Short, alphanumeric/hyphen only — titles with spaces or
/// parentheses never qualify.
fn is_language_tag(tag: &str) -> bool {
    !tag.is_empty()
        && tag.len() <= 16
        && tag.chars().all(|c| c.is_ascii_alphanumeric() || c == '-')
}

/// Where a subtitle row must move when the kept media copy is
/// `kept_media_path`, or `None` when it already sits beside that copy.
///
/// The language column is authoritative (`{stem}.{language}.srt`, the
/// shape `upsert_subtitle_entry` writes); rows without a language keep
/// their trailing extension chain (`.en.srt`, `.srt`).
fn subtitle_repoint_path(
    subtitle_path: &str,
    language: Option<&str>,
    kept_media_path: &str,
) -> Option<String> {
    let kept_stem = path_stem(kept_media_path);
    // Already beside the kept copy only when the path is exactly
    // `{kept stem}.{language}.srt` — a `.pt1.en.srt` sidecar left by a
    // split copy does not belong to a single-file replacement whose
    // stem is a prefix of it.
    let already_beside = match language {
        Some(lang) if !lang.is_empty() => {
            subtitle_path == format!("{kept_stem}.{lang}.srt")
        }
        _ => {
            subtitle_path == format!("{kept_stem}.srt")
                || (subtitle_path.starts_with(kept_stem)
                    && subtitle_path[kept_stem.len()..].ends_with(".srt")
                    && is_language_tag(
                        subtitle_path[kept_stem.len()..]
                            .trim_start_matches('.')
                            .trim_end_matches(".srt"),
                    )
                    && subtitle_path[kept_stem.len()..].matches('.').count() == 2)
        }
    };
    if already_beside {
        return None;
    }
    let suffix = match language {
        Some(lang) if !lang.is_empty() => format!(".{lang}.srt"),
        _ => {
            // Keep `.en.srt` / `.pt-BR.srt` / `.srt`. The segment before
            // `.srt` only counts as a language tag when it looks like one:
            // a dotted title's plain sidecar (`Dr. No (1962).srt`) must
            // not have `. No (1962).srt` mistaken for its suffix.
            let file = subtitle_path.rsplit('/').next().unwrap_or(subtitle_path);
            let dots: Vec<usize> = file.match_indices('.').map(|(i, _)| i).collect();
            match dots.as_slice() {
                [] => ".srt".to_owned(),
                [only] => file[*only..].to_owned(),
                [.., second_last, last]
                    if is_language_tag(&file[second_last + 1..*last]) =>
                {
                    file[*second_last..].to_owned()
                }
                [.., last] => file[*last..].to_owned(),
            }
        }
    };
    Some(format!("{kept_stem}{suffix}"))
}

/// Usenet hashes displaced when a kept path is overwritten in place: the
/// old row at that path carried a different hash than the new input.
/// Hashes of rows deleted outright come from the DELETE ... RETURNING;
/// both sets feed the post-commit orphan cleanup, whose NOT EXISTS guard
/// protects hashes a sibling entry still references.
fn displaced_usenet_hashes(
    existing: &[(String, Option<String>)],
    inputs: &[MediaEntryInput<'_>],
) -> Vec<String> {
    let mut hashes: BTreeSet<String> = BTreeSet::new();
    for (path, old_hash) in existing {
        let Some(old_hash) = old_hash else { continue };
        if let Some(input) = inputs.iter().find(|i| i.path == path)
            && input.usenet_info_hash != Some(old_hash.as_str())
        {
            hashes.insert(old_hash.clone());
        }
    }
    hashes.into_iter().collect()
}

/// Replace every media copy of one item with `inputs` as a single set —
/// the single-copy enforcement behind manual picks, background
/// automation, and single-profile automatic walks (phase13).
///
/// One transaction: lock the item row and its existing media/subtitle
/// entries, upsert the new set assigning EXCLUDED exactly (a NULL
/// download/stream URL, profile, or usenet hash in the new copy clears
/// the old copy's instead of leaking it through COALESCE — the leak that
/// let a blank-profile manual pick inherit stale fields), union
/// `library_profiles` across old and new copies so no library view loses
/// the title, repoint subtitle rows to the kept copy's stem, then delete
/// every other media row for the item. Any failure rolls the whole set
/// back with the old copy intact; callers only reach here after
/// verify-before-commit (provider probe + identity/English gates), so
/// the old copy is never deleted for an unverified replacement.
///
/// `inputs` is the complete kept set: one file for a movie, the
/// `.pt1`/`.pt2` stack for a split episode. Orphaned usenet cleanup and
/// state recompute run after commit, as in `dedupe_identical`.
pub async fn replace_media_entries(
    inputs: &[MediaEntryInput<'_>],
) -> Result<ReplaceMediaEntriesOutcome> {
    let item_id = validate_replace_inputs(inputs)?;

    let tx = orm().begin().await?;

    // Lock the item row first so concurrent persists/deletes for this
    // item serialise on it. A missing row is not an error here: the
    // upsert below then fails its FK check exactly as create_media_entry
    // would, which callers already recognise as "deleted mid-persist".
    tx.query_all_raw(Statement::from_sql_and_values(
        DbBackend::Postgres,
        "SELECT id FROM media_items WHERE id = $1 FOR UPDATE",
        [item_id.into()],
    ))
    .await?;

    let existing_rows = tx
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT id, path, library_profiles, usenet_info_hash \
             FROM filesystem_entries \
             WHERE media_item_id = $1 AND entry_type = 'media' \
             ORDER BY id \
             FOR UPDATE",
            [item_id.into()],
        ))
        .await?;
    let mut existing: Vec<(String, Option<String>)> = Vec::with_capacity(existing_rows.len());
    let mut existing_profiles: Vec<Option<serde_json::Value>> =
        Vec::with_capacity(existing_rows.len());
    for row in &existing_rows {
        existing.push((
            row.try_get::<String>("", "path")?,
            row.try_get::<Option<String>>("", "usenet_info_hash")?,
        ));
        existing_profiles.push(row.try_get::<Option<serde_json::Value>>("", "library_profiles")?);
    }

    let subtitle_rows = tx
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT id, path, language \
             FROM filesystem_entries \
             WHERE media_item_id = $1 AND entry_type = 'subtitle' \
             ORDER BY id \
             FOR UPDATE",
            [item_id.into()],
        ))
        .await?;

    // Union library membership across the copies being replaced and the
    // new set: replacing a file must never drop the title out of a
    // library profile view the old copy belonged to.
    let merged_library_profiles = super::phase3::merge_library_profiles(
        existing_profiles
            .iter()
            .map(|p| p.as_ref())
            .chain(inputs.iter().map(|i| i.library_profiles)),
    );

    let mut usenet_hashes: BTreeSet<String> =
        displaced_usenet_hashes(&existing, inputs).into_iter().collect();

    let mut kept_ids: Vec<i64> = Vec::with_capacity(inputs.len());
    for input in inputs {
        let media_metadata = parse_filename_metadata(input.original_filename);
        let row = tx
            .query_one_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "INSERT INTO filesystem_entries \
                 (media_item_id, entry_type, path, file_size, original_filename, download_url, stream_url, \
                  plugin, provider, media_metadata, stream_id, resolution, ranking_profile_name, library_profiles, \
                  usenet_info_hash, usenet_file_index) \
                 VALUES ($1, 'media', $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15) \
                 ON CONFLICT (media_item_id, path) WHERE entry_type = 'media' \
                 DO UPDATE SET \
                     file_size             = EXCLUDED.file_size, \
                     original_filename     = EXCLUDED.original_filename, \
                     download_url          = EXCLUDED.download_url, \
                     stream_url            = EXCLUDED.stream_url, \
                     plugin                = EXCLUDED.plugin, \
                     provider              = EXCLUDED.provider, \
                     media_metadata        = EXCLUDED.media_metadata, \
                     stream_id             = EXCLUDED.stream_id, \
                     resolution            = EXCLUDED.resolution, \
                     ranking_profile_name  = EXCLUDED.ranking_profile_name, \
                     library_profiles      = EXCLUDED.library_profiles, \
                     usenet_info_hash      = EXCLUDED.usenet_info_hash, \
                     usenet_file_index     = EXCLUDED.usenet_file_index, \
                     provider_download_id  = NULL, \
                     file_hash             = NULL, \
                     video_file_size       = NULL, \
                     opensubtitles_id      = NULL, \
                     updated_at            = NOW() \
                 RETURNING id",
                [
                    item_id.into(),
                    input.path.into(),
                    input.file_size.into(),
                    input.original_filename.into(),
                    input.download_url.into(),
                    input.stream_url.into(),
                    input.plugin.into(),
                    input.provider.into(),
                    media_metadata.into(),
                    input.stream_id.into(),
                    input.resolution.into(),
                    input.ranking_profile_name.into(),
                    merged_library_profiles.clone().into(),
                    input.usenet_info_hash.into(),
                    input.usenet_file_index.into(),
                ],
            ))
            .await?
            .ok_or_else(|| anyhow::anyhow!("replace_media_entries upsert returned no row"))?;
        kept_ids.push(row.try_get::<i64>("", "id")?);
    }

    // Subtitles follow the kept copy: a sidecar left at the replaced
    // copy's stem is invisible to players once that copy is deleted.
    // The first input is the primary file (`.pt1` for a split episode).
    let kept_path = inputs[0].path;
    // The (media_item_id, language) unique index already prevents two
    // same-language sidecars, but NULL-language rows can duplicate.
    // If two rows would land on the same target path, keep the first
    // (lowest id) and delete the redundant duplicate in this tx.
    let mut subtitle_targets: HashSet<String> = HashSet::new();
    for row in &subtitle_rows {
        let subtitle_id: i64 = row.try_get("", "id")?;
        let subtitle_path: String = row.try_get("", "path")?;
        let language: Option<String> = row.try_get("", "language")?;
        let target = subtitle_repoint_path(&subtitle_path, language.as_deref(), kept_path)
            .unwrap_or_else(|| subtitle_path.clone());
        if !subtitle_targets.insert(target.clone()) {
            tx.execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "DELETE FROM filesystem_entries WHERE id = $1 AND entry_type = 'subtitle'",
                [subtitle_id.into()],
            ))
            .await?;
            continue;
        }
        if target != subtitle_path {
            let new_path = target;
            tx.execute_raw(Statement::from_sql_and_values(
                DbBackend::Postgres,
                "UPDATE filesystem_entries \
                 SET path = $2, parent_original_filename = $3, updated_at = NOW() \
                 WHERE id = $1 AND entry_type = 'subtitle'",
                [
                    subtitle_id.into(),
                    new_path.into(),
                    inputs[0].original_filename.into(),
                ],
            ))
            .await?;
        }
    }

    let deleted_rows = tx
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "DELETE FROM filesystem_entries \
             WHERE media_item_id = $1 AND entry_type = 'media' AND id <> ALL($2) \
             RETURNING path, usenet_info_hash",
            [item_id.into(), kept_ids.clone().into()],
        ))
        .await?;
    let mut replaced_paths: Vec<String> = Vec::with_capacity(deleted_rows.len());
    for row in &deleted_rows {
        replaced_paths.push(row.try_get::<String>("", "path")?);
        if let Some(hash) = row.try_get::<Option<String>>("", "usenet_info_hash")? {
            usenet_hashes.insert(hash);
        }
    }

    let mut entries: Vec<FileSystemEntry> = Vec::with_capacity(kept_ids.len());
    for entry_id in &kept_ids {
        let entry = filesystem_entries::Entity::find_by_id(*entry_id)
            .into_model::<FileSystemEntry>()
            .one(&tx)
            .await?
            .ok_or_else(|| anyhow::anyhow!("replaced media entry {entry_id} not found"))?;
        entries.push(entry);
    }

    tx.commit().await?;

    if !replaced_paths.is_empty() {
        tracing::info!(
            item_id,
            kept = entries.len(),
            replaced = replaced_paths.len(),
            "single-copy replace: removed superseded media copies"
        );
    }
    // Post-commit housekeeping must not fail the replace: the new copy
    // is already committed, and returning Err here would make the
    // download walk treat a landed copy as a failed candidate and try
    // a worse stream over it. Stale usenet meta / item state self-heal
    // on the next cleanup/recompute.
    if !usenet_hashes.is_empty() {
        let hashes: Vec<String> = usenet_hashes.into_iter().collect();
        if let Err(e) = delete_orphaned_usenet_metas(&hashes).await {
            tracing::warn!(item_id, error = %e, "single-copy replace: orphan usenet cleanup failed after commit");
        }
    }
    if let Err(e) = super::state::recompute(&[item_id]).await {
        tracing::warn!(item_id, error = %e, "single-copy replace: state recompute failed after commit");
    }

    Ok(ReplaceMediaEntriesOutcome {
        entries,
        replaced_paths,
    })
}

pub async fn list_vfs_dir_names(pattern: &str, depth: u32) -> Result<Vec<VfsName>> {
    // Raw Statement: split_part with interpolated depth.
    let sql = format!(
        "SELECT split_part(path, '/', {depth}) AS name, library_profiles \
         FROM filesystem_entries \
         WHERE path LIKE $1 AND entry_type = 'media' \
         ORDER BY 1"
    );
    Ok(VfsName::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [pattern.into()],
    ))
    .all(orm())
    .await?)
}

pub async fn list_vfs_file_names(dir_path: &str) -> Result<Vec<VfsName>> {
    // Raw Statement: split_part over an array_length expression.
    let sql = "SELECT split_part(path, '/', array_length(string_to_array(trim(both '/' from $1), '/'), 1) + 2) AS name, library_profiles \
         FROM filesystem_entries \
         WHERE path LIKE ($1 || '/%') AND entry_type IN ('media', 'subtitle') \
         ORDER BY 1";
    Ok(VfsName::find_by_statement(Statement::from_sql_and_values(
        DbBackend::Postgres,
        sql,
        [dir_path.into()],
    ))
    .all(orm())
    .await?)
}

/// Every media/subtitle entry path in the library, in one pass.
///
/// The FUSE layer answers `readdir` a directory at a time, which is right for a
/// kernel asking about one directory. The symlink reconciler needs the whole
/// tree at once to diff it against the disk, and asking per-directory would be
/// a query per title.
pub async fn list_vfs_entry_paths() -> Result<Vec<VfsEntryPath>> {
    Ok(
        VfsEntryPath::find_by_statement(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "SELECT id, entry_type = 'subtitle' AS is_subtitle, path, library_profiles \
             FROM filesystem_entries \
             WHERE entry_type IN ('media', 'subtitle') \
             ORDER BY path",
            [],
        ))
        .all(orm())
        .await?,
    )
}

/// Deletes the `usenet_meta` rows for `info_hashes` — but only those no
/// `filesystem_entries` row still references. A single info_hash's
/// segment map can back multiple media items at once (a season-pack NZB's
/// shared RAR volumes span several episodes' virtual files), so this must
/// never remove data a sibling entry still depends on.
///
/// Called whenever a usenet-backed filesystem entry is removed, so that a
/// later re-scrape landing on the same release (NZB info_hash is
/// deterministic from its content, so a repeat scrape of an unchanged
/// release reliably reproduces the same hash) re-runs ingest-time
/// validation — segment availability, RAR structure, PAR2 block checks —
/// instead of `UsenetStreamer::ingest`'s idempotency fast path silently
/// reusing a stale, possibly already-known-bad, cached parse.
pub async fn delete_orphaned_usenet_metas(info_hashes: &[String]) -> Result<u64> {
    if info_hashes.is_empty() {
        return Ok(0);
    }

    let result = orm()
        .execute_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "DELETE FROM usenet_meta u \
             WHERE u.info_hash = ANY($1) \
               AND NOT EXISTS (\
                   SELECT 1 FROM filesystem_entries f \
                   WHERE f.usenet_info_hash = u.info_hash\
               )",
            [info_hashes.to_vec().into()],
        ))
        .await?;
    Ok(result.rows_affected())
}

/// Returns `(was_deleted, owning_media_item_id)`. Losing a media entry can
/// flip Completed → Scraped/Indexed, so the affected item is recomputed
/// before returning.
pub async fn delete_filesystem_entry(entry_id: i64) -> Result<(bool, Option<i64>)> {
    let media_item_id = delete_filesystem_entries(&[entry_id]).await?.pop();
    Ok((media_item_id.is_some(), media_item_id))
}

/// Reject a downloaded file outright: permanently blacklist the release
/// behind it (so the next retry can't re-select the exact same wrong-title or
/// bad-quality stream) and remove its tracked entry, then clear the owning
/// item's retry backoff so the search for a replacement runs on the next
/// scheduler pass instead of waiting out whatever cooldown it had
/// accumulated.
///
/// Returns `false` if the entry didn't exist; blacklisting a stream that
/// somehow has no linked `streams` row (shouldn't happen, but not fatal) is
/// skipped rather than failing the whole removal.
pub async fn blacklist_and_remove_filesystem_entry(entry_id: i64) -> Result<bool> {
    let Some(entry) = get_media_entry_by_id(entry_id).await? else {
        return Ok(false);
    };

    if let Some(stream_id) = entry.stream_id
        && let Some(stream) = streams::Entity::find_by_id(stream_id).one(orm()).await?
    {
        blacklist_stream_by_hash_with_reason(
            entry.media_item_id,
            &stream.info_hash,
            BlacklistReason::Manual,
            None,
        )
        .await?;

        // A season/show-pack release is linked to (and selected as a
        // candidate against) the *season's or show's* own media_item_id —
        // persist matches its files to individual episodes, but the
        // candidate query that picks the stream in the first place runs at
        // whichever level the download job targets. Blacklisting only the
        // episode leaves the exact same pack fully eligible on the next
        // season- or show-level regrab, since that query never looks at the
        // episode's blacklist rows at all.
        if let Some(hierarchy) =
            super::hierarchy::get_media_item_hierarchy(entry.media_item_id).await?
        {
            if let Some(season_id) = hierarchy.resolved_season_id {
                blacklist_stream_by_hash_with_reason(
                    season_id,
                    &stream.info_hash,
                    BlacklistReason::Manual,
                    None,
                )
                .await?;
            }
            if let Some(show_id) = hierarchy.resolved_show_id {
                blacklist_stream_by_hash_with_reason(
                    show_id,
                    &stream.info_hash,
                    BlacklistReason::Manual,
                    None,
                )
                .await?;
            }
        }
    }

    let (deleted, media_item_id) = delete_filesystem_entry(entry_id).await?;
    if let Some(media_item_id) = media_item_id {
        media_items::Entity::update_many()
            .col_expr(media_items::Column::FailedAttempts, Expr::value(0))
            .col_expr(media_items::Column::LastScrapeAttemptAt, Expr::cust("NULL"))
            .col_expr(media_items::Column::UpdatedAt, Expr::cust("NOW()"))
            .filter(media_items::Column::Id.eq(media_item_id))
            .exec(orm())
            .await?;
        super::state::recompute(&[media_item_id]).await?;
    }

    Ok(deleted)
}

/// Batch form of [`delete_filesystem_entry`] — one DELETE for the whole set
/// rather than a round trip per entry, plus one state recompute per affected
/// item instead of one per entry. A season-pack regrab deletes a couple of
/// dozen entries at a time, all belonging to the same show.
///
/// Semantics match calling the single-entry form in a loop: only `media`
/// entries are removed, orphaned usenet meta is cleaned up for each distinct
/// info hash, and affected items have their state recomputed.
///
/// Returns the ids of the media items that owned the deleted entries.
pub async fn delete_filesystem_entries(entry_ids: &[i64]) -> Result<Vec<i64>> {
    if entry_ids.is_empty() {
        return Ok(Vec::new());
    }

    // Raw Statement: DELETE ... RETURNING has no builder form — the same
    // reason the single-entry `delete_filesystem_entry` above stays raw.
    let rows = orm()
        .query_all_raw(Statement::from_sql_and_values(
            DbBackend::Postgres,
            "DELETE FROM filesystem_entries \
             WHERE id = ANY($1) AND entry_type = 'media' \
             RETURNING media_item_id, usenet_info_hash",
            [entry_ids.to_vec().into()],
        ))
        .await?;

    let mut media_item_ids: BTreeSet<i64> = BTreeSet::new();
    let mut info_hashes: BTreeSet<String> = BTreeSet::new();
    for row in &rows {
        media_item_ids.insert(row.try_get::<i64>("", "media_item_id")?);
        if let Some(hash) = row.try_get::<Option<String>>("", "usenet_info_hash")? {
            info_hashes.insert(hash);
        }
    }

    delete_orphaned_usenet_metas(&info_hashes.into_iter().collect::<Vec<_>>()).await?;

    let media_item_ids: Vec<i64> = media_item_ids.into_iter().collect();
    if !media_item_ids.is_empty() {
        super::state::recompute(&media_item_ids).await?;
    }
    Ok(media_item_ids)
}

pub async fn update_stream_url(entry_id: i64, stream_url: &str) -> Result<()> {
    filesystem_entries::ActiveModel {
        id: Unchanged(entry_id),
        stream_url: Set(Some(stream_url.to_owned())),
        ..Default::default()
    }
    .update(orm())
    .await?;
    Ok(())
}

pub async fn update_library_profiles_batch(updates: &[(i64, serde_json::Value)]) -> Result<u64> {
    if updates.is_empty() {
        return Ok(0);
    }

    // Kept as a per-row UPDATE loop: the original used a single multi-row
    // UPDATE ... FROM (VALUES ...) join, which SeaORM's query builder can't
    // express. Each row is a plain ActiveModel update. `Set` on the JsonBinary
    // column mirrors the proven `Set(seasons_json)` pattern in requests.rs.
    let now = Utc::now();
    let mut total = 0_u64;
    for (entry_id, library_profiles) in updates {
        let result = filesystem_entries::Entity::update_many()
            .set(filesystem_entries::ActiveModel {
                library_profiles: Set(Some(library_profiles.clone())),
                updated_at: Set(Some(now)),
                ..Default::default()
            })
            .filter(filesystem_entries::Column::Id.eq(*entry_id))
            .exec(orm())
            .await?;
        total += result.rows_affected;
    }

    Ok(total)
}

#[cfg(test)]
mod replace_tests {
    use super::{
        MediaEntryInput, displaced_usenet_hashes, path_stem, subtitle_repoint_path,
        validate_replace_inputs,
    };

    fn input<'a>(item: i64, path: &'a str) -> MediaEntryInput<'a> {
        MediaEntryInput {
            media_item_id: item,
            path,
            file_size: 1,
            original_filename: "file.mkv",
            download_url: None,
            stream_url: None,
            plugin: "stremthru",
            provider: None,
            stream_id: None,
            resolution: None,
            ranking_profile_name: None,
            library_profiles: None,
            usenet_info_hash: None,
            usenet_file_index: None,
        }
    }

    #[test]
    fn validate_rejects_empty_mixed_and_duplicate_sets() {
        assert!(validate_replace_inputs(&[]).is_err());
        assert!(
            validate_replace_inputs(&[input(1, "/movies/A/A.mkv"), input(2, "/movies/B/B.mkv")])
                .is_err()
        );
        assert!(
            validate_replace_inputs(&[input(1, "/movies/A/A.mkv"), input(1, "/movies/A/A.mkv")])
                .is_err()
        );
        assert!(validate_replace_inputs(&[input(1, "")]).is_err());
        // A split episode's .pt1/.pt2 stack is one valid kept set.
        assert_eq!(
            validate_replace_inputs(&[
                input(7, "/shows/S/Season 01/S - s01e01.pt1.mkv"),
                input(7, "/shows/S/Season 01/S - s01e01.pt2.mkv"),
            ])
            .unwrap(),
            7
        );
    }

    #[test]
    fn path_stem_strips_only_the_extension() {
        assert_eq!(
            path_stem("/movies/Avengers (2026)/Avengers (2026) [ultra_hd].mkv"),
            "/movies/Avengers (2026)/Avengers (2026) [ultra_hd]"
        );
        assert_eq!(
            path_stem("/shows/S/Season 01/S - s01e01.pt1.mkv"),
            "/shows/S/Season 01/S - s01e01.pt1"
        );
    }

    #[test]
    fn subtitle_repoint_follows_the_kept_copy() {
        // Blank-profile manual pick replaces the [ultra_hd] auto copy:
        // the sidecar must move to the blank stem or players lose it.
        assert_eq!(
            subtitle_repoint_path(
                "/movies/A/A [ultra_hd].en.srt",
                Some("en"),
                "/movies/A/A.mkv"
            )
            .as_deref(),
            Some("/movies/A/A.en.srt")
        );
        // And back the other way for a tagged replacement.
        assert_eq!(
            subtitle_repoint_path("/movies/A/A.en.srt", Some("en"), "/movies/A/A [ultra_hd].mkv")
                .as_deref(),
            Some("/movies/A/A [ultra_hd].en.srt")
        );
        // Already beside the kept copy: no move. A stem that merely
        // shares a prefix ("A" vs "A [ultra_hd]") is not beside it.
        assert_eq!(
            subtitle_repoint_path("/movies/A/A.en.srt", Some("en"), "/movies/A/A.mkv"),
            None
        );
        // Split episode: subtitles sit beside .pt1.
        assert_eq!(
            subtitle_repoint_path(
                "/shows/S/Season 01/S - s01e01 [ultra_hd].en.srt",
                Some("en"),
                "/shows/S/Season 01/S - s01e01.pt1.mkv"
            )
            .as_deref(),
            Some("/shows/S/Season 01/S - s01e01.pt1.en.srt")
        );
        // A .pt1 sidecar does not stay behind for a single-file copy.
        assert_eq!(
            subtitle_repoint_path(
                "/shows/S/Season 01/S - s01e01.pt1.en.srt",
                Some("en"),
                "/shows/S/Season 01/S - s01e01.mkv"
            )
            .as_deref(),
            Some("/shows/S/Season 01/S - s01e01.en.srt")
        );
        // NULL language, dotted title, plain sidecar: the title's dot
        // is not a language tag (Carbon audit, phase13).
        assert_eq!(
            subtitle_repoint_path(
                "/movies/Dr. No (1962)/Dr. No (1962).srt",
                None,
                "/movies/Dr. No (1962)/Dr. No (1962) [ultra_hd].mkv"
            )
            .as_deref(),
            Some("/movies/Dr. No (1962)/Dr. No (1962) [ultra_hd].srt")
        );
        // NULL language, hyphenated tag is kept and recognised in place.
        assert_eq!(
            subtitle_repoint_path("/movies/A/A [hd].pt-BR.srt", None, "/movies/A/A.mkv")
                .as_deref(),
            Some("/movies/A/A.pt-BR.srt")
        );
        assert_eq!(
            subtitle_repoint_path("/movies/A/A.pt-BR.srt", None, "/movies/A/A.mkv"),
            None
        );
        // No language column: keep the extension chain.
        assert_eq!(
            subtitle_repoint_path("/movies/A/A [ultra_hd].en.srt", None, "/movies/A/A.mkv")
                .as_deref(),
            Some("/movies/A/A.en.srt")
        );
    }

    #[test]
    fn displaced_hashes_only_for_overwritten_paths() {
        let existing = vec![
            ("/movies/A/A.mkv".to_owned(), Some("old-hash".to_owned())),
            ("/movies/A/A [ultra_hd].mkv".to_owned(), Some("deleted-hash".to_owned())),
            ("/movies/A/A [hd].mkv".to_owned(), None),
        ];
        let mut kept = input(1, "/movies/A/A.mkv");
        kept.usenet_info_hash = Some("new-hash");
        // Same-path overwrite displaces old-hash; the deleted row's hash
        // comes from DELETE ... RETURNING, not from here.
        assert_eq!(
            displaced_usenet_hashes(&existing, &[kept]),
            vec!["old-hash".to_owned()]
        );
        let mut same = input(1, "/movies/A/A.mkv");
        same.usenet_info_hash = Some("old-hash");
        assert!(displaced_usenet_hashes(&existing, &[same]).is_empty());
        // A non-usenet replacement displaces the usenet hash too.
        assert_eq!(
            displaced_usenet_hashes(&existing, &[input(1, "/movies/A/A.mkv")]),
            vec!["old-hash".to_owned()]
        );
    }
}

use std::sync::atomic::Ordering;
use std::time::Instant;

use riven_core::events::RivenEvent;
use riven_core::settings::{FilesystemContentType, FilesystemItemMetadata};
use riven_core::types::*;
use riven_db::entities::MediaItem;
use riven_db::repo;

/// Returns true when the error is a FK violation caused by the media item being
/// deleted while a background persist task was still running.
fn is_item_deleted_fk_error(err: &anyhow::Error) -> bool {
    use sea_orm::{DbErr, SqlErr};
    matches!(
        err.downcast_ref::<DbErr>().and_then(DbErr::sql_err),
        Some(SqlErr::ForeignKeyConstraintViolation(msg))
            if msg.contains("filesystem_entries_media_item_id_fkey")
    )
}

use super::helpers::{
    EpisodeIdentityGate, episode_vfs_path, handle_bitrate_failure, is_persistable_video_file,
    looks_obfuscated, matches_episode_lookup, parse_file_path, select_episode_files,
    select_movie_file,
};
use crate::JobQueue;

mod packs;
mod single;

pub use packs::{persist_season, persist_show};

/// Where a download attempt came from — the single-copy origin flag
/// (phase13).
///
/// - `Preferred`: a manually chosen stream, including background
///   automation (upgrade/link-rot/migration) picking a specific stream.
///   Always replaces the item's existing copies across profiles, and a
///   pack re-persists episodes that already hold the profile (skipping
///   them would persist nothing and blacklist the chosen pack).
/// - `AutoSingleProfile`: automatic walk with exactly one ranking
///   profile active. Replaces existing copies (there is only ever one
///   intended copy), but a pack still skips episodes already satisfying
///   the profile — re-replacing them with every pack candidate would
///   churn and potentially downgrade good copies.
/// - `AutoMultiProfile`: automatic walk with several profiles; each
///   profile legitimately keeps its own copy, legacy coexistence.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DownloadOrigin {
    Preferred,
    AutoSingleProfile,
    AutoMultiProfile,
}

impl DownloadOrigin {
    /// Persist via transactional replace instead of per-profile upsert.
    pub fn replaces_existing(self) -> bool {
        !matches!(self, DownloadOrigin::AutoMultiProfile)
    }

    /// A pack re-persists episodes already holding the profile.
    pub fn replaces_satisfied(self) -> bool {
        matches!(self, DownloadOrigin::Preferred)
    }
}
pub use single::{persist_episode, persist_movie};

/// A file is persistable only when the VFS can eventually fetch bytes from it.
/// `stream_url` is used directly; `download_url` is the input the VFS hands to
/// the provider's link-resolver to mint a fresh `stream_url` on demand. Without
/// either, the row produces a phantom entry in the VFS — `ls` shows the file
/// but `read()` fails, which surfaces as Plex seeing the title without ever
/// scanning media or opening a connection to a download provider.
fn has_playable_url(file: &DownloadFile) -> bool {
    file.download_url.as_deref().is_some_and(|s| !s.is_empty())
        || file.stream_url.as_deref().is_some_and(|s| !s.is_empty())
}
use crate::context::DownloadHierarchyContext;
use crate::lifecycle::sync_item_request_state;
pub enum SeasonPersistOutcome {
    Failed,
    Partial,
    Complete,
}

pub(crate) fn metadata_from_show_context(ctx: &DownloadHierarchyContext) -> FilesystemItemMetadata {
    FilesystemItemMetadata {
        genres: riven_core::entities::helpers::lowercase_json_strings(ctx.show_genres.as_ref()),
        network: ctx.show_network.clone(),
        content_rating: ctx.show_content_rating,
        language: ctx.show_language.clone(),
        country: ctx.show_country.clone(),
        year: ctx.show_year,
        rating: ctx.show_rating,
        is_anime: ctx.show_is_anime,
    }
}

/// Build the inner-file identity gate for an episode/season/show persist
/// from the resolved show identity. When no show title resolved, the gate
/// is disabled rather than judging files against a season/episode title.
pub(crate) fn episode_identity_gate(
    item: &MediaItem,
    hierarchy: &DownloadHierarchyContext,
    settings: Option<&riven_rank::RankSettings>,
    episode_titles: Vec<String>,
) -> EpisodeIdentityGate {
    let show_title = hierarchy
        .show_title
        .clone()
        .or_else(|| (item.item_type == MediaItemType::Show).then(|| item.title.clone()));
    if show_title.is_none() {
        tracing::debug!(
            id = item.id,
            "inner-file identity gate disabled: no resolved show title"
        );
    }
    let aliases = hierarchy
        .show_aliases
        .clone()
        .or_else(|| item.aliases.clone())
        .and_then(|v| serde_json::from_value(v).ok())
        .unwrap_or_default();
    EpisodeIdentityGate::new(
        show_title,
        hierarchy
            .show_country
            .clone()
            .or_else(|| item.country.clone()),
        aliases,
        settings,
        episode_titles,
    )
}

/// Drop pack members whose inner filename names a different show, before
/// any episode matching or filesystem entry creation. Rejected members are
/// simply absent from matching: a partial pack persists its good members,
/// and a pack with no surviving members hits the caller's existing
/// no-match blacklist + fall-through handling.
pub(crate) fn retain_identity_ok(
    files: &mut Vec<(&DownloadFile, riven_rank::ParsedData)>,
    gate: &EpisodeIdentityGate,
    id: i64,
    info_hash: &str,
) {
    let before = files.len();
    files.retain(|(file, _)| gate.allows(&file.filename));
    let rejected = before - files.len();
    if rejected > 0 {
        tracing::warn!(
            id,
            info_hash,
            rejected,
            remaining = files.len(),
            "inner-file identity gate rejected pack members naming a different show"
        );
    }
}

pub(crate) fn pretty_show_name(ctx: &DownloadHierarchyContext, fallback_title: &str) -> String {
    let title = ctx.show_title.as_deref().unwrap_or(fallback_title);
    let year_str = ctx.show_year.map(|y| format!(" ({y})")).unwrap_or_default();
    let id_str = ctx
        .show_tvdb_id
        .as_ref()
        .map(|id| format!(" {{tvdb-{id}}}"))
        .unwrap_or_default();
    format!("{title}{year_str}{id_str}")
}

/// Blacklist the stream behind `info_hash` for this media item (best-effort;
/// a non-empty hash is required and failures are logged, not propagated).
async fn blacklist_stream(
    id: i64,
    info_hash: &str,
    title: &str,
    reason: riven_core::blacklist::BlacklistReason,
) {
    if !info_hash.is_empty()
        && let Err(err) =
            repo::blacklist_stream_by_hash_with_reason(id, info_hash, reason, None).await
    {
        tracing::warn!(id, info_hash, title, %err, "failed to blacklist stream");
    }
}

pub async fn finalize_download_success(
    id: i64,
    item: &MediaItem,
    queue: &JobQueue,
    start_time: Instant,
    provider: Option<String>,
    plugin_name: Option<String>,
    hierarchy: Option<&DownloadHierarchyContext>,
) {
    sync_item_request_state(item).await;

    queue.library_revision.fetch_add(1, Ordering::SeqCst);

    let duration = start_time.elapsed();
    queue
        .notify(RivenEvent::MediaItemDownloadSuccess {
            id,
            title: item.title.clone(),
            full_title: item.full_title.clone(),
            item_type: item.item_type,
            year: item.year,
            imdb_id: item.imdb_id.clone(),
            tmdb_id: item.tmdb_id.clone(),
            tvdb_id: crate::context::notification_tvdb_id(item, hierarchy),
            poster_path: item.poster_path.clone(),
            plugin_name: plugin_name.unwrap_or_default(),
            provider,
            duration_seconds: duration.as_secs_f64(),
        })
        .await;
    tracing::info!(
        id,
        duration_secs = duration.as_secs_f64(),
        "download flow completed"
    );
}

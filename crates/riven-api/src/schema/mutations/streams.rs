use async_graphql::*;
use riven_core::plugin::PluginRegistry;
use riven_core::types::MediaItemType;
use riven_db::repo;
use riven_queue::{JobQueue, RankStreamsJob};
use std::sync::Arc;

use crate::schema::auth::{Capability, require};
use crate::schema::blacklist::manual_pick_rejection;
use crate::schema::discovery::{
    discover_streams, ensure_download_target, ensure_show_target, resolve_pack_seasons,
};
use crate::schema::types::DiscoveredStream;

#[derive(Default)]
pub struct StreamsMutations;

#[Object]
impl StreamsMutations {
    /// Discover stream candidates without creating or mutating media items.
    async fn discover_streams(
        &self,
        ctx: &Context<'_>,
        item_type: MediaItemType,
        title: String,
        imdb_id: Option<String>,
        tmdb_id: Option<String>,
        tvdb_id: Option<String>,
        seasons: Option<Vec<i32>>,
        episode_number: Option<i32>,
        cached_only: Option<bool>,
    ) -> Result<Vec<DiscoveredStream>> {
        require(ctx, Capability::ScrapeItems)?;
        let registry = ctx.data::<Arc<PluginRegistry>>()?;

        discover_streams(
            registry.as_ref(),
            item_type,
            &title,
            imdb_id.as_deref(),
            tmdb_id.as_deref(),
            tvdb_id.as_deref(),
            seasons.as_deref(),
            episode_number,
            cached_only.unwrap_or(false),
        )
        .await
    }

    /// Create or prepare the real target item only after the user picks a specific stream.
    ///
    /// For TV, the stream is matched against its parsed seasons (or the
    /// caller-supplied `seasons` / `season_number`). A single-season pack links
    /// to that season; a multi-season pack links to the **show** so the download
    /// flow can fill every season it contains.
    #[expect(
        clippy::too_many_arguments,
        reason = "each argument is a GraphQL field argument; grouping them would change the schema"
    )]
    async fn download_discovered_stream(
        &self,
        ctx: &Context<'_>,
        item_type: MediaItemType,
        title: String,
        imdb_id: Option<String>,
        tmdb_id: Option<String>,
        tvdb_id: Option<String>,
        season_number: Option<i32>,
        episode_number: Option<i32>,
        seasons: Option<Vec<i32>>,
        info_hash: String,
        magnet: String,
        parsed_data: Option<serde_json::Value>,
        rank: Option<i64>,
        #[graphql(
            desc = "Which ranking profile (e.g. \"hd\", \"ultra_hd\") this manually \
            chosen stream should be attributed to. The profile is only a tag on the \
            kept copy (and its path): a chosen stream always replaces the item's \
            existing copy, whatever profile that copy carried — it never lands \
            beside it as a second version."
        )]
        profile_name: Option<String>,
        #[graphql(
            desc = "Override an active blacklist entry for this stream             (unblacklists it first). Without this, picking a blacklisted             stream is rejected with the blacklist reason instead of             silently doing nothing."
        )]
        force: Option<bool>,
        #[graphql(desc = "manual (default) | background: background automation (upgrade/link-rot/migration) is quota-budgeted despite being a chosen stream.")]
        download_class: Option<String>,
    ) -> Result<String> {
        require(ctx, Capability::ScrapeItems)?;
        let registry = ctx.data::<Arc<PluginRegistry>>()?;
        let job_queue = ctx.data::<Arc<JobQueue>>()?;

        let target = if item_type == MediaItemType::Movie {
            ensure_download_target(
                registry.as_ref(),
                item_type,
                &title,
                imdb_id.as_deref(),
                tmdb_id.as_deref(),
                tvdb_id.as_deref(),
                None,
                None,
            )
            .await?
        } else if item_type == MediaItemType::Episode {
            ensure_download_target(
                registry.as_ref(),
                MediaItemType::Episode,
                &title,
                imdb_id.as_deref(),
                tmdb_id.as_deref(),
                tvdb_id.as_deref(),
                season_number,
                episode_number,
            )
            .await?
        } else {
            let pack_seasons =
                resolve_pack_seasons(parsed_data.as_ref(), seasons.as_deref(), season_number);
            match pack_seasons.as_slice() {
                [] => return Err(async_graphql::Error::new("No season selected for download")),
                [single] => {
                    ensure_download_target(
                        registry.as_ref(),
                        MediaItemType::Season,
                        &title,
                        imdb_id.as_deref(),
                        tmdb_id.as_deref(),
                        tvdb_id.as_deref(),
                        Some(*single),
                        None,
                    )
                    .await?
                }
                many => {
                    ensure_show_target(
                        registry.as_ref(),
                        &title,
                        imdb_id.as_deref(),
                        tvdb_id.as_deref(),
                        many,
                    )
                    .await?
                }
            }
        };

        // A manually chosen stream that is actively blacklisted for the
        // target would be excluded from the download walk and fail
        // silently. Reject up front with the reason, or unblacklist when
        // the user explicitly forces the pick.
        if let Some(entry) = repo::get_active_blacklist_entry(target.id, &info_hash).await? {
            if force.unwrap_or(false) {
                repo::unblacklist_stream(target.id, entry.stream_id).await?;
            } else {
                return Err(async_graphql::Error::new(manual_pick_rejection(&entry)));
            }
        }

        let stream = repo::upsert_stream(&info_hash, &magnet, parsed_data, rank, None).await?;
        repo::link_stream_to_item(target.id, stream.id).await?;

        job_queue
            .push_rank_streams(RankStreamsJob {
                id: target.id,
                preferred_info_hash: Some(info_hash),
                preferred_profile_name: profile_name,
                background: download_class.as_deref() == Some("background"),
            })
            .await;

        Ok("Download queued".to_string())
    }
}

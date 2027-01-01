mod candidates;
pub(crate) mod event_match;
mod execute;
pub(crate) mod gate;
pub(crate) mod helpers;
pub(crate) mod persist;

use std::collections::{HashMap, HashSet};
use std::time::Instant;

use riven_core::downloader::BitrateLimits;
use riven_core::events::{EventType, HookResponse, RivenEvent};
use riven_core::types::*;
use riven_db::entities::{MediaItem, Stream};
use riven_db::repo;
use riven_rank::RankSettings;

use crate::context::{
    DownloadHierarchyContext, load_download_hierarchy_context, load_media_item_or_log,
    notification_tvdb_id,
};
use crate::discovery::load_active_profiles;
use crate::{DownloadJob, JobQueue, RankStreamsJob};

use self::persist::{DownloadOrigin, finalize_download_success};

use self::candidates::{
    TitleMatchContext, group_equal_quality_tiers, rank_streams_for_profile,
    rank_streams_for_profile_with_quality,
};
use self::execute::{DownloadAttemptOutcome, attempt_download};

/// Step 1 of the download flow: validate the item is in a processable state
/// and hand off to `download::run`. Cache-check used to live here (bulk
/// upfront across every hash + every provider in parallel) but moved into
/// `download::run`'s per-iteration loop so an early hit on the first provider
/// short-circuits slower providers.
pub async fn run_rank_streams(id: i64, job: &RankStreamsJob, queue: &JobQueue) {
    let Some(item) = load_media_item_or_log(id, "rank-streams").await else {
        return;
    };

    tracing::debug!(
        id,
        title = %item.title,
        manual_info_hash = job.preferred_info_hash.as_deref().unwrap_or("-"),
        "download: picking which stream to try"
    );

    // `Completed` is only allowed through when the caller asked for a
    // specific stream (`preferred_info_hash` set): that's an explicit manual
    // pick (e.g. `downloadDiscoveredStream`), not the automatic best-stream
    // path, and since phase13 it replaces the item's existing copy instead
    // of adding a second version beside it. The automatic pipeline still treats `Completed` as
    // terminal (see `process_media_item`), so an unattended re-run here would
    // otherwise fight that design decision.
    if !matches!(
        item.state,
        MediaItemState::Scraped | MediaItemState::Ongoing | MediaItemState::PartiallyCompleted
    ) && !(item.state == MediaItemState::Completed && job.preferred_info_hash.is_some())
    {
        tracing::debug!(
            id,
            title = %item.title,
            state = ?item.state,
            "download: skipped, the item is not waiting for a download (needs Scraped/Ongoing/PartiallyCompleted, or Completed with a manually chosen stream)"
        );
        queue
            .notify(RivenEvent::MediaItemDownloadErrorIncorrectState { id })
            .await;
        return;
    }

    let preferred = job.preferred_info_hash.clone();
    let magnet_for_preferred = if let Some(hash) = preferred.as_ref() {
        let ranks = queue.resolution_ranks.read().await.clone();
        repo::get_non_blacklisted_streams(id, &ranks)
            .await
            .ok()
            .and_then(|streams| {
                streams
                    .into_iter()
                    .find(|s| s.info_hash.eq_ignore_ascii_case(hash))
                    .map(|s| s.magnet)
            })
    } else {
        None
    };

    let download_job = DownloadJob {
        id,
        info_hash: preferred.clone().unwrap_or_default(),
        magnet: magnet_for_preferred.unwrap_or_default(),
        preferred_info_hash: preferred,
        preferred_profile_name: job.preferred_profile_name.clone(),
        rate_limit_retries: 0,
        background: job.background,
    };
    queue.push_download(download_job).await;
}

/// Bump `failed_attempts` on a failed download attempt — the same counter
/// (and `FAILED_ATTEMPTS_COOLDOWN_SQL` escalating backoff) a scrape that
/// finds no new streams uses. Without this, an item stuck in `Scraped`
/// state with a ranked-but-never-downloadable stream (e.g. cinema-only CAM
/// releases) never re-enters the scrape flow at all: `handle_scrape`'s
/// "already scraped, try download instead" shortcut keeps retrying the
/// same failing download every `retry_library()` tick forever, since only
/// an actual scrape completion stamps `last_scrape_attempt_at`.
async fn record_download_failure(id: i64) {
    if let Err(err) = repo::increment_failed_attempts(id).await {
        tracing::warn!(
            id,
            %err,
            "download: could not record the failed attempt, so this item's retry backoff will not grow"
        );
    }
}

/// find-valid-torrent + download-item fused. Reloads the item (matches
/// `findOneOrFail` semantics at the step boundary), iterates ranked streams
/// per profile, and per stream walks `(plugin, provider)` combinations with
/// per-iteration cache-check + early exit on the first hit.
pub async fn run(id: i64, job: &DownloadJob, queue: &JobQueue) {
    let start_time = Instant::now();

    let Some(item) = load_media_item_or_log(id, "download").await else {
        return;
    };

    // Same `Completed` carve-out as `run_rank_streams` above: only a manually
    // chosen stream (`preferred_info_hash`) may download into an item
    // that's already `Completed`, replacing its existing copy (phase13
    // single-copy). The automatic best-stream path stays blocked,
    // matching `process_media_item`'s treatment of `Completed` as terminal.
    if !matches!(
        item.state,
        MediaItemState::Scraped | MediaItemState::Ongoing | MediaItemState::PartiallyCompleted
    ) && !(item.state == MediaItemState::Completed && job.preferred_info_hash.is_some())
    {
        tracing::debug!(
            id,
            title = %item.title,
            state = ?item.state,
            "download: skipped, the item is not waiting for a download (needs Scraped/Ongoing/PartiallyCompleted, or Completed with a manually chosen stream)"
        );
        queue
            .notify(RivenEvent::MediaItemDownloadErrorIncorrectState { id })
            .await;
        return;
    }

    let hierarchy = match item.item_type {
        MediaItemType::Episode | MediaItemType::Season | MediaItemType::Show => {
            Some(load_download_hierarchy_context(&item).await)
        }
        _ => None,
    };

    let active_profiles: Vec<(String, RankSettings)> = load_active_profiles().await;

    let ranks = queue.resolution_ranks.read().await.clone();
    let all_streams = match repo::get_non_blacklisted_streams(id, &ranks).await {
        Ok(streams) => streams,
        Err(error) => {
            tracing::error!(
                id,
                title = %item.title,
                error = %error,
                "download: could not read this item's streams from the database, giving up on this attempt"
            );
            return;
        }
    };

    if all_streams.is_empty() {
        tracing::debug!(
            id,
            title = %item.title,
            "download: no usable streams left, every scraped stream has already been tried and blacklisted"
        );
        record_download_failure(id).await;
        queue
            .notify(RivenEvent::MediaItemDownloadError {
                id,
                title: item.title.clone(),
                item_type: item.item_type,
                error: "no streams available for download".into(),
                tmdb_id: item.tmdb_id.clone(),
                tvdb_id: notification_tvdb_id(&item, hierarchy.as_ref()),
            })
            .await;
        return;
    }

    let walk_id = {
        use std::sync::atomic::{AtomicU64, Ordering};
        static SEQ: AtomicU64 = AtomicU64::new(0);
        let n = std::time::SystemTime::now().duration_since(std::time::UNIX_EPOCH).map(|d| d.as_nanos()).unwrap_or(0);
        let s = SEQ.fetch_add(1, Ordering::Relaxed);
        format!("{:08x}-{:04x}-4{:03x}-a{:03x}-{:012x}",
            (n >> 64) as u32 ^ id as u32, ((n >> 48) & 0xffff) as u16,
            ((n >> 32) & 0xfff) as u16, ((n >> 16) & 0xfff) as u16,
            ((n as u64) ^ s.wrapping_mul(0x9e3779b97f4a7c15)) & 0xffffffffffff)
    };
    repo::record_attempt_event(None, repo::KIND_WALK_STARTED,
        Some(&format!("candidates={} manual={} background={}", all_streams.len(), job.preferred_info_hash.is_some(), job.background)),
        Some(id), job.preferred_info_hash.as_deref(), None, Some(&walk_id)).await;
    let mut plugin_providers = build_plugin_provider_iterations(queue).await;
    // Quota budgeter (Phase 2): automatic walks defer quota-tight stores
    // (Premiumize >=92% fair-use, or any blocked store) so the reserve
    // tail stays for manual picks/playback. Manual picks bypass.
    if job.preferred_info_hash.is_none() || job.background {
        let infos = quota_snapshot(queue).await;
        let before_providers = plugin_providers.clone();
        plugin_providers.retain(|(_, provider)| {
            let Some(store) = provider else { return true };
            let Some(info) = infos.iter().find(|i| &i.store == store) else { return true };
            let blocked = info.blocked_until.is_some() || info.cooldown_until.is_some();
            let allow = riven_core::quota::decide(info.limit_used, blocked, riven_core::quota::JobClass::Auto) == riven_core::quota::BudgetDecision::Allow;
            if !allow { tracing::info!(store, limit_used = ?info.limit_used, "download: quota budgeter deferring store for automatic walk, reserve kept for manual/playback"); }
            allow
        });
        for (_, provider) in &before_providers {
            if !plugin_providers.contains(&("".to_string(), provider.clone())) && !plugin_providers.iter().any(|(_,p)| p==provider) {
                repo::record_attempt_event(provider.as_deref(), repo::KIND_ATTEMPT_QUOTA_BLOCKED,
                    Some("quota budgeter reserve"), Some(id), None, None, Some(&walk_id)).await;
            }
        }
    }
    // Cache-check only the top ranked candidates per profile, not every
    // scraped stream: an episode can carry 100-200 streams, and checking
    // all of them on every provider for hundreds of episodes at once is
    // what rate-limited TorBox/RD cache-checks into a storm (Dec 23,
    // 2026). The walk iterates the same capped ranking, so a candidate
    // beyond the cap is never judged (or blacklisted) unchecked — it
    // surfaces on a later walk once higher candidates resolve.
    let title_ctx = TitleMatchContext::new(&item, hierarchy.as_ref());
    let mut check_hashes: Vec<String> = Vec::new();
    for (_, settings) in &active_profiles {
        for stream in rank_streams_for_profile(&all_streams, &item, settings, &title_ctx)
            .into_iter()
            .take(MAX_RANKED_CANDIDATES_PER_PROFILE)
        {
            if !check_hashes.contains(&stream.info_hash) {
                check_hashes.push(stream.info_hash.clone());
            }
        }
    }
    if let Some(preferred) = &job.preferred_info_hash
        && !check_hashes
            .iter()
            .any(|h| h.eq_ignore_ascii_case(preferred))
    {
        check_hashes.push(preferred.clone());
    }
    let mut cache = CacheMemo::new(check_hashes);

    tracing::debug!(
        id,
        title = %item.title,
        candidate_streams = all_streams.len(),
        profiles = active_profiles.len(),
        providers = plugin_providers.len(),
        "download: trying candidate streams best-first until one is cached and matches"
    );

    let outcome = if let Some(preferred_info_hash) = job.preferred_info_hash.as_ref() {
        run_preferred_stream(
            &walk_id,
            id,
            &item,
            queue,
            start_time,
            preferred_info_hash,
            job.preferred_profile_name.as_deref(),
            &all_streams,
            &plugin_providers,
            &mut cache,
            hierarchy.as_ref(),
        )
        .await
    } else {
        run_downloads(
            &walk_id,
            id,
            &item,
            queue,
            start_time,
            &active_profiles,
            &all_streams,
            &plugin_providers,
            &mut cache,
            hierarchy.as_ref(),
        )
        .await
    };

    // A deferred walk learned nothing about any stream: requeue the whole job
    // on the shared rate-limit ladder and record nothing against the item —
    // no `failed_attempts`, no blacklist, no error event. Mirrors what
    // `handle_scrape` does when every scraper is rate-limited, and riven-ts's
    // `Worker.RateLimitError()` (hand the job back un-attempted). No retry
    // ceiling on purpose: the ladder tops out at 24h, and the only thing a
    // ceiling could add is converting "provider busy for a long time" into a
    // recorded failure.
    if matches!(outcome, DownloadWalkOutcome::Deferred) {
        repo::record_attempt_event(None, repo::KIND_WALK_DEFERRED,
            Some(&format!("retry_in_secs={} attempt={}", super::scrape::rate_limit_backoff(job.rate_limit_retries).as_secs(), job.rate_limit_retries+1)),
            Some(id), None, None, Some(&walk_id)).await;
        let backoff = super::scrape::rate_limit_backoff(job.rate_limit_retries);
        tracing::warn!(
            id,
            title = %item.title,
            attempt = job.rate_limit_retries + 1,
            retry_in_secs = backoff.as_secs(),
            "download: a provider is rate-limited right now; requeueing this download rather than judging its streams"
        );
        queue
            .push_download_after(
                DownloadJob {
                    rate_limit_retries: job.rate_limit_retries + 1,
                    ..job.clone()
                },
                backoff,
            )
            .await;
    }
}

/// Whether the item currently has a stream that would actually pass
/// title/year/quality-profile filtering for at least one active profile,
/// i.e. a real download candidate exists right now — as opposed to merely
/// "a non-blacklisted stream exists", which is all `get_best_stream` /
/// `push_download_from_best_stream` check. Quality and title-match
/// rejections at download time never blacklist the stream (only "no
/// provider could fetch it" does), so an item whose scraped candidates are
/// all wrong-title or wrong-quality releases would otherwise keep passing
/// that cheaper check forever, letting `handle_scrape` skip re-scraping
/// indefinitely instead of ever looking for a better release. Mirrors the
/// hierarchy/profile/stream assembly `run` uses for a real download attempt.
pub async fn has_realistic_download_candidate(item: &MediaItem, queue: &JobQueue) -> bool {
    let hierarchy = match item.item_type {
        MediaItemType::Episode | MediaItemType::Season | MediaItemType::Show => {
            Some(load_download_hierarchy_context(item).await)
        }
        _ => None,
    };

    let ranks = queue.resolution_ranks.read().await.clone();
    let streams = match repo::get_non_blacklisted_streams(item.id, &ranks).await {
        Ok(streams) => streams,
        Err(error) => {
            tracing::warn!(
                id = item.id,
                title = %item.title,
                %error,
                "download: could not read this item's streams to check for a realistic candidate; assuming none"
            );
            return false;
        }
    };
    if streams.is_empty() {
        return false;
    }

    let active_profiles: Vec<(String, RankSettings)> = load_active_profiles().await;
    let title_ctx = TitleMatchContext::new(item, hierarchy.as_ref());
    active_profiles.iter().any(|(_, settings)| {
        !rank_streams_for_profile(&streams, item, settings, &title_ctx).is_empty()
    })
}

/// Memoizes cache-check results per `(plugin, provider)` so the same provider
/// is never queried twice per item flow. The download loop calls
/// `lookup` once per `(stream, plugin, provider)`; we lazily fetch the full
/// hash list the first time and reuse the response for every subsequent
/// stream that asks for the same provider.
/// A provider could not judge streams right now. `Deferred` = short
/// rate-limit: if nothing else in the walk succeeds, requeue the whole job
/// on the rate-limit ladder. `Unavailable` = long quota exhaustion (e.g.
/// Premiumize fair-use until refill): fall through to the next
/// provider/candidate, never blacklist, and do not requeue on the short
/// ladder — the regular retry cycle revisits after refill.
#[derive(Clone, Copy, PartialEq, Eq)]
enum WalkBlock {
    Deferred,
    Unavailable,
}

/// Ranked candidates considered (and cache-checked) per profile per walk.
const MAX_RANKED_CANDIDATES_PER_PROFILE: usize = 30;

/// How a download walk ended. `Finished` means it ran to a verdict — the
/// walk's own success/failure handling (blacklists, `failed_attempts`, the
/// events) has already run by the time it returns. `Deferred` means it
/// stopped early because a service was rate-limited, and none of that
/// verdict-recording happened: the caller owns requeueing the job.
enum DownloadWalkOutcome {
    Finished,
    Deferred,
}

struct CacheMemo {
    hashes: Vec<String>,
    /// `(plugin, provider)` → `hash → cached files`. An empty inner Vec is
    /// stored so we know we already asked and the hash isn't cached.
    results: HashMap<(String, Option<String>), HashMap<String, Vec<CacheCheckFile>>>,
    /// Providers that blocked (rate-limited / quota-exhausted) during this
    /// walk. Memoized so every remaining stream does not re-fetch the same
    /// blocked provider — that per-stream re-fetch was the 429 storm when
    /// hundreds of episodes walked at once.
    blocked: HashMap<(String, Option<String>), WalkBlock>,
}

impl CacheMemo {
    fn new(hashes: Vec<String>) -> Self {
        Self {
            hashes,
            results: HashMap::new(),
            blocked: HashMap::new(),
        }
    }

    /// Look up `info_hash` in the `(plugin, provider)` cache, fetching from
    /// the plugin if we haven't asked yet. Returns the cached files only when
    /// the hash is positively cached on this provider — an empty file list
    /// still counts as "cached," it just means the plugin didn't surface
    /// per-file metadata at cache-check time (the usenet plugin does this
    /// deliberately to skip the per-candidate NZB-XML fetch).
    async fn lookup(
        &mut self,
        queue: &JobQueue,
        plugin_name: &str,
        provider: Option<&str>,
        info_hash: &str,
        attempt_unknown: bool,
    ) -> Result<Option<Vec<CacheCheckFile>>, WalkBlock> {
        let key = (plugin_name.to_string(), provider.map(str::to_string));
        if let Some(block) = self.blocked.get(&key) {
            return Err(*block);
        }
        if !self.results.contains_key(&key) {
            match fetch_provider_cache(queue, plugin_name, provider, &self.hashes, attempt_unknown)
                .await
            {
                Ok(map) => {
                    self.results.insert(key.clone(), map);
                }
                Err(block) => {
                    // Memoize the block for the rest of this walk: the
                    // provider will not unblock mid-walk, and re-asking
                    // per stream is what turned one 429 into thousands.
                    self.blocked.insert(key, block);
                    return Err(block);
                }
            }
        }
        Ok(self
            .results
            .get(&key)
            .and_then(|map| map.get(&info_hash.to_lowercase()).cloned()))
    }
}

/// Issue one provider-scoped `MediaItemDownloadCacheCheckRequested` to a
/// single plugin and reduce the response to `hash → files`. Hashes whose
/// status is `Unknown` are kept only when `attempt_unknown` is on (matches
/// the historical bulk-check behaviour).
async fn fetch_provider_cache(
    queue: &JobQueue,
    plugin_name: &str,
    provider: Option<&str>,
    hashes: &[String],
    attempt_unknown: bool,
) -> Result<HashMap<String, Vec<CacheCheckFile>>, WalkBlock> {
    let event = RivenEvent::MediaItemDownloadCacheCheckRequested {
        hashes: hashes.to_vec(),
        provider: provider.map(str::to_string),
    };
    let response = queue.registry.dispatch_to_plugin(plugin_name, &event).await;
    let mut out: HashMap<String, Vec<CacheCheckFile>> = HashMap::new();
    match response {
        Some(Ok(HookResponse::CacheCheck(results))) => {
            for result in results {
                let keep = matches!(
                    result.status,
                    TorrentStatus::Cached | TorrentStatus::Downloaded
                ) || (attempt_unknown && result.status == TorrentStatus::Unknown);
                if keep {
                    out.insert(result.hash.to_lowercase(), result.files);
                }
            }
        }
        Some(Ok(_)) | None => {}
        // Rate-limited is not "unavailable": an empty map here makes every
        // stream look uncached, the walk skips them all, and the per-stream
        // fallthrough blacklists releases nobody could actually check.
        Some(Err(ref error)) if error.is::<riven_core::http::RateLimitedError>() => {
            tracing::debug!(
                plugin = plugin_name,
                provider,
                hashes = hashes.len(),
                "download: this provider's cache-check is rate-limited; falling through to the next provider"
            );
            return Err(WalkBlock::Deferred);
        }
        Some(Err(ref error)) if error.is::<riven_core::http::ProviderUnavailableError>() => {
            tracing::debug!(
                plugin = plugin_name,
                provider,
                hashes = hashes.len(),
                "download: this provider is quota-exhausted; skipping it until refill"
            );
            return Err(WalkBlock::Unavailable);
        }
        Some(Err(error)) => {
            tracing::warn!(
                plugin = plugin_name,
                provider,
                hashes = hashes.len(),
                error = %error,
                "download: could not ask this provider which releases it has available; treating them all as unavailable"
            );
        }
    }
    Ok(out)
}

/// Build the flat `(plugin, provider)` iteration order used by the download
/// loop. Plugins that subscribe to `MediaItemDownloadRequested` are the
/// downloader candidates; for each one we ask `MediaItemDownloadProviderListRequested`
/// for its providers, falling back to a single `None` provider when the
/// plugin doesn't break itself out per-store.
/// 60s-cached provider quota snapshot for the budgeter, so automatic
/// walks do not turn into account-API traffic.
async fn quota_snapshot(queue: &JobQueue) -> Vec<riven_core::types::DebridUserInfo> {
    use std::sync::Mutex as StdMutex;
    static CACHE: StdMutex<Option<(Instant, Vec<riven_core::types::DebridUserInfo>)>> = StdMutex::new(None);
    if let Ok(guard) = CACHE.lock() {
        if let Some((at, infos)) = &*guard {
            if at.elapsed() < std::time::Duration::from_secs(60) { return infos.clone(); }
        }
    }
    let mut infos = Vec::new();
    for (_, result) in queue.registry.dispatch(&RivenEvent::DebridUserInfoRequested).await {
        if let Ok(HookResponse::UserInfo(list)) = result { infos.extend(list); }
    }
    if let Ok(mut guard) = CACHE.lock() { *guard = Some((Instant::now(), infos.clone())); }
    infos
}

async fn build_plugin_provider_iterations(queue: &JobQueue) -> Vec<(String, Option<String>)> {
    let plugins = queue
        .registry
        .subscriber_names(EventType::MediaItemDownloadRequested)
        .await;
    let mut out: Vec<(String, Option<String>)> = Vec::new();
    for plugin in plugins {
        let response = queue
            .registry
            .dispatch_to_plugin(&plugin, &RivenEvent::MediaItemDownloadProviderListRequested)
            .await;
        let providers: Vec<Option<String>> = match response {
            Some(Ok(HookResponse::ProviderList(list))) if !list.is_empty() => {
                list.into_iter().map(|p| Some(p.store)).collect()
            }
            _ => vec![None],
        };
        for provider in providers {
            out.push((plugin.clone(), provider));
        }
    }
    out
}

/// Convert a ranking profile's bitrate settings into runtime [`BitrateLimits`].
fn profile_bitrate_limits(settings: &RankSettings) -> BitrateLimits {
    BitrateLimits {
        minimum_average_bitrate_movies: settings.bitrate.minimum_average_bitrate_movies,
        minimum_average_bitrate_episodes: settings.bitrate.minimum_average_bitrate_episodes,
        maximum_average_bitrate_movies: settings.bitrate.maximum_average_bitrate_movies,
        maximum_average_bitrate_episodes: settings.bitrate.maximum_average_bitrate_episodes,
    }
}

/// Resolve the min/max file-size bounds (in bytes) that a profile's bitrate
/// limits imply for this item, given its type and runtime. `None` for either
/// bound means "no limit".
fn profile_size_bounds(limits: &BitrateLimits, item: &MediaItem) -> (Option<u64>, Option<u64>) {
    let bound = |movies: Option<u32>, episodes: Option<u32>| {
        let mbps = match item.item_type {
            MediaItemType::Movie => movies,
            MediaItemType::Episode => episodes,
            _ => None,
        };
        mbps.zip(item.runtime)
            .map(|(m, rt)| BitrateLimits::threshold_bytes(m, rt))
    };

    let max_size_bytes = bound(
        limits.maximum_average_bitrate_movies,
        limits.maximum_average_bitrate_episodes,
    );
    let min_size_bytes = bound(
        limits.minimum_average_bitrate_movies,
        limits.minimum_average_bitrate_episodes,
    );
    (max_size_bytes, min_size_bytes)
}

async fn run_preferred_stream(
    walk_id: &str,
    id: i64,
    item: &MediaItem,
    queue: &JobQueue,
    start_time: Instant,
    preferred_info_hash: &str,
    preferred_profile_name: Option<&str>,
    streams: &[Stream],
    plugin_providers: &[(String, Option<String>)],
    cache: &mut CacheMemo,
    hierarchy: Option<&DownloadHierarchyContext>,
) -> DownloadWalkOutcome {
    let Some(stream) = streams
        .iter()
        .find(|s| s.info_hash.eq_ignore_ascii_case(preferred_info_hash))
    else {
        tracing::warn!(
            id,
            title = %item.title,
            info_hash = preferred_info_hash,
            "download: the manually chosen stream is not among this item's streams; it may have been blacklisted or re-scraped away"
        );
        // Name the blacklist reason when that is why the pick vanished:
        // a manual pick must never fail silently.
        let error = match repo::get_active_blacklist_entry(id, preferred_info_hash).await {
            Ok(Some(entry)) => format!(
                "selected stream is blacklisted for this item: reason={}{}",
                entry.reason.as_str(),
                entry
                    .expires_at
                    .map(|t| format!(", expires {}", t.to_rfc3339()))
                    .unwrap_or_else(|| ", permanent".to_owned())
            ),
            _ => "selected stream is not linked to this item".to_owned(),
        };
        queue
            .notify(RivenEvent::MediaItemDownloadError {
                id,
                title: item.title.clone(),
                item_type: item.item_type,
                error,
                tmdb_id: item.tmdb_id.clone(),
                tvdb_id: notification_tvdb_id(item, hierarchy),
            })
            .await;
        return DownloadWalkOutcome::Finished;
    };

    // Unified gate hard bans apply to manual picks too (AI/HFR/English).
    if let Some(parsed) = stream.parsed_data.as_ref().and_then(|v| serde_json::from_value::<riven_rank::ParsedData>(v.clone()).ok()) {
        if let Err(reject) = gate::gate(&parsed, item.season_number, item.episode_number) {
            queue.notify(RivenEvent::MediaItemDownloadError { id, title: item.title.clone(), item_type: item.item_type, error: format!("selected stream rejected by identity/quality gate: {}", reject.as_str()), tmdb_id: item.tmdb_id.clone(), tvdb_id: notification_tvdb_id(item, hierarchy) }).await;
            return DownloadWalkOutcome::Finished;
        }
    }
    let attempt_unknown = queue
        .attempt_unknown_downloads
        .load(std::sync::atomic::Ordering::SeqCst);

    // Attempt only providers where the pick is actually cached, in
    // provider order (Real-Debrid > Premiumize > TorBox). The old loop
    // attempted every provider regardless: on the first provider where
    // the pick was NOT cached, stores was empty, and empty cached-stores
    // means "check/try every store" inside the plugin — so a TorBox
    // manual pick was attempted inside the Real-Debrid iteration, tried
    // Premiumize first by health score, and its success was recorded as
    // Real-Debrid (Ebenezer, Dec 29, 2026). The automatic walk already
    // skips uncached providers; the manual walk now does the same, with
    // one all-store attempt only when no provider has it cached (an
    // uncached pick the user explicitly chose).
    let mut cached_attempts: Vec<(Option<String>, Vec<CachedStoreEntry>)> = Vec::new();
    let mut lookup_deferred = false;
    for (plugin, provider) in plugin_providers {
        match cache
            .lookup(
                queue,
                plugin,
                provider.as_deref(),
                &stream.info_hash,
                attempt_unknown,
            )
            .await
        {
            Ok(Some(files)) => {
                cached_attempts.push((provider.clone(), stores_for_attempt(provider, Some(files))));
            }
            Ok(None) => {}
            // A rate-limited cache-check says nothing about the other
            // providers: a cached copy elsewhere can still land now.
            Err(WalkBlock::Deferred) => lookup_deferred = true,
            // Quota-exhausted provider: skip it for this pick.
            Err(WalkBlock::Unavailable) => {}
        }
    }
    if cached_attempts.is_empty() && lookup_deferred {
        return DownloadWalkOutcome::Deferred;
    }
    let attempts: Vec<(Option<String>, Vec<CachedStoreEntry>)> = if cached_attempts.is_empty() {
        vec![(None, Vec::new())]
    } else {
        cached_attempts
    };

    let mut attempt_deferred = false;
    for (provider, stores) in attempts {
        match attempt_download(
            walk_id,
            provider.as_deref(),
            id,
            queue,
            stream,
            stores,
            preferred_profile_name,
            start_time,
            hierarchy,
            None,
            // Manual pick: no profile settings loaded on this path, so the
            // inner-file identity gate uses the default similarity threshold.
            None,
            // Preferred picks — manual and background automation alike —
            // always replace the existing copy across profiles: the
            // profile name is only a tag on the kept copy, never a
            // second version beside the old one (phase13).
            DownloadOrigin::Preferred,
        )
        .await
        {
            DownloadAttemptOutcome::Failed | DownloadAttemptOutcome::ProviderUnavailable => {
                continue;
            }
            // Rate-limited/inconclusive on this provider: a verified copy
            // on the next provider still beats deferring the whole pick.
            DownloadAttemptOutcome::Deferred => attempt_deferred = true,
            DownloadAttemptOutcome::TerminalHandled | DownloadAttemptOutcome::Progressed => {
                return DownloadWalkOutcome::Finished;
            }
            DownloadAttemptOutcome::Succeeded => {
                finalize_download_success(id, item, queue, start_time, None, None, hierarchy).await;
                return DownloadWalkOutcome::Finished;
            }
        }
    }
    if attempt_deferred || lookup_deferred {
        return DownloadWalkOutcome::Deferred;
    }

    tracing::warn!(
        id,
        title = %item.title,
        info_hash = preferred_info_hash,
        providers = plugin_providers.len(),
        "download: the manually chosen stream could not be downloaded from any configured provider"
    );
    queue
        .notify(RivenEvent::MediaItemDownloadError {
            id,
            title: item.title.clone(),
            item_type: item.item_type,
            error: "selected stream could not be downloaded from any provider".into(),
            tmdb_id: item.tmdb_id.clone(),
            tvdb_id: notification_tvdb_id(item, hierarchy),
        })
        .await;
    DownloadWalkOutcome::Finished
}

async fn run_downloads(
    walk_id: &str,
    id: i64,
    item: &MediaItem,
    queue: &JobQueue,
    start_time: Instant,
    profiles: &[(String, RankSettings)],
    streams: &[Stream],
    plugin_providers: &[(String, Option<String>)],
    cache: &mut CacheMemo,
    hierarchy: Option<&DownloadHierarchyContext>,
) -> DownloadWalkOutcome {
    let mut done_profiles: HashSet<String> = fetch_done_profiles(id, item.item_type)
        .await
        .into_iter()
        .collect();
    let mut any_success = false;
    // A candidate deferred (rate-limited) rather than genuinely failing says
    // nothing about the *other* candidates — they may come from an entirely
    // different indexer or provider that isn't limited at all right now. So
    // a deferral no longer aborts the walk; it only ever changes what happens
    // if nothing else works out (see the `!any_success` branch below).
    let mut any_deferred = false;
    // A provider quota-exhausted for hours (Premiumize fair-use): fall
    // through, do not blacklist, and do not requeue on the short ladder.
    let mut any_unavailable = false;
    let mut attempted: HashSet<(String, String, Option<String>)> = HashSet::new();
    let attempt_unknown = queue
        .attempt_unknown_downloads
        .load(std::sync::atomic::Ordering::SeqCst);
    let title_ctx = TitleMatchContext::new(item, hierarchy);

    for (profile_name, profile_settings) in profiles {
        if done_profiles.contains(profile_name.as_str()) {
            tracing::debug!(
                id,
                title = %item.title,
                profile = profile_name,
                "download: this quality profile is already satisfied for the item"
            );
            continue;
        }

        let tiers = group_equal_quality_tiers(
            rank_streams_for_profile_with_quality(streams, item, profile_settings, &title_ctx),
            MAX_RANKED_CANDIDATES_PER_PROFILE,
        );
        if tiers.is_empty() {
            tracing::debug!(
                id,
                title = %item.title,
                profile = profile_name,
                candidates = streams.len(),
                "download: none of the scraped streams meet this quality profile's requirements"
            );
            continue;
        }

        let bitrate_limits = profile_bitrate_limits(profile_settings);
        let (max_size_bytes, min_size_bytes) = profile_size_bounds(&bitrate_limits, item);

        let mut profile_done = false;
        // Walk equal-quality tiers in descending quality order, and within each
        // tier walk `plugin_providers` outer (Real-Debrid > Premiumize > TorBox)
        // across all tied candidates. `CacheMemo` already batch-checks all top
        // ranked hashes on the first provider in one call, so an equal-quality
        // candidate cached on Real-Debrid is tried before querying or burning
        // Premiumize quota on an earlier DB-ordered tie, while a strictly
        // better release still wins its own higher tier first.
        'tiers: for tier in tiers {
            if profile_done {
                break;
            }
            let eligible: Vec<&Stream> = tier
                .into_iter()
                .filter(|stream| {
                    if let Some(size) = stream.file_size_bytes
                        && size >= 0
                        && !passes_size_bounds(size.unsigned_abs(), max_size_bytes, min_size_bytes)
                    {
                        tracing::debug!(
                            id,
                            info_hash = %stream.info_hash,
                            title = %item.title,
                            file_size = size,
                            max_size_bytes,
                            min_size_bytes,
                            "download: skipping stream, its file size is outside the configured bitrate limits"
                        );
                        return false;
                    }
                    true
                })
                .collect();
            if eligible.is_empty() {
                continue;
            }

            // Whether each stream in the tier hit a deferral/unavailability on
            // a provider or already delivered partial pack progress. A deferred
            // or quota-unavailable provider taught us nothing about the stream,
            // so it must not count toward blacklisting the stream below.
            let mut stream_deferred = vec![false; eligible.len()];
            let mut stream_unavailable = vec![false; eligible.len()];
            let mut stream_progressed = vec![false; eligible.len()];

            for (plugin, provider) in plugin_providers {
                if queue.is_cancelled(id).await {
                    tracing::debug!(
                        id,
                        title = %item.title,
                        "download: cancelled by the user, stopping without trying the remaining streams"
                    );
                    return DownloadWalkOutcome::Finished;
                }

                if profile_satisfied_mid_walk(id, item.item_type, profile_name).await {
                    tracing::debug!(
                        id,
                        title = %item.title,
                        profile = profile_name,
                        "download: this quality profile was satisfied mid-walk, stopping"
                    );
                    done_profiles.insert(profile_name.clone());
                    any_success = true;
                    profile_done = true;
                    break 'tiers;
                }

                for (idx, stream) in eligible.iter().copied().enumerate() {
                    if stream_progressed[idx] {
                        continue;
                    }

                    let key = (stream.info_hash.clone(), plugin.clone(), provider.clone());
                    if attempted.contains(&key) {
                        continue;
                    }

                    let cached_files = match cache
                        .lookup(
                            queue,
                            plugin,
                            provider.as_deref(),
                            &stream.info_hash,
                            attempt_unknown,
                        )
                        .await
                    {
                        Ok(files) => files,
                        // This provider/indexer is rate-limited right now — try
                        // the next provider or stream rather than abandoning the
                        // whole walk, since it may come from an entirely
                        // different, non-limited source.
                        Err(WalkBlock::Deferred) => {
                            any_deferred = true;
                            stream_deferred[idx] = true;
                            continue;
                        }
                        Err(WalkBlock::Unavailable) => {
                            any_unavailable = true;
                            stream_unavailable[idx] = true;
                            continue;
                        }
                    };

                    let is_cached = cached_files.is_some();
                    if !is_cached && !attempt_unknown {
                        continue;
                    }

                    if let Some(files) = &cached_files
                        && !passes_bitrate_filter(files, max_size_bytes, min_size_bytes)
                    {
                        continue;
                    }

                    if queue.is_cancelled(id).await {
                        tracing::debug!(
                            id,
                            title = %item.title,
                            "download: cancelled by the user, stopping without trying the remaining streams"
                        );
                        return DownloadWalkOutcome::Finished;
                    }

                    if profile_satisfied_mid_walk(id, item.item_type, profile_name).await {
                        tracing::debug!(
                            id,
                            title = %item.title,
                            profile = profile_name,
                            "download: this quality profile was satisfied mid-walk, stopping"
                        );
                        done_profiles.insert(profile_name.clone());
                        any_success = true;
                        profile_done = true;
                        break 'tiers;
                    }

                    let stores = stores_for_attempt(provider, cached_files);

                    match attempt_download(
                        walk_id,
                        provider.as_deref(),
                        id,
                        queue,
                        stream,
                        stores,
                        Some(profile_name.as_str()),
                        start_time,
                        hierarchy,
                        Some(bitrate_limits),
                        Some(profile_settings),
                        auto_walk_origin(profiles.len()),
                    )
                    .await
                    {
                        DownloadAttemptOutcome::Failed => {
                            attempted.insert(key);
                        }
                        DownloadAttemptOutcome::Deferred => {
                            any_deferred = true;
                            stream_deferred[idx] = true;
                        }
                        DownloadAttemptOutcome::ProviderUnavailable => {
                            any_unavailable = true;
                            stream_unavailable[idx] = true;
                        }
                        DownloadAttemptOutcome::TerminalHandled
                        | DownloadAttemptOutcome::Succeeded => {
                            done_profiles.insert(profile_name.clone());
                            any_success = true;
                            profile_done = true;
                            break 'tiers;
                        }
                        DownloadAttemptOutcome::Progressed => {
                            // Season/Show made progress on this stream; mark it
                            // done so later providers don't re-download it, and
                            // keep checking remaining streams in the tier/walk.
                            any_success = true;
                            stream_progressed[idx] = true;
                        }
                    }
                }
            }

            // Every configured (plugin, provider) combination was evaluated for
            // every stream in this tier without completing the profile. Any
            // stream that neither progressed nor hit a deferral/quota block
            // failed outright across all providers — blacklist it permanently
            // (a temporary entry would be wiped by the next scrape's
            // clear_blacklisted_streams before it stopped re-selection).
            for (idx, stream) in eligible.iter().copied().enumerate() {
                if stream_progressed[idx] || stream_deferred[idx] || stream_unavailable[idx] {
                    continue;
                }
                if let Err(err) =
                    repo::blacklist_stream_permanent_by_hash(id, &stream.info_hash).await
                {
                    tracing::warn!(
                        id,
                        info_hash = %stream.info_hash,
                        title = %item.title,
                        %err,
                        "download: could not blacklist an unusable stream, it may be reselected next cycle"
                    );
                }
            }
        }
    }

    if !any_success && any_deferred {
        // At least one candidate was only ever rate-limited, never actually
        // judged — requeue the whole job on the shared rate-limit ladder,
        // same as a whole-walk deferral used to, rather than recording this
        // as a real failure against the item.
        tracing::debug!(
            id,
            title = %item.title,
            candidates = streams.len(),
            attempts = attempted.len(),
            "download: every remaining candidate was rate-limited; requeueing rather than judging"
        );
        return DownloadWalkOutcome::Deferred;
    }

    if !any_success && any_unavailable {
        // Every provider that could have judged was quota-exhausted, or
        // the only remaining candidates sit on an exhausted provider.
        // Nothing was judged, so no blacklist (handled above) and no
        // short-ladder requeue: record the attempt so the regular retry
        // cycle paces the next try past the refill window.
        tracing::warn!(
            id,
            title = %item.title,
            candidates = streams.len(),
            "download: no candidate could land — a provider is quota-exhausted until refill; will retry on the regular cycle"
        );
        repo::record_attempt_event(None, repo::KIND_WALK_QUOTA_BLOCKED, Some("provider quota exhausted; retrying after refill"), Some(id), None, None, Some(walk_id)).await;
        record_download_failure(id).await;
        queue
            .notify(RivenEvent::MediaItemDownloadError {
                id,
                title: item.title.clone(),
                item_type: item.item_type,
                error: "provider quota exhausted; retrying after refill".into(),
                tmdb_id: item.tmdb_id.clone(),
                tvdb_id: notification_tvdb_id(item, hierarchy),
            })
            .await;
        return DownloadWalkOutcome::Finished;
    }

    if !any_success {
        tracing::debug!(
            id,
            title = %item.title,
            candidates = streams.len(),
            attempts = attempted.len(),
            "download: no candidate worked — none were available from any provider, or the available ones did not contain the right files"
        );
        repo::record_attempt_event(None, repo::KIND_WALK_FAILED, Some(&format!("no candidate landed candidates={} attempts={}", streams.len(), attempted.len())), Some(id), None, None, Some(walk_id)).await;
        record_download_failure(id).await;
        queue
            .notify(RivenEvent::MediaItemDownloadError {
                id,
                title: item.title.clone(),
                item_type: item.item_type,
                error: "no valid torrent found after trying cached candidates".into(),
                tmdb_id: item.tmdb_id.clone(),
                tvdb_id: notification_tvdb_id(item, hierarchy),
            })
            .await;
        return DownloadWalkOutcome::Finished;
    }

    // Season/Show persists already emit their own Success/PartialSuccess events
    // and library-state updates per profile (see persist_season/persist_show);
    // the notify+finalize below is the Movie/Episode-only completion path.
    if matches!(item.item_type, MediaItemType::Season | MediaItemType::Show) {
        return DownloadWalkOutcome::Finished;
    }

    if !profiles
        .iter()
        .all(|(name, _)| done_profiles.contains(name.as_str()))
    {
        tracing::debug!(
            id,
            title = %item.title,
            satisfied_profiles = done_profiles.len(),
            total_profiles = profiles.len(),
            "download: downloaded something, but not every quality profile is satisfied yet"
        );
        queue
            .notify(RivenEvent::MediaItemDownloadPartialSuccess { id })
            .await;
    }

    finalize_download_success(id, item, queue, start_time, None, None, hierarchy).await;
    DownloadWalkOutcome::Finished
}

/// Single-copy origin rule for the automatic walk (phase13): with
/// exactly one ranking profile active there is only ever one intended
/// copy, so a landing replaces whatever is there (e.g. a blank-profile
/// manual copy) instead of coexisting beside it. With several profiles
/// each legitimately keeps its own copy, so the walk upserts per
/// profile as before. Preferred/manual and background-automation picks
/// bypass this and always replace.
fn auto_walk_origin(active_profiles: usize) -> DownloadOrigin {
    if active_profiles == 1 {
        DownloadOrigin::AutoSingleProfile
    } else {
        DownloadOrigin::AutoMultiProfile
    }
}

fn stores_for_attempt(
    provider: &Option<String>,
    cached_files: Option<Vec<CacheCheckFile>>,
) -> Vec<CachedStoreEntry> {
    cached_files
        .map(|files| {
            vec![CachedStoreEntry {
                store: provider.clone().unwrap_or_default(),
                files,
            }]
        })
        .unwrap_or_default()
}

fn passes_bitrate_filter(
    files: &[CacheCheckFile],
    max_size_bytes: Option<u64>,
    min_size_bytes: Option<u64>,
) -> bool {
    if max_size_bytes.is_none() && min_size_bytes.is_none() {
        return true;
    }
    if files.is_empty() {
        return true;
    }
    let total: u64 = files.iter().filter_map(|f| f.size).sum();
    passes_size_bounds(total, max_size_bytes, min_size_bytes)
}

fn passes_size_bounds(size: u64, max_size_bytes: Option<u64>, min_size_bytes: Option<u64>) -> bool {
    if max_size_bytes.is_some_and(|m| size > m) {
        return false;
    }
    if min_size_bytes.is_some_and(|m| size < m) {
        return false;
    }
    true
}

async fn profile_satisfied_mid_walk(id: i64, item_type: MediaItemType, profile: &str) -> bool {
    match item_type {
        MediaItemType::Season => fetch_done_profiles(id, item_type)
            .await
            .iter()
            .any(|p| p == profile),
        MediaItemType::Show => {
            let Ok(seasons) = repo::list_seasons_excluding_specials(id).await else {
                return false;
            };
            let season_ids: Vec<i64> = seasons.iter().map(|s| s.id).collect();
            let (Ok(episodes), Ok(have)) = (
                repo::list_episodes_for_seasons(&season_ids).await,
                repo::get_episode_ids_with_profile_for_show(id, profile).await,
            ) else {
                return false;
            };
            let mut episodes = episodes.values().flatten().peekable();
            episodes.peek().is_some() && episodes.all(|ep| have.contains(&ep.id))
        }
        _ => false,
    }
}

async fn fetch_done_profiles(id: i64, item_type: MediaItemType) -> Vec<String> {
    let result = if item_type == MediaItemType::Season {
        repo::get_downloaded_profile_names_for_season(id).await
    } else {
        repo::get_downloaded_profile_names(id).await
    };
    result.unwrap_or_default()
}

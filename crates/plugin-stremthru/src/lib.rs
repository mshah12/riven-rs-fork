mod client;
mod models;
mod newznab;

use async_trait::async_trait;
use redis::AsyncCommands;
use riven_core::events::{EventType, HookResponse, ScrapeRequest};
use riven_core::http::{HttpServiceProfile, ProviderUnavailableError, RateLimitedError};
use riven_core::plugin::{Plugin, PluginContext};
use riven_core::settings::PluginSettings;
use riven_core::types::*;
use std::collections::HashMap;
use std::time::Duration;

use crate::client::{
    AddTorrentOutcome, GeneratedLink, StoreRateLimited, StoreUnavailable, add_newz, add_torrent,
    blocked_reason, blocked_until_at, check_cache, download_result_from_files, fetch_user_info,
    forget_cache_check, generate_link, now_unix_secs, rfc3339_from_unix, scrape_torznab,
    store_cooldown_remaining,
};
use crate::newznab::{is_nzb_info_hash, nzb_url_from_handle, nzb_url_redis_key, scrape_newznab};

const DEFAULT_URL: &str = "https://stremthru.13377001.xyz/";
const STORE_SCORE_TTL_SECS: u64 = 60 * 60 * 24 * 7;

const NEWZ_POLL_TIMEOUT_SECS: u64 = 1800;

pub(crate) const PROFILE: HttpServiceProfile = HttpServiceProfile::new("stremthru");

pub(crate) fn debrid_service(store: &str) -> HttpServiceProfile {
    // Per-store profile, reactive only: one store's 429 pauses only
    // itself. No proactive token bucket — the HTTP layer defers after a
    // 10s wait, so a tight bucket (tried 20/min, then 6/min on Dec 23,
    // 2026) turned pacing into self-inflicted rate-limit requeues.
    // Storm control lives in download concurrency + ranked-candidate
    // cache-check caps instead.
    HttpServiceProfile::new_owned(store.to_owned())
}

const STORE_NAMES: &[&str] = &[
    "realdebrid",
    "alldebrid",
    "debrider",
    "debridlink",
    "easydebrid",
    "offcloud",
    "pikpak",
    "premiumize",
    "torbox",
];

#[derive(Default)]
pub struct StremthruPlugin;

fn base_url(settings: &PluginSettings) -> String {
    let raw = settings.get_or("stremthruurl", DEFAULT_URL);
    if raw.ends_with('/') {
        raw
    } else {
        format!("{raw}/")
    }
}

fn get_configured_stores(settings: &PluginSettings) -> Vec<(&'static str, String)> {
    STORE_NAMES
        .iter()
        .filter_map(|name| {
            let key = format!("{name}apikey");
            settings
                .get(&key)
                .map(|api_key| (*name, api_key.to_string()))
        })
        .collect()
}

/// Newz-capable stores: the configured debrid stores plus `stremthru` itself
/// when `stremthruauth` is set (a self-hosted StremThru with NNTP +
/// Newznab indexers configured in its dashboard).
fn get_newz_stores(settings: &PluginSettings) -> Vec<(&'static str, String)> {
    let mut stores = get_configured_stores(settings);
    if let Some(auth) = settings.get("stremthruauth") {
        stores.push(("stremthru", auth.to_string()));
    }
    stores
}

fn store_score_key(store: &str) -> String {
    format!("plugin:stremthru:store-score:{store}")
}

/// Persist a provider event counter without blocking or failing the
/// download path. Fresh signals only at call sites: a cooldown skip is
/// the same incident, not a new 429/quota event.
fn record_event(provider: &str, kind: &'static str, detail: String) {
    record_event_for_item(provider, kind, detail, None);
}

/// Verify outcomes carry the media item id so the per-title attempt
/// history shows whether verification actually ran on the landed copy
/// (it previously recorded item=None, so Ebenezer's missing verify event
/// was invisible from the title timeline).
fn record_event_for_item(
    provider: &str,
    kind: &'static str,
    detail: String,
    media_item_id: Option<i64>,
) {
    if tokio::runtime::Handle::try_current().is_err() {
        return;
    }
    let provider = provider.to_owned();
    tokio::spawn(async move {
        riven_db::repo::record_provider_event(
            Some(&provider),
            kind,
            Some(&detail),
            media_item_id,
        )
        .await;
    });
}

/// True when `error` is the per-store rate-limit signal, in which case it is
/// logged here (warn when this call started the cooldown, debug when an
/// active cooldown skipped the call). A throttled store isn't an unhealthy
/// store — callers should skip the health-score penalty when this returns true.
fn handled_rate_limit(store: &str, error: &anyhow::Error) -> bool {
    let Some(limited) = error.downcast_ref::<StoreRateLimited>() else {
        return false;
    };
    if limited.fresh {
        record_event(
            store,
            riven_db::repo::KIND_RATE_LIMIT_429,
            format!("429; cooldown {}s", limited.retry_after.as_secs()),
        );
        tracing::warn!(
            store,
            cooldown_secs = limited.retry_after.as_secs(),
            "store rate limited; pausing store"
        );
    } else {
        tracing::debug!(
            store,
            remaining_secs = limited.retry_after.as_secs(),
            "store rate-limit cooldown active; skipping"
        );
    }
    true
}

/// True when `error` is the quota-exhaustion signal: the store is skipped
/// until its refill cooldown passes. Like a rate-limit it is not a health
/// failure — no score penalty — but unlike a rate-limit the caller falls
/// through to the next provider/candidate instead of requeueing the job.
fn handled_unavailable(store: &str, error: &anyhow::Error) -> bool {
    let Some(unavailable) = error.downcast_ref::<StoreUnavailable>() else {
        return false;
    };
    if unavailable.fresh {
        record_event(
            store,
            riven_db::repo::KIND_QUOTA_EXHAUSTED,
            format!(
                "quota exhausted; refill cooldown {}s",
                unavailable.retry_after.as_secs()
            ),
        );
        tracing::warn!(
            store,
            cooldown_secs = unavailable.retry_after.as_secs(),
            "store quota exhausted; skipping store until refill"
        );
    } else {
        tracing::debug!(
            store,
            remaining_secs = unavailable.retry_after.as_secs(),
            "store unavailable cooldown active; skipping"
        );
    }
    true
}

async fn get_store_scores(
    redis: &redis::aio::ConnectionManager,
    stores: &[(&str, String)],
) -> HashMap<String, i64> {
    let mut conn = redis.clone();
    let mut scores = HashMap::with_capacity(stores.len());

    for (store, _) in stores {
        let score = AsyncCommands::get::<_, Option<i64>>(&mut conn, store_score_key(store))
            .await
            .ok()
            .flatten()
            .unwrap_or_default();
        scores.insert((*store).to_string(), score);
    }

    scores
}

async fn adjust_store_score(redis: &redis::aio::ConnectionManager, store: &str, delta: i64) {
    let key = store_score_key(store);
    let mut conn = redis.clone();
    let next = redis::cmd("INCRBY")
        .arg(&key)
        .arg(delta)
        .query_async::<i64>(&mut conn)
        .await;
    if next.is_ok() {
        let _result: Result<(), _> =
            AsyncCommands::expire(&mut conn, key, STORE_SCORE_TTL_SECS as i64).await;
    }
}

#[async_trait]
impl Plugin for StremthruPlugin {
    fn name(&self) -> &'static str {
        "stremthru"
    }

    fn category(&self) -> &'static str {
        "sources"
    }

    fn subscribed_events(&self) -> &[EventType] {
        &[
            EventType::MediaItemScrapeRequested,
            EventType::MediaItemDownloadRequested,
            EventType::MediaItemDownloadCacheCheckRequested,
            EventType::MediaItemDownloadProviderListRequested,
            EventType::MediaItemStreamLinkRequested,
            EventType::DebridUserInfoRequested,
        ]
    }

    async fn validate(
        &self,
        settings: &PluginSettings,
        _http: &riven_core::http::HttpClient,
    ) -> anyhow::Result<bool> {
        Ok(!get_configured_stores(settings).is_empty())
    }

    fn settings_schema(&self) -> Vec<riven_core::plugin::SettingField> {
        use riven_core::plugin::{FieldType, SettingField};
        vec![
            SettingField::new("stremthruurl", "StremThru URL", FieldType::Url)
                .with_default(DEFAULT_URL)
                .with_placeholder(DEFAULT_URL),
            SettingField::new("scrapenabled", "Enable Torznab Scraper", FieldType::Boolean)
                .with_default("true")
                .with_description("Search for torrents through StremThru. Disable if you only want to use StremThru for downloading."),
            SettingField::new("newznabenabled", "Enable Newznab (NZB) Scraper", FieldType::Boolean)
                .with_default("false")
                .with_description("Search for NZBs through StremThru. Requires the Auth field below."),
            SettingField::new("stremthruauth", "StremThru Auth", FieldType::Password)
                .with_placeholder("username:apikey")
                .with_description("Your StremThru auth credentials. Used for both NZB searches and sending downloads to a self-hosted StremThru."),
            SettingField::new("newznabcategories", "Newznab Categories", FieldType::Text)
                .with_default("2000,5000")
                .with_description("Comma-separated Newznab category IDs (2000 = Movies, 5000 = TV)."),
            SettingField::new("checkdebridcache", "Check Debrid Cache", FieldType::Boolean)
                .with_default("true")
                .with_description("Only download torrents already in your debrid cache. Disable to try all torrents without checking first."),
            SettingField::new("realdebridapikey", "Real-Debrid API Key", FieldType::Password),
            SettingField::new("alldebridapikey", "AllDebrid API Key", FieldType::Password),
            SettingField::new("debriderapikey", "Debrider API Key", FieldType::Password),
            SettingField::new("debridlinkapikey", "DebridLink API Key", FieldType::Password),
            SettingField::new("easydebridapikey", "EasyDebrid API Key", FieldType::Password),
            SettingField::new("offcloudapikey", "OffCloud API Key", FieldType::Password),
            SettingField::new("pikpakapikey", "PikPak API Key", FieldType::Password),
            SettingField::new("premiumizeapikey", "Premiumize API Key", FieldType::Password),
            SettingField::new("torboxapikey", "TorBox API Key", FieldType::Password),
        ]
    }

    async fn on_scrape_requested(
        &self,
        req: &ScrapeRequest<'_>,
        ctx: &PluginContext,
    ) -> anyhow::Result<HookResponse> {
        let base_url = base_url(&ctx.settings);
        let torz_enabled = ctx.settings.get_or("scrapenabled", "true") != "false";
        let newz_enabled = ctx.settings.get_or("newznabenabled", "false") != "false"
            && ctx.settings.get("stremthruauth").is_some();

        if !torz_enabled && !newz_enabled {
            return Ok(HookResponse::Empty);
        }

        let mut combined = riven_core::types::ScrapeResponse::new();

        if torz_enabled {
            match scrape_torznab(&ctx.http, &base_url, req).await {
                Ok(results) => combined.extend(results),
                Err(error) => {
                    tracing::warn!(error = %error, "stremthru torznab scrape failed");
                }
            }
        }

        if newz_enabled {
            let apikey = ctx.settings.get_or("stremthruauth", "").to_string();
            let categories = ctx
                .settings
                .get_or("newznabcategories", "2000,5000")
                .to_string();
            match scrape_newznab(&ctx.http, &ctx.redis, &base_url, &apikey, &categories, req).await
            {
                Ok(results) => combined.extend(results),
                Err(error) => {
                    tracing::warn!(error = %error, "stremthru newznab scrape failed");
                }
            }
        }

        Ok(HookResponse::Scrape(combined))
    }

    async fn on_download_requested(
        &self,
        id: i64,
        info_hash: &str,
        magnet: &str,
        cached_stores: &[riven_core::types::CachedStoreEntry],
        ctx: &PluginContext,
    ) -> anyhow::Result<HookResponse> {
        // The magnet's own display name is the only release name this hook is
        // handed; without it every line below identifies the release by a bare
        // hash, which tells nobody which title failed at which store.
        let release = magnet_display_name(magnet);
        let release = release.as_deref().unwrap_or("<unknown>");
        let base_url = base_url(&ctx.settings);
        let stores = get_configured_stores(&ctx.settings);
        let score_map = get_store_scores(&ctx.redis, &stores).await;
        let mut any_network_error = false;
        let mut any_rate_limited = false;
        let mut any_unavailable = false;
        let mut any_probe_inconclusive = false;

        if is_nzb_info_hash(info_hash) {
            let newz_stores = get_newz_stores(&ctx.settings);
            let newz_scores = get_store_scores(&ctx.redis, &newz_stores).await;
            return handle_newz_download(
                id,
                info_hash,
                magnet,
                &base_url,
                &newz_stores,
                &newz_scores,
                ctx,
            )
            .await;
        }

        #[derive(Clone)]
        struct StoreAttempt<'s> {
            store: &'s str,
            api_key: &'s str,
            file_count: usize,
        }

        let mut attempts: Vec<StoreAttempt<'_>> = if !cached_stores.is_empty() {
            cached_stores
                .iter()
                .filter_map(|entry| {
                    stores
                        .iter()
                        .find(|(s, _)| s.eq_ignore_ascii_case(&entry.store))
                        .map(|(s, k)| StoreAttempt {
                            store: s,
                            api_key: k.as_str(),
                            file_count: entry.files.len(),
                        })
                })
                .collect()
        } else if ctx.settings.get_or("checkdebridcache", "true") != "false" {
            let hashes = vec![info_hash.to_lowercase()];
            let checks = futures::future::join_all(stores.iter().map(|(s, k)| async {
                let r = check_cache(&ctx.http, &ctx.redis, &base_url, s, k, &hashes).await;
                (*s, k.as_str(), r)
            }))
            .await;

            let mut v = Vec::new();
            for (store, api_key, result) in checks {
                match result {
                    Ok(results) => {
                        if let Some(r) = results.into_iter().find(|r| {
                            r.hash.eq_ignore_ascii_case(info_hash)
                                && matches!(
                                    r.status,
                                    TorrentStatus::Cached
                                        | TorrentStatus::Downloaded
                                        | TorrentStatus::Unknown
                                )
                        }) {
                            v.push(StoreAttempt {
                                store,
                                api_key,
                                file_count: r.files.len(),
                            });
                        } else {
                            tracing::debug!(
                                store,
                                info_hash,
                                release,
                                "torrent not cached in store; skipping"
                            );
                        }
                    }
                    Err(error) => {
                        if handled_rate_limit(store, &error) {
                            any_rate_limited = true;
                            continue;
                        }
                        if handled_unavailable(store, &error) {
                            any_unavailable = true;
                            continue;
                        }
                        any_network_error |= is_network_error(&error);
                        tracing::warn!(store, error = %error, "stremthru cache check failed");
                    }
                }
            }
            v
        } else {
            stores
                .iter()
                .map(|(s, k)| StoreAttempt {
                    store: s,
                    api_key: k.as_str(),
                    file_count: 0,
                })
                .collect()
        };
        attempts.sort_by(|a, b| {
            by_score(&score_map, a.store, b.store)
                .then_with(|| b.file_count.cmp(&a.file_count))
                .then_with(|| a.store.cmp(b.store))
        });

        for attempt in attempts {
            match add_torrent(
                &ctx.http,
                &ctx.redis,
                &base_url,
                attempt.store,
                attempt.api_key,
                info_hash,
            )
            .await
            {
                Ok(AddTorrentOutcome::Ready(torz)) => {
                    match probe_download_data(
                        ctx,
                        &base_url,
                        attempt.store,
                        attempt.api_key,
                        &torz.files,
                    )
                    .await
                    {
                        ProbeOutcome::Alive => {
                            record_event_for_item(
                                attempt.store,
                                riven_db::repo::KIND_VERIFY_PASSED,
                                format!("multi-offset probe passed ({info_hash})"),
                                Some(id),
                            );
                        }
                        // Unproven is not verified: fall through to the
                        // next provider instead of committing a copy no
                        // read ever touched (Ebenezer TorBox manual pick
                        // landed dead this way, Dec 29, 2026). No score
                        // penalty and no blacklist verdict — if nothing
                        // lands verified, the job defers and retries.
                        ProbeOutcome::Inconclusive => {
                            record_event_for_item(
                                attempt.store,
                                riven_db::repo::KIND_VERIFY_INCONCLUSIVE,
                                format!("multi-offset probe inconclusive ({info_hash})"),
                                Some(id),
                            );
                            tracing::warn!(
                                store = attempt.store,
                                info_hash,
                                release,
                                "probe inconclusive; not committing unverified copy, trying next provider"
                            );
                            any_probe_inconclusive = true;
                            continue;
                        }
                        ProbeOutcome::Dead => {
                            record_event_for_item(
                                attempt.store,
                                riven_db::repo::KIND_VERIFY_DEAD,
                                format!("multi-offset probe dead ({info_hash})"),
                                Some(id),
                            );
                            adjust_store_score(&ctx.redis, attempt.store, -5).await;
                            tracing::warn!(
                                store = attempt.store,
                                info_hash,
                                release,
                                "cached data dead on multi-offset probe; trying next provider"
                            );
                            continue;
                        }
                        // The store could not be probed (quota/rate-limit):
                        // no verdict on the data, no score penalty, fall
                        // through to the next provider.
                        ProbeOutcome::RateLimited => {
                            any_rate_limited = true;
                            continue;
                        }
                        ProbeOutcome::Unavailable => {
                            any_unavailable = true;
                            continue;
                        }
                    }
                    adjust_store_score(&ctx.redis, attempt.store, 5).await;
                    tracing::debug!(
                        store = attempt.store,
                        info_hash,
                        release,
                        files = torz.files.len(),
                        "torrent added"
                    );
                    let download = download_result_from_files(attempt.store, info_hash, torz.files);
                    return Ok(HookResponse::Download(Box::new(download)));
                }
                Ok(AddTorrentOutcome::Unavailable) => {
                    adjust_store_score(&ctx.redis, attempt.store, -2).await;
                    tracing::debug!(
                        store = attempt.store,
                        info_hash,
                        release,
                        "add_torrent returned unavailable"
                    );
                }
                Ok(AddTorrentOutcome::AlreadyQueued) => {
                    tracing::debug!(
                        store = attempt.store,
                        info_hash,
                        release,
                        "torrent already queued at store; treating as in progress"
                    );
                }
                Ok(AddTorrentOutcome::Rejected { reason }) => {
                    adjust_store_score(&ctx.redis, attempt.store, -1).await;
                    tracing::warn!(
                        store = attempt.store,
                        info_hash,
                        release,
                        reason,
                        "store rejected add_torrent"
                    );
                }
                Err(error) => {
                    if handled_rate_limit(attempt.store, &error) {
                        any_rate_limited = true;
                        continue;
                    }
                    if handled_unavailable(attempt.store, &error) {
                        any_unavailable = true;
                        continue;
                    }
                    adjust_store_score(&ctx.redis, attempt.store, -1).await;
                    any_network_error |= is_network_error(&error);
                    tracing::warn!(store = attempt.store, error = %error, "stremthru add_torrent failed");
                }
            }
        }

        // A store that was rate-limited never judged the release; answering
        // "unavailable" would get it blacklisted, so defer the job instead.
        if any_rate_limited {
            return Err(RateLimitedError.into());
        }
        // Quota-exhausted store(s) never judged it either, but the refill
        // window is hours away: signal unavailable so the walk falls
        // through to the next candidate without blacklisting or requeueing
        // the whole job on the short rate-limit ladder.
        if any_unavailable {
            return Err(ProviderUnavailableError.into());
        }
        if any_probe_inconclusive {
            // Every copy that could have landed was unproven, not dead:
            // defer on the rate-limit ladder rather than committing
            // unverified or blacklisting a release nobody could read.
            return Err(RateLimitedError.into());
        }
        if any_network_error {
            anyhow::bail!("network error contacting store");
        }
        // Every store that answered said no: drop their cached "available"
        // entries so the retry and later walks re-check instead of trusting them.
        let store_names: Vec<&str> = stores.iter().map(|(s, _)| *s).collect();
        forget_cache_check(&ctx.redis, &store_names, info_hash).await;
        Ok(HookResponse::DownloadStreamUnavailable)
    }

    async fn on_download_cache_check_requested(
        &self,
        hashes: &[String],
        provider: Option<&str>,
        ctx: &PluginContext,
    ) -> anyhow::Result<HookResponse> {
        let check_cache_enabled = ctx.settings.get_or("checkdebridcache", "true") != "false";
        if !check_cache_enabled {
            return Ok(HookResponse::Empty);
        }
        let hashes: Vec<String> = hashes
            .iter()
            .filter(|h| !is_nzb_info_hash(h))
            .cloned()
            .collect();
        if hashes.is_empty() {
            return Ok(HookResponse::CacheCheck(Vec::new()));
        }
        let hashes = hashes.as_slice();
        let base_url = base_url(&ctx.settings);
        let mut stores = get_configured_stores(&ctx.settings);

        if let Some(filter) = provider {
            stores.retain(|(store, _)| *store == filter);
            if stores.is_empty() {
                tracing::debug!(
                    requested_provider = filter,
                    "stremthru: requested provider not configured"
                );
                return Ok(HookResponse::CacheCheck(Vec::new()));
            }
        }

        let mut futures = Vec::new();
        for (store, api_key) in &stores {
            futures.push(check_cache(
                &ctx.http, &ctx.redis, &base_url, store, api_key, hashes,
            ));
        }

        let results = futures::future::join_all(futures).await;
        let mut all_results = Vec::new();
        let mut any_rate_limited = false;
        let mut any_unavailable = false;
        let mut any_judged = false;
        for ((store, _), result) in stores.iter().zip(results) {
            match result {
                Ok(items) => {
                    any_judged = true;
                    all_results.extend(items);
                }
                Err(error) => {
                    if handled_rate_limit(store, &error) {
                        any_rate_limited = true;
                        continue;
                    }
                    if handled_unavailable(store, &error) {
                        any_unavailable = true;
                        continue;
                    }
                    tracing::warn!(store, error = %error, "cache check failed for a store")
                }
            }
        }
        // Only defer when nobody judged: if at least one store answered,
        // its results fall through and the walk tries those providers now
        // instead of requeueing behind a throttled/exhausted store. The
        // walk's per-provider memo keeps the blocked provider out of the
        // rest of the walk, and its streams are not blacklisted.
        if !any_judged && any_rate_limited {
            return Err(RateLimitedError.into());
        }
        if !any_judged && any_unavailable {
            return Err(ProviderUnavailableError.into());
        }
        Ok(HookResponse::CacheCheck(all_results))
    }

    async fn on_download_provider_list_requested(
        &self,
        ctx: &PluginContext,
    ) -> anyhow::Result<HookResponse> {
        let stores = get_configured_stores(&ctx.settings);
        let mut providers = Vec::with_capacity(stores.len());
        for (store, _) in &stores {
            if let Some(remaining) = store_cooldown_remaining(&ctx.redis, store).await {
                tracing::debug!(
                    store,
                    remaining_secs = remaining,
                    "store rate-limit cooldown active; omitting from provider list"
                );
                continue;
            }
            providers.push(ProviderInfo {
                name: store.to_string(),
                store: store.to_string(),
            });
        }
        Ok(HookResponse::ProviderList(providers))
    }

    async fn on_stream_link_requested(
        &self,
        magnet: &str,
        _info_hash: &str,
        provider: Option<&str>,
        ctx: &PluginContext,
    ) -> anyhow::Result<HookResponse> {
        let base_url = base_url(&ctx.settings);
        let stores = get_newz_stores(&ctx.settings);
        // A store-locked link can only be redeemed at its own store.
        // Trying every store (previous behavior) sent TorBox links to
        // Real-Debrid, which rejects them HTTP 400 `wrong_parameter`,
        // and polluted store health scores. Provider pin and the
        // link's own store prefix both restrict to the owning store.
        let owner = provider.or_else(|| locked_link_store(magnet));
        let stores: Vec<(&str, String)> = match owner {
            Some(owner) => stores
                .into_iter()
                .filter(|(store, _)| store.eq_ignore_ascii_case(owner))
                .collect(),
            None => stores,
        };
        let score_map = get_store_scores(&ctx.redis, &stores).await;
        let mut ordered_stores: Vec<(&str, &str)> = stores
            .iter()
            .map(|(store, api_key)| (*store, api_key.as_str()))
            .collect();
        ordered_stores.sort_by(|(store_a, _), (store_b, _)| {
            let pinned_a = provider.is_some_and(|p| *store_a == p);
            let pinned_b = provider.is_some_and(|p| *store_b == p);
            if pinned_a != pinned_b {
                return pinned_b.cmp(&pinned_a);
            }
            by_score(&score_map, store_a, store_b).then_with(|| store_a.cmp(store_b))
        });

        let mut saw_dead = false;
        for (store, api_key) in ordered_stores {
            let result =
                generate_link(&ctx.http, &ctx.redis, &base_url, store, api_key, magnet).await;
            match result {
                Ok(GeneratedLink::Link(link)) => {
                    adjust_store_score(&ctx.redis, store, 1).await;
                    return Ok(HookResponse::StreamLink(StreamLinkResponse {
                        link,
                        provider: Some(store.to_string()),
                    }));
                }
                Ok(GeneratedLink::Dead) => {
                    adjust_store_score(&ctx.redis, store, -1).await;
                    saw_dead = true;
                }
                Err(error) => {
                    if handled_rate_limit(store, &error) || handled_unavailable(store, &error) {
                        continue;
                    }
                    adjust_store_score(&ctx.redis, store, -1).await;
                    tracing::warn!(store, error = %error, "generate link failed");
                }
            }
        }
        if saw_dead {
            return Ok(HookResponse::StreamLinkDead);
        }
        anyhow::bail!("no store could generate a stream link")
    }

    /// Read-only quota/account snapshot per configured store, for the
    /// dashboard panel. Every configured store gets an entry: a store in a
    /// fallthrough cooldown cannot be asked about its account (the send
    /// gate short-circuits before any network call), so it is reported as
    /// a stub carrying `blocked_until`/`blocked_reason` from the Redis
    /// cooldown TTL instead of being omitted — omission is exactly what
    /// made an exhausted provider invisible. Riven's own health score and
    /// the snapshot time are overlaid on every entry. No state is written.
    async fn on_debrid_user_info_requested(
        &self,
        ctx: &PluginContext,
    ) -> anyhow::Result<HookResponse> {
        let base_url = base_url(&ctx.settings);
        let stores = get_configured_stores(&ctx.settings);
        let score_map = get_store_scores(&ctx.redis, &stores).await;
        let now = now_unix_secs();
        let mut infos = Vec::with_capacity(stores.len());
        for (store, api_key) in &stores {
            let mut info = match fetch_user_info(&ctx.http, &ctx.redis, &base_url, store, api_key)
                .await
            {
                Ok(info) => info,
                Err(error) => {
                    if !handled_rate_limit(store, &error) && !handled_unavailable(store, &error) {
                        tracing::warn!(
                            store,
                            error = %error,
                            "failed to fetch debrid user info"
                        );
                    }
                    riven_core::types::DebridUserInfo {
                        store: (*store).to_string(),
                        ..Default::default()
                    }
                }
            };
            if let Some(remaining) = store_cooldown_remaining(&ctx.redis, store).await {
                let reason = blocked_reason(remaining);
                info.blocked_until = Some(blocked_until_at(now, remaining));
                info.blocked_reason = Some(reason.to_string());
                // A quota block lifts at the refill; surface that as the
                // refill time when the provider itself did not report one
                // (the account call was gated, so Premiumize/TorBox quota
                // fields are empty precisely in this state).
                if reason == "quota" && info.quota_refill_at.is_none() {
                    info.quota_refill_at = info.blocked_until.clone();
                }
            }
            info.health_score = score_map.get(*store).copied();
            info.checked_at = Some(rfc3339_from_unix(now));
            infos.push(info);
        }
        Ok(HookResponse::UserInfo(infos))
    }
}

/// Release name from a magnet's `dn=` parameter, for log fields only.
fn magnet_display_name(magnet: &str) -> Option<String> {
    url::Url::parse(magnet)
        .ok()?
        .query_pairs()
        .find(|(key, _)| key == "dn")
        .map(|(_, value)| value.into_owned())
        .filter(|value| !value.is_empty())
}

fn store_priority(store: &str) -> u8 {
    if store.eq_ignore_ascii_case("realdebrid") {
        0
    } else if store.eq_ignore_ascii_case("premiumize") {
        1
    } else if store.eq_ignore_ascii_case("torbox") {
        2
    } else {
        3
    }
}

/// Higher store health score first. Provider-agnostic ranking (Megh,
/// Dec 14, 2026): candidate quality decides, provider health breaks
/// near-ties, and provider priority (`Real-Debrid > Premiumize > TorBox`)
/// wins an exact tie on equal quality and health — never a hard preference
/// that overrides quality or health.
/// Scores are clamped so long success history cannot entrench a store.
fn by_score(score_map: &HashMap<String, i64>, a: &str, b: &str) -> std::cmp::Ordering {
    let score = |store: &str| {
        score_map
            .get(store)
            .copied()
            .unwrap_or_default()
            .clamp(-10, 10)
    };
    score(b)
        .cmp(&score(a))
        .then_with(|| store_priority(a).cmp(&store_priority(b)))
}

/// Store named by a store-locked download link
/// (`stremthru://store/<store>/...`), if any. Such a link can only be
/// redeemed at that store; sending it to another store makes e.g.
/// Real-Debrid reject it with HTTP 400 `wrong_parameter`.
fn locked_link_store(link: &str) -> Option<&str> {
    link.strip_prefix("stremthru://store/")
        .and_then(|rest| rest.split('/').next())
        .filter(|store| !store.is_empty())
}

/// Multi-offset data probe before committing a download: generate a
/// stream link for the largest files and range-read header/middle/tail.
/// A store can list a torrent cached while its data is dead (all-zero
/// or I/O-error chunks — Alien: Covenant BEN.THE.MEN on TorBox,
/// Friends S06E07). Dead only on positive dead evidence; an inconclusive
/// probe (connect/timeout after a retry, no probeable file) is neither
/// dead nor verified — the caller falls through to the next provider and
/// defers if nothing lands verified, so a blip never blacklists a good
/// release and never commits an unread copy either. Core then falls
/// through to the next candidate. A quota/rate-limit failure
/// during the probe is not dead evidence: it surfaces as
/// `RateLimited`/`Unavailable` so the caller falls through without a
/// health-score penalty or a blacklist verdict.
enum ProbeOutcome {
    /// Multi-offset reads succeeded on the largest file(s).
    Alive,
    Dead,
    RateLimited,
    Unavailable,
    /// Nothing could be read (no probeable file, or connect/timeout even
    /// after a retry): no verdict on the data. The caller must fall
    /// through / defer, never commit the copy as verified.
    Inconclusive,
}

async fn probe_download_data(
    ctx: &PluginContext,
    base_url: &str,
    store: &str,
    api_key: &str,
    files: &[crate::models::StremthruFile],
) -> ProbeOutcome {
    // Probe the largest linked files. No size floor: a small episode file
    // is still the copy being committed, and skipping it used to commit
    // it completely unverified.
    let mut videos: Vec<&crate::models::StremthruFile> = files
        .iter()
        .filter(|f| f.size > 0 && !f.link.is_empty())
        .collect();
    videos.sort_by_key(|f| std::cmp::Reverse(f.size));
    videos.truncate(3);
    if videos.is_empty() {
        tracing::warn!(store, "probe: no linked file with a size; inconclusive");
        return ProbeOutcome::Inconclusive;
    }
    let fractions: &[f64] = if videos.len() == 1 {
        &[0.0, 0.25, 0.5, 0.75]
    } else {
        &[0.0, 0.5]
    };
    for file in videos {
        let generated =
            generate_link(&ctx.http, &ctx.redis, base_url, store, api_key, &file.link).await;
        let link = match generated {
            Ok(GeneratedLink::Link(link)) => link,
            Ok(GeneratedLink::Dead) => return ProbeOutcome::Dead,
            Err(error) => {
                if handled_rate_limit(store, &error) {
                    return ProbeOutcome::RateLimited;
                }
                if handled_unavailable(store, &error) {
                    return ProbeOutcome::Unavailable;
                }
                tracing::warn!(store, error = %error, "probe link generation failed; treating as dead data");
                return ProbeOutcome::Dead;
            }
        };
        for fraction in fractions {
            let offset = (file.size as f64 * fraction) as i64;
            let request = ctx
                .http
                .raw()
                .get(&link)
                .header("Range", format!("bytes={offset}-{}", offset + 32_767))
                .timeout(Duration::from_secs(20));
            // One retry on connect/timeout: a single blip must not turn
            // into either an unverified commit (old behaviour) or a
            // deferred job when the copy is actually readable.
            let mut send_result = request.send().await;
            if matches!(&send_result, Err(e) if e.is_connect() || e.is_timeout()) {
                let retry = ctx
                    .http
                    .raw()
                    .get(&link)
                    .header("Range", format!("bytes={offset}-{}", offset + 32_767))
                    .timeout(Duration::from_secs(20));
                send_result = retry.send().await;
            }
            match send_result {
                Ok(mut response) => {
                    if response.status() == reqwest::StatusCode::TOO_MANY_REQUESTS {
                        record_event(
                            store,
                            riven_db::repo::KIND_RATE_LIMIT_429,
                            "429 on verify probe read".to_owned(),
                        );
                        tracing::warn!(
                            store,
                            offset,
                            "probe read rate-limited; no verdict on data"
                        );
                        return ProbeOutcome::RateLimited;
                    }
                    if response.status().is_client_error() || response.status().is_server_error() {
                        tracing::warn!(store, status = %response.status(), offset, "probe read rejected; dead data");
                        return ProbeOutcome::Dead;
                    }
                    match response.chunk().await {
                        Ok(Some(chunk)) if !chunk.is_empty() => {
                            if chunk.iter().all(|byte| *byte == 0) {
                                tracing::warn!(store, offset, "probe read all-zero; dead chunk");
                                return ProbeOutcome::Dead;
                            }
                        }
                        Ok(_) => {
                            tracing::warn!(store, offset, "probe read empty; dead chunk");
                            return ProbeOutcome::Dead;
                        }
                        Err(error) => {
                            tracing::warn!(store, offset, error = %error, "probe read failed; dead chunk");
                            return ProbeOutcome::Dead;
                        }
                    }
                }
                Err(error) if error.is_connect() || error.is_timeout() => {
                    tracing::warn!(store, offset, error = %error, "probe inconclusive after retry; not accepting unverified");
                    return ProbeOutcome::Inconclusive;
                }
                Err(error) => {
                    tracing::warn!(store, offset, error = %error, "probe request failed; dead data");
                    return ProbeOutcome::Dead;
                }
            }
        }
    }
    ProbeOutcome::Alive
}

/// Whether a store call failed to reach the store at all (as opposed to the
/// store answering with an error).
fn is_network_error(error: &anyhow::Error) -> bool {
    error
        .downcast_ref::<reqwest::Error>()
        .is_some_and(|e| e.is_connect() || e.is_timeout() || e.is_request())
}

async fn handle_newz_download(
    id: i64,
    info_hash: &str,
    handle: &str,
    base_url: &str,
    stores: &[(&str, String)],
    score_map: &HashMap<String, i64>,
    ctx: &PluginContext,
) -> anyhow::Result<HookResponse> {
    // The stream row's handle is the NZB URL itself and outlives any cache;
    // Redis only covers rows scraped before it was stored there.
    let nzb_url = match nzb_url_from_handle(handle).map(str::to_string) {
        Some(url) => url,
        None => {
            let mut redis = ctx.redis.clone();
            AsyncCommands::get::<_, Option<String>>(&mut redis, nzb_url_redis_key(info_hash))
                .await
                .ok()
                .flatten()
                .unwrap_or_default()
        }
    };
    if nzb_url.is_empty() {
        // No URL means no store was ever asked about this release, so there
        // is no verdict to report — answering "unavailable" here would get a
        // perfectly good release permanently blacklisted.
        tracing::warn!(
            info_hash,
            "no NZB URL left for this release; deferring instead of judging it"
        );
        return Ok(HookResponse::DownloadCandidateUndecidable);
    }

    let mut ordered: Vec<(&str, &str)> = stores
        .iter()
        .map(|(store, api_key)| (*store, api_key.as_str()))
        .collect();
    ordered.sort_by(|(a, _), (b, _)| by_score(score_map, a, b).then_with(|| a.cmp(b)));

    let poll_timeout = Duration::from_secs(NEWZ_POLL_TIMEOUT_SECS);
    let mut any_network_error = false;
    let mut any_rate_limited = false;
    let mut any_unavailable = false;
    let mut any_probe_inconclusive = false;
    for (store, api_key) in ordered {
        match add_newz(
            &ctx.http,
            &ctx.redis,
            base_url,
            store,
            api_key,
            &nzb_url,
            poll_timeout,
        )
        .await
        {
            Ok(Some(newz)) => {
                match probe_download_data(ctx, base_url, store, api_key, &newz.files).await {
                    ProbeOutcome::Alive => {
                        record_event_for_item(
                            store,
                            riven_db::repo::KIND_VERIFY_PASSED,
                            format!("multi-offset probe passed ({info_hash})"),
                            Some(id),
                        );
                    }
                    ProbeOutcome::Dead => {
                        record_event_for_item(
                            store,
                            riven_db::repo::KIND_VERIFY_DEAD,
                            format!("multi-offset probe dead ({info_hash})"),
                            Some(id),
                        );
                        adjust_store_score(&ctx.redis, store, -5).await;
                        tracing::warn!(
                            store,
                            info_hash,
                            "newz data dead on multi-offset probe; trying next provider"
                        );
                        continue;
                    }
                    ProbeOutcome::Inconclusive => {
                        record_event_for_item(
                            store,
                            riven_db::repo::KIND_VERIFY_INCONCLUSIVE,
                            format!("multi-offset probe inconclusive ({info_hash})"),
                            Some(id),
                        );
                        any_probe_inconclusive = true;
                        continue;
                    }
                    ProbeOutcome::RateLimited => {
                        any_rate_limited = true;
                        continue;
                    }
                    ProbeOutcome::Unavailable => {
                        any_unavailable = true;
                        continue;
                    }
                }
                adjust_store_score(&ctx.redis, store, 5).await;
                tracing::debug!(store, info_hash, files = newz.files.len(), "newz added");
                let download = download_result_from_files(store, info_hash, newz.files);
                return Ok(HookResponse::Download(Box::new(download)));
            }
            Ok(None) => {
                adjust_store_score(&ctx.redis, store, -2).await;
                tracing::debug!(store, info_hash, "add_newz returned unavailable");
            }
            Err(error) => {
                if handled_rate_limit(store, &error) {
                    any_rate_limited = true;
                    continue;
                }
                if handled_unavailable(store, &error) {
                    any_unavailable = true;
                    continue;
                }
                adjust_store_score(&ctx.redis, store, -1).await;
                any_network_error |= is_network_error(&error);
                tracing::warn!(store, error = %error, "stremthru add_newz failed");
            }
        }
    }

    if any_rate_limited {
        return Err(RateLimitedError.into());
    }
    if any_unavailable {
        return Err(ProviderUnavailableError.into());
    }
    if any_probe_inconclusive {
        return Err(RateLimitedError.into());
    }
    if any_network_error {
        anyhow::bail!("network error contacting newz store");
    }
    Ok(HookResponse::DownloadStreamUnavailable)
}

#[cfg(test)]
mod tests;

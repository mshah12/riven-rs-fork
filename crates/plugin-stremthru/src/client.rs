use std::sync::Arc;

use redis::AsyncCommands;

use riven_core::events::ScrapeRequest;
use riven_core::http::{HttpClient, HttpResponseData, RateLimitedError};
use riven_core::types::{
    CacheCheckFile, CacheCheckResult, DownloadFile, DownloadResult, MediaItemType, build_magnet_uri,
};

use std::time::Duration;

use crate::models::{
    StremthruCacheCheck, StremthruErrorResponse, StremthruFile, StremthruLink, StremthruNewz,
    StremthruNewzAdd, StremthruResponse, StremthruTorz, StremthruTorznabResponse, StremthruUser,
};
use crate::{PROFILE, debrid_service};

mod account;
mod downloads;
mod links;
mod torznab;

pub use account::fetch_user_info;
#[cfg(test)]
use account::{
    normalize_limit_used, parse_premiumize_account, parse_realdebrid_account, parse_torbox_account,
};
use downloads::parse_quota_interval;
pub use downloads::{
    AddTorrentOutcome, add_newz, add_torrent, check_cache, download_result_from_files,
    forget_cache_check,
};
#[cfg(test)]
use downloads::{cache_check_key, classify_add_torrent_rejection};
#[cfg(test)]
use links::describe_empty_link_response;
pub use links::{GeneratedLink, generate_link};
pub use torznab::scrape_torznab;

/// Attach StremThru's per-store routing headers (`x-stremthru-store-name` and
/// the `Bearer` authorization) to a request builder.
fn store_headers(
    request: reqwest::RequestBuilder,
    store: &str,
    api_key: &str,
) -> reqwest::RequestBuilder {
    request.header("x-stremthru-store-name", store).header(
        "x-stremthru-store-authorization",
        format!("Bearer {api_key}"),
    )
}

/// Default per-store cooldown when a 429 carries no parseable quota message.
/// Longer than the HTTP layer's 10 s service pause because store 429s here are
/// quota-style (e.g. TorBox's 60 adds/hour), not burst throttles.
const DEFAULT_STORE_COOLDOWN_SECS: u64 = 60;

fn store_cooldown_key(store: &str) -> String {
    format!("plugin:stremthru:store-cooldown:{store}")
}

/// Pause a single store after it rate-limited us: only the throttled store
/// sits out; the rest keep serving requests.
async fn set_store_cooldown(
    redis: &redis::aio::ConnectionManager,
    store: &str,
    duration: Duration,
) {
    let mut conn = redis.clone();
    let _result: Result<(), _> = AsyncCommands::set_ex(
        &mut conn,
        store_cooldown_key(store),
        1u8,
        duration.as_secs().max(1),
    )
    .await;
}

/// Remaining cooldown for a store, if one is active.
pub async fn store_cooldown_remaining(
    redis: &redis::aio::ConnectionManager,
    store: &str,
) -> Option<u64> {
    let mut conn = redis.clone();
    let ttl: i64 = redis::cmd("TTL")
        .arg(store_cooldown_key(store))
        .query_async(&mut conn)
        .await
        .ok()?;
    u64::try_from(ttl).ok().filter(|t| *t > 0)
}

/// A store-scoped request was withheld or rejected because the store is
/// rate-limiting us. Not a store failure: callers should leave the store's
/// health score alone and move on.
#[derive(Debug)]
pub struct StoreRateLimited {
    pub retry_after: Duration,
    /// True when this request triggered the cooldown (fresh 429); false when
    /// an already-active cooldown short-circuited the request before sending.
    pub fresh: bool,
}

impl std::fmt::Display for StoreRateLimited {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "store rate limited; retry in {}s",
            self.retry_after.as_secs()
        )
    }
}

impl std::error::Error for StoreRateLimited {}

/// A store is unavailable for a long window because its quota is exhausted
/// (Premiumize fair-use points: `STORE_LIMIT_EXCEEDED`). The store must be
/// skipped entirely — cache-check, add, link generation, probe — until the
/// cooldown (next daily refill) passes, and callers fall through to the
/// next provider without requeueing the whole job or judging the release.
#[derive(Debug)]
pub struct StoreUnavailable {
    pub retry_after: Duration,
    pub fresh: bool,
}

impl std::fmt::Display for StoreUnavailable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "store unavailable (quota exhausted); retry in {}s",
            self.retry_after.as_secs()
        )
    }
}

impl std::error::Error for StoreUnavailable {}

/// Cooldowns longer than this are quota exhaustion, not a burst throttle:
/// gate hits surface as [`StoreUnavailable`] so the walk falls through
/// instead of requeueing on the short rate-limit ladder.
const UNAVAILABLE_COOLDOWN_THRESHOLD_SECS: u64 = 30 * 60;

/// Seconds until the next midnight UTC — Premiumize's fair-use refill
/// (+100 points daily at 00:00 UTC). Minimum 60 s so a limit hit just
/// before midnight still pauses briefly instead of hot-looping.
fn secs_until_next_midnight_utc(now_secs: u64) -> u64 {
    let into_day = now_secs % 86_400;
    (86_400 - into_day).max(60)
}

fn store_unavailable_cooldown() -> Duration {
    Duration::from_secs(secs_until_next_midnight_utc(now_unix_secs()))
}

/// Current Unix time in whole seconds (0 if the clock is before the epoch).
pub fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or_default()
}

/// RFC 3339 (UTC, second precision) for a Unix timestamp, matching the
/// format the account parsers already emit for `premium_until`.
pub fn rfc3339_from_unix(secs: u64) -> String {
    chrono::DateTime::from_timestamp(secs.cast_signed(), 0)
        .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        .unwrap_or_default()
}

/// Exact next midnight UTC after `now_secs`, RFC 3339 — when Premiumize's
/// fair-use points refill (+100 daily at 00:00 UTC). Unlike the cooldown
/// duration this is not floored at 60 s: it is a display timestamp, and
/// "refills in 40 s" is the truthful countdown just before midnight.
pub fn next_quota_refill_at(now_secs: u64) -> String {
    rfc3339_from_unix((now_secs / 86_400 + 1) * 86_400)
}

/// When a fallthrough cooldown with `remaining_secs` left lifts, RFC 3339.
pub fn blocked_until_at(now_secs: u64, remaining_secs: u64) -> String {
    rfc3339_from_unix(now_secs.saturating_add(remaining_secs))
}

/// Why a store with `remaining_secs` of cooldown left is being skipped:
/// long windows are quota exhaustion (fall through to the next provider),
/// short ones are burst rate-limits. Same threshold `send_store` uses to
/// pick `StoreUnavailable` over `StoreRateLimited`.
pub fn blocked_reason(remaining_secs: u64) -> &'static str {
    if remaining_secs > UNAVAILABLE_COOLDOWN_THRESHOLD_SECS {
        "quota"
    } else {
        "rate_limit"
    }
}

/// Detect a quota-exhaustion rejection: Premiumize fair-use points spent
/// (`STORE_LIMIT_EXCEEDED` / "Fair use limit reached!", not a 429) or
/// TorBox daily bandwidth spent ("You have exceeded your daily bandwidth
/// limit.", a 429 on link generation — Dec 23, 2026). Either way the
/// store is unavailable until the daily refill, not for 60 seconds.
fn is_store_limit_exceeded(body: &str) -> bool {
    let error = StremthruErrorResponse::parse(body).error;
    let message = error.message.to_ascii_lowercase();
    error.code == "STORE_LIMIT_EXCEEDED"
        || message.contains("fair use limit")
        || message.contains("daily bandwidth limit")
}

/// Detect a rate-limit rejection and compute its cooldown. Matches both a
/// 429 status and the proxied `TOO_MANY_REQUESTS` error code, since StremThru
/// relays the upstream store's envelope:
/// `{"error":{"code":"TOO_MANY_REQUESTS","message":"60 per 1 hour"}}`.
fn rate_limit_cooldown(status: reqwest::StatusCode, body: &str) -> Option<Duration> {
    let error = StremthruErrorResponse::parse(body).error;
    if status != reqwest::StatusCode::TOO_MANY_REQUESTS && error.code != "TOO_MANY_REQUESTS" {
        return None;
    }
    Some(
        parse_quota_interval(&error.message)
            .unwrap_or(Duration::from_secs(DEFAULT_STORE_COOLDOWN_SECS)),
    )
}

/// Gate every store-scoped request behind the per-store rate-limit cooldown:
/// skip the call while the store is cooling down, and start a cooldown when
/// the store answers with a quota rejection. Other non-2xx responses are
/// returned for the caller to interpret. `dedupe_key` shares one in-flight
/// request between identical cacheable GETs.
async fn send_store<F>(
    http: &HttpClient,
    redis: &redis::aio::ConnectionManager,
    store: &str,
    dedupe_key: Option<String>,
    make_request: F,
) -> anyhow::Result<Arc<HttpResponseData>>
where
    F: Fn(&reqwest::Client) -> reqwest::RequestBuilder,
{
    if let Some(remaining) = store_cooldown_remaining(redis, store).await {
        if remaining > UNAVAILABLE_COOLDOWN_THRESHOLD_SECS {
            return Err(StoreUnavailable {
                retry_after: Duration::from_secs(remaining),
                fresh: false,
            }
            .into());
        }
        return Err(StoreRateLimited {
            retry_after: Duration::from_secs(remaining),
            fresh: false,
        }
        .into());
    }

    // Per-store HTTP profile: a shared "stremthru" profile meant one
    // store's 429 registered a reactive pause for every store, and the
    // HTTP layer's RateLimitedError bypassed the store-cooldown handling
    // entirely (cache-checks then read as "not cached" and releases were
    // blacklisted by nobody). Each store now pauses alone, and an HTTP
    // rate-limit deferral becomes a proper per-store cooldown.
    let response = match http
        .send_data(debrid_service(store), dedupe_key, make_request)
        .await
    {
        Ok(response) => response,
        Err(error) if error.is::<RateLimitedError>() => {
            let retry_after = Duration::from_secs(DEFAULT_STORE_COOLDOWN_SECS);
            set_store_cooldown(redis, store, retry_after).await;
            return Err(StoreRateLimited {
                retry_after,
                fresh: true,
            }
            .into());
        }
        Err(error) => return Err(error),
    };
    if !response.status().is_success() {
        let body = response.text().unwrap_or_default();
        if is_store_limit_exceeded(&body) {
            let retry_after = store_unavailable_cooldown();
            set_store_cooldown(redis, store, retry_after).await;
            return Err(StoreUnavailable {
                retry_after,
                fresh: true,
            }
            .into());
        }
        if let Some(retry_after) = rate_limit_cooldown(response.status(), &body) {
            set_store_cooldown(redis, store, retry_after).await;
            return Err(StoreRateLimited {
                retry_after,
                fresh: true,
            }
            .into());
        }
    }

    Ok(response)
}

#[cfg(test)]
mod tests;

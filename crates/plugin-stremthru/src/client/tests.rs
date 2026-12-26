use super::*;
use crate::models::{StremthruFile, StremthruTorz};

#[test]
fn download_result_prefers_file_path_and_clamps_negative_sizes() {
    let torz = StremthruTorz {
        id: "torz-1".to_string(),
        status: "downloaded".to_string(),
        files: vec![
            StremthruFile {
                name: "file.mkv".to_string(),
                path: "Season 01/file.mkv".to_string(),
                size: 1024,
                link: "https://example.test/file.mkv".to_string(),
            },
            StremthruFile {
                name: "broken.mkv".to_string(),
                path: String::new(),
                size: -1,
                link: String::new(),
            },
        ],
    };

    let result = download_result_from_files("realdebrid", "ABCDEF", torz.files);

    assert_eq!(result.provider, Some("realdebrid".to_string()));
    assert_eq!(result.plugin_name, "stremthru");
    assert_eq!(result.files[0].filename, "Season 01/file.mkv");
    assert_eq!(result.files[0].file_size, 1024);
    assert_eq!(
        result.files[0].download_url,
        Some("https://example.test/file.mkv".to_string())
    );
    assert_eq!(result.files[1].filename, "broken.mkv");
    assert_eq!(result.files[1].file_size, 0);
    assert_eq!(result.files[1].download_url, None);
}

#[test]
fn empty_link_error_describes_store_error_payloads() {
    assert_eq!(
        describe_empty_link_response(r#"{"error":{"code":"BAD_LINK","message":"No link"}}"#),
        "store returned no link data: BAD_LINK - No link"
    );
    assert_eq!(
        describe_empty_link_response("not json"),
        "store returned no link data; body=not json"
    );
}

#[test]
fn cache_check_key_includes_store_and_hash() {
    assert_eq!(
        cache_check_key("torbox", "abcdef"),
        "plugin:stremthru:cache-check:torbox:abcdef"
    );
}

#[test]
fn rate_limit_cooldown_uses_quota_refill_interval() {
    let cooldown = rate_limit_cooldown(
        reqwest::StatusCode::TOO_MANY_REQUESTS,
        r#"{"error":{"code":"TOO_MANY_REQUESTS","message":"60 per 1 hour","errors":[]}}"#,
    );
    assert_eq!(cooldown, Some(Duration::from_secs(60)));
}

#[test]
fn rate_limit_cooldown_defaults_when_quota_is_unparseable() {
    let cooldown = rate_limit_cooldown(reqwest::StatusCode::TOO_MANY_REQUESTS, "not json");
    assert_eq!(
        cooldown,
        Some(Duration::from_secs(DEFAULT_STORE_COOLDOWN_SECS))
    );
}

#[test]
fn rate_limit_cooldown_matches_proxied_error_code_on_other_statuses() {
    let cooldown = rate_limit_cooldown(
        reqwest::StatusCode::BAD_REQUEST,
        r#"{"error":{"code":"TOO_MANY_REQUESTS","message":"10 per 1 minute","errors":[]}}"#,
    );
    assert_eq!(cooldown, Some(Duration::from_secs(6)));
}

#[test]
fn rate_limit_cooldown_ignores_ordinary_rejections() {
    let cooldown = rate_limit_cooldown(
        reqwest::StatusCode::BAD_REQUEST,
        r#"{"error":{"code":"BAD_REQUEST","message":"Debrid-Link Error Code: notAddTorrent","errors":[]}}"#,
    );
    assert_eq!(cooldown, None);
}

#[test]
fn classifies_already_queued_as_in_progress() {
    let outcome = classify_add_torrent_rejection(
        reqwest::StatusCode::BAD_REQUEST,
        r#"{"error":{"code":"UNKNOWN","message":"Download already queued.","errors":[]}}"#,
    );
    assert!(matches!(outcome, AddTorrentOutcome::AlreadyQueued));
}

#[test]
fn classifies_store_error_codes_as_rejected() {
    let outcome = classify_add_torrent_rejection(
        reqwest::StatusCode::BAD_REQUEST,
        r#"{"error":{"code":"BAD_REQUEST","message":"Debrid-Link Error Code: notAddTorrent","errors":[]}}"#,
    );
    assert!(
        matches!(outcome, AddTorrentOutcome::Rejected { reason } if reason.contains("notAddTorrent"))
    );
}

#[test]
fn parses_quota_messages_into_refill_intervals() {
    assert_eq!(
        parse_quota_interval("60 per 1 hour"),
        Some(Duration::from_secs(60))
    );
    assert_eq!(
        parse_quota_interval("10 per 1 minute"),
        Some(Duration::from_secs(6))
    );
    assert_eq!(
        parse_quota_interval("2 per 1 second"),
        Some(Duration::from_secs(1))
    );
    assert_eq!(parse_quota_interval("garbage"), None);
    assert_eq!(parse_quota_interval(""), None);
    assert_eq!(parse_quota_interval("0 per 1 hour"), None);
}

#[test]
fn add_torrent_accepts_cached_status_for_torbox_instant_downloads() {
    let torz_cached = StremthruTorz {
        id: "torz-2".to_string(),
        status: "cached".to_string(),
        files: vec![StremthruFile {
            name: "movie.mkv".to_string(),
            path: String::new(),
            size: 2048,
            link: "https://cdn.torbox.app/movie.mkv".to_string(),
        }],
    };
    let result = download_result_from_files("torbox", "ABCDEF", torz_cached.files);
    assert_eq!(result.provider, Some("torbox".to_string()));
    assert_eq!(result.files[0].file_size, 2048);
    assert_eq!(
        result.files[0].download_url,
        Some("https://cdn.torbox.app/movie.mkv".to_string())
    );
}

#[test]
fn store_limit_exceeded_detects_premiumize_fair_use() {
    assert!(is_store_limit_exceeded(
        r#"{"error":{"code":"STORE_LIMIT_EXCEEDED","message":"Fair use limit reached!"}}"#
    ));
    assert!(is_store_limit_exceeded(
        r#"{"error":{"code":"UNKNOWN","message":"Fair use limit reached!"}}"#
    ));
    assert!(!is_store_limit_exceeded(
        r#"{"error":{"code":"TOO_MANY_REQUESTS","message":"60 per 1 hour"}}"#
    ));
    assert!(!is_store_limit_exceeded("not json"));
}

#[test]
fn unavailable_cooldown_runs_until_next_midnight_utc() {
    // 2026-12-23 18:00 UTC = 16:00 PST refill already passed today;
    // next refill is 6h later at midnight UTC.
    let day_start = 86_400 * 20_000;
    assert_eq!(secs_until_next_midnight_utc(day_start), 86_400);
    assert_eq!(
        secs_until_next_midnight_utc(day_start + 18 * 3600),
        6 * 3600
    );
    // Just before midnight still pauses at least a minute.
    assert_eq!(secs_until_next_midnight_utc(day_start + 86_399), 60);
}

#[test]
fn normalize_limit_used_accepts_fraction_and_percentage() {
    assert_eq!(normalize_limit_used(0.0), Some(0.0));
    assert_eq!(normalize_limit_used(0.42), Some(0.42));
    assert_eq!(normalize_limit_used(1.0), Some(1.0));
    // A provider switching to percent must not render as 4200%.
    assert_eq!(normalize_limit_used(42.0), Some(0.42));
    assert_eq!(normalize_limit_used(150.0), Some(1.0));
    assert_eq!(normalize_limit_used(-0.1), None);
    assert_eq!(normalize_limit_used(f64::NAN), None);
    assert_eq!(normalize_limit_used(f64::INFINITY), None);
}

#[test]
fn premiumize_account_parses_limit_used_and_refill() {
    // 2026-12-26T18:00:00Z; refill is the next midnight UTC.
    let now = 1_798_308_000;
    let body = serde_json::json!({
        "status": "success",
        "premium_until": 1_800_000_000,
        "limit_used": 0.973
    });
    let extra = parse_premiumize_account(&body, now);
    assert_eq!(extra.limit_used, Some(0.973));
    assert_eq!(
        extra.quota_refill_at.as_deref(),
        Some("2026-12-27T00:00:00Z")
    );
    assert_eq!(
        extra.premium_until.as_deref(),
        Some(rfc3339_from_unix(1_800_000_000).as_str())
    );

    // Missing/zero fields degrade to None, refill still known.
    let extra = parse_premiumize_account(&serde_json::json!({}), now);
    assert_eq!(extra.limit_used, None);
    assert_eq!(extra.premium_until, None);
    assert!(extra.quota_refill_at.is_some());
}

#[test]
fn torbox_account_cooldown_doubles_as_refill() {
    let body = serde_json::json!({
        "data": {
            "premium_expires_at": "2027-01-15T00:00:00Z",
            "cooldown_until": "2026-12-27T00:00:00Z",
            "total_downloaded": 123_456
        }
    });
    let extra = parse_torbox_account(&body);
    assert_eq!(
        extra.cooldown_until.as_deref(),
        Some("2026-12-27T00:00:00Z")
    );
    assert_eq!(extra.quota_refill_at, extra.cooldown_until);
    assert_eq!(extra.total_downloaded_bytes, Some(123_456));
    assert_eq!(extra.limit_used, None);

    let extra = parse_torbox_account(&serde_json::json!({"data": {"cooldown_until": null}}));
    assert_eq!(extra.cooldown_until, None);
    assert_eq!(extra.quota_refill_at, None);
}

#[test]
fn realdebrid_account_parses_premium_health_fields() {
    let body = serde_json::json!({
        "username": "someone",
        "expiration": "2027-06-01T00:00:00Z",
        "points": 250
    });
    let extra = parse_realdebrid_account(&body);
    assert_eq!(extra.username.as_deref(), Some("someone"));
    assert_eq!(extra.premium_until.as_deref(), Some("2027-06-01T00:00:00Z"));
    assert_eq!(extra.points, Some(250));
    assert_eq!(extra.limit_used, None);
    assert_eq!(extra.quota_refill_at, None);
}

#[test]
fn blocked_reason_splits_quota_from_rate_limit_at_threshold() {
    assert_eq!(blocked_reason(60), "rate_limit");
    assert_eq!(
        blocked_reason(UNAVAILABLE_COOLDOWN_THRESHOLD_SECS),
        "rate_limit"
    );
    assert_eq!(
        blocked_reason(UNAVAILABLE_COOLDOWN_THRESHOLD_SECS + 1),
        "quota"
    );
    // A until-midnight quota block is hours long.
    assert_eq!(blocked_reason(6 * 3600), "quota");
}

#[test]
fn quota_refill_and_blocked_until_are_exact_timestamps() {
    let day_start = 86_400 * 20_000;
    // Exactly midnight: refill is the *next* midnight, a full day out.
    assert_eq!(
        next_quota_refill_at(day_start),
        rfc3339_from_unix(day_start + 86_400)
    );
    assert_eq!(
        next_quota_refill_at(day_start + 18 * 3600),
        rfc3339_from_unix(day_start + 86_400)
    );
    // Just before midnight the countdown is seconds, not floored to 60.
    assert_eq!(
        next_quota_refill_at(day_start + 86_399),
        rfc3339_from_unix(day_start + 86_400)
    );
    assert_eq!(
        blocked_until_at(day_start, 3600),
        rfc3339_from_unix(day_start + 3600)
    );
}

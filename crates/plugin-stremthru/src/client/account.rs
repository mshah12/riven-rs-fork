use super::*;

/// Account + quota snapshot for one store. Read-only: a StremThru
/// `v0/store/user` lookup plus, for stores that expose one, a direct
/// account-info call made server-side with the stored key. The key never
/// leaves this process — only the parsed fields below are returned.
///
/// If the store is in a fallthrough cooldown, `send_store` short-circuits
/// before any network call and this returns the cooldown error; the caller
/// turns that into a blocked stub entry for the panel.
pub async fn fetch_user_info(
    http: &HttpClient,
    redis: &redis::aio::ConnectionManager,
    base_url: &str,
    store: &str,
    api_key: &str,
) -> anyhow::Result<riven_core::types::DebridUserInfo> {
    let url = format!("{base_url}v0/store/user");
    let response = send_store(
        http,
        redis,
        store,
        Some(format!("{store}:{url}")),
        |client| store_headers(client.get(&url), store, api_key),
    )
    .await?;
    if !response.status().is_success() {
        anyhow::bail!(
            "store user request rejected: HTTP {} - {}",
            response.status(),
            response.text().unwrap_or_default()
        );
    }
    let resp: StremthruResponse<StremthruUser> = response.json()?;
    let user = resp
        .data
        .ok_or_else(|| anyhow::anyhow!("store returned no user data"))?;

    // Deliberately no error detail in the log: some account endpoints take
    // the key as a query parameter (Premiumize), and a reqwest error's
    // Display includes the full URL — logging it would print the key.
    let extra = fetch_debrid_extra(http, store, api_key)
        .await
        .inspect_err(|_| {
            tracing::debug!(store, "could not fetch debrid extra info");
        })
        .ok()
        .unwrap_or_default();

    Ok(riven_core::types::DebridUserInfo {
        store: store.to_string(),
        email: user.email,
        username: extra.username,
        subscription_status: user.subscription_status,
        premium_until: extra.premium_until,
        cooldown_until: extra.cooldown_until,
        total_downloaded_bytes: extra.total_downloaded_bytes,
        points: extra.points,
        limit_used: extra.limit_used,
        quota_refill_at: extra.quota_refill_at,
        // Filled in by the caller from riven's own cooldown/score state.
        blocked_until: None,
        blocked_reason: None,
        health_score: None,
        checked_at: None,
        budget_state: None,
        estimated_remaining_gb: None,
        background_allowed: None,
    })
}

#[derive(Default)]
pub(super) struct DebridExtra {
    pub(super) premium_until: Option<String>,
    pub(super) cooldown_until: Option<String>,
    pub(super) total_downloaded_bytes: Option<i64>,
    pub(super) username: Option<String>,
    pub(super) points: Option<i64>,
    pub(super) limit_used: Option<f64>,
    pub(super) quota_refill_at: Option<String>,
}

/// Normalize a provider-reported fair-use usage to a `0.0..=1.0` fraction.
/// Premiumize reports `limit_used` as a fraction, but tolerate a percentage
/// (`42` meaning 42%) so a provider-side format change degrades to a sane
/// panel instead of a 4200% bar. Non-finite / negative values are dropped.
pub(super) fn normalize_limit_used(value: f64) -> Option<f64> {
    if !value.is_finite() || value < 0.0 {
        return None;
    }
    let fraction = if value > 1.0 { value / 100.0 } else { value };
    Some(fraction.min(1.0))
}

/// Premiumize `GET /api/account/info`: `premium_until` is a Unix timestamp,
/// `limit_used` the fair-use fraction consumed. Points refill +100 at
/// midnight UTC, so the refill countdown always targets next midnight UTC.
pub(super) fn parse_premiumize_account(body: &serde_json::Value, now_secs: u64) -> DebridExtra {
    DebridExtra {
        premium_until: body["premium_until"]
            .as_i64()
            .filter(|ts| *ts > 0)
            .map(|ts| rfc3339_from_unix(ts.cast_unsigned())),
        limit_used: body["limit_used"].as_f64().and_then(normalize_limit_used),
        quota_refill_at: Some(next_quota_refill_at(now_secs)),
        ..Default::default()
    }
}

/// TorBox `GET /v1/api/user/me`: `cooldown_until` is both the cooldown end
/// and the moment the daily bandwidth quota is usable again, so it doubles
/// as the refill time. Null when not cooling down.
pub(super) fn parse_torbox_account(body: &serde_json::Value) -> DebridExtra {
    let data = &body["data"];
    let cooldown_until = data["cooldown_until"].as_str().map(str::to_owned);
    DebridExtra {
        premium_until: data["premium_expires_at"].as_str().map(str::to_owned),
        quota_refill_at: cooldown_until.clone(),
        cooldown_until,
        total_downloaded_bytes: data["total_downloaded"].as_i64(),
        ..Default::default()
    }
}

/// Real-Debrid `GET /rest/1.0/user`: no quota/cooldown concept — health is
/// premium state plus riven's own score/cooldown overlay from the caller.
pub(super) fn parse_realdebrid_account(body: &serde_json::Value) -> DebridExtra {
    DebridExtra {
        premium_until: body["expiration"].as_str().map(str::to_owned),
        username: body["username"].as_str().map(str::to_owned),
        points: body["points"].as_i64(),
        ..Default::default()
    }
}

async fn fetch_debrid_extra(
    http: &HttpClient,
    store: &str,
    api_key: &str,
) -> anyhow::Result<DebridExtra> {
    if store == "torbox" {
        let body: serde_json::Value = http
            .get_json(
                debrid_service(store),
                format!("{store}:https://api.torbox.app/v1/api/user/me"),
                |client| {
                    client
                        .get("https://api.torbox.app/v1/api/user/me")
                        .header("Authorization", format!("Bearer {api_key}"))
                },
            )
            .await?;
        return Ok(parse_torbox_account(&body));
    }

    if store == "realdebrid" {
        let body: serde_json::Value = http
            .get_json(
                debrid_service(store),
                format!("{store}:https://api.real-debrid.com/rest/1.0/user"),
                |client| {
                    client
                        .get("https://api.real-debrid.com/rest/1.0/user")
                        .header("Authorization", format!("Bearer {api_key}"))
                },
            )
            .await?;
        return Ok(parse_realdebrid_account(&body));
    }

    if store == "premiumize" {
        // The key rides in the query string (Premiumize's API has no header
        // auth), so the dedupe key must be the bare endpoint — never the
        // full URL — or the key would sit in the in-flight request map.
        let url = format!("https://www.premiumize.me/api/account/info?apikey={api_key}");
        let body: serde_json::Value = http
            .get_json(
                debrid_service(store),
                format!("{store}:https://www.premiumize.me/api/account/info"),
                |client| client.get(&url),
            )
            .await?;
        return Ok(parse_premiumize_account(&body, now_unix_secs()));
    }

    let (url, bearer, pointer, is_unix): (String, Option<String>, &str, bool) = match store {
        "alldebrid" => (
            "https://api.alldebrid.com/v4/user".into(),
            Some(format!("Bearer {api_key}")),
            "/data/user/premiumUntil",
            true,
        ),
        "debridlink" => (
            "https://debrid-link.com/api/v2/account/infos".into(),
            Some(format!("Bearer {api_key}")),
            "/value/accountExpirationDate",
            true,
        ),
        _ => return Ok(DebridExtra::default()),
    };

    let body: serde_json::Value = http
        .get_json(debrid_service(store), format!("{store}:{url}"), |client| {
            let request = client.get(&url);
            if let Some(token) = bearer.clone() {
                request.header("Authorization", token)
            } else {
                request
            }
        })
        .await?;

    let premium_until = body.pointer(pointer).and_then(|v| {
        if is_unix {
            v.as_i64()
                .and_then(|ts| chrono::DateTime::from_timestamp(ts, 0))
                .map(|dt| dt.format("%Y-%m-%dT%H:%M:%SZ").to_string())
        } else {
            v.as_str().map(str::to_owned)
        }
    });

    Ok(DebridExtra {
        premium_until,
        ..Default::default()
    })
}

use serde::{Deserialize, Serialize};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProviderInfo {
    pub name: String,
    pub store: String,
}

/// Read-only snapshot of one debrid store's account + quota state, for the
/// dashboard's provider quota panel. Never carries credentials: the plugin
/// that fills this in uses the stored API key server-side only and returns
/// just the fields below.
///
/// Every field past `store` is optional because a store that is currently
/// blocked (quota exhausted / rate-limited) cannot be asked about its
/// account at all — it still gets an entry, with `blocked_until` set and the
/// account fields empty, instead of vanishing from the panel exactly when
/// the user most wants to see it.
#[derive(Debug, Clone, Default, Serialize, Deserialize, async_graphql::SimpleObject)]
pub struct DebridUserInfo {
    pub store: String,
    pub email: Option<String>,
    pub username: Option<String>,
    pub subscription_status: Option<String>,
    pub premium_until: Option<String>,
    /// Provider-reported cooldown end (TorBox `cooldown_until`), RFC 3339.
    pub cooldown_until: Option<String>,
    pub total_downloaded_bytes: Option<i64>,
    pub points: Option<i64>,
    /// Fair-use quota consumed, as a fraction in `0.0..=1.0`
    /// (Premiumize `limit_used`). `None` for stores that do not report one.
    pub limit_used: Option<f64>,
    /// When the quota next refills, RFC 3339: next midnight UTC for
    /// Premiumize's daily fair-use points; the cooldown end for TorBox.
    pub quota_refill_at: Option<String>,
    /// When riven's own fallthrough cooldown for this store lifts, RFC 3339.
    /// Set while the store is being skipped (quota exhausted or
    /// rate-limited); `None` when the store is in normal rotation.
    pub blocked_until: Option<String>,
    /// Why the store is blocked: `"quota"` (long refill window, downloads
    /// fall through to the next provider) or `"rate_limit"` (short pause).
    pub blocked_reason: Option<String>,
    /// riven's rolling health score for the store (successes minus
    /// failures, decaying over a week). Higher is healthier.
    pub health_score: Option<i64>,
    /// When this snapshot was taken, RFC 3339, so countdowns can be aged.
    pub checked_at: Option<String>,
    /// Quota budgeter state: open | background-deferred | reserve-only | blocked | unknown.
    pub budget_state: Option<String>,
    /// Estimated fair-use GB remaining (estimate, ~100 GB per full bar).
    pub estimated_remaining_gb: Option<f64>,
    /// Whether background jobs (migration/upgrade/link-rot) may spend quota now.
    pub background_allowed: Option<bool>,
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn quota_snapshot_serializes_without_credentials() {
        let info = DebridUserInfo {
            store: "premiumize".to_string(),
            limit_used: Some(0.42),
            quota_refill_at: Some("2026-12-27T00:00:00Z".to_string()),
            blocked_until: Some("2026-12-27T00:00:00Z".to_string()),
            blocked_reason: Some("quota".to_string()),
            health_score: Some(3),
            checked_at: Some("2026-12-26T18:00:00Z".to_string()),
            ..Default::default()
        };
        let json = serde_json::to_value(&info).expect("serializes");
        assert_eq!(json["limit_used"], 0.42);
        assert_eq!(json["blocked_reason"], "quota");
        assert_eq!(json["health_score"], 3);
        // The panel is read-only and must never become a credential leak.
        let text = json.to_string().to_ascii_lowercase();
        assert!(!text.contains("apikey"), "{text}");
        assert!(!text.contains("api_key"), "{text}");
        assert!(!text.contains("authorization"), "{text}");
    }

    #[test]
    fn blocked_stub_defaults_account_fields_to_none() {
        let info = DebridUserInfo {
            store: "torbox".to_string(),
            blocked_until: Some("2026-12-27T00:00:00Z".to_string()),
            ..Default::default()
        };
        assert!(info.email.is_none());
        assert!(info.subscription_status.is_none());
        assert!(info.limit_used.is_none());
    }
}

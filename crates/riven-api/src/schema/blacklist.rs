//! Blacklist audit API: list why streams are excluded for an item and
//! unblacklist one. The frontend badges a discovered candidate by joining
//! `blacklistedStreams(itemId)` on `infoHash` — discovery itself is
//! title-based and has no item to badge against.

use async_graphql::*;
use riven_db::repo;

use crate::schema::auth::{Capability, require};

#[derive(SimpleObject)]
pub struct BlacklistedStream {
    pub media_item_id: i64,
    pub stream_id: i64,
    pub info_hash: String,
    pub title: Option<String>,
    /// dead-data | quota-era | wrong-sequel | ai-upscale | manual | unknown
    pub reason: String,
    pub provider: Option<String>,
    pub permanent: bool,
    /// RFC 3339.
    pub created_at: String,
    /// RFC 3339; null = permanent.
    pub expires_at: Option<String>,
    /// False once expired: audit history only, stream is eligible again.
    pub active: bool,
}

impl From<repo::BlacklistedStream> for BlacklistedStream {
    fn from(entry: repo::BlacklistedStream) -> Self {
        Self {
            media_item_id: entry.media_item_id,
            stream_id: entry.stream_id,
            info_hash: entry.info_hash,
            title: entry.title,
            reason: entry.reason.as_str().to_owned(),
            provider: entry.provider,
            permanent: entry.permanent,
            created_at: entry.created_at.to_rfc3339(),
            expires_at: entry.expires_at.map(|t| t.to_rfc3339()),
            active: entry.active,
        }
    }
}

/// Human-readable rejection for a manual pick of a blacklisted stream.
/// A manual pick must never fail silently (Dec 24, 2026: quota-era
/// blacklists silently rejected every 4K pick for a title).
pub fn manual_pick_rejection(entry: &repo::BlacklistedStream) -> String {
    let expiry = match entry.expires_at {
        Some(expires_at) => format!("expires {}", expires_at.to_rfc3339()),
        None => "permanent".to_owned(),
    };
    let provider = entry
        .provider
        .as_deref()
        .map(|p| format!(" on {p}"))
        .unwrap_or_default();
    format!(
        "selected stream is blacklisted for this item: reason={}{} since {} ({expiry}); \
         unblacklist it or retry with force=true to override",
        entry.reason.as_str(),
        provider,
        entry.created_at.to_rfc3339(),
    )
}

#[derive(Default)]
pub struct BlacklistQuery;

#[Object]
impl BlacklistQuery {
    /// All blacklist rows for an item (active and expired), newest first.
    async fn blacklisted_streams(&self, item_id: i64) -> Result<Vec<BlacklistedStream>> {
        Ok(repo::list_blacklisted_streams(item_id)
            .await?
            .into_iter()
            .map(BlacklistedStream::from)
            .collect())
    }
}

#[derive(Default)]
pub struct BlacklistMutations;

#[Object]
impl BlacklistMutations {
    /// Remove one blacklist row; the stream is eligible again immediately.
    async fn unblacklist_stream(
        &self,
        ctx: &Context<'_>,
        item_id: i64,
        stream_id: i64,
    ) -> Result<bool> {
        require(ctx, Capability::ScrapeItems)?;
        Ok(repo::unblacklist_stream(item_id, stream_id).await?)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;
    use riven_core::blacklist::BlacklistReason;

    fn entry(
        reason: BlacklistReason,
        expires_at: Option<chrono::DateTime<Utc>>,
    ) -> repo::BlacklistedStream {
        repo::BlacklistedStream {
            media_item_id: 1,
            stream_id: 2,
            info_hash: "abc".into(),
            title: None,
            reason,
            provider: Some("premiumize".into()),
            permanent: reason.is_permanent(),
            created_at: Utc::now(),
            expires_at,
            active: true,
        }
    }

    #[test]
    fn rejection_names_reason_provider_and_expiry() {
        let msg = manual_pick_rejection(&entry(
            BlacklistReason::QuotaEra,
            Some(Utc::now() + chrono::Duration::hours(3)),
        ));
        assert!(msg.contains("reason=quota-era"), "{msg}");
        assert!(msg.contains("premiumize"), "{msg}");
        assert!(msg.contains("expires"), "{msg}");
        assert!(msg.contains("force=true"), "{msg}");
    }

    #[test]
    fn rejection_names_permanent() {
        let msg = manual_pick_rejection(&entry(BlacklistReason::WrongSequel, None));
        assert!(msg.contains("reason=wrong-sequel"), "{msg}");
        assert!(msg.contains("permanent"), "{msg}");
    }
}

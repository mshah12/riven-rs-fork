//! Why a stream is blacklisted for an item, and how long that lasts.
//!
//! Before this, a blacklist row was just `(item, stream, permanent)`: no
//! reason, no timestamp, no expiry. A stream blacklisted because a provider
//! was quota-exhausted / rate-limited (the Dec 2026 storms) was
//! indistinguishable from a confirmed-dead release and stayed excluded
//! forever — manual picks then failed silently. Reasons now carry a TTL:
//! quota-era entries auto-expire, confirmed-bad releases stay permanent.

use chrono::{DateTime, Duration, Utc};
use serde::{Deserialize, Serialize};

/// TTL for a blacklist entry recorded while a provider was quota-exhausted
/// or rate-limiting. Providers refill at midnight UTC, so a day is enough
/// for the entry to stop mattering; it must never become permanent.
pub const QUOTA_ERA_TTL_HOURS: i64 = 24;
/// TTL for entries whose reason is unknown, including the pre-audit rows
/// backfilled by migration 042 (many are quota-era poison). Long enough to
/// not resurrect a storm all at once, short enough to self-heal; a truly
/// dead release is re-judged by the download guards and re-blacklisted
/// with a real reason.
pub const UNKNOWN_TTL_DAYS: i64 = 7;

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "kebab-case")]
pub enum BlacklistReason {
    /// Confirmed broken data: dead link, missing/unplayable files,
    /// failed verify-before-commit.
    DeadData,
    /// Recorded while a provider was quota-exhausted or rate-limiting;
    /// the stream itself was never actually judged.
    QuotaEra,
    /// Release contains a different sequel/part than the item.
    WrongSequel,
    /// AI-upscaled / HFR release, banned by the quality profile.
    AiUpscale,
    /// Explicitly rejected by the user (e.g. blacklistFilesystemEntry).
    Manual,
    /// Pre-audit row or unclassified failure.
    Unknown,
}

impl BlacklistReason {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::DeadData => "dead-data",
            Self::QuotaEra => "quota-era",
            Self::WrongSequel => "wrong-sequel",
            Self::AiUpscale => "ai-upscale",
            Self::Manual => "manual",
            Self::Unknown => "unknown",
        }
    }

    /// Unknown strings degrade to `Unknown` (and therefore expire) rather
    /// than erroring: a future/typo'd reason must not wedge downloads.
    pub fn parse(s: &str) -> Self {
        match s {
            "dead-data" => Self::DeadData,
            "quota-era" => Self::QuotaEra,
            "wrong-sequel" => Self::WrongSequel,
            "ai-upscale" => Self::AiUpscale,
            "manual" => Self::Manual,
            _ => Self::Unknown,
        }
    }

    /// How long an entry with this reason excludes the stream.
    /// `None` = permanent (until manually unblacklisted).
    pub fn ttl(self) -> Option<Duration> {
        match self {
            Self::QuotaEra => Some(Duration::hours(QUOTA_ERA_TTL_HOURS)),
            Self::Unknown => Some(Duration::days(UNKNOWN_TTL_DAYS)),
            Self::DeadData | Self::WrongSequel | Self::AiUpscale | Self::Manual => None,
        }
    }

    pub fn expires_at(self, created_at: DateTime<Utc>) -> Option<DateTime<Utc>> {
        self.ttl().map(|ttl| created_at + ttl)
    }

    pub fn is_permanent(self) -> bool {
        self.ttl().is_none()
    }
}

/// Whether a blacklist row still excludes its stream at `now`.
/// Expiry wins over the legacy `permanent` flag: backfilled unknown rows
/// keep `permanent = true` but must still lapse.
pub fn is_active(expires_at: Option<DateTime<Utc>>, now: DateTime<Utc>) -> bool {
    expires_at.is_none_or(|expiry| expiry > now)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reason_strings_round_trip() {
        for reason in [
            BlacklistReason::DeadData,
            BlacklistReason::QuotaEra,
            BlacklistReason::WrongSequel,
            BlacklistReason::AiUpscale,
            BlacklistReason::Manual,
            BlacklistReason::Unknown,
        ] {
            assert_eq!(BlacklistReason::parse(reason.as_str()), reason);
        }
        assert_eq!(BlacklistReason::parse("bogus"), BlacklistReason::Unknown);
    }

    #[test]
    fn quota_and_unknown_expire_confirmed_bad_is_permanent() {
        let now = Utc::now();
        assert_eq!(
            BlacklistReason::QuotaEra.expires_at(now),
            Some(now + Duration::hours(24))
        );
        assert_eq!(
            BlacklistReason::Unknown.expires_at(now),
            Some(now + Duration::days(7))
        );
        for reason in [
            BlacklistReason::DeadData,
            BlacklistReason::WrongSequel,
            BlacklistReason::AiUpscale,
            BlacklistReason::Manual,
        ] {
            assert!(reason.is_permanent(), "{reason:?}");
            assert_eq!(reason.expires_at(now), None);
        }
    }

    #[test]
    fn expiry_wins_and_boundary_is_inactive() {
        let now = Utc::now();
        assert!(is_active(None, now));
        assert!(is_active(Some(now + Duration::seconds(1)), now));
        assert!(!is_active(Some(now), now));
        assert!(!is_active(Some(now - Duration::days(1)), now));
    }
}

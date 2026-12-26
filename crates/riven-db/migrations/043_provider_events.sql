-- Persisted provider/link-health events (phase 4).
--
-- Phase 3 provider metrics were derived from entries/blacklist only: no
-- live 429/quota/verify counters existed, and link-rot run outcomes lived
-- only in the external canary's log/state files. This table is the single
-- persisted event log the dashboard counters read.
--
-- Kinds: rate_limit_429, quota_exhausted, dead_data, verify_dead,
-- verify_passed, link_health_run, link_health_repaired,
-- link_health_deferred. The external link-rot backend inserts the
-- link_health_* rows directly (one run row per run, one row per
-- repaired/deferred title); riven itself records the rest.
-- detail is a short human summary, never a URL or credential.
CREATE TABLE IF NOT EXISTS provider_events (
    id BIGSERIAL PRIMARY KEY,
    provider TEXT,
    kind TEXT NOT NULL,
    detail TEXT,
    media_item_id BIGINT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_provider_events_kind_created
    ON provider_events (kind, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_provider_events_provider_kind
    ON provider_events (provider, kind, created_at DESC);

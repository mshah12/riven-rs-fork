-- Blacklist audit: reason / provider / timestamp / expiry.
--
-- Rows recorded before this migration have no known reason. Many are
-- quota-era poison (streams blacklisted while a provider was
-- quota-exhausted or rate-limiting, never actually judged), so they are
-- backfilled as reason='unknown' expiring 7 days after this migration
-- runs. A genuinely dead release resurfaces once, is re-judged by the
-- download guards, and is re-blacklisted with a real (permanent) reason.
-- Expiry wins over the legacy `permanent` flag in every reader.
ALTER TABLE media_item_blacklisted_streams
    ADD COLUMN IF NOT EXISTS reason TEXT NOT NULL DEFAULT 'unknown',
    ADD COLUMN IF NOT EXISTS provider TEXT,
    ADD COLUMN IF NOT EXISTS created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    ADD COLUMN IF NOT EXISTS expires_at TIMESTAMPTZ;

UPDATE media_item_blacklisted_streams
SET expires_at = now() + INTERVAL '7 days'
WHERE reason = 'unknown' AND expires_at IS NULL;

CREATE INDEX IF NOT EXISTS idx_blacklisted_streams_expiry
    ON media_item_blacklisted_streams (expires_at)
    WHERE expires_at IS NOT NULL;

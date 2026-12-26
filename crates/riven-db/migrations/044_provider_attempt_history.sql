-- Phase 5: per-title provider attempt history on provider_events.
ALTER TABLE provider_events
    ADD COLUMN IF NOT EXISTS info_hash TEXT,
    ADD COLUMN IF NOT EXISTS walk_id UUID,
    ADD COLUMN IF NOT EXISTS profile TEXT;
CREATE INDEX IF NOT EXISTS idx_provider_events_item_created
    ON provider_events (media_item_id, created_at DESC) WHERE media_item_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_provider_events_hash_created
    ON provider_events (info_hash, created_at DESC) WHERE info_hash IS NOT NULL;

# Megh's riven-rs fork — patch backup

Private backup of local changes on top of upstream
`olivertgwalton/riven-rs` commit
`8783087abed1033a29f8e96aed7f52a7fa682753` (Oct 17, 2026).
Upstream HEAD was still that commit when checked Dec 26, 2026.
Live image: `riven-rs-next:patched-32mib-partial-rdfix-rd-ptfix-zilean-sequelguard-fallthrough`
(`pull_policy: never`, auto-upgrades off).

## Local patches (21 files modified, +1,305/−81, plus new Zilean crate)

- **VFS / cache**: 32 MiB chunks, 1 GiB cushion, streaming partial-data
  probe replies, gated head/tail prefetch.
- **Provider ranking**: provider-agnostic ranking, Real-Debrid wins exact
  quality ties, store-locked StremThru links redeemed only by owning store.
- **Verify-before-commit**: multi-offset reads (header/25/50/75%) before
  committing a candidate; fall through to next provider/candidate on
  dead data instead of committing a rotten copy.
- **Parser**: Part.2 / sequel-marker parsing fix; wrong-sequel guard at
  download/commit rejecting inner pack files whose sequel marker or year
  conflicts with the requested item.
- **Zilean plugin** (`crates/plugin-zilean/`): third scrape source via
  Zilean torznab API, registered in `riven-plugins`.
- **Provider fallthrough / quota handling** (Dec 23, 2026): Premiumize
  fair-use (`STORE_LIMIT_EXCEEDED`) and TorBox daily-bandwidth limits are
  classified as provider-unavailable until midnight-UTC refill — skipped
  for cache-check/add/link/probe, no blacklist, no health penalty, no
  whole-download requeue. Any provider 429 falls through to the next
  provider/candidate; requeue only when all providers are blocked, with
  jittered backoff. Per-store HTTP profiles/cooldowns, partial cache-check
  results, negative cache-check caching, blocked-provider memoization,
  concurrency caps (download 2, scrape 8) to prevent rate-limit storms.
- **Dockerfile / Cargo**: build adjustments for the above.

## Secrets

No API keys, tokens, passwords, or env values are in this repo. Provider
keys live only in the deployment's database/settings and locked env
files. `.env*` (except `.env.example`), `target/`, and `*.bak-*` are
gitignored.

## Restore

Clone, check out this branch, build the Docker image from `Dockerfile`,
deploy with `pull_policy: never` so upstream never overwrites the fork.
Binary favicon/avatar assets under `frontend/static/` are upstream files
and were not included in the initial snapshot push (connector is
UTF-8-only); restore them from upstream commit `8783087` if needed.

## Phase 1 (Dec 26, 2026)
- Blacklist TTL/reason/audit: reason/provider/created/expires, quota-era 24h,
  unknown backfill expires 7d, dead/wrong-sequel/AI/manual permanent;
  `blacklistedStreams` query + `unblacklistStream` mutation.
- Manual pick rejection returns blacklist reason/expiry; `force=true` overrides.
- Provider quota panel/API: Premiumize limit_used + midnight-UTC refill,
  TorBox cooldown, RD health, blocked-until/reason; blocked stores stay visible.
- Link-rot repair candidates 2->6 with release-group/hash diversity
  (external automation script, not in this repo).

## Phase 2 (Dec 26, 2026)
- Quota budgeter: background defers at 85% fair-use, automatic at 92%,
  manual/playback reserve tail; dashboard budget state + estimated GB
  remaining; external upgrade/link-rot scripts defer in reserve.
- Season-pack-first candidate ordering at equal resolution + staggered
  bulk fan-out admission (seasons 2/20s, episodes 4/30s).
- Unified identity/quality gate: AI-upscale/HFR ban, English-audio,
  episode identity at candidate level; sequel inner-file guard at persist.
- Blacklist audit UI: pre-pick badge with season/episode target resolution,
  Unblacklist and Force Download buttons in manual scrape.

## Phase 4 (Dec 26, 2026)
- Persisted provider events (migration 043 `provider_events`): fresh
  429 / quota-exhausted signals, verify-before-commit pass/dead,
  dead-data blacklists recorded by riven; external link-rot backend
  inserts `link_health_run`/`link_health_repaired`/`link_health_deferred`.
  90-day retention pruned on run insert. Counters start at zero, never
  backfilled.
- Dashboard "Provider events & link health" panel: last link-health
  run + detail, repaired/deferred (24h + total), per-provider
  429/quota/dead-data/verify counters (24h + total) via
  `providerEventCounters` + `linkHealthStatus` GraphQL queries.

## Phase 5 (Dec 26, 2026)
- Index worker poison fix: orphaned inflight claims (data cleared while
  claimed) purged at startup across queues; schedule-clear also removes
  inflight claims. Root cause of riven-index "Invalid job data format"
  5s restart loop.
- Per-title provider attempt history (migration 044): attempt/walk rows
  on provider_events with info_hash/profile/walk_id, download-walk
  instrumentation, timeline merge, providerAttemptHistory query.
- Queue health dashboard card + queueHealth query: quota/rate-limit
  blocked, failed, no-candidates/all-blacklisted, waiting.

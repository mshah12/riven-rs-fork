use std::collections::HashMap;
use std::sync::atomic::Ordering;
use std::time::Duration;

use riven_core::events::RivenEvent;
use riven_core::types::*;
use riven_db::repo;

use crate::context::{
    build_parse_item_context_with_hierarchy, is_scrapeable, load_media_item_hierarchy_or_log,
    load_media_item_or_log,
};
use crate::discovery::rank_streams;
use crate::{IndexJob, JobQueue, ParseScrapeResultsJob, ScrapeJob};

/// Shared by the scrape and download flows: both requeue with this ladder
/// when every service they depend on is rate-limited right now.
pub(crate) fn rate_limit_backoff(prior_retries: u32) -> Duration {
    let secs = match prior_retries {
        0 => 2 * 60,
        1 => 5 * 60,
        2 => 15 * 60,
        3 | 4 => 60 * 60,
        5..=9 => 6 * 60 * 60,
        _ => 24 * 60 * 60,
    };
    // ±25% jitter so hundreds of jobs deferred by the same provider
    // outage do not all retry in the same second and re-trigger it.
    let rand = f64::from(
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .subsec_nanos(),
    ) / 1e9;
    let jittered = secs as f64 * (0.75 + rand * 0.5);
    Duration::from_secs(jittered as u64)
}

/// Remaining rate-limit retry budget given the configured ceiling and the
/// item's recorded "no streams" failures. `max == 0` disables the ceiling.
fn rate_limit_retry_budget(max: u32, failed_attempts: i32) -> u32 {
    if max == 0 {
        return u32::MAX;
    }
    max.saturating_sub(failed_attempts.max(0).cast_unsigned())
}

/// Bump `failed_attempts`. `increment_failed_attempts` recomputes state —
/// applying the `failed_attempts >= max → Failed` rule + parent cascade.
async fn record_scrape_failure(item: &riven_db::entities::MediaItem) {
    let id = item.id;
    if let Err(err) = repo::increment_failed_attempts(id).await {
        tracing::warn!(
            id,
            title = %item.title,
            %err,
            "scrape: could not record the failed attempt, so this item's retry backoff will not grow"
        );
    }
}

fn scrape_event(job: &ScrapeJob, (season, episode): (Option<i32>, Option<i32>)) -> RivenEvent {
    RivenEvent::MediaItemScrapeRequested {
        id: job.id,
        item_type: job.item_type,
        imdb_id: job.imdb_id.clone(),
        tvdb_id: job.tvdb_id.clone(),
        title: job.title.clone(),
        season,
        episode,
    }
}

pub async fn start(id: i64, job: &ScrapeJob, queue: &JobQueue) {
    let Some(item) = load_media_item_or_log(id, "scrape").await else {
        return;
    };

    tracing::debug!(
        id,
        title = %item.title,
        state = ?item.state,
        "scrape: asking every enabled scraper for streams"
    );

    if !is_scrapeable(item.state) {
        tracing::debug!(
            id,
            title = %item.title,
            state = ?item.state,
            "scrape: skipped, item is not in a scrapeable state (needs Indexed/Ongoing/Scraped/PartiallyCompleted)"
        );
        return;
    }

    if item.indexed_at.is_none()
        && matches!(item.item_type, MediaItemType::Movie | MediaItemType::Show)
    {
        tracing::warn!(
            id,
            title = %item.title,
            item_type = ?item.item_type,
            "scrape: item was never indexed, so there is no metadata to scrape with; indexing it first"
        );
        queue.push_index(IndexJob::from_item(&item)).await;
        return;
    }

    if let Err(err) = repo::clear_blacklisted_streams(id).await {
        tracing::warn!(
            id,
            title = %item.title,
            %err,
            "scrape: could not clear previously blacklisted streams; they stay excluded this run"
        );
    }

    let mut outcomes = queue
        .fan_out_and_collect(&scrape_event(job, (job.season, job.episode)))
        .await;
    // Scrapers disagree on numbering: Stremio addons key episodes by
    // Cinemeta's (usually TVDB's), indexers by the release's own. When
    // TheXEM's scene numbering differs, ask again with it; `validate` drops
    // whichever releases belong to another episode.
    let scene = match item.item_type {
        MediaItemType::Episode => item
            .scene_season_number
            .zip(item.scene_episode_number)
            .filter(|s| Some(*s) != job.season.zip(job.episode))
            .map(|(season, episode)| (Some(season), Some(episode))),
        // Season packs: only when the whole season ships as one scene season.
        MediaItemType::Season => match (item.parent_id, job.season) {
            (Some(show_id), Some(season)) => crate::discovery::season_scene_number(
                season,
                &crate::context::load_show_episodes(id, show_id).await,
            )
            .map(|scene_season| (Some(scene_season), None)),
            _ => None,
        },
        _ => None,
    };
    if let Some(numbers) = scene {
        outcomes.extend(queue.fan_out_and_collect(&scrape_event(job, numbers)).await);
    }
    if outcomes.is_empty() {
        tracing::warn!(
            id,
            title = %item.title,
            "scrape: no scraper plugins are enabled, so nothing can be found"
        );
    }
    // Errored and rate-limited scrapers both mean "this scraper never
    // answered" — an infrastructure failure, not "this item has no streams".
    let unavailable_count = crate::dispatch::count_infrastructure_failures(&outcomes);
    let responses: Vec<ScrapeResponse> = crate::dispatch::decode_hook_responses(outcomes);

    // Reload: the scrapers took wall-clock time and the item may have moved.
    let Some(item) = load_media_item_or_log(id, "scrape finalize").await else {
        return;
    };

    if matches!(
        item.state,
        MediaItemState::Failed | MediaItemState::Paused | MediaItemState::Completed
    ) {
        tracing::debug!(
            id,
            title = %item.title,
            state = ?item.state,
            "scrape: discarding results, the item reached a final state while the scrapers were running"
        );
        queue
            .notify(RivenEvent::MediaItemScrapeErrorIncorrectState { id })
            .await;
        return;
    }

    if responses.is_empty() {
        if unavailable_count > 0 {
            let max = queue.maximum_scrape_attempts.load(Ordering::Relaxed);
            let budget = rate_limit_retry_budget(max, item.failed_attempts);
            let next_attempt = job.rate_limit_retries + 1;
            if next_attempt < budget {
                let backoff = rate_limit_backoff(job.rate_limit_retries);
                tracing::warn!(
                    id,
                    title = %item.title,
                    unavailable_scrapers = unavailable_count,
                    attempt = next_attempt,
                    budget,
                    retry_in_secs = backoff.as_secs(),
                    "scrape: every scraper that answered is rate-limited or failing right now; retrying later"
                );
                queue
                    .push_scrape_after(
                        ScrapeJob {
                            rate_limit_retries: next_attempt,
                            ..job.clone()
                        },
                        backoff,
                    )
                    .await;
                return;
            }
            tracing::warn!(
                id,
                title = %item.title,
                unavailable_scrapers = unavailable_count,
                attempts = job.rate_limit_retries + 1,
                budget,
                "scrape: giving up on retries for now; the item keeps its current state and waits for the next library pass"
            );
            return;
        }

        tracing::info!(
            id,
            title = %item.title,
            "scrape: no scraper returned any stream for this item"
        );
        let item_title = if item.item_type == MediaItemType::Season {
            format!("{} - {}", job.title, item.title)
        } else {
            item.title.clone()
        };
        record_scrape_failure(&item).await;
        queue
            .notify(RivenEvent::MediaItemScrapeErrorNoNewStreams {
                id,
                title: item_title,
                item_type: item.item_type,
                tmdb_id: item.tmdb_id.clone(),
                // `job.tvdb_id` is already the resolved show's id for
                // Episode/Season (set by `ScrapeJob::for_episode_or_season`);
                // `item.tvdb_id` would be the episode's own TVDB record
                // instead, which the frontend's show-details link can't use.
                tvdb_id: match item.item_type {
                    MediaItemType::Episode | MediaItemType::Season => job.tvdb_id.clone(),
                    _ => item.tvdb_id.clone(),
                },
            })
            .await;
        return;
    }

    tracing::debug!(
        id,
        title = %item.title,
        scrapers_with_results = responses.len(),
        "scrape: got results, queueing them for parsing and ranking"
    );
    queue
        .push_parse_scrape_results(ParseScrapeResultsJob { id, responses })
        .await;
}

/// Group upserted stream ids by the item each candidate belongs to,
/// dropping candidates whose row is missing and de-duplicating ids per
/// target. Pure so the batching in `parse_results` is unit-testable
/// without a database.
fn group_stream_ids_by_target(
    targets: &[(String, i64)],
    id_by_hash: &HashMap<String, i64>,
) -> std::collections::BTreeMap<i64, Vec<i64>> {
    let mut grouped: std::collections::BTreeMap<i64, Vec<i64>> = Default::default();
    for (info_hash, target) in targets {
        if let Some(stream_id) = id_by_hash.get(info_hash) {
            let ids = grouped.entry(*target).or_default();
            if !ids.contains(stream_id) {
                ids.push(*stream_id);
            }
        }
    }
    grouped
}

pub async fn parse_results(id: i64, job: &ParseScrapeResultsJob, queue: &JobQueue) {
    let responses = job.responses.clone();

    let Some(item) = load_media_item_or_log(id, "parse-scrape-results").await else {
        return;
    };

    tracing::debug!(
        id,
        title = %item.title,
        scrapers_with_results = responses.len(),
        "parse: parsing and ranking the scraper results"
    );

    let processable = is_scrapeable(item.state);
    if !processable {
        tracing::debug!(
            id,
            title = %item.title,
            state = ?item.state,
            "parse: dropping the results, the item moved out of a scrapeable state while they were being collected"
        );
        queue
            .notify(RivenEvent::MediaItemScrapeErrorIncorrectState { id })
            .await;
        return;
    }

    let hierarchy =
        load_media_item_hierarchy_or_log(item.id, "parse-scrape-results hierarchy").await;
    let parse_context = build_parse_item_context_with_hierarchy(item, hierarchy.as_ref()).await;
    let item = parse_context.item;
    let item_title = parse_context.item_title;
    let item_type = parse_context.item_type;

    let streams = responses
        .into_iter()
        .fold(HashMap::new(), |mut acc, streams| {
            acc.extend(streams);
            acc
        });
    let scraped_count = streams.len();

    let ranked = tokio::task::spawn_blocking(move || rank_streams(parse_context.parse, streams))
        .await
        .unwrap_or_default();

    tracing::debug!(
        id,
        title = %item_title,
        scraped = scraped_count,
        accepted = ranked.len(),
        "parse: filtered the scraped streams down to the ones matching this item and the active profiles"
    );

    // Batch persistence: one upsert statement for all candidates plus one
    // link insert per distinct target item, instead of two DB round trips
    // per candidate (~400 queries for a 200-candidate parse). The batch
    // helpers already existed for exactly this; semantics are unchanged
    // (same conflict clauses, same inserted-link counting, reassigned
    // episodes still only queued when a link was actually created).
    let mut upserts: Vec<repo::StreamUpsert> = Vec::with_capacity(ranked.len());
    let mut targets: Vec<(String, i64)> = Vec::with_capacity(ranked.len());
    for candidate in ranked {
        let target = candidate.reassign_to.unwrap_or(id);
        // NZB candidates carry their own fetch URL: an NZB info_hash
        // is a SHA-1 of that URL, so the row is the only place the
        // handle survives. A torrent's info_hash *is* its handle, so
        // it keeps the synthetic magnet.
        let handle = candidate
            .source_url
            .unwrap_or_else(|| build_magnet_uri(&candidate.info_hash));
        targets.push((candidate.info_hash.clone(), target));
        upserts.push(repo::StreamUpsert {
            info_hash: candidate.info_hash,
            magnet: handle,
            parsed_data: candidate.parsed_data,
            rank: candidate.rank,
            file_size_bytes: candidate.file_size_bytes,
        });
    }

    let mut links: Vec<(i64, u64)> = Vec::new();
    match repo::upsert_streams(&upserts).await {
        Ok(rows) => {
            let id_by_hash: HashMap<String, i64> =
                rows.into_iter().map(|s| (s.info_hash, s.id)).collect();
            for (target, stream_ids) in group_stream_ids_by_target(&targets, &id_by_hash) {
                match repo::link_streams_to_item(target, &stream_ids).await {
                    Ok(inserted) => links.push((target, inserted)),
                    Err(e) => tracing::error!(
                        id,
                        error = %e,
                        target,
                        "parse: saved streams but could not attach them to the item, so they will not be downloaded"
                    ),
                }
            }
        }
        Err(e) => tracing::error!(
            id,
            error = %e,
            candidates = upserts.len(),
            "parse: could not save scraped streams, dropping them from the candidates"
        ),
    }
    let new_stream_count: usize = links
        .iter()
        .filter(|(target, _)| *target == id)
        .map(|(_, inserted)| *inserted as usize)
        .sum();

    // Releases that named a different episode by title were linked to that
    // episode instead; give it a chance to download them.
    let reassigned: Vec<i64> = links
        .iter()
        .filter(|(target, inserted)| *target != id && *inserted > 0)
        .map(|(target, _)| *target)
        .collect();
    for target in reassigned {
        tracing::info!(
            id,
            title = %item_title,
            other_episode_id = target,
            "parse: some releases name a different episode by title; linked them to that episode instead"
        );
        queue.push_download_from_best_stream(target).await;
    }

    if let Err(e) = repo::update_scraped(id).await {
        tracing::error!(
            id,
            error = %e,
            "parse: could not mark the item as scraped, so it may be scraped again on the next pass"
        );
    }

    if new_stream_count == 0 {
        // "No new streams" isn't the same as "nothing to download": the item
        // may already be holding a perfectly good, unblacklisted candidate
        // from an earlier scrape that never got a download attempt (or one
        // that failed without moving the item forward). Retrying forever
        // only on the appearance of something new would leave that candidate
        // untouched — and since providers keep re-surfacing the same known
        // releases, "new" may never happen again for this item at all.
        // `push_download_from_best_stream` both checks for and enqueues a
        // candidate, so a `true` here means one exists and a download attempt
        // is now in flight — don't count that as a failure.
        let download_queued = queue.push_download_from_best_stream(id).await;
        if download_queued {
            tracing::info!(
                id,
                title = %item_title,
                "parse: no new streams, but a usable candidate already exists — attempting download instead of recording a failure"
            );
            // Season-pack-first gate: do NOT emit NoNewStreams while a pack
            // download is queued, or orchestrator fans out every episode
            // racing the pack (Dec 23 storm shape).
            return;
        } else {
            tracing::info!(
                id,
                title = %item_title,
                "parse: no new streams, everything the scrapers returned was already known or rejected"
            );
            record_scrape_failure(&item).await;
        }
        queue
            .notify(RivenEvent::MediaItemScrapeErrorNoNewStreams {
                id,
                title: item_title,
                item_type,
                tmdb_id: item.tmdb_id.clone(),
                tvdb_id: match item_type {
                    MediaItemType::Episode | MediaItemType::Season => hierarchy
                        .as_ref()
                        .and_then(|h| h.resolved_show_tvdb_id.clone()),
                    _ => item.tvdb_id.clone(),
                },
            })
            .await;
    } else {
        tracing::info!(
            id,
            title = %item_title,
            new_streams = new_stream_count,
            "parse: new streams stored and ready to download"
        );
        if let Err(err) = repo::reset_failed_attempts(id).await {
            tracing::warn!(
                id,
                %err,
                "parse: could not reset the failed-attempt counter, so this item keeps its longer retry backoff"
            );
        }
        queue
            .notify(RivenEvent::MediaItemScrapeSuccess {
                id,
                title: item_title,
                item_type,
                stream_count: new_stream_count,
                tmdb_id: item.tmdb_id.clone(),
                tvdb_id: match item_type {
                    MediaItemType::Episode | MediaItemType::Season => hierarchy
                        .as_ref()
                        .and_then(|h| h.resolved_show_tvdb_id.clone()),
                    _ => item.tvdb_id.clone(),
                },
            })
            .await;
    }
}

#[cfg(test)]
mod batch_tests {
    use super::group_stream_ids_by_target;
    use std::collections::HashMap;

    #[test]
    fn groups_ids_by_target_dedupes_and_drops_missing() {
        let targets = vec![
            ("a".to_string(), 1),
            ("b".to_string(), 1),
            ("a".to_string(), 1),
            ("c".to_string(), 2),
            ("missing".to_string(), 2),
        ];
        let id_by_hash: HashMap<String, i64> = [
            ("a".to_string(), 10),
            ("b".to_string(), 11),
            ("c".to_string(), 12),
        ]
        .into_iter()
        .collect();
        let grouped = group_stream_ids_by_target(&targets, &id_by_hash);
        assert_eq!(grouped.get(&1), Some(&vec![10, 11]));
        assert_eq!(grouped.get(&2), Some(&vec![12]));
        assert_eq!(grouped.len(), 2);
    }
}

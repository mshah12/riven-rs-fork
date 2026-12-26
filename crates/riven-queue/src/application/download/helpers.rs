use std::collections::BTreeMap;

use riven_core::types::DownloadFile;
use riven_db::entities::{MediaItem, Stream};
use riven_db::repo;

/// The parsed resolution of a stream, falling back to `"unknown"` when the
/// `parsed_data` is missing or has no `resolution` field.
pub(crate) fn stream_resolution(stream: &Stream) -> &str {
    stream
        .parsed_data
        .as_ref()
        .and_then(|parsed| parsed.get("resolution"))
        .and_then(|value| value.as_str())
        .unwrap_or("unknown")
}

/// The indexer release title of a stream, falling back to `""` when the
/// `parsed_data` is missing or has no `raw_title` field.
pub(crate) fn stream_raw_title(stream: &Stream) -> &str {
    stream
        .parsed_data
        .as_ref()
        .and_then(|parsed| parsed.get("raw_title"))
        .and_then(|value| value.as_str())
        .unwrap_or("")
}

/// Log a bitrate failure and store the file size so the next download attempt can
/// pre-filter this stream before handing it to a download plugin. Does not blacklist
/// and does not emit any events — the caller's loop continues to the next stream.
pub async fn handle_bitrate_failure(
    id: i64,
    info_hash: &str,
    file: &str,
    file_size: u64,
    runtime: Option<i32>,
    context: &str,
) {
    tracing::warn!(
        id,
        file_size,
        runtime = ?runtime,
        info_hash = %info_hash,
        file,
        "{context} failed bitrate check — skipping stream"
    );
    if !info_hash.is_empty()
        && let Err(err) = repo::update_stream_file_size(info_hash, file_size).await
    {
        tracing::warn!(info_hash, file, %err, "failed to update stream file size");
    }
}

const VALID_VIDEO_EXTENSIONS: &[&str] = &["mp4", "mkv", "avi", "mov", "wmv", "flv", "webm"];

/// Returns true if the filename has a recognised video extension.
pub fn is_video_file(filename: &str) -> bool {
    let ext = filename
        .rsplit('.')
        .next()
        .unwrap_or("")
        .to_ascii_lowercase();
    VALID_VIDEO_EXTENSIONS.contains(&ext.as_str())
}

/// Release samples ("movie.sample.mkv", "Sample/…") are short preview clips.
/// Detected by a delimited "sample" token anywhere in the path so that titles
/// merely containing the word (e.g. "Free.Samples.2012") don't match.
pub fn is_sample_file(path: &str) -> bool {
    path.to_ascii_lowercase()
        .split(|c: char| !c.is_ascii_alphanumeric())
        .any(|token| token == "sample")
}

/// Video files eligible for media persistence. Samples are excluded so a
/// preview clip is never persisted as the item's media — even when the full
/// file is missing from the payload (e.g. failed RAR assembly), in which case
/// the stream should fail and be blacklisted rather than "succeed" with a
/// 30-second clip.
pub fn is_persistable_video_file(filename: &str) -> bool {
    is_video_file(filename) && !is_sample_file(filename)
}

pub use riven_core::filename::looks_obfuscated;

/// Whether a parsed file names episode `ep` of TVDB season `season`: by
/// season+episode when the file carries seasons (any of the numberings
/// `release_numberings` allows, given the show's `show_episodes`), otherwise
/// by absolute number.
pub fn matches_episode_lookup(
    parsed: &riven_rank::ParsedData,
    ep: &MediaItem,
    season: i32,
    show_episodes: &[crate::discovery::ShowEpisode],
) -> bool {
    if parsed.seasons.is_empty() {
        ep.absolute_number
            .is_some_and(|abs| parsed.episodes.contains(&abs))
    } else {
        crate::discovery::release_numberings(
            (season, ep.episode_number.unwrap_or(1)),
            ep.scene_season_number.zip(ep.scene_episode_number),
            show_episodes,
        )
        .iter()
        .any(|(s, e)| parsed.seasons.contains(s) && parsed.episodes.contains(e))
    }
}

/// Parse a file path by merging metadata from all path segments.
pub fn parse_file_path(path: &str) -> riven_rank::ParsedData {
    let mut merged = riven_rank::ParsedData::default();
    for segment in path.split('/').filter(|s| !s.is_empty()) {
        merged.merge(riven_rank::parse(segment));
    }
    merged
}

/// Build the VFS path for an episode file.
/// Appends `.ptN` before the extension when `part` is `Some`.
/// When active ranking profiles are enabled, `path_tag` (e.g. `Some("ultra_hd")`) is appended as
/// a bracketed suffix in the filename (e.g. `Show - s01e01 [ultra_hd].mkv`).
///
/// `show` is sanitized: path separators and leading dots are replaced with `_` to prevent
/// directory traversal or embedded path components.
pub fn episode_vfs_path(
    show: &str,
    season: i32,
    ep: i32,
    part: Option<i32>,
    path_tag: Option<&str>,
) -> String {
    let safe_show: String = show
        .chars()
        .map(|c| {
            if c == '/' || c == '\\' || c == '\0' {
                '_'
            } else {
                c
            }
        })
        .collect();
    let safe_show = safe_show.trim_start_matches('.');
    let part_suffix = part.map(|n| format!(".pt{n}")).unwrap_or_default();
    let tag_suffix = path_tag.map(|t| format!(" [{t}]")).unwrap_or_default();
    format!(
        "/shows/{safe_show}/Season {season:02}/{safe_show} - s{season:02}e{ep:02}{part_suffix}{tag_suffix}.mkv"
    )
}

/// Choose which files to persist for an episode.
///
/// - If matched files carry two or more distinct `part` numbers, they are a
///   genuinely split episode: return one entry per distinct part (largest
///   file wins per part), named `.ptN` so players stack them.
/// - A single distinct part number is not a split file — it is the episode
///   title ("...Wedding Part 2" is its own episode, S07E24). Naming it
///   `.pt2` makes Plex treat it as part 2 of a stacked file with no part 1
///   and mark the episode unavailable. Persist the largest file with no
///   part suffix instead.
/// - Otherwise return the single largest file.
pub fn select_episode_files<'a>(
    matched: &[(&'a DownloadFile, riven_rank::ParsedData)],
) -> Vec<(&'a DownloadFile, Option<i32>)> {
    let mut by_part: BTreeMap<i32, &'a DownloadFile> = BTreeMap::new();
    let mut largest: Option<&'a DownloadFile> = None;

    for (file, parsed) in matched {
        if largest.is_none_or(|f| file.file_size > f.file_size) {
            largest = Some(file);
        }
        if let Some(n) = parsed.part {
            let entry = by_part.entry(n).or_insert(file);
            if file.file_size > entry.file_size {
                *entry = file;
            }
        }
    }

    if by_part.len() > 1 {
        by_part.into_iter().map(|(n, f)| (f, Some(n))).collect()
    } else {
        largest.map(|f| vec![(f, None)]).unwrap_or_default()
    }
}

/// Wrong-sequel guard (Dec 16, 2026): a combined trilogy pack ranked
/// for Back to the Future Part II contained all three films, and
/// persist_movie picked the largest file — Part III. The pack title
/// passes title similarity, so the check must happen per inner file
/// at commit: sequel marker (Part/Vol/trailing roman or number) and
/// year must not conflict with the item, and in a multi-file pack the
/// chosen file must actually name the item's base title. Returning
/// None blacklists the stream and the download loop falls through to
/// the next candidate, so a wrong sequel never reaches the library.
fn fold_token(raw: &str) -> String {
    raw.chars()
        .map(|c| match c {
            'à'..='å' => 'a',
            'è'..='ë' => 'e',
            'ì'..='ï' => 'i',
            'ò'..='ö' => 'o',
            'ù'..='ü' => 'u',
            'ý' | 'ÿ' => 'y',
            'ñ' => 'n',
            'ç' => 'c',
            other => other,
        })
        .collect()
}

fn title_tokens(text: &str) -> Vec<String> {
    text.to_lowercase()
        .split(|c: char| !c.is_alphanumeric())
        .filter(|t| !t.is_empty())
        .map(fold_token)
        .collect()
}

fn sequel_value(token: &str) -> Option<i32> {
    match token {
        "i" | "1" => Some(1),
        "ii" | "2" => Some(2),
        "iii" | "3" => Some(3),
        "iv" | "4" => Some(4),
        "v" | "5" => Some(5),
        "vi" | "6" => Some(6),
        "vii" | "7" => Some(7),
        "viii" | "8" => Some(8),
        "ix" | "9" => Some(9),
        "x" | "10" => Some(10),
        "xi" | "11" => Some(11),
        "xii" | "12" => Some(12),
        _ => token.parse::<i32>().ok().filter(|n| (13..=20).contains(n)),
    }
}

/// Sequel number named by a title/filename token list: "Part II",
/// "Vol. 2", "Pokémon 3: The Movie", trailing "Blade II".
fn sequel_number(tokens: &[String]) -> Option<i32> {
    for pair in tokens.windows(2) {
        if matches!(pair[0].as_str(), "part" | "vol" | "volume" | "chapter")
            && let Some(n) = sequel_value(&pair[1])
        {
            return Some(n);
        }
    }
    // Mid-title bare number before a subtitle: "pokemon 3 the movie".
    for (i, token) in tokens.iter().enumerate() {
        if i > 0
            && i + 1 < tokens.len()
            && let Some(n) = sequel_value(token)
            && n >= 2
            && tokens[i + 1] == "the"
        {
            return Some(n);
        }
    }
    if tokens.len() > 1
        && let Some(n) = sequel_value(tokens.last().unwrap())
    {
        return Some(n);
    }
    None
}

fn base_tokens(tokens: &[String]) -> Vec<String> {
    let mut out = Vec::new();
    let mut i = 0;
    while i < tokens.len() {
        if matches!(tokens[i].as_str(), "part" | "vol" | "volume" | "chapter")
            && i + 1 < tokens.len()
            && sequel_value(&tokens[i + 1]).is_some()
        {
            i += 2;
            continue;
        }
        // Mid-title sequel number: "pokemon 3 the movie".
        if i > 0
            && i + 1 < tokens.len()
            && sequel_value(&tokens[i]).is_some_and(|n| n >= 2)
            && tokens[i + 1] == "the"
        {
            i += 1;
            continue;
        }
        out.push(tokens[i].clone());
        i += 1;
    }
    if out.len() > 1 && sequel_value(out.last().unwrap()).is_some() {
        out.pop();
    }
    out
}

fn contains_contiguous(haystack: &[String], needle: &[String]) -> bool {
    !needle.is_empty() && haystack.windows(needle.len()).any(|w| w == needle)
}

pub fn select_movie_file<'a>(
    item_title: &str,
    item_year: Option<i32>,
    files: &[(&'a DownloadFile, riven_rank::ParsedData)],
) -> Option<&'a DownloadFile> {
    let item_tokens = title_tokens(item_title);
    let item_seq = sequel_number(&item_tokens);
    let item_base = base_tokens(&item_tokens);
    let multi = files.len() > 1;

    let mut best: Option<(i64, u64, &'a DownloadFile)> = None;
    for (file, parsed) in files {
        let base_name = file.filename.rsplit('/').next().unwrap_or(&file.filename);
        let file_tokens = title_tokens(base_name);
        // Title segment ends at the year or first release tag, so a
        // trailing "5.1" audio tag is never read as a sequel number.
        let seg_end = file_tokens
            .iter()
            .position(|t| {
                t.parse::<i32>().is_ok_and(|y| (1900..=2099).contains(&y))
                    || matches!(
                        t.as_str(),
                        "2160p"
                            | "1080p"
                            | "720p"
                            | "480p"
                            | "uhd"
                            | "bluray"
                            | "web"
                            | "hdtv"
                            | "remux"
                            | "dvdrip"
                            | "bdrip"
                            | "webrip"
                            | "webdl"
                    )
            })
            .unwrap_or(file_tokens.len());
        let seg = &file_tokens[..seg_end];
        let file_seq = sequel_number(seg);
        let base_match =
            contains_contiguous(seg, &item_base) || contains_contiguous(&file_tokens, &item_base);
        let exact = contains_contiguous(seg, &item_tokens)
            || contains_contiguous(&file_tokens, &item_tokens);

        let seq_conflict = match (item_seq, file_seq) {
            (Some(a), Some(b)) => a != b,
            // First film must not receive a sequel's file.
            (None, Some(b)) => b >= 2 && base_match,
            // Sequel item, unmarked file from a different year is
            // another installment (Pokémon 3 vs Movie 2000).
            (Some(_), None) => {
                base_match && matches!((item_year, parsed.year), (Some(a), Some(b)) if a != b)
            }
            (None, None) => false,
        };
        let year_conflict = matches!(
            (item_year, parsed.year),
            (Some(a), Some(b)) if (a - b).abs() >= 2
        ) && base_match;
        if seq_conflict || year_conflict {
            tracing::warn!(
                item_title,
                filename = %file.filename,
                "movie file rejected: sequel/year conflict with item"
            );
            continue;
        }

        let mut score: i64 = if exact {
            100
        } else if base_match && item_seq.is_some() && item_seq == file_seq {
            90
        } else if base_match {
            50
        } else {
            0
        };
        if matches!((item_year, parsed.year), (Some(a), Some(b)) if a == b) {
            score += 10;
        }
        // In a pack, a file that does not name this movie is some
        // other movie/extras — never guess by size.
        if multi && score < 50 {
            continue;
        }
        let cand = (score, file.file_size, *file);
        if best.is_none_or(|(s, z, _)| (cand.0, cand.1) > (s, z)) {
            best = Some(cand);
        }
    }
    best.map(|(_, _, f)| f)
}

#[cfg(test)]
mod tests {
    use super::{
        episode_vfs_path, is_persistable_video_file, is_sample_file, matches_episode_lookup,
        parse_file_path, select_episode_files, select_movie_file,
    };
    use crate::application::download::candidates::tests::media_item;
    use crate::discovery::ShowEpisode;
    use riven_core::types::DownloadFile;
    use riven_db::entities::MediaItem;

    #[test]
    fn episode_lookup_matches_season_episode_or_absolute() {
        let ep = |episode, abs| MediaItem {
            episode_number: Some(episode),
            absolute_number: abs,
            ..media_item()
        };
        let mut parsed = riven_rank::ParsedData {
            seasons: vec![1, 2],
            episodes: vec![3],
            ..Default::default()
        };
        assert!(matches_episode_lookup(&parsed, &ep(3, None), 2, &[]));
        assert!(!matches_episode_lookup(&parsed, &ep(3, Some(3)), 3, &[]));

        parsed.seasons.clear();
        assert!(matches_episode_lookup(&parsed, &ep(1, Some(3)), 1, &[]));
        assert!(!matches_episode_lookup(&parsed, &ep(3, None), 1, &[]));

        parsed.episodes.clear();
        assert!(!matches_episode_lookup(&parsed, &ep(3, Some(3)), 1, &[]));
    }

    #[test]
    fn episode_lookup_uses_scene_numbering() {
        // Kitchen Nightmares (US): TVDB S07E05 is scene S08E05, TVDB S08E05
        // is scene S09E05.
        let ep = |season, scene: (i32, i32)| {
            (
                MediaItem {
                    episode_number: Some(5),
                    scene_season_number: Some(scene.0),
                    scene_episode_number: Some(scene.1),
                    ..media_item()
                },
                ShowEpisode {
                    id: None,
                    season,
                    episode: 5,
                    title: String::new(),
                    scene: Some(scene),
                },
            )
        };
        let (s7, s7_show) = ep(7, (8, 5));
        let (s8, s8_show) = ep(8, (9, 5));
        let show = [s7_show, s8_show];
        let parsed = parse_file_path("Kitchen.Nightmares.S08E05.1080p.HULU-ViETNAM.mkv");
        assert!(matches_episode_lookup(&parsed, &s7, 7, &show));
        assert!(!matches_episode_lookup(&parsed, &s8, 8, &show));
    }

    #[test]
    fn sample_files_are_detected_and_excluded() {
        assert!(is_sample_file(
            "top.gear.s23e03.1080p.bluray.x264-ouija.sample.mkv"
        ));
        assert!(is_sample_file("Sample/top.gear.s23e03.1080p.mkv"));
        assert!(!is_persistable_video_file(
            "top.gear.s23e03.1080p.bluray.x264-ouija.sample.mkv"
        ));

        assert!(!is_sample_file("Free.Samples.2012.1080p.BluRay.mkv"));
        assert!(is_persistable_video_file(
            "top.gear.s23e03.1080p.bluray.x264-ouija.mkv"
        ));
    }

    fn dl_file(filename: &str, file_size: u64) -> DownloadFile {
        DownloadFile {
            filename: filename.to_string(),
            file_size,
            download_url: None,
            stream_url: None,
            usenet_info_hash: None,
            usenet_file_index: None,
        }
    }

    #[test]
    fn single_part_numbered_episode_gets_no_pt_suffix() {
        // "Part 2" in the episode title (Friends S07E24) is its own
        // episode, not part 2 of a stacked file.
        let file = dl_file(
            "Friends.S07E24.The.One.with.Monica.and.Chandlers.Wedding.Part.2.2160p.WEB-DL.mkv",
            7_400_000_000,
        );
        let parsed = parse_file_path(&file.filename);
        assert_eq!(parsed.part, Some(2));
        let matched = [(&file, parsed)];
        let selected = select_episode_files(&matched);
        assert_eq!(selected.len(), 1);
        assert_eq!(selected[0].1, None);
        let path = episode_vfs_path("Friends (1994)", 7, 24, selected[0].1, Some("ultra_hd"));
        assert!(path.ends_with("s07e24 [ultra_hd].mkv"), "{path}");
    }

    #[test]
    fn genuinely_split_episode_keeps_pt_suffixes() {
        let pt1 = dl_file("Show.S01E01.Part.1.1080p.mkv", 1_000);
        let pt2 = dl_file("Show.S01E01.Part.2.1080p.mkv", 1_100);
        let matched = [
            (&pt1, parse_file_path(&pt1.filename)),
            (&pt2, parse_file_path(&pt2.filename)),
        ];
        let selected = select_episode_files(&matched);
        assert_eq!(selected.len(), 2);
        assert_eq!(selected[0].1, Some(1));
        assert_eq!(selected[1].1, Some(2));
    }
    fn movie_file(filename: &str, file_size: u64) -> DownloadFile {
        dl_file(filename, file_size)
    }

    fn pick<'a>(title: &str, year: i32, files: &'a [DownloadFile]) -> Option<&'a str> {
        let refs: Vec<(&DownloadFile, riven_rank::ParsedData)> = files
            .iter()
            .map(|f| (f, parse_file_path(&f.filename)))
            .collect();
        select_movie_file(title, Some(year), &refs).map(|f| f.filename.as_str())
    }

    #[test]
    fn trilogy_pack_picks_named_sequel_not_largest() {
        // Dec 16, 2026: Part II held Part III's file because the
        // pack's largest file won. Part III is biggest here too.
        let files = vec![
            movie_file(
                "Back.to.the.Future.1985.2160p.UHD.BluRay.REMUX.HEVC.DV.TrueHD.Atmos.7.1.mkv",
                80_000,
            ),
            movie_file(
                "Back.to.the.Future.Part.II.1989.2160p.UHD.BluRay.REMUX.HEVC.DV.TrueHD.Atmos.7.1.mkv",
                79_000,
            ),
            movie_file(
                "Back.to.the.Future.Part.III.1990.2160p.UHD.BluRay.REMUX.HEVC.DV.TrueHD.Atmos.7.1.mkv",
                85_000,
            ),
        ];
        assert!(
            pick("Back to the Future Part II", 1989, &files)
                .unwrap()
                .contains("Part.II")
        );
        assert!(
            pick("Back to the Future", 1985, &files)
                .unwrap()
                .contains("Future.1985")
        );
        assert!(
            pick("Back to the Future Part III", 1990, &files)
                .unwrap()
                .contains("Part.III")
        );
    }

    #[test]
    fn wrong_sequel_single_file_rejected() {
        let dh1 = vec![movie_file(
            "Harry.Potter.and.the.Deathly.Hallows.Part.1.2010.2160p.UHD.BluRay.REMUX.mkv",
            66_000,
        )];
        assert_eq!(
            pick("Harry Potter and the Deathly Hallows: Part 2", 2011, &dh1),
            None
        );
        let mj2 = vec![movie_file(
            "The.Hunger.Games.Mockingjay.Part.2.2015.2160p.UHD.BluRay.REMUX.mkv",
            84_000,
        )];
        assert_eq!(
            pick("The Hunger Games: Mockingjay - Part 1", 2014, &mj2),
            None
        );
        let kb1 = vec![movie_file(
            "Kill.Bill.Vol.1.2003.2160p.UHD.BluRay.REMUX.mkv",
            69_000,
        )];
        assert_eq!(pick("Kill Bill: Vol. 2", 2004, &kb1), None);
        let poke2000 = vec![movie_file(
            "Pokemon.The.Movie.2000.1999.1080p.BluRay.x264.mkv",
            1_900,
        )];
        assert_eq!(pick("Pokémon 3: The Movie", 2001, &poke2000), None);
        let blade1 = vec![movie_file("Blade.1998.2160p.UHD.BluRay.REMUX.mkv", 83_000)];
        assert_eq!(pick("Blade II", 2002, &blade1), None);
    }

    #[test]
    fn correct_and_foreign_single_files_accepted() {
        let poke3 = vec![movie_file(
            "Pokemon.3.The.Movie.2001.1080p.BluRay.x264.mkv",
            3_500,
        )];
        assert!(pick("Pokémon 3: The Movie", 2001, &poke3).is_some());
        let foreign = vec![movie_file(
            "Le.Fabuleux.Destin.d.Amelie.Poulain.2001.1080p.BluRay.REMUX.mkv",
            30_000,
        )];
        assert!(pick("Amélie", 2001, &foreign).is_some());
        let plain = vec![movie_file(
            "Dune.Part.Two.2024.2160p.UHD.BluRay.REMUX.mkv",
            65_000,
        )];
        assert!(pick("Dune: Part Two", 2024, &plain).is_some());
    }
}

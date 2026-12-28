use std::collections::{BTreeMap, HashMap};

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

/// Inner-file identity gate for episode persistence (Monster incident,
/// Dec 28 2026).
///
/// The candidate-level title gate judges the *release* title; a pack whose
/// release title passes (or lies) can still contain another show's files,
/// and pack persist historically matched members by S/E number alone —
/// Beheneko / My Little Monster episodes landed as Monster E1–E13 that way.
/// This gate re-judges every inner filename at commit: a file that
/// affirmatively names a different show than the item's show (or a known
/// alias) is rejected before any filesystem entry is created, so the
/// existing empty-match handling blacklists the stream and the download
/// walk falls through to the next candidate. A partial pack keeps its
/// correctly-named members and reports Partial as before.
///
/// Deliberately conservative in the other direction — a filename that makes
/// no show claim is never rejected on identity grounds, because the release
/// title already vouched for it:
/// - obfuscated stems (`looks_obfuscated`, plus long hash-like single
///   tokens) keep the existing NZB fallback behaviour;
/// - numeric / generic names (`S01E01.mkv`, `01.mkv`, `NCOP01.mkv`,
///   season/disc/category folders) carry no identity;
/// - non-Latin titles parse to an empty normalized title, so native-script
///   foreign naming passes;
/// - a name that is exactly one of the show's episode titles
///   (`Left.Behind.S01E14.mkv`, `01 - Herr Dr. Tenma.mkv`) is episode
///   naming, not a show claim — but ancestors are still checked, so
///   `Wrong.Show/Left.Behind.S01E14.mkv` is rejected.
///
/// A claim that does name a show passes when it matches the show title or a
/// non-derivative alias under the same rules as the release gate
/// (`riven_rank::title_matches`, including the one-word exact-match rule,
/// country-tag stripping, and the profile's similarity threshold), or as a
/// recognised inner-file short form: a contiguous/in-order subsequence of
/// the title (`Kitchen Nightmares` for *Ramsay's Kitchen Nightmares*,
/// `Frieren` for *Frieren: Beyond Journey's End*), a concatenation variant
/// (`Formula1`, `911` for *9-1-1*), a full-title initialism (`AoT`, `DBZ`),
/// a creator/franchise possessive prefix (`Marvels.Daredevil`,
/// `Naoki.Urasawas.Monster`), or the title followed by an episode number
/// and/or episode title
/// (`Monster.13.Herr.Dr.Tenma`, `[Group] One Piece - 1085`). A country
/// version tag that contradicts the show's country (`The.Office.US` for the
/// GB show) rejects even when the bare title matches.
///
/// Known limits: a foreign title with no alias on file is indistinguishable
/// from a wrong show and rejects (the alias list is the evidence); a
/// same-title reboot distinguished only by year is left to the existing
/// release-title year check; short random stems below the obfuscation
/// heuristics reject.
pub struct EpisodeIdentityGate {
    show_title: Option<String>,
    show_country: Option<String>,
    aliases: HashMap<String, Vec<String>>,
    settings: riven_rank::RankSettings,
    /// Canonical token lists for the show title and each non-derivative
    /// alias, for short-form matching.
    targets: Vec<Vec<String>>,
    /// Canonical token lists for every known episode title of the show.
    episode_titles: Vec<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ClaimVerdict {
    /// Names this show (or an alias / short form of it).
    Show,
    /// Names only an episode of this show; ancestors may still claim.
    EpisodeOnly,
    /// Names a different show.
    Mismatch,
}

impl EpisodeIdentityGate {
    pub fn new(
        show_title: Option<String>,
        show_country: Option<String>,
        aliases: HashMap<String, Vec<String>>,
        settings: Option<&riven_rank::RankSettings>,
        episode_titles: Vec<String>,
    ) -> Self {
        let show_title = show_title.filter(|t| !t.trim().is_empty());
        let mut targets: Vec<Vec<String>> = Vec::new();
        if let Some(title) = &show_title {
            let show_tokens = canonical_tokens(title);
            if !show_tokens.is_empty() {
                targets.push(show_tokens.clone());
            }
            for alias in aliases.values().flatten() {
                let alias_tokens = canonical_tokens(alias);
                // Derivative aliases ("Top Gear: The Races" for Top Gear)
                // are spin-off titles, not alternate names; mirror the
                // release gate and never match against them.
                let derivative = alias_tokens.len() > show_tokens.len()
                    && alias_tokens.starts_with(&show_tokens);
                if !alias_tokens.is_empty() && !derivative && !targets.contains(&alias_tokens) {
                    targets.push(alias_tokens);
                }
            }
        }
        let mut episode_title_tokens: Vec<Vec<String>> = Vec::new();
        for title in &episode_titles {
            let tokens = canonical_tokens(title);
            if !tokens.is_empty() && !episode_title_tokens.contains(&tokens) {
                episode_title_tokens.push(tokens);
            }
        }
        Self {
            show_title,
            show_country,
            aliases,
            settings: settings.cloned().unwrap_or_default(),
            targets,
            episode_titles: episode_title_tokens,
        }
    }

    /// Whether `filename` (a pack member path) may be persisted for this
    /// show. See the struct docs for the exact rules.
    pub fn allows(&self, filename: &str) -> bool {
        let Some(show_title) = &self.show_title else {
            // No resolved show identity to judge against; never guess from
            // a season/episode title.
            return true;
        };
        // Basename first: it is the strongest claim. Only when it makes no
        // show claim (numeric, obfuscated, episode-title-only, ...) do
        // ancestor folders get a say, nearest first — that is how
        // `Wrong.Show.S01/S01E01.mkv` is caught while
        // `Collection/Monster.S01E01.mkv` and `Monster/01.mkv` pass.
        for segment in filename
            .split(['/', '\\'])
            .filter(|s| !s.is_empty())
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
        {
            if looks_obfuscated(segment) {
                continue;
            }
            let parsed = riven_rank::parse(segment);
            let claim: Vec<String> = parsed
                .normalized_title
                .split_whitespace()
                .map(str::to_string)
                .collect();
            if is_no_claim(&claim) {
                continue;
            }
            if self.country_tag_mismatch(&parsed, &claim) {
                tracing::warn!(
                    filename,
                    claim = %claim.join(" "),
                    show_title,
                    parsed_country = ?parsed.country,
                    show_country = ?self.show_country,
                    "episode file rejected: inner filename country tag is for a different version of the show"
                );
                return false;
            }
            match self.claim_verdict(&parsed, &claim) {
                ClaimVerdict::Show => return true,
                ClaimVerdict::EpisodeOnly => continue,
                ClaimVerdict::Mismatch => {
                    tracing::warn!(
                        filename,
                        claim = %claim.join(" "),
                        show_title,
                        "episode file rejected: inner filename names a different show"
                    );
                    return false;
                }
            }
        }
        true
    }

    /// A trailing country code in the claim (`the office us`) that
    /// contradicts the show's own country names a different regional
    /// version, even when the bare title matches. Tags after the S/E
    /// marker never reach the claim, so release-region tags are untouched;
    /// anime/subbed naming is exempt, mirroring scrape-time validation.
    fn country_tag_mismatch(&self, parsed: &riven_rank::ParsedData, claim: &[String]) -> bool {
        if parsed.anime || parsed.subbed {
            return false;
        }
        let (Some(parsed_country), Some(show_country)) =
            (parsed.country.as_deref(), self.show_country.as_deref())
        else {
            return false;
        };
        !riven_rank::countries_match(parsed_country, show_country)
            && claim
                .last()
                .is_some_and(|last| last.eq_ignore_ascii_case(parsed_country))
    }

    fn claim_verdict(&self, parsed: &riven_rank::ParsedData, claim: &[String]) -> ClaimVerdict {
        let Some(show_title) = &self.show_title else {
            return ClaimVerdict::Show;
        };
        // Same rules as the release-title gate, profile threshold included.
        if riven_rank::title_matches(
            parsed,
            show_title,
            self.show_country.as_deref(),
            &self.aliases,
            &self.settings,
        ) {
            return ClaimVerdict::Show;
        }

        // Inner-file variants: strip a leading/trailing episode number
        // (`01 - Herr Dr. Tenma`, `One Piece - 1085`, `Monster - 01v2`).
        let mut variants: Vec<Vec<String>> = vec![claim.to_vec()];
        let strip_leading: Vec<String> = claim
            .iter()
            .skip_while(|t| is_numericish(t))
            .cloned()
            .collect();
        let strip_trailing: Vec<String> = claim
            .iter()
            .rev()
            .skip_while(|t| is_numericish(t))
            .cloned()
            .collect::<Vec<_>>()
            .into_iter()
            .rev()
            .collect();
        for variant in [strip_leading, strip_trailing] {
            if !variant.is_empty() && !variants.contains(&variant) {
                variants.push(variant);
            }
        }
        let canonical_variants: Vec<Vec<String>> = variants
            .iter()
            .map(|v| canonical_tokens(&v.join(" ")))
            .filter(|v| !v.is_empty())
            .collect();

        for candidate in &canonical_variants {
            if self.matches_show_short_form(candidate) {
                return ClaimVerdict::Show;
            }
        }
        for candidate in &canonical_variants {
            if self.episode_titles.contains(candidate) {
                return ClaimVerdict::EpisodeOnly;
            }
        }
        ClaimVerdict::Mismatch
    }

    fn matches_show_short_form(&self, candidate: &[String]) -> bool {
        self.targets.iter().any(|target| {
            candidate == target
                || candidate.concat() == target.concat()
                || is_short_form(candidate, target)
                || is_initialism(candidate, target)
                || is_possessive_prefixed(candidate, target)
                || self.title_plus_episode(candidate, target)
        })
    }

    /// `Monster 13 Herr Dr Tenma` / `Monster Herr Dr Tenma`: the exact
    /// title, then an optional episode number, then an episode title (or
    /// nothing but numbers). The exact-prefix requirement is what keeps
    /// `My Little Monster 13` and `Monster Hunter 13` rejected for Monster.
    fn title_plus_episode(&self, candidate: &[String], target: &[String]) -> bool {
        let Some(rest) = candidate.strip_prefix(target) else {
            return false;
        };
        if rest.is_empty() {
            return true;
        }
        if rest.iter().all(|t| is_numericish(t)) {
            return true;
        }
        if self.episode_titles.iter().any(|ep| ep == rest) {
            return true;
        }
        is_numericish(&rest[0])
            && self
                .episode_titles
                .iter()
                .any(|ep| ep.as_slice() == &rest[1..])
    }
}

/// Tokens for identity comparison: the rank crate's title normalization
/// (lowercase, accents folded, punctuation and years dropped), with
/// letter/digit runs split (`formula1` -> `formula 1`), number words as
/// digits (`one` -> `1`), and `part`/`pt`/`no` before a number dropped so
/// `Wedding Part 2` and `Wedding (2)` compare equal.
fn canonical_tokens(text: &str) -> Vec<String> {
    let mut tokens: Vec<String> = Vec::new();
    for word in riven_rank::normalize_title(text).split_whitespace() {
        let mut run = String::new();
        let mut run_is_digit: Option<bool> = None;
        for ch in word.chars() {
            let is_digit = ch.is_ascii_digit();
            if run_is_digit.is_some_and(|d| d != is_digit) {
                tokens.push(std::mem::take(&mut run));
            }
            run_is_digit = Some(is_digit);
            run.push(ch);
        }
        if !run.is_empty() {
            tokens.push(run);
        }
    }
    let tokens: Vec<String> = tokens
        .into_iter()
        .map(|t| match t.as_str() {
            "one" => "1".to_string(),
            "two" => "2".to_string(),
            "three" => "3".to_string(),
            "four" => "4".to_string(),
            "five" => "5".to_string(),
            "six" => "6".to_string(),
            "seven" => "7".to_string(),
            "eight" => "8".to_string(),
            "nine" => "9".to_string(),
            "ten" => "10".to_string(),
            "eleven" => "11".to_string(),
            "twelve" => "12".to_string(),
            _ => t,
        })
        .collect();
    tokens
        .iter()
        .enumerate()
        .filter(|(i, t)| {
            !(matches!(t.as_str(), "part" | "pt" | "no")
                && tokens.get(i + 1).is_some_and(|next| is_numericish(next)))
        })
        .map(|(_, t)| t.clone())
        .collect()
}

/// Episode-number-shaped token: `13`, `01v2`, `e13`, `ep13`.
fn is_numericish(token: &str) -> bool {
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if digits(token) {
        return true;
    }
    if let Some((num, version)) = token.split_once('v') {
        return digits(num) && digits(version);
    }
    ["ep", "e"]
        .iter()
        .any(|prefix| token.strip_prefix(prefix).is_some_and(digits))
}

fn is_stopword(token: &str) -> bool {
    matches!(
        token,
        "the"
            | "a"
            | "an"
            | "of"
            | "and"
            | "to"
            | "in"
            | "on"
            | "for"
            | "with"
            | "at"
            | "by"
            | "no"
    )
}

/// A claim token that carries no show identity on its own: numbering,
/// packaging, category/language/source folders, release tags.
fn is_generic_token(token: &str) -> bool {
    if is_numericish(token) {
        return true;
    }
    let stem: String = token.chars().filter(|c| !c.is_ascii_digit()).collect();
    matches!(
        stem.as_str(),
        "episode"
            | "ep"
            | "e"
            | "s"
            | "se"
            | "part"
            | "pt"
            | "season"
            | "disc"
            | "disk"
            | "cd"
            | "dvd"
            | "bd"
            | "vol"
            | "volume"
            | "complete"
            | "collection"
            | "extras"
            | "extra"
            | "special"
            | "specials"
            | "ova"
            | "oad"
            | "ona"
            | "op"
            | "ed"
            | "ncop"
            | "nced"
            | "nc"
            | "sp"
            | "trailer"
            | "sample"
            | "proper"
            | "repack"
            | "internal"
            | "limited"
            | "bluray"
            | "web"
            | "hdtv"
            | "remux"
            | "uhd"
            | "hd"
            | "sd"
            | "tv"
            | "movie"
            | "film"
            | "series"
            | "show"
            | "shows"
            | "anime"
            | "downloads"
            | "download"
            | "video"
            | "videos"
            | "media"
            | "library"
            | "english"
            | "japanese"
            | "dual"
            | "audio"
            | "dubbed"
            | "subbed"
            | "multi"
            | "german"
            | "french"
            | "spanish"
            | "italian"
            | "korean"
            | "chinese"
            | "hindi"
            | "netflix"
            | "amazon"
            | "hulu"
            | "disney"
            | "hbo"
            | "max"
            | "apple"
            | "paramount"
            | "peacock"
            | "crunchyroll"
            | "funimation"
            | "hidive"
    ) || is_stopword(token)
}

/// Whether a parsed claim makes no show-identity claim at all: empty
/// (including non-Latin titles, which normalize away), all generic /
/// numeric tokens, or a single long hash-like token.
fn is_no_claim(claim: &[String]) -> bool {
    if claim.is_empty() || claim.iter().all(|t| is_generic_token(t)) {
        return true;
    }
    if claim.len() == 1 {
        let token = &claim[0];
        let digit_count = token.bytes().filter(|b| b.is_ascii_digit()).count();
        let has_letter = token.chars().any(|c| c.is_alphabetic());
        let hex_like = token.bytes().all(|b| b.is_ascii_hexdigit());
        if token.len() >= 12 && has_letter && digit_count > 0 && (hex_like || digit_count >= 3) {
            return true;
        }
    }
    false
}

fn is_subsequence(needle: &[String], haystack: &[String]) -> bool {
    let mut rest = haystack.iter();
    needle
        .iter()
        .all(|want| rest.by_ref().any(|candidate| candidate == want))
}

/// Inner-file short form: the claim's tokens appear in order inside the
/// title (`kitchen nightmares` in `ramsays kitchen nightmares`, `law order`
/// in `law and order`, `frieren` in `frieren beyond journeys end`). The
/// claim must carry real identity — a lone short token (`top` for Top Gear)
/// or stopwords alone prove nothing. Note the direction: a claim *longer*
/// than the title is never a short form, which is exactly the Monster
/// incident shape (`my little monster` for Monster).
fn is_short_form(candidate: &[String], target: &[String]) -> bool {
    candidate.len() < target.len()
        && is_subsequence(candidate, target)
        && candidate.concat().len() >= 4
        && !(candidate.len() == 1 && candidate[0].len() < 4)
        && candidate
            .iter()
            .any(|t| !is_stopword(t) && !is_generic_token(t) && t.len() >= 3)
}

/// Creator/franchise possessive prefix: `marvels daredevil`,
/// `naoki urasawas monster`. The claim must end with the exact title and
/// the token before it must be possessive-shaped, with at most three
/// prefix tokens — `my little monster` and the Beheneko title (prefix
/// tokens `ranked`, ten of them) stay rejected for Monster.
fn is_possessive_prefixed(candidate: &[String], target: &[String]) -> bool {
    if candidate.len() <= target.len() || !candidate.ends_with(target) {
        return false;
    }
    let prefix = &candidate[..candidate.len() - target.len()];
    prefix.len() <= 3
        && prefix
            .last()
            .is_some_and(|t| t.len() >= 3 && t.ends_with('s') && !is_generic_token(t))
}

/// Full-title initialism: `aot` for Attack on Titan, `dbz` for Dragon
/// Ball Z. Partial initialisms (`svu`) need an alias, as at release level.
fn is_initialism(candidate: &[String], target: &[String]) -> bool {
    if candidate.len() != 1 || candidate[0].len() < 3 || target.len() < 3 {
        return false;
    }
    let initials: String = target.iter().filter_map(|t| t.chars().next()).collect();
    initials == candidate[0]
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
        EpisodeIdentityGate, episode_vfs_path, is_persistable_video_file, is_sample_file,
        matches_episode_lookup, parse_file_path, select_episode_files, select_movie_file,
    };
    use crate::application::download::candidates::tests::media_item;
    use crate::discovery::ShowEpisode;
    use riven_core::types::DownloadFile;
    use riven_db::entities::MediaItem;
    use std::collections::HashMap;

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

    fn identity_gate(
        show: &str,
        country: Option<&str>,
        aliases: &[(&str, &str)],
        episode_titles: &[&str],
    ) -> EpisodeIdentityGate {
        let mut alias_map: HashMap<String, Vec<String>> = HashMap::new();
        for (lang, alias) in aliases {
            alias_map
                .entry((*lang).to_string())
                .or_default()
                .push((*alias).to_string());
        }
        EpisodeIdentityGate::new(
            Some(show.to_string()),
            country.map(str::to_string),
            alias_map,
            None,
            episode_titles.iter().map(|t| (*t).to_string()).collect(),
        )
    }

    #[test]
    fn inner_gate_rejects_monster_incident_pack_members() {
        // Dec 28 2026: wrong-show episodes landed as Monster E1-E13 because
        // pack persist matched inner files by S/E number alone.
        let gate = identity_gate("Monster", None, &[], &["Herr Dr. Tenma", "Left Behind"]);
        for raw in [
            "Beheneko.The.Elf.Girls.Cat.is.Secretly.an.S.Ranked.Monster.S01E01.1080p.BluRay.Remux.AVC.Dual-Audio.FLAC.2.0-Headpatter.mkv",
            "My.Little.Monster.S01E13.1080p.Blu-ray.Remux.AVC.FLAC.2.0-koala.mkv",
            "The.Monster.2004.S01E01.1080p.BluRay.x264-Kitsune.mkv",
            "Monster.Hunter.S01E01.1080p.WEB-DL.mkv",
            // Folder claims count when the file itself is bare, and an
            // explicit wrong-show basename beats a correct folder.
            "Beheneko.The.Elf.Girls.Cat.is.Secretly.an.S.Ranked.Monster.S01/S01E01.mkv",
            "Monster/My.Little.Monster.S01E13.1080p.mkv",
            "My.Little.Monster/Left.Behind.S01E14.mkv",
        ] {
            assert!(!gate.allows(raw), "{raw} must be rejected for Monster");
        }
        for raw in [
            "Monster.2004.S01E14.Left.Behind.1080p.BluRay.DUAL.FLAC.2.0.x264-Kitsune.mkv",
            "Monster.S01E01.1080p.mkv",
            "[Erai-raws] Monster - 01 [1080p].mkv",
            "[Group] Monster - 01v2 [1080p].mkv",
            "Monster.13.Herr.Dr.Tenma.1080p.mkv",
            "Monster/Season 01/Monster.S01E01.mkv",
            "Monster (2004)/Season 01/S01E01.mkv",
            "Collection/Monster.S01E01.mkv",
        ] {
            assert!(gate.allows(raw), "{raw} must be accepted for Monster");
        }
    }

    #[test]
    fn inner_gate_preserves_alias_and_foreign_naming() {
        let frieren = identity_gate(
            "Frieren: Beyond Journey's End",
            None,
            &[("jpn", "Sousou no Frieren")],
            &[],
        );
        assert!(frieren.allows("[SubsPlease] Sousou no Frieren - 01 (1080p) [ABCDEF12].mkv"));
        assert!(frieren.allows("Sousou.no.Frieren.S01E01.1080p.mkv"));
        // Short form of the canonical title, and native-script naming
        // (parses to no claim) both pass.
        assert!(frieren.allows("Frieren.S01E01.1080p.mkv"));
        assert!(frieren.allows("葬送のフリーレン.S01E01.mkv"));

        let monster = identity_gate("Monster", None, &[("jpn", "Monsutaa")], &[]);
        assert!(monster.allows("[Kitsune] Monsutaa - 01.mkv"));

        // Genuine foreign alias passes; derivative alias does not.
        let top_gear = identity_gate(
            "Top Gear",
            Some("gbr"),
            &[("hun", "Csúcsmodellek"), ("eng", "Top Gear: The Races")],
            &[],
        );
        assert!(top_gear.allows("Csucsmodellek.S01E01.1080p.WEB-DL.mkv"));
        assert!(!top_gear.allows("Top.Gear.The.Races.S01E01.1080p.WEB-DL.mkv"));
        assert!(!top_gear.allows("Top.Gear.France.S09E01.1080p.WEB.H264.mkv"));

        // A foreign title with no alias on file is indistinguishable from
        // a wrong show and rejects; with the alias it passes.
        let aot = identity_gate("Attack on Titan", None, &[], &[]);
        assert!(!aot.allows("Shingeki.no.Kyojin.S04E01.1080p.mkv"));
        let aot_aliased = identity_gate(
            "Attack on Titan",
            None,
            &[("jpn", "Shingeki no Kyojin")],
            &[],
        );
        assert!(aot_aliased.allows("Shingeki.no.Kyojin.S04E01.1080p.mkv"));
    }

    #[test]
    fn inner_gate_passes_no_claim_and_obfuscated_names() {
        let gate = identity_gate("Monster", None, &[], &["Herr Dr. Tenma", "Left Behind"]);
        for raw in [
            "S01E01.mkv",
            "01.mkv",
            "E01.mkv",
            "Episode.01.mkv",
            "NCOP01.mkv",
            "SP01.mkv",
            "OVA01.mkv",
            "Season 01/S01E01.mkv",
            "Anime/Monster/01.mkv",
            // Episode-title-only naming.
            "Left.Behind.S01E14.mkv",
            "Herr.Dr.Tenma.S01E01.mkv",
            "01 - Herr Dr. Tenma.mkv",
            // Obfuscated stems keep the release-title fallback.
            "VfYc6l3ibzTHwlPkvX1hocwymwUNt6yt.mkv",
            "d41d8cd98f00b204e9800998ecf8427e.mkv",
            "abc.xyz.something.mkv",
            "a1b2c3d4e5f6a7b8.mkv",
        ] {
            assert!(gate.allows(raw), "{raw} makes no show claim and must pass");
        }
        // ...but an obfuscated file inside a wrong-show folder is caught
        // by the folder claim.
        assert!(!gate.allows("My.Little.Monster.S01/VfYc6l3ibzTHwlPkvX1hocwymwUNt6yt.mkv"));
    }

    #[test]
    fn inner_gate_accepts_short_forms_and_country_tags() {
        let ramsay = identity_gate("Ramsay's Kitchen Nightmares", Some("gbr"), &[], &[]);
        assert!(ramsay.allows("Kitchen.Nightmares.S05E04.1080p.mkv"));
        assert!(
            ramsay.allows(
                "Ramsays.Kitchen.Nightmares.S05E04.La.Parra.de.Burriana.Revisited.576p.mkv"
            )
        );

        let office_gb = identity_gate("The Office", Some("gbr"), &[], &[]);
        assert!(office_gb.allows("Office.S01E01.1080p.mkv"));
        assert!(office_gb.allows("The.Office.UK.S01E01.1080p.mkv"));
        // US version tag against the GB show rejects despite the title.
        assert!(!office_gb.allows("The.Office.US.S01E01.Pilot.1080p.mkv"));

        let kitchen_us = identity_gate("Kitchen Nightmares", Some("usa"), &[], &[]);
        assert!(kitchen_us.allows("Kitchen.Nightmares.US.S09E11.Simmer.Down.1080p.mkv"));

        let top_gear = identity_gate("Top Gear", Some("gbr"), &[], &[]);
        assert!(top_gear.allows("Top.Gear.UK.S09E01.1080p.WEB.H264.mkv"));

        let law = identity_gate("Law & Order", None, &[], &[]);
        assert!(law.allows("Law.Order.S01E01.1080p.mkv"));
        assert!(law.allows("Law.and.Order.S01E01.1080p.mkv"));

        let f1 = identity_gate("FIA Formula One World Championship", None, &[], &[]);
        assert!(f1.allows("Formula1.2020.Bahrein.GP.Qualifying.MULTi.1080p.WEB-DL.mkv"));

        let nine = identity_gate("9-1-1", None, &[], &[]);
        assert!(nine.allows("911.S01E01.1080p.mkv"));
        assert!(nine.allows("9.1.1.S01E01.1080p.mkv"));

        let aot = identity_gate("Attack on Titan", None, &[], &[]);
        assert!(aot.allows("AoT.S04E01.1080p.mkv"));
        let dbz = identity_gate("Dragon Ball Z", None, &[], &[]);
        assert!(dbz.allows("DBZ.E001.1080p.mkv"));

        let one_piece = identity_gate("One Piece", None, &[], &[]);
        assert!(one_piece.allows("[Group] One Piece - 1085 [1080p].mkv"));

        // Creator/franchise possessive prefixes pass even for one-word
        // titles; the incident titles do not have this shape.
        let daredevil = identity_gate("Daredevil", None, &[], &[]);
        assert!(daredevil.allows("Marvels.Daredevil.S01E01.1080p.WEB-DL.mkv"));
        let monster = identity_gate("Monster", None, &[], &[]);
        assert!(monster.allows("Naoki.Urasawas.Monster.S01E01.1080p.mkv"));
        assert!(!monster.allows("My.Little.Monster.S01E13.1080p.mkv"));
    }

    #[test]
    fn inner_gate_respects_profile_threshold_and_disabled_state() {
        // A profile that lowered title similarity keeps its fuzzy matches
        // at persist time; the default threshold rejects this claim.
        let mut settings = riven_rank::RankSettings::default();
        settings.options.title_similarity = 0.5;
        let lenient = EpisodeIdentityGate::new(
            Some("Ramsay's Kitchen Nightmares".to_string()),
            None,
            HashMap::new(),
            Some(&settings),
            vec![],
        );
        assert!(lenient.allows("Ramsay.Kitchen.S05E04.1080p.mkv"));
        let strict = identity_gate("Ramsay's Kitchen Nightmares", None, &[], &[]);
        assert!(!strict.allows("Ramsay.Kitchen.S05E04.1080p.mkv"));

        // No resolved show title: gate disabled, never judge against a
        // season/episode title.
        let disabled = EpisodeIdentityGate::new(None, None, HashMap::new(), None, vec![]);
        assert!(disabled.allows("My.Little.Monster.S01E13.1080p.mkv"));
    }
}

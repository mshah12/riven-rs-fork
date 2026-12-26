//! Zilean Torznab scrape plugin (local fork addition, Dec 16, 2026).
//!
//! Zilean is a self-hosted index of DMM torrent hashes. Registering this
//! plugin before Comet/Torrentio makes it a true third scrape source: all
//! three fan in in parallel, merge by info_hash (later sources overwrite on
//! collision, so Comet/Torrentio's cleaner titles win), and every candidate
//! goes through the same ranker, provider-agnostic TorBox/Real-Debrid
//! selection, and verify-before-commit. Any Zilean failure returns an empty
//! scrape rather than failing the job, so a Zilean outage degrades to the
//! previous two-source behaviour.

use async_trait::async_trait;

use riven_core::events::{EventType, HookResponse, ScrapeRequest};
use riven_core::http::HttpServiceProfile;
use riven_core::plugin::{FieldType, Plugin, PluginContext, SettingField};
use riven_core::settings::PluginSettings;
use riven_core::types::*;

const DEFAULT_URL: &str = "http://zilean:8181/torznab/api";
/// Zilean answers from a local index in ~15ms even at this depth, and the
/// ranker discards junk identically for every source, so ask deep.
const LIMIT: &str = "500";

pub(crate) const PROFILE: HttpServiceProfile = HttpServiceProfile::new("zilean");

#[derive(Default)]
pub struct ZileanPlugin;

#[async_trait]
impl Plugin for ZileanPlugin {
    fn name(&self) -> &'static str {
        "zilean"
    }

    fn category(&self) -> &'static str {
        "sources"
    }

    fn subscribed_events(&self) -> &[EventType] {
        &[EventType::MediaItemScrapeRequested]
    }

    async fn validate(
        &self,
        settings: &PluginSettings,
        http: &riven_core::http::HttpClient,
    ) -> anyhow::Result<bool> {
        let Some(apikey) = settings.get("apikey") else {
            return Ok(false);
        };
        let url = settings.get_or("url", DEFAULT_URL);
        let params = [("t", "caps"), ("apikey", apikey)];
        match http
            .send(PROFILE, |client| client.get(&url).query(&params))
            .await
        {
            Ok(resp) => Ok(resp.status().is_success()),
            Err(_) => Ok(false),
        }
    }

    fn settings_schema(&self) -> Vec<SettingField> {
        vec![
            SettingField::new("url", "URL", FieldType::Url)
                .required()
                .with_default(DEFAULT_URL)
                .with_placeholder(DEFAULT_URL)
                .with_description("Torznab API endpoint of your Zilean instance."),
            SettingField::new("apikey", "API Key", FieldType::Password)
                .required()
                .with_description("Zilean API key (settings.json Zilean.ApiKey)."),
        ]
    }

    async fn on_scrape_requested(
        &self,
        request: &ScrapeRequest<'_>,
        ctx: &PluginContext,
    ) -> anyhow::Result<HookResponse> {
        let Some(imdb_id) = request.imdb_id else {
            return Ok(HookResponse::Empty);
        };
        let Some(apikey) = ctx.settings.get("apikey") else {
            return Ok(HookResponse::Scrape(ScrapeResponse::new()));
        };
        let url = ctx.settings.get_or("url", DEFAULT_URL);
        let imdb_numeric = imdb_id.trim_start_matches("tt");

        let mut params: Vec<(&str, String)> = vec![
            (
                "t",
                match request.item_type {
                    MediaItemType::Movie => "movie",
                    _ => "tvsearch",
                }
                .to_string(),
            ),
            ("imdbid", imdb_numeric.to_string()),
            ("limit", LIMIT.to_string()),
            ("apikey", apikey.to_string()),
        ];
        match request.item_type {
            MediaItemType::Season => {
                params.push(("season", request.season_or_1().to_string()));
            }
            MediaItemType::Episode => {
                params.push(("season", request.season_or_1().to_string()));
                params.push(("ep", request.episode_or_1().to_string()));
            }
            _ => {}
        }

        // Dedupe key deliberately excludes the apikey.
        let dedupe_key = format!(
            "zilean:{}:{}:{:?}:{:?}",
            url, imdb_id, request.season, request.episode
        );
        let resp_data = match ctx
            .http
            .send_data(PROFILE, Some(dedupe_key), |client| {
                client.get(&url).query(&params)
            })
            .await
        {
            Ok(resp) => resp,
            Err(e) => {
                tracing::warn!(error = %e, imdb_id, title = request.title, "zilean request failed; returning empty scrape");
                return Ok(HookResponse::Scrape(ScrapeResponse::new()));
            }
        };
        if !resp_data.status().is_success() {
            tracing::warn!(
                status = %resp_data.status(),
                imdb_id,
                title = request.title,
                "zilean returned error status; returning empty scrape"
            );
            return Ok(HookResponse::Scrape(ScrapeResponse::new()));
        }
        let body = match resp_data.text() {
            Ok(body) => body,
            Err(e) => {
                tracing::warn!(error = %e, imdb_id, title = request.title, "zilean body read failed; returning empty scrape");
                return Ok(HookResponse::Scrape(ScrapeResponse::new()));
            }
        };

        let results = parse_torznab_xml(&body);
        tracing::debug!(
            count = results.len(),
            imdb_id,
            title = request.title,
            "zilean scrape complete"
        );
        Ok(HookResponse::Scrape(results))
    }
}

/// Parse a Torznab RSS feed into info_hash -> entry. Items without a title
/// or a 40-hex infohash (attr, magneturl, or enclosure magnet) are skipped.
fn parse_torznab_xml(body: &str) -> ScrapeResponse {
    use quick_xml::Reader;
    use quick_xml::events::Event;

    #[derive(Default)]
    struct Item {
        title: String,
        size: Option<u64>,
        infohash: Option<String>,
        magnet: Option<String>,
    }

    let mut reader = Reader::from_str(body);
    reader.config_mut().trim_text(true);

    let mut results = ScrapeResponse::new();
    let mut current: Option<Item> = None;
    let mut text_target: Option<&'static str> = None;

    loop {
        match reader.read_event() {
            Err(_) | Ok(Event::Eof) => break,
            Ok(Event::Start(e)) => match e.name().as_ref() {
                "item" => current = Some(Item::default()),
                "title" if current.is_some() => text_target = Some("title"),
                "size" if current.is_some() => text_target = Some("size"),
                _ => {}
            },
            Ok(Event::Empty(e)) => {
                let Some(item) = current.as_mut() else {
                    continue;
                };
                match e.name().as_ref() {
                    "torznab:attr" => {
                        let mut name_val: Option<String> = None;
                        let mut value_val: Option<String> = None;
                        for attr in e.attributes().flatten() {
                            match attr.key.as_ref() {
                                "name" => {
                                    name_val = attr
                                        .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                                        .ok()
                                        .map(std::borrow::Cow::into_owned);
                                }
                                "value" => {
                                    value_val = attr
                                        .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                                        .ok()
                                        .map(std::borrow::Cow::into_owned);
                                }
                                _ => {}
                            }
                        }
                        match (name_val.as_deref(), value_val) {
                            (Some("infohash"), Some(v)) => item.infohash = Some(v),
                            (Some("magneturl"), Some(v)) => item.magnet = Some(v),
                            (Some("size"), Some(v)) => {
                                item.size = v.parse().ok().or(item.size);
                            }
                            _ => {}
                        }
                    }
                    "enclosure" => {
                        for attr in e.attributes().flatten() {
                            match attr.key.as_ref() {
                                "url" => {
                                    if let Ok(v) = attr
                                        .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                                        && v.starts_with("magnet:")
                                    {
                                        item.magnet = Some(v.into_owned());
                                    }
                                }
                                "length" => {
                                    if let Ok(v) = attr
                                        .normalized_value(quick_xml::XmlVersion::Implicit1_0)
                                    {
                                        item.size = v.parse().ok().or(item.size);
                                    }
                                }
                                _ => {}
                            }
                        }
                    }
                    _ => {}
                }
            }
            Ok(Event::Text(e)) => {
                if let (Some(item), Some(target)) = (current.as_mut(), text_target) {
                    let raw: &str = e.as_ref();
                    let text = quick_xml::escape::unescape(raw)
                        .map(std::borrow::Cow::into_owned)
                        .unwrap_or_else(|_| raw.to_string());
                    match target {
                        "title" => item.title = text.trim().to_string(),
                        "size" => item.size = text.trim().parse().ok().or(item.size),
                        _ => {}
                    }
                }
                text_target = None;
            }
            Ok(Event::End(e)) => {
                if e.name().as_ref() == "item"
                    && let Some(item) = current.take()
                {
                    let hash = item
                        .infohash
                        .as_deref()
                        .and_then(normalize_infohash)
                        .or_else(|| item.magnet.as_deref().and_then(hash_from_magnet));
                    if let Some(hash) = hash
                        && !item.title.is_empty()
                    {
                        let entry = match item.size {
                            Some(size) if size > 0 => {
                                ScrapeEntry::with_size(item.title, size)
                            }
                            _ => ScrapeEntry::new(item.title),
                        };
                        results.insert(hash, entry);
                    }
                }
                text_target = None;
            }
            _ => {}
        }
    }
    results
}

fn normalize_infohash(raw: &str) -> Option<String> {
    let hash = raw.trim().to_lowercase();
    (hash.len() == 40 && hash.chars().all(|c| c.is_ascii_hexdigit())).then_some(hash)
}

fn hash_from_magnet(magnet: &str) -> Option<String> {
    let start = magnet.find("btih:")? + "btih:".len();
    let hash: String = magnet[start..].chars().take(40).collect();
    normalize_infohash(&hash)
}

#[cfg(test)]
mod tests {
    use super::*;

    const SAMPLE: &str = r#"<?xml version="1.0" encoding="UTF-8"?>
<rss version="2.0" xmlns:torznab="http://torznab.com/schemas/2015/feed">
  <channel>
    <title>Zilean Indexer</title>
    <item>
      <title>Dune Part Two 2024 2160p UHD BluRay REMUX HEVC DV TrueHD Atmos 7 1-FraMeSToR</title>
      <size>65432109876</size>
      <link>magnet:?xt=urn:btih:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA</link>
      <enclosure url="magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" length="65432109876" type="application/x-bittorrent" />
      <torznab:attr name="infohash" value="aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" />
      <torznab:attr name="magneturl" value="magnet:?xt=urn:btih:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa" />
    </item>
    <item>
      <title>Magnet Only 2024 1080p WEB-DL</title>
      <enclosure url="magnet:?xt=urn:btih:BBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBBB&amp;dn=x" length="12345" type="application/x-bittorrent" />
    </item>
    <item>
      <title>No Hash 2024 1080p</title>
      <torznab:attr name="infohash" value="not-a-hash" />
    </item>
    <item>
      <size>999</size>
      <torznab:attr name="infohash" value="cccccccccccccccccccccccccccccccccccccccc" />
    </item>
  </channel>
</rss>"#;

    #[test]
    fn parses_items_with_hash_title_and_size() {
        let results = parse_torznab_xml(SAMPLE);
        assert_eq!(results.len(), 2);
        let dune = &results["aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"];
        assert!(dune.title.contains("FraMeSToR"));
        assert_eq!(dune.file_size_bytes, Some(65432109876));
        let magnet_only = &results["bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"];
        assert_eq!(magnet_only.file_size_bytes, Some(12345));
    }

    #[test]
    fn garbage_body_is_empty_not_error() {
        assert!(parse_torznab_xml("not xml at all").is_empty());
        assert!(parse_torznab_xml("").is_empty());
    }
}

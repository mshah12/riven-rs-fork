use super::*;

#[test]
fn cache_item_status_maps_known_store_states() {
    for (raw, expected) in [
        ("cached", TorrentStatus::Cached),
        ("queued", TorrentStatus::Queued),
        ("downloading", TorrentStatus::Downloading),
        ("processing", TorrentStatus::Processing),
        ("downloaded", TorrentStatus::Downloaded),
        ("uploading", TorrentStatus::Uploading),
        ("failed", TorrentStatus::Failed),
        ("invalid", TorrentStatus::Invalid),
        ("surprise", TorrentStatus::Unknown),
    ] {
        let item: StremthruCacheItem =
            serde_json::from_value(serde_json::json!({ "hash": "abc", "status": raw }))
                .expect("cache item deserializes");
        assert_eq!(item.status, expected, "{raw}");
    }
}

#[test]
fn torz_queued_response_with_null_files_parses_as_not_ready() {
    // Exact Premiumize add-response shape for Ebenezer (Dec 29, 2026):
    // queued, size -1, files null. Must parse so add_torrent's status
    // check returns Unavailable (+ deletes) instead of an invalid-response
    // error that penalizes the store and leaves the queued torrent behind.
    let resp: StremthruResponse<StremthruTorz> = serde_json::from_str(
        r#"{"data":{"id":"x","hash":"c900","status":"queued","size":-1,"files":null}}"#,
    )
    .expect("queued torz response with null files deserializes");
    let data = resp.data.expect("data present");
    assert_eq!(data.status, "queued");
    assert!(data.files.is_empty());
}

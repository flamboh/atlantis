//! Small operational integrations kept outside the core pipeline.

use std::{
    collections::BTreeSet,
    path::{Path, PathBuf},
    time::Duration,
};

use regex::Regex;
use reqwest::blocking::Client;
use rusqlite::{Connection, OptionalExtension};
use serde_json::Value;
use thiserror::Error;
use url::Url;

#[derive(Debug, Error)]
pub enum OperationsError {
    #[error("HTTP operation failed: {0}")]
    Http(#[from] reqwest::Error),
    #[error("invalid URL: {0}")]
    Url(#[from] url::ParseError),
    #[error("SQLite operation failed: {0}")]
    Sqlite(#[from] rusqlite::Error),
    #[error("database not found: {0}")]
    DatabaseNotFound(PathBuf),
    #[error("{0}")]
    Invalid(String),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum UgrAssetKind {
    Csv,
    Nfcapd,
}

/// Scrape the UGR16 index hierarchy and return deterministic absolute asset URLs.
pub fn scrape_ugr16_urls(
    base_url: &str,
    kind: UgrAssetKind,
    months: &BTreeSet<String>,
) -> Result<Vec<String>, OperationsError> {
    let base = Url::parse(base_url)?;
    let client = Client::builder().timeout(Duration::from_secs(60)).build()?;
    let href = Regex::new(r#"href="([a-z]+\.php)#INI"#).expect("static regex");
    let week_href = Regex::new(r#"href="([a-z]+_week\d+\.php)#INI"#).expect("static regex");
    let hidden = Regex::new(r#"<input id="[^"]*hidden" type="hidden" value="([^"]+)""#)
        .expect("static regex");
    let comments = Regex::new(r"(?s)<!--.*?-->").expect("static regex");
    let fetch = |path: &str| -> Result<String, OperationsError> {
        Ok(client
            .get(base.join(path)?)
            .send()?
            .error_for_status()?
            .text()?)
    };
    let index = comments.replace_all(&fetch("index.php")?, "").into_owned();
    let month_pages = href
        .captures_iter(&index)
        .map(|capture| capture[1].to_owned())
        .collect::<BTreeSet<_>>();
    let mut week_pages = BTreeSet::new();
    for month_page in month_pages {
        let page = comments.replace_all(&fetch(&month_page)?, "").into_owned();
        week_pages.extend(
            week_href
                .captures_iter(&page)
                .map(|capture| capture[1].to_owned()),
        );
    }
    let normalized_months = months
        .iter()
        .map(|month| month.trim().to_ascii_lowercase())
        .filter(|month| !month.is_empty())
        .collect::<BTreeSet<_>>();
    let csv_name = Regex::new(r"^[a-z]+_week\d+_csv\.tar\.gz$").expect("static regex");
    let mut urls = BTreeSet::new();
    for week_page in week_pages {
        let page = comments.replace_all(&fetch(&week_page)?, "").into_owned();
        for capture in hidden.captures_iter(&page) {
            let path = &capture[1];
            let filename = path
                .rsplit('/')
                .next()
                .unwrap_or_default()
                .to_ascii_lowercase();
            let matches = match kind {
                UgrAssetKind::Csv => csv_name.is_match(&filename),
                UgrAssetKind::Nfcapd => path.to_ascii_lowercase().contains("nfcapd"),
            };
            let month = filename.split('_').next().unwrap_or_default();
            if matches && (normalized_months.is_empty() || normalized_months.contains(month)) {
                urls.insert(base.join(path)?.to_string());
            }
        }
    }
    Ok(urls.into_iter().collect())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct VerificationWindow {
    pub start: i64,
    pub end: i64,
    pub detail_bucket: i64,
}

pub fn select_web_verification_window(
    database: &Path,
    source_id: &str,
) -> Result<VerificationWindow, OperationsError> {
    if !database.is_file() {
        return Err(OperationsError::DatabaseNotFound(database.to_owned()));
    }
    let connection = Connection::open(database)?;
    let detail_bucket = connection
        .query_row(
            "
            SELECT ts.bucket_start
            FROM traffic_stats ts
            JOIN address_maad_stats maad
              ON maad.source_id = ts.source_id AND maad.granularity = '5m'
             AND maad.bucket_start = ts.bucket_start AND maad.ip_version = 4
             AND maad.src_locality = 'all' AND maad.dst_locality = 'all'
             AND maad.measure = 'addresses'
            WHERE ts.source_id = ?1 AND ts.granularity = '5m'
              AND ts.src_locality = 'all' AND ts.dst_locality = 'all'
            ORDER BY ts.bucket_start LIMIT 1
            ",
            [source_id],
            |row| row.get::<_, i64>(0),
        )
        .optional()?
        .ok_or_else(|| {
            OperationsError::Invalid(format!(
                "no five-minute MAAD detail bucket for source {source_id:?}"
            ))
        })?;
    Ok(VerificationWindow {
        start: detail_bucket,
        end: detail_bucket + 3_600,
        detail_bucket,
    })
}

pub fn verify_web_routes(
    base_url: &str,
    dataset: &str,
    source_id: &str,
    window: VerificationWindow,
) -> Result<(), OperationsError> {
    let base = Url::parse(base_url)?;
    let client = Client::builder().timeout(Duration::from_secs(10)).build()?;
    let datasets = request_json(&client, &base, "/api/datasets", &[])?;
    let summaries = datasets
        .as_array()
        .or_else(|| datasets.get("data").and_then(Value::as_array))
        .or_else(|| datasets.get("datasets").and_then(Value::as_array))
        .ok_or_else(|| OperationsError::Invalid("datasets API returned no list".into()))?;
    if !summaries
        .iter()
        .any(|entry| entry.get("datasetId").and_then(Value::as_str) == Some(dataset))
    {
        return Err(OperationsError::Invalid(format!(
            "datasets API did not include {dataset:?}"
        )));
    }
    let start = window.start.to_string();
    let end = window.end.to_string();
    let common = [
        ("dataset", dataset),
        ("routers", source_id),
        ("startDate", &start),
        ("endDate", &end),
    ];
    let query_with = |name: &'static str, value: &'static str| {
        common
            .into_iter()
            .chain([(name, value)])
            .collect::<Vec<_>>()
    };
    assert_result_has_data(
        &request_json(
            &client,
            &base,
            "/api/netflow/stats",
            &query_with("groupBy", "hour"),
        )?,
        "/api/netflow/stats",
    )?;
    for route in ["/api/ip/stats", "/api/protocol/stats"] {
        assert_timeline_has_data(
            &request_json(&client, &base, route, &query_with("granularity", "1h"))?,
            source_id,
            route,
        )?;
    }
    for route in [
        "/api/netflow/structure-stats",
        "/api/netflow/spectrum-stats",
    ] {
        assert_timeline_has_data(
            &request_json(&client, &base, route, &query_with("granularity", "5m"))?,
            source_id,
            route,
        )?;
        let ipv6 = common
            .into_iter()
            .chain([("granularity", "5m"), ("ipVersion", "6")])
            .collect::<Vec<_>>();
        assert_no_error(&request_json(&client, &base, route, &ipv6)?, route)?;
    }
    let slug = jiff::Timestamp::new(window.detail_bucket, 0)
        .and_then(|timestamp| timestamp.in_tz("America/Los_Angeles"))
        .map_err(|error| OperationsError::Invalid(error.to_string()))?
        .strftime("%Y%m%d%H%M")
        .to_string();
    let details_route = "/api/netflow/files/[slug]/details";
    let details = request_json(
        &client,
        &base,
        &format!("/api/netflow/files/{slug}/details"),
        &[("dataset", dataset)],
    )?;
    assert_no_error(&details, details_route)?;
    if nonempty_array(&details, "routers").is_none() {
        return Err(OperationsError::Invalid(format!(
            "{details_route} returned empty routers"
        )));
    }
    assert_no_error(
        &request_json(
            &client,
            &base,
            &format!("/api/netflow/files/{slug}/details"),
            &[("dataset", dataset), ("ipVersion", "6")],
        )?,
        details_route,
    )?;
    Ok(())
}

fn assert_no_error(payload: &Value, route: &str) -> Result<(), OperationsError> {
    match payload.get("error") {
        Some(error) => Err(OperationsError::Invalid(format!(
            "{route} returned error: {error}"
        ))),
        None => Ok(()),
    }
}

fn request_json(
    client: &Client,
    base: &Url,
    route: &str,
    query: &[(&str, &str)],
) -> Result<Value, OperationsError> {
    Ok(client
        .get(base.join(route.trim_start_matches('/'))?)
        .query(query)
        .send()?
        .error_for_status()?
        .json()?)
}

fn nonempty_array<'a>(payload: &'a Value, key: &str) -> Option<&'a Vec<Value>> {
    payload
        .get(key)
        .and_then(Value::as_array)
        .filter(|items| !items.is_empty())
}

fn assert_buckets_have_data(
    buckets: Option<&Vec<Value>>,
    route: &str,
    what: &str,
) -> Result<(), OperationsError> {
    let buckets = buckets.ok_or_else(|| {
        OperationsError::Invalid(format!("{route} returned no buckets for {what}"))
    })?;
    if buckets
        .iter()
        .all(|bucket| bucket.get("data").is_none_or(Value::is_null))
    {
        return Err(OperationsError::Invalid(format!(
            "{route} returned only buckets without data for {what}"
        )));
    }
    Ok(())
}

fn assert_result_has_data(payload: &Value, route: &str) -> Result<(), OperationsError> {
    assert_no_error(payload, route)?;
    assert_buckets_have_data(
        nonempty_array(payload, "result"),
        route,
        "the selected routers",
    )
}

fn assert_timeline_has_data(
    payload: &Value,
    source_id: &str,
    route: &str,
) -> Result<(), OperationsError> {
    assert_no_error(payload, route)?;
    let timeline = payload
        .get("timelines")
        .and_then(Value::as_array)
        .and_then(|timelines| {
            timelines
                .iter()
                .find(|timeline| timeline.get("router").and_then(Value::as_str) == Some(source_id))
        })
        .ok_or_else(|| {
            OperationsError::Invalid(format!("{route} returned no timeline for {source_id:?}"))
        })?;
    assert_buckets_have_data(
        nonempty_array(timeline, "buckets"),
        route,
        &format!("{source_id:?}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn asset_kind_is_explicit() {
        assert_ne!(UgrAssetKind::Csv, UgrAssetKind::Nfcapd);
    }

    fn bucket(data: Value) -> Value {
        serde_json::json!({
            "bucketStart": 0,
            "bucketEnd": 3_600,
            "coverage": { "state": "complete", "observedUnits": 12, "expectedUnits": 12 },
            "data": data
        })
    }

    #[test]
    fn timeline_check_reads_requested_router() {
        let payload = serde_json::json!({
            "timelines": [
                { "router": "other", "buckets": [bucket(serde_json::json!({ "flows": 1 }))] },
                { "router": "cc_ir1_gw", "buckets": [bucket(serde_json::json!({ "flows": 2 }))] }
            ]
        });
        assert!(assert_timeline_has_data(&payload, "cc_ir1_gw", "/api/ip/stats").is_ok());
        assert!(assert_timeline_has_data(&payload, "oh_ir1_gw", "/api/ip/stats").is_err());
    }

    #[test]
    fn timeline_check_rejects_buckets_without_data() {
        let payload = serde_json::json!({
            "timelines": [{ "router": "cc_ir1_gw", "buckets": [bucket(Value::Null)] }]
        });
        let error = assert_timeline_has_data(&payload, "cc_ir1_gw", "/api/ip/stats")
            .unwrap_err()
            .to_string();
        assert!(error.contains("without data"), "{error}");
        let empty = serde_json::json!({ "timelines": [{ "router": "cc_ir1_gw", "buckets": [] }] });
        assert!(assert_timeline_has_data(&empty, "cc_ir1_gw", "/api/ip/stats").is_err());
    }

    #[test]
    fn top_level_buckets_are_not_accepted() {
        let payload = serde_json::json!({ "buckets": [bucket(serde_json::json!({ "flows": 1 }))] });
        assert!(assert_timeline_has_data(&payload, "cc_ir1_gw", "/api/ip/stats").is_err());
    }

    #[test]
    fn result_check_requires_data() {
        let with_data = serde_json::json!({ "result": [bucket(Value::Null), bucket(serde_json::json!({ "flows": 1 }))] });
        assert!(assert_result_has_data(&with_data, "/api/netflow/stats").is_ok());
        let without_data = serde_json::json!({ "result": [bucket(Value::Null)] });
        assert!(assert_result_has_data(&without_data, "/api/netflow/stats").is_err());
        let failed = serde_json::json!({ "error": "Database query failed" });
        assert!(assert_result_has_data(&failed, "/api/netflow/stats").is_err());
    }

    #[test]
    fn verification_window_has_one_hour_width() {
        let window = VerificationWindow {
            start: 300,
            end: 3_900,
            detail_bucket: 300,
        };
        assert_eq!(window.end - window.start, 3_600);
    }
}

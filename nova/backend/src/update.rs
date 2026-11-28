//! The administrator's update check (stardelt#55 slice 2a): read the release feed once, when an
//! administrator asks, and compare it with this process's version. Nothing is fetched on start-up.
use std::sync::{Mutex, OnceLock};
use std::time::{Duration, Instant};

use axum::Json;
use axum::http::StatusCode;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::{Deserialize, Serialize};

use crate::error::Fail;
use crate::version;

const DEFAULT_FEED: &str = "https://stardelt.io/releases.json";
const TTL: Duration = Duration::from_secs(15 * 60);
const TIMEOUT: Duration = Duration::from_secs(5);

/// What the administrator card shows (`POST /api/update-check`).
#[derive(Clone, Serialize, utoipa::ToSchema)]
pub struct UpdateCheck {
    /// The version of this running process (`GET /api/version`).
    pub running: String,
    /// The newest final release in the feed; `null` when the feed carries none.
    pub latest: Option<LatestRelease>,
    /// `up-to-date`, `newer-available` or `no-releases`.
    pub state: String,
    /// When the feed was read, RFC 3339 UTC.
    pub checked_at: String,
    /// `true` when this answer came from the 15-minute cache instead of the feed.
    pub cached: bool,
    /// The feed URL that was consulted, so a mirror is visible.
    pub feed: String,
}

/// One final release from the feed.
#[derive(Clone, Serialize, utoipa::ToSchema)]
pub struct LatestRelease {
    pub version: String,
    pub released_at: String,
    pub notes_url: String,
}

#[derive(Deserialize)]
struct Feed {
    releases: Vec<Release>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Release {
    version: String,
    released_at: String,
    notes_url: String,
    #[serde(default)]
    prerelease: bool,
}

struct Cached {
    feed: String,
    at: Instant,
    value: UpdateCheck,
}

static CACHE: OnceLock<Mutex<Option<Cached>>> = OnceLock::new();

fn cache() -> &'static Mutex<Option<Cached>> {
    CACHE.get_or_init(|| Mutex::new(None))
}

/// The cached answer for this feed while it is younger than `TTL`.
fn cached(feed: &str) -> Option<UpdateCheck> {
    let guard = cache().lock().ok()?;
    let found = guard.as_ref()?;
    if found.feed != feed || found.at.elapsed() >= TTL {
        return None;
    }
    let mut value = found.value.clone();
    value.cached = true;
    Some(value)
}

fn store(feed: &str, value: &UpdateCheck) {
    if let Ok(mut guard) = cache().lock() {
        *guard = Some(Cached {
            feed: feed.to_string(),
            at: Instant::now(),
            value: value.clone(),
        });
    }
}

/// `1.2.3`, ignoring a `-prerelease` or `+build` suffix; `None` when it is not three numbers.
fn numbers(value: &str) -> Option<(u64, u64, u64)> {
    let core = value.split(['-', '+']).next()?;
    let mut parts = core.split('.').map(|part| part.parse::<u64>().ok());
    Some((parts.next()??, parts.next()??, parts.next()??))
}

/// Whether `candidate` is a later version than `running`. Unparseable input is never newer.
pub fn newer(running: &str, candidate: &str) -> bool {
    match (numbers(running), numbers(candidate)) {
        (Some(running), Some(candidate)) => candidate > running,
        _ => false,
    }
}

/// The newest final release, prereleases skipped.
pub fn newest(releases: &[Release]) -> Option<&Release> {
    releases
        .iter()
        .filter(|release| !release.prerelease)
        .filter(|release| numbers(&release.version).is_some())
        .max_by_key(|release| numbers(&release.version))
}

/// Read the feed (or the cache) and compare it with `running`.
pub(crate) async fn check_with(feed_url: &str, running: &str) -> Result<UpdateCheck, Fail> {
    if let Some(value) = cached(feed_url) {
        return Ok(value);
    }
    let client = crate::add_platform_ca(reqwest::Client::builder())
        .and_then(|builder| Ok(builder.timeout(TIMEOUT).build()?))
        .map_err(|_| Fail::new(StatusCode::BAD_GATEWAY, "the update feed could not be read"))?;
    let response = client
        .get(feed_url)
        .header(reqwest::header::USER_AGENT, "stardelt-nova")
        .send()
        .await
        .map_err(|_| Fail::new(StatusCode::BAD_GATEWAY, "the update feed did not answer"))?;
    if !response.status().is_success() {
        return Err(Fail::new(
            StatusCode::BAD_GATEWAY,
            "the update feed did not answer",
        ));
    }
    let body = response
        .text()
        .await
        .map_err(|_| Fail::new(StatusCode::BAD_GATEWAY, "the update feed did not answer"))?;
    let feed: Feed = serde_json::from_str(&body).map_err(|_| {
        Fail::new(
            StatusCode::BAD_GATEWAY,
            "the update feed is not a release list",
        )
    })?;
    let latest = newest(&feed.releases).map(|release| LatestRelease {
        version: release.version.clone(),
        released_at: release.released_at.clone(),
        notes_url: release.notes_url.clone(),
    });
    let state = match latest
        .as_ref()
        .map(|latest| newer(running, &latest.version))
    {
        None => "no-releases",
        Some(true) => "newer-available",
        Some(false) => "up-to-date",
    }
    .to_string();
    let value = UpdateCheck {
        running: running.to_string(),
        latest,
        state,
        checked_at: DateTime::<Utc>::from(std::time::SystemTime::now())
            .to_rfc3339_opts(SecondsFormat::Secs, true),
        cached: false,
        feed: feed_url.to_string(),
    };
    store(feed_url, &value);
    Ok(value)
}

/// The running process's version, the same value `GET /api/version` answers.
pub fn running_version() -> String {
    version::current(std::env::var("NOVA_VERSION").ok(), None).version
}

/// The feed URL: `NOVA_UPDATE_FEED` when set and non-empty (a mirror, or a `file://` path is
/// #56's form and not this slice), else the public feed.
pub fn feed_url() -> String {
    std::env::var("NOVA_UPDATE_FEED")
        .ok()
        .filter(|value| !value.is_empty())
        .unwrap_or_else(|| DEFAULT_FEED.to_string())
}

#[utoipa::path(
    post,
    operation_id = "nova_update_check",
    path = "/api/update-check",
    tag = "internal",
    description = "An administrator asks whether a newer release exists: one read of the release feed (`NOVA_UPDATE_FEED`, default `https://stardelt.io/releases.json`), compared with the running version. Nothing is fetched unless this is called; an answer is cached for 15 minutes. A feed that does not answer is a 502; the sentence never contains the URL or the upstream body.",
    responses(
        (status = 200, description = "The comparison", body = UpdateCheck),
        (status = 401, description = "No token to sign in with", body = crate::openapi::ErrorResponse),
        (status = 502, description = "The feed did not answer", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn check() -> Result<Json<UpdateCheck>, Fail> {
    Ok(Json(check_with(&feed_url(), &running_version()).await?))
}

#[cfg(test)]
mod tests {
    // The fake feed: one `axum` server on 127.0.0.1:0 (the shape `superset.rs`, module `fake`).
    // `#[tokio::test]` calls `check_with(&format!("http://{addr}/releases.json"), "0.0.4")` and
    // asserts: `latest.version == "0.0.5"`, `state == "newer-available"`; a second call with the
    // same URL says `cached: true`; a prerelease `0.0.6-rc1` is never `latest`; a non-JSON body
    // is a 502 `Fail`.
    use axum::Router;
    use axum::http::StatusCode;
    use axum::routing::get;

    use super::*;

    /// The cache is one process-wide value, so the tests that read it run one at a time.
    static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

    async fn one_at_a_time() -> tokio::sync::MutexGuard<'static, ()> {
        ONE_AT_A_TIME.lock().await
    }

    /// A feed server answering `body` at `/releases.json`.
    async fn feed_server(body: &'static str) -> String {
        let app = Router::new().route(
            "/releases.json",
            get(move || async move { ([("content-type", "application/json")], body) }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        format!("http://{addr}/releases.json")
    }

    const FEED: &str = r#"{"schema":1,"releases":[
        {"version":"0.0.5","releasedAt":"2026-02-01T00:00:00Z","notesUrl":"https://example.invalid/0.0.5","versionsUrl":"https://example.invalid","prerelease":false},
        {"version":"0.0.4","releasedAt":"2026-01-01T00:00:00Z","notesUrl":"https://example.invalid/0.0.4","versionsUrl":"https://example.invalid","prerelease":false}
    ]}"#;

    const PRERELEASE_FEED: &str = r#"{"schema":1,"releases":[
        {"version":"0.0.6-rc1","releasedAt":"2026-03-01T00:00:00Z","notesUrl":"https://example.invalid/0.0.6-rc1","versionsUrl":"https://example.invalid","prerelease":true},
        {"version":"0.0.5","releasedAt":"2026-02-01T00:00:00Z","notesUrl":"https://example.invalid/0.0.5","versionsUrl":"https://example.invalid","prerelease":false}
    ]}"#;

    /// `0.0.4` against a feed with `0.0.5`: the newer release is the newest.
    #[tokio::test]
    async fn check_finds_the_newest_release() {
        let _guard = one_at_a_time().await;
        let url = feed_server(FEED).await;
        let answer = check_with(&url, "0.0.4").await.unwrap();
        assert_eq!(
            answer.latest.as_ref().map(|latest| latest.version.as_str()),
            Some("0.0.5")
        );
        assert!(!answer.cached);
        assert_eq!(answer.running, "0.0.4");
        assert_eq!(answer.feed, url);
    }

    /// A newer release in the feed puts the answer in `newer-available`.
    #[tokio::test]
    async fn check_says_newer_available() {
        let _guard = one_at_a_time().await;
        let url = feed_server(FEED).await;
        let answer = check_with(&url, "0.0.4").await.unwrap();
        assert_eq!(answer.state, "newer-available");
    }

    /// The second call within the window is the cache, not the feed.
    #[tokio::test]
    async fn a_second_call_is_cached() {
        let _guard = one_at_a_time().await;
        let url = feed_server(FEED).await;
        assert!(!check_with(&url, "0.0.4").await.unwrap().cached);
        assert!(check_with(&url, "0.0.4").await.unwrap().cached);
    }

    /// A prerelease is never the newest release.
    #[tokio::test]
    async fn a_prerelease_is_not_latest() {
        let _guard = one_at_a_time().await;
        let url = feed_server(PRERELEASE_FEED).await;
        let answer = check_with(&url, "0.0.4").await.unwrap();
        assert_eq!(
            answer.latest.as_ref().map(|latest| latest.version.as_str()),
            Some("0.0.5")
        );
    }

    /// A body that is not a release list is a 502, never a guess.
    #[tokio::test]
    async fn a_non_json_feed_is_a_502() {
        let _guard = one_at_a_time().await;
        let url = feed_server("not json at all").await;
        let error = match check_with(&url, "0.0.4").await {
            Ok(answer) => panic!(
                "a non-JSON feed must be refused, not answered: {}",
                answer.state
            ),
            Err(error) => error,
        };
        assert_eq!(error.status(), StatusCode::BAD_GATEWAY);
    }

    /// The running version is never newer than itself, and order is numeric, not lexical.
    #[test]
    fn newer_compares_numbers() {
        assert!(!newer("0.0.4", "0.0.4"));
        assert!(newer("0.0.4", "0.0.5"));
        assert!(newer("0.0.9", "0.0.10"));
        assert!(!newer("0.0.5", "0.0.5-rc1"));
        assert!(!newer("not-a-version", "0.0.5"));
    }
}

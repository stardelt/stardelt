//! The internal collector of the query log (decision D25, stardelt-nova#116): a second
//! listener, reachable inside the cluster only, that receives the engine's event-listener
//! posts and hands the parsed records to a consumer.
//!
//! It is best effort by design: a lost event costs one log row and never delays a query.
//! Authentication is one shared bearer token (Secret `nova-events`), compared in constant
//! time. The consumer is a task that stores each record when a state store is configured.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    Json, Router,
    body::Bytes,
    extract::{DefaultBodyLimit, State},
    http::{HeaderMap, StatusCode, header},
    response::{IntoResponse, Response},
    routing::{get, post},
};
use chrono::{DateTime, Utc};
use serde_json::json;
use sha2::{Digest, Sha256};
use tokio::sync::mpsc;
use tracing::{info, warn};

use crate::lineage_event;
use crate::query_log_event::{self, QueryLogRecord};

/// Largest accepted body. A completed event carries the query plan and is routinely
/// larger than axum's 2 MiB default (a trivial query measured 290 KB).
const MAX_BODY_BYTES: usize = 32 * 1024 * 1024;
const MAX_LINEAGE_BODY_BYTES: usize = 8 * 1024 * 1024;

/// Records waiting for the consumer. A full queue answers `503`, which the engine retries.
pub const QUEUE_LEN: usize = 10_000;
pub const LINEAGE_QUEUE_LEN: usize = 10_000;

/// A parsed record and the warehouse whose engine sent it.
#[derive(Debug)]
pub struct Accepted {
    pub record: QueryLogRecord,
    pub warehouse: String,
    /// The useful part of a finished event ([`query_log_event::parse_profile`]); `None`
    /// for a created event.
    pub profile: Option<serde_json::Value>,
}

#[derive(Clone)]
struct Collector {
    token_digest: [u8; 32],
    tx: mpsc::Sender<Accepted>,
    lineage_tx: mpsc::Sender<lineage_event::LineageEvent>,
}

fn digest(text: &str) -> [u8; 32] {
    Sha256::digest(text.as_bytes()).into()
}

/// Constant-time comparison of two digests.
fn same(a: &[u8; 32], b: &[u8; 32]) -> bool {
    a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

/// `Authorization: Bearer <token>` → the token.
fn bearer(headers: &HeaderMap) -> Option<&str> {
    headers
        .get(header::AUTHORIZATION)?
        .to_str()
        .ok()?
        .strip_prefix("Bearer ")
}

/// A warehouse name is a DNS-label-like word: lower case letters, digits and dashes.
fn valid_warehouse(name: &str) -> bool {
    let mut chars = name.chars();
    name.len() <= 63
        && chars
            .next()
            .is_some_and(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        && chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-')
}

fn unauthorized() -> Response {
    (
        StatusCode::UNAUTHORIZED,
        [(header::WWW_AUTHENTICATE, "Bearer")],
        Json(json!({ "error": "missing or wrong token" })),
    )
        .into_response()
}

fn error(status: StatusCode, message: String) -> Response {
    (status, Json(json!({ "error": message }))).into_response()
}

fn dataset(dotted: &str) -> Option<crate::lineage_event::LineageDataset> {
    let mut parts = dotted.splitn(3, '.');
    let catalog = parts.next()?;
    let schema = parts.next()?;
    let table = parts.next()?;
    Some(crate::lineage_event::LineageDataset {
        namespace: format!("{catalog}.{schema}"),
        name: table.to_string(),
        facets: None,
    })
}

/// Who a query belongs to: `(job namespace, job name, run key)`. The first rule wins.
///
/// A query the platform started for a pipeline belongs to that pipeline and shares one run
/// with every other query of the same run; a notebook query belongs to the notebook helper,
/// a SQL-editor query to the person at the editor, and everything else to the engine user.
/// All queries of one run share the same run key, and therefore the same run id.
fn job_of(record: &QueryLogRecord) -> (String, String, String) {
    let tag_value = |prefix: &str| {
        record
            .client_tags
            .iter()
            .find_map(|tag| tag.strip_prefix(prefix).map(str::to_string))
    };
    if let Some(pipeline) = tag_value("pipeline=") {
        let run = tag_value("run=").unwrap_or_else(|| record.query_id.clone());
        return (
            "pipeline".to_string(),
            pipeline.clone(),
            format!("pipeline:{pipeline}:{run}"),
        );
    }
    // The tag is sent by the notebook helper's `_connect` (stardelt-python#106).
    // The `source` branch below stays as the fallback for an image that predates the tag.
    if let Some(notebook) = tag_value("notebook=") {
        return (
            "notebook".to_string(),
            notebook.to_string(),
            record.query_id.clone(),
        );
    }
    if record.source.as_deref() == Some("stardelt-notebook-helper") {
        return (
            "notebook".to_string(),
            record.principal.clone(),
            record.query_id.clone(),
        );
    }
    if record.client_tags.iter().any(|tag| tag == "nova") {
        return (
            "sql-editor".to_string(),
            record.principal.clone(),
            record.query_id.clone(),
        );
    }
    (
        "query".to_string(),
        record.principal.clone(),
        record.query_id.clone(),
    )
}

fn lineage_from_query(
    record: &crate::query_log_event::QueryLogRecord,
    raw: serde_json::Value,
) -> Option<crate::lineage_event::LineageEvent> {
    use crate::query_log_event::QueryState;
    if record.state != QueryState::Finished {
        return None;
    }
    if record.tables_read.is_empty() && record.tables_written.is_empty() {
        return None;
    }
    let (job_namespace, job_name, run_key) = job_of(record);
    let run_id = uuid::Uuid::new_v5(&uuid::Uuid::NAMESPACE_URL, run_key.as_bytes()).to_string();
    let event_time = record
        .ended_at
        .clone()
        .or_else(|| Some(record.created_at.clone()))?;
    let inputs = record
        .tables_read
        .iter()
        .filter_map(|d| dataset(d))
        .collect();
    let outputs = record
        .tables_written
        .iter()
        .filter_map(|d| dataset(d))
        .collect();
    Some(crate::lineage_event::LineageEvent {
        event_type: "COMPLETE".to_string(),
        event_time,
        producer: Some("https://github.com/stardelt/stardelt-nova".to_string()),
        schema_url: Some(
            "https://openlineage.io/spec/2-0-2/OpenLineage.json#/$defs/RunEvent".to_string(),
        ),
        job_namespace,
        job_name,
        run_id,
        inputs,
        outputs,
        raw,
    })
}

/// The asset uri of one lineage output (#66): `stardelt://<catalog>/<schema>/<table>`, the
/// uri the loader's `asset_uri` builds. `None` for a branch write (`table$…`, the WAP
/// branch's name) and for a namespace that is not `catalog.schema`: the publish job raises
/// the main table's event, and a dataset Nova cannot name is not raised at all.
pub(crate) fn asset_uri_of(dataset: &crate::lineage_event::LineageDataset) -> Option<String> {
    if dataset.name.is_empty() || dataset.name.contains('$') {
        return None;
    }
    let mut parts = dataset.namespace.split('.');
    let catalog = parts.next()?;
    let schema = parts.next()?;
    if catalog.is_empty() || schema.is_empty() || parts.next().is_some() {
        return None;
    }
    Some(format!("stardelt://{catalog}/{schema}/{}", dataset.name))
}

/// Whether Nova raises the table-update events of this lineage event (#66).
///
/// A pipeline task's write raises its event through the loader's outlet, once, when the task
/// succeeds (`pipeline_loader.py`, `outlets`). Nova raising one more per finishing statement
/// would start a downstream pipeline before the task has finished and run it again afterwards,
/// so a query the loader tagged `pipeline=` (`job_of` → namespace `pipeline`) raises nothing
/// here. Every other write (the SQL editor, a notebook, the Agent, a stream) is Nova's to raise.
pub(crate) fn nova_raises_asset_events(event: &crate::lineage_event::LineageEvent) -> bool {
    event.event_type == "COMPLETE" && event.job_namespace != "pipeline"
}

/// How long the uri → asset-id map is reused before it is read again.
const ASSET_CACHE: Duration = Duration::from_secs(300);

/// Posts one asset event per completed write. The uri → id map is read from Airflow at most
/// every five minutes and only while events arrive; a failure is logged, never retried here.
pub(crate) struct AssetEvents {
    client: crate::airflow::AirflowClient,
    cached:
        tokio::sync::Mutex<Option<(std::time::Instant, std::collections::HashMap<String, i64>)>>,
}

impl AssetEvents {
    fn new(client: crate::airflow::AirflowClient) -> Self {
        Self {
            client,
            cached: tokio::sync::Mutex::new(None),
        }
    }

    async fn ids(&self) -> Option<std::collections::HashMap<String, i64>> {
        let mut cached = self.cached.lock().await;
        if let Some((at, map)) = cached.as_ref()
            && at.elapsed() < ASSET_CACHE
        {
            return Some(map.clone());
        }
        match self.client.assets().await {
            Ok(assets) => {
                let map: std::collections::HashMap<String, i64> = assets
                    .into_iter()
                    .map(|a| (a.uri.trim_end_matches('/').to_string(), a.id))
                    .collect();
                *cached = Some((std::time::Instant::now(), map.clone()));
                Some(map)
            }
            Err(e) => {
                warn!(error = %e, "cannot read Airflow's assets; no table-update event is raised");
                cached.as_ref().map(|(_, map)| map.clone())
            }
        }
    }

    /// One event per output of a write made outside a pipeline, in order. A pipeline that waits for the table starts within a
    /// second (measured: delay 0 s, stardelt/stardelt#2001).
    pub(crate) async fn raise(&self, event: &crate::lineage_event::LineageEvent) {
        if !nova_raises_asset_events(event) {
            return;
        }
        let Some(ids) = self.ids().await else {
            return;
        };
        for output in &event.outputs {
            let Some(uri) = asset_uri_of(output) else {
                continue;
            };
            let Some(id) = ids.get(&uri).copied() else {
                continue;
            };
            if let Err(e) = self.client.raise_asset_event(id).await {
                warn!(error = %e, asset = %uri, "could not raise a table-update event");
            }
        }
    }
}

async fn ingest(State(c): State<Arc<Collector>>, headers: HeaderMap, body: Bytes) -> Response {
    match bearer(&headers) {
        Some(token) if same(&digest(token), &c.token_digest) => {}
        _ => return unauthorized(),
    }
    let warehouse = headers
        .get("x-stardelt-warehouse")
        .and_then(|v| v.to_str().ok())
        .unwrap_or("default")
        .to_string();
    if !valid_warehouse(&warehouse) {
        return error(
            StatusCode::BAD_REQUEST,
            "invalid X-Stardelt-Warehouse".into(),
        );
    }
    let record = match query_log_event::parse(&body) {
        Ok(record) => record,
        Err(e) => return error(StatusCode::BAD_REQUEST, e.to_string()),
    };
    let profile = query_log_event::parse_profile(&body);
    let raw = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
    if let Some(event) = lineage_from_query(&record, raw)
        && c.lineage_tx.try_send(event).is_err()
    {
        tracing::warn!("lineage queue is full; dropped one derived event");
    }
    match c.tx.try_send(Accepted {
        record,
        warehouse,
        profile,
    }) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "collector queue is full".into(),
        ),
    }
}

async fn ingest_lineage(
    State(c): State<Arc<Collector>>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    match bearer(&headers) {
        Some(token) if same(&digest(token), &c.token_digest) => {}
        _ => return unauthorized(),
    }
    let event = match lineage_event::parse(&body) {
        Ok(event) => event,
        Err(e) => return error(StatusCode::BAD_REQUEST, e.to_string()),
    };
    match c.lineage_tx.try_send(event) {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(_) => error(
            StatusCode::SERVICE_UNAVAILABLE,
            "collector queue is full".into(),
        ),
    }
}

/// What the classes' own events say the engine is doing (platform#131 step A): the query ids
/// running in each class, and when its last query ended. Two annotations on the `SqlWarehouse`
/// are the whole output; the scaling is the platform's access-sync job.
pub const QUERIES_ANNOTATION: &str = "stardelt.io/queries-in-flight";
pub const LAST_QUERY_ANNOTATION: &str = "stardelt.io/last-query-at";

/// A created event with no completed event after this long is forgotten: an engine that is
/// killed mid-query never posts one, and the class must not stay "busy" for ever.
const MAX_IN_FLIGHT: chrono::Duration = chrono::Duration::hours(1);

/// How often one snapshot reaches the cluster.
const ACTIVITY_INTERVAL: std::time::Duration = std::time::Duration::from_secs(60);

#[derive(Default)]
pub struct Activity {
    inner: std::sync::Mutex<std::collections::HashMap<String, ClassActivity>>,
}

#[derive(Default)]
struct ClassActivity {
    /// query id -> the event's `create_time` (RFC 3339), so a lost completed event expires.
    in_flight: std::collections::HashMap<String, String>,
    last_query: Option<String>,
}

impl Activity {
    fn with<T>(&self, class: &str, f: impl FnOnce(&mut ClassActivity) -> T) -> T {
        // A poisoned lock must not stop the reporter: the map is a cache of event state.
        let mut inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        f(inner.entry(class.to_string()).or_default())
    }

    fn created(&self, class: &str, query_id: &str, created_at: &str) {
        self.with(class, |activity| {
            activity
                .in_flight
                .insert(query_id.to_string(), created_at.to_string());
        });
    }

    fn finished(&self, class: &str, query_id: &str, ended_at: &str) {
        self.with(class, |activity| {
            activity.in_flight.remove(query_id);
            // A completed event with no created event is still activity: the stamp is the point.
            activity.last_query = Some(ended_at.to_string());
        });
    }

    /// `class -> (queries in flight, last completed query)` at `now`, with every created event
    /// older than [`MAX_IN_FLIGHT`] dropped first.
    fn snapshot(
        &self,
        now: DateTime<Utc>,
    ) -> std::collections::BTreeMap<String, (usize, Option<String>)> {
        let inner = self
            .inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        inner
            .iter()
            .map(|(class, activity)| {
                let in_flight = activity
                    .in_flight
                    .values()
                    .filter(
                        |created_at| match DateTime::parse_from_rfc3339(created_at.as_str()) {
                            Ok(created) => now - created.with_timezone(&Utc) <= MAX_IN_FLIGHT,
                            Err(_) => false,
                        },
                    )
                    .count();
                (class.clone(), (in_flight, activity.last_query.clone()))
            })
            .collect()
    }
}

/// The collector's routes. `token` is the shared bearer token.
pub fn router(
    token: &str,
    tx: mpsc::Sender<Accepted>,
    lineage_tx: mpsc::Sender<lineage_event::LineageEvent>,
) -> Router {
    let state = Arc::new(Collector {
        token_digest: digest(token),
        tx,
        lineage_tx,
    });
    Router::new()
        .route(
            "/internal/trino-events",
            post(ingest).layer(DefaultBodyLimit::max(MAX_BODY_BYTES)),
        )
        .route(
            "/internal/lineage",
            post(ingest_lineage).layer(DefaultBodyLimit::max(MAX_LINEAGE_BODY_BYTES)),
        )
        // The path the official OpenLineage clients post to (`urljoin(OPENLINEAGE_URL,
        // "api/v1/lineage")`): Airflow's provider, the Spark listener and dbt. Same handler,
        // same bearer token, same body limit.
        .route(
            "/api/v1/lineage",
            post(ingest_lineage).layer(DefaultBodyLimit::max(MAX_LINEAGE_BODY_BYTES)),
        )
        // Prometheus text (stardelt-operator#607 item 6). Unauthenticated on purpose: a
        // scraper has no events token, and this listener is cluster-internal — the
        // ingress exposes 8080 only.
        .route("/metrics", get(crate::metrics::endpoint))
        .with_state(state)
}

fn env_nonempty(name: &str) -> Option<String> {
    std::env::var(name).ok().filter(|v| !v.trim().is_empty())
}

/// Start the collector when `NOVA_INTERNAL_ADDR` and `NOVA_EVENTS_TOKEN` are both set;
/// otherwise do nothing (the default: no second port is opened).
///
/// The same listener also serves `/metrics`, so a deployment without `NOVA_EVENTS_TOKEN`
/// has no scrape target either.
pub async fn start(db: Option<sqlx::PgPool>, client: Option<kube::Client>) -> anyhow::Result<()> {
    let Some(addr) = env_nonempty("NOVA_INTERNAL_ADDR") else {
        return Ok(());
    };
    let Some(token) = env_nonempty("NOVA_EVENTS_TOKEN") else {
        warn!(
            "NOVA_INTERNAL_ADDR is set but NOVA_EVENTS_TOKEN is not: the query-log collector stays off"
        );
        return Ok(());
    };
    let activity = std::sync::Arc::new(Activity::default());
    let reporter_activity = std::sync::Arc::clone(&activity);
    let (tx, mut rx) = mpsc::channel::<Accepted>(QUEUE_LEN);
    let (lineage_tx, mut lineage_rx) =
        mpsc::channel::<lineage_event::LineageEvent>(LINEAGE_QUEUE_LEN);
    let assets = crate::airflow::AirflowConfig::from_env().map(|cfg| {
        std::sync::Arc::new(AssetEvents::new(crate::airflow::AirflowClient::new(
            reqwest::Client::new(),
            cfg,
        )))
    });
    // The consumer: store every record when there is a state store, otherwise just log it.
    let db_clone = db.clone();
    tokio::spawn(async move {
        while let Some(a) = rx.recv().await {
            info!(
                query_id = %a.record.query_id,
                state = a.record.state.as_str(),
                principal = %a.record.principal,
                warehouse = %a.warehouse,
                "query event"
            );
            if let Some(class) = crate::query_log_event::class_of(&a.record.resource_group) {
                match a.record.state {
                    crate::query_log_event::QueryState::Queued => {
                        activity.created(&class, &a.record.query_id, &a.record.created_at)
                    }
                    _ => activity.finished(
                        &class,
                        &a.record.query_id,
                        a.record.ended_at.as_deref().unwrap_or(&a.record.created_at),
                    ),
                }
            }
            if let Some(pool) = &db_clone {
                match crate::query_log_store::upsert(pool, &a).await {
                    Ok(()) => {
                        if let Some(profile) = &a.profile
                            && let Err(e) = crate::query_log_store::upsert_profile(
                                pool,
                                &a.record.query_id,
                                profile,
                            )
                            .await
                        {
                            warn!(error = %e, query_id = %a.record.query_id, "could not store a query profile");
                        }
                    }
                    Err(e) => {
                        warn!(error = %e, query_id = %a.record.query_id, "could not store a query-log row");
                    }
                }
            }
        }
    });
    // Lineage consumer
    tokio::spawn(async move {
        while let Some(ev) = lineage_rx.recv().await {
            if let Some(pool) = &db
                && let Err(e) = crate::lineage_store::insert_event(pool, &ev).await
            {
                warn!(error = %e, "could not store a lineage event");
            }
            if let Some(assets) = &assets
                && nova_raises_asset_events(&ev)
            {
                let assets = std::sync::Arc::clone(assets);
                let ev = ev.clone();
                tokio::spawn(async move { assets.raise(&ev).await });
            }
        }
    });
    let listener = tokio::net::TcpListener::bind(&addr).await?;
    info!(addr = %addr, "query-log collector listening");
    tokio::spawn(async move {
        if let Err(e) = axum::serve(listener, router(&token, tx, lineage_tx)).await {
            warn!(error = %e, "query-log collector stopped");
        }
    });
    if let Some(client) = client {
        spawn_activity_reporter(client, reporter_activity);
    }
    Ok(())
}

/// The merge patch for one class, or `None` when both annotations already say this.
///
/// Only the keys that change: `queries-in-flight` is written down to `0` (a finished query must
/// clear a count that is on the object), `last-query-at` is never removed and never written when
/// the class has no stamp yet.
fn annotations_to_write(
    live: &serde_json::Map<String, serde_json::Value>,
    count: usize,
    stamp: Option<&str>,
) -> Option<serde_json::Value> {
    let text = |value: &serde_json::Value| value.as_str().map(str::to_string);
    let mut desired = serde_json::Map::new();
    let count = count.to_string();
    if live.get(QUERIES_ANNOTATION).and_then(text).as_deref() != Some(count.as_str()) {
        desired.insert(QUERIES_ANNOTATION.to_string(), serde_json::json!(count));
    }
    if let Some(stamp) = stamp
        && live.get(LAST_QUERY_ANNOTATION).and_then(text).as_deref() != Some(stamp)
    {
        desired.insert(LAST_QUERY_ANNOTATION.to_string(), serde_json::json!(stamp));
    }
    (!desired.is_empty()).then(|| serde_json::json!({ "metadata": { "annotations": desired } }))
}

/// Report each class's activity as the two annotations the engine's scaler reads
/// (platform#131 step A). One tick per [`ACTIVITY_INTERVAL`]; a class whose two values are
/// already on the object is not patched, and a failed patch is logged and retried next tick.
pub fn spawn_activity_reporter(client: kube::Client, activity: std::sync::Arc<Activity>) {
    tokio::spawn(async move {
        let api = crate::warehouses::warehouses_api(client);
        let mut ticker = tokio::time::interval(ACTIVITY_INTERVAL);
        loop {
            ticker.tick().await;
            let now = DateTime::<Utc>::from(std::time::SystemTime::now());
            let snapshot = activity.snapshot(now);
            if snapshot.is_empty() {
                continue;
            }
            let objects = match api.list(&kube::api::ListParams::default()).await {
                Ok(list) => list.items,
                Err(e) => {
                    warn!(error = %e, "warehouse activity: cannot list sqlwarehouses");
                    continue;
                }
            };
            for object in objects {
                let Some(name) = object.metadata.name.as_deref() else {
                    continue;
                };
                let Some((count, stamp)) = snapshot.get(name) else {
                    continue;
                };
                let empty = serde_json::Map::new();
                let live = object
                    .metadata
                    .annotations
                    .as_ref()
                    .map(|annotations| {
                        annotations
                            .iter()
                            .map(|(k, v)| (k.clone(), serde_json::json!(v)))
                            .collect::<serde_json::Map<String, serde_json::Value>>()
                    })
                    .unwrap_or(empty);
                let Some(patch) = annotations_to_write(&live, *count, stamp.as_deref()) else {
                    continue;
                };
                if let Err(e) = api
                    .patch(
                        name,
                        &kube::api::PatchParams::default(),
                        &kube::api::Patch::Merge(&patch),
                    )
                    .await
                {
                    warn!(error = %e, warehouse = %name, "warehouse activity: patch failed");
                }
            }
        }
    });
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{body::Body, http::Request};
    use tower::ServiceExt;

    const CREATED: &str = include_str!("testdata/query_log/created.json");
    const SELECT: &str = include_str!("testdata/query_log/completed_select.json");
    const FAILED: &str = include_str!("testdata/query_log/completed_failed.json");

    fn post_event(token: Option<&str>, warehouse: Option<&str>, body: String) -> Request<Body> {
        let mut req = Request::builder()
            .method("POST")
            .uri("/internal/trino-events");
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        if let Some(w) = warehouse {
            req = req.header("x-stardelt-warehouse", w);
        }
        req.body(Body::from(body)).unwrap()
    }

    async fn call(
        app: Router,
        req: Request<Body>,
    ) -> (StatusCode, Option<String>, Option<serde_json::Value>) {
        let resp = app.oneshot(req).await.unwrap();
        let status = resp.status();
        let challenge = resp
            .headers()
            .get(header::WWW_AUTHENTICATE)
            .map(|v| v.to_str().unwrap().to_string());
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        (status, challenge, serde_json::from_slice(&bytes).ok())
    }

    #[tokio::test]
    async fn a_missing_or_wrong_token_is_401_with_a_challenge() {
        let (tx, _rx) = mpsc::channel(4);
        let (ltx, _lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (status, challenge, _) =
            call(app.clone(), post_event(None, None, CREATED.into())).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(challenge.as_deref(), Some("Bearer"));
        let (status, _, _) = call(app, post_event(Some("wrong"), None, CREATED.into())).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn a_good_event_is_204_and_reaches_the_consumer_with_its_warehouse() {
        let (tx, mut rx) = mpsc::channel(4);
        let (ltx, _lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (status, _, _) = call(
            app.clone(),
            post_event(Some("s3cret"), None, CREATED.into()),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let a = rx.recv().await.unwrap();
        assert_eq!(a.warehouse, "default");
        assert_eq!(a.record.state.as_str(), "QUEUED");
        assert_eq!(a.record.principal, "alice");

        let (status, _, _) = call(
            app,
            post_event(Some("s3cret"), Some("analytics"), SELECT.into()),
        )
        .await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let a = rx.recv().await.unwrap();
        assert_eq!(a.warehouse, "analytics");
        assert_eq!(a.record.state.as_str(), "FINISHED");
    }

    #[tokio::test]
    async fn a_bad_warehouse_or_body_is_400_and_not_queued() {
        let (tx, mut rx) = mpsc::channel(4);
        let (ltx, _lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (status, _, _) = call(
            app.clone(),
            post_event(Some("s3cret"), Some("Bad Name!"), CREATED.into()),
        )
        .await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let (status, _, json) =
            call(app, post_event(Some("s3cret"), None, "not json".into())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        assert!(
            json.unwrap()["error"]
                .as_str()
                .unwrap()
                .contains("unusable")
        );
        assert!(rx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_full_queue_is_503_so_the_engine_retries() {
        let (tx, _rx) = mpsc::channel(1);
        let (ltx, _lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (first, _, _) = call(
            app.clone(),
            post_event(Some("s3cret"), None, CREATED.into()),
        )
        .await;
        assert_eq!(first, StatusCode::NO_CONTENT);
        let (second, _, _) = call(app, post_event(Some("s3cret"), None, CREATED.into())).await;
        assert_eq!(second, StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn a_body_over_the_axum_default_of_two_mebibytes_is_accepted() {
        let (tx, mut rx) = mpsc::channel(4);
        let (ltx, _lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let mut event: serde_json::Value = serde_json::from_str(SELECT).unwrap();
        event["metadata"]["plan"] = serde_json::Value::String("x".repeat(3 * 1024 * 1024));
        let (status, _, _) = call(app, post_event(Some("s3cret"), None, event.to_string())).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(rx.recv().await.is_some());
    }

    #[tokio::test]
    async fn get_is_not_allowed() {
        let (tx, _rx) = mpsc::channel(1);
        let (ltx, _lrx) = mpsc::channel(4);
        let req = Request::builder()
            .method("GET")
            .uri("/internal/trino-events")
            .body(Body::empty())
            .unwrap();
        let (status, _, _) = call(router("s3cret", tx, ltx), req).await;
        assert_eq!(status, StatusCode::METHOD_NOT_ALLOWED);
    }

    #[test]
    fn warehouse_names_are_dns_label_like() {
        assert!(valid_warehouse("default"));
        assert!(valid_warehouse("analytics-2"));
        assert!(!valid_warehouse(""));
        assert!(!valid_warehouse("-x"));
        assert!(!valid_warehouse("Upper"));
        assert!(!valid_warehouse(&"a".repeat(64)));
    }

    #[test]
    fn digests_compare_equal_only_for_equal_tokens() {
        assert!(same(&digest("a"), &digest("a")));
        assert!(!same(&digest("a"), &digest("b")));
    }

    // --- lineage receiver tests (D40, WP-34a) ---

    fn post_lineage(token: Option<&str>, body: String) -> Request<Body> {
        let mut req = Request::builder().method("POST").uri("/internal/lineage");
        if let Some(t) = token {
            req = req.header("authorization", format!("Bearer {t}"));
        }
        req = req.header("content-type", "application/json");
        req.body(Body::from(body)).unwrap()
    }

    fn valid_lineage_event() -> String {
        serde_json::json!({
            "eventType": "COMPLETE",
            "eventTime": "2026-01-01T00:00:00Z",
            "producer": "test",
            "schemaURL": "https://openlineage.io/spec/1-0-5/OpenLineage.json",
            "job": { "namespace": "default", "name": "test_job" },
            "run": { "runId": "00000000-0000-0000-0000-000000000001" },
            "inputs": [
                { "namespace": "mobility.gold", "name": "trips" }
            ],
            "outputs": [
                { "namespace": "mobility.gold", "name": "kpis" }
            ]
        })
        .to_string()
    }

    #[tokio::test]
    async fn lineage_receiver_missing_or_wrong_token_is_401() {
        let (tx, _rx) = mpsc::channel(4);
        let (ltx, _lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (status, challenge, _) =
            call(app.clone(), post_lineage(None, valid_lineage_event())).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
        assert_eq!(challenge.as_deref(), Some("Bearer"));
        let (status, _, _) = call(app, post_lineage(Some("wrong"), valid_lineage_event())).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    #[tokio::test]
    async fn lineage_receiver_malformed_event_is_400_with_a_sentence() {
        let (tx, _rx) = mpsc::channel(4);
        let (ltx, mut lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (status, _, json) = call(app, post_lineage(Some("s3cret"), "not json".into())).await;
        assert_eq!(status, StatusCode::BAD_REQUEST);
        let msg = json.unwrap()["error"].as_str().unwrap().to_string();
        assert!(!msg.is_empty(), "400 must carry a sentence: {msg}");
        assert!(lrx.try_recv().is_err());
    }

    #[tokio::test]
    async fn lineage_receiver_valid_event_is_204_and_reaches_consumer() {
        let (tx, _rx) = mpsc::channel(4);
        let (ltx, mut lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (status, _, _) = call(app, post_lineage(Some("s3cret"), valid_lineage_event())).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let ev = lrx.recv().await.unwrap();
        assert_eq!(ev.job_name, "test_job");
        assert_eq!(ev.run_id, "00000000-0000-0000-0000-000000000001");
        assert_eq!(ev.inputs.len(), 1);
        assert_eq!(ev.outputs.len(), 1);
    }

    #[tokio::test]
    async fn lineage_receiver_answers_the_openlineage_standard_path() {
        let (tx, _rx) = mpsc::channel(4);
        let (ltx, mut lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/lineage")
            .header("authorization", "Bearer s3cret")
            .body(Body::from(valid_lineage_event()))
            .unwrap();
        let (status, _, _) = call(app.clone(), req).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(lrx.try_recv().is_ok());
        // and the token still guards it
        let req = Request::builder()
            .method("POST")
            .uri("/api/v1/lineage")
            .body(Body::from(valid_lineage_event()))
            .unwrap();
        let (status, _, _) = call(app, req).await;
        assert_eq!(status, StatusCode::UNAUTHORIZED);
    }

    fn finished_hive_event() -> String {
        let mut event: serde_json::Value = serde_json::from_str(SELECT).unwrap();
        event["ioMetadata"] = serde_json::json!({
            "inputs": [{"catalogName": "hive", "schema": "tpch", "table": "orders"}],
            "output": {"catalogName": "hive", "schema": "tpch", "table": "daily"}
        });
        event.to_string()
    }

    #[tokio::test]
    async fn finished_query_becomes_one_lineage_event() {
        let (tx, mut rx) = mpsc::channel(4);
        let (ltx, mut lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let body = finished_hive_event();
        let (status, _, _) = call(app, post_event(Some("s3cret"), None, body)).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        let _a = rx.recv().await.unwrap();
        let ev = lrx.recv().await.unwrap();
        assert_eq!(ev.job_namespace, "sql-editor");
        assert_eq!(ev.job_name, "alice");
        assert_eq!(ev.event_type, "COMPLETE");
        assert_eq!(ev.inputs.len(), 1);
        assert_eq!(ev.inputs[0].namespace, "hive.tpch");
        assert_eq!(ev.inputs[0].name, "orders");
        assert_eq!(ev.outputs.len(), 1);
        assert_eq!(ev.outputs[0].namespace, "hive.tpch");
        assert_eq!(ev.outputs[0].name, "daily");
        assert!(uuid::Uuid::parse_str(&ev.run_id).is_ok());
    }

    fn query_record(query_id: &str, principal: &str) -> crate::query_log_event::QueryLogRecord {
        crate::query_log_event::QueryLogRecord {
            query_id: query_id.to_string(),
            state: crate::query_log_event::QueryState::Finished,
            principal: principal.to_string(),
            source: None,
            client_tags: vec![],
            catalog: None,
            schema: None,
            query_type: Some("SELECT".to_string()),
            resource_group: vec![],
            sql_text: "select * from orders".to_string(),
            sql_hash: "x".to_string(),
            sql_fingerprint: "x".to_string(),
            created_at: "2026-01-01T00:00:00Z".to_string(),
            started_at: None,
            ended_at: Some("2026-01-01T00:00:01Z".to_string()),
            stats: None,
            error_code: None,
            error_message: None,
            tables_read: vec!["hive.tpch.orders".to_string()],
            tables_written: vec![],
        }
    }

    #[test]
    fn a_pipeline_tag_names_the_pipeline_and_one_run_holds_its_queries() {
        let tags = [
            "stardelt-pipeline",
            "pipeline=shop/orders",
            "task=load",
            "run=r1",
        ];
        let mut first = query_record("q1", "svc-pipeline");
        first.client_tags = tags.iter().map(|t| t.to_string()).collect();
        let mut second = query_record("q2", "svc-pipeline");
        second.client_tags = tags.iter().map(|t| t.to_string()).collect();

        let (namespace, name, _) = job_of(&first);
        assert_eq!(namespace, "pipeline");
        assert_eq!(name, "shop/orders");

        let one = lineage_from_query(&first, serde_json::json!({})).unwrap();
        let two = lineage_from_query(&second, serde_json::json!({})).unwrap();
        assert_eq!(one.job_namespace, "pipeline");
        assert_eq!(one.job_name, "shop/orders");
        assert_eq!(one.run_id, two.run_id, "one pipeline run, one run id");
    }

    #[test]
    fn a_pipeline_query_without_a_run_tag_runs_alone() {
        let mut record = query_record("q3", "svc-pipeline");
        record.client_tags = vec!["pipeline=shop/orders".to_string()];
        let (namespace, name, run_key) = job_of(&record);
        assert_eq!(
            (namespace.as_str(), name.as_str()),
            ("pipeline", "shop/orders")
        );
        assert_eq!(run_key, "pipeline:shop/orders:q3");
    }

    #[test]
    fn a_notebook_helper_query_is_a_notebook_job() {
        let mut record = query_record("q4", "alice");
        record.source = Some("stardelt-notebook-helper".to_string());
        let (namespace, name, _) = job_of(&record);
        assert_eq!(namespace, "notebook");
        assert_eq!(name, "alice");
    }

    #[test]
    fn a_notebook_tag_names_the_notebook() {
        let mut record = query_record("q7", "alice");
        record.source = Some("stardelt-notebook-helper".to_string());
        record.client_tags = vec!["notebook=mobility/trips.ipynb".to_string()];
        let (namespace, name, run_key) = job_of(&record);
        assert_eq!(
            (namespace.as_str(), name.as_str(), run_key.as_str()),
            ("notebook", "mobility/trips.ipynb", "q7")
        );

        // the pipeline tag still wins over the notebook tag
        let mut both = query_record("q8", "alice");
        both.client_tags = vec![
            "pipeline=shop/orders".to_string(),
            "notebook=other.ipynb".to_string(),
        ];
        let (namespace, name, _) = job_of(&both);
        assert_eq!(
            (namespace.as_str(), name.as_str()),
            ("pipeline", "shop/orders")
        );
    }

    #[test]
    fn a_sql_editor_query_is_a_sql_editor_job() {
        let mut record = query_record("q5", "alice");
        record.client_tags = vec!["nova".to_string()];
        let (namespace, name, _) = job_of(&record);
        assert_eq!(namespace, "sql-editor");
        assert_eq!(name, "alice");
    }

    #[test]
    fn any_other_query_is_a_query_job_of_its_principal() {
        let record = query_record("q6", "bob");
        let (namespace, name, run_key) = job_of(&record);
        assert_eq!(namespace, "query");
        assert_eq!(name, "bob");
        assert_eq!(run_key, "q6");
    }

    #[test]
    fn an_asset_uri_matches_the_loader() {
        let dataset = |namespace: &str, name: &str| crate::lineage_event::LineageDataset {
            namespace: namespace.into(),
            name: name.into(),
            facets: None,
        };
        assert_eq!(
            asset_uri_of(&dataset("gold.shop", "orders")).as_deref(),
            Some("stardelt://gold/shop/orders")
        );
        assert_eq!(
            asset_uri_of(&dataset("gold.shop", "orders$wap-20261127061003")),
            None
        );
        assert_eq!(asset_uri_of(&dataset("orders", "orders")), None);
        assert_eq!(asset_uri_of(&dataset("a.b.c", "orders")), None);
    }

    #[test]
    fn a_pipeline_write_raises_no_asset_event_from_nova() {
        let mut pipeline = query_record("q20", "svc-pipeline");
        pipeline.client_tags = ["pipeline=stardelt/shop-1-bronze", "task=load", "run=r1"]
            .iter()
            .map(|t| t.to_string())
            .collect();
        pipeline.tables_written = vec!["bronze.shop.orders".to_string()];
        let ev = lineage_from_query(&pipeline, serde_json::json!({})).unwrap();
        assert_eq!(ev.job_namespace, "pipeline");
        assert!(
            !nova_raises_asset_events(&ev),
            "the loader's outlet raises it"
        );

        let mut editor = query_record("q21", "alice");
        editor.client_tags = vec!["nova".to_string()];
        editor.tables_written = vec!["bronze.shop.orders".to_string()];
        let ev = lineage_from_query(&editor, serde_json::json!({})).unwrap();
        assert!(
            nova_raises_asset_events(&ev),
            "a SQL-editor write is Nova's to raise"
        );

        let mut notebook = query_record("q22", "alice");
        notebook.source = Some("stardelt-notebook-helper".to_string());
        notebook.tables_written = vec!["bronze.shop.orders".to_string()];
        let ev = lineage_from_query(&notebook, serde_json::json!({})).unwrap();
        assert!(
            nova_raises_asset_events(&ev),
            "a person's notebook write is Nova's to raise"
        );
    }

    #[tokio::test]
    async fn posting_the_same_body_twice_yields_the_same_run_id() {
        let (tx, mut rx) = mpsc::channel(4);
        let (ltx, mut lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let body = finished_hive_event();
        let (s1, _, _) = call(app.clone(), post_event(Some("s3cret"), None, body.clone())).await;
        assert_eq!(s1, StatusCode::NO_CONTENT);
        let (s2, _, _) = call(app, post_event(Some("s3cret"), None, body)).await;
        assert_eq!(s2, StatusCode::NO_CONTENT);
        let _ = rx.recv().await.unwrap();
        let _ = rx.recv().await.unwrap();
        let ev1 = lrx.recv().await.unwrap();
        let ev2 = lrx.recv().await.unwrap();
        assert_eq!(ev1.run_id, ev2.run_id);
    }

    #[tokio::test]
    async fn a_finished_event_with_no_io_metadata_yields_no_lineage_event() {
        let (tx, mut rx) = mpsc::channel(4);
        let (ltx, mut lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let mut event: serde_json::Value = serde_json::from_str(SELECT).unwrap();
        event.as_object_mut().unwrap().remove("ioMetadata");
        let (status, _, _) = call(app, post_event(Some("s3cret"), None, event.to_string())).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(rx.recv().await.is_some());
        assert!(lrx.try_recv().is_err());
    }

    #[tokio::test]
    async fn a_failed_event_yields_no_lineage_event() {
        let (tx, mut rx) = mpsc::channel(4);
        let (ltx, mut lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (status, _, _) = call(app, post_event(Some("s3cret"), None, FAILED.into())).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(rx.recv().await.is_some());
        assert!(lrx.try_recv().is_err());
    }

    #[tokio::test]
    async fn an_input_named_orders_no_dots_is_skipped_and_the_response_is_still_204() {
        let (tx, mut rx) = mpsc::channel(4);
        let (ltx, mut lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let (status, _, _) =
            call(app, post_event(Some("s3cret"), None, finished_hive_event())).await;
        assert_eq!(status, StatusCode::NO_CONTENT);
        assert!(rx.recv().await.is_some());
        assert!(lrx.try_recv().is_ok());

        let record = crate::query_log_event::QueryLogRecord {
            query_id: "q-nodots".to_string(),
            state: crate::query_log_event::QueryState::Finished,
            principal: "alice".to_string(),
            source: None,
            client_tags: vec![],
            catalog: None,
            schema: None,
            query_type: Some("SELECT".to_string()),
            resource_group: vec![],
            sql_text: "select 1".to_string(),
            sql_hash: "x".to_string(),
            sql_fingerprint: "x".to_string(),
            created_at: "2026-01-01T00:00:00Z".to_string(),
            started_at: None,
            ended_at: Some("2026-01-01T00:00:01Z".to_string()),
            stats: None,
            error_code: None,
            error_message: None,
            tables_read: vec!["orders".to_string(), "hive.tpch.ok".to_string()],
            tables_written: vec![],
        };
        let ev = lineage_from_query(&record, serde_json::json!({})).unwrap();
        assert_eq!(ev.inputs.len(), 1);
        assert_eq!(ev.inputs[0].namespace, "hive.tpch");
        assert_eq!(ev.inputs[0].name, "ok");
    }

    #[tokio::test]
    async fn metrics_needs_no_token_and_is_prometheus_text() {
        let (tx, _rx) = mpsc::channel(4);
        let (ltx, _lrx) = mpsc::channel(4);
        let app = router("s3cret", tx, ltx);
        let req = Request::builder()
            .method("GET")
            .uri("/metrics")
            .body(Body::empty())
            .unwrap();
        let resp = app.oneshot(req).await.unwrap();
        assert_eq!(resp.status(), StatusCode::OK);
        let content_type = resp
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|v| v.to_str().ok())
            .unwrap_or_default()
            .to_string();
        assert!(
            content_type.starts_with("text/plain"),
            "content-type was {content_type}"
        );
        let bytes = axum::body::to_bytes(resp.into_body(), usize::MAX)
            .await
            .unwrap();
        let body = String::from_utf8_lossy(&bytes);
        assert!(body.contains("nova_build_info"), "{body}");
    }

    fn now() -> DateTime<Utc> {
        DateTime::<Utc>::from(std::time::SystemTime::now())
    }

    #[test]
    fn a_created_event_counts_and_a_completed_event_clears() {
        let activity = Activity::default();
        let created = (now() - chrono::Duration::minutes(5)).to_rfc3339();
        activity.created("demo", "q1", &created);
        activity.created("demo", "q2", &created);
        activity.finished("demo", "q1", "2026-01-01T00:00:09Z");
        assert_eq!(
            activity.snapshot(now()).get("demo"),
            Some(&(1, Some("2026-01-01T00:00:09Z".to_string())))
        );
    }

    #[test]
    fn a_completed_event_without_a_created_one_never_goes_negative() {
        let activity = Activity::default();
        activity.finished("demo", "never", "2026-01-01T00:00:09Z");
        assert_eq!(
            activity.snapshot(now()).get("demo"),
            Some(&(0, Some("2026-01-01T00:00:09Z".to_string())))
        );
    }

    #[test]
    fn a_created_event_older_than_an_hour_is_forgotten() {
        let activity = Activity::default();
        activity.created("demo", "stale", "2020-01-01T00:00:00Z");
        let live = (now() - chrono::Duration::minutes(5)).to_rfc3339();
        activity.created("demo", "live", &live);
        assert_eq!(
            activity.snapshot(now()).get("demo").map(|(n, _)| *n),
            Some(1)
        );
    }

    #[test]
    fn a_class_with_nothing_to_report_is_not_patched() {
        let mut live = serde_json::Map::new();
        live.insert(QUERIES_ANNOTATION.to_string(), serde_json::json!("0"));
        assert_eq!(annotations_to_write(&live, 0, None), None);
    }

    #[test]
    fn the_patch_names_only_the_annotation_that_changed() {
        let live = serde_json::Map::new();
        assert_eq!(
            annotations_to_write(&live, 2, None),
            Some(serde_json::json!({
                "metadata": { "annotations": { "stardelt.io/queries-in-flight": "2" } }
            }))
        );

        let mut live = serde_json::Map::new();
        live.insert(QUERIES_ANNOTATION.to_string(), serde_json::json!("0"));
        live.insert(LAST_QUERY_ANNOTATION.to_string(), serde_json::json!("old"));
        assert_eq!(
            annotations_to_write(&live, 0, Some("2026-01-01T00:00:09Z")),
            Some(serde_json::json!({
                "metadata": { "annotations": { "stardelt.io/last-query-at": "2026-01-01T00:00:09Z" } }
            }))
        );
    }

    #[test]
    fn an_unknown_class_is_not_written() {
        let activity = Activity::default();
        activity.created("demo", "q1", "2026-01-01T00:00:00Z");
        let snapshot = activity.snapshot(now());
        // The reporter matches the snapshot key against `metadata.name`: a class the object is
        // not named after is never patched.
        assert!(snapshot.contains_key("demo"));
        assert_eq!(snapshot.get("small"), None);
    }
}

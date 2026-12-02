//! The `ModelEndpoint` probe (stardelt-operator#609 slice c2): Nova calls the endpoint and
//! writes its `status`, so the UI can say whether a model answers, calls tools and returns
//! JSON before Ask is switched on.
//!
//! Four requests, the ones platform#1099 measured against a real server:
//!
//! 1. `GET {base}/models` — best effort, only for the context window (`data[0].meta.n_ctx`).
//! 2. `POST {base}/chat/completions` — a plain question: does the endpoint answer at all?
//! 3. the same call with a `tools` entry and `tool_choice` naming `sql_explain` — does it
//!    return a call for it? The prompt and the named function make a well-behaved model call
//!    it instead of answering about the question (nova#2362).
//! 4. the same call with `response_format` — does it return the JSON object it was asked for?
//!
//! A key is whatever the kubelet projected at `/var/run/stardelt/models/<name>/key`; Nova
//! never reads a Secret and never logs the key, the URL or the `keyRef`. A keyless endpoint
//! is probed without the header, never skipped.
//!
//! The loop is the shape of [`crate::catalog_metrics::spawn_refresher`]: one round a minute, and
//! each round probes only the endpoints with no `status.checkedAt` or one older than
//! [`DEFAULT_INTERVAL`] (a day). A new endpoint is therefore probed within a minute, and needs no
//! scheduler of its own.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, SecondsFormat, Utc};
use serde_json::{Value, json};
use stardelt_crds::model_endpoint::ModelEndpoint;
use tracing::{info, warn};

use crate::AppState;
use crate::model_chat::{Answer, CALL_TIMEOUT, Chat, ChatError, base_url, chat, key_for};

// A probe call's token cap is `model_chat::MAX_TOKENS` (thinking mode eats an uncapped
// budget, platform#1099); the timeout and the body-length rule live there too.
const DEFAULT_INTERVAL: Duration = Duration::from_secs(86_400);
const MIN_INTERVAL: u64 = 300;
const MAX_INTERVAL: u64 = 604_800;
/// How often the probe looks for endpoints that are due (a new one, or one a day old).
const ROUND_EVERY: Duration = Duration::from_secs(60);
/// The `/models` call is a convenience: it never holds the round up.
const MODELS_TIMEOUT: Duration = Duration::from_secs(10);
/// The plain chat check's prompt — also the text whose bytes and hash the call record keeps.
const CHAT_PROMPT: &str = "Reply with one short sentence about lakes.";
/// The tool check's question: it can only be answered by calling `sql_explain`.
const TOOL_PROMPT: &str =
    "Use the sql_explain tool to check this SQL statement without running it: SELECT 1";

/// What one probe found. The field names are the CRD's (`ModelEndpointStatus`), so the
/// merge patch needs no translation: `toolCalling`, `jsonOutput`, `contextTokens`, `checkedAt`.
#[derive(Debug, Clone, PartialEq, serde::Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct Outcome {
    pub reachable: Option<bool>,
    pub tool_calling: Option<bool>,
    pub json_output: Option<bool>,
    pub context_tokens: Option<i64>,
    pub checked_at: String,
    pub message: Option<String>,
}

/// The CRD's default `spec.purposes` when the field is absent or empty.
const DEFAULT_PURPOSES: [&str; 2] = ["ask", "agents"];

impl Outcome {
    /// `{"status": {…}}` for `Api::patch_status`, with the `Ready` condition. Reads
    /// `spec.purposes` and `metadata.generation`, and keeps the previous condition's
    /// `lastTransitionTime` while the status does not change. A JSON merge patch: the
    /// other status fields keep their keys.
    pub(crate) fn patch_for(&self, object: &ModelEndpoint, now: DateTime<Utc>) -> Value {
        let purposes: Vec<String> = object
            .spec
            .purposes
            .iter()
            .map(|purpose| crate::model_endpoints::purpose_name(*purpose).to_string())
            .collect();
        let previous = object
            .status
            .as_ref()
            .and_then(|status| {
                status
                    .conditions
                    .iter()
                    .find(|condition| condition.type_ == "Ready")
            })
            .and_then(|condition| serde_json::to_value(condition).ok());
        let generation = object.metadata.generation;
        let condition = ready_condition(&purposes, self, previous.as_ref(), generation, now);
        let mut status = serde_json::to_value(self).expect("an Outcome serialises");
        status["conditions"] = json!([condition]);
        json!({ "status": status })
    }
}

/// `status.conditions[0]` for one probe outcome: `Ready` for the purposes the endpoint
/// declares (operator#609; operator#754 rendered the field). Data-only: the caller passes the
/// object's spec and the previous condition.
pub(crate) fn ready_condition(
    purposes: &[String],
    outcome: &Outcome,
    previous: Option<&Value>,
    generation: Option<i64>,
    now: DateTime<Utc>,
) -> Value {
    let declared: Vec<&str> = if purposes.is_empty() {
        DEFAULT_PURPOSES.to_vec()
    } else {
        purposes.iter().map(String::as_str).collect()
    };
    // An unknown purpose is ignored: the CRD's enum makes it impossible, and panicking over
    // one would take the probe down for a typo somebody fixed.
    let supports = |purpose: &str| match purpose {
        "ask" => outcome.json_output == Some(true),
        "agents" => outcome.tool_calling == Some(true),
        _ => true,
    };
    let ready = outcome.reachable == Some(true) && declared.iter().all(|p| supports(p));
    let (reason, message) = if outcome.reachable != Some(true) {
        (
            Some("EndpointUnreachable"),
            Some(
                outcome
                    .message
                    .clone()
                    .unwrap_or_else(|| "the endpoint did not answer".to_string()),
            ),
        )
    } else if declared.contains(&"agents") && !supports("agents") {
        (
            Some("ToolCallingMissing"),
            Some(
                "the endpoint does not support tool calls, which the agents purpose needs"
                    .to_string(),
            ),
        )
    } else if declared.contains(&"ask") && !supports("ask") {
        (
            Some("JsonOutputMissing"),
            Some(
                "the endpoint does not answer in a JSON shape, which the ask purpose needs"
                    .to_string(),
            ),
        )
    } else {
        (None, None)
    };
    let status = if ready { "True" } else { "False" };
    // The transition time only moves when the status does: a probe a minute later is not a
    // transition.
    let last_transition_time = previous
        .filter(|previous| previous.pointer("/status").and_then(Value::as_str) == Some(status))
        .and_then(|previous| previous.pointer("/lastTransitionTime"))
        .and_then(Value::as_str)
        .map(str::to_string)
        .unwrap_or_else(|| now.to_rfc3339_opts(SecondsFormat::Secs, true));
    let mut condition = json!({
        "type": "Ready",
        "status": status,
        "observedGeneration": generation,
        "lastTransitionTime": last_transition_time,
    });
    if let Some(reason) = reason {
        condition["reason"] = json!(reason);
    }
    if let Some(message) = message {
        condition["message"] = json!(message);
    }
    condition
}

/// The current time. The workspace builds `chrono` without its `clock` feature, so
/// `Utc::now()` is not available; the standard library is.
fn now() -> DateTime<Utc> {
    DateTime::<Utc>::from(std::time::SystemTime::now())
}

/// Whether this endpoint needs a probe now: no `status.checkedAt` yet (a new endpoint), an
/// unparseable one, or one older than `max_age` (the daily round).
fn needs_probe(checked_at: Option<&str>, now: DateTime<Utc>, max_age: Duration) -> bool {
    let Some(checked_at) = checked_at.and_then(|value| DateTime::parse_from_rfc3339(value).ok())
    else {
        return true;
    };
    let Ok(max_age) = chrono::Duration::from_std(max_age) else {
        return true;
    };
    now.signed_duration_since(checked_at) > max_age
}

/// A fragment as the body `chat` merges it into.
fn fragment(raw: &str) -> Value {
    serde_json::from_str(raw).expect("the checks are valid JSON")
}

/// The messages of a probe call: one plain question.
fn messages() -> Value {
    json!([{"role": "user", "content": CHAT_PROMPT}])
}

/// The tool check's messages: a question only `sql_explain` can answer, so a model that
/// follows the prompt has to call the tool (nova#2362).
fn tool_messages() -> Value {
    json!([{"role": "user", "content": TOOL_PROMPT}])
}

/// The tool check's body fragment: one function, `sql_explain`, named by `tool_choice` so a
/// server cannot answer the question instead of calling it (nova#2362).
const TOOL_CHECK: &str = r#"{"tools": [{"type": "function", "function": {"name": "sql_explain", "description": "Check a SQL statement without running it", "parameters": {"type": "object", "properties": {"sql": {"type": "string"}}, "required": ["sql"]}}}], "tool_choice": {"type": "function", "function": {"name": "sql_explain"}}}"#;

/// The JSON check's body fragment: an object with both fields, as Ask asks it (`ask.rs`'s
/// `SYSTEM_PROMPT`).
const JSON_CHECK: &str = r#"{"response_format": {"type": "json_schema", "json_schema": {"name": "answer", "schema": {"type": "object", "properties": {"sql": {"type": "string"}, "sentence": {"type": "string"}}, "required": ["sql", "sentence"]}}}}"#;

/// Record the plain chat check as one `model_call` row (design nova#890, slice 1). Best
/// effort: an endpoint that answered, refused or failed still gets its row, and a failed
/// insert is a log line, never a probe failure. `usage` is the answer body's `usage` object
/// when the endpoint sent one; `answer` is its content.
async fn note(
    db: Option<&sqlx::PgPool>,
    name: &str,
    model: &str,
    latency_ms: u64,
    outcome: &str,
    usage: Option<&Value>,
    answer: Option<&str>,
) {
    let Some(pool) = db else {
        return;
    };
    let call = crate::model_calls::Call {
        sub: "nova",
        group: None,
        feature: "probe",
        endpoint: name,
        model,
        tokens: crate::model_calls::tokens(usage, CHAT_PROMPT, answer),
        latency_ms,
        outcome,
        prompt: CHAT_PROMPT,
        answer,
    };
    if let Err(e) = crate::model_calls::record(pool, &call).await {
        warn!(endpoint = %name, error = %e, "model probe: the call record failed");
    }
}

/// Probe one endpoint: the three measured calls, in order, each one's failure not stopping
/// the next. Never panics; never carries the key or the URL anywhere.
pub(crate) async fn probe(
    client: &reqwest::Client,
    name: &str,
    url: &str,
    model: &str,
    key: Option<&str>,
    db: Option<&sqlx::PgPool>,
) -> Outcome {
    let base = base_url(url);
    let checked_at = now().to_rfc3339_opts(SecondsFormat::Secs, true);
    let mut outcome = Outcome {
        reachable: None,
        tool_calling: None,
        json_output: None,
        context_tokens: None,
        checked_at,
        message: None,
    };

    // (a) The context window, when the server names it (llama.cpp answers `meta.n_ctx`).
    // Never a reason to fail the probe.
    let mut request = client.get(format!("{base}/models")).timeout(MODELS_TIMEOUT);
    if let Some(key) = key {
        request = request.bearer_auth(key);
    }
    if let Ok(response) = request.send().await
        && response.status().is_success()
        && let Ok(body) = response.json::<Value>().await
    {
        outcome.context_tokens = body.pointer("/data/0/meta/n_ctx").and_then(Value::as_i64);
    }

    // (b) Does it answer at all? Everything after this is pointless when it does not.
    let plain = Chat {
        base_url: &base,
        model,
        key,
        messages: messages(),
        extra: json!({}),
    };
    let started = std::time::Instant::now();
    match chat(client, &plain).await {
        Ok(Answer {
            content,
            usage,
            latency_ms,
            ..
        }) => {
            outcome.reachable = Some(true);
            note(
                db,
                name,
                model,
                latency_ms,
                "ok",
                usage.as_ref(),
                Some(&content),
            )
            .await;
        }
        Err(ChatError::Refused(message)) => {
            outcome.reachable = Some(false);
            outcome.message = Some(message);
            let elapsed = started.elapsed().as_millis() as u64;
            note(db, name, model, elapsed, "refused", None, None).await;
            return outcome;
        }
        Err(ChatError::Transport(message)) => {
            outcome.reachable = Some(false);
            outcome.message = Some(message);
            let elapsed = started.elapsed().as_millis() as u64;
            note(db, name, model, elapsed, "error", None, None).await;
            return outcome;
        }
    }

    // (c) A tool call for `sql_explain`, and (d) JSON in the shape it was asked for. A call
    // that fails carries its reason, so the status says why it is not usable.
    let mut detail: Option<String> = None;
    let mut tool_extra = fragment(TOOL_CHECK);
    let tool_call = Chat {
        base_url: &base,
        model,
        key,
        messages: tool_messages(),
        extra: tool_extra.clone(),
    };
    let mut tool_answer = chat(client, &tool_call).await;
    // Some OpenAI-compatible servers refuse `tool_choice`; a model that follows the prompt
    // still calls the tool, so the check repeats once without the field (nova#2362).
    if matches!(&tool_answer, Err(ChatError::Refused(message)) if message.to_lowercase().contains("tool_choice"))
    {
        if let Some(object) = tool_extra.as_object_mut() {
            object.remove("tool_choice");
        }
        let retried = Chat {
            base_url: &base,
            model,
            key,
            messages: tool_messages(),
            extra: tool_extra,
        };
        tool_answer = chat(client, &retried).await;
    }
    match tool_answer {
        Ok(answer) => {
            outcome.tool_calling = Some(
                answer
                    .message
                    .pointer("/tool_calls/0/function/name")
                    .and_then(Value::as_str)
                    == Some("sql_explain"),
            );
        }
        Err(ChatError::Refused(message) | ChatError::Transport(message)) => {
            outcome.tool_calling = Some(false);
            detail = Some(message);
        }
    }

    let json_call = Chat {
        base_url: &base,
        model,
        key,
        messages: messages(),
        extra: fragment(JSON_CHECK),
    };
    match chat(client, &json_call).await {
        Ok(answer) => {
            outcome.json_output = Some(matches!(
                serde_json::from_str::<Value>(&answer.content),
                Ok(Value::Object(object)) if object.contains_key("sql") && object.contains_key("sentence")
            ));
        }
        Err(ChatError::Refused(message) | ChatError::Transport(message)) => {
            outcome.json_output = Some(false);
            detail.get_or_insert(message);
        }
    }

    // One sentence naming the first failure, when there is one: the reading order the
    // caller needs, not a list of everything the model cannot do.
    let first_failure = match (outcome.tool_calling, outcome.json_output) {
        (Some(true), Some(true)) => None,
        (Some(true), _) => Some("the endpoint answers but returned no JSON"),
        _ => Some("the endpoint answers but returned no tool call"),
    };
    outcome.message = match (first_failure, detail) {
        (None, _) => None,
        (Some(sentence), None) => Some(sentence.to_string()),
        (Some(sentence), Some(detail)) => Some(format!("{sentence}: {detail}")),
    };
    outcome
}

/// The HTTP client a probe uses: the platform CA, one call's timeout. `None` would mean
/// the CA could not be loaded — the caller answers 500, never a silent skip.
pub(crate) fn http_client() -> Option<reqwest::Client> {
    match crate::add_platform_ca(reqwest::Client::builder())
        .and_then(|builder| Ok(builder.timeout(CALL_TIMEOUT).build()?))
    {
        Ok(client) => Some(client),
        Err(e) => {
            warn!(error = %e, "model probe: no HTTP client");
            None
        }
    }
}

/// `NOVA_MODEL_PROBE_SECONDS`, clamped to [`MIN_INTERVAL`]..=[`MAX_INTERVAL`]; a value that
/// is not a number is the default, so a typo cannot stop the probe.
fn interval_from_env(raw: Option<&str>) -> Duration {
    let secs = raw
        .and_then(|value| value.trim().parse::<u64>().ok())
        .map(Duration::from_secs)
        .unwrap_or(DEFAULT_INTERVAL);
    secs.clamp(
        Duration::from_secs(MIN_INTERVAL),
        Duration::from_secs(MAX_INTERVAL),
    )
}

/// Start the probe: one round per [`ROUND_EVERY`] for as long as the process runs, each round
/// probing only the endpoints that are new or older than the interval. Answers whether a task
/// was started: a Nova without a cluster client has none.
pub(crate) fn spawn_loop(state: Arc<AppState>) -> bool {
    if state.kube.is_none() {
        info!("model probe off — a ModelEndpoint's status stays as the last writer left it");
        return false;
    }
    let interval = interval_from_env(std::env::var("NOVA_MODEL_PROBE_SECONDS").ok().as_deref());
    info!(
        interval_secs = interval.as_secs(),
        round_every_secs = ROUND_EVERY.as_secs(),
        "model probe started"
    );
    tokio::spawn(async move {
        loop {
            tokio::time::sleep(ROUND_EVERY).await;
            round(&state, interval).await;
        }
    });
    true
}

/// One round: every endpoint whose status is missing or older than `max_age`, one at a time.
/// The round never ends because an endpoint is slow or dead, and never starts over because
/// the list is empty — an endpoint may be created later.
async fn round(state: &Arc<AppState>, max_age: Duration) {
    let Some(kube) = state.kube.clone() else {
        return;
    };
    let api = crate::model_endpoints::endpoints_api(kube);
    let objects = match api.list(&kube::api::ListParams::default()).await {
        Ok(objects) => objects,
        Err(e) => {
            warn!(error = %format!("{e:#}"), "model probe: the endpoint list failed — trying again next round");
            return;
        }
    };
    let client = match http_client() {
        Some(client) => client,
        None => {
            warn!("model probe: trying again next round");
            return;
        }
    };
    let now = now();
    for object in &objects {
        let name = object.metadata.name.clone().unwrap_or_default();
        if name.is_empty() {
            continue;
        }
        let checked_at = object
            .status
            .as_ref()
            .and_then(|status| status.checked_at.as_deref());
        if !needs_probe(checked_at, now, max_age) {
            continue;
        }
        let url = object.spec.url.as_str();
        let model = object.spec.model.as_str();
        if url.is_empty() || model.is_empty() {
            warn!(endpoint = %name, "model probe: no url or model — skipped");
            continue;
        }
        let key = key_for(&name);
        let outcome = probe(
            &client,
            &name,
            url,
            model,
            key.as_deref(),
            state.db.as_ref(),
        )
        .await;
        info!(
            endpoint = %name,
            reachable = ?outcome.reachable,
            tool_calling = ?outcome.tool_calling,
            json_output = ?outcome.json_output,
            "model probe: one endpoint checked"
        );
        let patch = kube::api::Patch::Merge(outcome.patch_for(object, now));
        if let Err(e) = api
            .patch_status(&name, &kube::api::PatchParams::default(), &patch)
            .await
        {
            warn!(endpoint = %name, error = %e, "model probe: the status patch failed");
        }
    }
}

/// One endpoint by name, probed now and its status patched — the body of the
/// administrator's "Probe now". Best effort: a failed patch is a log line (the next round
/// corrects it), and the slot is always released.
pub(crate) async fn probe_named(
    state: &AppState,
    object: &ModelEndpoint,
    api: &kube::api::Api<ModelEndpoint>,
) {
    let name = object.metadata.name.clone().unwrap_or_default();
    if name.is_empty() {
        return;
    }
    // Releases the slot however this task ends, including an early return.
    let _slot = Slot(name.clone());
    let Some(client) = http_client() else {
        return;
    };
    let url = object.spec.url.as_str();
    let model = object.spec.model.as_str();
    if url.is_empty() || model.is_empty() {
        warn!(endpoint = %name, "model probe: no url or model — skipped");
        return;
    }
    let key = key_for(&name);
    let outcome = probe(
        &client,
        &name,
        url,
        model,
        key.as_deref(),
        state.db.as_ref(),
    )
    .await;
    info!(
        endpoint = %name,
        reachable = ?outcome.reachable,
        tool_calling = ?outcome.tool_calling,
        json_output = ?outcome.json_output,
        "model probe: one endpoint checked"
    );
    let patch = kube::api::Patch::Merge(outcome.patch_for(object, now()));
    if let Err(e) = api
        .patch_status(&name, &kube::api::PatchParams::default(), &patch)
        .await
    {
        warn!(endpoint = %name, error = %e, "model probe: the status patch failed");
    }
}

/// The endpoints a probe is running for right now. One process, so a static: two clicks on
/// "Probe now" start one probe, and the second answer is still `202`.
static PROBING: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// Whether this call took the endpoint's slot; `finish` releases it.
pub(crate) fn try_start(name: &str) -> bool {
    let mut names = PROBING.lock().unwrap_or_else(|e| e.into_inner());
    if names.iter().any(|n| n == name) {
        return false;
    }
    names.push(name.to_string());
    true
}

/// Release the endpoint's slot. Idempotent.
pub(crate) fn finish(name: &str) {
    let mut names = PROBING.lock().unwrap_or_else(|e| e.into_inner());
    names.retain(|n| n != name);
}

/// Releases one endpoint's slot when the task that took it ends, however it ends.
struct Slot(String);

impl Drop for Slot {
    fn drop(&mut self) {
        finish(&self.0);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::{
        Json, Router,
        extract::State,
        response::IntoResponse,
        routing::{get, post},
    };
    use chrono::TimeZone;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    #[test]
    fn needs_probe_only_when_there_is_no_recent_answer() {
        let now = Utc.with_ymd_and_hms(2026, 11, 15, 12, 0, 0).unwrap();
        let day = Duration::from_secs(86_400);
        assert!(needs_probe(None, now, day));
        assert!(!needs_probe(Some("2026-11-15T11:00:00Z"), now, day));
        assert!(needs_probe(Some("2026-11-14T11:00:00Z"), now, day));
        assert!(needs_probe(Some("not a date"), now, day));
    }

    /// A transport error must not carry the endpoint's URL into `status.message`, which
    /// `GET /api/model-endpoints` serves (nova#990).
    #[tokio::test]
    async fn a_transport_error_carries_no_url() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let client = reqwest::Client::builder()
            .timeout(CALL_TIMEOUT)
            .build()
            .unwrap();
        let outcome = probe(
            &client,
            "probe-check",
            &format!("http://127.0.0.1:{port}/v1"),
            "m",
            None,
            None,
        )
        .await;
        let message = outcome.message.expect("a message");
        assert!(!message.contains("http://"), "{message}");
        assert!(!message.contains(&port.to_string()), "{message}");
    }

    /// A mock endpoint: `/models` names a context window, `/chat/completions` answers the
    /// shape the body asked for. Like a real model, it calls the tool only when the question
    /// asks for it, and only when it can call tools at all (nova#2362).
    struct Fake {
        tool_calls: bool,
        asked: Mutex<Vec<String>>,
        bodies: Mutex<Vec<Value>>,
    }

    async fn serve(tool_calls: bool) -> (String, Arc<Fake>) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let fake = Arc::new(Fake {
            tool_calls,
            asked: Mutex::new(Vec::new()),
            bodies: Mutex::new(Vec::new()),
        });
        let app = Router::new()
            .route(
                "/v1/models",
                get(|| async { Json(json!({"data": [{"id": "m", "meta": {"n_ctx": 32768}}]})) }),
            )
            .route(
                "/v1/chat/completions",
                post(|State(fake): State<Arc<Fake>>, body: String| async move {
                    let body: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
                    fake.bodies.lock().unwrap().push(body.clone());
                    // The last user message: a fake model only calls a tool the question asks for.
                    let question: String = body
                        .get("messages")
                        .and_then(Value::as_array)
                        .map(|messages| {
                            messages
                                .iter()
                                .filter_map(|message| message.get("content").and_then(Value::as_str))
                                .collect::<Vec<_>>()
                                .join(" ")
                        })
                        .unwrap_or_default();
                    if body.get("tools").is_some() {
                        fake.asked.lock().unwrap().push("tools".into());
                        if fake.tool_calls && question.contains("sql_explain") {
                            return Json(json!({"choices": [{"message": {"role": "assistant", "content": null, "tool_calls": [{"id": "1", "type": "function", "function": {"name": "sql_explain", "arguments": "{\"sql\":\"select 1\"}"}}]}}]}));
                        }
                        return Json(json!({"choices": [{"message": {"role": "assistant", "content": "I cannot call tools."}}]}));
                    }
                    if body.get("response_format").is_some() {
                        fake.asked.lock().unwrap().push("json".into());
                        return Json(json!({"choices": [{"message": {"role": "assistant", "content": "{\"sql\": \"select 1\", \"sentence\": \"one row\"}"}}]}));
                    }
                    fake.asked.lock().unwrap().push("chat".into());
                    Json(json!({"choices": [{"message": {"role": "assistant", "content": "Lakes hold water."}}]}))
                }),
            )
            .with_state(fake.clone());
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        (base, fake)
    }

    #[tokio::test]
    async fn an_endpoint_that_calls_tools_and_returns_json_reports_all_three() {
        let (base, _fake) = serve(true).await;
        let client = reqwest::Client::builder()
            .timeout(CALL_TIMEOUT)
            .build()
            .unwrap();
        let outcome = probe(
            &client,
            "probe-check",
            &format!("{base}/v1/"),
            "m",
            None,
            None,
        )
        .await;
        assert_eq!(outcome.reachable, Some(true));
        assert_eq!(outcome.tool_calling, Some(true));
        assert_eq!(outcome.json_output, Some(true));
        assert_eq!(outcome.context_tokens, Some(32_768));
        assert_eq!(outcome.message, None);
        assert!(outcome.checked_at.ends_with('Z'), "{}", outcome.checked_at);
    }

    /// The tool check must ask for the tool, or a well-behaved model answers the question
    /// instead and no endpoint is ever ready for `agents` (nova#2362).
    #[tokio::test]
    async fn the_tool_check_asks_for_the_tool_by_name() {
        let (base, fake) = serve(true).await;
        let client = reqwest::Client::builder()
            .timeout(CALL_TIMEOUT)
            .build()
            .unwrap();
        let outcome = probe(
            &client,
            "probe-check",
            &format!("{base}/v1"),
            "m",
            None,
            None,
        )
        .await;
        assert_eq!(outcome.tool_calling, Some(true));
        let bodies = fake.bodies.lock().unwrap().clone();
        let body = bodies
            .iter()
            .find(|body| body.get("tools").is_some())
            .expect("the tool check's request body");
        assert_eq!(
            body.pointer("/tool_choice/type").and_then(Value::as_str),
            Some("function"),
            "{body}"
        );
        assert_eq!(
            body.pointer("/tool_choice/function/name")
                .and_then(Value::as_str),
            Some("sql_explain"),
            "{body}"
        );
        assert_eq!(
            body.pointer("/messages/0/content").and_then(Value::as_str),
            Some(TOOL_PROMPT),
            "{body}"
        );
    }

    /// A server that refuses `tool_choice` is asked once more without it, and the answer
    /// still counts (nova#2362).
    #[tokio::test]
    async fn a_server_that_refuses_tool_choice_is_asked_again_without_it() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let bodies: Arc<Mutex<Vec<Value>>> = Arc::new(Mutex::new(Vec::new()));
        let app = Router::new()
            .route(
                "/v1/chat/completions",
                post({
                    let bodies = bodies.clone();
                    move |body: String| async move {
                        let body: Value = serde_json::from_str(&body).unwrap_or(Value::Null);
                        bodies.lock().unwrap().push(body.clone());
                        if body.get("tools").is_some()
                            && body.get("tool_choice").is_some()
                        {
                            return (
                                axum::http::StatusCode::BAD_REQUEST,
                                Json(json!({"error": {"message": "unsupported parameter: tool_choice"}})),
                            )
                                .into_response();
                        }
                        if body.get("tools").is_some() {
                            return Json(json!({"choices": [{"message": {"role": "assistant", "content": null, "tool_calls": [{"id": "1", "type": "function", "function": {"name": "sql_explain", "arguments": "{\"sql\":\"select 1\"}"}}]}}]}))
                                .into_response();
                        }
                        Json(json!({"choices": [{"message": {"role": "assistant", "content": "{\"sql\": \"select 1\", \"sentence\": \"one row\"}"}}]}))
                            .into_response()
                    }
                }),
            );
        tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
        let client = reqwest::Client::builder()
            .timeout(CALL_TIMEOUT)
            .build()
            .unwrap();
        let outcome = probe(
            &client,
            "probe-check",
            &format!("{base}/v1"),
            "m",
            None,
            None,
        )
        .await;
        assert_eq!(outcome.tool_calling, Some(true), "{:?}", outcome.message);
        let bodies = bodies.lock().unwrap().clone();
        let tool_bodies: Vec<&Value> = bodies
            .iter()
            .filter(|body| body.get("tools").is_some())
            .collect();
        assert_eq!(tool_bodies.len(), 2, "asked again without the field");
        assert!(tool_bodies[0].get("tool_choice").is_some());
        assert!(tool_bodies[1].get("tool_choice").is_none());
    }

    #[tokio::test]
    async fn a_dead_endpoint_is_unreachable_with_a_message() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let port = listener.local_addr().unwrap().port();
        drop(listener);
        let client = reqwest::Client::builder()
            .timeout(CALL_TIMEOUT)
            .build()
            .unwrap();
        let outcome = probe(
            &client,
            "probe-check",
            &format!("http://127.0.0.1:{port}/v1"),
            "m",
            None,
            None,
        )
        .await;
        assert_eq!(outcome.reachable, Some(false));
        assert!(outcome.message.is_some());
        assert_eq!(outcome.tool_calling, None);
        assert_eq!(outcome.json_output, None);
        assert!(outcome.checked_at.ends_with('Z'));
    }

    #[tokio::test]
    async fn an_answer_without_a_tool_call_is_not_tool_calling() {
        let (base, _fake) = serve(false).await;
        let client = reqwest::Client::builder()
            .timeout(CALL_TIMEOUT)
            .build()
            .unwrap();
        let outcome = probe(
            &client,
            "probe-check",
            &format!("{base}/v1"),
            "m",
            None,
            None,
        )
        .await;
        assert_eq!(outcome.reachable, Some(true));
        assert_eq!(outcome.tool_calling, Some(false));
        assert_eq!(outcome.json_output, Some(true));
        assert_eq!(
            outcome.message.as_deref(),
            Some("the endpoint answers but returned no tool call")
        );
    }

    /// Two clicks on "Probe now" start one probe, and the slot is released when it ends.
    /// Distinct names, so a parallel test run cannot collide with another test's slot.
    #[test]
    fn one_probe_per_endpoint_at_a_time() {
        let a = "probe-now-test-a";
        let b = "probe-now-test-b";
        assert!(try_start(a), "the first call takes the slot");
        assert!(
            !try_start(a),
            "the second call does not start a second probe"
        );
        assert!(try_start(b), "another endpoint has its own slot");
        finish(a);
        assert!(try_start(a), "the slot is free again");
        finish(a);
        finish(b);
        // Releasing a slot nobody holds is a no-op, and leaves the list usable.
        finish("probe-now-test-never-started");
        assert!(try_start(a));
        assert!(try_start(b));
        finish(a);
        finish(b);
    }

    /// The `Ready` condition's six cases (nova#1006). They sit in their own module so
    /// `cargo test ready_condition` names exactly this contract.
    mod ready_condition {
        use super::*;

        /// What a probe found: whether it answered, and what it can do.
        fn outcome(
            reachable: Option<bool>,
            tool_calling: Option<bool>,
            json_output: Option<bool>,
        ) -> Outcome {
            Outcome {
                reachable,
                tool_calling,
                json_output,
                context_tokens: None,
                checked_at: "2026-11-15T06:00:00Z".to_string(),
                message: None,
            }
        }

        fn purposes(list: &[&str]) -> Vec<String> {
            list.iter().map(|purpose| purpose.to_string()).collect()
        }

        fn at(hour: u32) -> DateTime<Utc> {
            Utc.with_ymd_and_hms(2026, 11, 15, hour, 0, 0).unwrap()
        }

        /// An `ask`-only endpoint answers JSON and may not call tools at all: that is Ready.
        #[test]
        fn an_ask_only_endpoint_that_answers_json_is_ready() {
            let condition = ready_condition(
                &purposes(&["ask"]),
                &outcome(Some(true), None, Some(true)),
                None,
                Some(1),
                at(6),
            );
            assert_eq!(condition["status"], json!("True"), "{condition}");
            assert_eq!(condition["type"], json!("Ready"), "{condition}");
            assert!(condition.get("reason").is_none(), "{condition}");
            assert!(condition.get("message").is_none(), "{condition}");
        }

        #[test]
        fn an_agents_endpoint_without_tool_calls_is_not_ready() {
            let condition = ready_condition(
                &purposes(&["agents"]),
                &outcome(Some(true), Some(false), Some(true)),
                None,
                Some(1),
                at(6),
            );
            assert_eq!(condition["status"], json!("False"), "{condition}");
            assert_eq!(
                condition["reason"],
                json!("ToolCallingMissing"),
                "{condition}"
            );
        }

        #[test]
        fn an_unreachable_endpoint_keeps_the_probes_message() {
            let mut probe = outcome(Some(false), None, None);
            probe.message = Some("the endpoint answered 500".to_string());
            let condition =
                ready_condition(&purposes(&["ask", "agents"]), &probe, None, Some(1), at(6));
            assert_eq!(condition["status"], json!("False"), "{condition}");
            assert_eq!(
                condition["reason"],
                json!("EndpointUnreachable"),
                "{condition}"
            );
            assert_eq!(
                condition["message"],
                json!("the endpoint answered 500"),
                "{condition}"
            );
        }

        /// An absent `spec.purposes` is the CRD's default, `["ask","agents"]`.
        #[test]
        fn no_purposes_means_both() {
            let condition = ready_condition(
                &[],
                &outcome(Some(true), None, Some(true)),
                None,
                Some(1),
                at(6),
            );
            assert_eq!(condition["status"], json!("False"), "{condition}");
            assert_eq!(
                condition["reason"],
                json!("ToolCallingMissing"),
                "{condition}"
            );
        }

        #[test]
        fn the_transition_time_survives_an_unchanged_status() {
            let previous = json!({"type": "Ready", "status": "True", "lastTransitionTime": "2026-11-15T06:00:00Z"});
            let condition = ready_condition(
                &purposes(&["ask"]),
                &outcome(Some(true), None, Some(true)),
                Some(&previous),
                Some(1),
                at(9),
            );
            assert_eq!(
                condition["lastTransitionTime"],
                json!("2026-11-15T06:00:00Z"),
                "{condition}"
            );
        }

        /// The typed object: `patch_for` reads the spec's purposes, the previous `Ready`
        /// condition and `metadata.generation`. As a `DynamicObject` the generation could
        /// never be read (`metadata` is a named field, not part of `data`), so every probe
        /// wrote `observedGeneration: null`.
        #[test]
        fn patch_for_reads_the_typed_object() {
            let object: ModelEndpoint = serde_json::from_value(json!({
                "metadata": {"name": "ernie", "generation": 7},
                "spec": {
                    "url": "https://llm.internal.example/v1",
                    "model": "m",
                    "purposes": ["ask"]
                },
                "status": {
                    "checkedAt": "2026-11-15T06:00:00Z",
                    "conditions": [{
                        "type": "Ready",
                        "status": "True",
                        "lastTransitionTime": "2026-11-15T06:00:00Z"
                    }]
                }
            }))
            .expect("a ModelEndpoint");
            let patch = outcome(Some(true), None, Some(true)).patch_for(&object, at(9));
            let condition = &patch["status"]["conditions"][0];
            assert_eq!(
                condition["observedGeneration"],
                json!(7),
                "the endpoint's generation, as the operator writes it: {condition}"
            );
            assert_eq!(
                condition["lastTransitionTime"],
                json!("2026-11-15T06:00:00Z"),
                "the typed previous condition keeps an unchanged status's time: {condition}"
            );
        }

        #[test]
        fn a_flipped_status_gets_the_new_time() {
            let previous = json!({"type": "Ready", "status": "True", "lastTransitionTime": "2026-11-15T06:00:00Z"});
            let condition = ready_condition(
                &purposes(&["ask"]),
                &outcome(Some(true), None, Some(false)),
                Some(&previous),
                Some(1),
                at(9),
            );
            assert_eq!(condition["status"], json!("False"), "{condition}");
            assert_eq!(
                condition["lastTransitionTime"],
                json!("2026-11-15T09:00:00Z"),
                "{condition}"
            );
        }
    }

    #[test]
    fn the_json_check_asks_for_the_keys_ask_parses() {
        let schema: serde_json::Value =
            serde_json::from_str(JSON_CHECK).expect("JSON_CHECK is JSON");
        let required = schema
            .pointer("/response_format/json_schema/schema/required")
            .and_then(serde_json::Value::as_array)
            .expect("the schema lists required keys");
        let names: Vec<&str> = required
            .iter()
            .filter_map(serde_json::Value::as_str)
            .collect();
        assert_eq!(names, ["sql", "sentence"]);
        // The same object Ask expects: parse_answer is the function that reads the model's answer.
        let answer = r#"{"sql": "select 1", "sentence": "one row"}"#;
        assert!(crate::ask::parse_answer(answer).is_some());
    }
}

//! The in-memory registry of Agent questions (`POST /api/ask/stream`) and the two run routes
//! (`stardelt/stardelt#3723` slice 1).
//!
//! A run lives in this process's memory only: a restart forgets it, and one replica sees only
//! its own. A finished run is kept for ten minutes after it ended, then swept away. At most
//! three runs per person may be running at once.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::{
    Json,
    extract::{Path, State},
    http::{HeaderValue, StatusCode, header},
    response::{
        IntoResponse, Response,
        sse::{Event, KeepAlive, Sse},
    },
};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use chrono::{DateTime, SecondsFormat, Utc};
use serde::Serialize;
use serde_json::{Value, json};
use tokio::sync::broadcast;

use crate::AppState;
use crate::error::Fail;

/// At most this many running Agent questions per person at once.
pub(crate) const MAX_RUNNING: usize = 3;
/// How long a finished run is kept after it ended.
const RETENTION_MINUTES: i64 = 10;
/// The longest question a run summary carries.
const MAX_SUMMARY_QUESTION: usize = 120;
/// How many live events a subscriber may fall behind before the broadcast says it lagged.
const BROADCAST_CAPACITY: usize = 256;

/// The refusal when a person already has three running Agent questions.
pub(crate) const LIMIT_REFUSAL: &str =
    "three Agent questions are already running; wait for one to finish";
/// The terminal error an abandoned run records.
pub(crate) const INTERRUPTED_ERROR: &str = "the Agent run was interrupted; ask again";

/// How a run stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunState {
    Running,
    Answered,
    Failed,
    Interrupted,
}

impl RunState {
    fn as_str(self) -> &'static str {
        match self {
            RunState::Running => "running",
            RunState::Answered => "answered",
            RunState::Failed => "failed",
            RunState::Interrupted => "interrupted",
        }
    }
}

/// One SSE event a run recorded: its name (`step`, `budget`, `answer` or `error`) and its JSON payload.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StoredEvent {
    pub(crate) event: &'static str,
    pub(crate) data: Value,
}

impl StoredEvent {
    fn is_terminal(&self) -> bool {
        matches!(self.event, "answer" | "error")
    }

    pub(crate) fn to_sse(&self) -> Result<Event, axum::Error> {
        Event::default().event(self.event).json_data(&self.data)
    }
}

/// The mutable part of a run, guarded by one lock never held across an await.
struct RunInner {
    conversation: Option<i64>,
    ended_at: Option<DateTime<Utc>>,
    state: RunState,
    events: Vec<(u64, StoredEvent)>,
}

/// One Agent question's run.
pub(crate) struct RunEntry {
    pub(crate) id: String,
    pub(crate) sub: String,
    question: String,
    /// Kept with the run for the routes' later slices; the summary does not show it yet.
    #[allow(dead_code)]
    mode: Option<String>,
    /// Kept with the run for the routes' later slices; the summary does not show it yet.
    #[allow(dead_code)]
    endpoint: Option<String>,
    pub(crate) started_at: DateTime<Utc>,
    inner: Mutex<RunInner>,
    sender: broadcast::Sender<(u64, StoredEvent)>,
}

/// What [`RunEntry::subscribe`] snapshots atomically with subscribing.
pub(crate) struct RunSubscription {
    pub(crate) rx: broadcast::Receiver<(u64, StoredEvent)>,
    pub(crate) snapshot: Vec<(u64, StoredEvent)>,
    pub(crate) finished: bool,
}

fn now() -> DateTime<Utc> {
    DateTime::<Utc>::from(std::time::SystemTime::now())
}

fn rfc3339(at: DateTime<Utc>) -> String {
    at.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn new_run_id() -> Result<String, getrandom::Error> {
    let mut bytes = [0u8; 16];
    getrandom::fill(&mut bytes)?;
    Ok(URL_SAFE_NO_PAD.encode(bytes))
}

fn cut_question(question: &str) -> String {
    question.chars().take(MAX_SUMMARY_QUESTION).collect()
}

fn push_event(
    sender: &broadcast::Sender<(u64, StoredEvent)>,
    events: &mut Vec<(u64, StoredEvent)>,
    event: &'static str,
    data: Value,
) -> StoredEvent {
    let seq = events.len() as u64 + 1;
    let stored = StoredEvent { event, data };
    events.push((seq, stored.clone()));
    let _ = sender.send((seq, stored.clone()));
    stored
}

impl RunEntry {
    pub(crate) fn new(
        id: String,
        sub: String,
        question: String,
        mode: Option<String>,
        endpoint: Option<String>,
        started_at: DateTime<Utc>,
        conversation: Option<i64>,
    ) -> Self {
        let (sender, _) = broadcast::channel(BROADCAST_CAPACITY);
        Self {
            id,
            sub,
            question,
            mode,
            endpoint,
            started_at,
            inner: Mutex::new(RunInner {
                conversation,
                ended_at: None,
                state: RunState::Running,
                events: Vec::new(),
            }),
            sender,
        }
    }

    #[cfg(test)]
    pub(crate) fn id(&self) -> &str {
        &self.id
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, RunInner> {
        self.inner
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    pub(crate) fn state(&self) -> RunState {
        self.lock().state
    }

    #[cfg(test)]
    pub(crate) fn conversation(&self) -> Option<i64> {
        self.lock().conversation
    }

    #[cfg(test)]
    pub(crate) fn ended_at(&self) -> Option<DateTime<Utc>> {
        self.lock().ended_at
    }

    /// Marks the run answered, remembers the answer's conversation when it names one, and
    /// records and broadcasts the terminal `answer` event under the lock.
    pub(crate) fn complete_answered(
        &self,
        conversation: Option<i64>,
        answer: Value,
    ) -> Option<StoredEvent> {
        let mut inner = self.lock();
        if inner.state != RunState::Running {
            return None;
        }
        if conversation.is_some() {
            inner.conversation = conversation;
        }
        inner.state = RunState::Answered;
        inner.ended_at = Some(now());
        Some(push_event(
            &self.sender,
            &mut inner.events,
            "answer",
            answer,
        ))
    }

    /// Marks the run failed and records and broadcasts the terminal `error` event.
    pub(crate) fn complete_failed(&self, error: Value) -> Option<StoredEvent> {
        let mut inner = self.lock();
        if inner.state != RunState::Running {
            return None;
        }
        inner.state = RunState::Failed;
        inner.ended_at = Some(now());
        Some(push_event(&self.sender, &mut inner.events, "error", error))
    }

    /// Records and broadcasts one `step` event.
    pub(crate) fn record_step(&self, step: Value) -> StoredEvent {
        let mut inner = self.lock();
        push_event(&self.sender, &mut inner.events, "step", step)
    }

    /// Records and broadcasts one non-terminal `budget` event.
    pub(crate) fn record_budget(&self, budget: Value) -> StoredEvent {
        let mut inner = self.lock();
        push_event(&self.sender, &mut inner.events, "budget", budget)
    }

    /// The guard's terminal event: only an entry still running is interrupted.
    fn mark_interrupted(&self) {
        let mut inner = self.lock();
        if inner.state != RunState::Running {
            return;
        }
        inner.state = RunState::Interrupted;
        inner.ended_at = Some(now());
        push_event(
            &self.sender,
            &mut inner.events,
            "error",
            json!({ "error": INTERRUPTED_ERROR, "status": 500 }),
        );
    }

    /// The very first frame of a live stream: the run's id, conversation and start time.
    /// Never recorded for replay.
    pub(crate) fn run_event(&self) -> Event {
        let conversation = self.lock().conversation;
        let data = json!({
            "id": self.id,
            "conversation": conversation,
            "startedAt": rfc3339(self.started_at),
        });
        Event::default()
            .event("run")
            .json_data(data)
            .unwrap_or_else(|_| Event::default())
    }

    /// Subscribes first and then snapshots the recorded events, so no recorded event is lost
    /// between the two.
    pub(crate) fn subscribe(&self) -> RunSubscription {
        let inner = self.lock();
        let rx = self.sender.subscribe();
        RunSubscription {
            rx,
            snapshot: inner.events.clone(),
            finished: inner.state != RunState::Running,
        }
    }

    fn events_since(&self, last_seq: u64) -> Vec<(u64, StoredEvent)> {
        self.lock()
            .events
            .iter()
            .filter(|(seq, _)| *seq > last_seq)
            .cloned()
            .collect()
    }

    fn retainable(&self, now: DateTime<Utc>) -> bool {
        let inner = self.lock();
        match inner.ended_at {
            Some(ended_at) => ended_at >= now - chrono::Duration::minutes(RETENTION_MINUTES),
            None => true,
        }
    }

    fn summary(&self) -> AskRunSummary {
        let inner = self.lock();
        let step_count = inner
            .events
            .iter()
            .filter(|(_, event)| event.event == "step")
            .count();
        AskRunSummary {
            id: self.id.clone(),
            conversation: inner.conversation,
            question: cut_question(&self.question),
            state: inner.state.as_str().to_string(),
            started_at: rfc3339(self.started_at),
            ended_at: inner.ended_at.map(rfc3339),
            step_count,
        }
    }
}

/// Marks a still-running entry interrupted when its task panics, is cancelled or aborted.
pub(crate) struct RunGuard {
    entry: Arc<RunEntry>,
}

impl RunGuard {
    pub(crate) fn new(entry: Arc<RunEntry>) -> Self {
        Self { entry }
    }
}

impl Drop for RunGuard {
    fn drop(&mut self) {
        self.entry.mark_interrupted();
    }
}

/// Why a new run was not registered.
#[derive(Debug)]
pub(crate) enum RegisterError {
    LimitReached,
    NoRandomness,
}

/// The in-memory run registry: entries by id, plus one lock for sweeps and the running limit.
#[derive(Default)]
pub(crate) struct AskRuns {
    entries: Mutex<HashMap<String, Arc<RunEntry>>>,
    /// Task continuations keyed by the pending action id (kept in memory only).
    continuations: Mutex<HashMap<String, crate::ask::PendingContinuation>>,
}

impl AskRuns {
    pub(crate) fn new() -> Self {
        Self::default()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, HashMap<String, Arc<RunEntry>>> {
        self.entries
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn sweep_locked(entries: &mut HashMap<String, Arc<RunEntry>>, now: DateTime<Utc>) {
        entries.retain(|_, entry| entry.retainable(now));
    }

    /// Drops every entry whose `ended_at` is more than ten minutes old; running entries never
    /// expire.
    #[cfg(test)]
    pub(crate) fn sweep(&self) {
        let mut entries = self.lock();
        Self::sweep_locked(&mut entries, now());
    }

    /// Atomically checks the caller's running limit and inserts a new running entry.
    pub(crate) fn try_register(
        &self,
        sub: &str,
        question: &str,
        mode: Option<String>,
        endpoint: Option<String>,
        conversation: Option<i64>,
    ) -> Result<Arc<RunEntry>, RegisterError> {
        let mut entries = self.lock();
        let now = now();
        Self::sweep_locked(&mut entries, now);
        let running = entries
            .values()
            .filter(|entry| entry.sub == sub && entry.state() == RunState::Running)
            .count();
        if running >= MAX_RUNNING {
            return Err(RegisterError::LimitReached);
        }
        let id = loop {
            let id = new_run_id().map_err(|_| RegisterError::NoRandomness)?;
            if !entries.contains_key(&id) {
                break id;
            }
        };
        let entry = Arc::new(RunEntry::new(
            id,
            sub.to_string(),
            question.to_string(),
            mode,
            endpoint,
            now,
            conversation,
        ));
        entries.insert(entry.id.clone(), Arc::clone(&entry));
        Ok(entry)
    }

    /// Registers a continuation run without the three-running limit: approval continues the task.
    pub(crate) fn register_continuation(
        &self,
        sub: &str,
        question: &str,
        mode: Option<String>,
        endpoint: Option<String>,
        conversation: Option<i64>,
    ) -> Result<Arc<RunEntry>, RegisterError> {
        {
            let mut continuations = self.continuations();
            Self::sweep_continuations_locked(&mut continuations, now());
        }
        let mut entries = self.lock();
        let now = now();
        Self::sweep_locked(&mut entries, now);
        let id = loop {
            let id = new_run_id().map_err(|_| RegisterError::NoRandomness)?;
            if !entries.contains_key(&id) {
                break id;
            }
        };
        let entry = Arc::new(RunEntry::new(
            id,
            sub.to_string(),
            question.to_string(),
            mode,
            endpoint,
            now,
            conversation,
        ));
        entries.insert(entry.id.clone(), Arc::clone(&entry));
        Ok(entry)
    }

    fn continuations(
        &self,
    ) -> std::sync::MutexGuard<'_, HashMap<String, crate::ask::PendingContinuation>> {
        self.continuations
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    fn continuation_expired(
        continuation: &crate::ask::PendingContinuation,
        now: DateTime<Utc>,
    ) -> bool {
        DateTime::parse_from_rfc3339(&continuation.pending.expires_at)
            .map(|expires| expires.with_timezone(&Utc) <= now)
            .unwrap_or(true)
    }

    fn sweep_continuations_locked(
        continuations: &mut HashMap<String, crate::ask::PendingContinuation>,
        now: DateTime<Utc>,
    ) {
        continuations.retain(|_, continuation| !Self::continuation_expired(continuation, now));
    }

    /// Remembers the task continuation a pending plan can resume from.
    pub(crate) fn remember_continuation(
        &self,
        action_id: &str,
        continuation: crate::ask::PendingContinuation,
    ) {
        let mut continuations = self.continuations();
        Self::sweep_continuations_locked(&mut continuations, now());
        continuations.insert(action_id.to_string(), continuation);
    }

    /// Takes the caller's continuation for `action_id`; an approval resumes it once.
    pub(crate) fn take_continuation(
        &self,
        action_id: &str,
        sub: &str,
    ) -> Option<crate::ask::PendingContinuation> {
        let mut continuations = self.continuations();
        Self::sweep_continuations_locked(&mut continuations, now());
        match continuations.remove(action_id) {
            Some(continuation) if continuation.sub == sub => Some(continuation),
            _ => None,
        }
    }

    /// Drops the continuation for `action_id`; a rejection ends the task.
    pub(crate) fn forget_continuation(&self, action_id: &str) {
        self.continuations().remove(action_id);
    }

    /// The caller's running runs and those ended in the last ten minutes, newest start first.
    pub(crate) fn list(&self, sub: &str) -> Vec<AskRunSummary> {
        {
            let mut continuations = self.continuations();
            Self::sweep_continuations_locked(&mut continuations, now());
        }
        let mut entries = self.lock();
        let now = now();
        Self::sweep_locked(&mut entries, now);
        let cutoff = now - chrono::Duration::minutes(RETENTION_MINUTES);
        let mut runs: Vec<Arc<RunEntry>> = entries
            .values()
            .filter(|entry| {
                entry.sub == sub
                    && entry
                        .lock()
                        .ended_at
                        .is_none_or(|ended_at| ended_at >= cutoff)
            })
            .cloned()
            .collect();
        runs.sort_by(|a, b| {
            b.started_at
                .cmp(&a.started_at)
                .then_with(|| b.id.cmp(&a.id))
        });
        runs.into_iter().map(|entry| entry.summary()).collect()
    }

    /// One of the caller's runs, or `None` when it is missing, expired or another person's.
    pub(crate) fn get(&self, id: &str, sub: &str) -> Option<Arc<RunEntry>> {
        let mut entries = self.lock();
        Self::sweep_locked(&mut entries, now());
        entries.get(id).filter(|entry| entry.sub == sub).cloned()
    }

    /// Test-only constructor: inserts an entry with a chosen id, sub, state and events, with
    /// no model. Events get sequence numbers 1.. in order.
    #[cfg(test)]
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn insert_for_test(
        &self,
        id: &str,
        sub: &str,
        state: RunState,
        conversation: Option<i64>,
        question: &str,
        started_at: DateTime<Utc>,
        ended_at: Option<DateTime<Utc>>,
        events: Vec<StoredEvent>,
    ) -> Arc<RunEntry> {
        let (sender, _) = broadcast::channel(BROADCAST_CAPACITY);
        let numbered: Vec<(u64, StoredEvent)> = events
            .into_iter()
            .enumerate()
            .map(|(index, event)| (index as u64 + 1, event))
            .collect();
        let entry = Arc::new(RunEntry {
            id: id.to_string(),
            sub: sub.to_string(),
            question: question.to_string(),
            mode: None,
            endpoint: None,
            started_at,
            inner: Mutex::new(RunInner {
                conversation,
                ended_at,
                state,
                events: numbered,
            }),
            sender,
        });
        self.lock().insert(id.to_string(), Arc::clone(&entry));
        entry
    }
}

/// One run in `GET /api/ask/runs`.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub(crate) struct AskRunSummary {
    /// The run's id: `GET /api/ask/runs/{id}/events` takes it.
    pub id: String,
    /// The Ask conversation the run belongs to; `null` until the answer stored one.
    pub conversation: Option<i64>,
    /// The question, cut at 120 characters.
    pub question: String,
    /// `running`, `answered`, `failed` or `interrupted`.
    pub state: String,
    /// When the run started, in UTC.
    pub started_at: String,
    /// When it ended, in UTC; `null` while running.
    pub ended_at: Option<String>,
    /// How many `step` events the run recorded.
    pub step_count: usize,
}

/// `GET /api/ask/runs` body.
#[derive(Serialize, utoipa::ToSchema)]
pub(crate) struct AskRunsResponse {
    /// The caller's running and recently finished runs, newest `startedAt` first.
    pub runs: Vec<AskRunSummary>,
}

fn no_store(mut response: Response) -> Response {
    response
        .headers_mut()
        .insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    response
}

fn fail(status: StatusCode, message: impl Into<String>) -> Response {
    no_store(Fail::new(status, message).into_response())
}

/// `GET /api/ask/runs` — the caller's running and recently finished Agent runs.
#[utoipa::path(
    get,
    operation_id = "ask_runs_list",
    path = "/api/ask/runs",
    tag = "public",
    description = "The caller's own Agent runs still running and those that ended in the last 10 minutes, newest `startedAt` first. Each carries its id, conversation (`null` until known), question cut at 120 characters, `state` (`running`, `answered`, `failed` or `interrupted`), start and end times in UTC and its `stepCount`. Nobody else's runs are listed. A person may have at most three running Agent questions at once: the fourth `POST /api/ask/stream` is a `429` `three Agent questions are already running; wait for one to finish`. Finished runs are kept for 10 minutes in this process's memory. Every answer carries `Cache-Control: no-store`.",
    responses(
        (status = 200, description = "The caller's running and recently finished runs, newest first", body = AskRunsResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
) -> Response {
    let sub = crate::ask::caller_sub(&state, caller.as_ref());
    let runs = state.ask_runs.list(&sub);
    no_store((StatusCode::OK, Json(AskRunsResponse { runs })).into_response())
}

/// `GET /api/ask/runs/{id}/events` — reattach to one run as SSE.
#[utoipa::path(
    get,
    operation_id = "ask_run_events",
    path = "/api/ask/runs/{id}/events",
    tag = "public",
    description = "Reattaches to one of the caller's own Agent runs as a `text/event-stream`: it first emits every event the run has recorded in order — `step` with one `AskStep`, `budget` with one `TaskBudgetStatus`, then the terminal `answer` with the `AskAnswer` or `error` with `{\"error\": ..., \"status\": ...}` — then live events until the terminal one, and closes. A finished run replays its recorded events and closes; there is no `run` event on reattach. A missing id, an expired run (kept 10 minutes after it ended) and another person's run all answer `404` `{\"error\":\"no such Agent run\"}`. A keep-alive comment goes out every 15 seconds and every answer carries `Cache-Control: no-store`.",
    params(("id" = String, Path, description = "The run id, from POST /api/ask/stream's first `run` event or GET /api/ask/runs")),
    responses(
        (status = 200, description = "The recorded events in order, then live events, ending after the terminal event", body = String, content_type = "text/event-stream"),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such Agent run belongs to the caller", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn events(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Path(id): Path<String>,
) -> Response {
    let sub = crate::ask::caller_sub(&state, caller.as_ref());
    let Some(entry) = state.ask_runs.get(&id, &sub) else {
        return fail(StatusCode::NOT_FOUND, "no such Agent run");
    };
    let subscription = entry.subscribe();
    let stream = replay_stream(entry, subscription);
    no_store(
        Sse::new(stream)
            .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
            .into_response(),
    )
}

struct ReplayState {
    entry: Arc<RunEntry>,
    rx: broadcast::Receiver<(u64, StoredEvent)>,
    pending: VecDeque<(u64, StoredEvent)>,
    last_seq: u64,
    finished: bool,
}

fn replay_stream(
    entry: Arc<RunEntry>,
    subscription: RunSubscription,
) -> impl futures::Stream<Item = Result<Event, std::convert::Infallible>> {
    let state = ReplayState {
        entry,
        rx: subscription.rx,
        pending: subscription.snapshot.into(),
        last_seq: 0,
        finished: subscription.finished,
    };
    futures::stream::unfold(state, |mut state| async move {
        loop {
            if let Some((seq, event)) = state.pending.pop_front() {
                if seq <= state.last_seq {
                    continue;
                }
                state.last_seq = seq;
                if event.is_terminal() {
                    state.finished = true;
                }
                let Ok(sse) = event.to_sse() else {
                    continue;
                };
                return Some((Ok::<_, std::convert::Infallible>(sse), state));
            }
            if state.finished {
                return None;
            }
            match state.rx.recv().await {
                Ok((seq, event)) => {
                    if seq <= state.last_seq {
                        continue;
                    }
                    if seq != state.last_seq + 1 {
                        for item in state.entry.events_since(state.last_seq) {
                            state.pending.push_back(item);
                        }
                        continue;
                    }
                    state.pending.push_back((seq, event));
                }
                Err(broadcast::error::RecvError::Lagged(_)) => {
                    for item in state.entry.events_since(state.last_seq) {
                        state.pending.push_back(item);
                    }
                }
                Err(broadcast::error::RecvError::Closed) => return None,
            }
        }
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::{Identity, Principal};
    use axum::{Router, body::Body, http::Request, routing::get};
    use tower::ServiceExt;

    fn principal(sub: &str) -> Principal {
        Principal {
            identity: Identity {
                sub: sub.into(),
                display_name: sub.into(),
                email: None,
                name: None,
                groups: vec![],
                roles: vec![],
                groups_overage: false,
                is_admin: false,
            },
            via: "session",
            access_token: None,
            client_id: None,
        }
    }

    fn ago(seconds: i64) -> DateTime<Utc> {
        now() - chrono::Duration::seconds(seconds)
    }

    fn runs_app(state: Arc<AppState>, sub: &str) -> Router {
        Router::new()
            .route("/api/ask/runs", get(list))
            .route("/api/ask/runs/{id}/events", get(events))
            .with_state(state)
            .layer(axum::Extension(principal(sub)))
    }

    async fn body_text(response: Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 24)
            .await
            .expect("a response body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    fn sse_events(text: &str) -> Vec<(String, Value)> {
        let mut out = Vec::new();
        for frame in text.split("\n\n") {
            let mut name = None;
            let mut data = Vec::new();
            for line in frame.lines() {
                if let Some(value) = line.strip_prefix("event: ") {
                    name = Some(value.to_string());
                } else if let Some(value) = line.strip_prefix("data: ") {
                    data.push(value);
                }
            }
            if let Some(name) = name {
                let payload = serde_json::from_str(&data.join("\n")).unwrap_or(Value::Null);
                out.push((name, payload));
            }
        }
        out
    }

    fn step(summary: &str) -> StoredEvent {
        StoredEvent {
            event: "step",
            data: json!({
                "tool": "sql_read",
                "arguments": {"sql": "SELECT 1"},
                "summary": summary,
                "rows": null,
                "columns": null,
            }),
        }
    }

    fn answer(conversation_id: Option<i64>) -> crate::ask::AskAnswer {
        crate::ask::AskAnswer {
            endpoint: "default".into(),
            model: "qwen3-4b".into(),
            tried: vec!["default".into()],
            call_id: None,
            sql: Some("SELECT 1".into()),
            sentence: "One.".into(),
            tables: Vec::new(),
            explain: "passed".into(),
            error: None,
            mode: "sql".into(),
            text: None,
            thinking: None,
            steps: Vec::new(),
            draft_sql: None,
            pending_action: None,
            budget: None,
            action_outcome: None,
            conversation_id,
        }
    }

    #[tokio::test]
    async fn list_is_owned_and_another_persons_events_are_a_404() {
        let state = crate::router_tests::test_state();
        state.ask_runs.insert_for_test(
            "run-a",
            "alice",
            RunState::Running,
            None,
            "alice's question",
            ago(30),
            None,
            Vec::new(),
        );
        state.ask_runs.insert_for_test(
            "run-b",
            "bob",
            RunState::Running,
            None,
            "bob's question",
            ago(20),
            None,
            Vec::new(),
        );

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri("/api/ask/runs")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        let runs = body["runs"].as_array().expect("a runs array");
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0]["id"], json!("run-a"));
        assert_eq!(runs[0]["state"], json!("running"));
        assert_eq!(runs[0]["conversation"], Value::Null);
        assert_eq!(runs[0]["stepCount"], json!(0));

        // Bob asking for Alice's run gets the same 404 as an unknown id.
        let response = runs_app(Arc::clone(&state), "bob")
            .oneshot(
                Request::builder()
                    .uri("/api/ask/runs/run-a/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body, json!({"error": "no such Agent run"}));

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri("/api/ask/runs/no-such-id/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body, json!({"error": "no such Agent run"}));
    }

    #[tokio::test]
    async fn the_fourth_running_run_is_a_429_and_the_limit_is_per_person() {
        let state = crate::router_tests::test_state();
        for _ in 0..3 {
            state
                .ask_runs
                .try_register("alice", "question", None, None, None)
                .expect("under the limit");
        }
        assert!(matches!(
            state
                .ask_runs
                .try_register("alice", "question", None, None, None),
            Err(RegisterError::LimitReached)
        ));

        let app_for = |sub: &str| -> Router {
            Router::new()
                .route(
                    "/api/ask/stream",
                    axum::routing::post(crate::ask::ask_stream),
                )
                .with_state(Arc::clone(&state))
                .layer(axum::Extension(principal(sub)))
        };
        let post = |uri: &str| -> Request<Body> {
            Request::builder()
                .method("POST")
                .uri(uri)
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"question": "another question"}).to_string(),
                ))
                .unwrap()
        };

        let response = app_for("alice")
            .oneshot(post("/api/ask/stream"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        assert_ne!(
            response.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/event-stream"
        );
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
            .await
            .unwrap();
        let body: Value = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(
            body,
            json!({"error": "three Agent questions are already running; wait for one to finish"})
        );
        assert_eq!(state.ask_runs.list("alice").len(), 3, "nothing was added");

        // Another person may still start a run.
        let response = app_for("bob")
            .oneshot(post("/api/ask/stream"))
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert!(
            response.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );
        let events = sse_events(&body_text(response).await);
        assert_eq!(events.first().map(|(name, _)| name.as_str()), Some("run"));
        assert_eq!(state.ask_runs.list("bob").len(), 1);
    }

    #[tokio::test]
    async fn a_finished_run_replays_its_events_in_order_and_closes() {
        let state = crate::router_tests::test_state();
        let terminal = json!({
            "endpoint": "default",
            "model": "qwen3-4b",
            "tried": ["default"],
            "callId": null,
            "sql": "SELECT 1",
            "sentence": "One.",
            "tables": [],
            "explain": "passed",
            "error": null,
            "mode": "sql",
            "text": null,
            "thinking": null,
            "steps": [],
            "conversationId": 7,
        });
        state.ask_runs.insert_for_test(
            "run-done",
            "alice",
            RunState::Answered,
            Some(7),
            "done question",
            ago(60),
            Some(ago(5)),
            vec![
                step("first"),
                step("second"),
                StoredEvent {
                    event: "answer",
                    data: terminal.clone(),
                },
            ],
        );
        state.ask_runs.insert_for_test(
            "run-failed",
            "alice",
            RunState::Failed,
            None,
            "failed question",
            ago(50),
            Some(ago(4)),
            vec![StoredEvent {
                event: "error",
                data: json!({"error": "no model", "status": 503}),
            }],
        );

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri("/api/ask/runs/run-done/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        assert!(
            response.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );
        let events = sse_events(&body_text(response).await);
        let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["step", "step", "answer"]);
        assert_eq!(events[0].1["summary"], json!("first"));
        assert_eq!(events[1].1["summary"], json!("second"));
        assert_eq!(events[2].1, terminal);

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri("/api/ask/runs/run-failed/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let events = sse_events(&body_text(response).await);
        assert_eq!(events.len(), 1);
        assert_eq!(events[0].0, "error");
        assert_eq!(events[0].1, json!({"error": "no model", "status": 503}));
    }

    #[tokio::test]
    async fn a_live_reattach_replays_then_receives_new_events_without_gaps() {
        let state = crate::router_tests::test_state();
        let entry = state.ask_runs.insert_for_test(
            "run-live",
            "alice",
            RunState::Running,
            None,
            "live question",
            ago(10),
            None,
            vec![step("recorded before reattach")],
        );
        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri("/api/ask/runs/run-live/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        // The handler subscribed before it answered, so these are live events.
        entry.record_step(json!({
            "tool": "sql_read",
            "arguments": {},
            "summary": "live after reattach",
            "rows": null,
            "columns": null,
        }));
        let terminal = json!({"endpoint": "default", "sentence": "Done.", "conversationId": 42});
        entry.complete_answered(Some(42), terminal.clone());

        let events = sse_events(&body_text(response).await);
        let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["step", "step", "answer"]);
        assert_eq!(events[0].1["summary"], json!("recorded before reattach"));
        assert_eq!(events[1].1["summary"], json!("live after reattach"));
        assert_eq!(events[2].1, terminal);

        let summary = &state.ask_runs.list("alice")[0];
        assert_eq!(summary.conversation, Some(42));
        assert_eq!(summary.state, "answered");
        assert_eq!(summary.step_count, 2);
        assert!(summary.ended_at.is_some());
    }

    #[test]
    fn sweep_drops_old_ended_runs_and_keeps_running_and_recent() {
        let registry = AskRuns::new();
        registry.insert_for_test(
            "old",
            "alice",
            RunState::Answered,
            None,
            "old",
            ago(20 * 60),
            Some(ago(11 * 60)),
            Vec::new(),
        );
        registry.insert_for_test(
            "recent",
            "alice",
            RunState::Failed,
            None,
            "recent",
            ago(6 * 60),
            Some(ago(5 * 60)),
            Vec::new(),
        );
        registry.insert_for_test(
            "running",
            "alice",
            RunState::Running,
            None,
            "running",
            ago(30 * 60),
            None,
            Vec::new(),
        );

        let listed: Vec<String> = registry
            .list("alice")
            .into_iter()
            .map(|run| run.id)
            .collect();
        assert_eq!(listed, vec!["recent".to_string(), "running".to_string()]);
        assert!(registry.get("old", "alice").is_none());
        assert!(registry.get("recent", "alice").is_some());
        assert!(
            registry.get("running", "alice").is_some(),
            "a running entry never expires, however old it started"
        );

        registry.insert_for_test(
            "older",
            "alice",
            RunState::Interrupted,
            None,
            "older",
            ago(40 * 60),
            Some(ago(12 * 60)),
            Vec::new(),
        );
        registry.sweep();
        assert!(registry.get("older", "alice").is_none());
        assert!(registry.get("running", "alice").is_some());
    }

    #[tokio::test]
    async fn the_guard_interrupts_an_abandoned_run_and_broadcasts_the_error() {
        let registry = AskRuns::new();
        let entry = registry
            .try_register("alice", "abandoned question", None, None, None)
            .expect("registered");
        let mut subscription = entry.subscribe();
        let guard = RunGuard::new(Arc::clone(&entry));
        drop(guard);

        assert_eq!(entry.state(), RunState::Interrupted);
        assert!(entry.ended_at().is_some());
        let last = entry.lock().events.last().cloned().expect("terminal event");
        assert_eq!(last.0, 1);
        assert_eq!(last.1.event, "error");
        assert_eq!(
            last.1.data,
            json!({"error": INTERRUPTED_ERROR, "status": 500})
        );
        let (seq, event) = subscription
            .rx
            .try_recv()
            .expect("the terminal error was broadcast");
        assert_eq!(seq, 1);
        assert_eq!(event, last.1);

        // Dropping a guard after a normal finish changes nothing.
        let finished = registry
            .try_register("alice", "finished question", None, None, None)
            .expect("registered");
        let guard = RunGuard::new(Arc::clone(&finished));
        finished.complete_answered(None, json!({"sentence": "ok"}));
        drop(guard);
        assert_eq!(finished.state(), RunState::Answered);
        assert_eq!(finished.lock().events.len(), 1);
    }

    #[test]
    fn questions_are_cut_at_120_characters_on_a_character_boundary() {
        let registry = AskRuns::new();
        let long = format!("{}{}{}", "ä".repeat(119), "😀", "and more");
        registry.insert_for_test(
            "cut",
            "alice",
            RunState::Running,
            None,
            &long,
            ago(1),
            None,
            Vec::new(),
        );
        let run = &registry.list("alice")[0];
        assert_eq!(run.question.chars().count(), 120);
        assert_eq!(run.question, long.chars().take(120).collect::<String>());
        assert!(run.question.ends_with('😀'));

        let short = "how many rows?";
        registry.insert_for_test(
            "short",
            "alice",
            RunState::Running,
            None,
            short,
            ago(2),
            None,
            Vec::new(),
        );
        let listed = registry.list("alice");
        assert!(
            listed
                .iter()
                .any(|run| run.id == "short" && run.question == short)
        );
    }

    #[tokio::test]
    async fn ask_stream_wiring_emits_run_first_and_updates_conversation_from_the_answer() {
        let registry = AskRuns::new();
        let entry = registry
            .try_register("alice", "wire question", Some("ask".into()), None, None)
            .expect("registered");
        let response = crate::ask::stream_run(
            Arc::clone(&entry),
            move |_report| -> crate::ask::AnswerFuture {
                Box::pin(async move { Ok(answer(Some(77))) })
            },
        );
        assert_eq!(response.status(), StatusCode::OK);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        assert!(
            response.headers()[header::CONTENT_TYPE]
                .to_str()
                .unwrap()
                .starts_with("text/event-stream")
        );
        let events = sse_events(&body_text(response).await);
        assert_eq!(events.len(), 2);
        assert_eq!(events[0].0, "run");
        assert_eq!(events[0].1["id"], json!(entry.id()));
        assert_eq!(events[0].1["conversation"], Value::Null);
        let started = events[0].1["startedAt"].as_str().expect("startedAt string");
        assert!(DateTime::parse_from_rfc3339(started).is_ok(), "{started}");
        assert_eq!(events[1].0, "answer");
        assert_eq!(events[1].1["conversationId"], json!(77));

        assert_eq!(entry.conversation(), Some(77));
        assert_eq!(entry.state(), RunState::Answered);
        assert!(entry.ended_at().is_some());
    }

    #[test]
    fn continuation_store_remembers_takes_once_and_forgets() {
        let runs = AskRuns::new();
        let make = |action_id: &str, expires_at: &str| crate::ask::PendingContinuation {
            sub: "alice".to_string(),
            group: None,
            question: "create the table".to_string(),
            conversation: Some(7),
            mode: crate::ask::AskMode::Agent,
            endpoint: "default".to_string(),
            messages: vec![json!({"role": "user", "content": "create the table"})],
            steps: Vec::new(),
            tables: Vec::new(),
            last_sql: None,
            usage: crate::ask_agent::TaskUsage::default(),
            budget: crate::ask_agent::TaskBudget::inline(),
            started_at: std::time::Instant::now(),
            pending: crate::agent_actions::PendingAction {
                id: action_id.to_string(),
                statement: String::new(),
                reason: "why".to_string(),
                expires_at: expires_at.to_string(),
                steps: Vec::new(),
            },
            send_rows: false,
            send_aggregates: false,
            send_logs: true,
        };
        let future = "2099-01-01T00:00:00Z";
        runs.remember_continuation("action-a", make("action-a", future));
        assert!(
            runs.take_continuation("action-a", "bob").is_none(),
            "another person cannot take the continuation"
        );
        runs.remember_continuation("action-a", make("action-a", future));
        assert!(runs.take_continuation("action-a", "alice").is_some());
        assert!(
            runs.take_continuation("action-a", "alice").is_none(),
            "a continuation is taken once"
        );
        runs.remember_continuation("action-b", make("action-b", future));
        runs.forget_continuation("action-b");
        assert!(
            runs.take_continuation("action-b", "alice").is_none(),
            "reject forgets the continuation"
        );
        runs.remember_continuation("action-c", make("action-c", "2000-01-01T00:00:00Z"));
        assert!(
            runs.take_continuation("action-c", "alice").is_none(),
            "an expired continuation is swept"
        );
    }

    #[test]
    fn continuation_registration_bypasses_the_running_limit() {
        let runs = AskRuns::new();
        for _ in 0..MAX_RUNNING {
            runs.try_register("alice", "question", None, None, None)
                .expect("under the limit");
        }
        assert!(matches!(
            runs.try_register("alice", "question", None, None, None),
            Err(RegisterError::LimitReached)
        ));
        assert!(
            runs.register_continuation("alice", "question", None, None, None)
                .is_ok(),
            "a continuation is registered despite the running limit"
        );
    }

    #[tokio::test]
    async fn a_budget_event_is_replayed_and_is_not_terminal() {
        let state = crate::router_tests::test_state();
        let budget = StoredEvent {
            event: "budget",
            data: json!({
                "limits": {"maxModelCalls": 16, "maxToolCalls": 24, "maxProposals": 3, "maxMinutes": 10},
                "used": {"modelCalls": 1, "toolCalls": 0, "proposals": 0, "elapsedSeconds": 0},
            }),
        };
        assert!(!budget.is_terminal(), "a budget event is not terminal");
        state.ask_runs.insert_for_test(
            "run-budget",
            "alice",
            RunState::Answered,
            Some(7),
            "budgeted question",
            ago(20),
            Some(ago(5)),
            vec![
                budget.clone(),
                step("one"),
                StoredEvent {
                    event: "answer",
                    data: json!({"conversationId": 7}),
                },
            ],
        );
        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri("/api/ask/runs/run-budget/events")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        let events = sse_events(&body_text(response).await);
        let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["budget", "step", "answer"]);
        assert_eq!(events[0].1, budget.data);
        assert_eq!(events[0].1["used"]["modelCalls"], json!(1));
    }
}

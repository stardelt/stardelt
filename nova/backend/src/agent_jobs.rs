//! Durable Agent jobs, their events and approval continuations (`stardelt/stardelt#3729`
//! slice 2, re-homing `#3723` slice 1 and `#3820`'s continuation store).
//!
//! Each `POST /api/ask/stream` question and each approved continuation is a row in
//! `agent_job`; its `step`, `budget` and terminal events are rows in `agent_job_event`; an
//! approval's continuation is a row in `agent_continuation`. List, replay and live events
//! read those rows, so a restart keeps the history (marking running jobs interrupted) and
//! any replica reads the same record.

use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Mutex, OnceLock};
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
use serde::Serialize;
use serde_json::{Value, json};
use sqlx::PgPool;
use tokio::task::AbortHandle;
use uuid::Uuid;

use crate::AppState;
use crate::error::Fail;

/// At most this many running Agent questions per person at once.
pub(crate) const MAX_RUNNING: usize = 3;
/// The longest question a run summary carries.
const MAX_SUMMARY_QUESTION: usize = 120;

/// The refusal when a person already has three running Agent questions.
pub(crate) const LIMIT_REFUSAL: &str =
    "three Agent questions are already running; wait for one to finish";
/// The terminal error an abandoned or swept run records.
pub(crate) const INTERRUPTED_ERROR: &str = "the Agent run was interrupted; ask again";
/// The terminal error a cancelled run records.
pub(crate) const CANCELLED_ERROR: &str = "the Agent run was cancelled";

/// This process's id, written as a job's `owner` so a lease is tied to one replica.
pub(crate) fn process_owner() -> &'static str {
    static OWNER: OnceLock<String> = OnceLock::new();
    OWNER.get_or_init(|| Uuid::new_v4().to_string())
}

/// How a run stands.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum RunState {
    Running,
    Answered,
    Failed,
    Interrupted,
    Cancelled,
}

impl RunState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            RunState::Running => "running",
            RunState::Answered => "answered",
            RunState::Failed => "failed",
            RunState::Interrupted => "interrupted",
            RunState::Cancelled => "cancelled",
        }
    }

    pub(crate) fn from_str(state: &str) -> Option<Self> {
        match state {
            "running" => Some(RunState::Running),
            "answered" => Some(RunState::Answered),
            "failed" => Some(RunState::Failed),
            "interrupted" => Some(RunState::Interrupted),
            "cancelled" => Some(RunState::Cancelled),
            _ => None,
        }
    }
}

/// One SSE event a run recorded: its name (`step`, `budget`, `pending`, `answer`, `error` or
/// `observation`) and its JSON payload.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct StoredEvent {
    pub(crate) event: String,
    pub(crate) data: Value,
}

impl StoredEvent {
    pub(crate) fn is_terminal(&self) -> bool {
        matches!(self.event.as_str(), "answer" | "error")
    }

    pub(crate) fn to_sse(&self) -> Result<Event, axum::Error> {
        Event::default().event(&self.event).json_data(&self.data)
    }
}

/// One freshly registered job, with what the first `run` event needs.
#[derive(Clone, Debug)]
pub(crate) struct Job {
    pub(crate) id: String,
    pub(crate) conversation: Option<i64>,
    pub(crate) started_at: String,
}

impl Job {
    /// The very first frame of a live stream: the run's id, conversation and start time.
    /// Never recorded for replay.
    pub(crate) fn run_event(&self) -> Event {
        let data = json!({
            "id": self.id,
            "conversation": self.conversation,
            "startedAt": self.started_at,
        });
        Event::default()
            .event("run")
            .json_data(data)
            .unwrap_or_else(|_| Event::default())
    }
}

fn cut_question(question: &str) -> String {
    question.chars().take(MAX_SUMMARY_QUESTION).collect()
}

/// Why a new run was not registered.
#[derive(Debug)]
pub(crate) enum RegisterError {
    LimitReached,
    Db(sqlx::Error),
}

impl From<sqlx::Error> for RegisterError {
    fn from(error: sqlx::Error) -> Self {
        RegisterError::Db(error)
    }
}

/// Why a cancel did not update a running job.
#[derive(Debug)]
pub(crate) enum CancelError {
    NotFound,
    Ended,
    Db(sqlx::Error),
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
    /// `running`, `answered`, `failed`, `interrupted` or `cancelled`.
    pub state: String,
    /// When the run started, in UTC.
    pub started_at: String,
    /// When it ended, in UTC; `null` while running.
    pub ended_at: Option<String>,
    /// How many `step` events the run recorded.
    pub step_count: usize,
    /// Where the job came from: `ui`, `mcp` or `autonomous`.
    pub origin: String,
    /// `pod` when a managed pod ran the job, `inline` otherwise.
    pub executor: String,
    /// The pending action id while the run awaits approval, `null` when none is recorded.
    pub pending_action: Option<String>,
}

/// `GET /api/ask/runs` body.
#[derive(Serialize, utoipa::ToSchema)]
pub(crate) struct AskRunsResponse {
    /// The caller's running and recently finished runs, newest `startedAt` first.
    pub runs: Vec<AskRunSummary>,
}

type JobRow = (
    String,
    Option<i64>,
    String,
    String,
    String,
    Option<String>,
    i32,
    String,
    Option<String>,
    Option<String>,
);

fn summary_from_row(row: JobRow) -> AskRunSummary {
    let (
        id,
        conversation,
        question,
        state,
        started_at,
        ended_at,
        step_count,
        origin,
        pod,
        pending_action,
    ) = row;
    AskRunSummary {
        id,
        conversation,
        question: cut_question(&question),
        state,
        started_at,
        ended_at,
        step_count: step_count.max(0) as usize,
        origin,
        executor: if pod.is_some() {
            "pod".to_string()
        } else {
            "inline".to_string()
        },
        pending_action,
    }
}

/// Drops every job that ended more than ten minutes ago (events cascade) and expired
/// continuations. Running jobs never expire.
pub(crate) async fn prune(pool: &PgPool) -> Result<u64, sqlx::Error> {
    let jobs = sqlx::query(
        "DELETE FROM agent_job \
         WHERE ended_at IS NOT NULL AND ended_at < now() - interval '10 minutes'",
    )
    .execute(pool)
    .await?;
    sqlx::query("DELETE FROM agent_continuation WHERE expires_at <= now()")
        .execute(pool)
        .await?;
    Ok(jobs.rows_affected())
}

/// Atomically checks the caller's running limit and inserts a new running job.
pub(crate) async fn register(
    pool: &PgPool,
    sub: &str,
    question: &str,
    mode: Option<String>,
    endpoint: Option<String>,
    conversation: Option<i64>,
) -> Result<Job, RegisterError> {
    register_with_origin(pool, sub, question, mode, endpoint, conversation, "ui").await
}

/// Registers a running job from a named surface (`ui`, `mcp` or `autonomous`), checking the
/// same running limit as [`register`].
pub(crate) async fn register_with_origin(
    pool: &PgPool,
    sub: &str,
    question: &str,
    mode: Option<String>,
    endpoint: Option<String>,
    conversation: Option<i64>,
    origin: &str,
) -> Result<Job, RegisterError> {
    sweep_interrupted(pool).await?;
    prune(pool).await?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(sub)
        .execute(&mut *tx)
        .await?;
    let running: i64 =
        sqlx::query_scalar("SELECT count(*) FROM agent_job WHERE sub = $1 AND state = 'running'")
            .bind(sub)
            .fetch_one(&mut *tx)
            .await?;
    if running >= MAX_RUNNING as i64 {
        tx.rollback().await?;
        return Err(RegisterError::LimitReached);
    }
    let (id, started_at, stored_conversation): (String, String, Option<i64>) =
        sqlx::query_as(
            "INSERT INTO agent_job \
             (sub, conversation_id, question, mode, endpoint, owner, heartbeat_at, origin) \
             VALUES ($1, $2, $3, $4, $5, $6, now(), $7) \
             RETURNING id::text, to_char(started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), conversation_id",
        )
        .bind(sub)
        .bind(conversation)
        .bind(question)
        .bind(mode)
        .bind(endpoint)
        .bind(process_owner())
        .bind(origin)
        .fetch_one(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(Job {
        id,
        conversation: stored_conversation,
        started_at,
    })
}

/// The `running` summary a newly registered job answers immediately.
pub(crate) fn running_summary(job: &Job, question: &str, origin: &str) -> AskRunSummary {
    AskRunSummary {
        id: job.id.clone(),
        conversation: job.conversation,
        question: cut_question(question),
        state: RunState::Running.as_str().to_string(),
        started_at: job.started_at.clone(),
        ended_at: None,
        step_count: 0,
        origin: origin.to_string(),
        executor: "inline".to_string(),
        pending_action: None,
    }
}

/// Registers a continuation job without the three-running limit: approval continues the task,
/// keeping the origin of the job that proposed it.
pub(crate) async fn register_continuation(
    pool: &PgPool,
    sub: &str,
    question: &str,
    mode: Option<String>,
    endpoint: Option<String>,
    conversation: Option<i64>,
    origin: &str,
) -> Result<Job, sqlx::Error> {
    prune(pool).await?;
    let (id, started_at, stored_conversation): (String, String, Option<i64>) =
        sqlx::query_as(
            "INSERT INTO agent_job \
             (sub, conversation_id, question, mode, endpoint, owner, heartbeat_at, origin) \
             VALUES ($1, $2, $3, $4, $5, $6, now(), $7) \
             RETURNING id::text, to_char(started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), conversation_id",
        )
        .bind(sub)
        .bind(conversation)
        .bind(question)
        .bind(mode)
        .bind(endpoint)
        .bind(process_owner())
        .bind(origin)
        .fetch_one(pool)
        .await?;
    Ok(Job {
        id,
        conversation: stored_conversation,
        started_at,
    })
}

/// Why a new pod job was not registered.
#[derive(Debug)]
pub(crate) enum PodJobError {
    /// The person already has a running pod job.
    Running,
    Db(sqlx::Error),
}

impl From<sqlx::Error> for PodJobError {
    fn from(error: sqlx::Error) -> Self {
        PodJobError::Db(error)
    }
}

fn is_unique_violation(error: &sqlx::Error) -> bool {
    error
        .as_database_error()
        .and_then(|database| database.code())
        .is_some_and(|code| code == "23505")
}

/// Registers a running pod job, refusing a person who already has one running.
pub(crate) async fn register_pod_job(
    pool: &PgPool,
    sub: &str,
    question: &str,
    endpoint: &str,
    pod: &str,
) -> Result<Job, PodJobError> {
    sweep_interrupted(pool).await?;
    prune(pool).await?;
    let mut tx = pool.begin().await?;
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
        .bind(sub)
        .execute(&mut *tx)
        .await?;
    let running: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM agent_job \
         WHERE sub = $1 AND state = 'running' AND pod IS NOT NULL",
    )
    .bind(sub)
    .fetch_one(&mut *tx)
    .await?;
    if running > 0 {
        tx.rollback().await?;
        return Err(PodJobError::Running);
    }
    let inserted: Result<(String, String, Option<i64>), sqlx::Error> = sqlx::query_as(
        "INSERT INTO agent_job \
         (sub, question, mode, endpoint, pod, owner, heartbeat_at) \
         VALUES ($1, $2, 'agent', $3, $4, $5, now()) \
         RETURNING id::text, to_char(started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), conversation_id",
    )
    .bind(sub)
    .bind(question)
    .bind(endpoint)
    .bind(pod)
    .bind(process_owner())
    .fetch_one(&mut *tx)
    .await;
    match inserted {
        Ok((id, started_at, conversation)) => {
            tx.commit().await?;
            Ok(Job {
                id,
                conversation,
                started_at,
            })
        }
        Err(error) => {
            let _ = tx.rollback().await;
            if is_unique_violation(&error) {
                Err(PodJobError::Running)
            } else {
                Err(PodJobError::Db(error))
            }
        }
    }
}

/// Refreshes a running job's heartbeat lease; an ended or missing job is left alone.
pub(crate) async fn refresh_heartbeat(pool: &PgPool, id: &str) -> Result<(), sqlx::Error> {
    if Uuid::parse_str(id).is_err() {
        return Ok(());
    }
    sqlx::query(
        "UPDATE agent_job SET heartbeat_at = now() WHERE id = $1::uuid AND state = 'running'",
    )
    .bind(id)
    .execute(pool)
    .await?;
    Ok(())
}

async fn record_event(
    pool: &PgPool,
    id: &str,
    event: &str,
    data: Value,
    increment_step: bool,
) -> Result<bool, sqlx::Error> {
    if Uuid::parse_str(id).is_err() {
        return Ok(false);
    }
    let mut tx = pool.begin().await?;
    // Lock the job row so concurrent writers get unique sequence numbers.
    let state: Option<String> =
        sqlx::query_scalar("SELECT state FROM agent_job WHERE id = $1::uuid FOR UPDATE")
            .bind(id)
            .fetch_optional(&mut *tx)
            .await?;
    let Some(state) = state else {
        tx.rollback().await?;
        return Ok(false);
    };
    if state != RunState::Running.as_str() {
        tx.rollback().await?;
        return Ok(false);
    }
    let seq: i64 = sqlx::query_scalar(
        "SELECT coalesce(max(seq), 0) + 1 FROM agent_job_event WHERE job_id = $1::uuid",
    )
    .bind(id)
    .fetch_one(&mut *tx)
    .await?;
    sqlx::query(
        "INSERT INTO agent_job_event (job_id, seq, event, data) \
         VALUES ($1::uuid, $2, $3, $4)",
    )
    .bind(id)
    .bind(seq)
    .bind(event)
    .bind(&data)
    .execute(&mut *tx)
    .await?;
    if increment_step {
        sqlx::query("UPDATE agent_job SET step_count = step_count + 1 WHERE id = $1::uuid")
            .bind(id)
            .execute(&mut *tx)
            .await?;
    }
    sqlx::query("UPDATE agent_job SET heartbeat_at = now() WHERE id = $1::uuid")
        .bind(id)
        .execute(&mut *tx)
        .await?;
    tx.commit().await?;
    Ok(true)
}

/// Records one `step` event and increments the job's `step_count`.
pub(crate) async fn record_step(pool: &PgPool, id: &str, data: Value) -> Result<bool, sqlx::Error> {
    record_event(pool, id, "step", data, true).await
}

/// Records one non-terminal `budget` event.
pub(crate) async fn record_budget(
    pool: &PgPool,
    id: &str,
    data: Value,
) -> Result<bool, sqlx::Error> {
    record_event(pool, id, "budget", data, false).await
}

async fn next_seq(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    id: &str,
) -> Result<i64, sqlx::Error> {
    sqlx::query_scalar(
        "SELECT coalesce(max(seq), 0) + 1 FROM agent_job_event WHERE job_id = $1::uuid",
    )
    .bind(id)
    .fetch_one(&mut **tx)
    .await
}

/// Marks a running job answered, stores its conversation when it names one, and appends the
/// terminal `answer` event. A job that already ended is left untouched.
pub(crate) async fn complete_answered(
    pool: &PgPool,
    id: &str,
    conversation: Option<i64>,
    payload: Value,
) -> Result<Option<StoredEvent>, sqlx::Error> {
    complete_answered_with_pending(pool, id, conversation, payload, None).await
}

/// Marks a running job answered and links the pending plan it proposed, when it proposed one.
pub(crate) async fn complete_answered_with_pending(
    pool: &PgPool,
    id: &str,
    conversation: Option<i64>,
    payload: Value,
    pending_action: Option<&str>,
) -> Result<Option<StoredEvent>, sqlx::Error> {
    if Uuid::parse_str(id).is_err() {
        return Ok(None);
    }
    let mut tx = pool.begin().await?;
    let updated: Option<String> = sqlx::query_scalar(
        "UPDATE agent_job \
         SET state = 'answered', ended_at = now(), \
             conversation_id = COALESCE($2, conversation_id), \
             pending_action = COALESCE($3::uuid, pending_action) \
         WHERE id = $1::uuid AND state = 'running' \
         RETURNING id::text",
    )
    .bind(id)
    .bind(conversation)
    .bind(pending_action)
    .fetch_optional(&mut *tx)
    .await?;
    if updated.is_none() {
        tx.rollback().await?;
        return Ok(None);
    }
    let seq = next_seq(&mut tx, id).await?;
    sqlx::query(
        "INSERT INTO agent_job_event (job_id, seq, event, data) \
         VALUES ($1::uuid, $2, 'answer', $3)",
    )
    .bind(id)
    .bind(seq)
    .bind(&payload)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(StoredEvent {
        event: "answer".to_string(),
        data: payload,
    }))
}

/// Marks a running job failed and appends the terminal `error` event.
pub(crate) async fn complete_failed(
    pool: &PgPool,
    id: &str,
    error: Value,
) -> Result<Option<StoredEvent>, sqlx::Error> {
    if Uuid::parse_str(id).is_err() {
        return Ok(None);
    }
    let mut tx = pool.begin().await?;
    let updated: Option<String> = sqlx::query_scalar(
        "UPDATE agent_job SET state = 'failed', ended_at = now() \
         WHERE id = $1::uuid AND state = 'running' \
         RETURNING id::text",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    if updated.is_none() {
        tx.rollback().await?;
        return Ok(None);
    }
    let seq = next_seq(&mut tx, id).await?;
    sqlx::query(
        "INSERT INTO agent_job_event (job_id, seq, event, data) \
         VALUES ($1::uuid, $2, 'error', $3)",
    )
    .bind(id)
    .bind(seq)
    .bind(&error)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(Some(StoredEvent {
        event: "error".to_string(),
        data: error,
    }))
}

/// Marks a still-running job interrupted and appends the terminal error event.
pub(crate) async fn mark_interrupted(pool: &PgPool, id: &str) -> Result<bool, sqlx::Error> {
    if Uuid::parse_str(id).is_err() {
        return Ok(false);
    }
    let mut tx = pool.begin().await?;
    let updated: Option<String> = sqlx::query_scalar(
        "UPDATE agent_job SET state = 'interrupted', ended_at = now() \
         WHERE id = $1::uuid AND state = 'running' \
         RETURNING id::text",
    )
    .bind(id)
    .fetch_optional(&mut *tx)
    .await?;
    if updated.is_none() {
        tx.rollback().await?;
        return Ok(false);
    }
    let seq = next_seq(&mut tx, id).await?;
    let data = json!({ "error": INTERRUPTED_ERROR, "status": 500 });
    sqlx::query(
        "INSERT INTO agent_job_event (job_id, seq, event, data) \
         VALUES ($1::uuid, $2, 'error', $3)",
    )
    .bind(id)
    .bind(seq)
    .bind(&data)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// Startup sweep: every running job is marked interrupted with its terminal error event.
pub(crate) async fn sweep_interrupted(pool: &PgPool) -> Result<u64, sqlx::Error> {
    let data = json!({ "error": INTERRUPTED_ERROR, "status": 500 });
    let done = sqlx::query(
        "WITH swept AS ( \
             UPDATE agent_job SET state = 'interrupted', ended_at = now() \
             WHERE state = 'running' \
               AND (heartbeat_at IS NULL OR heartbeat_at < now() - interval '60 seconds') \
             RETURNING id \
         ) \
         INSERT INTO agent_job_event (job_id, seq, event, data) \
         SELECT s.id, \
                coalesce((SELECT max(e.seq) FROM agent_job_event e WHERE e.job_id = s.id), 0) + 1, \
                'error', $1 \
         FROM swept s",
    )
    .bind(&data)
    .execute(pool)
    .await?;
    Ok(done.rows_affected())
}

/// Cancels one of the caller's running jobs and appends the terminal error event. Foreign or
/// missing ids are `NotFound`; an owned job that already ended is `Ended`.
pub(crate) async fn cancel_job(
    pool: &PgPool,
    id: &str,
    sub: &str,
) -> Result<AskRunSummary, CancelError> {
    let Ok(uuid) = Uuid::parse_str(id) else {
        return Err(CancelError::NotFound);
    };
    let id = uuid.to_string();
    let mut tx = pool.begin().await.map_err(CancelError::Db)?;
    let row: Option<JobRow> = sqlx::query_as(
        "UPDATE agent_job SET state = 'cancelled', ended_at = now() \
         WHERE id = $1::uuid AND sub = $2 AND state = 'running' \
         RETURNING id::text, conversation_id, question, state, to_char(started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), to_char(ended_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), step_count, origin, pod, pending_action::text",
    )
    .bind(&id)
    .bind(sub)
    .fetch_optional(&mut *tx)
    .await
    .map_err(CancelError::Db)?;
    let Some(row) = row else {
        let state: Option<String> =
            sqlx::query_scalar("SELECT state FROM agent_job WHERE id = $1::uuid AND sub = $2")
                .bind(&id)
                .bind(sub)
                .fetch_optional(&mut *tx)
                .await
                .map_err(CancelError::Db)?;
        tx.rollback().await.map_err(CancelError::Db)?;
        return match state {
            Some(_) => Err(CancelError::Ended),
            None => Err(CancelError::NotFound),
        };
    };
    let seq = next_seq(&mut tx, &id).await.map_err(CancelError::Db)?;
    let data = json!({ "error": CANCELLED_ERROR, "status": 409 });
    sqlx::query(
        "INSERT INTO agent_job_event (job_id, seq, event, data) \
         VALUES ($1::uuid, $2, 'error', $3)",
    )
    .bind(&id)
    .bind(seq)
    .bind(&data)
    .execute(&mut *tx)
    .await
    .map_err(CancelError::Db)?;
    tx.commit().await.map_err(CancelError::Db)?;
    let cancelled = StoredEvent {
        event: "error".to_string(),
        data,
    };
    let sender = live_sender(&id);
    live_abort(&id);
    if let Some(sse) = sender
        && let Ok(event) = cancelled.to_sse()
    {
        let _ = sse.send(event).await;
    }
    Ok(summary_from_row(row))
}

/// The caller's running jobs and those ended in the last ten minutes, newest start first.
pub(crate) async fn list_jobs(pool: &PgPool, sub: &str) -> Result<Vec<AskRunSummary>, sqlx::Error> {
    sweep_interrupted(pool).await?;
    prune(pool).await?;
    let rows: Vec<JobRow> = sqlx::query_as(
        "SELECT id::text, conversation_id, question, state, to_char(started_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), to_char(ended_at AT TIME ZONE 'UTC', 'YYYY-MM-DD\"T\"HH24:MI:SS\"Z\"'), step_count, origin, pod, pending_action::text \
         FROM agent_job \
         WHERE sub = $1 \
           AND (state = 'running' OR ended_at >= now() - interval '10 minutes') \
         ORDER BY started_at DESC, id DESC",
    )
    .bind(sub)
    .fetch_all(pool)
    .await?;
    Ok(rows.into_iter().map(summary_from_row).collect())
}

/// The caller's visible job state: `None` when missing, foreign or ended over ten minutes ago.
pub(crate) async fn job_state(
    pool: &PgPool,
    id: &str,
    sub: &str,
) -> Result<Option<RunState>, sqlx::Error> {
    if Uuid::parse_str(id).is_err() {
        return Ok(None);
    }
    let state: Option<String> = sqlx::query_scalar(
        "SELECT state FROM agent_job \
         WHERE id = $1::uuid AND sub = $2 \
           AND (state = 'running' OR ended_at >= now() - interval '10 minutes')",
    )
    .bind(id)
    .bind(sub)
    .fetch_optional(pool)
    .await?;
    Ok(state.as_deref().and_then(RunState::from_str))
}

/// The caller's recorded events after `last_seq`, in sequence order.
pub(crate) async fn job_events_since(
    pool: &PgPool,
    id: &str,
    sub: &str,
    last_seq: i64,
) -> Result<Vec<(i64, StoredEvent)>, sqlx::Error> {
    if Uuid::parse_str(id).is_err() {
        return Ok(Vec::new());
    }
    let rows: Vec<(i64, String, Value)> = sqlx::query_as(
        "SELECT e.seq, e.event, e.data \
         FROM agent_job_event e JOIN agent_job j ON j.id = e.job_id \
         WHERE e.job_id = $1::uuid AND j.sub = $2 AND e.seq > $3 \
         ORDER BY e.seq",
    )
    .bind(id)
    .bind(sub)
    .bind(last_seq)
    .fetch_all(pool)
    .await?;
    Ok(rows
        .into_iter()
        .map(|(seq, event, data)| (seq, StoredEvent { event, data }))
        .collect())
}

/// One pod job's state a proposal route checks, or `None` when no job has that id.
#[derive(Clone, Debug)]
pub(crate) struct PodJobInfo {
    pub(crate) sub: String,
    pub(crate) pod: Option<String>,
    pub(crate) state: String,
    pub(crate) endpoint: Option<String>,
}

/// Reads one job's owner, pod, state and endpoint.
pub(crate) async fn pod_job(pool: &PgPool, id: &str) -> Result<Option<PodJobInfo>, sqlx::Error> {
    if Uuid::parse_str(id).is_err() {
        return Ok(None);
    }
    type PodJobRow = (String, Option<String>, String, Option<String>);
    let row: Option<PodJobRow> =
        sqlx::query_as("SELECT sub, pod, state, endpoint FROM agent_job WHERE id = $1::uuid")
            .bind(id)
            .fetch_optional(pool)
            .await?;
    Ok(row.map(|(sub, pod, state, endpoint)| PodJobInfo {
        sub,
        pod,
        state,
        endpoint,
    }))
}

/// The number of plans a job has stored as `pending` events.
#[cfg(test)]
pub(crate) async fn pending_event_count(pool: &PgPool, job_id: &str) -> Result<i64, sqlx::Error> {
    if Uuid::parse_str(job_id).is_err() {
        return Ok(0);
    }
    sqlx::query_scalar(
        "SELECT count(*) FROM agent_job_event WHERE job_id = $1::uuid AND event = 'pending'",
    )
    .bind(job_id)
    .fetch_one(pool)
    .await
}

/// Why a pod job cannot take another proposal now.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum ProposalSlot {
    Ready,
    NotFound,
    NotRunning,
    NotPod,
    PendingPlan,
    Limit,
}

/// Locks the job row and checks whether it may take a new proposal: running, a pod job, no
/// plan waiting and under `POD_MAX_PROPOSALS`.
pub(crate) async fn reserve_proposal_slot(
    pool: &PgPool,
    job_id: &str,
) -> Result<ProposalSlot, sqlx::Error> {
    if Uuid::parse_str(job_id).is_err() {
        return Ok(ProposalSlot::NotFound);
    }
    let mut tx = pool.begin().await?;
    let row: Option<(String, Option<String>, bool, i64)> = sqlx::query_as(
        "SELECT state, pod, pending_action IS NOT NULL, \
                (SELECT count(*) FROM agent_job_event \
                 WHERE job_id = $1::uuid AND event = 'pending') \
         FROM agent_job WHERE id = $1::uuid FOR UPDATE",
    )
    .bind(job_id)
    .fetch_optional(&mut *tx)
    .await?;
    let slot = match row {
        None => ProposalSlot::NotFound,
        Some((state, pod, has_pending, count)) => {
            if state != RunState::Running.as_str() {
                ProposalSlot::NotRunning
            } else if pod.is_none() {
                ProposalSlot::NotPod
            } else if has_pending {
                ProposalSlot::PendingPlan
            } else if count >= crate::ask_agent::POD_MAX_PROPOSALS as i64 {
                ProposalSlot::Limit
            } else {
                ProposalSlot::Ready
            }
        }
    };
    if slot == ProposalSlot::Ready {
        tx.commit().await?;
    } else {
        tx.rollback().await?;
    }
    Ok(slot)
}

/// Whether the job is waiting on a person's decision for a plan.
pub(crate) async fn has_pending_action(pool: &PgPool, job_id: &str) -> Result<bool, sqlx::Error> {
    if Uuid::parse_str(job_id).is_err() {
        return Ok(false);
    }
    sqlx::query_scalar("SELECT pending_action IS NOT NULL FROM agent_job WHERE id = $1::uuid")
        .bind(job_id)
        .fetch_optional(pool)
        .await
        .map(|value| value.unwrap_or(false))
}

/// Whether `action_id` belongs to `job_id`: it is the job's waiting plan or an event names it.
pub(crate) async fn action_belongs_to_job(
    pool: &PgPool,
    job_id: &str,
    action_id: &str,
) -> Result<bool, sqlx::Error> {
    if Uuid::parse_str(job_id).is_err() || Uuid::parse_str(action_id).is_err() {
        return Ok(false);
    }
    sqlx::query_scalar(
        "SELECT EXISTS (SELECT 1 FROM agent_job \
                        WHERE id = $1::uuid AND pending_action = $2::uuid) \
             OR EXISTS (SELECT 1 FROM agent_job_event \
                        WHERE job_id = $1::uuid \
                          AND (data->>'actionId' = $3 OR data->>'id' = $3))",
    )
    .bind(job_id)
    .bind(action_id)
    .bind(action_id)
    .fetch_one(pool)
    .await
}

/// Stores the plan a pod job waits on and appends its `pending` event, in one transaction.
pub(crate) async fn record_pending(
    pool: &PgPool,
    job_id: &str,
    action_id: &str,
    data: &Value,
) -> Result<bool, sqlx::Error> {
    if Uuid::parse_str(job_id).is_err() || Uuid::parse_str(action_id).is_err() {
        return Ok(false);
    }
    let mut tx = pool.begin().await?;
    let row: Option<(String, Option<String>, bool)> = sqlx::query_as(
        "SELECT state, pod, pending_action IS NOT NULL \
         FROM agent_job WHERE id = $1::uuid FOR UPDATE",
    )
    .bind(job_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((state, pod, has_pending)) = row else {
        tx.rollback().await?;
        return Ok(false);
    };
    if state != RunState::Running.as_str() || pod.is_none() || has_pending {
        tx.rollback().await?;
        return Ok(false);
    }
    sqlx::query(
        "UPDATE agent_job SET pending_action = $2::uuid, heartbeat_at = now() \
         WHERE id = $1::uuid",
    )
    .bind(job_id)
    .bind(action_id)
    .execute(&mut *tx)
    .await?;
    let seq = next_seq(&mut tx, job_id).await?;
    sqlx::query(
        "INSERT INTO agent_job_event (job_id, seq, event, data) \
         VALUES ($1::uuid, $2, 'pending', $3)",
    )
    .bind(job_id)
    .bind(seq)
    .bind(data)
    .execute(&mut *tx)
    .await?;
    tx.commit().await?;
    Ok(true)
}

/// A pod job's recorded observation for one plan.
#[derive(Clone, Debug, PartialEq)]
pub(crate) struct Observation {
    pub(crate) approved: bool,
    pub(crate) text: String,
}

/// The `observation` event a running pod job recorded for `action_id`, when one exists.
pub(crate) async fn observation_for_action(
    pool: &PgPool,
    job_id: &str,
    action_id: &str,
) -> Result<Option<Observation>, sqlx::Error> {
    if Uuid::parse_str(job_id).is_err() || Uuid::parse_str(action_id).is_err() {
        return Ok(None);
    }
    let data: Option<Value> = sqlx::query_scalar(
        "SELECT data FROM agent_job_event \
         WHERE job_id = $1::uuid AND event = 'observation' AND data->>'actionId' = $2 \
         ORDER BY seq DESC LIMIT 1",
    )
    .bind(job_id)
    .bind(action_id)
    .fetch_optional(pool)
    .await?;
    Ok(data.map(|data| Observation {
        approved: data
            .get("approved")
            .and_then(Value::as_bool)
            .unwrap_or(false),
        text: data
            .get("text")
            .and_then(Value::as_str)
            .unwrap_or_default()
            .to_string(),
    }))
}

/// The endpoint a running pod job waits on `action_id` for, when it matches one.
pub(crate) async fn pending_pod_endpoint(
    pool: &PgPool,
    action_id: &str,
) -> Result<Option<Option<String>>, sqlx::Error> {
    if Uuid::parse_str(action_id).is_err() {
        return Ok(None);
    }
    sqlx::query_scalar(
        "SELECT endpoint FROM agent_job \
         WHERE pending_action = $1::uuid AND state = 'running' AND pod IS NOT NULL \
         LIMIT 1",
    )
    .bind(action_id)
    .fetch_optional(pool)
    .await
}

/// Appends a plan's `observation` event with the person's decision and clears the job's wait.
/// An inline answered job linked to the plan only has its `pending_action` cleared.
pub(crate) async fn finish_proposal_for_action(
    pool: &PgPool,
    action_id: &str,
    approved: bool,
    text: &str,
) -> Result<bool, sqlx::Error> {
    if Uuid::parse_str(action_id).is_err() {
        return Ok(false);
    }
    let mut tx = pool.begin().await?;
    let job: Option<(String, bool)> = sqlx::query_as(
        "SELECT id::text, (state = 'running' AND pod IS NOT NULL) \
         FROM agent_job WHERE pending_action = $1::uuid \
           AND (state = 'answered' OR (state = 'running' AND pod IS NOT NULL)) \
         FOR UPDATE",
    )
    .bind(action_id)
    .fetch_optional(&mut *tx)
    .await?;
    let Some((job_id, waits_as_pod)) = job else {
        tx.rollback().await?;
        return Ok(false);
    };
    sqlx::query(
        "UPDATE agent_job SET pending_action = NULL, heartbeat_at = now() \
         WHERE id = $1::uuid",
    )
    .bind(&job_id)
    .execute(&mut *tx)
    .await?;
    if waits_as_pod {
        let seq = next_seq(&mut tx, &job_id).await?;
        let data = json!({
            "actionId": action_id,
            "approved": approved,
            "text": text,
        });
        sqlx::query(
            "INSERT INTO agent_job_event (job_id, seq, event, data) \
             VALUES ($1::uuid, $2, 'observation', $3)",
        )
        .bind(&job_id)
        .bind(seq)
        .bind(&data)
        .execute(&mut *tx)
        .await?;
    }
    tx.commit().await?;
    Ok(true)
}

/// Remembers the task continuation a pending plan can resume from.
pub(crate) async fn remember_continuation(
    pool: &PgPool,
    action_id: &str,
    context: &Value,
) -> Result<(), sqlx::Error> {
    sqlx::query(
        "INSERT INTO agent_continuation (action_id, context) VALUES ($1::uuid, $2) \
         ON CONFLICT (action_id) DO UPDATE \
         SET context = EXCLUDED.context, \
             expires_at = now() + interval '15 minutes'",
    )
    .bind(action_id)
    .bind(context)
    .execute(pool)
    .await?;
    Ok(())
}

/// Takes the caller's continuation for `action_id`; an approval resumes it once. An expired
/// continuation or another person's is never taken.
pub(crate) async fn take_continuation(
    pool: &PgPool,
    action_id: &str,
    sub: &str,
) -> Result<Option<Value>, sqlx::Error> {
    if Uuid::parse_str(action_id).is_err() {
        return Ok(None);
    }
    sqlx::query_scalar(
        "DELETE FROM agent_continuation \
         WHERE action_id = $1::uuid AND expires_at > now() AND context->>'sub' = $2 \
         RETURNING context",
    )
    .bind(action_id)
    .bind(sub)
    .fetch_optional(pool)
    .await
}

/// Drops any continuation for `action_id`; a rejection ends the task.
pub(crate) async fn forget_continuation(pool: &PgPool, action_id: &str) {
    if Uuid::parse_str(action_id).is_err() {
        return;
    }
    if let Err(e) = sqlx::query("DELETE FROM agent_continuation WHERE action_id = $1::uuid")
        .bind(action_id)
        .execute(pool)
        .await
    {
        tracing::warn!(error = %e, "agent jobs: the continuation was not forgotten");
    }
}

struct Live {
    abort: AbortHandle,
    sse: Option<tokio::sync::mpsc::Sender<Event>>,
}

fn live() -> &'static Mutex<HashMap<String, Live>> {
    static LIVE: OnceLock<Mutex<HashMap<String, Live>>> = OnceLock::new();
    LIVE.get_or_init(|| Mutex::new(HashMap::new()))
}

/// Registers the abort handle (and live SSE sender, when one exists) of a job task.
pub(crate) fn live_register(
    id: &str,
    handle: AbortHandle,
    sse: Option<tokio::sync::mpsc::Sender<Event>>,
) {
    live()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .insert(id.to_string(), Live { abort: handle, sse });
}

/// Removes a live job task's abort handle.
pub(crate) fn live_remove(id: &str) {
    live()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(id);
}

fn live_sender(id: &str) -> Option<tokio::sync::mpsc::Sender<Event>> {
    live()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .get(id)
        .and_then(|live| live.sse.clone())
}

/// Aborts a live job task in this process, when it lives in this replica.
pub(crate) fn live_abort(id: &str) {
    let live = live()
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .remove(id);
    if let Some(live) = live {
        live.abort.abort();
    }
}

/// Spawns a job task and registers its abort handle before the task starts working.
pub(crate) fn spawn_tracked<F>(id: &str, sse: Option<tokio::sync::mpsc::Sender<Event>>, future: F)
where
    F: std::future::Future<Output = ()> + Send + 'static,
{
    let (ready_tx, ready_rx) = tokio::sync::oneshot::channel::<()>();
    let handle = tokio::spawn(async move {
        let _ = ready_rx.await;
        future.await;
    });
    live_register(id, handle.abort_handle(), sse);
    let _ = ready_tx.send(());
}

/// Marks a still-running job interrupted and drops its live handle when its task ends.
pub(crate) struct LiveGuard {
    pool: PgPool,
    id: String,
    heartbeat: tokio::task::JoinHandle<()>,
}

impl LiveGuard {
    pub(crate) fn new(pool: PgPool, id: String) -> Self {
        let heartbeat_pool = pool.clone();
        let heartbeat_id = id.clone();
        let heartbeat = tokio::spawn(async move {
            loop {
                tokio::time::sleep(Duration::from_secs(15)).await;
                if let Err(e) = refresh_heartbeat(&heartbeat_pool, &heartbeat_id).await {
                    tracing::warn!(error = %e, "agent jobs: the heartbeat was not refreshed");
                }
            }
        });
        Self {
            pool,
            id,
            heartbeat,
        }
    }
}

impl Drop for LiveGuard {
    fn drop(&mut self) {
        self.heartbeat.abort();
        live_remove(&self.id);
        let pool = self.pool.clone();
        let id = self.id.clone();
        if let Ok(runtime) = tokio::runtime::Handle::try_current() {
            runtime.spawn(async move {
                if let Err(e) = mark_interrupted(&pool, &id).await {
                    tracing::warn!(error = %e, "agent jobs: the interrupted job was not marked");
                }
            });
        }
    }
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

fn no_database() -> Response {
    fail(
        StatusCode::SERVICE_UNAVAILABLE,
        "Ask needs Nova's database, and this installation has none",
    )
}

/// `GET /api/ask/runs` — the caller's running and recently finished Agent runs.
#[utoipa::path(
    get,
    operation_id = "ask_runs_list",
    path = "/api/ask/runs",
    tag = "public",
    description = "The caller's own Agent runs still running and those that ended in the last 10 minutes, newest `startedAt` first, read from Nova's Postgres. Each carries its id, conversation (`null` until known), question cut at 120 characters, `state` (`running`, `answered`, `failed`, `interrupted` or `cancelled`), start and end times in UTC, its `stepCount`, its `origin` (`ui`, `mcp` or `autonomous`), its `executor` (`pod` when a managed pod ran it, `inline` otherwise) and `pendingAction` (the pending action id, `null` when none is recorded). Nobody else's runs are listed. A person may have at most three running Agent questions at once: the fourth `POST /api/ask/stream` is a `429` `three Agent questions are already running; wait for one to finish`. A job is marked `interrupted` when its replica stops heartbeating for 60 seconds, not on every restart. Finished runs are kept for 10 minutes and pruned. Every answer carries `Cache-Control: no-store`.",
    responses(
        (status = 200, description = "The caller's running and recently finished runs, newest first", body = AskRunsResponse),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The Agent runs were not read", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn list(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
) -> Response {
    let sub = crate::ask::caller_sub(&state, caller.as_ref());
    let Some(pool) = state.db.as_ref() else {
        return no_database();
    };
    let runs = match list_jobs(pool, &sub).await {
        Ok(runs) => runs,
        Err(e) => {
            tracing::warn!(error = %e, "agent jobs: the runs were not listed");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the Agent runs were not read",
            );
        }
    };
    no_store((StatusCode::OK, Json(AskRunsResponse { runs })).into_response())
}

/// `GET /api/ask/runs/{id}/events` — reattach to one run as SSE.
#[utoipa::path(
    get,
    operation_id = "ask_run_events",
    path = "/api/ask/runs/{id}/events",
    tag = "public",
    description = "Reattaches to one of the caller's own Agent runs as a `text/event-stream`, reading Nova's Postgres: it first replays every event the run recorded in `seq` order — `step` with one `AskStep`, `budget` with one `TaskBudgetStatus`, then the terminal `answer` with the `AskAnswer` or `error` with `{\"error\": ..., \"status\": ...}` — then polls the table every 500 ms until the terminal event or the job is no longer `running`, and closes. The stream also closes after 15 minutes when no terminal event arrived; call `GET …/events` again to reattach for the rest. A finished run replays its recorded events and closes; there is no `run` event on reattach. A missing id, an expired run (kept 10 minutes after it ended) and another person's run all answer `404` `{\"error\":\"no such Agent run\"}`. A keep-alive comment goes out every 15 seconds and every answer carries `Cache-Control: no-store`.",
    params(("id" = String, Path, description = "The run id, from POST /api/ask/stream's first `run` event or GET /api/ask/runs")),
    responses(
        (status = 200, description = "The recorded events in order, then live events, ending after the terminal event", body = String, content_type = "text/event-stream"),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such Agent run belongs to the caller", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The Agent run was not read", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn events(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Path(id): Path<String>,
) -> Response {
    let sub = crate::ask::caller_sub(&state, caller.as_ref());
    let Some(pool) = state.db.as_ref() else {
        return no_database();
    };
    if let Err(e) = sweep_interrupted(pool).await {
        tracing::warn!(error = %e, "agent jobs: the interrupted sweep failed");
        return fail(
            StatusCode::INTERNAL_SERVER_ERROR,
            "the Agent run was not read",
        );
    }
    match job_state(pool, &id, &sub).await {
        Ok(Some(_)) => {}
        Ok(None) => return fail(StatusCode::NOT_FOUND, "no such Agent run"),
        Err(e) => {
            tracing::warn!(error = %e, "agent jobs: the run was not read");
            return fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the Agent run was not read",
            );
        }
    }
    let stream = job_event_stream(pool.clone(), id, sub);
    no_store(
        Sse::new(stream)
            .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
            .into_response(),
    )
}

struct StreamState {
    pool: PgPool,
    id: String,
    sub: String,
    last_seq: i64,
    pending: VecDeque<StoredEvent>,
    finished: bool,
    started: std::time::Instant,
}

const MAX_STREAM: Duration = Duration::from_secs(900);

fn job_event_stream(
    pool: PgPool,
    id: String,
    sub: String,
) -> impl futures::Stream<Item = Result<Event, std::convert::Infallible>> {
    let state = StreamState {
        pool,
        id,
        sub,
        last_seq: 0,
        pending: VecDeque::new(),
        finished: false,
        started: std::time::Instant::now(),
    };
    futures::stream::unfold(state, |mut state| async move {
        loop {
            if let Some(event) = state.pending.pop_front() {
                let terminal = event.is_terminal();
                if terminal {
                    state.finished = true;
                }
                if let Ok(sse) = event.to_sse() {
                    return Some((Ok::<_, std::convert::Infallible>(sse), state));
                }
                if state.finished {
                    return None;
                }
                continue;
            }
            if state.finished {
                return None;
            }
            match job_events_since(&state.pool, &state.id, &state.sub, state.last_seq).await {
                Ok(events) if !events.is_empty() => {
                    for (seq, event) in events {
                        if seq > state.last_seq {
                            state.last_seq = seq;
                            state.pending.push_back(event);
                        }
                    }
                    continue;
                }
                Ok(_) => {}
                Err(e) => {
                    tracing::warn!(error = %e, "agent jobs: the run events were not read");
                    return None;
                }
            }
            match job_state(&state.pool, &state.id, &state.sub).await {
                Ok(Some(RunState::Running)) => {
                    if state.started.elapsed() >= MAX_STREAM {
                        return None;
                    }
                    tokio::time::sleep(Duration::from_millis(500)).await;
                }
                Ok(Some(_)) => {
                    // The job ended; one last read catches its terminal event.
                    match job_events_since(&state.pool, &state.id, &state.sub, state.last_seq).await
                    {
                        Ok(events) if !events.is_empty() => {
                            for (seq, event) in events {
                                if seq > state.last_seq {
                                    state.last_seq = seq;
                                    state.pending.push_back(event);
                                }
                            }
                            continue;
                        }
                        _ => return None,
                    }
                }
                Ok(None) => return None,
                Err(e) => {
                    tracing::warn!(error = %e, "agent jobs: the run state was not read");
                    return None;
                }
            }
        }
    })
}

/// `POST /api/ask/runs/{id}/cancel` — cancel one of the caller's running Agent runs.
#[utoipa::path(
    post,
    operation_id = "ask_run_cancel",
    path = "/api/ask/runs/{id}/cancel",
    tag = "public",
    description = "Cancels one of the caller's own running Agent runs: the job becomes `cancelled` with `endedAt` set, a terminal `error` event `{\"error\":\"the Agent run was cancelled\",\"status\":409}` is appended and the live task on this replica is aborted; a task on another replica stops at its next `step` or `budget` event once it sees the job is no longer running. Answers the updated `AskRunSummary`. A missing or another person's id is a `404` `no such Agent run`; one that already ended is a `409` `the Agent run already ended`. Every answer carries `Cache-Control: no-store`.",
    params(("id" = String, Path, description = "The run id, from POST /api/ask/stream's first `run` event or GET /api/ask/runs")),
    responses(
        (status = 200, description = "The cancelled run", body = AskRunSummary),
        (status = 401, description = "Not signed in", body = crate::openapi::ErrorResponse),
        (status = 404, description = "No such Agent run belongs to the caller", body = crate::openapi::ErrorResponse),
        (status = 409, description = "The Agent run already ended", body = crate::openapi::ErrorResponse),
        (status = 500, description = "The Agent run was not cancelled", body = crate::openapi::ErrorResponse),
        (status = 503, description = "No state store", body = crate::openapi::ErrorResponse),
    )
)]
pub(crate) async fn cancel(
    State(state): State<Arc<AppState>>,
    caller: Option<axum::Extension<crate::auth::Principal>>,
    Path(id): Path<String>,
) -> Response {
    let sub = crate::ask::caller_sub(&state, caller.as_ref());
    let Some(pool) = state.db.as_ref() else {
        return no_database();
    };
    match cancel_job(pool, &id, &sub).await {
        Ok(summary) => no_store((StatusCode::OK, Json(summary)).into_response()),
        Err(CancelError::NotFound) => fail(StatusCode::NOT_FOUND, "no such Agent run"),
        Err(CancelError::Ended) => fail(StatusCode::CONFLICT, "the Agent run already ended"),
        Err(CancelError::Db(e)) => {
            tracing::warn!(error = %e, "agent jobs: the run was not cancelled");
            fail(
                StatusCode::INTERNAL_SERVER_ERROR,
                "the Agent run was not cancelled",
            )
        }
    }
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

    fn runs_app(state: Arc<AppState>, sub: &str) -> Router {
        Router::new()
            .route("/api/ask/runs", get(list))
            .route("/api/ask/runs/{id}/events", get(events))
            .route("/api/ask/runs/{id}/cancel", axum::routing::post(cancel))
            .with_state(state)
            .layer(axum::Extension(principal(sub)))
    }

    async fn body_text(response: Response) -> String {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 24)
            .await
            .expect("a response body");
        String::from_utf8_lossy(&bytes).into_owned()
    }

    async fn body_json(response: Response) -> Value {
        let bytes = axum::body::to_bytes(response.into_body(), 1 << 24)
            .await
            .expect("a response body");
        serde_json::from_slice(&bytes).unwrap_or(Value::Null)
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

    fn new_id() -> String {
        use std::sync::atomic::{AtomicU64, Ordering};
        static NEXT: AtomicU64 = AtomicU64::new(1);
        let n = NEXT.fetch_add(1, Ordering::Relaxed);
        format!("{n:08x}-0000-4000-8000-{n:012x}")
    }

    #[allow(clippy::too_many_arguments)]
    async fn insert_job(
        pool: &PgPool,
        id: &str,
        sub: &str,
        question: &str,
        state: &str,
        conversation: Option<i64>,
        started_ago: &str,
        ended_ago: Option<&str>,
        step_count: i32,
    ) {
        sqlx::query(
            "INSERT INTO agent_job \
             (id, sub, conversation_id, question, state, started_at, ended_at, step_count, heartbeat_at) \
             VALUES ($1::uuid, $2, $3, $4, $5, now() - $6::text::interval, \
                     CASE WHEN $7::text IS NULL THEN NULL ELSE now() - $7::text::interval END, $8, \
                     CASE WHEN $5 = 'running' THEN now() ELSE NULL END)",
        )
        .bind(id)
        .bind(sub)
        .bind(conversation)
        .bind(question)
        .bind(state)
        .bind(started_ago)
        .bind(ended_ago)
        .bind(step_count)
        .execute(pool)
        .await
        .expect("insert a job");
    }

    async fn insert_event(pool: &PgPool, id: &str, seq: i64, event: &str, data: Value) {
        sqlx::query(
            "INSERT INTO agent_job_event (job_id, seq, event, data) \
             VALUES ($1::uuid, $2, $3, $4)",
        )
        .bind(id)
        .bind(seq)
        .bind(event)
        .bind(&data)
        .execute(pool)
        .await
        .expect("insert an event");
    }

    async fn event_count(pool: &PgPool, id: &str) -> i64 {
        sqlx::query_scalar("SELECT count(*) FROM agent_job_event WHERE job_id = $1::uuid")
            .bind(id)
            .fetch_one(pool)
            .await
            .expect("count events")
    }

    async fn insert_action(pool: &PgPool, action_id: &str, sub: &str) {
        sqlx::query(
            "INSERT INTO agent_action (id, sub, statement, reason, expires_at) \
             VALUES ($1::uuid, $2, 'SELECT 1', 'why', now() + interval '15 minutes')",
        )
        .bind(action_id)
        .bind(sub)
        .execute(pool)
        .await
        .expect("insert an action");
    }

    fn pending_continuation(action_id: &str) -> crate::ask::PendingContinuation {
        crate::ask::PendingContinuation {
            sub: "alice".to_string(),
            group: None,
            question: "create the table".to_string(),
            conversation: Some(7),
            mode: crate::ask::AskMode::Agent,
            origin: "ui".to_string(),
            endpoint: "default".to_string(),
            messages: vec![json!({"role": "user", "content": "create the table"})],
            steps: Vec::new(),
            tables: Vec::new(),
            last_sql: None,
            usage: crate::ask_agent::TaskUsage::default(),
            budget: crate::ask_agent::TaskBudget::inline(),
            elapsed_seconds: 42,
            pending: crate::agent_actions::PendingAction {
                id: action_id.to_string(),
                statement: String::new(),
                reason: "why".to_string(),
                expires_at: "2099-01-01T00:00:00Z".to_string(),
                steps: Vec::new(),
            },
            send_rows: false,
            send_aggregates: false,
            send_logs: true,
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
            mode: "ask".into(),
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

    fn sample_step() -> crate::ask_agent::AskStep {
        crate::ask_agent::AskStep {
            tool: "sql_read".into(),
            arguments: json!({"sql": "SELECT 1"}),
            summary: "one".into(),
            rows: None,
            columns: None,
        }
    }

    fn sample_budget() -> crate::ask_agent::TaskBudgetStatus {
        crate::ask_agent::TaskBudgetStatus {
            limits: crate::ask_agent::TaskBudget::inline(),
            used: crate::ask_agent::TaskUsage::default(),
        }
    }

    #[test]
    fn run_state_strings_round_trip() {
        for state in [
            RunState::Running,
            RunState::Answered,
            RunState::Failed,
            RunState::Interrupted,
            RunState::Cancelled,
        ] {
            assert_eq!(RunState::from_str(state.as_str()), Some(state));
        }
        assert_eq!(RunState::from_str("bogus"), None);
    }

    #[test]
    fn questions_are_cut_at_120_characters_on_a_character_boundary() {
        let long = format!("{}{}{}", "ä".repeat(119), "😀", "and more");
        let cut = cut_question(&long);
        assert_eq!(cut.chars().count(), 120);
        assert_eq!(cut, long.chars().take(120).collect::<String>());
        assert!(cut.ends_with('😀'));
        assert_eq!(cut_question("how many rows?"), "how many rows?");
    }

    #[test]
    fn summaries_serialize_camel_case_with_all_states() {
        let summary = AskRunSummary {
            id: "job-1".to_string(),
            conversation: Some(7),
            question: "q".to_string(),
            state: RunState::Cancelled.as_str().to_string(),
            started_at: "2026-12-21T08:00:00Z".to_string(),
            ended_at: Some("2026-12-21T08:01:00Z".to_string()),
            step_count: 2,
            origin: "mcp".to_string(),
            executor: "pod".to_string(),
            pending_action: Some("action-1".to_string()),
        };
        let value = serde_json::to_value(&summary).unwrap();
        assert_eq!(value["id"], json!("job-1"));
        assert_eq!(value["conversation"], json!(7));
        assert_eq!(value["state"], json!("cancelled"));
        assert_eq!(value["startedAt"], json!("2026-12-21T08:00:00Z"));
        assert_eq!(value["endedAt"], json!("2026-12-21T08:01:00Z"));
        assert_eq!(value["stepCount"], json!(2));
        assert_eq!(value["origin"], json!("mcp"));
        assert_eq!(value["executor"], json!("pod"));
        assert_eq!(value["pendingAction"], json!("action-1"));
    }

    #[test]
    fn summary_maps_pod_to_executor_and_keeps_pending_action() {
        let row = (
            "job-1".to_string(),
            None,
            "q".to_string(),
            "running".to_string(),
            "2026-12-21T08:00:00Z".to_string(),
            None,
            0,
            "autonomous".to_string(),
            Some("pod-1".to_string()),
            Some("action-1".to_string()),
        );
        let summary = summary_from_row(row);
        assert_eq!(summary.origin, "autonomous");
        assert_eq!(summary.executor, "pod");
        assert_eq!(summary.pending_action.as_deref(), Some("action-1"));

        let inline = (
            "job-2".to_string(),
            None,
            "q".to_string(),
            "running".to_string(),
            "2026-12-21T08:00:00Z".to_string(),
            None,
            0,
            "ui".to_string(),
            None,
            None,
        );
        let summary = summary_from_row(inline);
        assert_eq!(summary.origin, "ui");
        assert_eq!(summary.executor, "inline");
        assert_eq!(summary.pending_action, None);
    }

    #[test]
    fn only_answer_and_error_events_are_terminal() {
        for (name, terminal) in [
            ("step", false),
            ("budget", false),
            ("pending", false),
            ("answer", true),
            ("error", true),
        ] {
            let event = StoredEvent {
                event: name.to_string(),
                data: json!({}),
            };
            assert_eq!(event.is_terminal(), terminal, "{name}");
        }
    }

    #[test]
    fn pending_continuation_serializes_elapsed_seconds_not_an_instant() {
        let continuation = pending_continuation("00000000-0000-0000-0000-000000000001");
        let value = serde_json::to_value(&continuation).unwrap();
        assert_eq!(value["elapsed_seconds"], json!(42));
        assert_eq!(value["sub"], json!("alice"));
        assert!(value.get("started_at").is_none());
        let back: crate::ask::PendingContinuation = serde_json::from_value(value).unwrap();
        assert_eq!(back.elapsed_seconds, 42);
        assert_eq!(back.mode, crate::ask::AskMode::Agent);
        assert_eq!(back.origin, "ui");
        // An older stored continuation without `origin` reads back as `ui`.
        let mut older = serde_json::to_value(&continuation).unwrap();
        older.as_object_mut().unwrap().remove("origin");
        let back: crate::ask::PendingContinuation = serde_json::from_value(older).unwrap();
        assert_eq!(back.origin, "ui");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn list_and_cancel_expose_origin_executor_and_pending_action() {
        let pool = crate::db::test_support::migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let pod_job = new_id();
        let action_id = new_id();
        sqlx::query(
            "INSERT INTO agent_job \
             (id, sub, question, state, started_at, step_count, origin, pod, pending_action, heartbeat_at) \
             VALUES ($1::uuid, 'alice', 'run on a pod', 'running', now(), 0, 'autonomous', 'pod-1', $2::uuid, now())",
        )
        .bind(&pod_job)
        .bind(&action_id)
        .execute(&pool)
        .await
        .expect("insert a pod job");

        let listed = list_jobs(&pool, "alice").await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].origin, "autonomous");
        assert_eq!(listed[0].executor, "pod");
        assert_eq!(
            listed[0].pending_action.as_deref(),
            Some(action_id.as_str())
        );

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/runs/{pod_job}/cancel"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let body = body_json(response).await;
        assert_eq!(body["origin"], json!("autonomous"));
        assert_eq!(body["executor"], json!("pod"));
        assert_eq!(body["pendingAction"], json!(action_id));
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn list_is_owned_and_another_persons_events_are_a_404() {
        let pool = crate::db::test_support::migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let alice_job = new_id();
        let bob_job = new_id();
        insert_job(
            &pool,
            &alice_job,
            "alice",
            "alice's question",
            "running",
            None,
            "30 seconds",
            None,
            0,
        )
        .await;
        insert_job(
            &pool,
            &bob_job,
            "bob",
            "bob's question",
            "running",
            None,
            "20 seconds",
            None,
            0,
        )
        .await;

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
        let body = body_json(response).await;
        let runs = body["runs"].as_array().expect("a runs array");
        assert_eq!(runs.len(), 1);
        assert_eq!(runs[0]["id"], json!(alice_job));
        assert_eq!(runs[0]["state"], json!("running"));
        assert_eq!(runs[0]["conversation"], Value::Null);
        assert_eq!(runs[0]["stepCount"], json!(0));
        assert_eq!(runs[0]["origin"], json!("ui"), "origin defaults to ui");
        assert_eq!(runs[0]["executor"], json!("inline"));
        assert_eq!(runs[0]["pendingAction"], Value::Null);

        // Bob asking for Alice's run gets the same 404 as an unknown id.
        let response = runs_app(Arc::clone(&state), "bob")
            .oneshot(
                Request::builder()
                    .uri(format!("/api/ask/runs/{alice_job}/events"))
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
        assert_eq!(
            body_json(response).await,
            json!({"error": "no such Agent run"})
        );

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
        assert_eq!(
            body_json(response).await,
            json!({"error": "no such Agent run"})
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_finished_run_replays_its_events_in_seq_order_including_budget() {
        let pool = crate::db::test_support::migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let id = new_id();
        insert_job(
            &pool,
            &id,
            "alice",
            "budgeted question",
            "answered",
            Some(7),
            "60 seconds",
            Some("5 seconds"),
            1,
        )
        .await;
        let budget = json!({
            "limits": {"maxModelCalls": 16, "maxToolCalls": 24, "maxProposals": 3, "maxMinutes": 10},
            "used": {"modelCalls": 1, "toolCalls": 0, "proposals": 0, "elapsedSeconds": 0},
        });
        let step = json!({"tool": "sql_read", "arguments": {}, "summary": "one", "rows": null, "columns": null});
        let answer = json!({"sentence": "One.", "conversationId": 7});
        insert_event(&pool, &id, 1, "budget", budget.clone()).await;
        insert_event(&pool, &id, 2, "step", step.clone()).await;
        insert_event(&pool, &id, 3, "answer", answer.clone()).await;

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri(format!("/api/ask/runs/{id}/events"))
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
        assert_eq!(names, vec!["budget", "step", "answer"]);
        assert_eq!(events[0].1, budget);
        assert_eq!(events[1].1, step);
        assert_eq!(events[2].1, answer);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_live_poll_sees_events_inserted_after_the_stream_started() {
        let pool = crate::db::test_support::migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let id = new_id();
        insert_job(
            &pool,
            &id,
            "alice",
            "live question",
            "running",
            None,
            "10 seconds",
            None,
            0,
        )
        .await;
        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri(format!("/api/ask/runs/{id}/events"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);

        let collect = tokio::spawn(async move { body_text(response).await });
        tokio::time::sleep(Duration::from_millis(100)).await;
        let step = json!({"tool": "sql_read", "arguments": {}, "summary": "live after start", "rows": null, "columns": null});
        let answer = json!({"sentence": "Done.", "conversationId": 42});
        record_step(&pool, &id, step.clone())
            .await
            .expect("record the step");
        complete_answered(&pool, &id, Some(42), answer.clone())
            .await
            .expect("store the answer")
            .expect("the job was running");

        let events = sse_events(&collect.await.expect("body task"));
        let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["step", "answer"]);
        assert_eq!(events[0].1, step);
        assert_eq!(events[1].1, answer);
        let summary = &list_jobs(&pool, "alice").await.unwrap()[0];
        assert_eq!(summary.conversation, Some(42));
        assert_eq!(summary.state, "answered");
        assert_eq!(summary.step_count, 1);
        assert!(summary.ended_at.is_some());
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn the_fourth_running_job_is_a_limit_refusal_and_the_limit_is_per_person() {
        let pool = crate::db::test_support::migrated_pool().await;
        for _ in 0..MAX_RUNNING {
            register(&pool, "alice", "question", None, None, None)
                .await
                .expect("under the limit");
        }
        assert!(matches!(
            register(&pool, "alice", "question", None, None, None).await,
            Err(RegisterError::LimitReached)
        ));
        assert!(
            register(&pool, "bob", "question", None, None, None)
                .await
                .is_ok(),
            "the limit is per person"
        );
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let app = Router::new()
            .route(
                "/api/ask/stream",
                axum::routing::post(crate::ask::ask_stream),
            )
            .with_state(state)
            .layer(axum::Extension(principal("alice")));
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/ask/stream")
                    .header("content-type", "application/json")
                    .body(Body::from(
                        json!({"question": "another question"}).to_string(),
                    ))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        let body = body_json(response).await;
        assert_eq!(body, json!({"error": LIMIT_REFUSAL}));
        assert_eq!(
            list_jobs(&pool, "alice").await.unwrap().len(),
            MAX_RUNNING,
            "nothing was added"
        );
        let continuation = register_continuation(
            &pool,
            "alice",
            "continuation",
            None,
            None,
            None,
            "autonomous",
        )
        .await
        .expect("a continuation bypasses the running limit");
        let origin: String = sqlx::query_scalar("SELECT origin FROM agent_job WHERE id = $1::uuid")
            .bind(&continuation.id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(origin, "autonomous");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn cancel_cancels_running_refuses_foreign_and_ended_and_cannot_double_write() {
        let pool = crate::db::test_support::migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let running = new_id();
        insert_job(
            &pool,
            &running,
            "alice",
            "cancel me",
            "running",
            None,
            "10 seconds",
            None,
            0,
        )
        .await;
        record_step(
            &pool,
            &running,
            json!({"tool": "sql_read", "arguments": {}, "summary": "s", "rows": null, "columns": null}),
        )
        .await
        .expect("record the step");

        // Foreign id first: Bob cannot cancel Alice's job.
        let response = runs_app(Arc::clone(&state), "bob")
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/runs/{running}/cancel"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);
        assert_eq!(
            body_json(response).await,
            json!({"error": "no such Agent run"})
        );
        assert_eq!(
            job_state(&pool, &running, "alice").await.unwrap(),
            Some(RunState::Running)
        );

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/runs/{running}/cancel"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let summary = body_json(response).await;
        assert_eq!(summary["id"], json!(running));
        assert_eq!(summary["state"], json!("cancelled"));
        assert!(summary["endedAt"].is_string());
        assert_eq!(summary["stepCount"], json!(1));
        let (event, data): (String, Value) = sqlx::query_as(
            "SELECT event, data FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq DESC LIMIT 1",
        )
        .bind(&running)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(event, "error");
        assert_eq!(data, json!({"error": CANCELLED_ERROR, "status": 409}));
        let count = event_count(&pool, &running).await;

        // A terminal transition after cancel changes nothing.
        assert!(
            complete_answered(&pool, &running, Some(9), json!({"sentence": "late"}))
                .await
                .unwrap()
                .is_none()
        );
        assert!(
            complete_failed(&pool, &running, json!({"error": "late", "status": 500}))
                .await
                .unwrap()
                .is_none()
        );
        assert!(!mark_interrupted(&pool, &running).await.unwrap());
        assert_eq!(event_count(&pool, &running).await, count);
        assert_eq!(
            job_state(&pool, &running, "alice").await.unwrap(),
            Some(RunState::Cancelled)
        );

        // Cancelling an ended job is a 409, even after the 10-minute retention window.
        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/runs/{running}/cancel"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            body_json(response).await,
            json!({"error": "the Agent run already ended"})
        );
        let old = new_id();
        insert_job(
            &pool,
            &old,
            "alice",
            "old ended",
            "answered",
            None,
            "20 minutes",
            Some("11 minutes"),
            0,
        )
        .await;
        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/runs/{old}/cancel"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn sweep_interrupts_running_jobs_with_the_terminal_error_and_leaves_ended_jobs() {
        let pool = crate::db::test_support::migrated_pool().await;
        let running = new_id();
        let ended = new_id();
        insert_job(
            &pool,
            &running,
            "alice",
            "running",
            "running",
            None,
            "2 minutes",
            None,
            1,
        )
        .await;
        insert_event(&pool, &running, 1, "step", json!({"summary": "one"})).await;
        sqlx::query(
            "UPDATE agent_job SET heartbeat_at = now() - interval '2 minutes' WHERE id = $1::uuid",
        )
        .bind(&running)
        .execute(&pool)
        .await
        .unwrap();
        insert_job(
            &pool,
            &ended,
            "alice",
            "ended",
            "answered",
            Some(3),
            "5 minutes",
            Some("1 minute"),
            1,
        )
        .await;
        insert_event(&pool, &ended, 1, "answer", json!({"sentence": "ok"})).await;

        assert_eq!(sweep_interrupted(&pool).await.unwrap(), 1);
        assert_eq!(
            job_state(&pool, &running, "alice").await.unwrap(),
            Some(RunState::Interrupted)
        );
        let last: (i64, String, Value) = sqlx::query_as(
            "SELECT seq, event, data FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq DESC LIMIT 1",
        )
        .bind(&running)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(last.0, 2);
        assert_eq!(last.1, "error");
        assert_eq!(last.2, json!({"error": INTERRUPTED_ERROR, "status": 500}));
        assert_eq!(
            job_state(&pool, &ended, "alice").await.unwrap(),
            Some(RunState::Answered)
        );
        assert_eq!(event_count(&pool, &ended).await, 1);
        assert_eq!(sweep_interrupted(&pool).await.unwrap(), 0);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn retention_hides_and_prunes_jobs_ended_over_ten_minutes_ago() {
        let pool = crate::db::test_support::migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let old = new_id();
        let recent = new_id();
        let running = new_id();
        insert_job(
            &pool,
            &old,
            "alice",
            "old",
            "answered",
            None,
            "20 minutes",
            Some("11 minutes"),
            0,
        )
        .await;
        insert_event(&pool, &old, 1, "answer", json!({"sentence": "old"})).await;
        insert_job(
            &pool,
            &recent,
            "alice",
            "recent",
            "failed",
            None,
            "6 minutes",
            Some("5 minutes"),
            0,
        )
        .await;
        insert_job(
            &pool,
            &running,
            "alice",
            "running",
            "running",
            None,
            "30 minutes",
            None,
            0,
        )
        .await;

        assert_eq!(job_state(&pool, &old, "alice").await.unwrap(), None);
        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .uri(format!("/api/ask/runs/{old}/events"))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::NOT_FOUND);

        let listed: Vec<String> = list_jobs(&pool, "alice")
            .await
            .unwrap()
            .into_iter()
            .map(|run| run.id)
            .collect();
        assert_eq!(listed, vec![recent, running]);
        assert_eq!(event_count(&pool, &old).await, 0, "events cascade away");
        assert_eq!(prune(&pool).await.unwrap(), 0, "nothing left to prune");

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
        let body = body_json(response).await;
        assert_eq!(body["runs"].as_array().unwrap().len(), 2);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn continuation_round_trip_takes_once_for_the_right_sub_and_expires() {
        let pool = crate::db::test_support::migrated_pool().await;
        let action_id = new_id();
        insert_action(&pool, &action_id, "alice").await;
        let continuation = pending_continuation(&action_id);
        crate::ask::remember_continuation(&pool, &action_id, &continuation)
            .await
            .expect("remember the continuation");
        assert!(
            crate::ask::take_continuation(&pool, &action_id, "bob")
                .await
                .expect("read the continuation")
                .is_none(),
            "another person cannot take the continuation"
        );
        let taken = crate::ask::take_continuation(&pool, &action_id, "alice")
            .await
            .expect("read the continuation")
            .expect("alice's continuation");
        assert_eq!(taken.elapsed_seconds, 42);
        assert_eq!(taken.question, "create the table");
        assert!(
            crate::ask::take_continuation(&pool, &action_id, "alice")
                .await
                .expect("read the continuation")
                .is_none(),
            "a continuation is taken once"
        );

        // Reject forgets it.
        crate::ask::remember_continuation(&pool, &action_id, &continuation)
            .await
            .unwrap();
        crate::ask::forget_continuation(&pool, &action_id).await;
        assert!(
            crate::ask::take_continuation(&pool, &action_id, "alice")
                .await
                .expect("read the continuation")
                .is_none()
        );

        // An expired continuation is not taken.
        crate::ask::remember_continuation(&pool, &action_id, &continuation)
            .await
            .unwrap();
        sqlx::query(
            "UPDATE agent_continuation SET expires_at = now() - interval '1 minute' \
             WHERE action_id = $1::uuid",
        )
        .bind(&action_id)
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            crate::ask::take_continuation(&pool, &action_id, "alice")
                .await
                .expect("read the continuation")
                .is_none()
        );

        // Deleting the plan cascades away its continuation.
        crate::ask::remember_continuation(&pool, &action_id, &continuation)
            .await
            .unwrap();
        sqlx::query("DELETE FROM agent_action WHERE id = $1::uuid")
            .bind(&action_id)
            .execute(&pool)
            .await
            .unwrap();
        let remaining: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM agent_continuation WHERE action_id = $1::uuid",
        )
        .bind(&action_id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(remaining, 0);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn stream_run_sends_run_step_budget_answer_and_stores_them_in_order() {
        let pool = crate::db::test_support::migrated_pool().await;
        let job = register(
            &pool,
            "alice",
            "wire question",
            Some("ask".into()),
            None,
            None,
        )
        .await
        .expect("registered");
        let job_id = job.id.clone();
        let response = crate::ask::stream_run(
            pool.clone(),
            job,
            |mut report| -> crate::ask::AnswerFuture {
                Box::pin(async move {
                    let step = sample_step();
                    (report.on_step)(&step);
                    let budget = sample_budget();
                    (report.on_budget)(&budget);
                    Ok(answer(Some(77)))
                })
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
        let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["run", "step", "budget", "answer"]);
        assert_eq!(events[0].1["id"], json!(job_id));
        assert_eq!(events[0].1["conversation"], Value::Null);
        assert_eq!(events[1].1["summary"], json!("one"));
        assert_eq!(events[2].1["limits"]["maxModelCalls"], json!(16));
        assert_eq!(events[3].1["conversationId"], json!(77));

        let rows: Vec<(i64, String)> = sqlx::query_as(
            "SELECT seq, event FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq",
        )
        .bind(&job_id)
        .fetch_all(&pool)
        .await
        .unwrap();
        assert_eq!(
            rows,
            vec![
                (1, "step".to_string()),
                (2, "budget".to_string()),
                (3, "answer".to_string())
            ]
        );
        let summary = &list_jobs(&pool, "alice").await.unwrap()[0];
        assert_eq!(summary.state, "answered");
        assert_eq!(summary.conversation, Some(77));
        assert_eq!(summary.step_count, 1);
        assert!(summary.ended_at.is_some());
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn live_guard_interrupts_an_abandoned_job_and_leaves_a_finished_one() {
        let pool = crate::db::test_support::migrated_pool().await;
        let abandoned = register(&pool, "alice", "abandoned", None, None, None)
            .await
            .expect("registered");
        {
            let _guard = LiveGuard::new(pool.clone(), abandoned.id.clone());
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            job_state(&pool, &abandoned.id, "alice").await.unwrap(),
            Some(RunState::Interrupted)
        );
        let last: (String, Value) = sqlx::query_as(
            "SELECT event, data FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq DESC LIMIT 1",
        )
        .bind(&abandoned.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(last.0, "error");
        assert_eq!(last.1, json!({"error": INTERRUPTED_ERROR, "status": 500}));

        let finished = register(&pool, "alice", "finished", None, None, None)
            .await
            .expect("registered");
        let guard = LiveGuard::new(pool.clone(), finished.id.clone());
        complete_answered(&pool, &finished.id, None, json!({"sentence": "ok"}))
            .await
            .unwrap()
            .expect("still running");
        drop(guard);
        tokio::time::sleep(Duration::from_millis(100)).await;
        assert_eq!(
            job_state(&pool, &finished.id, "alice").await.unwrap(),
            Some(RunState::Answered)
        );
        assert_eq!(event_count(&pool, &finished.id).await, 1);
    }

    #[tokio::test]
    async fn live_abort_stops_a_tracked_task() {
        use std::sync::atomic::{AtomicBool, Ordering};
        let ran = Arc::new(AtomicBool::new(false));
        let flag = Arc::clone(&ran);
        let id = new_id();
        spawn_tracked(&id, None, async move {
            tokio::time::sleep(Duration::from_secs(5)).await;
            flag.store(true, Ordering::SeqCst);
        });
        tokio::time::sleep(Duration::from_millis(20)).await;
        live_abort(&id);
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(!ran.load(Ordering::SeqCst), "the tracked task was aborted");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn cancelling_a_live_stream_sends_the_cancelled_error_event() {
        let pool = crate::db::test_support::migrated_pool().await;
        let job = register(&pool, "alice", "cancel live", None, None, None)
            .await
            .expect("registered");
        let job_id = job.id.clone();
        let response = crate::ask::stream_run(
            pool.clone(),
            job,
            |mut report| -> crate::ask::AnswerFuture {
                Box::pin(async move {
                    let step = sample_step();
                    (report.on_step)(&step);
                    std::future::pending::<Result<crate::ask::AskAnswer, Response>>().await
                })
            },
        );
        assert_eq!(response.status(), StatusCode::OK);
        let collect = tokio::spawn(async move { body_text(response).await });
        for _ in 0..50 {
            if event_count(&pool, &job_id).await >= 1 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(event_count(&pool, &job_id).await, 1, "the step was stored");
        let summary = cancel_job(&pool, &job_id, "alice")
            .await
            .expect("cancelled");
        assert_eq!(summary.state, "cancelled");
        let events = sse_events(&collect.await.expect("body task"));
        let names: Vec<&str> = events.iter().map(|(name, _)| name.as_str()).collect();
        assert_eq!(names, vec!["run", "step", "error"]);
        let last = events.last().expect("terminal event");
        assert_eq!(last.1, json!({"error": CANCELLED_ERROR, "status": 409}));
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn sweep_interrupted_leaves_a_live_heartbeat_and_sweeps_stale_and_null_ones() {
        let pool = crate::db::test_support::migrated_pool().await;
        let live = new_id();
        let stale = new_id();
        let null = new_id();
        for id in [&live, &stale, &null] {
            insert_job(
                &pool,
                id,
                "alice",
                "question",
                "running",
                None,
                "2 minutes",
                None,
                0,
            )
            .await;
        }
        sqlx::query(
            "UPDATE agent_job SET heartbeat_at = now() - interval '2 minutes' WHERE id = $1::uuid",
        )
        .bind(&stale)
        .execute(&pool)
        .await
        .unwrap();
        sqlx::query("UPDATE agent_job SET heartbeat_at = NULL WHERE id = $1::uuid")
            .bind(&null)
            .execute(&pool)
            .await
            .unwrap();

        assert_eq!(sweep_interrupted(&pool).await.unwrap(), 2);
        assert_eq!(
            job_state(&pool, &live, "alice").await.unwrap(),
            Some(RunState::Running)
        );
        assert_eq!(event_count(&pool, &live).await, 0);
        for id in [&stale, &null] {
            assert_eq!(
                job_state(&pool, id, "alice").await.unwrap(),
                Some(RunState::Interrupted)
            );
            assert_eq!(event_count(&pool, id).await, 1);
            let last: (String, Value) = sqlx::query_as(
                "SELECT event, data FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq DESC LIMIT 1",
            )
            .bind(id)
            .fetch_one(&pool)
            .await
            .unwrap();
            assert_eq!(last.0, "error");
            assert_eq!(last.1, json!({"error": INTERRUPTED_ERROR, "status": 500}));
        }
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn steps_and_budgets_are_refused_after_cancel_and_store_nothing() {
        let pool = crate::db::test_support::migrated_pool().await;
        let job = register(&pool, "alice", "cancel then write", None, None, None)
            .await
            .expect("registered");
        cancel_job(&pool, &job.id, "alice")
            .await
            .expect("cancelled");
        let before = event_count(&pool, &job.id).await;
        let step = json!({"tool": "sql_read", "arguments": {}, "summary": "after cancel", "rows": null, "columns": null});
        let budget = json!({
            "limits": {"maxModelCalls": 16, "maxToolCalls": 24, "maxProposals": 3, "maxMinutes": 10},
            "used": {"modelCalls": 0, "toolCalls": 0, "proposals": 0, "elapsedSeconds": 0},
        });
        assert!(!record_step(&pool, &job.id, step).await.unwrap());
        assert!(!record_budget(&pool, &job.id, budget).await.unwrap());
        assert_eq!(event_count(&pool, &job.id).await, before);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn take_continuation_returns_an_error_when_the_pool_is_closed() {
        let pool = crate::db::test_support::migrated_pool().await;
        let action_id = new_id();
        insert_action(&pool, &action_id, "alice").await;
        crate::agent_jobs::remember_continuation(&pool, &action_id, &json!({"sub": "alice"}))
            .await
            .expect("remember the continuation");
        pool.close().await;
        assert!(
            crate::agent_jobs::take_continuation(&pool, &action_id, "alice")
                .await
                .is_err()
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn cancel_route_answers_200_404_and_409_with_no_store() {
        let pool = crate::db::test_support::migrated_pool().await;
        let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        let job = register(&pool, "alice", "cancel through the route", None, None, None)
            .await
            .expect("registered");
        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/runs/{}/cancel", job.id))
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
        let summary = body_json(response).await;
        assert_eq!(summary["id"], json!(job.id));
        assert_eq!(summary["state"], json!("cancelled"));
        assert!(summary["endedAt"].is_string());

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/ask/runs/no-such-id/cancel")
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
        assert_eq!(
            body_json(response).await,
            json!({"error": "no such Agent run"})
        );

        let response = runs_app(Arc::clone(&state), "alice")
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/runs/{}/cancel", job.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        assert_eq!(
            body_json(response).await,
            json!({"error": "the Agent run already ended"})
        );
    }
    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn one_running_pod_job_per_person_is_registered_and_a_second_is_refused() {
        let pool = crate::db::test_support::migrated_pool().await;
        let first = crate::agent_jobs::register_pod_job(
            &pool,
            "alice",
            "do the work",
            "default",
            "alice-pod",
        )
        .await
        .expect("the first pod job registers");
        let row: (String, String, String, Option<String>) =
            sqlx::query_as("SELECT mode, state, endpoint, pod FROM agent_job WHERE id = $1::uuid")
                .bind(&first.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            row,
            (
                "agent".to_string(),
                "running".to_string(),
                "default".to_string(),
                Some("alice-pod".to_string())
            )
        );
        let refused =
            crate::agent_jobs::register_pod_job(&pool, "alice", "again", "default", "alice-pod")
                .await;
        assert!(
            matches!(refused, Err(crate::agent_jobs::PodJobError::Running)),
            "a person may have one running pod job: {refused:?}"
        );
        // Another person still has theirs.
        crate::agent_jobs::register_pod_job(&pool, "bob", "bob's work", "default", "bob-pod")
            .await
            .expect("bob's own pod job registers");
        // An inline job does not block a pod job.
        register(&pool, "carol", "inline", None, None, None)
            .await
            .unwrap();
        crate::agent_jobs::register_pod_job(&pool, "carol", "pod work", "default", "carol-pod")
            .await
            .expect("a running inline job is not a pod job");
        // Cancelling the first one frees the slot.
        cancel_job(&pool, &first.id, "alice")
            .await
            .expect("cancelled");
        crate::agent_jobs::register_pod_job(&pool, "alice", "again", "default", "alice-pod")
            .await
            .expect("after cancel a pod job may start");
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn a_pending_plan_sets_pending_action_and_appends_the_pending_event() {
        let pool = crate::db::test_support::migrated_pool().await;
        let job = crate::agent_jobs::register_pod_job(
            &pool,
            "alice",
            "do the work",
            "default",
            "alice-pod",
        )
        .await
        .unwrap();
        let action = new_id();
        let data = json!({"id": action, "reason": "why", "steps": []});
        assert!(
            crate::agent_jobs::record_pending(&pool, &job.id, &action, &data)
                .await
                .unwrap()
        );
        let pending: Option<String> =
            sqlx::query_scalar("SELECT pending_action::text FROM agent_job WHERE id = $1::uuid")
                .bind(&job.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(pending.as_deref(), Some(action.as_str()));
        assert_eq!(
            crate::agent_jobs::pending_event_count(&pool, &job.id)
                .await
                .unwrap(),
            1
        );
        let (event, stored): (String, Value) = sqlx::query_as(
            "SELECT event, data FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq DESC LIMIT 1",
        )
        .bind(&job.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(event, "pending");
        assert_eq!(stored, data);
        assert!(
            !crate::agent_jobs::record_pending(&pool, &job.id, &new_id(), &data)
                .await
                .unwrap(),
            "a second plan waits until the first is decided"
        );

        assert!(
            crate::agent_jobs::finish_proposal_for_action(&pool, &action, true, "the plan ran")
                .await
                .unwrap()
        );
        let pending: Option<String> =
            sqlx::query_scalar("SELECT pending_action::text FROM agent_job WHERE id = $1::uuid")
                .bind(&job.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert!(pending.is_none(), "pending_action is cleared");
        assert_eq!(
            crate::agent_jobs::observation_for_action(&pool, &job.id, &action)
                .await
                .unwrap(),
            Some(crate::agent_jobs::Observation {
                approved: true,
                text: "the plan ran".to_string(),
            })
        );
        let (event, stored): (String, Value) = sqlx::query_as(
            "SELECT event, data FROM agent_job_event WHERE job_id = $1::uuid ORDER BY seq DESC LIMIT 1",
        )
        .bind(&job.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(event, "observation");
        assert_eq!(
            stored,
            json!({"actionId": action, "approved": true, "text": "the plan ran"})
        );
        assert!(
            !crate::agent_jobs::finish_proposal_for_action(&pool, &action, false, "too late")
                .await
                .unwrap(),
            "one decision per plan"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn reserve_proposal_slot_checks_pending_limit_pod_and_binding() {
        let pool = crate::db::test_support::migrated_pool().await;
        let job = crate::agent_jobs::register_pod_job(
            &pool,
            "alice",
            "do the work",
            "default",
            "alice-pod",
        )
        .await
        .unwrap();
        assert_eq!(
            reserve_proposal_slot(&pool, &job.id).await.unwrap(),
            ProposalSlot::Ready
        );
        let action = new_id();
        assert!(
            record_pending(&pool, &job.id, &action, &json!({"id": action}))
                .await
                .unwrap()
        );
        assert_eq!(
            reserve_proposal_slot(&pool, &job.id).await.unwrap(),
            ProposalSlot::PendingPlan
        );
        assert!(
            action_belongs_to_job(&pool, &job.id, &action)
                .await
                .unwrap(),
            "the pending event binds the action to its job"
        );

        assert!(
            finish_proposal_for_action(&pool, &action, false, "decided")
                .await
                .unwrap()
        );
        for seq in 1..=10i64 {
            insert_event(
                &pool,
                &job.id,
                seq + 10,
                "pending",
                json!({"id": format!("old-{seq}")}),
            )
            .await;
        }
        assert_eq!(
            reserve_proposal_slot(&pool, &job.id).await.unwrap(),
            ProposalSlot::Limit
        );

        let inline = register(&pool, "bob", "inline", None, None, None)
            .await
            .unwrap();
        assert_eq!(
            reserve_proposal_slot(&pool, &inline.id).await.unwrap(),
            ProposalSlot::NotPod
        );
        assert_eq!(
            reserve_proposal_slot(&pool, "not-a-uuid").await.unwrap(),
            ProposalSlot::NotFound
        );
        assert!(
            !action_belongs_to_job(&pool, &inline.id, &action)
                .await
                .unwrap(),
            "another job's action does not bind"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn complete_answered_with_pending_links_the_plan_and_finishes_answered() {
        let pool = crate::db::test_support::migrated_pool().await;
        let job = register_with_origin(
            &pool,
            "alice",
            "clean up the pipeline",
            Some("agent".into()),
            None,
            None,
            "autonomous",
        )
        .await
        .unwrap();
        let action = new_id();
        insert_action(&pool, &action, "alice").await;
        let payload = json!({"pendingAction": {"id": action}});
        assert!(
            complete_answered_with_pending(&pool, &job.id, None, payload.clone(), Some(&action),)
                .await
                .unwrap()
                .is_some()
        );
        let (state, pending, origin): (String, Option<String>, String) = sqlx::query_as(
            "SELECT state, pending_action::text, origin FROM agent_job WHERE id = $1::uuid",
        )
        .bind(&job.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(state, "answered");
        assert_eq!(pending.as_deref(), Some(action.as_str()));
        assert_eq!(origin, "autonomous");
        let listed = list_jobs(&pool, "alice").await.unwrap();
        assert_eq!(listed[0].state, "answered");
        assert_eq!(listed[0].origin, "autonomous");
        assert_eq!(listed[0].pending_action.as_deref(), Some(action.as_str()));

        assert!(
            finish_proposal_for_action(&pool, &action, true, "the person approved")
                .await
                .unwrap()
        );
        let (pending, events): (Option<String>, i64) = sqlx::query_as(
            "SELECT pending_action::text, \
                    (SELECT count(*) FROM agent_job_event WHERE job_id = agent_job.id) \
             FROM agent_job WHERE id = $1::uuid",
        )
        .bind(&job.id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert!(
            pending.is_none(),
            "a decision clears an answered inline job's pending_action"
        );
        assert_eq!(events, 1, "the inline job only carries its answer event");
        assert!(
            !action_belongs_to_job(&pool, &job.id, &action)
                .await
                .unwrap(),
            "the decided action is no longer bound to the job"
        );
        let listed = list_jobs(&pool, "alice").await.unwrap();
        assert_eq!(listed[0].pending_action, None);
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn finish_proposal_leaves_a_cancelled_jobs_pending_action_alone() {
        let pool = crate::db::test_support::migrated_pool().await;
        let job = register_with_origin(
            &pool,
            "alice",
            "cancelled plan",
            Some("agent".into()),
            None,
            None,
            "autonomous",
        )
        .await
        .unwrap();
        let action = new_id();
        insert_action(&pool, &action, "alice").await;
        sqlx::query(
            "UPDATE agent_job SET state = 'cancelled', ended_at = now(), \
             pending_action = $2::uuid WHERE id = $1::uuid",
        )
        .bind(&job.id)
        .bind(&action)
        .execute(&pool)
        .await
        .unwrap();
        assert!(
            !finish_proposal_for_action(&pool, &action, true, "late")
                .await
                .unwrap(),
            "an ended job has no observation to record"
        );
        let pending: Option<String> =
            sqlx::query_scalar("SELECT pending_action::text FROM agent_job WHERE id = $1::uuid")
                .bind(&job.id)
                .fetch_one(&pool)
                .await
                .unwrap();
        assert_eq!(
            pending.as_deref(),
            Some(action.as_str()),
            "an ended job's row is not touched"
        );
    }

    #[tokio::test]
    #[ignore = "needs NOVA_TEST_DATABASE_URL"]
    async fn ask_jobs_create_returns_running_origin_enforces_limit_and_lists_the_job() {
        let pool = crate::db::test_support::migrated_pool().await;
        let mut state = crate::router_tests::test_state_with_db(Some(pool.clone()));
        crate::router_tests::enable_mcp(&mut state);
        let kube = crate::router_tests::fake_model_endpoints(vec![json!({
            "metadata": {"name": "default"},
            "spec": {
                "url": "http://127.0.0.1:1/v1",
                "model": "qwen3-4b",
                "purposes": ["ask"],
                "agentWrites": true,
                "keyRef": {"name": "llm-key", "key": "api-key"}
            },
            "status": {"reachable": true, "toolCalling": true, "jsonOutput": true}
        })])
        .await;
        Arc::get_mut(&mut state).expect("a fresh state").kube = Some(kube);
        for i in 0..MAX_RUNNING {
            let origin = if i == 0 { "autonomous" } else { "ui" };
            register_with_origin(
                &pool,
                "alice",
                &format!("busy {i}"),
                None,
                None,
                None,
                origin,
            )
            .await
            .unwrap();
        }
        let app = || {
            Router::new()
                .route(
                    "/api/ask/jobs",
                    axum::routing::post(crate::ask::ask_jobs_create),
                )
                .route("/api/ask/runs", get(list))
                .route("/api/ask/runs/{id}/cancel", axum::routing::post(cancel))
                .with_state(Arc::clone(&state))
                .layer(axum::Extension(principal("alice")))
        };
        let post_job = |body: Value| {
            let app = app();
            async move {
                app.oneshot(
                    Request::builder()
                        .method("POST")
                        .uri("/api/ask/jobs")
                        .header("content-type", "application/json")
                        .body(Body::from(body.to_string()))
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        let response = post_job(json!({"goal": "investigate the failed run"})).await;
        assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        assert_eq!(body_json(response).await, json!({"error": LIMIT_REFUSAL}));

        // Free one slot by cancelling the running autonomous job through the route.
        let running = list_jobs(&pool, "alice").await.unwrap();
        let autonomous = running
            .iter()
            .find(|run| run.origin == "autonomous")
            .expect("an autonomous running job");
        let response = app()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri(format!("/api/ask/runs/{}/cancel", autonomous.id))
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let cancelled = body_json(response).await;
        assert_eq!(cancelled["state"], json!("cancelled"));
        assert_eq!(cancelled["origin"], json!("autonomous"));

        let response = post_job(json!({"goal": "investigate the failed run"})).await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(
            response.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        let created = body_json(response).await;
        let id = created["id"].as_str().expect("an id").to_string();
        assert_eq!(created["state"], json!("running"));
        assert_eq!(created["origin"], json!("autonomous"));
        assert_eq!(created["executor"], json!("inline"));
        assert!(created["startedAt"].is_string());

        let response = app()
            .oneshot(
                Request::builder()
                    .uri("/api/ask/runs")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
        let runs = body_json(response).await;
        let listed = runs["runs"]
            .as_array()
            .expect("a runs array")
            .iter()
            .find(|run| run["id"] == json!(id))
            .expect("the created job is listed");
        assert_eq!(listed["origin"], json!("autonomous"));

        // The background task runs the loop and records a terminal event: its fake model
        // endpoint refuses the connection, so the job fails cleanly.
        let mut current = Some(RunState::Running);
        for _ in 0..500 {
            current = job_state(&pool, &id, "alice").await.unwrap();
            if current != Some(RunState::Running) {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        assert_eq!(
            current,
            Some(RunState::Failed),
            "the background job reaches a terminal state"
        );
        let (event, data): (String, Value) = sqlx::query_as(
            "SELECT event, data FROM agent_job_event \
             WHERE job_id = $1::uuid ORDER BY seq DESC LIMIT 1",
        )
        .bind(&id)
        .fetch_one(&pool)
        .await
        .unwrap();
        assert_eq!(event, "error");
        assert!(data["error"].is_string(), "{data}");
        assert!(data["status"].is_number(), "{data}");

        // An explicit `mcp` origin is accepted and recorded as such.
        let response = post_job(json!({"goal": "summarise the catalog", "origin": "mcp"})).await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        let mcp_job = body_json(response).await;
        assert_eq!(mcp_job["origin"], json!("mcp"));
        let mcp_id = mcp_job["id"].as_str().expect("an id").to_string();
        let origin: String = sqlx::query_scalar("SELECT origin FROM agent_job WHERE id = $1::uuid")
            .bind(&mcp_id)
            .fetch_one(&pool)
            .await
            .unwrap();
        assert_eq!(origin, "mcp");
    }
}

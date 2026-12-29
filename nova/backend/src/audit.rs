//! Audit trail: who changed what, in one line per mutating request.
//!
//! Deliberately a middleware rather than calls inside handlers: a route added later
//! cannot forget it, and there is exactly one place to read when asking "what does Nova
//! record?". The record is the *action*, not its content — method, path, status and the
//! authenticated principal, never a query string or a body. Statement-level auditing
//! belongs in Trino's query events, not in an HTTP log that would start capturing
//! literals (and, on the sign-in path, `code=` parameters).
//!
//! Reads are not audited: they are the overwhelming majority of traffic, and a log that
//! records everything is a log nobody reads.
//!
//! This layer sits *inside* the auth middlewares, because it needs the principal — which
//! means a refused request never reaches it. That is not a hole: `require_auth` and
//! `require_admin` record their own refusals on the same `audit` target, with the actor
//! when they know it. Between them: the audit target carries what was done and what was
//! refused; the application log carries everything else.
//!
//! The line goes to the `audit` tracing target at INFO, so it can be routed separately
//! from the application log (`RUST_LOG=audit=info,info`).

use axum::{extract::Request, http::Method, middleware::Next, response::Response};
use serde::Serialize;

/// The public path a caller used, including the `/api` prefix that nesting strips.
///
/// Inside `.nest("/api", ...)` the router rewrites `req.uri()` to the inner path
/// (`/query`), while `OriginalUri` keeps what the caller sent (`/api/query`). Audit
/// lines must carry the public path so a grep for `/api/` finds them. Falls back to
/// `uri().path()` where no outer router set it (dev mode, tests).
pub fn original_path(req: &Request) -> String {
    req.extensions()
        .get::<axum::extract::OriginalUri>()
        .map(|u| u.0.path().to_string())
        .unwrap_or_else(|| req.uri().path().to_string())
}

/// Fields an audit line carries, extracted before the request is consumed.
struct Actor {
    name: String,
    sub: String,
    via: &'static str,
}

/// One line per mutating request. GET/HEAD/OPTIONS pass through untouched.
pub async fn record_mutations(req: Request, next: Next) -> Response {
    let audited = !matches!(*req.method(), Method::GET | Method::HEAD | Method::OPTIONS);
    if !audited {
        return next.run(req).await;
    }

    let method = req.method().clone();
    let path = original_path(&req);
    // `require_auth` inserts a Principal; in dev mode there is none and the single user
    // is the operator, which is what the line should say rather than pretending.
    let actor = req
        .extensions()
        .get::<crate::auth::Principal>()
        .map(|p| Actor {
            name: p.identity.display_name.clone(),
            sub: p.identity.sub.clone(),
            via: p.via,
        });

    let response = next.run(req).await;
    let status = response.status().as_u16();

    match actor {
        Some(a) => tracing::info!(
            target: "audit",
            actor = %a.name,
            sub = %a.sub,
            via = a.via,
            method = %method,
            path = %path,
            status,
            "mutating request"
        ),
        None => tracing::info!(
            target: "audit",
            actor = "dev",
            method = %method,
            path = %path,
            status,
            "mutating request"
        ),
    }

    response
}

/// One connection event: what was done, to which scope, group and name, by whom. Never a value,
/// never a field's value — the field *names* are fine. The line goes to the `audit` target, so a
/// deployment that routes `audit` separately gets these beside the mutating-request lines.
///
/// `via` names how the right was held when that is not the obvious way: an administrator who
/// deletes a group connection they are not a member of is recorded as `via = administrator`, so an
/// incident action reads differently from a member's own.
pub fn connection_event(
    action: &str,
    who: &crate::auth::Identity,
    scope: &str,
    group: Option<&str>,
    name: &str,
    via: Option<&str>,
) {
    match (group, via) {
        (Some(group), Some(via)) => tracing::info!(
            target: "audit",
            action,
            scope,
            group = %group,
            name = %name,
            actor = %who.display_name,
            sub = %who.sub,
            via = %via,
            "connection"
        ),
        (Some(group), None) => tracing::info!(
            target: "audit",
            action,
            scope,
            group = %group,
            name = %name,
            actor = %who.display_name,
            sub = %who.sub,
            "connection"
        ),
        (None, Some(via)) => tracing::info!(
            target: "audit",
            action,
            scope,
            name = %name,
            actor = %who.display_name,
            sub = %who.sub,
            via = %via,
            "connection"
        ),
        (None, None) => tracing::info!(
            target: "audit",
            action,
            scope,
            name = %name,
            actor = %who.display_name,
            sub = %who.sub,
            "connection"
        ),
    }
}

/// One new team space: who created it, the team and its group. No description, no grant
/// and no principal name: the action is what is recorded.
pub fn team_created(who: &crate::auth::Identity, team: &str, group: &str) {
    tracing::info!(
        target: "audit",
        action = "team-created",
        team = %team,
        group = %group,
        actor = %who.display_name,
        sub = %who.sub,
        "team space created"
    );
}

/// One pipeline log read: who read which task's log. **No field can hold log content**, and the
/// run and task come from the checked pipeline, never from an unchecked browser value.
pub fn pipeline_log_event(
    who: &crate::auth::Identity,
    namespace: &str,
    pipeline: &str,
    run: &str,
    task: &str,
) {
    tracing::info!(
        target: "audit",
        action = "pipeline-log",
        namespace = %namespace,
        pipeline = %pipeline,
        run = %run,
        task = %task,
        actor = %who.display_name,
        sub = %who.sub,
        "pipeline log read"
    );
}

/// What a pipeline write records beside the action: the statement's **length**, the cron text
/// and, for a notebook, the group, the file name and the pinned version (stardelt-nova#210,
/// #237). There is deliberately no field for the statement itself and none for a parameter
/// value — a line on the `audit` target must never start carrying SQL literals or the values a
/// notebook runs with.
#[derive(Debug, Clone, Copy)]
pub struct PipelineWrite<'a> {
    pub statement_chars: usize,
    pub schedule: Option<&'a str>,
    /// `sql`, `notebook` or `tasks`: what the pipeline runs.
    pub kind: &'a str,
    /// The notebook a write pins; `None` for a statement pipeline.
    pub notebook: Option<NotebookTarget<'a>>,
}

/// What an approve or reject decided beside the action: the branch, the reviewer's reason
/// (already validated at at most 1000 characters by the route) and the run the decision
/// triggered. The deciding run carries the publish result; Nova does not poll it.
#[derive(Debug, Clone, Copy)]
pub struct Decision<'a> {
    pub branch: &'a str,
    pub reason: Option<&'a str>,
    pub run: &'a str,
}

/// The notebook facts of a write: which group and file, and which immutable version. No
/// parameter name and no value: the audit can say a notebook ran without saying how.
#[derive(Debug, Clone, Copy)]
pub struct NotebookTarget<'a> {
    pub group: &'a str,
    pub name: &'a str,
    pub version: &'a str,
}

/// One pipeline action: run, pause, resume, stop, create, update or delete. Who, which pipeline
/// and run, and how it ended (`ok`, `refused:<why>`, `error`). **No field can hold a note, log
/// text or a statement**: a write adds the statement's length, the cron and the notebook it
/// pins, never its text.
pub fn pipeline_event(
    action: &str,
    who: &crate::auth::Identity,
    namespace: &str,
    pipeline: &str,
    run: Option<&str>,
    outcome: &str,
    write: Option<PipelineWrite<'_>>,
) {
    emit(action, who, namespace, pipeline, run, outcome, write, None);
}

/// An approve or reject: [`pipeline_event`]'s line plus the branch, the reject reason and
/// the run the decision triggered. `outcome` is `triggered`: the result lives on that run.
pub fn decision_event(
    action: &str,
    who: &crate::auth::Identity,
    namespace: &str,
    pipeline: &str,
    run: Option<&str>,
    outcome: &str,
    decision: Decision<'_>,
) {
    emit(
        action,
        who,
        namespace,
        pipeline,
        run,
        outcome,
        None,
        Some(decision),
    );
}

#[allow(clippy::too_many_arguments)]
fn emit(
    action: &str,
    who: &crate::auth::Identity,
    namespace: &str,
    pipeline: &str,
    run: Option<&str>,
    outcome: &str,
    write: Option<PipelineWrite<'_>>,
    decision: Option<Decision<'_>>,
) {
    let statement_chars = write.map(|write| write.statement_chars);
    let schedule = write.and_then(|write| write.schedule);
    let kind = write.map(|write| write.kind).unwrap_or("sql");
    let notebook = write.and_then(|write| write.notebook);
    tracing::info!(
        target: "audit",
        action = %action,
        namespace = %namespace,
        pipeline = %pipeline,
        run = run.unwrap_or(""),
        outcome = %outcome,
        kind = %kind,
        notebook_group = notebook.map(|notebook| notebook.group).unwrap_or(""),
        notebook = notebook.map(|notebook| notebook.name).unwrap_or(""),
        version = notebook.map(|notebook| notebook.version).unwrap_or(""),
        statement_chars = statement_chars.unwrap_or(0),
        schedule = schedule.unwrap_or(""),
        branch = decision.map(|decision| decision.branch).unwrap_or(""),
        reason = decision.and_then(|decision| decision.reason).unwrap_or(""),
        decision_run = decision.map(|decision| decision.run).unwrap_or(""),
        actor = %who.display_name,
        sub = %who.sub,
        "pipeline action"
    );
    #[cfg(test)]
    test_sink::push(test_sink::Record {
        action: action.to_string(),
        actor: who.display_name.clone(),
        sub: who.sub.clone(),
        namespace: namespace.to_string(),
        pipeline: pipeline.to_string(),
        run: run.map(str::to_string),
        outcome: outcome.to_string(),
        kind: kind.to_string(),
        notebook_group: notebook.map(|notebook| notebook.group.to_string()),
        notebook: notebook.map(|notebook| notebook.name.to_string()),
        version: notebook.map(|notebook| notebook.version.to_string()),
        statement_chars,
        schedule: schedule.map(str::to_string),
        branch: decision.map(|decision| decision.branch.to_string()),
        reason: decision.and_then(|decision| decision.reason.map(str::to_string)),
        decision_run: decision.map(|decision| decision.run.to_string()),
    });
}

/// Test-only capture of [`pipeline_event`]'s records.
///
/// Deliberately not a tracing subscriber: callsite interest in `tracing` is process-global and
/// decided at the first hit, so a parallel test that emits without a subscriber switches the
/// callsite off for a scoped one (this made the audit test fail only when the whole suite ran).
/// The sink records exactly what the line carries, and `every_action_is_audited_including_refusals`
/// filters by its own `sub` so other tests' records cannot interfere.
#[cfg(test)]
pub(crate) mod test_sink {
    use std::sync::{Mutex, OnceLock};

    /// The fields a pipeline audit line carries. There is no field for a note, log text or a
    /// statement, and none for a parameter value: a write adds the statement's length, the cron
    /// and the notebook it pins, nothing more.
    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Record {
        pub action: String,
        pub actor: String,
        pub sub: String,
        pub namespace: String,
        pub pipeline: String,
        pub run: Option<String>,
        pub outcome: String,
        pub kind: String,
        pub notebook_group: Option<String>,
        pub notebook: Option<String>,
        pub version: Option<String>,
        pub statement_chars: Option<usize>,
        pub schedule: Option<String>,
        /// The branch an approve or reject decided; `None` for every other action.
        pub branch: Option<String>,
        /// The reviewer's reason; `Some` only for a rejection.
        pub reason: Option<String>,
        /// The `<dag>__approve`/`__reject` run the decision triggered.
        pub decision_run: Option<String>,
    }

    static RECORDS: OnceLock<Mutex<Vec<Record>>> = OnceLock::new();

    fn records() -> &'static Mutex<Vec<Record>> {
        RECORDS.get_or_init(|| Mutex::new(Vec::new()))
    }

    pub fn push(record: Record) {
        records()
            .lock()
            .expect("audit test sink poisoned")
            .push(record);
    }

    /// Drain one actor's records, leaving everybody else's for their own test. The sink is
    /// process-wide and tests run in parallel, so a test must never drain another's records.
    pub fn take_for(sub: &str) -> Vec<Record> {
        let mut records = records().lock().expect("audit test sink poisoned");
        let mut mine = Vec::new();
        let mut theirs = Vec::new();
        for record in records.drain(..) {
            if record.sub == sub {
                mine.push(record);
            } else {
                theirs.push(record);
            }
        }
        *records = theirs;
        mine
    }
}

/// One published notebook: group, name, immutable version and stored size — and nothing
/// that could carry content. A notebook's cells, outputs, parameters and sha256 are
/// deliberately absent: the audit line records the action, not the bytes
/// (stardelt-nova#225).
pub fn notebook_publish_event(
    who: &crate::auth::Identity,
    group: &str,
    name: &str,
    version: &str,
    size: u64,
) {
    tracing::info!(
        target: "audit",
        action = "publish",
        group = %group,
        name = %name,
        version = %version,
        size,
        actor = %who.display_name,
        sub = %who.sub,
        "notebook published"
    );
    #[cfg(test)]
    notebook_test_sink::push(notebook_test_sink::Record {
        group: group.to_string(),
        name: name.to_string(),
        version: version.to_string(),
        size,
        actor: who.display_name.clone(),
        sub: who.sub.clone(),
    });
}

/// One published dbt project archive (`#1894` A): group, name, immutable version and size —
/// and nothing that could carry content. Never the bytes or their sha256.
pub fn pipeline_file_publish_event(
    who: &crate::auth::Identity,
    group: &str,
    name: &str,
    version: &str,
    size: u64,
) {
    tracing::info!(
        target: "audit",
        action = "publish-pipeline-file",
        group = %group,
        name = %name,
        version = %version,
        size,
        actor = %who.display_name,
        sub = %who.sub,
        "pipeline file published"
    );
    #[cfg(test)]
    pipeline_file_test_sink::push(pipeline_file_test_sink::Record {
        group: group.to_string(),
        name: name.to_string(),
        version: version.to_string(),
        size,
        actor: who.display_name.clone(),
        sub: who.sub.clone(),
    });
}

/// One audit line per notebook delete (stardelt-nova#298): who removed which notebook and how
/// many versions went. Never content.
pub fn notebook_delete_event(
    who: &crate::auth::Identity,
    group: &str,
    name: &str,
    versions: usize,
) {
    tracing::info!(
        target: "audit",
        action = "delete",
        group = %group,
        name = %name,
        versions,
        actor = %who.display_name,
        sub = %who.sub,
        "notebook deleted"
    );
}

/// One audit line per dbt project archive delete (#3179): who removed which archive and
/// how many versions went. Never content.
pub fn pipeline_file_delete_event(
    who: &crate::auth::Identity,
    group: &str,
    name: &str,
    versions: usize,
) {
    tracing::info!(
        target: "audit",
        action = "delete-pipeline-file",
        group = %group,
        name = %name,
        versions,
        actor = %who.display_name,
        sub = %who.sub,
        "pipeline file deleted"
    );
}

/// Test-only capture of [`notebook_publish_event`]'s records, with the same reasoning as
/// [`test_sink`]: a scoped tracing subscriber is process-global and unreliable under the
/// parallel test runner. A record has no field that could hold notebook content.
#[cfg(test)]
pub(crate) mod notebook_test_sink {
    use std::sync::{Mutex, OnceLock};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Record {
        pub group: String,
        pub name: String,
        pub version: String,
        pub size: u64,
        pub actor: String,
        pub sub: String,
    }

    static RECORDS: OnceLock<Mutex<Vec<Record>>> = OnceLock::new();

    fn records() -> &'static Mutex<Vec<Record>> {
        RECORDS.get_or_init(|| Mutex::new(Vec::new()))
    }

    pub fn push(record: Record) {
        records()
            .lock()
            .expect("notebook audit sink poisoned")
            .push(record);
    }

    /// Drain one actor's records, leaving everybody else's for their own test.
    pub fn take_for(sub: &str) -> Vec<Record> {
        let mut records = records().lock().expect("notebook audit sink poisoned");
        let mut mine = Vec::new();
        let mut theirs = Vec::new();
        for record in records.drain(..) {
            if record.sub == sub {
                mine.push(record);
            } else {
                theirs.push(record);
            }
        }
        *records = theirs;
        mine
    }
}

/// One downloaded/uploaded/presigned volume file (stardelt/stardelt#92): person,
/// volume, path and size — and nothing that could carry content. Slices b, c and d
/// share this line.
pub fn volume_file_event(
    who: &crate::auth::Identity,
    action: &str,
    volume: &str,
    path: &str,
    size: Option<u64>,
) {
    tracing::info!(
        target: "audit",
        action,
        volume = %volume,
        path = %path,
        size,
        actor = %who.display_name,
        sub = %who.sub,
        "volume file"
    );
    #[cfg(test)]
    volume_test_sink::push(volume_test_sink::Record {
        action: action.to_string(),
        volume: volume.to_string(),
        path: path.to_string(),
        size,
        actor: who.display_name.clone(),
        sub: who.sub.clone(),
    });
}

/// Test-only capture of [`volume_file_event`]'s records, with the same reasoning as
/// [`notebook_test_sink`]. A record has no field that could hold file content.
#[cfg(test)]
pub(crate) mod volume_test_sink {
    use std::sync::{Mutex, OnceLock};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Record {
        pub action: String,
        pub volume: String,
        pub path: String,
        pub size: Option<u64>,
        pub actor: String,
        pub sub: String,
    }

    static RECORDS: OnceLock<Mutex<Vec<Record>>> = OnceLock::new();

    fn records() -> &'static Mutex<Vec<Record>> {
        RECORDS.get_or_init(|| Mutex::new(Vec::new()))
    }

    pub fn push(record: Record) {
        records()
            .lock()
            .expect("volume audit sink poisoned")
            .push(record);
    }

    /// Drain one actor's records, leaving everybody else's for their own test.
    pub fn take_for(sub: &str) -> Vec<Record> {
        let mut records = records().lock().expect("volume audit sink poisoned");
        let mut mine = Vec::new();
        let mut theirs = Vec::new();
        for record in records.drain(..) {
            if record.sub == sub {
                mine.push(record);
            } else {
                theirs.push(record);
            }
        }
        *records = theirs;
        mine
    }
}

/// One volume file/folder move (stardelt/stardelt#4144): person, volume, source and
/// destination paths and how many objects moved — never object content.
pub fn volume_file_move_event(
    who: &crate::auth::Identity,
    volume: &str,
    from: &str,
    to: &str,
    count: usize,
) {
    tracing::info!(
        target: "audit",
        action = "move",
        volume = %volume,
        from = %from,
        to = %to,
        count,
        actor = %who.display_name,
        sub = %who.sub,
        "volume file move"
    );
    #[cfg(test)]
    volume_move_test_sink::push(volume_move_test_sink::Record {
        volume: volume.to_string(),
        from: from.to_string(),
        to: to.to_string(),
        count,
        actor: who.display_name.clone(),
        sub: who.sub.clone(),
    });
}

/// Test-only capture of [`volume_file_move_event`]'s records, with the same reasoning as
/// [`volume_test_sink`].
#[cfg(test)]
pub(crate) mod volume_move_test_sink {
    use std::sync::{Mutex, OnceLock};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Record {
        pub volume: String,
        pub from: String,
        pub to: String,
        pub count: usize,
        pub actor: String,
        pub sub: String,
    }

    static RECORDS: OnceLock<Mutex<Vec<Record>>> = OnceLock::new();

    fn records() -> &'static Mutex<Vec<Record>> {
        RECORDS.get_or_init(|| Mutex::new(Vec::new()))
    }

    pub fn push(record: Record) {
        records()
            .lock()
            .expect("volume move audit sink poisoned")
            .push(record);
    }

    /// Drain one actor's records, leaving everybody else's for their own test.
    pub fn take_for(sub: &str) -> Vec<Record> {
        let mut records = records().lock().expect("volume move audit sink poisoned");
        let mut mine = Vec::new();
        let mut theirs = Vec::new();
        for record in records.drain(..) {
            if record.sub == sub {
                mine.push(record);
            } else {
                theirs.push(record);
            }
        }
        *records = theirs;
        mine
    }
}

/// Test-only capture of [`pipeline_file_publish_event`]'s records, with the same reasoning as
/// [`notebook_test_sink`]. A record has no field that could hold archive content.
#[cfg(test)]
pub(crate) mod pipeline_file_test_sink {
    use std::sync::{Mutex, OnceLock};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Record {
        pub group: String,
        pub name: String,
        pub version: String,
        pub size: u64,
        pub actor: String,
        pub sub: String,
    }

    static RECORDS: OnceLock<Mutex<Vec<Record>>> = OnceLock::new();

    fn records() -> &'static Mutex<Vec<Record>> {
        RECORDS.get_or_init(|| Mutex::new(Vec::new()))
    }

    pub fn push(record: Record) {
        records()
            .lock()
            .expect("pipeline file audit sink poisoned")
            .push(record);
    }

    /// Drain one actor's records, leaving everybody else's for their own test.
    pub fn take_for(sub: &str) -> Vec<Record> {
        let mut records = records().lock().expect("pipeline file audit sink poisoned");
        let mut mine = Vec::new();
        let mut theirs = Vec::new();
        for record in records.drain(..) {
            if record.sub == sub {
                mine.push(record);
            } else {
                theirs.push(record);
            }
        }
        *records = theirs;
        mine
    }
}

/// One break-glass read or refusal: administrator, connection, owner group, reason, outcome and
/// the request that carried it. **No field can hold a value**, so neither the tracing line nor
/// the state-store row can leak the thing that was read.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct BreakGlassRecord {
    pub admin: String,
    pub admin_sub: String,
    pub owner_group: String,
    pub connection: String,
    pub scope: String,
    pub reason: String,
    pub outcome: String,
    pub request_id: Option<String>,
}

/// The break-glass audit line on the `audit` target: what happened, by whom, to which group and
/// connection, why, and how it ended. Never a value. The state-store row is written by the route.
pub fn break_glass_event(rec: &BreakGlassRecord) {
    tracing::info!(
        target: "audit",
        action = "break-glass",
        admin = %rec.admin,
        sub = %rec.admin_sub,
        owner_group = %rec.owner_group,
        connection = %rec.connection,
        scope = %rec.scope,
        reason = %rec.reason,
        outcome = %rec.outcome,
        request_id = rec.request_id.as_deref().unwrap_or(""),
        "break-glass read"
    );
}

/// What one table-documentation change records: the fields that changed, **never their text**.
/// `changed` holds `description`, `tags`, `owner`, `domain` or `column:<name>`.
// The fields are read only through `Debug`, which dead-code analysis does not count.
#[allow(dead_code)]
#[derive(Debug)]
pub struct CatalogDocRecord<'a> {
    pub actor: &'a str,
    pub sub: &'a str,
    pub table: &'a str,
    pub changed: &'a [&'a str],
}

/// The table-documentation audit line on the `audit` target. The description and the tags
/// themselves are content, not action, so only the names of the changed fields appear.
pub fn catalog_doc_event(who: &crate::auth::Identity, table: &str, changed: &[&str]) {
    let record = CatalogDocRecord {
        actor: &who.display_name,
        sub: &who.sub,
        table,
        changed,
    };
    tracing::info!(
        target: "audit",
        action = "catalog-documentation",
        record = ?record,
        "table documentation"
    );
}

/// One data change the Agent proposed and a person decided on (D5 of stardelt/stardelt#2417):
/// who, which `agent_action` row, how it ended, and the statement's first 200 characters on one
/// line. The statement is the person's own proposal — the engine logs what it ran — and there is
/// deliberately no field for a row it touched.
pub fn agent_data_change_event(sub: &str, action_id: &str, status: &str, statement: &str) {
    let one_line = statement.split_whitespace().collect::<Vec<_>>().join(" ");
    let head: String = one_line.chars().take(200).collect();
    tracing::info!(
        target: "audit",
        action = "agent data change",
        sub = %sub,
        action_id = %action_id,
        status = %status,
        statement = %head,
        "agent data change"
    );
}

/// One catalog-permission change: who, which catalog, the owner and tags before and after,
/// and the added and removed `(group, verb)` pairs with the number that stayed the same.
/// Group names, verbs and tags are not secrets; there is deliberately no field for the
/// request body, a description or a storage credential (stardelt-nova#253).
#[allow(clippy::too_many_arguments)]
pub fn catalog_access_changed(
    who: &crate::auth::Identity,
    catalog: &str,
    owner_before: Option<&str>,
    owner_after: &str,
    added: &[(String, String)],
    removed: &[(String, String)],
    unchanged: usize,
    tags_before: &str,
    tags_after: &str,
) {
    let added_text = pairs_text(added);
    let removed_text = pairs_text(removed);
    tracing::info!(
        target: "audit",
        action = "catalog-access-changed",
        catalog = %catalog,
        owner_before = owner_before.unwrap_or(""),
        owner_after = %owner_after,
        tags_before = %tags_before,
        tags_after = %tags_after,
        added = %added_text,
        removed = %removed_text,
        added_count = added.len(),
        removed_count = removed.len(),
        unchanged,
        actor = %who.display_name,
        sub = %who.sub,
        "catalog access changed"
    );
    #[cfg(test)]
    catalog_test_sink::push(catalog_test_sink::Record {
        catalog: catalog.to_string(),
        owner_before: owner_before.map(str::to_string),
        owner_after: owner_after.to_string(),
        tags_before: tags_before.to_string(),
        tags_after: tags_after.to_string(),
        added: added.to_vec(),
        removed: removed.to_vec(),
        unchanged,
        actor: who.display_name.clone(),
        sub: who.sub.clone(),
    });
}

/// One catalog change refused because a GitOps tool owns the `Catalog`: who, which catalog
/// and the tool. A refusal is an action too; no field can hold a grant, a body or a credential.
pub fn catalog_access_refused(who: &crate::auth::Identity, catalog: &str, tool: &str) {
    tracing::info!(
        target: "audit",
        action = "catalog-access-refused",
        catalog = %catalog,
        tool = %tool,
        actor = %who.display_name,
        sub = %who.sub,
        "catalog access refused: managed by a GitOps tool"
    );
}

/// `group:verb` pairs, comma-separated, in the caller's order (sorted by the caller).
fn pairs_text(pairs: &[(String, String)]) -> String {
    pairs
        .iter()
        .map(|(group, verb)| format!("{group}:{verb}"))
        .collect::<Vec<_>>()
        .join(",")
}

/// Test-only capture of [`catalog_access_changed`]'s records, with the same reasoning as
/// [`test_sink`]: a scoped tracing subscriber is process-global and unreliable under the
/// parallel test runner. The record has no field a body or a canary could reach.
#[cfg(test)]
pub(crate) mod catalog_test_sink {
    use std::sync::{Mutex, OnceLock};

    #[derive(Debug, Clone, PartialEq, Eq)]
    pub struct Record {
        pub catalog: String,
        pub owner_before: Option<String>,
        pub owner_after: String,
        pub tags_before: String,
        pub tags_after: String,
        pub added: Vec<(String, String)>,
        pub removed: Vec<(String, String)>,
        pub unchanged: usize,
        pub actor: String,
        pub sub: String,
    }

    static RECORDS: OnceLock<Mutex<Vec<Record>>> = OnceLock::new();

    fn records() -> &'static Mutex<Vec<Record>> {
        RECORDS.get_or_init(|| Mutex::new(Vec::new()))
    }

    pub fn push(record: Record) {
        records()
            .lock()
            .expect("catalog audit test sink poisoned")
            .push(record);
    }

    /// Drain one actor's records, leaving everybody else's for their own test.
    pub fn take_for(sub: &str) -> Vec<Record> {
        let mut records = records().lock().expect("catalog audit test sink poisoned");
        let mut mine = Vec::new();
        let mut theirs = Vec::new();
        for record in records.drain(..) {
            if record.sub == sub {
                mine.push(record);
            } else {
                theirs.push(record);
            }
        }
        *records = theirs;
        mine
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::Router;
    use axum::body::Body;
    use axum::http::{Request, StatusCode};
    use axum::routing::{get, post};
    use tower::ServiceExt;

    fn app() -> Router {
        Router::new()
            .route("/thing", post(|| async { StatusCode::CREATED }))
            .route("/thing", get(|| async { StatusCode::OK }))
            .layer(axum::middleware::from_fn(record_mutations))
    }

    #[tokio::test]
    async fn mutations_pass_through_with_their_status() {
        let response = app()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/thing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }

    #[tokio::test]
    async fn reads_are_untouched() {
        let response = app()
            .oneshot(
                Request::builder()
                    .uri("/thing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::OK);
    }

    #[test]
    fn original_path_prefers_the_public_uri() {
        let mut req = Request::builder()
            .method("POST")
            .uri("/query")
            .body(axum::body::Body::empty())
            .unwrap();
        req.extensions_mut()
            .insert(axum::extract::OriginalUri("/api/query".parse().unwrap()));
        assert_eq!(original_path(&req), "/api/query");
        let req = Request::builder()
            .method("POST")
            .uri("/query")
            .body(axum::body::Body::empty())
            .unwrap();
        assert_eq!(original_path(&req), "/query");
    }

    #[tokio::test]
    async fn nested_router_keeps_the_public_path() {
        let inner = Router::new()
            .route("/thing", post(|| async { StatusCode::CREATED }))
            .layer(axum::middleware::from_fn(record_mutations));
        let app = Router::new().nest("/api", inner);
        let response = app
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/thing")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), StatusCode::CREATED);
    }
}

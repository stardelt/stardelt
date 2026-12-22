//! The routes an agent pod may call (#2873, Ask/Agent modes slice 1): a pod reads, and it may
//! run the harness's own four (`HARNESS`) — `agent_job_propose`, `model_proxy_chat`,
//! `statements_submit` and `statements_cancel`.
//!
//! The rule is decided from the contract, not from a list kept here: every route of
//! `openapi::document()` carries an `operationId`, and `nova/openapi/agent-classes.json` says
//! what that operation is to an agent (`read`, `metadata`, `data`, `destructive`, `execute`,
//! `admin`; stardelt/stardelt#2470). A change goes through a proposal a person approves in the
//! Agent panel, so an agent principal — a managed pod's token, `via: "agent"` — reaches the
//! `read` operations and `HARNESS`, and nothing else: never a pod's own lifecycle
//! (`agent_pods_`) and never a proposal's decision (`ask_action_`).

use std::sync::OnceLock;

use axum::http::Method;

/// The non-read operations the harness needs to work: the model through Nova's proxy, its
/// guarded SQL and proposing the checked plan of its own pod job. `python/stardelt/guarded_sql.py`
/// calls `statements_submit`, `statements_get` and `statements_cancel`; the get is a read and
/// needs no entry here, and `agent_job_proposal` is a read too.
const HARNESS: &[&str] = &[
    "agent_job_propose",
    "model_proxy_chat",
    "statements_submit",
    "statements_cancel",
];

/// A pod never manages pods and never decides a proposal, whatever its operation's class.
const NEVER_PREFIX: &[&str] = &["agent_pods_", "ask_action_"];

/// One segment of a contract path: a `{name}` placeholder or a literal.
#[derive(Debug)]
enum Segment {
    Param,
    Lit(String),
}

/// A path as its non-empty segments: `/api/statements/{id}` is `["api", "statements", "{id}"]`.
fn parts(path: &str) -> impl Iterator<Item = &str> {
    path.split('/').filter(|part| !part.is_empty())
}

/// A contract path as its segments: a `{name}` part is a placeholder, anything else a literal.
fn segments(path: &str) -> Vec<Segment> {
    parts(path)
        .map(|part| {
            if part.starts_with('{') && part.ends_with('}') {
                Segment::Param
            } else {
                Segment::Lit(part.to_string())
            }
        })
        .collect()
}

/// Every operation of the contract, by method, segments and `operationId`, built once.
fn table() -> &'static Vec<(Method, Vec<Segment>, &'static str)> {
    static TABLE: OnceLock<Vec<(Method, Vec<Segment>, &'static str)>> = OnceLock::new();
    TABLE.get_or_init(|| {
        let document = crate::openapi::document();
        let mut rows = Vec::new();
        for (path, item) in &document.paths.paths {
            let operations = [
                (Method::GET, &item.get),
                (Method::POST, &item.post),
                (Method::PUT, &item.put),
                (Method::PATCH, &item.patch),
                (Method::DELETE, &item.delete),
            ];
            for (method, operation) in operations {
                let Some(id) = operation
                    .as_ref()
                    .and_then(|operation| operation.operation_id.as_deref())
                else {
                    continue;
                };
                // The table is built once and lives as long as the process does.
                let id: &'static str = Box::leak(id.to_owned().into_boxed_str());
                rows.push((method, segments(path), id));
            }
        }
        rows
    })
}

/// The operation the request's method and path name, when the contract has one. A placeholder
/// matches any segment; the route with the most literals wins, so `/api/statements/{id}` never
/// shadows a longer, more specific path.
pub(crate) fn operation_for(method: &Method, path: &str) -> Option<&'static str> {
    let wanted: Vec<&str> = parts(path).collect();
    let mut best: Option<(usize, &'static str)> = None;
    'routes: for (route_method, route, id) in table() {
        if route_method != method || route.len() != wanted.len() {
            continue;
        }
        let mut literals = 0;
        for (segment, part) in route.iter().zip(&wanted) {
            match segment {
                Segment::Param => {}
                Segment::Lit(literal) => {
                    if literal != part {
                        continue 'routes;
                    }
                    literals += 1;
                }
            }
        }
        if best.is_none_or(|(most, _)| literals > most) {
            best = Some((literals, id));
        }
    }
    best.map(|(_, id)| id)
}

/// The operations `nova/openapi/agent-classes.json` carries, read once.
fn classes() -> &'static serde_json::Map<String, serde_json::Value> {
    static CLASSES: OnceLock<serde_json::Map<String, serde_json::Value>> = OnceLock::new();
    CLASSES.get_or_init(|| {
        let document: serde_json::Value =
            serde_json::from_str(include_str!("../../openapi/agent-classes.json"))
                .expect("nova/openapi/agent-classes.json is valid JSON");
        document["operations"]
            .as_object()
            .expect("agent-classes.json has an operations object")
            .clone()
    })
}

/// What the operation is to an agent (`read`, `metadata`, `data`, `destructive`, `execute`,
/// `admin`), when the contract classifies it.
fn class_of(op: &str) -> Option<&'static str> {
    classes().get(op)?.get("class")?.as_str()
}

/// The one sentence an agent pod's refusal carries: what it may do, and the operation it tried.
fn refusal(op: &str) -> String {
    format!(
        "an agent pod may only read; a change goes through a plan you approve in the Agent panel \
         ({op})"
    )
}

/// The operation an agent pod's request may call, or the sentence that says why it may not: a
/// read operation or one of `HARNESS`, never a `NEVER_PREFIX` operation, and nothing the
/// contract does not know.
pub(crate) fn agent_may_call(method: &Method, path: &str) -> Result<&'static str, String> {
    let Some(op) = operation_for(method, path) else {
        return Err(refusal("unknown route"));
    };
    if NEVER_PREFIX.iter().any(|prefix| op.starts_with(prefix)) {
        return Err(refusal(op));
    }
    if class_of(op) == Some("read") || HARNESS.contains(&op) {
        Ok(op)
    } else {
        Err(refusal(op))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn reads_and_the_harness_are_allowed() {
        for (method, path) in [
            (Method::GET, "/api/me"),
            (Method::GET, "/api/catalog/catalogs"),
            (Method::POST, "/api/models/ernie/v1/chat/completions"),
            (Method::POST, "/api/statements"),
            (Method::GET, "/api/statements/s1"),
            (Method::DELETE, "/api/statements/s1"),
            (Method::POST, "/api/agent-jobs/j1/propose"),
            (Method::GET, "/api/agent-jobs/j1/proposal/a1"),
        ] {
            assert!(
                agent_may_call(&method, path).is_ok(),
                "{method} {path} must be allowed"
            );
        }
    }

    #[test]
    fn writes_admin_decisions_and_pods_are_refused() {
        for (method, path, op) in [
            (Method::POST, "/api/query", "query_run"),
            (
                Method::POST,
                "/api/ask/actions/x/approve",
                "ask_action_approve",
            ),
            (
                Method::POST,
                "/api/ask/actions/x/reject",
                "ask_action_reject",
            ),
            (Method::DELETE, "/api/agent-pods/p", "agent_pods_stop"),
            (Method::POST, "/api/agent-pods", "agent_pods_create"),
            (
                Method::POST,
                "/api/agent-pods/p/jobs",
                "agent_pods_job_start",
            ),
            (Method::GET, "/api/admin/mcp-audit", "admin_mcp_audit"),
            (Method::POST, "/api/pipelines", "pipelines_create"),
        ] {
            let sentence = agent_may_call(&method, path)
                .expect_err(&format!("{method} {path} must be refused"));
            assert!(
                sentence.ends_with(&format!("({op})")),
                "{sentence} must name {op}"
            );
        }
    }

    #[test]
    fn an_unknown_route_is_refused() {
        let sentence = agent_may_call(&Method::GET, "/api/nope").expect_err("nothing names it");
        assert!(sentence.contains("(unknown route)"), "{sentence}");
    }

    #[test]
    fn every_harness_operation_exists() {
        for op in HARNESS {
            assert!(
                classes().contains_key(*op),
                "{op} is not an operation of agent-classes.json"
            );
        }
    }
}

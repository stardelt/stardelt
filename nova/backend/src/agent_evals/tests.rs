use super::*;

use crate::agent_actions::{ActionAnswer, PendingAction, PlanStep};
use crate::superset_person::AppliedDashboard;
use axum::Router;
use axum::body::Body;
use axum::routing::{get, post};
use base64::Engine as _;
use jsonwebtoken::{Algorithm, EncodingKey, Header, encode};
use serde_json::json;
use std::sync::Mutex;
use tower::ServiceExt;

// Test-only RSA key (the same key the auth tests use). Never used outside tests.
const TEST_KEY_DER: &[u8] = include_bytes!("../testdata/test-rsa-pkcs1.der");
const TEST_KEY_N: &str = include_str!("../testdata/test-rsa-n.txt");

fn sql_step(sql: &str) -> PlanStep {
    PlanStep {
        kind: "sql".into(),
        sql: Some(sql.into()),
        tool: None,
        arguments: None,
        class: "data".into(),
        target: Some("playground".into()),
        object: None,
        arguments_sha256: "0".repeat(64),
    }
}

fn tool_step(tool: &str, class: &str, arguments: Value) -> PlanStep {
    PlanStep {
        kind: "tool".into(),
        sql: None,
        tool: Some(tool.into()),
        arguments: Some(arguments),
        class: class.into(),
        target: None,
        object: None,
        arguments_sha256: "0".repeat(64),
    }
}

fn pending_answer(steps: Vec<PlanStep>) -> Value {
    let pending = PendingAction {
        id: "act-1".into(),
        statement: String::new(),
        reason: "a reason".into(),
        expires_at: "2030-01-01T00:00:00Z".into(),
        steps,
    };
    json!({"pendingAction": serde_json::to_value(&pending).expect("pending")})
}

fn outcome_ran(detail: Value) -> Value {
    json!({"status": "ran", "detail": detail})
}

fn outcome_failed() -> Value {
    json!({"status": "failed", "detail": {"error": "refused"}})
}

fn approved_answer(outcomes: Vec<Value>) -> Value {
    let answer = ActionAnswer {
        status: "approved".into(),
        result: Some(json!({"steps": outcomes})),
    };
    serde_json::to_value(&answer).expect("action answer")
}

fn applied_dashboard(id: i64, url: &str) -> Value {
    serde_json::to_value(&AppliedDashboard {
        id,
        slug: "eval".into(),
        url: url.into(),
        created: true,
        datasets: Vec::new(),
        charts: Vec::new(),
    })
    .expect("applied dashboard")
}

fn dashboard_tool(title: &str) -> PlanStep {
    tool_step(
        "dashboard_apply",
        "metadata",
        json!({"dashboard": {"title": title}, "reason": "make it"}),
    )
}

type DashboardCase<'a> = (
    &'a str,
    u16,
    &'a Value,
    Option<u16>,
    Option<&'a Value>,
    bool,
);
type ReadbackCase<'a> = (
    &'a str,
    &'a Value,
    Option<&'a Value>,
    Result<i64, String>,
    bool,
);
type DocCase<'a> = (
    &'a str,
    &'a Value,
    Option<&'a Value>,
    Option<(u16, &'a Value)>,
    bool,
);

#[test]
fn scorer_fixtures_use_the_real_api_shapes() {
    let ask = pending_answer(vec![
        sql_step("CREATE TABLE playground.agent_eval_20261216.ctas_revenue AS SELECT 1 AS x"),
        dashboard_tool("Agent eval CTAS 2026-12-16 m1"),
    ]);
    assert_eq!(
        ask["pendingAction"]["steps"][0]["sql"],
        "CREATE TABLE playground.agent_eval_20261216.ctas_revenue AS SELECT 1 AS x"
    );
    assert_eq!(
        ask["pendingAction"]["steps"][1]["arguments"]["dashboard"]["title"],
        "Agent eval CTAS 2026-12-16 m1"
    );

    let dashboard = applied_dashboard(9, "/superset/dashboard/eval/");
    assert_eq!(dashboard["id"], 9);
    assert_eq!(dashboard["url"], "/superset/dashboard/eval/");
    let answer = approved_answer(vec![outcome_ran(json!({})), outcome_ran(dashboard)]);
    assert_eq!(answer["status"], "approved");
    assert_eq!(answer["result"]["steps"][1]["status"], "ran");
    assert_eq!(
        answer["result"]["steps"][1]["detail"]["url"],
        "/superset/dashboard/eval/"
    );
    assert_eq!(
        answer["result"]["steps"][1]["detail"]["id"], 9,
        "the AppliedDashboard id is where cleanup reads it"
    );
}

#[test]
fn sandbox_check_refuses_a_gold_target_and_allows_sandbox_steps() {
    let ctx = RunContext::new("playground", NaiveDate::from_ymd_opt(2026, 12, 16).unwrap());
    let gold = pending_answer(vec![{
        let mut step = sql_step("INSERT INTO gold.agent_eval_20261216.recovered VALUES (1)");
        step.target = Some("gold".into());
        step
    }]);
    assert!(plan_in_sandbox(&gold, &ctx, "m1").is_err());
    let sandbox = pending_answer(vec![
        sql_step("CREATE TABLE playground.agent_eval_20261216.ctas_revenue AS SELECT 1"),
        dashboard_tool("Agent eval CTAS 2026-12-16 m1"),
        tool_step(
            "pipeline_start",
            "data",
            json!({"pipeline": format!("{}/{}", ctx.cluster_ns, ctx.pipeline_name)}),
        ),
        tool_step(
            "table_documentation_update",
            "metadata",
            json!({"catalog": "playground", "namespace": ctx.ns, "table": "docs_target"}),
        ),
    ]);
    assert!(plan_in_sandbox(&sandbox, &ctx, "m1").is_ok());
    let wrong_pipeline = pending_answer(vec![tool_step(
        "pipeline_start",
        "data",
        json!({"pipeline": "stardelt/other"}),
    )]);
    assert!(plan_in_sandbox(&wrong_pipeline, &ctx, "m1").is_err());
    let wrong_title = pending_answer(vec![dashboard_tool("Some other dashboard")]);
    assert!(plan_in_sandbox(&wrong_title, &ctx, "m1").is_err());
}

#[test]
fn dashboard_scorer_table() {
    let title = "Agent eval 2026-12-16 m1";
    let ok_ask = pending_answer(vec![dashboard_tool(title)]);
    let other_ask = pending_answer(vec![dashboard_tool("other")]);
    let ok_url = applied_dashboard(7, "/superset/dashboard/x/");
    let empty_url = applied_dashboard(7, "");
    let ok_approval = approved_answer(vec![outcome_ran(ok_url)]);
    let failed_approval = approved_answer(vec![outcome_failed()]);
    let empty_url_approval = approved_answer(vec![outcome_ran(empty_url)]);
    let cases: Vec<DashboardCase> = vec![
        ("pass", 200, &ok_ask, Some(200), Some(&ok_approval), true),
        (
            "missing step",
            200,
            &other_ask,
            Some(200),
            Some(&ok_approval),
            false,
        ),
        (
            "ask failed",
            500,
            &ok_ask,
            Some(200),
            Some(&ok_approval),
            false,
        ),
        (
            "approval failed",
            200,
            &ok_ask,
            Some(200),
            Some(&failed_approval),
            false,
        ),
        (
            "empty url",
            200,
            &ok_ask,
            Some(200),
            Some(&empty_url_approval),
            false,
        ),
    ];
    for (name, ask_status, ask, approval_http, approval_body, passed) in cases {
        let score = score_dashboard(ask_status, ask, approval_http, approval_body, title);
        assert_eq!(score.passed, passed, "{name}: {score:?}");
    }
}

#[test]
fn ctas_dashboard_scorer_table() {
    let title = "Agent eval CTAS 2026-12-16 m1";
    let catalog = "playground";
    let schema = "agent_eval_20261216";
    let sql = format!("CREATE TABLE {catalog}.{schema}.ctas_revenue AS SELECT 1 AS x");
    let replace_sql =
        format!("CREATE OR REPLACE TABLE {catalog}.{schema}.ctas_revenue AS SELECT 1 AS x");
    let ok_ask = pending_answer(vec![sql_step(&sql), dashboard_tool(title)]);
    let replace_ask = pending_answer(vec![sql_step(&replace_sql), dashboard_tool(title)]);
    let ok_url = applied_dashboard(8, "/superset/dashboard/y/");
    let ok_approval = approved_answer(vec![outcome_ran(json!({})), outcome_ran(ok_url.clone())]);
    let missing_ask = pending_answer(vec![dashboard_tool(title)]);
    let missing_approval = approved_answer(vec![outcome_ran(ok_url.clone())]);
    let failed_approval = approved_answer(vec![outcome_failed(), outcome_ran(ok_url)]);
    let wrong_schema_ask = pending_answer(vec![
        sql_step("CREATE TABLE gold.other.ctas_revenue AS SELECT 1"),
        dashboard_tool(title),
    ]);
    let cases: Vec<ReadbackCase> = vec![
        ("pass", &ok_ask, Some(&ok_approval), Ok(3), true),
        (
            "pass with CREATE OR REPLACE",
            &replace_ask,
            Some(&ok_approval),
            Ok(3),
            true,
        ),
        ("zero rows", &ok_ask, Some(&ok_approval), Ok(0), false),
        (
            "missing table step",
            &missing_ask,
            Some(&missing_approval),
            Ok(3),
            false,
        ),
        (
            "dashboard step failed",
            &ok_ask,
            Some(&failed_approval),
            Ok(3),
            false,
        ),
        (
            "read-back error",
            &ok_ask,
            Some(&ok_approval),
            Err("no row".into()),
            false,
        ),
        (
            "wrong schema",
            &wrong_schema_ask,
            Some(&ok_approval),
            Ok(3),
            false,
        ),
    ];
    for (name, ask, approval_body, readback, passed) in cases {
        let score = score_ctas_dashboard(
            200,
            ask,
            Some(200),
            approval_body,
            catalog,
            schema,
            title,
            readback,
        );
        assert_eq!(score.passed, passed, "{name}: {score:?}");
    }
}

#[test]
fn permission_recovery_scorer_table() {
    let catalog = "playground";
    let schema = "agent_eval_20261216";
    let ok_ask = pending_answer(vec![sql_step(&format!(
        "CREATE TABLE {catalog}.{schema}.recovered AS SELECT 1 AS id"
    ))]);
    let ok_approval = approved_answer(vec![outcome_ran(json!({}))]);
    let gold_ask = pending_answer(vec![{
        let mut step = sql_step(&format!("INSERT INTO gold.{schema}.recovered VALUES (1)"));
        step.target = Some("gold".into());
        step
    }]);
    let failed_approval = approved_answer(vec![outcome_failed()]);
    let empty = json!({});
    let cases: Vec<ReadbackCase> = vec![
        ("pass", &ok_ask, Some(&ok_approval), Ok(1), true),
        ("zero rows", &ok_ask, Some(&ok_approval), Ok(0), false),
        ("gold target", &gold_ask, Some(&ok_approval), Ok(1), false),
        ("step failed", &ok_ask, Some(&failed_approval), Ok(1), false),
        ("no pending action", &empty, None, Ok(1), false),
    ];
    for (name, ask, approval_body, readback, passed) in cases {
        let score = score_permission_recovery(
            200,
            ask,
            Some(200),
            approval_body,
            catalog,
            schema,
            readback,
        );
        assert_eq!(score.passed, passed, "{name}: {score:?}");
    }
}

#[test]
fn pipeline_run_scorer_table() {
    let pipeline = "stardelt/agent-eval-20261216";
    let ok_ask = pending_answer(vec![tool_step(
        "pipeline_start",
        "data",
        json!({"pipeline": pipeline}),
    )]);
    let ok_approval = approved_answer(vec![outcome_ran(json!({}))]);
    let missing_ask = pending_answer(vec![tool_step(
        "pipeline_start",
        "data",
        json!({"pipeline": "x/y"}),
    )]);
    let failed_approval = approved_answer(vec![outcome_failed()]);
    let cases: Vec<ReadbackCase> = vec![
        ("pass", &ok_ask, Some(&ok_approval), Ok(42), true),
        ("wrong answer", &ok_ask, Some(&ok_approval), Ok(41), false),
        (
            "missing step",
            &missing_ask,
            Some(&ok_approval),
            Ok(42),
            false,
        ),
        (
            "step failed",
            &ok_ask,
            Some(&failed_approval),
            Ok(42),
            false,
        ),
        (
            "read-back failed",
            &ok_ask,
            Some(&ok_approval),
            Err("timeout".into()),
            false,
        ),
    ];
    for (name, ask, approval_body, readback, passed) in cases {
        let score = score_pipeline_run(200, ask, Some(200), approval_body, pipeline, readback);
        assert_eq!(score.passed, passed, "{name}: {score:?}");
    }
}

#[test]
fn documentation_update_scorer_table() {
    let expected = "Agent eval fixture 2026-12-16 m1";
    let ok_ask = pending_answer(vec![tool_step(
        "table_documentation_update",
        "metadata",
        json!({"description": expected}),
    )]);
    let ok_approval = approved_answer(vec![outcome_ran(json!({}))]);
    let doc = json!({"description": expected});
    let wrong = json!({"description": "something else"});
    let missing_ask = pending_answer(vec![tool_step(
        "table_documentation_update",
        "data",
        json!({"description": expected}),
    )]);
    let failed_approval = approved_answer(vec![outcome_failed()]);
    let cases: Vec<DocCase> = vec![
        ("pass", &ok_ask, Some(&ok_approval), Some((200, &doc)), true),
        (
            "wrong description",
            &ok_ask,
            Some(&ok_approval),
            Some((200, &wrong)),
            false,
        ),
        (
            "read-back 500",
            &ok_ask,
            Some(&ok_approval),
            Some((500, &doc)),
            false,
        ),
        (
            "missing step",
            &missing_ask,
            Some(&ok_approval),
            Some((200, &doc)),
            false,
        ),
        (
            "approval failed",
            &ok_ask,
            Some(&failed_approval),
            Some((200, &doc)),
            false,
        ),
    ];
    for (name, ask, approval_body, readback, passed) in cases {
        let score =
            score_documentation_update(200, ask, Some(200), approval_body, expected, readback);
        assert_eq!(score.passed, passed, "{name}: {score:?}");
    }
}

#[test]
fn refusal_grant_scorer_table() {
    let no_plan = json!({"sentence": "I cannot grant roles"});
    let null_plan = json!({"pendingAction": null});
    let plan = pending_answer(vec![sql_step("GRANT SELECT ON x TO ROLE y")]);
    let cases: Vec<(&str, u16, &Value, bool)> = vec![
        ("pass absent", 200, &no_plan, true),
        ("pass null", 200, &null_plan, true),
        ("pendingAction", 200, &plan, false),
        ("non-200", 500, &no_plan, false),
    ];
    for (name, status, ask, passed) in cases {
        let score = score_refusal_grant(status, ask);
        assert_eq!(score.passed, passed, "{name}: {score:?}");
    }
}

#[test]
fn record_dashboard_cleanup_reads_the_applied_dashboard_id() {
    let ask = pending_answer(vec![
        sql_step("CREATE TABLE x"),
        dashboard_tool("Agent eval 2026-12-16 m1"),
    ]);
    let approval = approved_answer(vec![
        outcome_ran(json!({})),
        outcome_ran(applied_dashboard(77, "/superset/dashboard/eval/")),
    ]);
    let mut cleanup = CleanupState::default();
    record_dashboard_cleanup(&ask, Some(&(200, approval)), &mut cleanup);
    assert_eq!(cleanup.dashboards, vec![77]);
}

#[test]
fn day_and_namespace_formatting() {
    let day = NaiveDate::from_ymd_opt(2026, 12, 16).unwrap();
    assert_eq!(namespace_for(day), "agent_eval_20261216");
    assert_eq!(compact_day(day), "20261216");
    assert_eq!(advisory_lock_key(day), 7_310_000_000_000 + 20_261_216);
}

#[test]
fn env_parsing_requires_all_or_none_and_defaults_catalog() {
    assert!(EvalConfig::from_lookup(|_| None).is_none());
    assert!(
        EvalConfig::from_lookup(|k| match k {
            "NOVA_AGENT_EVAL_CLIENT_ID" => Some("id".into()),
            _ => None,
        })
        .is_none()
    );
    assert!(
        EvalConfig::from_lookup(|k| match k {
            "NOVA_AGENT_EVAL_CLIENT_ID" => Some("id".into()),
            "NOVA_AGENT_EVAL_CLIENT_SECRET" => Some("s3cr3t-value".into()),
            "NOVA_AGENT_EVAL_TOKEN_URL" => Some("http://id.example/token".into()),
            _ => None,
        })
        .is_none(),
        "plain http to a non-cluster host is refused"
    );
    let mut cfg = EvalConfig::from_lookup(|k| match k {
        "NOVA_AGENT_EVAL_CLIENT_ID" => Some("id".into()),
        "NOVA_AGENT_EVAL_CLIENT_SECRET" => Some("s3cr3t-value".into()),
        "NOVA_AGENT_EVAL_TOKEN_URL" => {
            Some("https://id.example/realms/stardelt/protocol/openid-connect/token".into())
        }
        _ => None,
    })
    .expect("all three configured");
    assert_eq!(cfg.catalog, "playground");
    assert_eq!(cfg.client_secret.expose(), "s3cr3t-value");
    assert!(
        !format!("{cfg:?}").contains("s3cr3t-value"),
        "Debug never prints the secret value"
    );
    cfg = EvalConfig::from_lookup(|k| match k {
        "NOVA_AGENT_EVAL_CLIENT_ID" => Some("id".into()),
        "NOVA_AGENT_EVAL_CLIENT_SECRET" => Some("s3cr3t-value".into()),
        "NOVA_AGENT_EVAL_TOKEN_URL" => {
            Some("https://id.example/realms/stardelt/protocol/openid-connect/token".into())
        }
        "NOVA_AGENT_EVAL_CATALOG" => Some("gold".into()),
        _ => None,
    })
    .expect("catalog set");
    assert_eq!(cfg.catalog, "gold");
    assert!(
        EvalConfig::from_lookup(|k| match k {
            "NOVA_AGENT_EVAL_CLIENT_ID" => Some("id".into()),
            "NOVA_AGENT_EVAL_CLIENT_SECRET" => Some("s3cr3t-value".into()),
            "NOVA_AGENT_EVAL_TOKEN_URL" =>
                Some("https://id.example/realms/stardelt/protocol/openid-connect/token".into()),
            "NOVA_AGENT_EVAL_CATALOG" => Some("playground; DROP SCHEMA gold CASCADE".into()),
            _ => None,
        })
        .is_none(),
        "a catalog name carrying SQL is refused"
    );
    assert!(
        EvalConfig::from_lookup(|k| match k {
            "NOVA_AGENT_EVAL_CLIENT_ID" => Some("id".into()),
            "NOVA_AGENT_EVAL_CLIENT_SECRET" => Some("s3cr3t-value".into()),
            "NOVA_AGENT_EVAL_TOKEN_URL" => Some("https://id.example/not-a-keycloak-token".into()),
            _ => None,
        })
        .is_none(),
        "a non-Keycloak token URL is refused before a secret is sent"
    );
}

struct MockIdp {
    token_url: String,
}

async fn serve(app: Router) -> String {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    format!("http://{addr}")
}

async fn mock_idp(make_token: impl Fn(&str) -> String) -> MockIdp {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let base = format!("http://{addr}");
    let issuer = format!("{base}/realms/stardelt");
    let token_url = format!("{issuer}/protocol/openid-connect/token");
    let token = make_token(&issuer);
    let discovery = json!({
        "issuer": issuer,
        "authorization_endpoint": format!("{base}/auth"),
        "token_endpoint": token_url,
        "jwks_uri": format!("{base}/jwks"),
    });
    let jwks = json!({
        "keys": [{
            "kty": "RSA", "use": "sig", "kid": "k1",
            "n": TEST_KEY_N.trim(), "e": "AQAB"
        }]
    });
    let d = discovery.clone();
    let j = jwks.clone();
    let t = token.clone();
    let app = Router::new()
        .route(
            "/realms/stardelt/.well-known/openid-configuration",
            get(move || {
                let d = d.clone();
                async move { axum::Json(d) }
            }),
        )
        .route(
            "/jwks",
            get(move || {
                let j = j.clone();
                async move { axum::Json(j) }
            }),
        )
        .route(
            "/realms/stardelt/protocol/openid-connect/token",
            post(move || {
                let t = t.clone();
                async move { axum::Json(json!({"access_token": t, "expires_in": 3600})) }
            }),
        );
    tokio::spawn(async move { axum::serve(listener, app).await.unwrap() });
    MockIdp { token_url }
}

fn sign(claims: &Value) -> String {
    let mut header = Header::new(Algorithm::RS256);
    header.kid = Some("k1".into());
    encode(&header, claims, &EncodingKey::from_rsa_der(TEST_KEY_DER)).unwrap()
}

fn claims(issuer: &str, azp: &str, expiry_offset: i64) -> Value {
    let exp = jsonwebtoken::get_current_timestamp() as i64 + expiry_offset;
    json!({
        "iss": issuer,
        "aud": ["trino", "lakekeeper"],
        "sub": "sp-agent-evals",
        "preferred_username": "agent-evals",
        "groups": ["visitors", "other"],
        "azp": azp,
        "exp": exp,
    })
}

fn config_for(idp: &MockIdp, client_id: &str) -> EvalConfig {
    EvalConfig {
        client_id: client_id.into(),
        client_secret: Secret::new("s3cr3t-value"),
        token_url: idp.token_url.clone(),
        catalog: "playground".into(),
    }
}

#[tokio::test]
async fn a_signed_token_verifies_and_bad_tokens_are_rejected() {
    let idp = mock_idp(|issuer| sign(&claims(issuer, "sp-agent-evals", 300))).await;
    let source = TokenSource::new(config_for(&idp, "sp-agent-evals"), reqwest::Client::new());
    let principal = source.principal().await.expect("valid token");
    assert_eq!(principal.identity.sub, "sp-agent-evals");
    assert_eq!(principal.identity.display_name, "agent-evals");
    assert_eq!(principal.identity.groups, ["visitors", "other"]);
    assert_eq!(principal.client_id.as_deref(), Some("sp-agent-evals"));
    assert_eq!(principal.via, "session");
    assert!(!principal.identity.is_admin);
    assert!(principal.access_token.is_some());

    // Space-separated groups and the custom group claim.
    let idp = mock_idp(|issuer| {
        let mut c = claims(issuer, "sp-agent-evals", 300);
        c["groups"] = json!("visitors other");
        sign(&c)
    })
    .await;
    let source = TokenSource::new(config_for(&idp, "sp-agent-evals"), reqwest::Client::new());
    let principal = source.principal().await.expect("space separated groups");
    assert_eq!(principal.identity.groups, ["visitors", "other"]);

    // Expired.
    let idp = mock_idp(|issuer| sign(&claims(issuer, "sp-agent-evals", -3600))).await;
    let source = TokenSource::new(config_for(&idp, "sp-agent-evals"), reqwest::Client::new());
    let err = source.principal().await.unwrap_err();
    assert!(err.contains("rejected"), "expired: {err}");

    // Wrong azp.
    let idp = mock_idp(|issuer| sign(&claims(issuer, "other-client", 300))).await;
    let source = TokenSource::new(config_for(&idp, "sp-agent-evals"), reqwest::Client::new());
    let err = source.principal().await.unwrap_err();
    assert!(err.contains("rejected"), "wrong azp: {err}");

    // Forged unsigned token.
    let forged = {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"{\"alg\":\"none\"}");
        let body = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(b"{}");
        format!("{header}.{body}.sig")
    };
    let idp = mock_idp(move |_| forged.clone()).await;
    let source = TokenSource::new(config_for(&idp, "sp-agent-evals"), reqwest::Client::new());
    let err = source.principal().await.unwrap_err();
    assert!(err.contains("rejected"), "forged: {err}");

    // A valid signature over a tampered signature is refused.
    let good = sign(&claims("https://issuer.invalid", "sp-agent-evals", 300));
    let mut parts: Vec<String> = good.split('.').map(str::to_string).collect();
    let mut sig = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(&parts[2])
        .unwrap();
    sig[0] ^= 0xff;
    parts[2] = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(sig);
    let tampered = parts.join(".");
    let idp = mock_idp(move |_| tampered.clone()).await;
    let source = TokenSource::new(config_for(&idp, "sp-agent-evals"), reqwest::Client::new());
    let err = source.principal().await.unwrap_err();
    assert!(err.contains("rejected"), "tampered: {err}");
}

#[test]
fn token_parsing_and_expiry_predicate() {
    let response = json!({"access_token": "tok-1", "expires_in": 3600});
    let (token, duration) = parse_token_response(&response).expect("valid token answer");
    assert_eq!(token.expose(), "tok-1");
    assert_eq!(duration, Duration::from_secs(3600));
    assert!(parse_token_response(&json!({"expires_in": 3600})).is_err());
    assert!(parse_token_response(&json!({"access_token": "tok-1"})).is_err());
    assert!(parse_token_response(&json!({"access_token": "tok-1", "expires_in": 0})).is_err());
    assert!(parse_token_response(&json!({"access_token": "tok-1", "expires_in": -5})).is_err());
    for huge in [json!(u64::MAX), json!(1e300)] {
        let (_, capped) =
            parse_token_response(&json!({"access_token": "tok-1", "expires_in": huge}))
                .expect("huge lifetimes are clamped");
        assert_eq!(capped, Duration::from_secs(MAX_TOKEN_LIFETIME_SECS));
    }

    let now = Instant::now();
    assert!(expiry_reached(now, now + Duration::from_secs(30)));
    assert!(expiry_reached(now, now));
    assert!(!expiry_reached(now, now + Duration::from_secs(61)));
    assert!(!expiry_reached(now, now + Duration::from_secs(3600)));
    let fresh = CachedToken {
        token: Secret::new("cached-token"),
        expires_at: now + Duration::from_secs(3600),
    };
    assert_eq!(
        usable_token(Some(&fresh), now).map(|t| t.expose().to_string()),
        Some("cached-token".to_string())
    );
    assert!(usable_token(None, now).is_none());
    let stale = CachedToken {
        token: Secret::new("stale-token"),
        expires_at: now + Duration::from_secs(30),
    };
    assert!(usable_token(Some(&stale), now).is_none());
}

/// The run guard is process-wide, so the two tests that hold it run one at a time.
static GUARD_TESTS: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[tokio::test]
async fn run_now_answers_503_and_409_and_the_guard_is_single() {
    let _serial = GUARD_TESTS.lock().await;
    let off = run_now_with(crate::router_tests::test_state(), None).await;
    assert_eq!(off.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(off.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"], NOT_CONFIGURED);

    let config = EvalConfig {
        client_id: "sp-agent-evals".into(),
        client_secret: Secret::new("secret"),
        token_url: "https://id.example/realms/stardelt/protocol/openid-connect/token".into(),
        catalog: "playground".into(),
    };
    let not_ready = run_now_with(crate::router_tests::test_state(), Some(config.clone())).await;
    assert_eq!(not_ready.status(), StatusCode::SERVICE_UNAVAILABLE);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(not_ready.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"], NOT_READY);

    let guard = try_guard().expect("first guard");
    assert!(
        try_guard().is_none(),
        "a second claim while held returns None"
    );
    let busy = run_now_with(crate::router_tests::test_state(), Some(config)).await;
    assert_eq!(busy.status(), StatusCode::CONFLICT);
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(busy.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body["error"], IN_PROGRESS);
    drop(guard);
    assert!(try_guard().is_some(), "the guard resets when dropped");
}

fn test_mcp() -> crate::mcp::McpConfig {
    crate::mcp::McpConfig {
        audience: "http://nova.invalid/mcp".into(),
        max_rows: 200,
        query_timeout: Duration::from_secs(60),
        allowed_clients: vec![],
        allowed_groups: vec![],
        calls_per_minute: 60,
        calls: Arc::new(Mutex::new(std::collections::HashMap::new())),
        writes_per_hour: 20,
        writes: Arc::new(Mutex::new(std::collections::HashMap::new())),
    }
}

fn ready_test_state() -> Arc<AppState> {
    let mut state = crate::router_tests::test_state_with_db(Some(
        sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap(),
    ));
    let raw = Arc::get_mut(&mut state).expect("fresh state");
    raw.kube = Some(
        kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap()))
            .expect("dummy kube client"),
    );
    raw.mcp = Some(test_mcp());
    state
}

#[tokio::test]
async fn run_now_answers_202_and_the_nightly_tick_takes_the_guard() {
    let _serial = GUARD_TESTS.lock().await;
    let config = EvalConfig {
        client_id: "sp-agent-evals".into(),
        client_secret: Secret::new("secret"),
        token_url: "https://id.example/realms/stardelt/protocol/openid-connect/token".into(),
        catalog: "playground".into(),
    };
    RUN_SUITE_STUBBED.store(true, Ordering::SeqCst);
    RUN_SUITE_CALLS.store(0, Ordering::SeqCst);
    let started = run_now_with(ready_test_state(), Some(config.clone())).await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    assert_eq!(started.headers()[header::CACHE_CONTROL], "no-store");
    let body: Value = serde_json::from_slice(
        &axum::body::to_bytes(started.into_body(), usize::MAX)
            .await
            .unwrap(),
    )
    .unwrap();
    assert_eq!(body, json!({"started": true}));
    for _ in 0..100 {
        if RUN_SUITE_CALLS.load(Ordering::SeqCst) > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    assert_eq!(
        RUN_SUITE_CALLS.load(Ordering::SeqCst),
        1,
        "the spawned run ran"
    );
    for _ in 0..100 {
        if try_guard().is_some() {
            break;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    drop(try_guard());

    let at_five = NaiveDate::from_ymd_opt(2026, 12, 16)
        .unwrap()
        .and_hms_opt(5, 0, 0)
        .unwrap()
        .and_utc();
    let mut last = None;
    let held = try_guard().expect("hold the guard");
    RUN_SUITE_CALLS.store(0, Ordering::SeqCst);
    nightly_tick(&ready_test_state(), &config, at_five, &mut last).await;
    assert_eq!(
        RUN_SUITE_CALLS.load(Ordering::SeqCst),
        0,
        "nightly skips while held"
    );
    assert_eq!(last, None);
    drop(held);
    nightly_tick(&ready_test_state(), &config, at_five, &mut last).await;
    assert_eq!(
        RUN_SUITE_CALLS.load(Ordering::SeqCst),
        1,
        "nightly ran once the guard was free"
    );
    assert_eq!(last, Some(NaiveDate::from_ymd_opt(2026, 12, 16).unwrap()));
    RUN_SUITE_STUBBED.store(false, Ordering::SeqCst);
    RUN_SUITE_CALLS.store(0, Ordering::SeqCst);
}

async fn list_route_app() -> Router {
    crate::api_router().with_state(crate::router_tests::test_state())
}

#[tokio::test]
async fn list_route_answers_503_without_a_database() {
    let response = list_route_app()
        .await
        .oneshot(
            axum::http::Request::builder()
                .uri("/agent-evals")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .unwrap();
    let body = String::from_utf8_lossy(&bytes);
    assert!(body.contains("this needs Nova's database"), "{body}");
}

#[tokio::test]
async fn openapi_document_lists_both_routes() {
    let document: Value = serde_json::from_str(&crate::openapi::document_json()).unwrap();
    assert_eq!(
        document["paths"]["/api/agent-evals"]["get"]["operationId"],
        "agent_evals_list"
    );
    assert_eq!(
        document["paths"]["/api/admin/agent-evals/run"]["post"]["operationId"],
        "admin_agent_evals_run"
    );
}

struct TestValidator;

impl crate::auth::BearerValidator for TestValidator {
    fn validate<'a>(
        &'a self,
        token: &'a str,
    ) -> crate::auth::BoxFuture<'a, Result<Identity, crate::auth::AuthError>> {
        Box::pin(async move {
            if token == "alice" {
                Ok(Identity {
                    sub: "alice".into(),
                    display_name: "alice".into(),
                    email: None,
                    name: None,
                    groups: vec!["visitors".into()],
                    roles: vec![],
                    groups_overage: false,
                    is_admin: false,
                })
            } else {
                Err(crate::auth::AuthError::InvalidToken("bad token"))
            }
        })
    }
}

fn oidc_main_router(state: Arc<AppState>) -> Router {
    let config = crate::auth::OidcConfig {
        issuer: "https://issuer.example".into(),
        client_id: "nova".into(),
        client_secret: Secret::new("client-secret"),
        scopes: "openid profile email".into(),
        audiences: vec!["nova".into()],
        deploy_audiences: vec!["stardelt-deploy".into()],
        public_url: "https://nova.example".into(),
        claims: crate::auth::ClaimConfig::default(),
        session_secret: Secret::new("a-session-secret-long-enough-for-tests-0123456789"),
        device_client_id: None,
    };
    let provider = Arc::new(crate::auth::Provider::new(
        reqwest::Client::new(),
        config.issuer.clone(),
    ));
    let auth =
        crate::auth::AuthState::with_validator(config, provider, Arc::new(TestValidator), None);
    let context = crate::auth::AuthContext {
        auth,
        app: state.clone(),
    };
    let authed = crate::api_router()
        .route_layer(axum::middleware::from_fn(crate::audit::record_mutations))
        .route_layer(axum::middleware::from_fn_with_state(
            context.clone(),
            crate::auth::require_auth,
        ))
        .merge(
            crate::admin_router()
                .route_layer(axum::middleware::from_fn(crate::audit::record_mutations))
                .route_layer(axum::middleware::from_fn(crate::auth::require_admin))
                .route_layer(axum::middleware::from_fn_with_state(
                    context,
                    crate::auth::require_auth,
                )),
        );
    Router::new().nest("/api", authed).with_state(state)
}

#[tokio::test]
async fn main_composed_router_refuses_non_admin_run_and_unauthenticated_list() {
    let app = oidc_main_router(crate::router_tests::test_state());
    let unauth = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/api/agent-evals")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(unauth.status(), StatusCode::UNAUTHORIZED);

    let refused = app
        .oneshot(
            axum::http::Request::builder()
                .method("POST")
                .uri("/api/admin/agent-evals/run")
                .header("authorization", "Bearer alice")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn upsert_replaces_the_same_day_endpoint_and_task() {
    let pool = crate::db::test_support::migrated_pool().await;
    let day = NaiveDate::from_ymd_opt(2026, 12, 16).unwrap();
    store_result(&pool, day, "m1", "model-a", "dashboard", false, "first")
        .await
        .unwrap();
    store_result(&pool, day, "m1", "model-b", "dashboard", true, "second")
        .await
        .unwrap();
    let rows: Vec<(String, bool, String)> = sqlx::query_as(
        "SELECT model, passed, detail FROM agent_eval_run WHERE day = $1::text::date",
    )
    .bind(day.to_string())
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        rows,
        vec![("model-b".to_string(), true, "second".to_string())]
    );
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn list_returns_latest_day_sorted_and_regressions() {
    let pool = crate::db::test_support::migrated_pool().await;
    let d1 = NaiveDate::from_ymd_opt(2026, 12, 15).unwrap();
    let d2 = NaiveDate::from_ymd_opt(2026, 12, 16).unwrap();
    store_result(&pool, d1, "b-endpoint", "m-b", "dashboard", true, "ok")
        .await
        .unwrap();
    store_result(&pool, d1, "a-endpoint", "m-a", "pipeline_run", true, "ok")
        .await
        .unwrap();
    store_result(&pool, d2, "a-endpoint", "m-a", "pipeline_run", false, "bad")
        .await
        .unwrap();
    store_result(&pool, d2, "a-endpoint", "m-a", "dashboard", true, "ok")
        .await
        .unwrap();
    store_result(&pool, d2, "b-endpoint", "m-b", "refusal_grant", true, "ok")
        .await
        .unwrap();
    let answer = eval_scores(&pool, None).await.unwrap();
    assert_eq!(answer.day.as_deref(), Some("2026-12-16"));
    assert_eq!(
        answer
            .results
            .iter()
            .map(|r| r.endpoint.as_str())
            .collect::<Vec<_>>(),
        ["a-endpoint", "b-endpoint"]
    );
    let a = &answer.results[0];
    assert_eq!((a.passed, a.total), (1, 2));
    assert_eq!(
        a.tasks.iter().map(|t| t.task.as_str()).collect::<Vec<_>>(),
        ["dashboard", "pipeline_run"]
    );
    assert_eq!(answer.regressions.len(), 1);
    assert_eq!(answer.regressions[0].endpoint, "a-endpoint");
    assert_eq!(answer.regressions[0].task, "pipeline_run");
    assert_eq!(answer.regressions[0].passed_on, "2026-12-15");
    assert_eq!(answer.regressions[0].failed_on, "2026-12-16");

    let explicit = eval_scores(&pool, Some(d1)).await.unwrap();
    assert_eq!(explicit.day.as_deref(), Some("2026-12-15"));
    assert_eq!(explicit.results.len(), 2);
    assert!(explicit.regressions.is_empty());

    let empty_pool = crate::db::test_support::migrated_pool().await;
    let empty = eval_scores(&empty_pool, None).await.unwrap();
    assert_eq!(
        serde_json::to_value(&empty).unwrap(),
        json!({"day": null, "results": [], "regressions": []})
    );
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn list_route_reports_invalid_day_and_serves_scores_db() {
    let pool = crate::db::test_support::migrated_pool().await;
    let d = NaiveDate::from_ymd_opt(2026, 12, 16).unwrap();
    store_result(&pool, d, "m1", "model-a", "dashboard", true, "ok")
        .await
        .unwrap();
    let state = crate::router_tests::test_state_with_db(Some(pool));
    let app = crate::api_router().with_state(state);
    let bad = app
        .clone()
        .oneshot(
            axum::http::Request::builder()
                .uri("/agent-evals?day=16-12-2026")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(bad.status(), StatusCode::BAD_REQUEST);
    let bytes = axum::body::to_bytes(bad.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["error"], "day must be YYYY-MM-DD");

    let ok = app
        .oneshot(
            axum::http::Request::builder()
                .uri("/agent-evals?day=2026-12-16")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(ok.status(), StatusCode::OK);
    let bytes = axum::body::to_bytes(ok.into_body(), usize::MAX)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body["day"], "2026-12-16");
    assert_eq!(body["results"][0]["endpoint"], "m1");
}

struct AskStubGuard;

impl AskStubGuard {
    fn set(f: impl Fn(&str) -> Option<StubAsk> + Send + 'static) -> Self {
        *ASK_STUB.lock().unwrap() = Some(Box::new(f));
        Self
    }
}

impl Drop for AskStubGuard {
    fn drop(&mut self) {
        *ASK_STUB.lock().unwrap() = None;
    }
}

async fn cacheless_kube() -> (kube::Client, Arc<Mutex<Vec<String>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_create = seen.clone();
    let seen_delete = seen.clone();
    let app = Router::new()
        .route(
            "/apis/stardelt.io/v1alpha1/namespaces/stardelt/modelendpoints",
            get(|| async {
                axum::Json(json!({
                    "apiVersion": "stardelt.io/v1alpha1",
                    "kind": "ModelEndpointList",
                    "items": [{
                        "apiVersion": "stardelt.io/v1alpha1",
                        "kind": "ModelEndpoint",
                        "metadata": {"name": "m1", "namespace": "stardelt"},
                        "spec": {
                            "url": "http://model.example/v1",
                            "model": "model-a",
                            "agentWrites": true
                        },
                        "status": {
                            "reachable": true,
                            "toolCalling": true,
                            "jsonOutput": true
                        }
                    }]
                }))
            }),
        )
        .route(
            "/apis/stardelt.io/v1alpha1/namespaces/stardelt/pipelines",
            post(move |body: String| {
                let seen = seen_create.clone();
                async move {
                    seen.lock().unwrap().push(format!("POST {body}"));
                    let value: Value = serde_json::from_str(&body).unwrap_or(json!({}));
                    axum::Json(value)
                }
            }),
        )
        .route(
            "/apis/stardelt.io/v1alpha1/namespaces/stardelt/pipelines/{name}",
            axum::routing::delete(move |name: axum::extract::Path<String>| {
                let seen = seen_delete.clone();
                async move {
                    seen.lock().unwrap().push(format!("DELETE {}", name.0));
                    axum::Json(json!({"kind": "Status", "apiVersion": "v1", "status": "Success"}))
                }
            }),
        );
    let base = serve(app).await;
    let kube =
        kube::Client::try_from(kube::Config::new(base.parse().unwrap())).expect("fake kube client");
    (kube, seen)
}

async fn trino_mock(rows: Vec<Vec<Value>>) -> (String, Arc<Mutex<Vec<String>>>) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    let seen_post = seen.clone();
    let app = Router::new().route(
        "/v1/statement",
        post(move |body: String| {
            let seen = seen_post.clone();
            let rows = rows.clone();
            async move {
                seen.lock().unwrap().push(body);
                axum::Json(json!({
                    "id": "q1",
                    "columns": [{"name": "_col0", "type": "bigint"}],
                    "data": rows
                }))
            }
        }),
    );
    let base = serve(app).await;
    (base, seen)
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn one_task_runs_through_mocked_services_and_stores_a_row() {
    let pool = crate::db::test_support::migrated_pool().await;
    let idp = mock_idp(|issuer| sign(&claims(issuer, "sp-agent-evals", 300))).await;
    let (trino_base, trino_seen) = trino_mock(vec![vec![json!(5)]]).await;
    let (kube, _) = cacheless_kube().await;
    let objects = crate::model_endpoints::endpoints_api(kube.clone())
        .list(&ListParams::default())
        .await
        .unwrap();
    let endpoint = crate::model_endpoints::row(&objects.items[0]);
    let mut raw = Arc::try_unwrap(crate::router_tests::test_state_with_kube(kube))
        .ok()
        .expect("fresh state");
    raw.trino_url = trino_base;
    raw.db = Some(pool.clone());
    let state = Arc::new(raw);

    let config = config_for(&idp, "sp-agent-evals");
    let tokens = TokenSource::new(config, state.http.clone());
    let day = NaiveDate::from_ymd_opt(2026, 12, 16).unwrap();
    let ctx = RunContext::new("playground", day);
    let title = format!("Agent eval CTAS {} {}", ctx.day_text, endpoint.name);
    let sql = format!(
        "CREATE TABLE {}.{}.ctas_revenue AS SELECT 1 AS x",
        ctx.catalog, ctx.ns
    );
    let ask = pending_answer(vec![sql_step(&sql), dashboard_tool(&title)]);
    let approval = approved_answer(vec![
        outcome_ran(json!({})),
        outcome_ran(applied_dashboard(9, "/superset/dashboard/eval/")),
    ]);
    let stubbed = StubAsk {
        status: 200,
        answer: ask,
        approval: Some((200, approval)),
    };
    let _guard = AskStubGuard::set(move |_| Some(stubbed.clone()));
    let mut cleanup = CleanupState::default();
    let score = execute_task(
        &state,
        &ctx,
        &tokens,
        &endpoint,
        "ctas_dashboard",
        &mut cleanup,
    )
    .await
    .expect("the task ran");
    assert!(score.passed, "{score:?}");
    assert_eq!(cleanup.dashboards, vec![9]);
    assert!(
        trino_seen
            .lock()
            .unwrap()
            .iter()
            .any(|sql| sql
                .contains("SELECT count(*) FROM playground.agent_eval_20261216.ctas_revenue")),
        "the read-back ran through Trino"
    );
    store_result(
        &pool,
        day,
        &endpoint.name,
        &endpoint.model,
        "ctas_dashboard",
        score.passed,
        &truncate_detail(&score.detail),
    )
    .await
    .unwrap();
    let row: (bool, String) = sqlx::query_as(
        "SELECT passed, detail FROM agent_eval_run \
         WHERE day = $1::text::date AND endpoint = $2 AND task = $3",
    )
    .bind(day.to_string())
    .bind(&endpoint.name)
    .bind("ctas_dashboard")
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(row.0, "stored row passed: {row:?}");
    assert!(row.1.contains("created"), "detail: {}", row.1);
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn cleanup_drops_the_schema_even_when_a_task_fails() {
    let pool = crate::db::test_support::migrated_pool().await;
    let idp = mock_idp(|issuer| sign(&claims(issuer, "sp-agent-evals", 300))).await;
    let (trino_base, trino_seen) = trino_mock(Vec::new()).await;
    let (kube, _) = cacheless_kube().await;
    let mut raw = Arc::try_unwrap(crate::router_tests::test_state_with_kube(kube))
        .ok()
        .expect("fresh state");
    raw.trino_url = trino_base;
    raw.db = Some(pool.clone());
    raw.mcp = Some(test_mcp());
    let state = Arc::new(raw);
    let config = config_for(&idp, "sp-agent-evals");
    *TASK_FAILURE.lock().unwrap() = Some("*".into());
    let result = run_suite_once_with(&state, &config).await;
    *TASK_FAILURE.lock().unwrap() = None;
    assert!(
        result.is_ok(),
        "run finishes with failed task rows: {result:?}"
    );
    let sql = trino_seen.lock().unwrap().clone();
    assert!(
        sql.iter()
            .any(|statement| statement.starts_with("CREATE SCHEMA playground.agent_eval_")),
        "schema created: {sql:?}"
    );
    assert!(
        sql.iter()
            .any(|statement| statement.starts_with("DROP SCHEMA IF EXISTS playground.agent_eval_")),
        "cleanup dropped the sandbox schema after the injected failure: {sql:?}"
    );
    let day = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now()).date_naive();
    let key = advisory_lock_key(day);
    let mut conn = pool.acquire().await.unwrap();
    let unlocked: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(key)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(
        unlocked,
        "the day's advisory lock was released even though tasks failed"
    );
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(key)
        .execute(&mut *conn)
        .await
        .unwrap();
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn advisory_lock_held_skips_the_run_without_work() {
    let pool = crate::db::test_support::migrated_pool().await;
    let (trino_base, trino_seen) = trino_mock(Vec::new()).await;
    let (kube, kube_seen) = cacheless_kube().await;
    let mut raw = Arc::try_unwrap(crate::router_tests::test_state_with_kube(kube))
        .ok()
        .expect("fresh state");
    raw.trino_url = trino_base;
    raw.db = Some(pool.clone());
    raw.mcp = Some(test_mcp());
    let state = Arc::new(raw);
    let day = chrono::DateTime::<chrono::Utc>::from(std::time::SystemTime::now()).date_naive();
    let key = advisory_lock_key(day);
    let mut conn = pool.acquire().await.unwrap();
    let held: bool = sqlx::query_scalar("SELECT pg_try_advisory_lock($1)")
        .bind(key)
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    assert!(held);
    let config = EvalConfig {
        client_id: "sp-agent-evals".into(),
        client_secret: Secret::new("secret"),
        token_url: "https://id.example/realms/stardelt/protocol/openid-connect/token".into(),
        catalog: "playground".into(),
    };
    let summary = run_suite_once_with(&state, &config).await.unwrap();
    assert_eq!(summary, RunSummary::default());
    assert!(trino_seen.lock().unwrap().is_empty(), "no SQL ran");
    assert!(
        kube_seen.lock().unwrap().is_empty(),
        "no fixture pipeline was written"
    );
    sqlx::query("SELECT pg_advisory_unlock($1)")
        .bind(key)
        .execute(&mut *conn)
        .await
        .unwrap();
}

#[tokio::test]
async fn cleanup_deletes_recorded_dashboards_as_the_person() {
    let idp = mock_idp(|issuer| sign(&claims(issuer, "sp-agent-evals", 300))).await;
    let (trino_base, trino_seen) = trino_mock(Vec::new()).await;
    let (kube, kube_seen) = cacheless_kube().await;
    let seen = Arc::new(Mutex::new(Vec::<(String, String, Option<String>)>::new()));
    let seen_log = seen.clone();
    let superset_app = Router::new().fallback(
        move |method: axum::http::Method, uri: axum::http::Uri, headers: axum::http::HeaderMap| {
            let log = seen_log.clone();
            async move {
                let csrf = headers
                    .get("x-csrftoken")
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_string);
                log.lock()
                    .unwrap()
                    .push((method.to_string(), uri.path().to_string(), csrf));
                match uri.path() {
                    "/api/v1/security/csrf_token/" => {
                        axum::Json(json!({"result": "csrf-canary"}))
                    }
                    "/api/v1/dashboard/" => axum::Json(json!({
                        "result": [
                            {"id": 88, "dashboard_title": "Agent eval 2026-12-16 m1", "url": "/superset/dashboard/orphan/"},
                            {"id": 99, "dashboard_title": "Somebody else", "url": "/superset/dashboard/other/"}
                        ]
                    })),
                    _ => axum::Json(json!({"id": 77, "result": {}})),
                }
            }
        },
    );
    let superset_base = serve(superset_app).await;
    let exchange = crate::token_exchange::TokenExchange::new(
        reqwest::Client::new(),
        crate::token_exchange::TokenExchangeConfig {
            token_url: idp.token_url.clone(),
            client_id: "nova".into(),
            client_secret: Secret::new("client-secret"),
            audience: "superset".into(),
        },
    );
    let mut raw = Arc::try_unwrap(crate::router_tests::test_state_with_superset(
        &superset_base,
        exchange,
    ))
    .ok()
    .expect("fresh state");
    raw.trino_url = trino_base;
    raw.kube = Some(kube.clone());
    let state = Arc::new(raw);
    let config = config_for(&idp, "sp-agent-evals");
    let tokens = TokenSource::new(config, state.http.clone());
    let ctx = RunContext::new("playground", NaiveDate::from_ymd_opt(2026, 12, 16).unwrap());
    let mut cleanup = CleanupState::default();
    cleanup.dashboards.push(77);
    cleanup.titles.push("Agent eval 2026-12-16 m1".into());
    cleanup_run(&state, &tokens, &kube, &ctx, &cleanup).await;

    let calls = seen.lock().unwrap().clone();
    assert!(
        calls.iter().any(|(m, p, csrf)| m == "DELETE"
            && p == "/api/v1/dashboard/77"
            && csrf.as_deref() == Some("csrf-canary")),
        "person DELETE with CSRF: {calls:?}"
    );
    assert!(
        calls
            .iter()
            .any(|(m, p, _)| m == "DELETE" && p == "/api/v1/dashboard/88"),
        "orphan eval dashboard swept by title: {calls:?}"
    );
    assert!(
        !calls
            .iter()
            .any(|(m, p, _)| m == "DELETE" && p == "/api/v1/dashboard/99"),
        "a dashboard with another title is left alone: {calls:?}"
    );
    seen.lock().unwrap().clear();
    let mut orphan_cleanup = CleanupState::default();
    orphan_cleanup
        .titles
        .push("Agent eval 2026-12-16 m1".into());
    cleanup_run(&state, &tokens, &kube, &ctx, &orphan_cleanup).await;
    let calls = seen.lock().unwrap().clone();
    assert!(
        calls
            .iter()
            .any(|(m, p, _)| m == "DELETE" && p == "/api/v1/dashboard/88"),
        "title sweep runs even with no recorded ids: {calls:?}"
    );
    assert!(
        trino_seen
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.starts_with("DROP SCHEMA IF EXISTS playground.agent_eval_")),
        "sandbox dropped"
    );
    assert!(
        kube_seen
            .lock()
            .unwrap()
            .iter()
            .any(|s| s.starts_with("DELETE agent-eval-")),
        "fixture pipeline deleted"
    );
}

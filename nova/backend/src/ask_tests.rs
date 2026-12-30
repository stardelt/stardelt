use super::*;
use axum::Router;
use axum::body::Body;
use axum::http::Request;
use axum::routing::post;
use tower::ServiceExt;

/// One endpoint as the API server holds it, with the probe's answer.
fn endpoint(name: &str, purposes: &[&str], reachable: Value, json_output: Value) -> ModelEndpoint {
    serde_json::from_value(json!({
        "metadata": {"name": name},
        "spec": {
            "url": "https://llm.internal.example/v1",
            "model": "qwen3-4b",
            "purposes": purposes,
            "keyRef": {"name": "llm-key", "key": "api-key"}
        },
        "status": {"reachable": reachable, "toolCalling": true, "jsonOutput": json_output},
    }))
    .expect("a ModelEndpoint")
}

/// One ModelEndpoint as the API server lists it, for the fake kube client.
fn endpoint_json(name: &str, agent_writes: bool) -> Value {
    json!({
        "metadata": {"name": name},
        "spec": {
            "url": "http://127.0.0.1:1/v1",
            "model": "qwen3-4b",
            "purposes": ["ask"],
            "agentWrites": agent_writes,
            "keyRef": {"name": "llm-key", "key": "api-key"}
        },
        "status": {"reachable": true, "toolCalling": true, "jsonOutput": true}
    })
}

#[test]
fn ready_lists_every_ask_endpoint_that_is_reachable_with_json_in_name_order() {
    let objects = vec![
        endpoint("agents-only", &["agents"], json!(true), json!(true)),
        endpoint("no-json", &["ask"], json!(true), Value::Null),
        endpoint("unreachable", &["ask"], json!(false), json!(true)),
        endpoint("works", &["ask", "agents"], json!(true), json!(true)),
        endpoint("alpha", &["ask"], json!(true), json!(true)),
    ];
    let ready = ready_ask_endpoints(&objects);
    let names: Vec<&str> = ready.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["alpha", "works"], "name order, every ready one");
    assert_eq!(ready[1].1.spec.model, "qwen3-4b");
    assert!(ready_ask_endpoints(&[]).is_empty());
}

/// One identity in the given groups, for the #2879 rules.
fn identity_in(groups: &[&str]) -> crate::auth::Identity {
    crate::auth::Identity {
        sub: "alice@example.org".into(),
        display_name: "Alice".into(),
        email: None,
        name: None,
        groups: groups.iter().map(|group| (*group).to_string()).collect(),
        roles: Vec::new(),
        groups_overage: false,
        is_admin: false,
    }
}

/// The `error` sentence of a refusal the helper returned.
async fn refusal_body(response: Response) -> Value {
    let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
        .await
        .expect("a refusal body");
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

/// The synchronous Agent-mode preflight: the refusal status and sentence.
async fn job_preflight(state: &Arc<AppState>, endpoint: Option<&str>) -> (StatusCode, Value) {
    let pool = sqlx::postgres::PgPoolOptions::new()
        .acquire_timeout(std::time::Duration::from_millis(100))
        .connect_lazy("postgres://127.0.0.1:1/none")
        .expect("a lazy pool");
    match job_agent_endpoints(state, &pool, endpoint).await {
        Ok(()) => (StatusCode::OK, Value::Null),
        Err(response) => {
            let status = response.status();
            (status, refusal_body(response).await)
        }
    }
}

/// #4003: the preflight needs a cluster client and reports its list failure as a `502`.
#[tokio::test]
async fn job_agent_endpoints_needs_a_cluster_and_reports_a_list_error() {
    let state = crate::router_tests::test_state();
    let (status, body) = job_preflight(&state, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"], json!("no model endpoint is connected"));

    let kube = kube::Client::try_from(kube::Config::new(
        "http://127.0.0.1:1".parse().expect("a URL"),
    ))
    .expect("a client");
    let state = crate::router_tests::test_state_with_kube(kube);
    let (status, body) = job_preflight(&state, None).await;
    assert_eq!(status, StatusCode::BAD_GATEWAY);
    assert_eq!(body["error"], json!("the cluster did not answer"));
}

/// #4003: the preflight requires Nova's MCP endpoint and a model that can use tools.
#[tokio::test]
async fn job_agent_endpoints_requires_mcp_and_tool_calling() {
    let kube =
        crate::router_tests::fake_model_endpoints(vec![endpoint_json("default", true)]).await;
    let state = crate::router_tests::test_state_with_kube(kube);
    let (status, body) = job_preflight(&state, Some("default")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], json!(MCP_OFF_AGENT));

    let mut no_tools = endpoint_json("default", true);
    no_tools["status"]["toolCalling"] = json!(false);
    let kube = crate::router_tests::fake_model_endpoints(vec![no_tools]).await;
    let mut state = crate::router_tests::test_state_with_kube(kube);
    crate::router_tests::enable_mcp(&mut state);
    let (status, body) = job_preflight(&state, Some("default")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], json!(NO_TOOLS));
}

/// #4003: a named endpoint must be ready and allowed to act; auto mode drops the rest.
#[tokio::test]
async fn job_agent_endpoints_preflights_named_and_auto_endpoints() {
    let mut cold = endpoint_json("cold", true);
    cold["status"]["reachable"] = json!(false);
    let kube = crate::router_tests::fake_model_endpoints(vec![
        cold.clone(),
        endpoint_json("acting", true),
        endpoint_json("plain", false),
    ])
    .await;
    let mut state = crate::router_tests::test_state_with_kube(kube);
    crate::router_tests::enable_mcp(&mut state);

    let (status, body) = job_preflight(&state, Some("cold")).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["error"],
        json!("endpoint `cold` cannot answer Ask now")
    );

    let (status, body) = job_preflight(&state, Some("plain")).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], json!(AGENT_WRITES_REFUSAL));

    let (status, _) = job_preflight(&state, Some("acting")).await;
    assert_eq!(status, StatusCode::OK);

    let (status, _) = job_preflight(&state, None).await;
    assert_eq!(status, StatusCode::OK);

    let kube = crate::router_tests::fake_model_endpoints(vec![endpoint_json("plain", false)]).await;
    let mut state = crate::router_tests::test_state_with_kube(kube);
    crate::router_tests::enable_mcp(&mut state);
    let (status, body) = job_preflight(&state, None).await;
    assert_eq!(status, StatusCode::FORBIDDEN);
    assert_eq!(body["error"], json!(AGENT_WRITES_REFUSAL));

    let kube = crate::router_tests::fake_model_endpoints(vec![cold]).await;
    let mut state = crate::router_tests::test_state_with_kube(kube);
    crate::router_tests::enable_mcp(&mut state);
    let (status, body) = job_preflight(&state, None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"], json!(NO_ENDPOINT));
}

/// #4003: `POST /api/ask/jobs` refuses an empty or oversized goal and an unknown origin
/// with `400`, before touching the database; `autonomous` defaults and `mcp` passes
/// validation (the test state has no database, so it reaches the `503`).
#[tokio::test]
async fn ask_jobs_create_validates_goal_and_origin() {
    let state = crate::router_tests::test_state();
    let principal = crate::auth::Principal {
        identity: identity_in(&[]),
        via: "session",
        access_token: None,
        client_id: None,
    };
    let app = Router::new()
        .route("/api/ask/jobs", post(ask_jobs_create))
        .with_state(state)
        .layer(axum::Extension(principal));
    for (body, expected) in [
        (json!({"goal": "   "}), StatusCode::BAD_REQUEST),
        (json!({"goal": "x".repeat(2001)}), StatusCode::BAD_REQUEST),
        (
            json!({"goal": "do it", "origin": "ui"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"goal": "do it", "origin": "other"}),
            StatusCode::BAD_REQUEST,
        ),
        (
            json!({"goal": "x".repeat(2000)}),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
        (
            json!({"goal": "do it", "origin": "mcp"}),
            StatusCode::SERVICE_UNAVAILABLE,
        ),
    ] {
        let response = app
            .clone()
            .oneshot(
                Request::builder()
                    .method("POST")
                    .uri("/api/ask/jobs")
                    .header("content-type", "application/json")
                    .body(Body::from(body.to_string()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(response.status(), expected, "{body}");
        assert_eq!(
            response.headers().get(axum::http::header::CACHE_CONTROL),
            Some(&axum::http::HeaderValue::from_static("no-store")),
            "{body}"
        );
        if expected == StatusCode::BAD_REQUEST {
            let value = refusal_body(response).await;
            assert!(value["error"].is_string(), "{body}");
        }
    }
}

/// #4003: the endpoint rules of Agent mode are checked synchronously, before a durable
/// job is registered: an endpoint that may not act is a `403`, not a `202` that fails later.
#[tokio::test]
async fn ask_jobs_create_refuses_an_endpoint_that_may_not_act() {
    let kube =
        crate::router_tests::fake_model_endpoints(vec![endpoint_json("default", false)]).await;
    let mut state = crate::router_tests::test_state_with_kube(kube);
    crate::router_tests::enable_mcp(&mut state);
    Arc::get_mut(&mut state).expect("a fresh state").db =
        Some(sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap());
    let principal = crate::auth::Principal {
        identity: identity_in(&[]),
        via: "session",
        access_token: None,
        client_id: None,
    };
    let app = Router::new()
        .route("/api/ask/jobs", post(ask_jobs_create))
        .with_state(state)
        .layer(axum::Extension(principal));
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/ask/jobs")
                .header("content-type", "application/json")
                .body(Body::from(
                    json!({"goal": "do it", "endpoint": "default"}).to_string(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.headers().get(axum::http::header::CACHE_CONTROL),
        Some(&axum::http::HeaderValue::from_static("no-store"))
    );
    let value = refusal_body(response).await;
    assert_eq!(value["error"], json!(AGENT_WRITES_REFUSAL));
}

/// #4003: `POST /api/ask/jobs` refuses a caller outside `NOVA_AGENT_WRITE_GROUPS` with
/// `403` before registering a job.
#[tokio::test]
async fn ask_jobs_create_refuses_a_caller_outside_the_agent_groups() {
    let mut state = crate::router_tests::test_state_with_db(Some(
        sqlx::PgPool::connect_lazy("postgres://127.0.0.1:1/none").unwrap(),
    ));
    Arc::get_mut(&mut state)
        .expect("a fresh state")
        .agent_write_groups = vec!["data-eng".into()];
    let principal = crate::auth::Principal {
        identity: identity_in(&["demo"]),
        via: "session",
        access_token: None,
        client_id: None,
    };
    let app = Router::new()
        .route("/api/ask/jobs", post(ask_jobs_create))
        .with_state(state)
        .layer(axum::Extension(principal));
    let response = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/ask/jobs")
                .header("content-type", "application/json")
                .body(Body::from(json!({"goal": "do it"}).to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        response.headers().get(axum::http::header::CACHE_CONTROL),
        Some(&axum::http::HeaderValue::from_static("no-store"))
    );
    let value = refusal_body(response).await;
    assert_eq!(value["error"], json!(AGENT_GROUPS_REFUSAL));
}

/// #2879: `NOVA_AGENT_WRITE_GROUPS` names the groups that may use Agent mode. An unset
/// list is everyone; `dev` mode's administrator has no groups and is never refused.
#[test]
fn agent_mode_is_refused_outside_the_named_groups() {
    let mut state = crate::router_tests::test_state();
    Arc::get_mut(&mut state)
        .expect("a fresh state")
        .agent_write_groups = vec!["data-eng".into(), "analytics".into()];
    assert!(state.may_use_agent(None), "dev mode has no groups to check");
    assert!(state.may_use_agent(Some(&identity_in(&["data-eng"]))));
    assert!(state.may_use_agent(Some(&identity_in(&["demo", "analytics"]))));
    assert!(!state.may_use_agent(Some(&identity_in(&["demo", "/team-a"]))));
    assert!(!state.may_use_agent(Some(&identity_in(&[]))));
    assert_eq!(
        AGENT_GROUPS_REFUSAL,
        "agent mode is limited to the groups an administrator named (agentWriteGroups)"
    );
    // An unset list lets everyone who may ask also use Agent mode.
    let open = crate::router_tests::test_state();
    assert!(open.may_use_agent(Some(&identity_in(&["demo"]))));
}

/// #2879: a named endpoint that may not act is refused with the sentence the panel shows.
#[tokio::test]
async fn agent_mode_is_refused_for_an_endpoint_without_agent_writes() {
    let mut acting = endpoint("acting", &["ask"], json!(true), json!(true));
    acting.spec.agent_writes = true;
    let kept = agent_endpoints(vec![("acting".to_string(), acting)], true)
        .expect("an endpoint that may act is kept");
    assert_eq!(kept.len(), 1);

    let refused = endpoint("refused", &["ask"], json!(true), json!(true));
    assert!(!refused.spec.agent_writes, "off by default");
    let response = agent_endpoints(vec![("refused".to_string(), refused)], true)
        .expect_err("an endpoint that may not act is refused");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        refusal_body(response).await["error"],
        json!(AGENT_WRITES_REFUSAL)
    );
    assert_eq!(
        AGENT_WRITES_REFUSAL,
        "this model may not act; an administrator allows it with spec.agentWrites, or use Ask"
    );
}

/// #2879: auto mode keeps the ranking but asks only the endpoints that may act.
#[tokio::test]
async fn auto_mode_in_agent_asks_only_endpoints_with_agent_writes() {
    let mut b = endpoint("b", &["ask"], json!(true), json!(true));
    let mut c = endpoint("c", &["ask"], json!(true), json!(true));
    b.spec.agent_writes = true;
    c.spec.agent_writes = true;
    let a = endpoint("a", &["ask"], json!(true), json!(true));
    assert!(!a.spec.agent_writes, "off by default");
    let ranked = vec![
        ("a".to_string(), a),
        ("b".to_string(), b),
        ("c".to_string(), c),
    ];
    let kept = agent_endpoints(ranked, false).expect("two endpoints may act");
    let names: Vec<&str> = kept.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(
        names,
        vec!["b", "c"],
        "the ranking is kept, the rest dropped"
    );

    let none = vec![
        (
            "a".to_string(),
            endpoint("a", &["ask"], json!(true), json!(true)),
        ),
        (
            "b".to_string(),
            endpoint("b", &["ask"], json!(true), json!(true)),
        ),
    ];
    let response = agent_endpoints(none, false).expect_err("no endpoint may act, so none is asked");
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        refusal_body(response).await["error"],
        json!(AGENT_WRITES_REFUSAL)
    );
}

/// The two D2 tests ask the same question of `rank`: what the catalog's evals say.
fn ready_pair() -> Vec<(String, ModelEndpoint)> {
    vec![
        (
            "a".to_string(),
            endpoint("a", &["ask"], json!(true), json!(true)),
        ),
        (
            "b".to_string(),
            endpoint("b", &["ask"], json!(true), json!(true)),
        ),
    ]
}

#[test]
fn auto_ranks_by_the_catalogs_eval_share() {
    let mut shares = std::collections::HashMap::new();
    shares.insert("a".to_string(), (1, 4));
    shares.insert("b".to_string(), (4, 4));
    let ranked = rank(ready_pair(), &shares);
    let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["b", "a"], "four of four before one of four");
}

#[test]
fn agent_auto_ranks_by_the_agent_eval_day() {
    let mut shares = std::collections::HashMap::new();
    shares.insert("a".to_string(), (2, 6));
    shares.insert("b".to_string(), (5, 6));
    let ranked = rank(ready_pair(), &shares);
    let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["b", "a"], "five of six before two of six");
    // An equal share is decided by name.
    let mut ties = std::collections::HashMap::new();
    ties.insert("a".to_string(), (4, 6));
    ties.insert("b".to_string(), (4, 6));
    let ranked = rank(ready_pair(), &ties);
    let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["a", "b"], "a tie goes by name");
    // An endpoint with no row on the newest day sorts after a ranked one.
    let mut one = std::collections::HashMap::new();
    one.insert("a".to_string(), (6, 6));
    let ranked = rank(ready_pair(), &one);
    let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["a", "b"], "the unscored endpoint comes after");
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn agent_eval_shares_reads_the_latest_day() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    let insert = |day: &str,
                  endpoint: &str,
                  model: &str,
                  task: &str,
                  passed: bool,
                  detail: &str| {
        sqlx::query("INSERT INTO agent_eval_run (day, endpoint, model, task, passed, detail) VALUES ($1::text::date, $2, $3, $4, $5, $6)")
            .bind(day)
            .bind(endpoint)
            .bind(model)
            .bind(task)
            .bind(passed)
            .bind(detail)
            .execute(&pool)
    };
    // The older day: every task passed, and it must be ignored.
    insert("2026-12-15", "a", "model-a", "task-1", true, "old day")
        .await
        .expect("insert the older day");
    for task in 1..=6 {
        let passed = task <= 3;
        insert(
            "2026-12-16",
            "a",
            "model-a",
            &format!("task-{task}"),
            passed,
            "a day",
        )
        .await
        .expect("insert a row for a");
        insert(
            "2026-12-16",
            "b",
            "model-b",
            &format!("task-{task}"),
            true,
            "b day",
        )
        .await
        .expect("insert a row for b");
    }
    let shares = agent_eval_shares(&pool).await.expect("read the shares");
    assert_eq!(shares.get("a"), Some(&(3, 6)), "the older day is ignored");
    assert_eq!(shares.get("b"), Some(&(6, 6)));
    let fresh = migrated_pool().await;
    assert!(
        agent_eval_shares(&fresh)
            .await
            .expect("an empty map")
            .is_empty(),
        "no rows, no shares"
    );
}

#[test]
fn auto_without_evals_keeps_name_order() {
    let ranked = rank(ready_pair(), &std::collections::HashMap::new());
    let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["a", "b"], "today's behaviour without evals");
    // Fewer than three runs is no verdict: those endpoints come after a ranked one.
    let mut shares = std::collections::HashMap::new();
    shares.insert("a".to_string(), (0, 2));
    shares.insert("b".to_string(), (1, 3));
    let ranked = rank(ready_pair(), &shares);
    let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["b", "a"], "one of three beats two runs");
    // An equal share is decided by name.
    let mut ties = std::collections::HashMap::new();
    ties.insert("a".to_string(), (2, 4));
    ties.insert("b".to_string(), (3, 6));
    let ranked = rank(ready_pair(), &ties);
    let names: Vec<&str> = ranked.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["a", "b"], "a tie goes by name");
}

/// One answer as `Asking::one` would return it for `name`.
fn answered(name: &str) -> Answered {
    Answered {
        endpoint: name.to_string(),
        model: "qwen3-4b".to_string(),
        call_id: None,
        sql: Some("SELECT 1".to_string()),
        sentence: "One.".to_string(),
        explain: "passed".to_string(),
        error: None,
        mode: "sql",
        text: None,
        thinking: None,
        steps: Vec::new(),
        pending: None,
        budget: default_budget_status(),
        messages: Vec::new(),
        started_at: std::time::Instant::now(),
        send_rows: false,
        send_aggregates: false,
        send_logs: false,
    }
}

#[tokio::test]
async fn auto_falls_back_once_on_an_upstream_429() {
    let ranked = vec![
        (
            "a".to_string(),
            endpoint("a", &["ask"], json!(true), json!(true)),
        ),
        (
            "b".to_string(),
            endpoint("b", &["ask"], json!(true), json!(true)),
        ),
        (
            "c".to_string(),
            endpoint("c", &["ask"], json!(true), json!(true)),
        ),
    ];
    let (answer, tried) = ask_ranked(&ranked, |index| async move {
        if index == 0 {
            return Err(CallFailure {
                response: fail(
                    StatusCode::BAD_GATEWAY,
                    "the model endpoint did not answer: 429: slow down",
                ),
                retryable: true,
            });
        }
        Ok(answered("b"))
    })
    .await
    .expect("the second endpoint answers");
    assert_eq!(tried, vec!["a", "b"], "two endpoints at most");
    assert_eq!(answer.endpoint, "b");
}

#[tokio::test]
async fn auto_does_not_fall_back_on_the_persons_budget() {
    let ranked = ready_pair();
    let asked = std::cell::Cell::new(0);
    let response = ask_ranked(&ranked, |_| {
        asked.set(asked.get() + 1);
        async {
            Err(CallFailure {
                response: fail(
                    StatusCode::TOO_MANY_REQUESTS,
                    "Your group used its 2 M tokens",
                ),
                retryable: false,
            })
        }
    })
    .await
    .expect_err("a spent budget is the answer");
    assert_eq!(asked.get(), 1, "the second endpoint is not asked");
    let (status, body) = body_of(response).await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"], json!("Your group used its 2 M tokens"));
}

#[tokio::test]
async fn a_named_endpoint_that_is_not_ready_is_refused() {
    let ready = ready_pair();
    let shares = std::collections::HashMap::new();
    let response = choose_endpoints(ready.clone(), Some("gone"), &shares).expect_err("a 400");
    let (status, body) = body_of(response).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["error"],
        json!("endpoint `gone` cannot answer Ask now")
    );
    // A ready one by name is taken as asked, even when the ranking prefers another.
    let mut shares = std::collections::HashMap::new();
    shares.insert("a".to_string(), (4, 4));
    let chosen = choose_endpoints(ready, Some("b"), &shares).expect("b answers");
    let names: Vec<&str> = chosen.iter().map(|(name, _)| name.as_str()).collect();
    assert_eq!(names, vec!["b"]);
}

#[tokio::test]
async fn a_named_endpoint_never_falls_back() {
    let ready = ready_pair();
    let shares = std::collections::HashMap::new();
    let chosen = choose_endpoints(ready, Some("b"), &shares).expect("b answers");
    let mut asked = Vec::new();
    let response = ask_ranked(&chosen, |index| {
        asked.push(chosen[index].0.clone());
        async {
            Err(CallFailure {
                response: fail(
                    StatusCode::BAD_GATEWAY,
                    "the model endpoint did not answer: 503: busy",
                ),
                retryable: true,
            })
        }
    })
    .await
    .expect_err("the named endpoint's failure is the answer");
    assert_eq!(asked, vec!["b"], "no other endpoint is asked");
    assert_eq!(response.status(), StatusCode::BAD_GATEWAY);
}

#[test]
fn ask_mode_is_ask_only_when_the_model_can_use_tools() {
    assert_eq!(ask_mode(None, true, false), Ok(AskMode::Ask));
    assert_eq!(ask_mode(Some("ask"), true, false), Ok(AskMode::Ask));
    assert_eq!(ask_mode(None, false, false), Ok(AskMode::Sql));
    assert_eq!(
        ask_mode(Some("sql"), true, false),
        Ok(AskMode::Sql),
        "`sql` is forced"
    );
    assert_eq!(ask_mode(Some("agent"), true, false), Ok(AskMode::Agent));
    assert!(
        ask_mode(Some("agent"), false, false).is_err(),
        "no tools, no agent"
    );
    assert!(
        ask_mode(Some("ask"), false, false).is_err(),
        "no tools, no ask mode either"
    );
    assert!(
        ask_mode(Some("chat"), true, false).is_err(),
        "an unknown mode is refused"
    );
    assert_eq!(
        ask_mode(Some("agent"), false, true),
        Err(
            "agent mode needs Nova's MCP endpoint, and it is off on this install; set mcpEnabled=1 in the stardelt-identity ConfigMap and roll Nova"
        )
    );
    assert_eq!(
        ask_mode(Some("agent"), true, true),
        Err(
            "agent mode needs Nova's MCP endpoint, and it is off on this install; set mcpEnabled=1 in the stardelt-identity ConfigMap and roll Nova"
        ),
        "MCP off is named even when the model's probe says tools work"
    );
    assert_eq!(
        ask_mode(Some("ask"), true, true),
        Err(
            "ask mode needs Nova's MCP endpoint, and it is off on this install; set mcpEnabled=1 in the stardelt-identity ConfigMap and roll Nova"
        ),
        "ask mode names itself and mcpEnabled when MCP is off"
    );
    assert_eq!(
        ask_mode(Some("agent"), false, false),
        Err("this model cannot use tools; send mode \"sql\" or choose another model")
    );
    assert_eq!(
        ask_mode(None, false, true),
        Ok(AskMode::Sql),
        "absent mode still falls back to `sql`, it does not error"
    );
    assert_eq!(
        ask_mode(Some("agent or sql"), true, false),
        Err("mode is ask, agent or sql"),
        "the refusal names every mode"
    );
}

#[test]
fn an_ask_mode_call_cannot_write() {
    // The scopes the loop hands `mcp::call_tool` are the read scope alone (#2874, #3263):
    // direct writes are gone, metadata writes run as approved plan steps.
    assert_eq!(scopes_for(false), vec![crate::mcp::READ_SCOPE.to_string()]);
}

#[test]
fn the_mode_decides_the_menu_and_the_write_capability() {
    // The two lines `agent_ask` uses to turn a mode into what the model sees (#2874).
    let list = json!([
        {
            "name": "sql_read",
            "description": "Run one read-only statement",
            "inputSchema": {"type": "object"},
            "annotations": {"readOnlyHint": true, "destructiveHint": false},
            "_meta": {"stardelt.io/class": "read"},
        },
        {
            "name": "table_documentation_update",
            "description": "Write a table's documentation",
            "inputSchema": {"type": "object"},
            "annotations": {"readOnlyHint": false, "destructiveHint": false},
            "_meta": {"stardelt.io/class": "metadata"},
        },
        {
            "name": "pipeline_start",
            "description": "Start a pipeline run",
            "inputSchema": {"type": "object"},
            "annotations": {"readOnlyHint": false, "destructiveHint": true},
            "_meta": {"stardelt.io/class": "data"},
        },
    ]);
    let names = |offered: &Value| -> Vec<String> {
        offered
            .as_array()
            .expect("the menu is an array")
            .iter()
            .filter_map(|tool| tool.pointer("/function/name")?.as_str().map(str::to_string))
            .collect()
    };
    // Ask: the read tool only, in a development stage too, and the read scope.
    let (offered, writes) = capabilities(AskMode::Ask, "dev", &list);
    assert!(!writes, "ask never writes");
    assert_eq!(
        names(&offered),
        vec!["sql_read"],
        "no write tool, no proposal"
    );
    assert_eq!(scopes_for(writes), vec![crate::mcp::READ_SCOPE.to_string()]);
    // Agent outside production: the read tool and the proposal, no direct write (#3263).
    let (offered, writes) = capabilities(AskMode::Agent, "dev", &list);
    assert!(!writes);
    assert_eq!(
        names(&offered),
        vec!["sql_read", crate::agent_actions::PROPOSE_TOOL]
    );
    // Agent in production: no write tool, but the proposal stays (it runs nothing).
    let (offered, writes) = capabilities(AskMode::Agent, "prod", &list);
    assert!(!writes);
    assert_eq!(
        names(&offered),
        vec!["sql_read", crate::agent_actions::PROPOSE_TOOL]
    );
}

#[test]
fn the_context_carries_the_documented_fields_and_no_rows() {
    let candidates = vec![
        AskTable {
            catalog: "warehouse".into(),
            namespace: "bronze".into(),
            table: "trips".into(),
        },
        AskTable {
            catalog: "warehouse".into(),
            namespace: "bronze".into(),
            table: "zones".into(),
        },
    ];
    let docs = vec![
        json!({
            "description": "One row per trip",
            "tags": ["raw", "gold"],
            "owner": "analytics",
            "domain": "mobility",
            "guide": "Join zones on id; drop cancelled trips.",
            "columns": [
                {"name": "id", "type": "bigint", "description": "the trip"},
                {"name": "zone", "type": "varchar", "description": null}
            ],
            "canEdit": false
        }),
        Value::Null,
    ];
    let metrics = vec![
        vec![crate::metric_definitions::MetricDefinition {
            id: 1,
            name: "revenue".into(),
            description: "Orders times their unit price, in euros".into(),
            expression: "sum(total_cents) / 100.0".into(),
            time_column: Some("ordered_at".into()),
            dimensions: vec!["country".into()],
            verified_by: "data-eng".into(),
            verified_at: "2026-11-27T00:00:00.000Z".into(),
        }],
        Vec::new(),
    ];
    let context = context_of(&candidates, &docs, &[], &metrics);
    assert_eq!(context[0]["name"], json!("warehouse.bronze.trips"));
    assert_eq!(context[0]["description"], json!("One row per trip"));
    assert_eq!(context[0]["tags"], json!(["raw", "gold"]));
    assert_eq!(context[0]["owner"], json!("analytics"));
    assert_eq!(context[0]["domain"], json!("mobility"));
    assert_eq!(
        context[0]["guide"],
        json!("Join zones on id; drop cancelled trips.")
    );
    assert_eq!(context[0]["columns"].as_array().map(Vec::len), Some(2));
    assert_eq!(context[0]["columns"][1]["description"], Value::Null);
    // An unreadable documentation is the table with `null` fields, not an error.
    assert_eq!(context[1]["name"], json!("warehouse.bronze.zones"));
    assert_eq!(context[1]["description"], Value::Null);
    assert_eq!(context[1]["columns"], Value::Null);
    assert_eq!(context[1]["guide"], Value::Null);
    assert_eq!(context[0]["metrics"][0]["name"], json!("revenue"));
    assert_eq!(context[0]["metrics"][0]["timeColumn"], json!("ordered_at"));
    assert_eq!(context[1]["metrics"], json!([]));
    assert_eq!(context[0]["verifiedQueries"], json!([]));
}

#[test]
fn the_context_carries_at_most_five_verified_queries_and_cuts_a_long_one() {
    let candidates = vec![AskTable {
        catalog: "warehouse".into(),
        namespace: "bronze".into(),
        table: "trips".into(),
    }];
    let rows: Vec<Value> = (0..7)
        .map(|i| {
            json!({
                "question": format!("question {i}"),
                "sql": if i == 0 {
                    "x".repeat(MAX_VERIFIED_SQL_CHARS + 10)
                } else {
                    format!("SELECT {i}")
                },
                "expected": [[1]],
                "verifiedBy": "demo",
            })
        })
        .collect();
    let context = context_of(&candidates, &[Value::Null], &[Value::Array(rows)], &[]);
    let sent = context[0]["verifiedQueries"].as_array().expect("a list");
    assert_eq!(sent.len(), VERIFIED_QUERIES_IN_CONTEXT, "at most five");
    assert_eq!(sent[0]["question"], json!("question 0"));
    assert_eq!(sent[4]["sql"], json!("SELECT 4"), "newest five, in order");
    let sql = sent[0]["sql"].as_str().expect("a string");
    assert_eq!(sql.chars().count(), MAX_VERIFIED_SQL_CHARS, "cut with …");
    assert!(sql.ends_with('…'));
    assert_eq!(sent[0].get("expected"), None, "no rows are sent");
    assert_eq!(sent[0].get("verifiedBy"), None, "no author is sent");
    // A table whose read failed carries an empty list, not `null`.
    let empty = context_of(&candidates, &[Value::Null], &[Value::Null], &[]);
    assert_eq!(empty[0]["verifiedQueries"], json!([]));
}

#[test]
fn an_answer_serialises_in_camel_case_with_null_sql() {
    let answer = AskAnswer {
        endpoint: "default".into(),
        model: "qwen3-4b".into(),
        tried: vec!["default".into()],
        call_id: Some(7),
        sql: None,
        sentence: NO_TABLE.into(),
        tables: vec![AskTable {
            catalog: "warehouse".into(),
            namespace: "bronze".into(),
            table: "trips".into(),
        }],
        explain: "not_run".into(),
        error: None,
        mode: "sql".into(),
        text: None,
        thinking: None,
        steps: Vec::new(),
        draft_sql: None,
        pending_action: None,
        budget: None,
        action_outcome: None,
        conversation_id: None,
    };
    let value = serde_json::to_value(&answer).unwrap();
    assert_eq!(value["explain"], json!("not_run"));
    assert_eq!(value["sql"], Value::Null);
    assert_eq!(value["error"], Value::Null);
    assert_eq!(value["tables"][0]["catalog"], json!("warehouse"));
    assert!(value.get("endpoint").is_some());
    // The id the feedback route takes back, in camel case.
    assert_eq!(value["callId"], json!(7));
    assert!(
        serde_json::to_string(&answer)
            .unwrap()
            .contains("\"callId\":7")
    );
}

#[test]
fn an_answer_without_a_stored_call_answers_a_null_call_id() {
    let answer = AskAnswer {
        endpoint: "default".into(),
        model: "qwen3-4b".into(),
        tried: vec!["default".into()],
        call_id: None,
        sql: Some("SELECT 1".into()),
        sentence: "One.".into(),
        tables: vec![],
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
        conversation_id: None,
    };
    let value = serde_json::to_value(&answer).unwrap();
    assert_eq!(value["callId"], Value::Null);
    assert!(
        serde_json::to_string(&answer)
            .unwrap()
            .contains("\"callId\":null")
    );
}

#[test]
fn a_model_answer_is_read_from_its_json() {
    assert_eq!(
        parse_answer("{\"sql\": \"SELECT 1\", \"sentence\": \"One.\"}"),
        Some(("SELECT 1".into(), "One.".into()))
    );
    assert_eq!(parse_answer("not json"), None);
    assert_eq!(parse_answer("{\"sql\": \" \", \"sentence\": \"x\"}"), None);
}

/// An empty answer the endpoint cut at `length` is named; a non-empty one, or another
/// finish reason, is not (nova#2395).
#[test]
fn an_empty_answer_cut_by_length_is_named() {
    assert!(empty_by_length("", Some("length")));
    assert!(!empty_by_length("x", Some("length")));
    assert!(!empty_by_length("", Some("stop")));
}

fn app(state: Arc<AppState>) -> Router {
    Router::new().route("/api/ask", post(ask)).with_state(state)
}

/// A request to `POST /api/ask`, its status, its body and its `Cache-Control`.
async fn ask_call(app: &Router, question: &str) -> (StatusCode, Value, Option<String>) {
    ask_body_call(app, json!({ "question": question })).await
}

/// One `POST /api/ask` with the given body, its status, its body and its `Cache-Control`.
async fn ask_body_call(app: &Router, body: Value) -> (StatusCode, Value, Option<String>) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/ask")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let cache = response
        .headers()
        .get(header::CACHE_CONTROL)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        cache,
    )
}

#[tokio::test]
async fn an_empty_question_is_a_400() {
    let (status, body, _) = ask_call(&app(crate::router_tests::test_state()), "   ").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["error"],
        json!("a question is required: 1 to 2000 characters")
    );
}

#[tokio::test]
async fn a_question_without_a_state_store_is_a_503_and_is_not_cached() {
    let (status, body, cache) =
        ask_call(&app(crate::router_tests::test_state()), "how many rows?").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["error"],
        json!("Ask needs Nova's database, and this installation has none")
    );
    assert_eq!(cache.as_deref(), Some("no-store"));
}

// --- a follow-up refines the previous statement (nova#2341) ------------------------

fn table(namespace: &str, table: &str) -> AskTable {
    AskTable {
        catalog: "bronze".into(),
        namespace: namespace.into(),
        table: table.into(),
    }
}

fn previous_turn() -> AskPrevious {
    AskPrevious {
        question: "can you tell me what I can do here?".into(),
        sql: "SELECT id, display_name FROM bronze.public_db.rnacentral_databases".into(),
        tables: vec![table("public_db", "rnacentral_databases")],
    }
}

#[test]
fn agent_messages_puts_the_thread_between_system_and_question() {
    let thread = vec![
        AskTurn {
            question: "where is my shop data?".into(),
            answer: "It is in silver.shop and gold.shop_dbt.".into(),
        },
        AskTurn {
            question: "and how many customers?".into(),
            answer: "12 in silver.shop.customers.".into(),
        },
    ];
    let messages = agent_messages(&thread, Some(&previous_turn()), "and last month?");
    let messages = messages.as_array().expect("an array of messages");
    assert_eq!(messages.len(), 6, "system, two pairs, the question");
    assert_eq!(messages[0].pointer("/role"), Some(&json!("system")));
    assert_eq!(
        messages[0].pointer("/content"),
        Some(&json!(agent_system_prompt()))
    );
    assert_eq!(messages[1].pointer("/role"), Some(&json!("user")));
    assert_eq!(
        messages[1].pointer("/content"),
        Some(&json!("where is my shop data?"))
    );
    assert_eq!(messages[2].pointer("/role"), Some(&json!("assistant")));
    assert_eq!(
        messages[2].pointer("/content"),
        Some(&json!("It is in silver.shop and gold.shop_dbt."))
    );
    assert_eq!(
        messages[3].pointer("/content"),
        Some(&json!("and how many customers?"))
    );
    assert_eq!(
        messages[4].pointer("/content"),
        Some(&json!("12 in silver.shop.customers."))
    );
    assert_eq!(messages[5].pointer("/role"), Some(&json!("user")));
    assert_eq!(
        messages[5].pointer("/content"),
        Some(&json!("and last month?"))
    );
}

#[test]
fn the_agent_prompt_proposes_dashboards() {
    assert!(
        crate::agent_prompt::capability_card().contains("dashboard_apply"),
        "the card must name dashboard_apply"
    );
    let examples = crate::agent_prompt::worked_examples();
    assert!(
        examples.contains("dashboard_apply") && examples.to_lowercase().contains("dashboard"),
        "a worked example must describe a dashboard"
    );
}

#[test]
fn the_agent_prompt_carries_the_platform_skill() {
    let prompt = agent_system_prompt();
    let generated = crate::agent_prompt::agent_prompt();
    assert!(
        prompt.contains(&generated),
        "the generated prompt stays ahead of the skill"
    );
    assert!(
        prompt.find(&generated).unwrap() < prompt.find(PLATFORM_SKILL).unwrap(),
        "the skill is appended after the generated prompt"
    );
    assert!(
        prompt.contains("A documentation, eval, notebook or dashboard write is not a data change"),
        "the metadata-write clarification"
    );
    for heading in [
        "## Bundles",
        "## Deployments (what runs where)",
        "## Nova's own MCP server",
        "dashboards_list",
    ] {
        assert!(prompt.contains(heading), "the agent prompt lost {heading}");
    }
    assert!(
        prompt.contains("never claim a check you did not make"),
        "the grounding rule"
    );
    for marker in [
        "## Two name sets",
        "do not exist in Nova",
        "Never invent a check either",
    ] {
        assert!(prompt.contains(marker), "the agent prompt lost {marker}");
    }
    assert!(
        prompt.chars().count() < 40_000,
        "the agent prompt grew to {} characters",
        prompt.chars().count()
    );
}

#[test]
fn agent_messages_without_a_thread_keeps_the_previous_pair() {
    let messages = agent_messages(&[], Some(&previous_turn()), "and only org domains?");
    let messages = messages.as_array().expect("an array of messages");
    assert_eq!(messages.len(), 4, "system, the previous pair, the question");
    assert_eq!(messages[0].pointer("/role"), Some(&json!("system")));
    assert_eq!(
        messages[1].pointer("/content"),
        Some(&json!("can you tell me what I can do here?"))
    );
    assert_eq!(messages[2].pointer("/role"), Some(&json!("assistant")));
    assert_eq!(
        messages[2].pointer("/content"),
        Some(&json!(
            "SELECT id, display_name FROM bronze.public_db.rnacentral_databases"
        ))
    );
    assert_eq!(
        messages[3].pointer("/content"),
        Some(&json!("and only org domains?"))
    );
    // Neither a thread nor a previous turn: just the system prompt and the question.
    let bare = agent_messages(&[], None, "hello?");
    assert_eq!(bare.as_array().expect("an array of messages").len(), 2);
}

#[test]
fn agent_messages_prefers_the_thread_over_previous() {
    let thread = vec![AskTurn {
        question: "where is my shop data?".into(),
        answer: "It is in silver.shop.".into(),
    }];
    let messages = agent_messages(&thread, Some(&previous_turn()), "and per month?");
    let messages = messages.as_array().expect("an array of messages");
    assert_eq!(messages.len(), 4, "system, the thread's pair, the question");
    assert!(
        !messages.iter().any(|message| message.pointer("/content")
            == Some(&json!(
                "SELECT id, display_name FROM bronze.public_db.rnacentral_databases"
            ))),
        "the previous statement is not sent when a thread is there: {messages:?}"
    );
    assert_eq!(
        messages[2].pointer("/content"),
        Some(&json!("It is in silver.shop."))
    );
}

#[test]
fn thread_refusal_refuses_eleven_turns_and_an_empty_answer() {
    let turn = || AskTurn {
        question: "where is my shop data?".into(),
        answer: "It is in silver.shop.".into(),
    };
    assert_eq!(thread_refusal(&[]), None, "no thread is fine");
    assert_eq!(thread_refusal(&vec![turn(); MAX_THREAD_TURNS]), None);
    let refusal =
        thread_refusal(&vec![turn(); MAX_THREAD_TURNS + 1]).expect("eleven turns are refused");
    assert!(refusal.contains("10"), "{refusal}");
    let empty_answer = AskTurn {
        question: "and then?".into(),
        answer: "   ".into(),
    };
    let refusal = thread_refusal(&[empty_answer]).expect("an empty answer is refused");
    assert!(refusal.contains("answer"), "{refusal}");
    let empty_question = AskTurn {
        question: String::new(),
        answer: "It is in silver.shop.".into(),
    };
    assert!(
        thread_refusal(&[empty_question]).is_some(),
        "an empty question is refused"
    );
    let long_answer = AskTurn {
        question: "and then?".into(),
        answer: "x".repeat(MAX_TURN_ANSWER_CHARS + 1),
    };
    assert!(
        thread_refusal(&[long_answer]).is_some(),
        "an 8001-character answer is refused"
    );
}

fn context_ref(kind: ContextKind, id: &str) -> ContextRef {
    ContextRef {
        kind,
        id: id.into(),
        label: None,
    }
}

#[test]
fn context_ref_refuses_more_than_ten_empty_and_overlong_ids() {
    let rows = |n: usize| -> Vec<ContextRef> {
        (0..n)
            .map(|i| context_ref(ContextKind::Catalog, &format!("c{i}")))
            .collect()
    };
    assert_eq!(context_refusal(&[]), None);
    assert_eq!(context_refusal(&rows(MAX_CONTEXT_REFS)), None);
    let refusal = context_refusal(&rows(MAX_CONTEXT_REFS + 1)).expect("11 refs refused");
    assert!(refusal.contains("10"), "{refusal}");
    let empty = context_ref(ContextKind::Table, "   ");
    assert!(context_refusal(&[empty]).is_some());
    let long = context_ref(ContextKind::Table, &"x".repeat(MAX_CONTEXT_ID_CHARS + 1));
    assert!(context_refusal(&[long]).is_some());
    let at_limit = context_ref(ContextKind::Table, &"x".repeat(MAX_CONTEXT_ID_CHARS));
    assert_eq!(context_refusal(&[at_limit]), None);
}

#[test]
fn skills_refusal_refuses_more_than_five_empty_and_overlong_ids() {
    assert_eq!(skills_refusal(&[]), None);
    let five = |n: usize| -> Vec<String> { (0..n).map(|i| format!("skill-{i}")).collect() };
    assert_eq!(skills_refusal(&five(5)), None);
    let refusal = skills_refusal(&five(6)).expect("6 skills refused");
    assert!(refusal.contains("5"), "{refusal}");
    assert!(skills_refusal(&["   ".to_string()]).is_some());
    let long = "x".repeat(MAX_CONTEXT_ID_CHARS + 1);
    assert!(skills_refusal(&[long]).is_some());
    let at_limit = "x".repeat(MAX_CONTEXT_ID_CHARS);
    assert_eq!(skills_refusal(&[at_limit]), None);
}

#[test]
fn selected_skills_reach_the_agent_and_sql_turn_prompts() {
    let skill = crate::agent_skills::AgentSkill {
        id: "6f1e4d2c-0000-4000-8000-000000000000".into(),
        slug: "daily-check".into(),
        name: "Daily check".into(),
        description: "Use when checking daily numbers.".into(),
        body: "Read the table, then summarise.".into(),
        scope: "personal".into(),
        owner_sub: Some("alice".into()),
        owner_group: None,
        default_mode: None,
        created_by: "alice".into(),
        updated_by: "alice".into(),
        created_at: "2026-01-01T00:00:00.000Z".into(),
        updated_at: "2026-01-01T00:00:00.000Z".into(),
    };
    let available = crate::agent_skills::available_skills_section(std::slice::from_ref(&skill));
    let selected = crate::agent_skills::skill_instructions_section(std::slice::from_ref(&skill));
    let messages = agent_messages_for_with_skills(
        &crate::mcp::tools(),
        &[],
        None,
        "check today's numbers",
        "",
        &available,
        &selected,
    );
    let items = messages.as_array().expect("messages");
    let system = items[0]["content"].as_str().expect("system prompt");
    assert!(
        system.contains("`daily-check` — Use when checking daily numbers."),
        "{system}"
    );
    assert!(system.contains("agent_skill_read"), "{system}");
    assert!(
        !system.contains("Read the table, then summarise."),
        "the skill body stays out of the catalog: {system}"
    );
    let user = items
        .last()
        .and_then(|item| item["content"].as_str())
        .expect("user prompt");
    assert!(user.contains("check today's numbers"), "{user}");
    assert!(user.contains("Skill instructions"), "{user}");
    assert!(user.contains("Skill: Daily check"), "{user}");
    assert!(user.contains("Read the table, then summarise."), "{user}");

    let sql = user_text_of("how many rows?", None, &json!([]), &selected);
    assert!(sql.contains("Skill: Daily check"), "{sql}");
    assert!(sql.contains("Read the table, then summarise."), "{sql}");
}

#[tokio::test]
async fn context_validation_is_a_400_before_the_state_store() {
    let app = app(crate::router_tests::test_state());
    let many = json!({
        "question": "how many rows?",
        "context": (0..11)
            .map(|i| json!({"kind": "catalog", "id": format!("c{i}")}))
            .collect::<Vec<_>>(),
    });
    let (status, body, cache) = ask_body_call(&app, many).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap_or_default().contains("10"));
    assert_eq!(cache.as_deref(), Some("no-store"));

    let empty = json!({
        "question": "how many rows?",
        "context": [{"kind": "table", "id": ""}],
    });
    let (status, body, _) = ask_body_call(&app, empty).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(
        body["error"]
            .as_str()
            .unwrap_or_default()
            .contains("context id")
    );

    let long = json!({
        "question": "how many rows?",
        "context": [{"kind": "table", "id": "x".repeat(257)}],
    });
    let (status, _, _) = ask_body_call(&app, long).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let ten = json!({
        "question": "how many rows?",
        "context": (0..10)
            .map(|i| json!({"kind": "catalog", "id": format!("c{i}")}))
            .collect::<Vec<_>>(),
    });
    let (status, _, _) = ask_body_call(&app, ten).await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "ten refs pass validation and reach the state store"
    );
}

#[tokio::test]
async fn skills_validation_is_a_400_before_the_state_store() {
    let app = app(crate::router_tests::test_state());
    let many = json!({
        "question": "check today's numbers?",
        "skills": (0..6).map(|i| format!("skill-{i}")).collect::<Vec<_>>(),
    });
    let (status, body, cache) = ask_body_call(&app, many).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert!(body["error"].as_str().unwrap_or_default().contains("5"));
    assert_eq!(cache.as_deref(), Some("no-store"));

    let empty = json!({
        "question": "check today's numbers?",
        "skills": ["   "],
    });
    let (status, _, _) = ask_body_call(&app, empty).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    let five = json!({
        "question": "check today's numbers?",
        "skills": (0..5).map(|i| format!("skill-{i}")).collect::<Vec<_>>(),
    });
    let (status, _, _) = ask_body_call(&app, five).await;
    assert_eq!(
        status,
        StatusCode::SERVICE_UNAVAILABLE,
        "five skills pass validation and reach the state store"
    );
}

#[tokio::test]
async fn resolve_context_drops_refs_the_caller_cannot_read() {
    let state = crate::router_tests::test_state();
    let allowed = state.warehouse_name.clone();
    let refs = vec![
        context_ref(ContextKind::Catalog, &allowed),
        context_ref(ContextKind::Catalog, "secret"),
        context_ref(ContextKind::Table, &format!("{allowed}.shop.sales")),
        context_ref(ContextKind::Pipeline, "default/daily"),
        context_ref(ContextKind::Notebook, "analytics/report.ipynb"),
        context_ref(ContextKind::Volume, "data"),
    ];
    let resolved = resolve_context(&state, &None, &refs).await;
    assert_eq!(resolved.refs.len(), 1);
    assert_eq!(resolved.refs[0].kind, "catalog");
    assert_eq!(resolved.refs[0].id, allowed);
    assert!(resolved.tables.is_empty());
    let prompt = crate::agent_prompt::pinned_context_section(&resolved.refs);
    assert!(!prompt.contains("secret"), "{prompt}");
    assert!(!prompt.contains("shop.sales"), "{prompt}");
}

#[test]
fn pinned_table_guide_reaches_sql_and_agent_turn_prompts() {
    let pinned =
        crate::agent_prompt::pinned_context_section(&[crate::agent_prompt::PinnedContextRef {
            kind: "table",
            id: "gold.shop.sales".into(),
            label: Some("Sales".into()),
            guide: Some("Only count rows where status = 'paid'.".into()),
        }]);
    assert!(pinned.contains("Pinned context"), "{pinned}");
    let sql_prompt = user_text_of("how much did we sell?", None, &json!([]), &pinned);
    assert!(sql_prompt.contains("gold.shop.sales"), "{sql_prompt}");
    assert!(
        sql_prompt.contains("Only count rows where status = 'paid'."),
        "{sql_prompt}"
    );
    let messages = agent_messages_for(
        &crate::mcp::tools(),
        &[],
        None,
        "how much did we sell?",
        &pinned,
    );
    let last = messages
        .as_array()
        .and_then(|items| items.last())
        .and_then(|item| item.get("content"))
        .and_then(Value::as_str)
        .unwrap_or_default();
    assert!(last.contains("Pinned context"), "{last}");
    assert!(
        last.contains("Only count rows where status = 'paid'."),
        "{last}"
    );
}

#[test]
fn pinned_tables_are_candidates_before_search_matches() {
    let pinned = full("gold", "shop", "sales");
    let searched = full("silver", "shop", "customers");
    let merged = merge_candidates(vec![pinned.clone()], vec![searched.clone(), pinned.clone()]);
    assert_eq!(merged, vec![pinned, searched]);
}

#[test]
fn a_follow_up_keeps_the_previous_tables_when_the_new_words_match_none() {
    let previous = previous_turn();
    // "rewrite the query to find only org domains" names no table, so the search finds
    // none and the handler would otherwise answer `NO_TABLE`.
    let candidates = follow_up_candidates(Some(&previous), Vec::new());
    assert_eq!(candidates, previous.tables);
    // The model receives that table in its context, with the refinement.
    let docs = vec![json!({"description": "Rfam RNA databases"})];
    let context = context_of(&candidates, &docs, &[], &[]);
    let prompt = user_text_of(
        "rewrite the query to find only org domains",
        Some(&previous),
        &context,
        "",
    );
    assert!(
        prompt.contains("bronze.public_db.rnacentral_databases"),
        "{prompt}"
    );
    assert!(prompt.contains("Rfam RNA databases"), "{prompt}");
    // A new match is kept after the previous turn's tables, once.
    let found = vec![
        table("public_db", "rnacentral_databases"),
        table("public_db", "other"),
    ];
    let merged = follow_up_candidates(Some(&previous), found);
    assert_eq!(
        merged,
        vec![
            table("public_db", "rnacentral_databases"),
            table("public_db", "other")
        ]
    );
    // A plain question uses the search's answer unchanged.
    assert_eq!(
        follow_up_candidates(None, vec![table("public_db", "other")]),
        vec![table("public_db", "other")]
    );
}

#[test]
fn a_follow_up_drops_a_previous_table_the_caller_cannot_read() {
    let previous = previous_turn();
    // The docs loop above turns a 403 or 404 documentation read into `Value::Null`.
    let (candidates, docs) = drop_unreadable(previous.tables.clone(), vec![Value::Null]);
    assert!(
        candidates.is_empty(),
        "an unreadable table stays in the prompt"
    );
    assert!(docs.is_empty());
    // A readable one survives with its documentation.
    let (candidates, docs) = drop_unreadable(
        previous.tables.clone(),
        vec![json!({"description": "Rfam"})],
    );
    assert_eq!(candidates, previous.tables);
    assert_eq!(docs.len(), 1);
    // With no other candidate the answer is `NO_TABLE`, exactly as the empty search is.
    let body = no_table_answer("default".into(), "qwen3-4b".into(), vec!["default".into()]);
    assert_eq!(body.sentence, NO_TABLE);
    assert_eq!(body.sql, None);
    assert_eq!(body.explain, "not_run");
}

// --- every catalog is searched, and a name in full wins (stardelt/stardelt#2364) ----

fn full(catalog: &str, namespace: &str, table: &str) -> AskTable {
    AskTable {
        catalog: catalog.into(),
        namespace: namespace.into(),
        table: table.into(),
    }
}

#[test]
fn a_question_naming_a_table_in_full_yields_it() {
    assert_eq!(
        qualified_names("how to query that table silver.shop.stg_customers?"),
        vec![full("silver", "shop", "stg_customers")]
    );
    // Lower case first, then the trailing punctuation.
    assert_eq!(
        qualified_names("Silver.Shop.Stg_Customers."),
        vec![full("silver", "shop", "stg_customers")]
    );
}

#[test]
fn two_part_names_and_urls_are_not_tables() {
    assert!(qualified_names("see shop.orders or https://x.io/a").is_empty());
    assert!(qualified_names("gold.shop").is_empty());
    assert!(qualified_names("a.b.c.d").is_empty());
}

#[test]
fn named_tables_come_first_and_duplicates_go() {
    let a = full("silver", "shop", "stg_customers");
    let b = full("gold", "shop", "sales");
    let c = full("bronze", "shop", "raw_sales");
    assert_eq!(
        merge_candidates(vec![a.clone()], vec![b.clone(), a.clone(), c.clone()]),
        vec![a, b, c]
    );
}

#[test]
fn merge_stops_at_five() {
    let named: Vec<AskTable> = (0..3)
        .map(|i| full("silver", "shop", &format!("named_{i}")))
        .collect();
    let searched: Vec<AskTable> = (0..4)
        .map(|i| full("gold", "shop", &format!("found_{i}")))
        .collect();
    let merged = merge_candidates(named, searched);
    assert_eq!(merged.len(), CANDIDATES);
    assert_eq!(merged[0].table, "named_0");
    assert_eq!(merged[4].table, "found_1");
}

#[test]
fn a_follow_up_puts_the_previous_statement_in_the_prompt() {
    let previous = previous_turn();
    let prompt = user_text_of("only org domains", Some(&previous), &json!([]), "");
    assert!(prompt.contains("Its statement:"), "{prompt}");
    assert!(prompt.contains(&previous.sql), "{prompt}");
    assert!(
        prompt.contains("The previous question: can you tell me what I can do here?"),
        "{prompt}"
    );
    assert!(
        prompt.contains(
            "The question below refines it; change that statement unless the question asks for something new."
        ),
        "{prompt}"
    );
    // The question still comes after the previous turn.
    assert!(
        prompt.find("The question: only org domains") > prompt.find("Its statement:"),
        "{prompt}"
    );
    // A plain question carries none of the previous turn.
    let plain = user_text_of("how many rows?", None, &json!([]), "");
    assert!(!plain.contains("Its statement:"));
    assert!(plain.starts_with("The question: how many rows?"));
}

#[tokio::test]
async fn a_previous_statement_over_8000_characters_is_refused() {
    let body = json!({
        "question": "only org domains",
        "previous": {
            "question": "can you tell me what I can do here?",
            "sql": format!("SELECT {}", "x".repeat(8000)),
            "tables": [{"catalog": "bronze", "namespace": "public_db", "table": "rnacentral_databases"}]
        }
    });
    let (status, body, cache) = ask_body_call(&app(crate::router_tests::test_state()), body).await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(
        body["error"],
        json!("the previous statement is longer than 8000 characters")
    );
    assert_eq!(cache.as_deref(), Some("no-store"));
    // At the limit it is accepted: the request goes on to the state store's 503.
    let at_limit = json!({
        "question": "only org domains",
        "previous": {
            "question": "can you tell me what I can do here?",
            "sql": "x".repeat(8000),
            "tables": []
        }
    });
    let (status, _, _) = ask_body_call(&app(crate::router_tests::test_state()), at_limit).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn harness_config_route_serves_the_mcp_payload() {
    let app = Router::new()
        .route("/api/ask/harness", axum::routing::get(harness_config))
        .with_state(crate::router_tests::test_state());
    let response = app
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/ask/harness")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get("cache-control")
            .and_then(|value| value.to_str().ok()),
        Some("no-store")
    );
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(body, crate::mcp::harness_config());
}

// --- the feedback route (slice b) -------------------------------------------------

fn feedback_app(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/ask/feedback", post(feedback))
        .with_state(state)
}

/// One `POST /api/ask/feedback`, its status and its body.
async fn feedback_call(app: &Router, body: Value) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/ask/feedback")
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

#[tokio::test]
async fn a_vote_that_is_neither_up_nor_down_is_a_400() {
    let (status, body) = feedback_call(
        &feedback_app(crate::router_tests::test_state()),
        json!({"callId": 1, "vote": "sideways"}),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    assert_eq!(body["error"], json!("a vote is up or down"));
}

#[tokio::test]
async fn a_vote_without_a_state_store_is_a_503_and_does_not_panic() {
    let (status, body) = feedback_call(
        &feedback_app(crate::router_tests::test_state()),
        json!({"callId": 1, "vote": "up"}),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["error"],
        json!("Ask needs Nova's database, and this installation has none")
    );
}

/// One caller, as the middleware would put it on the request.
fn principal(sub: &str) -> crate::auth::Principal {
    crate::auth::Principal {
        identity: crate::auth::Identity {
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

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn a_vote_lands_on_the_callers_own_row_and_another_persons_id_is_a_404() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    let call = |sub: &'static str| crate::model_calls::Call {
        sub,
        group: None,
        feature: "ask",
        endpoint: "default",
        model: "qwen3-4b",
        tokens: crate::model_calls::Tokens {
            input: 10,
            output: 5,
            estimated: false,
        },
        latency_ms: 120,
        outcome: "ok",
        prompt: "how many rows?",
        answer: Some("{\"sql\": \"SELECT 1\", \"sentence\": \"One.\"}"),
    };
    // The id `/api/ask` would have answered as `callId`.
    let id = crate::model_calls::record(&pool, &call("alice"))
        .await
        .unwrap();
    let feedback_of = |id: i64| {
        sqlx::query_scalar::<_, Option<String>>("SELECT feedback FROM model_call WHERE id = $1")
            .bind(id)
            .fetch_one(&pool)
    };

    let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
    let vote = |call_id: i64| json!({"callId": call_id, "vote": "down"});

    // Somebody else's id: a 404, and nothing is written.
    let response = feedback(
        State(Arc::clone(&state)),
        Some(axum::Extension(principal("bob"))),
        Json(serde_json::from_value(vote(id)).unwrap()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(feedback_of(id).await.unwrap(), None);

    // The caller's own id: a 204, and the row carries the vote.
    let response = feedback(
        State(Arc::clone(&state)),
        Some(axum::Extension(principal("alice"))),
        Json(serde_json::from_value(vote(id)).unwrap()),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert_eq!(feedback_of(id).await.unwrap().as_deref(), Some("down"));
}

// --- the history route (slice c) --------------------------------------------------

fn history_app(state: Arc<AppState>) -> Router {
    Router::new()
        .route("/api/ask/history", axum::routing::get(history))
        .with_state(state)
}

/// One `GET /api/ask/history`, its status, its body and its cache control.
async fn history_call(app: &Router) -> (StatusCode, Value, Option<String>) {
    let response = app
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri("/api/ask/history")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    let status = response.status();
    let cache = response
        .headers()
        .get(header::CACHE_CONTROL)
        .and_then(|value| value.to_str().ok())
        .map(str::to_string);
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
        cache,
    )
}

#[tokio::test]
async fn a_history_without_a_state_store_is_a_503() {
    let (status, body, cache) = history_call(&history_app(crate::router_tests::test_state())).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["error"],
        json!("Ask needs Nova's database, and this installation has none")
    );
    assert_eq!(cache.as_deref(), Some("no-store"));
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn the_history_keeps_the_last_20_of_ones_own_conversations() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    let answer_of = |question: &str| AskAnswer {
        endpoint: "default".into(),
        model: "qwen3-4b".into(),
        tried: vec!["default".into()],
        call_id: None,
        sql: Some("SELECT 1".into()),
        sentence: format!("the answer to {question}"),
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
        conversation_id: None,
    };
    // Twenty-one of alice's, then one of bob's.
    for number in 0..21 {
        let question = format!("alice question {number}");
        record_conversation(&pool, "alice", &question, None, &answer_of(&question)).await;
    }
    let bobs = "bob question 0";
    record_conversation(&pool, "bob", bobs, None, &answer_of(bobs)).await;

    let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
    let as_person = |sub: &str| -> Router {
        Router::new()
            .route("/api/ask/history", axum::routing::get(history))
            .with_state(Arc::clone(&state))
            .layer(axum::Extension(principal(sub)))
    };

    // The retention is the table's, not the read's: alice keeps 20 rows.
    let stored =
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ask_conversation WHERE sub = 'alice'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(stored, 20);

    // Alice keeps exactly 20, newest first, and none of bob's.
    let (status, body, cache) = history_call(&as_person("alice")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cache.as_deref(), Some("no-store"));
    let items = body.as_array().expect("a list of conversations");
    assert_eq!(items.len(), 20);
    assert_eq!(items[0]["question"], json!("alice question 20"));
    assert!(
        !body.to_string().contains(bobs),
        "bob's question is in alice's history: {body}"
    );

    // Bob sees his one, and none of alice's.
    let (status, body, _) = history_call(&as_person("bob")).await;
    assert_eq!(status, StatusCode::OK);
    let items = body.as_array().expect("a list of conversations");
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["question"], json!(bobs));
}

// --- pinning and deleting (maintainer, 2026-11-28) --------------------------------

/// One answer as `record_conversation` stores it.
fn conversation_answer(question: &str) -> AskAnswer {
    AskAnswer {
        endpoint: "default".into(),
        model: "qwen3-4b".into(),
        tried: vec!["default".into()],
        call_id: None,
        sql: Some("SELECT 1".into()),
        sentence: format!("the answer to {question}"),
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
        conversation_id: None,
    }
}

/// The three history routes as one person sees them.
fn conversation_app(state: Arc<AppState>, sub: &str) -> Router {
    Router::new()
        .route("/api/ask/history", axum::routing::get(history))
        .route("/api/ask/history/{id}/pin", axum::routing::put(history_pin))
        .route(
            "/api/ask/history/{id}",
            axum::routing::delete(history_delete),
        )
        .with_state(state)
        .layer(axum::Extension(principal(sub)))
}

/// One `PUT …/pin` (with a body) or `DELETE …` (without), its status and its body.
async fn conversation_call(
    app: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let request = Request::builder().method(method).uri(uri);
    let request = match body {
        Some(body) => request
            .header("content-type", "application/json")
            .body(Body::from(body.to_string()))
            .unwrap(),
        None => request.body(Body::empty()).unwrap(),
    };
    let response = app.clone().oneshot(request).await.unwrap();
    let status = response.status();
    let bytes = axum::body::to_bytes(response.into_body(), 1 << 20)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

/// One stored conversation's id.
async fn conversation_id(pool: &sqlx::PgPool, sub: &str, question: &str) -> i64 {
    sqlx::query_scalar::<_, i64>("SELECT id FROM ask_conversation WHERE sub = $1 AND question = $2")
        .bind(sub)
        .bind(question)
        .fetch_one(pool)
        .await
        .unwrap()
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn a_stored_conversation_carries_its_proposal_and_its_outcome() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    let statement = "INSERT INTO t VALUES (1)";
    let (action_id, expires_at) =
        crate::agent_actions::create(&pool, "alice", statement, "one row")
            .await
            .unwrap();

    // Alice's turn carries the proposal it made.
    let question = "insert one row into t";
    let mut answer = conversation_answer(question);
    answer.pending_action = Some(crate::agent_actions::PendingAction {
        id: action_id.clone(),
        statement: statement.into(),
        reason: "one row".into(),
        expires_at,
        steps: vec![],
    });
    record_conversation(&pool, "alice", question, None, &answer).await;
    let id = conversation_id(&pool, "alice", question).await;

    // The person decides: History reads the decision, not the proposal as it was made.
    sqlx::query("UPDATE agent_action SET status = 'approved', result = $2 WHERE id = $1::uuid")
        .bind(&action_id)
        .bind(json!({"row_count": 1}))
        .execute(&pool)
        .await
        .unwrap();

    let detail = conversation_detail(&pool, "alice", id)
        .await
        .unwrap()
        .expect("alice's conversation");
    let action = detail.turns[0]
        .answer
        .action
        .as_ref()
        .expect("the turn carries its proposal");
    assert_eq!(action.id, action_id);
    assert_eq!(action.status, "approved");
    assert_eq!(action.statement, statement);
    assert_eq!(action.result, Some(json!({"row_count": 1})));

    // Bob's turn points at alice's id: another person's proposal never shows.
    let bobs = "bob asks about t";
    let mut bobs_answer = conversation_answer(bobs);
    bobs_answer.pending_action = Some(crate::agent_actions::PendingAction {
        id: action_id.clone(),
        statement: statement.into(),
        reason: "one row".into(),
        expires_at: "2099-01-01T00:00:00Z".into(),
        steps: vec![],
    });
    record_conversation(&pool, "bob", bobs, None, &bobs_answer).await;
    let bobs_id = conversation_id(&pool, "bob", bobs).await;
    let detail = conversation_detail(&pool, "bob", bobs_id)
        .await
        .unwrap()
        .expect("bob's conversation");
    assert!(
        detail.turns[0].answer.action.is_none(),
        "alice's proposal is in bob's history"
    );
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn a_stored_two_step_plan_keeps_its_steps_and_outcomes() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    let steps = json!([
        {
            "kind": "sql",
            "sql": "INSERT INTO t VALUES (1)",
            "class": "data",
            "target": null,
            "argumentsSha256": "abc123",
        },
        {
            "kind": "tool",
            "tool": "pipeline_start",
            "arguments": {"pipeline": "ns/pipe"},
            "class": "data",
            "target": "pipeline ns/pipe",
            "argumentsSha256": "def456",
        },
    ]);
    let action_id: String = sqlx::query_scalar(
        "INSERT INTO agent_action (id, sub, statement, reason, steps, expires_at) \
          VALUES (gen_random_uuid(), 'alice', NULL, 'two steps', $1, \
          now() + make_interval(mins => 15)) RETURNING id::text",
    )
    .bind(steps)
    .fetch_one(&pool)
    .await
    .unwrap();

    // Alice's turn carries the two-step proposal it made.
    let question = "insert one row then run the pipeline";
    let mut answer = conversation_answer(question);
    answer.pending_action = Some(crate::agent_actions::PendingAction {
        id: action_id.clone(),
        statement: String::new(),
        reason: "two steps".into(),
        expires_at: "2099-01-01T00:00:00Z".into(),
        steps: vec![],
    });
    record_conversation(&pool, "alice", question, None, &answer).await;
    let id = conversation_id(&pool, "alice", question).await;

    // The person approves: History reads both steps with their outcomes.
    sqlx::query("UPDATE agent_action SET status = 'approved', result = $2 WHERE id = $1::uuid")
        .bind(&action_id)
        .bind(json!({"steps": [{"status": "ran", "detail": 1}, {"status": "ran", "detail": "ns/pipe"}]}))
        .execute(&pool)
        .await
        .unwrap();

    let detail = conversation_detail(&pool, "alice", id)
        .await
        .unwrap()
        .expect("alice's conversation");
    let action = detail.turns[0]
        .answer
        .action
        .as_ref()
        .expect("the turn carries its plan");
    assert_eq!(action.id, action_id);
    assert_eq!(action.status, "approved");
    assert_eq!(action.steps.len(), 2, "both plan steps");
    assert_eq!(action.steps[0].kind, "sql");
    assert_eq!(
        action.steps[0].sql.as_deref(),
        Some("INSERT INTO t VALUES (1)")
    );
    assert_eq!(action.steps[1].kind, "tool");
    assert_eq!(action.steps[1].tool.as_deref(), Some("pipeline_start"));
    assert_eq!(
        action.result,
        Some(
            json!({"steps": [{"status": "ran", "detail": 1}, {"status": "ran", "detail": "ns/pipe"}]})
        )
    );
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn a_pinned_conversation_survives_the_prune() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    let kept = "alice question to keep";
    record_conversation(&pool, "alice", kept, None, &conversation_answer(kept)).await;
    let id = conversation_id(&pool, "alice", kept).await;

    let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
    let app = conversation_app(Arc::clone(&state), "alice");
    let (status, body) = conversation_call(
        &app,
        "PUT",
        &format!("/api/ask/history/{id}/pin"),
        Some(json!({"pinned": true})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["pinned"], json!(true));
    assert_eq!(body["question"], json!(kept));

    // Twenty-one more answers: the prune keeps the newest 20 unpinned, and never the pinned one.
    for number in 0..21 {
        let question = format!("alice question {number}");
        record_conversation(
            &pool,
            "alice",
            &question,
            None,
            &conversation_answer(&question),
        )
        .await;
    }

    let (status, body, _) = history_call(&app).await;
    assert_eq!(status, StatusCode::OK);
    let items = body.as_array().expect("a list of conversations");
    assert_eq!(items.len(), 21, "20 unpinned and the pinned one: {body}");
    assert_eq!(items[0]["question"], json!(kept), "pinned first: {body}");
    assert_eq!(items[0]["pinned"], json!(true));
    assert_eq!(items[1]["question"], json!("alice question 20"));
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn another_persons_history_row_is_not_found() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    let question = "alice question 0";
    record_conversation(
        &pool,
        "alice",
        question,
        None,
        &conversation_answer(question),
    )
    .await;
    let id = conversation_id(&pool, "alice", question).await;

    let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
    let bob = conversation_app(Arc::clone(&state), "bob");
    let (status, body) = conversation_call(
        &bob,
        "PUT",
        &format!("/api/ask/history/{id}/pin"),
        Some(json!({"pinned": true})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], json!("no such conversation"));
    let (status, body) =
        conversation_call(&bob, "DELETE", &format!("/api/ask/history/{id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], json!("no such conversation"));

    // Bob touched nothing of alice's, and an id that does not exist is the same 404.
    let pinned = sqlx::query_scalar::<_, bool>(
        "SELECT pinned FROM ask_conversation WHERE sub = 'alice' AND id = $1",
    )
    .bind(id)
    .fetch_optional(&pool)
    .await
    .unwrap();
    assert_eq!(
        pinned,
        Some(false),
        "bob's pin or delete touched alice's row"
    );
    let alice = conversation_app(Arc::clone(&state), "alice");
    let (status, _) = conversation_call(&alice, "DELETE", "/api/ask/history/999999", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn the_twenty_first_pin_is_refused() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    for number in 0..20 {
        let question = format!("alice question {number}");
        record_conversation(
            &pool,
            "alice",
            &question,
            None,
            &conversation_answer(&question),
        )
        .await;
    }

    let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
    let app = conversation_app(Arc::clone(&state), "alice");
    for number in 0..20 {
        let id = conversation_id(&pool, "alice", &format!("alice question {number}")).await;
        let (status, _) = conversation_call(
            &app,
            "PUT",
            &format!("/api/ask/history/{id}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "pin {number}");
    }

    // A 21st unpinned conversation stays (20 is the prune's limit for unpinned rows) and
    // cannot be pinned.
    let extra = "alice question extra";
    record_conversation(&pool, "alice", extra, None, &conversation_answer(extra)).await;
    let id = conversation_id(&pool, "alice", extra).await;
    let (status, body) = conversation_call(
        &app,
        "PUT",
        &format!("/api/ask/history/{id}/pin"),
        Some(json!({"pinned": true})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["error"],
        json!("at most 20 conversations can be pinned; unpin one first")
    );

    // Unpinning one makes room.
    let first = conversation_id(&pool, "alice", "alice question 0").await;
    let (status, _) = conversation_call(
        &app,
        "PUT",
        &format!("/api/ask/history/{first}/pin"),
        Some(json!({"pinned": false})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = conversation_call(
        &app,
        "PUT",
        &format!("/api/ask/history/{id}/pin"),
        Some(json!({"pinned": true})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

// --- conversations (#2466) ---------------------------------------------------------

/// The four conversation routes as one person sees them.
fn conversations_app(state: Arc<AppState>, sub: &str) -> Router {
    Router::new()
        .route("/api/ask/conversations", axum::routing::get(conversations))
        .route(
            "/api/ask/conversations/{id}",
            axum::routing::get(conversation),
        )
        .route(
            "/api/ask/conversations/{id}/pin",
            axum::routing::put(conversation_pin),
        )
        .route(
            "/api/ask/conversations/{id}",
            axum::routing::delete(conversation_delete),
        )
        .with_state(state)
        .layer(axum::Extension(principal(sub)))
}

#[test]
fn steps_without_rows_drops_rows() {
    let steps = vec![crate::ask_agent::AskStep {
        tool: "sql_read".into(),
        arguments: json!({"sql": "SELECT 1"}),
        summary: "sql_read: 1 row".into(),
        rows: Some(json!([["a"]])),
        columns: Some(json!(["a"])),
    }];
    let stored = steps_without_rows(&steps);
    assert_eq!(
        stored,
        json!([{
            "tool": "sql_read",
            "arguments": {"sql": "SELECT 1"},
            "summary": "sql_read: 1 row",
            "columns": ["a"],
        }]),
        "the tool, its arguments, its line and its column names; never the rows"
    );
    assert_eq!(steps_without_rows(&[]), json!([]));
    // History serves the step with `rows: null`: no query result is ever stored.
    assert_eq!(steps_with_null_rows(&stored)[0]["rows"], Value::Null);
    assert_eq!(steps_with_null_rows(&Value::Null), json!([]));
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn a_follow_up_joins_its_conversation() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    let first = record_conversation(
        &pool,
        "alice",
        "how many orders came in?",
        None,
        &conversation_answer("how many orders came in?"),
    )
    .await
    .expect("the first turn is stored");
    let second = record_conversation(
        &pool,
        "alice",
        "and last week?",
        Some(first),
        &conversation_answer("and last week?"),
    )
    .await
    .expect("the follow-up is stored");
    assert_eq!(second, first, "a follow-up joins the conversation it names");

    let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
    let app = conversations_app(Arc::clone(&state), "alice");
    let (status, list) = conversation_call(&app, "GET", "/api/ask/conversations", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        list.as_array().expect("a list").len(),
        1,
        "one conversation"
    );
    assert_eq!(list[0]["id"], json!(first));
    assert_eq!(list[0]["title"], json!("how many orders came in?"));
    assert_eq!(list[0]["turns"], json!(2));
    assert_eq!(list[0]["pinned"], json!(false));

    let (status, detail) = conversation_call(
        &app,
        "GET",
        &format!("/api/ask/conversations/{first}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["id"], json!(first));
    let turns = detail["turns"].as_array().expect("the turns");
    assert_eq!(turns.len(), 2);
    assert_eq!(turns[0]["question"], json!("how many orders came in?"));
    assert_eq!(turns[1]["question"], json!("and last week?"));
    assert_eq!(turns[1]["answer"]["endpoint"], json!("default"));
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn another_persons_conversation_is_not_found() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    let question = "alice question 0";
    record_conversation(
        &pool,
        "alice",
        question,
        None,
        &conversation_answer(question),
    )
    .await
    .unwrap();
    let id = sqlx::query_scalar::<_, i64>(
        "SELECT conversation_id FROM ask_conversation WHERE sub = 'alice'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();

    let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
    let bob = conversations_app(Arc::clone(&state), "bob");
    let (status, body) =
        conversation_call(&bob, "GET", &format!("/api/ask/conversations/{id}"), None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], json!("no such conversation"));
    let (status, body) = conversation_call(
        &bob,
        "PUT",
        &format!("/api/ask/conversations/{id}/pin"),
        Some(json!({"pinned": true})),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], json!("no such conversation"));
    let (status, body) = conversation_call(
        &bob,
        "DELETE",
        &format!("/api/ask/conversations/{id}"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    assert_eq!(body["error"], json!("no such conversation"));

    // Bob touched nothing of alice's, and an id that does not exist is the same 404.
    let pinned = sqlx::query_scalar::<_, bool>(
        "SELECT pinned FROM ask_conversation WHERE sub = 'alice' AND conversation_id = $1",
    )
    .bind(id)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert!(!pinned, "bob's pin or delete touched alice's rows");
    let alice = conversations_app(Arc::clone(&state), "alice");
    let (status, _) = conversation_call(&alice, "GET", "/api/ask/conversations/999999", None).await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn prune_keeps_twenty_conversations_not_twenty_rows() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    // The oldest conversation holds three turns; twenty newer ones hold one each.
    let old = record_conversation(
        &pool,
        "alice",
        "an old question",
        None,
        &conversation_answer("an old question"),
    )
    .await
    .unwrap();
    for number in 0..2 {
        let question = format!("an old follow-up {number}");
        let same = record_conversation(
            &pool,
            "alice",
            &question,
            Some(old),
            &conversation_answer(&question),
        )
        .await;
        assert_eq!(same, Some(old));
    }
    let stored_rows = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM ask_conversation WHERE sub = 'alice' AND conversation_id = $1",
    )
    .bind(old)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(stored_rows, 3, "three turns, three rows");

    for number in 0..20 {
        let question = format!("alice question {number}");
        record_conversation(
            &pool,
            "alice",
            &question,
            None,
            &conversation_answer(&question),
        )
        .await;
    }

    // Twenty conversations stay, and the old one goes with all three of its rows.
    let kept = sqlx::query_scalar::<_, i64>(
        "SELECT count(DISTINCT conversation_id) FROM ask_conversation WHERE sub = 'alice'",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(kept, 20);
    let rows =
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM ask_conversation WHERE sub = 'alice'")
            .fetch_one(&pool)
            .await
            .unwrap();
    assert_eq!(rows, 20, "twenty one-turn conversations, not twenty rows");
    let old_rows = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM ask_conversation WHERE sub = 'alice' AND conversation_id = $1",
    )
    .bind(old)
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(old_rows, 0, "every row of the pruned conversation is gone");
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn pin_marks_every_turn() {
    use crate::db::test_support::migrated_pool;

    let pool = migrated_pool().await;
    sqlx::query("DELETE FROM ask_conversation")
        .execute(&pool)
        .await
        .unwrap();
    let question = "how many orders came in?";
    let id = record_conversation(
        &pool,
        "alice",
        question,
        None,
        &conversation_answer(question),
    )
    .await
    .unwrap();
    let follow_up = "and last week?";
    record_conversation(
        &pool,
        "alice",
        follow_up,
        Some(id),
        &conversation_answer(follow_up),
    )
    .await
    .unwrap();

    let state = crate::router_tests::test_state_with_db(Some(pool.clone()));
    let app = conversations_app(Arc::clone(&state), "alice");
    let (status, body) = conversation_call(
        &app,
        "PUT",
        &format!("/api/ask/conversations/{id}/pin"),
        Some(json!({"pinned": true})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["pinned"], json!(true));
    assert_eq!(body["turns"].as_array().expect("the turns").len(), 2);

    let pinned = sqlx::query_scalar::<_, i64>(
        "SELECT count(*) FROM ask_conversation WHERE sub = 'alice' AND pinned",
    )
    .fetch_one(&pool)
    .await
    .unwrap();
    assert_eq!(pinned, 2, "every turn of the conversation is pinned");

    // The list agrees, and a 21st pinned conversation is refused.
    let (_, list) = conversation_call(&app, "GET", "/api/ask/conversations", None).await;
    assert_eq!(list[0]["pinned"], json!(true));
    for number in 0..19 {
        let question = format!("alice question {number}");
        let held = record_conversation(
            &pool,
            "alice",
            &question,
            None,
            &conversation_answer(&question),
        )
        .await
        .unwrap();
        let (status, _) = conversation_call(
            &app,
            "PUT",
            &format!("/api/ask/conversations/{held}/pin"),
            Some(json!({"pinned": true})),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "pin {number} of nineteen more");
    }

    let one_more = "alice question one more";
    let one_more_id = record_conversation(
        &pool,
        "alice",
        one_more,
        None,
        &conversation_answer(one_more),
    )
    .await
    .unwrap();
    let (status, body) = conversation_call(
        &app,
        "PUT",
        &format!("/api/ask/conversations/{one_more_id}/pin"),
        Some(json!({"pinned": true})),
    )
    .await;
    assert_eq!(status, StatusCode::CONFLICT);
    assert_eq!(
        body["error"],
        json!("at most 20 conversations can be pinned; unpin one first")
    );
}

#[test]
fn a_question_of_100_characters_uses_the_every_word_search() {
    assert!(every_word_search(&"a".repeat(100)));
}

#[test]
fn a_longer_question_skips_it() {
    assert!(!every_word_search(&"a".repeat(101)));
}

#[test]
fn characters_not_bytes_count() {
    assert!(every_word_search(&"ä".repeat(100)));
}

// --- the drafted statement (#2436) -------------------------------------------------

#[test]
fn draft_sql_of_takes_the_last_insert_block() {
    let text = "I cannot run it, but here is the statement:\n\
                ```sql\nINSERT INTO bronze.shop.customers VALUES (1, 'a')\n```\n\
                Or, all at once:\n\
                ```SQL\nINSERT INTO bronze.shop.customers VALUES (2, 'b')\n```\n\
                Review it and run it in the SQL editor.";
    assert_eq!(
        draft_sql_of(text).as_deref(),
        Some("INSERT INTO bronze.shop.customers VALUES (2, 'b')")
    );
}

#[test]
fn draft_sql_of_ignores_a_select_block() {
    let text = "Here is how you would look:\n```sql\nSELECT * FROM bronze.shop.customers\n```";
    assert_eq!(draft_sql_of(text), None);
}

#[test]
fn draft_sql_of_skips_leading_comments() {
    let text = "```sql\n-- add the new customers\n-- one row each\nUPDATE bronze.shop.customers SET segment = 'retail' WHERE id = 1\n```";
    assert_eq!(
        draft_sql_of(text).as_deref(),
        Some(
            "-- add the new customers\n-- one row each\nUPDATE bronze.shop.customers SET segment = 'retail' WHERE id = 1"
        )
    );
}

#[test]
fn draft_sql_of_without_a_block_is_none() {
    assert_eq!(
        draft_sql_of("I cannot change data; my tools are read-only."),
        None
    );
}

#[test]
fn tool_value_names_the_missing_scope() {
    let body = json!({"error": "insufficient_scope", "required_scope": "stardelt:write"});
    let value = tool_value("table_documentation_update", &body);
    assert!(
        value
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("")
            .contains("stardelt:write"),
        "{value}"
    );
}

#[test]
fn tool_value_names_the_write_limit() {
    let body = json!({"error": "too_many_requests", "limit": 5, "window_seconds": 3600, "scope": "stardelt:write"});
    let value = tool_value("table_documentation_update", &body);
    assert!(
        value
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("")
            .contains("5 write calls"),
        "{value}"
    );
}

#[test]
fn tool_value_never_answers_an_empty_text() {
    let value = tool_value("notebook_read", &Value::Null);
    assert!(
        value
            .get("error")
            .and_then(Value::as_str)
            .unwrap_or("")
            .contains("no reason"),
        "{value}"
    );
    let body = json!({"result": {"content": [{"type": "text", "text": "{\"a\":1}"}]}});
    assert_eq!(tool_value("notebook_read", &body), json!({"a": 1}));
}

fn test_sub(tag: &str) -> String {
    format!(
        "ask-cont-{tag}-{}",
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|d| d.as_nanos())
            .unwrap_or(0)
    )
}

/// One answer for `update_continuation_turn` tests, carrying the pending action id.
fn continuation_body(pending_id: &str, text: &str) -> AskAnswer {
    AskAnswer {
        endpoint: "default".into(),
        model: "qwen3-4b".into(),
        tried: vec!["default".into()],
        call_id: None,
        sql: Some("SELECT 1".into()),
        sentence: text.into(),
        tables: Vec::new(),
        explain: "not_run".into(),
        error: None,
        mode: "agent".into(),
        text: Some(text.into()),
        thinking: None,
        steps: vec![crate::ask_agent::AskStep {
            tool: "sql_read".into(),
            arguments: json!({"sql": "SELECT 1"}),
            summary: "sql_read: 1 rows".into(),
            rows: None,
            columns: None,
        }],
        draft_sql: None,
        pending_action: Some(crate::agent_actions::PendingAction {
            id: pending_id.into(),
            statement: String::new(),
            reason: "why".into(),
            expires_at: "2026-12-21T12:00:00Z".into(),
            steps: vec![],
        }),
        budget: Some(crate::ask_agent::TaskBudgetStatus {
            limits: crate::ask_agent::TaskBudget::inline(),
            used: crate::ask_agent::TaskUsage {
                model_calls: 2,
                tool_calls: 1,
                proposals: 1,
                elapsed_seconds: 3,
            },
        }),
        action_outcome: Some(crate::agent_actions::ActionAnswer {
            status: "approved".into(),
            result: Some(json!({"steps": []})),
        }),
        conversation_id: None,
    }
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn update_continuation_turn_updates_the_same_row() {
    let pool = crate::db::test_support::migrated_pool().await;
    let sub = test_sub("update");
    let approved = "5c1f1a2e-0000-4000-8000-000000000011";
    let next = "5c1f1a2e-0000-4000-8000-000000000012";
    let first = continuation_body(approved, "proposed");
    let conversation = record_conversation(&pool, &sub, "create the table", None, &first)
        .await
        .expect("the first turn is stored");
    let mut second = continuation_body(next, "read-back done");
    second.steps.push(crate::ask_agent::AskStep {
        tool: "sql_read".into(),
        arguments: json!({"sql": "SELECT count(*) FROM t"}),
        summary: "sql_read: 1 rows".into(),
        rows: None,
        columns: None,
    });
    let updated = update_continuation_turn(&pool, &sub, approved, &second)
        .await
        .expect("the same row is updated")
        .expect("one row matched");
    assert_eq!(updated, conversation);
    let row: (i64, Option<String>, String, Option<String>) = sqlx::query_as(
        "SELECT count(*) OVER (), text, sentence, action_id::text FROM ask_conversation \
         WHERE sub = $1 AND conversation_id = $2",
    )
    .bind(&sub)
    .bind(conversation)
    .fetch_one(&pool)
    .await
    .expect("one row");
    assert_eq!(
        row.0, 1,
        "the continuation updated the same row, not a new one"
    );
    assert_eq!(row.1.as_deref(), Some("read-back done"));
    assert_eq!(row.2, "read-back done");
    assert_eq!(row.3.as_deref(), Some(next));
    let steps: (Value,) = sqlx::query_as(
        "SELECT steps FROM ask_conversation WHERE sub = $1 AND conversation_id = $2",
    )
    .bind(&sub)
    .bind(conversation)
    .fetch_one(&pool)
    .await
    .expect("the updated row");
    assert_eq!(steps.0.as_array().map(Vec::len), Some(2), "combined steps");
}

#[tokio::test]
#[ignore = "needs NOVA_TEST_DATABASE_URL"]
async fn update_continuation_turn_inserts_when_no_row_matches() {
    let pool = crate::db::test_support::migrated_pool().await;
    let sub = test_sub("insert");
    let approved = "5c1f1a2e-0000-4000-8000-000000000021";
    let body = continuation_body(approved, "fallback");
    assert!(
        update_continuation_turn(&pool, &sub, approved, &body)
            .await
            .expect("the query ran")
            .is_none(),
        "no row matched the approved action"
    );
    let inserted = record_conversation(&pool, &sub, "create the table", None, &body)
        .await
        .expect("fallback inserts a new row");
    let (count, text): (i64, Option<String>) = sqlx::query_as(
        "SELECT count(*) OVER (), text FROM ask_conversation WHERE sub = $1 AND conversation_id = $2",
    )
    .bind(&sub)
    .bind(inserted)
    .fetch_one(&pool)
    .await
    .expect("one row");
    assert_eq!(count, 1);
    assert_eq!(text.as_deref(), Some("fallback"));
}

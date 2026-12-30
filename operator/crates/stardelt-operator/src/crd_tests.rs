use super::*;

/// A CRD field must be structural: a `type`, a `$ref`, a combinator, or the preserve flag. The
/// API server refuses the whole CRD otherwise ("must not be empty for specified object fields",
/// operator#267), and nothing in CI applies a CRD, so the check lives here.
fn assert_structural(pointer: &str, schema: &serde_json::Value) {
    let Some(object) = schema.as_object() else {
        return;
    };
    if let Some(properties) = object.get("properties").and_then(|p| p.as_object()) {
        for (name, child) in properties {
            let structural = child.as_object().is_some_and(|o| {
                o.contains_key("type")
                    || o.contains_key("$ref")
                    || o.contains_key("oneOf")
                    || o.contains_key("anyOf")
                    || o.contains_key("allOf")
                    || o.get("x-kubernetes-preserve-unknown-fields")
                        == Some(&serde_json::Value::Bool(true))
            });
            assert!(structural, "{pointer}/{name} has no schema type: {child}");
            assert_structural(&format!("{pointer}/{name}"), child);
        }
    }
    for key in ["items", "additionalProperties"] {
        if let Some(child) = object.get(key) {
            assert_structural(&format!("{pointer}/{key}"), child);
        }
    }
    if let Some(defs) = object.get("$defs").and_then(|d| d.as_object()) {
        for (name, child) in defs {
            assert_structural(&format!("{pointer}/$defs/{name}"), child);
        }
    }
}

#[test]
fn every_platform_instance_field_has_a_schema_type() {
    let schema = serde_json::to_value(schemars::schema_for!(PlatformInstance))
        .expect("the CRD schema serialises");
    assert_structural("#", &schema);
}

#[test]
fn model_endpoint_defaults() {
    let spec: ModelEndpointSpec =
        serde_json::from_value(serde_json::json!({"url":"https://x.example/v1","model":"m"}))
            .expect("deserialize ModelEndpointSpec");
    assert_eq!(spec.location, ModelLocation::OnPremise);
    assert_eq!(
        spec.purposes,
        vec![ModelPurpose::Ask, ModelPurpose::Agents],
        "a new endpoint serves both Ask and the agent harness"
    );
    assert!(!spec.send_rows, "rows never leave the cluster by default");
    assert!(
        !spec.send_aggregates,
        "a single value leaves the cluster only when an administrator allows it (#3112)"
    );
    assert!(
        spec.send_logs,
        "task logs reach the model unless an administrator turns them off (#3100)"
    );
    assert_eq!(
        spec.max_model_calls, 16,
        "the model-call cap defaults to 16 per task"
    );
    assert_eq!(
        spec.max_tool_calls, 24,
        "the tool cap defaults to 24 per task (#3113, #3728)"
    );
    assert_eq!(
        spec.max_proposals, 3,
        "the proposal cap defaults to 3 per task"
    );
    assert_eq!(
        spec.max_minutes, 10,
        "the time cap defaults to 10 minutes per task"
    );
    let crd = serde_json::to_value(ModelEndpoint::crd()).expect("crd");
    let properties = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]
        ["properties"];
    for (name, max) in [
        ("maxModelCalls", 16.0),
        ("maxToolCalls", 24.0),
        ("maxProposals", 3.0),
        ("maxMinutes", 10.0),
    ] {
        let field = &properties[name];
        assert_eq!(field["minimum"], serde_json::json!(1.0), "{name}: {field}");
        assert_eq!(field["maximum"], serde_json::json!(max), "{name}: {field}");
    }
    assert!(spec.key_ref.is_none());
}

#[test]
fn deploy_stage_validates_the_subject() {
    let accepted = [
        serde_json::json!({"subject": "repo:stardelt/stardelt:ref:refs/heads/main"}),
        serde_json::json!({"subject": "repo:stardelt@285991931/stardelt@1453997446:ref:refs/heads/main"}),
        serde_json::json!({"subject": "repo:stardelt/stardelt:environment:production", "environment": "production"}),
        serde_json::json!({"subject": "repo:o/n:ref:refs/heads/main", "group": "demo"}),
    ];
    for case in &accepted {
        let spec: DeployStageSpec =
            serde_json::from_value(case.clone()).expect("deserialize DeployStageSpec");
        assert!(spec.validate().is_ok(), "accepted: {case}");
    }
    let default: DeployStageSpec =
        serde_json::from_value(accepted[0].clone()).expect("deserialize DeployStageSpec");
    assert_eq!(default.audience, "stardelt-deploy");
    assert_eq!(default.group, None, "a stage without a group names none");
    let grouped: DeployStageSpec =
        serde_json::from_value(accepted[3].clone()).expect("deserialize DeployStageSpec");
    assert_eq!(grouped.group.as_deref(), Some("demo"));

    let refused = [
        serde_json::json!({"subject": "repo:stardelt/stardelt:ref:refs/heads/main:pull_request"}),
        serde_json::json!({"subject": "repo:stardelt/stardelt:environment:production", "environment": "prod"}),
        serde_json::json!({"subject": "repo:stardelt/stardelt:environment:production"}),
        serde_json::json!({"subject": "repo:stardelt/stardelt:ref:refs/heads/main", "audience": ""}),
        serde_json::json!({"subject": "repo:o/n:ref:refs/heads/main", "group": "-bad"}),
    ];
    for (index, case) in refused.iter().enumerate() {
        let outcome = serde_json::from_value::<DeployStageSpec>(case.clone())
            .map_err(|e| e.to_string())
            .and_then(|spec| spec.validate());
        assert!(outcome.is_err(), "refused case {index}: {case}");
    }
    let sentence = serde_json::from_value::<DeployStageSpec>(refused[4].clone())
        .expect("deserialize DeployStageSpec")
        .validate()
        .expect_err("a group starting with `-` is refused");
    assert_eq!(
        sentence,
        "spec.group must be 1 to 64 letters, digits and `.`, `_`, `-`, starting with a letter or digit"
    );
}

#[test]
fn deploy_stage_carries_the_ci_subject_schema() {
    let crd = serde_json::to_value(DeployStage::crd()).expect("the DeployStage CRD serialises");
    assert_eq!(crd["spec"]["names"]["kind"], "DeployStage");
    assert_eq!(crd["spec"]["names"]["plural"], "deploystages");
    assert_eq!(
        crd["spec"]["names"]["shortNames"],
        serde_json::json!(["dstage"])
    );
    assert_structural(
        "#",
        &serde_json::to_value(schemars::schema_for!(DeployStage))
            .expect("the DeployStage schema serialises"),
    );
}

#[test]
fn agent_pod_defaults_and_validates_its_fields() {
    let accepted = [
        serde_json::json!({
            "owner": "6f1c1b8e-2f63-4a4f-9d39-5f0a1c2d3e4f",
            "image": "ghcr.io/stardelt/agent@sha256:0000000000000000000000000000000000000000000000000000000000000000",
            "modelEndpoint": "default"
        }),
        serde_json::json!({
            "owner": "alice@example.org",
            "groups": ["demo", "visitors"],
            "image": "ghcr.io/stardelt/agent:v0.0.6",
            "modelEndpoint": "claude",
            "idleStopMinutes": 15
        }),
        serde_json::json!({
            "owner": "alice",
            "image": "ghcr.io/stardelt/agent:dev@sha256:0000000000000000000000000000000000000000000000000000000000000000",
            "modelEndpoint": "default"
        }),
    ];
    for case in &accepted {
        let spec: AgentPodSpec =
            serde_json::from_value(case.clone()).expect("deserialize AgentPodSpec");
        assert!(spec.validate().is_ok(), "accepted: {case}");
    }
    let default: AgentPodSpec =
        serde_json::from_value(accepted[0].clone()).expect("deserialize AgentPodSpec");
    assert_eq!(default.idle_stop_minutes, 60);
    assert!(default.groups.is_empty());

    let refused = [
        serde_json::json!({"owner": "-bad", "image": "ghcr.io/stardelt/agent:v0.0.6", "modelEndpoint": "default"}),
        serde_json::json!({"owner": "alice", "image": "ubuntu:latest", "modelEndpoint": "default"}),
        serde_json::json!({"owner": "alice", "image": "ghcr.io/stardelt/agent@sha256:abc", "modelEndpoint": "default"}),
        serde_json::json!({"owner": "alice", "image": "ghcr.io/stardelt/agent:v0.0.6", "modelEndpoint": "Bad_Name"}),
        serde_json::json!({"owner": "alice", "groups": ["demo", "demo"], "image": "ghcr.io/stardelt/agent:v0.0.6", "modelEndpoint": "default"}),
        serde_json::json!({"owner": "alice", "image": "ghcr.io/stardelt/agent:v0.0.6", "modelEndpoint": "default", "idleStopMinutes": 0}),
        serde_json::json!({"owner": "alice", "image": "ghcr.io/stardelt/agent@sha256:000000000000000000000000000000000000000000000000000000000000000A", "modelEndpoint": "default"}),
        serde_json::json!({"owner": "alice", "image": "ghcr.io/stardelt/agent:", "modelEndpoint": "default"}),
        serde_json::json!({"owner": "alice", "image": "ghcr.io/stardelt/agent:bad/tag", "modelEndpoint": "default"}),
        serde_json::json!({"owner": "alice", "image": "ghcr.io/stardelt/agent:v0.0.6@sha256:abc", "modelEndpoint": "default"}),
    ];
    for (index, case) in refused.iter().enumerate() {
        let outcome = serde_json::from_value::<AgentPodSpec>(case.clone())
            .map_err(|e| e.to_string())
            .and_then(|spec| spec.validate());
        assert!(outcome.is_err(), "refused case {index}: {case}");
    }
    let sentence = serde_json::from_value::<AgentPodSpec>(refused[2].clone())
        .expect("deserialize AgentPodSpec")
        .validate()
        .expect_err("a short digest is refused");
    assert_eq!(
        sentence,
        "spec.image must be ghcr.io/stardelt/agent:<tag>, ghcr.io/stardelt/agent@sha256:<64 lower-case hex digits>, or ghcr.io/stardelt/agent:<tag>@sha256:<64 lower-case hex digits>"
    );
}

#[test]
fn agent_pod_image_rule_is_the_anchored_regex() {
    const IMAGE_RULE: &str = "^ghcr[.]io/stardelt/agent(:[A-Za-z0-9_][A-Za-z0-9._-]{0,127}(@sha256:[0-9a-f]{64})?|@sha256:[0-9a-f]{64})$";
    let root = serde_json::to_value(schemars::schema_for!(AgentPod)).expect("schema");
    // schemars 1.2 writes `{"$ref": "#/$defs/AgentPodSpec"}` for the nested struct; follow it.
    let spec = match root["properties"]["spec"]["$ref"].as_str() {
        Some(pointer) => root
            .pointer(pointer.trim_start_matches('#'))
            .expect("the spec's definition"),
        None => &root["properties"]["spec"],
    };
    assert_eq!(
        spec["properties"]["image"]["pattern"],
        serde_json::json!(IMAGE_RULE),
        "the image's pattern is the anchored regex"
    );
    let validations = spec["x-kubernetes-validations"]
        .as_array()
        .expect("the spec carries its validations");
    let image_rule = validations
        .iter()
        .find(|entry| {
            entry["rule"]
                .as_str()
                .is_some_and(|rule| rule.contains("self.image"))
        })
        .expect("the image validation");
    assert_eq!(
        image_rule["rule"],
        serde_json::json!(format!("self.image.matches('{IMAGE_RULE}')")),
        "admission checks the same regex the Rust side does"
    );
}

#[test]
fn agent_pod_carries_a_phase_and_its_rules() {
    let crd = serde_json::to_value(AgentPod::crd()).expect("the AgentPod CRD serialises");
    assert_eq!(crd["spec"]["names"]["kind"], "AgentPod");
    assert_eq!(crd["spec"]["names"]["plural"], "agentpods");
    assert_eq!(
        crd["spec"]["names"]["shortNames"],
        serde_json::json!(["apod"])
    );
    assert_structural(
        "#",
        &serde_json::to_value(schemars::schema_for!(AgentPod))
            .expect("the AgentPod schema serialises"),
    );
    let text = crd.to_string();
    assert!(
        text.contains("ghcr.io/stardelt/agent") && text.contains("idleStopMinutes"),
        "the image and idle-stop rules are in the schema"
    );
    assert!(
        crd["spec"]["versions"][0]["subresources"]["status"].is_object(),
        "AgentPod serves a status subresource"
    );
}

#[test]
fn the_agent_pod_schema_locks_the_owner() {
    let schema = agent_pod_spec_schema();
    assert!(has_cel_rule(
        &schema,
        "self.owner == oldSelf.owner",
        "spec.owner is fixed: the pod acts as the person it was created for"
    ));
    assert!(has_cel_rule(
        &schema,
        "self.image.matches('^ghcr[.]io/stardelt/agent(:[A-Za-z0-9_][A-Za-z0-9._-]{0,127}(@sha256:[0-9a-f]{64})?|@sha256:[0-9a-f]{64})$')",
        "the agent image is ghcr.io/stardelt/agent, by tag, by digest, or both"
    ));
    assert!(has_cel_rule(
        &schema,
        "!has(self.groups) || self.groups.all(g, g.matches('^[A-Za-z0-9][A-Za-z0-9._-]*$') && g.size() <= 64)",
        "spec.groups entries are 1 to 64 letters, digits and `.`, `_`, `-`, starting with a letter or digit"
    ));
    assert!(has_cel_rule(
        &schema,
        "!has(self.groups) || self.groups.all(g, self.groups.exists_one(h, h == g))",
        "spec.groups names each group once"
    ));
}

#[test]
fn model_endpoint_schema_has_the_rules() {
    let crd = ModelEndpoint::crd();
    let schema = serde_json::to_value(
        crd.spec.versions[0]
            .schema
            .as_ref()
            .and_then(|s| s.open_api_v3_schema.clone())
            .expect("ModelEndpoint CRD carries an openAPIV3Schema"),
    )
    .expect("serialize the ModelEndpoint schema");
    assert_structural("#", &schema);
    let text = schema.to_string();
    assert!(
        text.contains("a cloud endpoint must use https"),
        "the cloud-https CEL rule is in the schema"
    );
    assert!(
        text.contains("each purpose may appear once"),
        "the duplicate-purpose CEL rule is in the schema"
    );
    let spec = &schema["properties"]["spec"]["properties"];
    let mut locations: Vec<&str> = spec["location"]["enum"]
        .as_array()
        .expect("location is an enum in the schema")
        .iter()
        .map(|value| value.as_str().expect("enum values are strings"))
        .collect();
    locations.sort_unstable();
    assert_eq!(locations, ["cloud", "on-premise"]);
}

#[test]
fn share_crd_carries_its_rules() {
    let crd = serde_json::to_value(Share::crd()).expect("the Share CRD serialises");
    assert_eq!(crd["spec"]["names"]["kind"], "Share");
    assert_eq!(crd["spec"]["names"]["plural"], "shares");
    assert_eq!(
        crd["spec"]["names"]["shortNames"],
        serde_json::json!(["shr"])
    );
    assert!(
        crd["spec"]["versions"][0]["subresources"]["status"].is_object(),
        "Share serves a status subresource"
    );
    let schema =
        serde_json::to_value(schemars::schema_for!(Share)).expect("the Share schema serialises");
    assert_structural("#", &schema);
    let text = schema.to_string();
    assert!(text.contains("spec.tables lists each table once"));
    assert!(text.contains("spec.recipients lists each recipient once"));
}

#[test]
fn recipient_crd_carries_its_rules() {
    let crd = serde_json::to_value(Recipient::crd()).expect("the Recipient CRD serialises");
    assert_eq!(crd["spec"]["names"]["kind"], "Recipient");
    assert_eq!(crd["spec"]["names"]["plural"], "recipients");
    assert_eq!(
        crd["spec"]["names"]["shortNames"],
        serde_json::json!(["rcpt"])
    );
    assert!(
        crd["spec"]["versions"][0]["subresources"]["status"].is_object(),
        "Recipient serves a status subresource"
    );
    let schema = serde_json::to_value(schemars::schema_for!(Recipient))
        .expect("the Recipient schema serialises");
    assert_structural("#", &schema);
    let text = schema.to_string();
    assert!(text.contains("expiresAt"));
    assert!(text.contains("allowedIps"));
}

#[test]
fn share_validation_accepts_the_example_and_refuses_bad_input() {
    let example = serde_json::json!({
        "ownerGroup": "analytics",
        "description": "Gold tables for the partner's BI tool",
        "tables": ["gold.shop.daily_revenue", "gold.shop.orders"],
        "recipients": ["partner-bi"]
    });
    let spec: ShareSpec =
        serde_json::from_value(example).expect("deserialize the example ShareSpec");
    assert_eq!(spec.validate(), Ok(()));

    let mut bad = spec.clone();
    bad.tables = vec!["silver.trips".into()];
    assert_eq!(
        bad.validate(),
        Err("shared table `silver.trips` is not catalog.schema.table".into())
    );

    let mut bad = spec.clone();
    bad.tables = vec!["gold.shop.orders".into(), "gold.shop.orders".into()];
    assert_eq!(
        bad.validate(),
        Err("shared table `gold.shop.orders` is listed twice".into())
    );

    let mut bad = spec.clone();
    bad.recipients = vec!["partner-bi".into(), "partner-bi".into()];
    assert_eq!(
        bad.validate(),
        Err("recipient `partner-bi` is listed twice".into())
    );

    let mut bad = spec;
    bad.owner_group = "bad group!".into();
    assert_eq!(
        bad.validate(),
        Err("ownerGroup must be a valid group name".into())
    );
}

#[test]
fn recipient_validation_checks_expiry_and_ip_allow_list() {
    let example = serde_json::json!({
        "displayName": "Partner BI",
        "ownerGroup": "analytics",
        "expiresAt": "2027-01-15T00:00:00Z",
        "allowedIps": ["203.0.113.0/24"]
    });
    let spec: RecipientSpec =
        serde_json::from_value(example).expect("deserialize the example RecipientSpec");
    assert_eq!(spec.validate(), Ok(()));

    let mut bad = spec.clone();
    bad.expires_at = "2027-01-15".into();
    assert_eq!(
        bad.validate(),
        Err("expiresAt must be an RFC 3339 timestamp such as 2027-01-15T00:00:00Z".into())
    );

    let mut bad = spec.clone();
    bad.allowed_ips = vec!["203.0.113.0/33".into()];
    assert_eq!(
        bad.validate(),
        Err("allowedIps entry `203.0.113.0/33` is not an IP address or CIDR range".into())
    );

    let mut good = spec.clone();
    good.allowed_ips = vec!["2001:db8::1".into(), "2001:db8::1/64".into()];
    assert_eq!(good.validate(), Ok(()));

    let mut bad = spec;
    bad.owner_group = "bad group!".into();
    assert_eq!(
        bad.validate(),
        Err("ownerGroup must be a valid group name".into())
    );
}

#[test]
fn crd_documents_lists_every_served_kind() {
    let docs = crd_documents();
    let mut names: Vec<String> = docs
        .iter()
        .map(|crd| crd.metadata.name.clone().expect("a CRD name"))
        .collect();
    names.sort();
    assert_eq!(
        names,
        [
            "agentpods.stardelt.io",
            "catalogs.stardelt.io",
            "connections.stardelt.io",
            "deploystages.stardelt.io",
            "ingestionsources.stardelt.io",
            "lakehouses.stardelt.io",
            "modelendpoints.stardelt.io",
            "pipelines.stardelt.io",
            "platforminstances.stardelt.io",
            "recipients.stardelt.io",
            "serviceprincipals.stardelt.io",
            "shares.stardelt.io",
            "sparkclusters.stardelt.io",
            "sqlwarehouses.stardelt.io",
            "streamapps.stardelt.io",
            "volumes.stardelt.io",
        ]
    );
    for crd in &docs {
        assert_eq!(crd.spec.group, "stardelt.io");
        assert_eq!(
            crd.spec.versions.len(),
            1,
            "{}",
            crd.metadata.name.clone().unwrap()
        );
        assert_eq!(crd.spec.versions[0].name, "v1alpha1");
        assert!(
            crd.spec.names.singular.is_some(),
            "crdgen derives the schema filename from spec.names.singular"
        );
    }
}

#[test]
fn model_endpoint_status_carries_conditions() {
    let docs = crd_documents();
    let crd = docs
        .iter()
        .find(|crd| crd.metadata.name.as_deref() == Some("modelendpoints.stardelt.io"))
        .expect("the ModelEndpoint CRD is served");
    let version = crd
        .spec
        .versions
        .iter()
        .find(|version| version.name == "v1alpha1")
        .expect("ModelEndpoint serves v1alpha1");
    let schema = serde_json::to_value(
        version
            .schema
            .as_ref()
            .and_then(|schema| schema.open_api_v3_schema.clone())
            .expect("ModelEndpoint CRD carries an openAPIV3Schema"),
    )
    .expect("serialize the ModelEndpoint schema");
    let conditions = &schema["properties"]["status"]["properties"]["conditions"];
    assert_eq!(
        conditions["type"], "array",
        "status.conditions is an array in the generated document"
    );
    assert_eq!(conditions["items"]["type"], "object");
    let items = &conditions["items"]["properties"];
    assert_eq!(items["type"]["type"], "string");
    assert_eq!(items["status"]["type"], "string");
}

#[test]
fn lakehouse_defaults_are_lakekeeper_seaweedfs_starter() {
    let lh: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt" },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");
    assert_eq!(lh.spec.catalog.implementation, CatalogImpl::Lakekeeper);
    assert_eq!(lh.spec.storage.implementation, StorageImpl::Seaweedfs);
    assert_eq!(lh.spec.profile, Profile::Starter);
    assert!(lh.spec.dry_run, "new Lakehouses must plan only");
}

#[test]
fn spark_compute_is_off_by_default_and_read_from_the_spec() {
    let lh: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1", "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "data" },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");
    assert!(!lh.spec.compute.spark.enabled);
    let lh: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1", "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "data" },
        "spec": { "compute": { "spark": { "enabled": true } } }
    }))
    .expect("deserialize Lakehouse");
    assert!(lh.spec.compute.spark.enabled);
}

#[test]
fn lakehouse_parses_explicit_implementations() {
    let lh: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt" },
        "spec": {
            "catalog": { "implementation": "polaris" },
            "storage": { "implementation": "byoS3", "bucket": "s3://acme-lake" },
            "profile": "full"
        }
    }))
    .expect("deserialize Lakehouse");
    assert_eq!(lh.spec.catalog.implementation, CatalogImpl::Polaris);
    assert_eq!(lh.spec.storage.implementation, StorageImpl::ByoS3);
    assert_eq!(lh.spec.storage.bucket.as_deref(), Some("s3://acme-lake"));
    assert_eq!(lh.spec.profile, Profile::Full);
}

/// #62: a new name has no message; an old one names the word that replaces it.
#[test]
fn profile_deprecation_names_the_new_word() {
    assert_eq!(Profile::Starter.deprecated_message(), None);
    assert_eq!(Profile::Enterprise.deprecated_message(), None);
    for (profile, new_name) in [
        (Profile::Demo, "starter"),
        (Profile::Full, "enterprise"),
        (Profile::Airgap, "enterprise"),
    ] {
        let message = profile
            .deprecated_message()
            .expect("an old profile name carries a message");
        assert!(
            message.contains(new_name),
            "{profile:?} must name {new_name}: {message}"
        );
    }
}

#[test]
fn lakehouse_deletion_policy_defaults_to_retain() {
    let lh: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt" },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");
    assert_eq!(
        lh.spec.deletion_policy,
        DeletionPolicy::Retain,
        "a Lakehouse must keep its data unless deletion is opted into (D18)"
    );
}

#[test]
fn lakehouse_parses_deletion_policy_delete() {
    let lh: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt" },
        "spec": { "deletionPolicy": "Delete" }
    }))
    .expect("deserialize Lakehouse");
    assert_eq!(lh.spec.deletion_policy, DeletionPolicy::Delete);
    assert_eq!(
        serde_json::to_value(lh.spec.deletion_policy).expect("serialize policy"),
        serde_json::json!("Delete"),
        "the YAML value is PascalCase, like PV reclaim policies"
    );
}

#[test]
fn lakehouse_notebooks_public_egress_defaults_to_true_and_parses_false() {
    let open: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt" },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");
    assert!(
        open.spec.notebooks.public_egress,
        "absent means today's behaviour: open"
    );
    let closed: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt" },
        "spec": { "notebooks": { "publicEgress": false } }
    }))
    .expect("deserialize Lakehouse");
    assert!(!closed.spec.notebooks.public_egress);
}

#[test]
fn lakehouse_schema_carries_the_deletion_policy_enum() {
    let crd = Lakehouse::crd();
    let schema = serde_json::to_value(
        crd.spec.versions[0]
            .schema
            .as_ref()
            .and_then(|s| s.open_api_v3_schema.clone())
            .expect("Lakehouse CRD carries an openAPIV3Schema"),
    )
    .expect("serialize the Lakehouse schema");
    let mut values: Vec<&str> =
        schema["properties"]["spec"]["properties"]["deletionPolicy"]["enum"]
            .as_array()
            .expect("deletionPolicy is an enum in the schema")
            .iter()
            .map(|value| value.as_str().expect("enum values are strings"))
            .collect();
    values.sort_unstable();
    assert_eq!(values, ["Delete", "Retain"]);
}

#[test]
fn platform_instance_defaults_to_starter_lakehouse_only() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {}
    }))
    .expect("deserialize PlatformInstance");
    assert_eq!(pi.spec.profile, Profile::Starter);
    assert!(pi.spec.pillars.lakehouse);
    assert!(pi.spec.dry_run, "a new PlatformInstance must plan only");
}

/// The instance theme (design/themes.md T2): graphite when the field is absent, the four ids
/// of the theme library otherwise, and nothing else.
#[test]
fn platform_instance_default_theme_is_graphite_and_reads_the_four_ids() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {}
    }))
    .expect("deserialize PlatformInstance");
    assert_eq!(pi.spec.default_theme, Theme::Graphite);

    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": { "defaultTheme": "light" }
    }))
    .expect("deserialize PlatformInstance");
    assert_eq!(pi.spec.default_theme, Theme::Light);
    assert_eq!(pi.spec.default_theme.as_str(), "light");

    let refused = serde_json::from_value::<PlatformInstance>(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": { "defaultTheme": "neon" }
    }));
    assert!(refused.is_err(), "an unknown theme must be refused");
}

#[test]
fn platform_instance_namespace_defaults_to_stardelt() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {}
    }))
    .expect("deserialize PlatformInstance");
    assert_eq!(pi.spec.namespace, "stardelt");
}

#[test]
fn platform_instance_namespace_is_configurable() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": { "namespace": "lab" }
    }))
    .expect("deserialize PlatformInstance");
    assert_eq!(pi.spec.namespace, "lab");
}

#[test]
fn ingress_is_off_by_default_and_uses_the_cluster_default_class() {
    let spec: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({})).unwrap();
    assert!(!spec.ingress.enabled);
    assert_eq!(spec.ingress.class_name, None);
    assert!(!spec.ingress.tls.enabled);
    assert_eq!(spec.ingress.tls.issuer, None);
    assert_eq!(spec.ingress.tls.secret_name_template, "{host}-tls");
}

#[test]
fn ingress_settings_are_read_from_the_spec() {
    let spec: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({
        "baseDomain": "data.example.com",
        "ingress": {
            "enabled": true,
            "className": "traefik",
            "tls": { "enabled": true, "issuer": "letsencrypt", "secretNameTemplate": "tls-{host}" }
        }
    }))
    .unwrap();
    assert!(spec.ingress.enabled);
    assert_eq!(spec.ingress.class_name.as_deref(), Some("traefik"));
    assert!(spec.ingress.tls.enabled);
    assert_eq!(spec.ingress.tls.issuer.as_deref(), Some("letsencrypt"));
    assert_eq!(spec.ingress.tls.secret_name_template, "tls-{host}");
}

#[test]
fn the_ingress_controller_namespace_follows_the_class_name() {
    let mut ingress = IngressSettings {
        enabled: true,
        ..IngressSettings::default()
    };
    assert_eq!(ingress.effective_controller_namespace(), "ingress-nginx");
    ingress.class_name = Some("traefik".to_string());
    assert_eq!(ingress.effective_controller_namespace(), "traefik");
    ingress.controller_namespace = Some("kube-system".to_string());
    assert_eq!(ingress.effective_controller_namespace(), "kube-system");
}

#[test]
fn the_crd_refuses_an_ingress_without_a_domain_and_tls_without_an_issuer() {
    let crd = serde_json::to_string(&PlatformInstance::crd()).unwrap();
    assert!(crd.contains("ingress needs baseDomain (the hosts are built from it)"));
    assert!(crd.contains(
            "!has(self.ingress) || !has(self.ingress.enabled) || !self.ingress.enabled || has(self.baseDomain)"
        ));
    assert!(crd.contains(
        "ingress.tls.enabled needs ingress.tls.issuer, the name of a cert-manager ClusterIssuer"
    ));
    assert!(crd.contains(
            "!has(self.tls) || !has(self.tls.enabled) || !self.tls.enabled || (has(self.tls.issuer) && size(self.tls.issuer) > 0)"
        ));
    assert!(crd.contains("ingress.allowedCidrs: at most 64 entries"));
    assert!(crd.contains("ingress.allowedCidrs: each entry is a CIDR such as 203.0.113.0/24"));
    assert!(crd.contains("\"allowedCidrs\""));
}

/// `spec.mcp` is off by default and its CEL rule refuses "enabled without an audience".
#[test]
fn mcp_defaults_to_disabled() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {}
    }))
    .expect("deserialize PlatformInstance");
    let spec = pi.spec;
    assert!(!spec.mcp.enabled);
    assert!(spec.mcp.audience.is_none());

    let on: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "mcp": {
                "enabled": true,
                "audience": "https://data.example.com/mcp"
            }
        }
    }))
    .expect("deserialize PlatformInstance");
    assert!(on.spec.mcp.enabled);
    assert_eq!(
        on.spec.mcp.audience.as_deref(),
        Some("https://data.example.com/mcp")
    );

    let crd = serde_json::to_string(&PlatformInstance::crd()).unwrap();
    assert!(crd.contains("mcp.callsPerMinute is from 1 to 600"));
    assert!(crd.contains("\"callsPerMinute\""));
    assert!(crd.contains("mcp.writesPerHour is from 1 to 600"));
    assert!(crd.contains("\"writesPerHour\""));
    assert!(crd.contains("mcp.auditRetentionDays is from 0 to 3650 (0 keeps the rows)"));
    assert!(crd.contains("\"auditRetentionDays\""));
}

#[test]
fn external_secrets_mode_deserializes_and_crd_has_cel_rules() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "secrets": {
                "mode": "external",
                "external": {
                    "provider": {
                        "vault": {
                            "server": "https://vault.example.com",
                            "path": "secret",
                            "version": "v2",
                            "auth": { "tokenSecretRef": { "name": "vault-token", "key": "token" } }
                        }
                    }
                }
            }
        }
    }))
    .expect("deserialize PlatformInstance");
    assert!(pi.spec.secrets.external.is_some());
    // external without mode still deserializes (CEL rejects it on the server, not serde)
    let pi2: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {
            "secrets": {
                "external": {
                    "provider": { "vault": { "server": "https://vault.example.com" } }
                }
            }
        }
    }))
    .expect("deserialize PlatformInstance");
    assert!(pi2.spec.secrets.external.is_some());

    let crd = PlatformInstance::crd();
    let crd_json = serde_json::to_value(&crd).unwrap();
    let crd_str = serde_json::to_string(&crd_json).unwrap();
    assert!(crd_str.contains("secrets.mode external needs secrets.external.provider"));
    assert!(crd_str.contains("secrets.external is only allowed with secrets.mode external"));
    assert!(
        crd_str.contains("secrets.groups is only allowed with secrets.mode platform or external")
    );
}

/// `spec.secrets.groups` must carry the bounds its CEL rule is priced against.
///
/// The rule runs `matches()` over every entry. Without `maxItems` on the array and
/// `maxLength` on the items the API server estimates the rule above the CEL budget and
/// refuses the whole CRD: rolling out #275 (which added the rule) failed with
/// "estimated rule cost exceeds budget by factor of more than 100x" until both were
/// added. A server-side dry run accepted the CRD with `maxItems: 20` / `maxLength: 40`.
#[test]
fn the_secrets_groups_schema_is_bounded() {
    let crd = serde_json::to_value(PlatformInstance::crd()).expect("serialize CRD");
    let groups = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
        ["secrets"]["properties"]["groups"];
    assert_eq!(groups["maxItems"], 20, "groups schema: {groups}");
    assert_eq!(groups["items"]["maxLength"], 40, "groups schema: {groups}");
}

/// `spec.ingress.allowedCidrs` must carry the bounds its CEL rule is priced against.
///
/// The rule runs `matches()` over every entry (`stardelt-platform#427`). Without
/// `maxItems` on the array and `maxLength` on the items the API server estimates the
/// rule above the CEL budget and refuses the whole CRD — rolling out operator#533
/// failed with "estimated rule cost exceeds budget by factor of more than 100x" until
/// both were added (operator#536). A server-side dry run on the dev node accepted the
/// CRD with `maxItems: 64` / `maxLength: 64`.
#[test]
fn the_ingress_allowed_cidrs_schema_is_bounded() {
    let crd = serde_json::to_value(PlatformInstance::crd()).expect("serialize CRD");
    let cidrs = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
        ["ingress"]["properties"]["allowedCidrs"];
    assert_eq!(cidrs["maxItems"], 64, "allowedCidrs schema: {cidrs}");
    assert_eq!(
        cidrs["items"]["maxLength"], 64,
        "allowedCidrs schema: {cidrs}"
    );
}

#[test]
fn the_ingress_mode_defaults_to_ingress() {
    let spec: PlatformInstanceSpec =
        serde_json::from_value(serde_json::json!({ "namespace": "stardelt" }))
            .expect("a PlatformInstanceSpec");
    assert_eq!(spec.ingress.mode, IngressMode::Ingress);
    assert!(spec.ingress.gateway.is_none());
}

#[test]
fn gateway_mode_and_its_gateway_round_trip() {
    let spec: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({
        "namespace": "stardelt",
        "ingress": { "enabled": true, "mode": "gateway", "gateway": { "name": "platform" } }
    }))
    .expect("a PlatformInstanceSpec");
    assert_eq!(spec.ingress.mode, IngressMode::Gateway);
    assert_eq!(
        spec.ingress.gateway,
        Some(GatewayRef {
            name: "platform".to_string(),
            namespace: None,
        })
    );
    let rendered = serde_json::to_value(&spec.ingress).expect("serialize");
    assert_eq!(rendered["mode"], "gateway");
    assert_eq!(
        rendered["gateway"],
        serde_json::json!({ "name": "platform" })
    );

    let with_namespace: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({
        "namespace": "stardelt",
        "ingress": { "mode": "gateway",
            "gateway": { "name": "edge", "namespace": "gateway-system" } }
    }))
    .expect("a PlatformInstanceSpec");
    assert_eq!(
        with_namespace.ingress.gateway,
        Some(GatewayRef {
            name: "edge".to_string(),
            namespace: Some("gateway-system".to_string()),
        })
    );
}

#[test]
fn the_pipelines_pillar_is_off_by_default_and_read_from_the_spec() {
    let default: PlatformInstanceSpec = serde_json::from_value(serde_json::json!({})).unwrap();
    assert!(!default.pillars.pipelines);
    assert!(
        default.pillars.lakehouse,
        "the other defaults are unchanged"
    );
    assert!(!default.pillars.notebooks);
    let on: PlatformInstanceSpec =
        serde_json::from_value(serde_json::json!({ "pillars": { "pipelines": true } })).unwrap();
    assert!(on.pillars.pipelines);
    assert!(
        on.pillars.lakehouse,
        "naming one pillar keeps the lakehouse on"
    );
}

#[test]
fn crd_manifest_generation_succeeds() {
    // kube can render a CRD manifest from the type; the schema must be valid.
    let crd = Lakehouse::crd();
    assert_eq!(crd.spec.names.kind, "Lakehouse");
    assert_eq!(crd.spec.group, "stardelt.io");
}

#[test]
fn ingestion_source_defaults_to_saas_with_empty_source() {
    let src: IngestionSource = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "IngestionSource",
        "metadata": { "name": "events", "namespace": "stardelt" },
        "spec": { "target": "warehouse.raw.events" }
    }))
    .expect("deserialize IngestionSource");
    assert_eq!(src.spec.domain, IngestionDomain::Saas);
    assert_eq!(src.spec.target, "warehouse.raw.events");
    assert_eq!(src.spec.schedule, None);
    assert!(src.spec.source.is_empty());
    assert_eq!(src.metadata.namespace.as_deref(), Some("stardelt"));
}

#[test]
fn ingestion_source_explicit_cdc_spec_round_trips() {
    let spec = serde_json::json!({
        "domain": "cdc",
        "target": "warehouse.raw.customers",
        "schedule": "*/5 * * * *",
        "source": { "connector": "postgres", "table": "public.customers" }
    });
    let parsed: IngestionSourceSpec =
        serde_json::from_value(spec.clone()).expect("deserialize IngestionSourceSpec");
    assert_eq!(parsed.domain, IngestionDomain::Cdc);
    assert_eq!(parsed.schedule.as_deref(), Some("*/5 * * * *"));
    assert_eq!(
        parsed.source.get("connector").map(String::as_str),
        Some("postgres")
    );
    assert_eq!(serde_json::to_value(&parsed).expect("serialize"), spec);
}

#[test]
fn ingestion_source_spec_round_trips_unchanged() {
    // The admission rule and the doc change are schema-only: the wire format is unchanged.
    let spec = serde_json::json!({
        "domain": "enterprise",
        "target": "warehouse.raw.orders",
        "schedule": "0 * * * *",
        "source": { "connector": "rest", "endpoint": "/orders" }
    });
    let parsed: IngestionSourceSpec =
        serde_json::from_value(spec.clone()).expect("deserialize IngestionSourceSpec");
    assert_eq!(serde_json::to_value(&parsed).expect("serialize"), spec);
}

#[test]
fn ingestion_source_rejects_unknown_domain() {
    let err = serde_json::from_value::<IngestionSourceSpec>(serde_json::json!({
        "domain": "webhook",
        "target": "warehouse.raw.events"
    }));
    assert!(err.is_err(), "unknown domains must not silently default");
}

fn task(name: &str, kind: TaskKind, depends_on: &[&str]) -> PipelineTask {
    PipelineTask {
        name: name.into(),
        kind,
        depends_on: depends_on.iter().map(|d| d.to_string()).collect(),
        sql: (kind == TaskKind::Sql).then(|| "SELECT 1".to_string()),
        warehouse: None,
        connection: None,
        config: BTreeMap::new(),
        writes: Vec::new(),
        checks: Vec::new(),
        project: None,
        files: BTreeMap::new(),
        refresh: None,
        full_refresh: Vec::new(),
        agent: None,
        ingest_files: None,
    }
}

fn spec_of(tasks: Vec<PipelineTask>) -> PipelineSpec {
    PipelineSpec {
        tasks,
        schedule: None,
        triggers: Vec::new(),
        run_as: None,
        owner_group: None,
        description: None,
        viewers: Vec::new(),
        params: BTreeMap::new(),
        retries: None,
        timeout: None,
        concurrency: PipelineConcurrency::default(),
        engine: PipelineEngine::default(),
        publish: PipelinePublish::Direct,
        notify: None,
    }
}

#[test]
fn pipeline_defaults_to_airflow_unless_stated() {
    let p: Pipeline = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Pipeline",
            "metadata": { "name": "daily", "namespace": "stardelt" },
            "spec": {
                "tasks": [
                    { "name": "load", "kind": "sql", "sql": "SELECT 1" },
                    { "name": "assert", "kind": "quality", "dependsOn": ["load"], "config": { "gate": "warn" } }
                ]
            }
        }))
        .expect("deserialize Pipeline");
    assert_eq!(p.spec.engine, PipelineEngine::Airflow);
    assert_eq!(p.spec.schedule, None);
    assert_eq!(p.spec.concurrency, PipelineConcurrency::Forbid);
    assert_eq!(p.spec.tasks.len(), 2);
    assert_eq!(p.spec.tasks[0].kind, TaskKind::Sql);
    assert!(p.spec.tasks[0].config.is_empty() && p.spec.tasks[0].depends_on.is_empty());
    assert_eq!(p.spec.tasks[1].kind, TaskKind::Quality);
    assert_eq!(p.spec.tasks[1].depends_on, ["load"]);
    assert_eq!(
        p.spec.tasks[1].config.get("gate").map(String::as_str),
        Some("warn")
    );
    assert_eq!(p.spec.validate(), Ok(()));
}

#[test]
fn pipeline_full_spec_round_trips() {
    let spec = serde_json::json!({
        "tasks": [
            { "name": "load", "kind": "sql", "sql": "INSERT INTO t SELECT 1", "warehouse": "default" },
            { "name": "build", "kind": "dbt", "dependsOn": ["load"], "config": { "selector": "tag:nightly" } }
        ],
        "schedule": { "cron": "0 3 * * *", "timezone": "Europe/Berlin" },
        "description": "Loads the shop's bronze layer",
        "runAs": "pipeline-analytics",
        "params": { "days": "1" },
        "retries": { "attempts": 2, "backoff": "5m" },
        "timeout": "2h",
        "concurrency": "Replace",
        "engine": "spark",
        "publish": "direct"
    });
    let parsed: PipelineSpec =
        serde_json::from_value(spec.clone()).expect("deserialize PipelineSpec");
    assert_eq!(parsed.engine, PipelineEngine::Spark);
    assert_eq!(parsed.concurrency, PipelineConcurrency::Replace);
    assert_eq!(parsed.run_as.as_deref(), Some("pipeline-analytics"));
    assert_eq!(
        parsed.description.as_deref(),
        Some("Loads the shop's bronze layer")
    );
    assert_eq!(parsed.tasks[1].kind, TaskKind::Dbt);
    assert_eq!(serde_json::to_value(&parsed).expect("serialize"), spec);
}

/// `spec.description` is a sentence a person reads on the Pipelines page (#327): optional, at
/// most 200 characters, and absent from a spec that does not set it.
#[test]
fn pipeline_description_is_optional_and_bounded() {
    let schema = pipeline_spec_schema();
    let description = &schema["properties"]["description"];
    assert_eq!(
        description["type"], "string",
        "description schema: {description}"
    );
    assert_eq!(
        description["maxLength"], 200,
        "a 201-character description is refused"
    );
    assert_eq!(
        schema["required"],
        serde_json::json!(["tasks"]),
        "a description is optional"
    );

    let without = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    assert!(
        !serde_json::to_value(&without)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("description"),
        "a pipeline without a description leaves the key out"
    );
    let mut with = without;
    with.description = Some("Loads the shop's bronze layer".into());
    assert_eq!(
        serde_json::to_value(&with).unwrap()["description"],
        serde_json::json!("Loads the shop's bronze layer")
    );
}

#[test]
fn pipeline_owner_group_is_optional() {
    let p: Pipeline = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": { "name": "daily", "namespace": "stardelt" },
        "spec": { "tasks": [ { "name": "load", "kind": "sql", "sql": "SELECT 1" } ] }
    }))
    .expect("deserialize Pipeline");
    assert_eq!(p.spec.owner_group, None);
    assert_eq!(p.spec.validate(), Ok(()));
}

#[test]
fn pipeline_triggers_are_optional_and_checked() {
    let mut spec = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    spec.triggers = vec![PipelineTrigger {
        tables_updated: vec!["mobility.bronze.trips".to_string()],
        mode: PipelineTriggerMode::Any,
    }];
    assert_eq!(spec.validate(), Ok(()));

    let mut both = spec.clone();
    both.schedule = Some(PipelineSchedule {
        cron: "0 3 * * *".to_string(),
        timezone: None,
    });
    assert_eq!(
        both.validate().unwrap_err(),
        "a pipeline has spec.schedule or spec.triggers, not both"
    );

    let mut two = spec.clone();
    two.triggers.push(spec.triggers[0].clone());
    assert_eq!(
        two.validate().unwrap_err(),
        "a pipeline has one trigger today"
    );

    let mut bad = spec.clone();
    bad.triggers[0].tables_updated = vec!["mobility.bronze".to_string()];
    assert_eq!(
        bad.validate().unwrap_err(),
        "trigger table `mobility.bronze` is not catalog.schema.table"
    );

    let mut own = spec_of(vec![task("load", TaskKind::SparkPipeline, &[])]);
    own.tasks[0].project = Some("graphs/shop".into());
    own.tasks[0].writes = vec!["mobility.silver.trips".to_string()];
    own.triggers = vec![PipelineTrigger {
        tables_updated: vec!["mobility.silver.trips".to_string()],
        mode: PipelineTriggerMode::All,
    }];
    assert_eq!(
        own.validate().unwrap_err(),
        "trigger table `mobility.silver.trips` is written by this pipeline: a pipeline cannot be triggered by its own output"
    );

    let yaml = serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": { "name": "daily", "namespace": "stardelt" },
        "spec": {
            "tasks": [{ "name": "load", "kind": "sql", "sql": "SELECT 1" }],
            "triggers": [{ "tablesUpdated": ["mobility.bronze.trips"], "mode": "any" }]
        }
    });
    let p: Pipeline = serde_json::from_value(yaml).expect("deserialize a trigger");
    assert_eq!(p.spec.triggers[0].mode, PipelineTriggerMode::Any);
}

#[test]
fn pipeline_owner_group_must_be_a_group_name() {
    let mut spec = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    for bad in ["bad group!", "", &"a".repeat(65)] {
        spec.owner_group = Some(bad.to_string());
        assert_eq!(
            spec.validate().unwrap_err(),
            "ownerGroup must be a valid group name",
            "{bad:?}"
        );
    }
    for good in ["analytics", "data-eng.eu"] {
        spec.owner_group = Some(good.to_string());
        assert_eq!(spec.validate(), Ok(()), "{good}");
    }
}

fn pipeline_spec_schema() -> serde_json::Value {
    let yaml = serde_yaml::to_string(&Pipeline::crd()).unwrap();
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"].clone()
}

#[test]
fn pipeline_viewers_are_optional_group_names() {
    let schema = pipeline_spec_schema();
    let viewers = &schema["properties"]["viewers"];
    assert_eq!(viewers["type"], "array");
    assert_eq!(viewers["maxItems"], 16);
    assert_eq!(viewers["items"]["type"], "string");
    assert_eq!(viewers["items"]["maxLength"], 64);
    assert_eq!(
        viewers["items"]["pattern"], schema["properties"]["ownerGroup"]["pattern"],
        "a viewer is a group name, exactly as the owner group is"
    );

    let empty = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    assert!(
        !serde_json::to_value(&empty)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("viewers"),
        "an empty viewers list is left out of the spec"
    );
    let mut two = empty;
    two.viewers = vec!["analytics".into(), "visitors".into()];
    assert_eq!(
        serde_json::to_value(&two).unwrap()["viewers"],
        serde_json::json!(["analytics", "visitors"])
    );
}

#[test]
fn pipeline_notify_is_optional_and_bounded() {
    let schema = pipeline_spec_schema();
    let notify = &schema["properties"]["notify"];
    assert_eq!(notify["nullable"], true, "notify is optional");
    for list in ["onFailure", "onSuccess", "onRecovered"] {
        assert_eq!(notify["properties"][list]["type"], "array", "{list}");
        assert_eq!(notify["properties"][list]["maxItems"], 5, "{list}");
        assert_eq!(
            notify["properties"][list]["items"]["maxLength"], 64,
            "{list}"
        );
    }
    let empty = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    assert!(
        !serde_json::to_value(&empty)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("notify"),
        "a pipeline without notify leaves it out of the spec"
    );
}

#[test]
fn pipeline_notify_needs_an_owner_group() {
    let mut spec = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    spec.notify = Some(PipelineNotify {
        on_failure: vec!["on call".into()],
        ..PipelineNotify::default()
    });
    assert_eq!(
        spec.validate().unwrap_err(),
        "notify needs an ownerGroup: only a pipeline's owner group can name destinations"
    );
    spec.owner_group = Some("analytics".into());
    assert_eq!(spec.validate(), Ok(()));
}

#[test]
fn pipeline_notify_refuses_bad_names() {
    let mut spec = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    spec.owner_group = Some("analytics".into());

    spec.notify = Some(PipelineNotify {
        on_success: vec![
            "a".into(),
            "b".into(),
            "c".into(),
            "d".into(),
            "e".into(),
            "f".into(),
        ],
        ..PipelineNotify::default()
    });
    assert_eq!(
        spec.validate().unwrap_err(),
        "notify.onSuccess names at most 5 destinations"
    );

    spec.notify = Some(PipelineNotify {
        on_failure: vec!["  ".into()],
        ..PipelineNotify::default()
    });
    assert_eq!(
        spec.validate().unwrap_err(),
        "notify.onFailure holds `  `, which is not a destination name (1 to 64 characters)"
    );

    spec.notify = Some(PipelineNotify {
        on_recovered: vec!["pager".into(), "pager".into()],
        ..PipelineNotify::default()
    });
    assert_eq!(
        spec.validate().unwrap_err(),
        "notify.onRecovered names `pager` twice"
    );

    spec.notify = Some(PipelineNotify {
        on_failure: vec!["on call".into(), "pager".into()],
        on_success: vec![],
        on_recovered: vec![],
    });
    assert_eq!(
        spec.validate(),
        Ok(()),
        "a space is a legal destination name"
    );
}

#[test]
fn a_valid_wap_pipeline_passes_validation() {
    let mut spec = spec_of(vec![
        task("load", TaskKind::SparkPipeline, &[]),
        task("assert", TaskKind::Quality, &["load"]),
    ]);
    spec.tasks[0].project = Some("graphs/shop".into());
    spec.tasks[0].writes = vec!["mobility.silver.trips".to_string()];
    spec.tasks[1].checks = vec![QualityCheck {
        name: "no_null_ids".to_string(),
        sql: "SELECT id FROM ${table} WHERE id IS NULL".to_string(),
        severity: QualitySeverity::Error,
    }];
    spec.publish = PipelinePublish::Wap;
    assert!(spec.validate().is_ok());
}

#[test]
fn a_spark_pipeline_task_round_trips() {
    let p: Pipeline = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Pipeline",
            "metadata": { "name": "shop", "namespace": "stardelt" },
            "spec": {
                "tasks": [
                    { "name": "build", "kind": "spark-pipeline", "project": "pipelines/shop", "refresh": "full" }
                ]
            }
        }))
        .expect("deserialize Pipeline");
    let task = &p.spec.tasks[0];
    assert_eq!(task.kind, TaskKind::SparkPipeline);
    assert_eq!(task.project.as_deref(), Some("pipelines/shop"));
    assert_eq!(task.refresh, Some(PipelineRefresh::Full));
    assert_eq!(p.spec.validate(), Ok(()));
}

#[test]
fn spark_pipeline_needs_a_project() {
    let p: Pipeline = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": { "name": "shop", "namespace": "stardelt" },
        "spec": {
            "tasks": [
                { "name": "build", "kind": "spark-pipeline" }
            ]
        }
    }))
    .expect("deserialize Pipeline");
    assert_eq!(
        p.spec.validate().unwrap_err(),
        "spark-pipeline task `build` needs project (the bundle directory with spark-pipeline.yml)"
    );
}

#[test]
fn only_a_spark_pipeline_task_names_a_project() {
    let mut spec = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    spec.tasks[0].project = Some("pipelines/shop".to_string());
    assert_eq!(
        spec.validate().unwrap_err(),
        "task `load` is not a spark-pipeline task: only a spark-pipeline task names a project"
    );
}

#[test]
fn spark_pipeline_kind_serialises_with_a_dash() {
    assert_eq!(
        serde_json::to_value(TaskKind::SparkPipeline).expect("serialize"),
        serde_json::json!("spark-pipeline")
    );
}

#[test]
fn wap_needs_a_quality_task_with_a_check() {
    let mut spec = spec_of(vec![task("load", TaskKind::SparkPipeline, &[])]);
    spec.tasks[0].project = Some("graphs/shop".into());
    spec.tasks[0].writes = vec!["mobility.silver.trips".to_string()];
    spec.publish = PipelinePublish::Wap;
    assert_eq!(
        spec.validate().unwrap_err(),
        "publish: wap needs a quality task with at least one check"
    );
}

#[test]
fn proposal_is_held_to_the_wap_rules() {
    let mut spec = spec_of(vec![task("load", TaskKind::SparkPipeline, &[])]);
    spec.tasks[0].project = Some("graphs/shop".into());
    spec.tasks[0].writes = vec!["mobility.silver.trips".to_string()];
    spec.publish = PipelinePublish::Proposal;
    assert_eq!(
        spec.validate().unwrap_err(),
        "publish: wap needs a quality task with at least one check"
    );
    assert_eq!(
        serde_json::to_value(PipelinePublish::Proposal).expect("serialize"),
        serde_json::json!("proposal")
    );
}

#[test]
fn wap_needs_a_notebook_or_spark_writer_even_when_a_sql_task_writes() {
    let mut spec = spec_of(vec![
        task("load", TaskKind::Sql, &[]),
        task("check", TaskKind::Quality, &["load"]),
    ]);
    spec.tasks[0].writes = vec!["mobility.silver.trips".to_string()];
    spec.tasks[1].checks = vec![QualityCheck {
        name: "c".into(),
        sql: "SELECT 1".into(),
        severity: QualitySeverity::Warn,
    }];
    spec.publish = PipelinePublish::Wap;
    assert_eq!(
        spec.validate().unwrap_err(),
        "publish: wap needs a task that writes at least one table"
    );
}

#[test]
fn a_sql_task_cannot_write_under_wap() {
    let mut writer = notebook_task("x.ipynb", "v1");
    writer.writes = vec!["mobility.other.people".to_string()];
    let mut load = task("load", TaskKind::Sql, &[]);
    load.writes = vec!["mobility.silver.trips".to_string()];
    let mut check = task("check", TaskKind::Quality, &["load"]);
    check.checks = vec![QualityCheck {
        name: "c".into(),
        sql: "SELECT 1".into(),
        severity: QualitySeverity::Warn,
    }];
    let mut spec = spec_of(vec![writer, load, check]);
    spec.publish = PipelinePublish::Wap;
    assert_eq!(
        spec.validate().unwrap_err(),
        "publish: wap moves main from the audit branch, so a sql task cannot declare writes: \
             only a notebook or spark-pipeline task writes under wap"
    );
}

#[test]
fn only_a_spark_or_notebook_task_declares_writes_and_only_a_quality_task_checks() {
    let mut spec = spec_of(vec![task("nb", TaskKind::Notebook, &[])]);
    spec.tasks[0]
        .config
        .insert("notebook".into(), "x.ipynb".into());
    spec.tasks[0]
        .config
        .insert("objectVersion".into(), "v1".into());
    spec.tasks[0].writes = vec!["mobility.silver.trips".to_string()];
    assert!(spec.validate().is_ok(), "a notebook task declares writes");

    let mut spec = spec_of(vec![task("load", TaskKind::SparkPipeline, &[])]);
    spec.tasks[0].project = Some("graphs/shop".into());
    spec.tasks[0].writes = vec!["mobility.silver.trips".to_string()];
    assert!(
        spec.validate().is_ok(),
        "a spark-pipeline task declares writes"
    );

    let mut spec = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    spec.tasks[0].writes = vec!["mobility.silver.trips".to_string()];
    assert!(
        spec.validate().is_ok(),
        "a sql task declares the table it writes"
    );

    let mut spec = spec_of(vec![task("load", TaskKind::Sql, &[])]);
    spec.tasks[0].checks = vec![QualityCheck {
        name: "c".into(),
        sql: "SELECT 1".into(),
        severity: QualitySeverity::Warn,
    }];
    assert!(spec.validate().is_err(), "a sql task cannot declare checks");
}

#[test]
fn a_write_must_be_catalog_schema_table() {
    let mut spec = spec_of(vec![task("load", TaskKind::SparkPipeline, &[])]);
    spec.tasks[0].project = Some("graphs/shop".into());
    spec.tasks[0].writes = vec!["silver.trips".to_string()];
    assert_eq!(
        spec.validate().unwrap_err(),
        "task `load` writes `silver.trips`, which is not catalog.schema.table"
    );
}

#[test]
fn publish_defaults_to_direct_and_round_trips() {
    let p: Pipeline = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Pipeline",
        "metadata": { "name": "daily", "namespace": "stardelt" },
        "spec": { "tasks": [ { "name": "load", "kind": "sql", "sql": "SELECT 1" } ] }
    }))
    .expect("a pipeline without publish still parses");
    assert_eq!(p.spec.publish, PipelinePublish::Direct);
    let value = serde_json::to_value(&p.spec).expect("serializes");
    assert_eq!(value["publish"], "direct");
}

fn notebook_task(file: &str, version: &str) -> PipelineTask {
    let mut t = task("report", TaskKind::Notebook, &[]);
    t.config.insert("notebook".into(), file.into());
    t.config.insert("objectVersion".into(), version.into());
    t
}

const NOTEBOOK_NEEDS: &str = "a notebook task needs config.notebook (a .ipynb file name) and config.objectVersion (the published version)";

fn python_task(file: &str, version: &str) -> PipelineTask {
    let mut t = task("enrich", TaskKind::Python, &[]);
    t.config.insert("file".into(), file.into());
    t.config.insert("objectVersion".into(), version.into());
    t
}

const PYTHON_NEEDS: &str = "a python task needs config.file (a .py file name) and config.objectVersion (the published version)";

#[test]
fn notebook_task_needs_file_and_version() {
    let missing = task("report", TaskKind::Notebook, &[]);
    assert_eq!(
        spec_of(vec![missing]).validate().unwrap_err(),
        NOTEBOOK_NEEDS
    );

    let mut no_version = notebook_task("daily report.ipynb", "v1");
    no_version.config.remove("objectVersion");
    assert_eq!(
        spec_of(vec![no_version]).validate().unwrap_err(),
        NOTEBOOK_NEEDS
    );

    let mut no_file = notebook_task("daily report.ipynb", "v1");
    no_file.config.remove("notebook");
    assert_eq!(
        spec_of(vec![no_file]).validate().unwrap_err(),
        NOTEBOOK_NEEDS
    );

    assert_eq!(
        spec_of(vec![notebook_task("daily report.ipynb", "v1")]).validate(),
        Ok(())
    );
}

#[test]
fn notebook_file_must_be_ipynb() {
    for bad in [
        "report.py",
        "report.ipynb ",
        "/report.ipynb",
        ".ipynb",
        "réport.ipynb",
        &format!("{}.ipynb", "a".repeat(129)),
    ] {
        let spec = spec_of(vec![notebook_task(bad, "v1")]);
        assert_eq!(spec.validate().unwrap_err(), NOTEBOOK_NEEDS, "{bad:?}");
    }
    for good in [
        "report.ipynb",
        "daily report.ipynb",
        "team.report-2_final.ipynb",
        &format!("{}.ipynb", "a".repeat(128)),
    ] {
        assert_eq!(
            spec_of(vec![notebook_task(good, "v1")]).validate(),
            Ok(()),
            "{good:?}"
        );
    }
}

#[test]
fn notebook_object_version_must_be_pinned() {
    for bad in ["", " ", "v1 2", "v1\n2", &format!("v{}", "a".repeat(128))] {
        let spec = spec_of(vec![notebook_task("report.ipynb", bad)]);
        assert_eq!(spec.validate().unwrap_err(), NOTEBOOK_NEEDS, "{bad:?}");
    }
    let longest = format!("v{}", "a".repeat(127));
    assert_eq!(longest.chars().count(), 128);
    assert_eq!(
        spec_of(vec![notebook_task("report.ipynb", &longest)]).validate(),
        Ok(())
    );
}

#[test]
fn notebook_refuses_unknown_config_keys() {
    let mut t = notebook_task("report.ipynb", "v1");
    t.config
        .insert("repo".into(), "github.com/example/reports".into());
    let err = spec_of(vec![t]).validate().unwrap_err();
    assert!(
        err.contains("notebook tasks accept only notebook, objectVersion and params"),
        "{err}"
    );
}

#[test]
fn notebook_params_must_be_a_string_object() {
    fn with_params(params: &str) -> Result<(), String> {
        let mut t = notebook_task("report.ipynb", "v1");
        t.config.insert("params".into(), params.into());
        spec_of(vec![t]).validate()
    }

    assert_eq!(with_params("{}"), Ok(()));
    assert_eq!(with_params(r#"{"days": "1", "region": "eu"}"#), Ok(()));
    for bad in [
        "1",
        "[]",
        "not json",
        r#"{"days": 1}"#,
        r#"{"days": null}"#,
        r#"{"nested": {"a": "b"}}"#,
    ] {
        let err = with_params(bad).unwrap_err();
        assert!(
            err.contains("notebook params must be a JSON object string"),
            "{bad:?}: {err}"
        );
    }

    let params = |n: usize| -> String {
        let map: BTreeMap<String, String> =
            (0..n).map(|i| (format!("p{i}"), "x".to_string())).collect();
        serde_json::to_string(&map).expect("serialize params")
    };
    assert_eq!(with_params(&params(32)), Ok(()));
    assert!(
        with_params(&params(33))
            .unwrap_err()
            .contains("at most 32 keys")
    );
}

#[test]
fn a_task_can_name_a_connection() {
    let mut notebook = notebook_task("report.ipynb", "v1");
    notebook.connection = Some("crm-db".into());
    assert_eq!(spec_of(vec![notebook]).validate(), Ok(()));

    let mut sql = task("load", TaskKind::Sql, &[]);
    sql.connection = Some("crm-db".into());
    assert!(
        spec_of(vec![sql])
            .validate()
            .unwrap_err()
            .contains("is a sql task")
    );
}

#[test]
fn a_connection_name_must_be_a_connection_name() {
    let too_long = "a".repeat(41);
    for bad in ["", "-crm", "crm-", "crm_db", "Crm-db", too_long.as_str()] {
        let mut t = notebook_task("report.ipynb", "v1");
        t.connection = Some(bad.into());
        assert!(
            spec_of(vec![t])
                .validate()
                .unwrap_err()
                .contains("is not a connection name"),
            "{bad:?}"
        );
    }
    let mut good = notebook_task("report.ipynb", "v1");
    good.connection = Some("crm-db".into());
    assert_eq!(spec_of(vec![good]).validate(), Ok(()));
}

#[test]
fn a_python_task_needs_file_and_version() {
    let missing = task("enrich", TaskKind::Python, &[]);
    assert_eq!(spec_of(vec![missing]).validate().unwrap_err(), PYTHON_NEEDS);

    let mut no_version = python_task("enrich.py", "v1");
    no_version.config.remove("objectVersion");
    assert_eq!(
        spec_of(vec![no_version]).validate().unwrap_err(),
        PYTHON_NEEDS
    );

    for bad in ["enrich.ipynb", "enrich", ".py", "/enrich.py"] {
        assert_eq!(
            spec_of(vec![python_task(bad, "v1")])
                .validate()
                .unwrap_err(),
            PYTHON_NEEDS,
            "{bad:?}"
        );
    }
}

#[test]
fn a_python_task_with_file_version_and_params_validates() {
    let mut t = python_task("enrich.py", "v1");
    t.config.insert("params".into(), r#"{"days": "7"}"#.into());
    assert_eq!(spec_of(vec![t]).validate(), Ok(()));
}

#[test]
fn a_python_task_refuses_other_config_keys() {
    let mut t = python_task("enrich.py", "v1");
    t.config.insert("notebook".into(), "enrich.ipynb".into());
    assert_eq!(
        spec_of(vec![t]).validate().unwrap_err(),
        "python tasks accept only file, objectVersion and params"
    );
}

#[test]
fn python_params_are_bounded_by_the_cel_limit() {
    let with_params = |params: &str| {
        let mut t = python_task("enrich.py", "v1");
        t.config.insert("params".into(), params.into());
        spec_of(vec![t]).validate()
    };
    assert_eq!(with_params(&"é".repeat(4096)), Ok(()));
    assert_eq!(
        with_params(&"é".repeat(4097)).unwrap_err(),
        "python params must be a JSON object string of at most 4096 characters"
    );
}

fn agent_task() -> PipelineTask {
    let mut t = task("diagnose", TaskKind::Agent, &[]);
    t.agent = Some(PipelineAgent {
        goal: "When a run of shop-nightly fails, find the cause and propose a fix.".into(),
        image: "default".into(),
        model: "default".into(),
        tools: vec![
            AgentTool::Catalog,
            AgentTool::SqlRead,
            AgentTool::SqlExplain,
            AgentTool::PipelineLogs,
            AgentTool::Propose,
        ],
        budget: PipelineAgentBudget {
            max_model_tokens: 200_000,
            max_tool_calls: 60,
            max_minutes: 20,
        },
    });
    t
}

#[test]
fn an_agent_task_validates_and_round_trips() {
    let yaml = r#"
apiVersion: stardelt.io/v1alpha1
kind: Pipeline
metadata:
  name: shop-nightly
spec:
  tasks:
    - name: diagnose
      kind: agent
      agent:
        goal: "When a run of shop-nightly fails, find the cause and propose a fix."
        image: default
        model: default
        tools: [catalog, sql_read, sql_explain, pipeline_logs, propose]
        budget:
          maxModelTokens: 200000
          maxToolCalls: 60
          maxMinutes: 20
"#;
    let pipeline: Pipeline = serde_yaml::from_str(yaml).expect("parse the agent pipeline");
    assert_eq!(pipeline.spec.validate(), Ok(()));
    let task = &pipeline.spec.tasks[0];
    let agent = task.agent.as_ref().expect("an agent block");
    assert_eq!(agent.tools.len(), 5);
    assert_eq!(agent.budget.max_model_tokens, 200_000);
    let serialized = serde_json::to_value(&pipeline).expect("serializes");
    let back: Pipeline = serde_json::from_value(serialized.clone()).expect("reads back");
    assert_eq!(serde_json::to_value(&back).unwrap(), serialized);
    assert_eq!(serde_json::to_value(TaskKind::Agent).unwrap(), "agent");
}

#[test]
fn a_delta_snapshot_task_validates_and_round_trips() {
    let yaml = r#"
apiVersion: stardelt.io/v1alpha1
kind: Pipeline
metadata:
  name: events-snapshot
spec:
  tasks:
    - name: snapshot
      kind: delta-snapshot
      config:
        source: "s3://lake/delta/events"
        target: "warehouse.gold.events"
        targetLocation: "s3://lake/iceberg/events"
"#;
    let pipeline: Pipeline = serde_yaml::from_str(yaml).expect("parse the delta-snapshot pipeline");
    assert_eq!(pipeline.spec.validate(), Ok(()));
    let serialized = serde_json::to_value(&pipeline).expect("serializes");
    assert_eq!(serialized["spec"]["tasks"][0]["kind"], "delta-snapshot");
    assert_eq!(
        serde_json::to_value(TaskKind::DeltaSnapshot).unwrap(),
        "delta-snapshot"
    );
    let refused = |changed: &str| {
        let parsed: Pipeline = serde_yaml::from_str(
            &yaml.replace("        source: \"s3://lake/delta/events\"\n", changed),
        )
        .expect("parse the changed pipeline");
        parsed.spec.validate().unwrap_err()
    };
    // A missing key names the needed config.
    let missing = yaml.replace("        targetLocation: \"s3://lake/iceberg/events\"\n", "");
    let parsed: Pipeline = serde_yaml::from_str(&missing).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "a delta-snapshot task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)"
    );
    // An extra key names the only accepted keys.
    let extra = yaml.replace(
        "        targetLocation: \"s3://lake/iceberg/events\"",
        "        targetLocation: \"s3://lake/iceberg/events\"\n        extra: \"x\"",
    );
    let parsed: Pipeline = serde_yaml::from_str(&extra).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "a delta-snapshot task accepts only config.source, config.target and config.targetLocation"
    );
    // A hostile source scheme is refused.
    assert_eq!(
        refused("        source: \"http://169.254.169.254/x\"\n"),
        "delta-snapshot config.source and config.targetLocation must be s3://<bucket>/<prefix> locations"
    );
    // A target that is not three parts is refused.
    let bad_target = yaml.replace("warehouse.gold.events", "gold.events");
    let parsed: Pipeline = serde_yaml::from_str(&bad_target).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "delta-snapshot config.target must be <catalog>.<namespace>.<table>"
    );
    // A targetLocation equal to the source, inside it or above it is refused.
    for target_location in [
        "s3://lake/delta/events",
        "s3://lake/delta/events/iceberg",
        "s3://lake/delta",
    ] {
        let shared = yaml.replace(
            "targetLocation: \"s3://lake/iceberg/events\"",
            &format!("targetLocation: \"{target_location}\""),
        );
        let parsed: Pipeline = serde_yaml::from_str(&shared).expect("parse");
        assert_eq!(
            parsed.spec.validate().unwrap_err(),
            "delta-snapshot config.targetLocation must be a separate empty location, not the source, inside it or above it"
        );
    }
}

#[test]
fn a_delta_copy_task_validates_and_round_trips() {
    let yaml = r#"
apiVersion: stardelt.io/v1alpha1
kind: Pipeline
metadata:
  name: events-copy
spec:
  tasks:
    - name: copy
      kind: delta-copy
      config:
        source: "s3://lake/delta/events"
        target: "warehouse.gold.events_copy"
        targetLocation: "s3://lake/iceberg/events_copy"
"#;
    let pipeline: Pipeline = serde_yaml::from_str(yaml).expect("parse the delta-copy pipeline");
    assert_eq!(pipeline.spec.validate(), Ok(()));
    let serialized = serde_json::to_value(&pipeline).expect("serializes");
    assert_eq!(serialized["spec"]["tasks"][0]["kind"], "delta-copy");
    assert_eq!(
        serde_json::to_value(TaskKind::DeltaCopy).unwrap(),
        "delta-copy"
    );
    let refused = |changed: &str| {
        let parsed: Pipeline = serde_yaml::from_str(
            &yaml.replace("        source: \"s3://lake/delta/events\"\n", changed),
        )
        .expect("parse the changed pipeline");
        parsed.spec.validate().unwrap_err()
    };
    // A missing key names the needed config.
    let missing = yaml.replace(
        "        targetLocation: \"s3://lake/iceberg/events_copy\"\n",
        "",
    );
    let parsed: Pipeline = serde_yaml::from_str(&missing).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "a delta-copy task needs config.source (s3://<bucket>/<prefix>), config.target (<catalog>.<namespace>.<table>) and config.targetLocation (s3://<bucket>/<prefix>)"
    );
    // An extra key names the only accepted keys.
    let extra = yaml.replace(
        "        targetLocation: \"s3://lake/iceberg/events_copy\"",
        "        targetLocation: \"s3://lake/iceberg/events_copy\"\n        extra: \"x\"",
    );
    let parsed: Pipeline = serde_yaml::from_str(&extra).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "a delta-copy task accepts only config.source, config.target and config.targetLocation"
    );
    // A hostile source scheme is refused.
    assert_eq!(
        refused("        source: \"http://169.254.169.254/x\"\n"),
        "delta-copy config.source and config.targetLocation must be s3://<bucket>/<prefix> locations"
    );
    // A target that is not three parts is refused.
    let bad_target = yaml.replace("warehouse.gold.events_copy", "gold.events_copy");
    let parsed: Pipeline = serde_yaml::from_str(&bad_target).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "delta-copy config.target must be <catalog>.<namespace>.<table>"
    );
    // A targetLocation equal to the source, inside it or above it is refused.
    for target_location in [
        "s3://lake/delta/events",
        "s3://lake/delta/events/iceberg",
        "s3://lake/delta",
    ] {
        let shared = yaml.replace(
            "targetLocation: \"s3://lake/iceberg/events_copy\"",
            &format!("targetLocation: \"{target_location}\""),
        );
        let parsed: Pipeline = serde_yaml::from_str(&shared).expect("parse");
        assert_eq!(
            parsed.spec.validate().unwrap_err(),
            "delta-copy config.targetLocation must be a separate empty location, not the source, inside it or above it"
        );
    }
}

#[test]
fn an_ingest_files_task_validates_and_round_trips() {
    let yaml = r#"
apiVersion: stardelt.io/v1alpha1
kind: Pipeline
metadata:
  name: events-ingest
spec:
  tasks:
    - name: load
      kind: ingest-files
      ingestFiles:
        volume: landing
        prefix: events/
        glob: "*.json"
        format: json
        target: warehouse.bronze.events
        mode: merge
        mergeKeys: [id, day]
        schemaEvolution: rescue
        quarantineTable: warehouse.meta.bad_events
        checkpointTable: warehouse.meta.ingest_checkpoints
        formatOptions:
          delimiter: ","
          header: "true"
"#;
    let pipeline: Pipeline = serde_yaml::from_str(yaml).expect("parse the ingest-files pipeline");
    assert_eq!(pipeline.spec.validate(), Ok(()));
    let task = &pipeline.spec.tasks[0];
    let ingest = task.ingest_files.as_ref().expect("an ingestFiles block");
    assert_eq!(ingest.volume.as_deref(), Some("landing"));
    assert_eq!(ingest.format, IngestFormat::Json);
    assert_eq!(ingest.mode, IngestMode::Merge);
    assert_eq!(ingest.merge_keys, vec!["id", "day"]);
    assert_eq!(ingest.schema_evolution, SchemaEvolution::Rescue);
    assert_eq!(ingest.format_options.get("delimiter").unwrap(), ",");
    let serialized = serde_json::to_value(&pipeline).expect("serializes");
    assert_eq!(serialized["spec"]["tasks"][0]["kind"], "ingest-files");
    let wire = &serialized["spec"]["tasks"][0]["ingestFiles"];
    assert_eq!(wire["target"], "warehouse.bronze.events");
    assert_eq!(wire["mergeKeys"], serde_json::json!(["id", "day"]));
    assert_eq!(wire["schemaEvolution"], "rescue");
    assert_eq!(wire["quarantineTable"], "warehouse.meta.bad_events");
    assert_eq!(wire["checkpointTable"], "warehouse.meta.ingest_checkpoints");
    assert_eq!(wire["formatOptions"]["header"], "true");
    let back: Pipeline = serde_json::from_value(serialized.clone()).expect("reads back");
    assert_eq!(serde_json::to_value(&back).unwrap(), serialized);
    assert_eq!(
        serde_json::to_value(TaskKind::IngestFiles).unwrap(),
        "ingest-files"
    );
    assert_eq!(serde_json::to_value(IngestFormat::Csv).unwrap(), "csv");
    assert_eq!(serde_json::to_value(IngestMode::Append).unwrap(), "append");
    assert_eq!(
        serde_json::to_value(SchemaEvolution::AddColumns).unwrap(),
        "addColumns"
    );

    let defaults = r#"
apiVersion: stardelt.io/v1alpha1
kind: Pipeline
metadata:
  name: events-ingest-defaults
spec:
  tasks:
    - name: load
      kind: ingest-files
      connection: lake-s3
      ingestFiles:
        format: csv
        target: warehouse.bronze.events
"#;
    let parsed: Pipeline = serde_yaml::from_str(defaults).expect("parse defaults");
    assert_eq!(parsed.spec.validate(), Ok(()));
    let ingest = parsed.spec.tasks[0]
        .ingest_files
        .as_ref()
        .expect("an ingestFiles block");
    assert_eq!(ingest.volume, None);
    assert_eq!(ingest.mode, IngestMode::Append);
    assert_eq!(ingest.schema_evolution, SchemaEvolution::AddColumns);

    let both = yaml.replace(
        "      ingestFiles:\n",
        "      connection: lake-s3\n      ingestFiles:\n",
    );
    let parsed: Pipeline = serde_yaml::from_str(&both).expect("parse both sources");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "an ingest-files task needs exactly one of ingestFiles.volume and connection"
    );
    let no_source = yaml.replace("        volume: landing\n", "");
    let parsed: Pipeline = serde_yaml::from_str(&no_source).expect("parse no source");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "an ingest-files task needs exactly one of ingestFiles.volume and connection"
    );

    let with_config = yaml.replace(
        "      kind: ingest-files\n",
        "      kind: ingest-files\n      config:\n        key: value\n",
    );
    let parsed: Pipeline = serde_yaml::from_str(&with_config).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "an ingest-files task cannot set config: its parameters belong in ingestFiles"
    );

    let missing_block = yaml.replace("      ingestFiles:\n", "      somethingElse:\n");
    let parsed: Pipeline = serde_yaml::from_str(&missing_block).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "an ingest-files task needs an ingestFiles block"
    );

    let on_sql = yaml.replace(
        "      kind: ingest-files\n",
        "      kind: sql\n      sql: select 1\n",
    );
    let parsed: Pipeline = serde_yaml::from_str(&on_sql).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "only an ingest-files task has an ingestFiles block"
    );

    let merge_without_keys = yaml.replace("        mergeKeys: [id, day]\n", "");
    let parsed: Pipeline = serde_yaml::from_str(&merge_without_keys).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "an ingest-files task in merge mode needs at least one mergeKeys entry"
    );

    let append_with_keys = yaml.replace("        mode: merge\n", "        mode: append\n");
    let parsed: Pipeline = serde_yaml::from_str(&append_with_keys).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "an ingest-files task names mergeKeys only in merge mode"
    );

    let duplicate_keys = yaml.replace("mergeKeys: [id, day]", "mergeKeys: [id, id]");
    let parsed: Pipeline = serde_yaml::from_str(&duplicate_keys).expect("parse");
    assert_eq!(
        parsed.spec.validate().unwrap_err(),
        "ingest-files mergeKeys must name each column once"
    );

    for (from, to, expected) in [
        (
            "        prefix: events/\n",
            "        prefix: ../events/\n",
            "ingest-files prefix must be a relative path without .., // or a leading /",
        ),
        (
            "        glob: \"*.json\"\n",
            "        glob: \"/events/*.json\"\n",
            "ingest-files glob must be a relative path without .., // or a leading /",
        ),
        (
            "        target: warehouse.bronze.events\n",
            "        target: bronze.events\n",
            "ingestFiles.target must be catalog.schema.table",
        ),
        (
            "        quarantineTable: warehouse.meta.bad_events\n",
            "        quarantineTable: warehouse.bronze.events\n",
            "ingestFiles target, quarantineTable and checkpointTable must name different tables",
        ),
        (
            "        checkpointTable: warehouse.meta.ingest_checkpoints\n",
            "        checkpointTable: warehouse.bronze.events\n",
            "ingestFiles target, quarantineTable and checkpointTable must name different tables",
        ),
        (
            "          header: \"true\"\n",
            "          quote: \"\"\n",
            "ingestFiles.formatOptions accepts only delimiter, header, encoding, multiline and compression (found `quote`)",
        ),
        (
            "          header: \"true\"\n",
            "          header: \"true\\bad\"\n",
            "ingestFiles.formatOptions values must not contain backslash or control characters",
        ),
    ] {
        let changed = yaml.replace(from, to);
        let parsed: Pipeline = serde_yaml::from_str(&changed).expect("parse");
        assert_eq!(parsed.spec.validate().unwrap_err(), expected);
    }
}

#[test]
fn the_generated_pipeline_crd_carries_the_ingest_files_task() {
    let task = pipeline_task_schema();
    assert!(task["properties"]["ingestFiles"].is_object());
    assert!(
        task["properties"]["kind"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .any(|kind| kind == "ingest-files")
    );
    let ingest = &task["properties"]["ingestFiles"];
    let format_options = &ingest["properties"]["formatOptions"];
    assert_eq!(format_options["maxProperties"], 16);
    assert_eq!(format_options["additionalProperties"]["maxLength"], 256);
    assert_eq!(ingest["properties"]["mergeKeys"]["maxItems"], 16);
    assert_eq!(ingest["properties"]["mode"]["default"], "append");
    assert_eq!(
        ingest["properties"]["schemaEvolution"]["default"],
        "addColumns"
    );
    for (rule, message) in [
        (
            "self.kind != 'ingest-files' || has(self.ingestFiles)",
            "an ingest-files task needs an ingestFiles block",
        ),
        (
            "self.kind == 'ingest-files' || !has(self.ingestFiles)",
            "only an ingest-files task has an ingestFiles block",
        ),
        (
            "self.kind != 'ingest-files' || !has(self.config) || size(self.config) == 0",
            "an ingest-files task cannot set config: its parameters belong in ingestFiles",
        ),
        (
            "self.kind != 'ingest-files' || !has(self.ingestFiles) || has(self.ingestFiles.volume) != has(self.connection)",
            "an ingest-files task needs exactly one of ingestFiles.volume and connection",
        ),
        (
            "self.kind != 'ingest-files' || !has(self.ingestFiles) || self.ingestFiles.mode != 'merge' || (has(self.ingestFiles.mergeKeys) && size(self.ingestFiles.mergeKeys) > 0)",
            "an ingest-files task in merge mode needs at least one mergeKeys entry",
        ),
        (
            "self.kind != 'ingest-files' || !has(self.ingestFiles) || self.ingestFiles.mode == 'merge' || !has(self.ingestFiles.mergeKeys) || size(self.ingestFiles.mergeKeys) == 0",
            "an ingest-files task names mergeKeys only in merge mode",
        ),
        (
            "self.kind != 'ingest-files' || !has(self.ingestFiles) || !has(self.ingestFiles.mergeKeys) || self.ingestFiles.mergeKeys.all(k, self.ingestFiles.mergeKeys.exists_one(x, x == k))",
            "ingest-files mergeKeys must name each column once",
        ),
        (
            "self.kind != 'ingest-files' || !has(self.ingestFiles) || !has(self.ingestFiles.prefix) || (!self.ingestFiles.prefix.contains('..') && !self.ingestFiles.prefix.contains('//') && !self.ingestFiles.prefix.startsWith('/'))",
            "ingest-files prefix must be a relative path without .., // or a leading /",
        ),
        (
            "self.kind != 'ingest-files' || !has(self.ingestFiles) || !has(self.ingestFiles.glob) || (!self.ingestFiles.glob.contains('..') && !self.ingestFiles.glob.contains('//') && !self.ingestFiles.glob.startsWith('/'))",
            "ingest-files glob must be a relative path without .., // or a leading /",
        ),
        (
            "self.kind != 'ingest-files' || !has(self.ingestFiles) || ((!has(self.ingestFiles.quarantineTable) || self.ingestFiles.quarantineTable != self.ingestFiles.target) && (!has(self.ingestFiles.checkpointTable) || self.ingestFiles.checkpointTable != self.ingestFiles.target) && (!has(self.ingestFiles.quarantineTable) || !has(self.ingestFiles.checkpointTable) || self.ingestFiles.quarantineTable != self.ingestFiles.checkpointTable))",
            "ingestFiles target, quarantineTable and checkpointTable must name different tables",
        ),
    ] {
        assert!(
            has_cel_rule(&task, rule, message),
            "the task schema lacks `{message}`"
        );
    }
}

#[test]
fn an_agent_task_defaults_image_model_and_tools() {
    let yaml = r#"
apiVersion: stardelt.io/v1alpha1
kind: Pipeline
metadata:
  name: shop-nightly
spec:
  tasks:
    - name: diagnose
      kind: agent
      agent:
        goal: "find the cause"
        budget:
          maxModelTokens: 1
          maxToolCalls: 1
          maxMinutes: 1
"#;
    let pipeline: Pipeline = serde_yaml::from_str(yaml).expect("parse the agent pipeline");
    assert_eq!(pipeline.spec.validate(), Ok(()));
    let agent = pipeline.spec.tasks[0].agent.as_ref().expect("agent");
    assert_eq!(agent.image, "default");
    assert_eq!(agent.model, "default");
    assert!(agent.tools.is_empty());
    assert!(
        !serde_json::to_string(&pipeline.spec.tasks[0])
            .unwrap()
            .contains("\"tools\"")
    );
}

#[test]
fn an_agent_task_needs_an_agent_block_and_only_an_agent_task_has_one() {
    let missing = task("diagnose", TaskKind::Agent, &[]);
    assert_eq!(
        spec_of(vec![missing]).validate().unwrap_err(),
        "an agent task needs an agent block"
    );
    let mut sql = task("load", TaskKind::Sql, &[]);
    sql.agent = agent_task().agent;
    let err = spec_of(vec![sql]).validate().unwrap_err();
    assert_eq!(err, "only an agent task has an agent block");
    let mut with_connection = agent_task();
    with_connection.connection = Some("crm-db".into());
    assert_eq!(
        spec_of(vec![with_connection]).validate().unwrap_err(),
        "an agent task cannot name a connection: its pod reaches only Nova"
    );
}

#[test]
fn an_agent_task_bounds_its_goal_image_model_tools_and_budget() {
    let with = |edit: &dyn Fn(&mut PipelineAgent)| {
        let mut t = agent_task();
        edit(t.agent.as_mut().expect("agent"));
        spec_of(vec![t]).validate()
    };
    assert_eq!(
        with(&|a| a.goal.clear()).unwrap_err(),
        "an agent goal is 1 to 4000 characters"
    );
    assert_eq!(
        with(&|a| a.goal = "x".repeat(4001)).unwrap_err(),
        "an agent goal is 1 to 4000 characters"
    );
    assert_eq!(with(&|a| a.goal = "x".repeat(4000)), Ok(()));
    for image in [
        "ghcr.io/other/agent:v1",
        "ghcr.io/stardelt/agent",
        "ghcr.io/stardelt/agent:bad/tag",
        "ghcr.io/stardelt/agent@sha256:abc",
    ] {
        assert_eq!(
            with(&|a| a.image = image.into()).unwrap_err(),
            "an agent image is `default` or ghcr.io/stardelt/agent, by tag, by digest, or both",
            "{image}"
        );
    }
    for image in [
        "ghcr.io/stardelt/agent:v1",
        "ghcr.io/stardelt/agent@sha256:0000000000000000000000000000000000000000000000000000000000000000",
        "ghcr.io/stardelt/agent:v1@sha256:0000000000000000000000000000000000000000000000000000000000000000",
    ] {
        assert_eq!(with(&|a| a.image = image.into()), Ok(()), "{image}");
    }
    for model in ["Mistral", "bad_model", "-bad", "bad-"] {
        assert_eq!(
            with(&|a| a.model = model.into()).unwrap_err(),
            "an agent model is `default` or the name of a ModelEndpoint",
            "{model}"
        );
    }
    assert_eq!(with(&|a| a.model = "shop-model-1".into()), Ok(()));
    assert_eq!(
        with(&|a| a.tools = vec![AgentTool::Catalog, AgentTool::Catalog]).unwrap_err(),
        "an agent task names each tool once"
    );
    assert_eq!(
        with(&|a| a.tools = vec![AgentTool::Catalog; 17]).unwrap_err(),
        "an agent task names at most 16 tools"
    );
    type Edit = fn(&mut PipelineAgent);
    let cases: [(Edit, &str); 6] = [
        (
            |a: &mut PipelineAgent| a.budget.max_model_tokens = 0,
            "an agent budget's maxModelTokens is 1 to 10000000",
        ),
        (
            |a: &mut PipelineAgent| a.budget.max_model_tokens = 10_000_001,
            "an agent budget's maxModelTokens is 1 to 10000000",
        ),
        (
            |a: &mut PipelineAgent| a.budget.max_tool_calls = 0,
            "an agent budget's maxToolCalls is 1 to 1000",
        ),
        (
            |a: &mut PipelineAgent| a.budget.max_tool_calls = 1001,
            "an agent budget's maxToolCalls is 1 to 1000",
        ),
        (
            |a: &mut PipelineAgent| a.budget.max_minutes = 0,
            "an agent budget's maxMinutes is 1 to 1440",
        ),
        (
            |a: &mut PipelineAgent| a.budget.max_minutes = 1441,
            "an agent budget's maxMinutes is 1 to 1440",
        ),
    ];
    for (edit, message) in cases {
        assert_eq!(with(&edit).unwrap_err(), message);
    }
    let edit_budget = |tokens: i32, calls: i32, minutes: i32| {
        let mut t = agent_task();
        let budget = &mut t.agent.as_mut().unwrap().budget;
        budget.max_model_tokens = tokens;
        budget.max_tool_calls = calls;
        budget.max_minutes = minutes;
        spec_of(vec![t]).validate()
    };
    assert_eq!(edit_budget(10_000_000, 1000, 1440), Ok(()));
}

#[test]
fn sql_tasks_unchanged() {
    // Other kinds keep their free-form config: `params` is a notebook rule only.
    let mut sql = task("load", TaskKind::Sql, &[]);
    sql.config.insert("gate".into(), "warn".into());
    sql.config.insert("anything".into(), "not json".into());
    assert_eq!(spec_of(vec![sql]).validate(), Ok(()));

    let mut no_sql = task("load", TaskKind::Sql, &[]);
    no_sql.sql = None;
    assert!(
        spec_of(vec![no_sql])
            .validate()
            .unwrap_err()
            .contains("needs a sql statement")
    );
}

#[test]
fn example_manifest_validates() {
    let path = std::path::Path::new(env!("CARGO_MANIFEST_DIR"))
        .join("../../examples/pipeline-notebook.yaml");
    let text = std::fs::read_to_string(&path).expect("read examples/pipeline-notebook.yaml");
    let pipeline: Pipeline = serde_yaml::from_str(&text).expect("deserialize the example Pipeline");
    assert_eq!(
        pipeline.spec.validate(),
        Ok(()),
        "the example must pass the Rust rules"
    );
    let notebook = pipeline
        .spec
        .tasks
        .iter()
        .find(|task| task.kind == TaskKind::Notebook)
        .expect("the example has a notebook task");
    assert!(notebook.config.contains_key("objectVersion"));
    let params = notebook
        .config
        .get("params")
        .expect("params in the example");
    let parsed: BTreeMap<String, String> =
        serde_json::from_str(params).expect("params is a JSON object of strings");
    assert!(!parsed.is_empty());
}

#[test]
fn existing_pipeline_manifests_still_deserialise() {
    fn yaml_files(dir: &std::path::Path, out: &mut Vec<std::path::PathBuf>) {
        for entry in std::fs::read_dir(dir).expect("read examples/") {
            let path = entry.expect("read examples/ entry").path();
            if path.is_dir() {
                yaml_files(&path, out);
            } else if matches!(
                path.extension().and_then(std::ffi::OsStr::to_str),
                Some("yaml" | "yml")
            ) {
                out.push(path);
            }
        }
    }

    let root = std::path::Path::new(env!("CARGO_MANIFEST_DIR")).join("../../examples");
    let mut files = Vec::new();
    yaml_files(&root, &mut files);
    for path in files {
        let text = std::fs::read_to_string(&path).expect("read example");
        for document in serde_yaml::Deserializer::from_str(&text) {
            let value = serde_yaml::Value::deserialize(document)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
            if value.get("kind").and_then(serde_yaml::Value::as_str) != Some("Pipeline") {
                continue;
            }
            serde_yaml::from_value::<Pipeline>(value)
                .unwrap_or_else(|e| panic!("{}: {e}", path.display()));
        }
    }
}

#[test]
fn the_minimal_platform_example_is_what_its_comments_say() {
    let text = include_str!("../../../examples/platform-minimal.yaml");
    let mut platform = None;
    let mut lakehouse = None;
    let mut warehouse = None;
    for document in serde_yaml::Deserializer::from_str(text) {
        let value = serde_yaml::Value::deserialize(document).expect("a YAML document");
        match value.get("kind").and_then(serde_yaml::Value::as_str) {
            Some("PlatformInstance") => {
                platform = Some(
                    serde_yaml::from_value::<PlatformInstance>(value).expect("a PlatformInstance"),
                );
            }
            Some("Lakehouse") => {
                lakehouse = Some(serde_yaml::from_value::<Lakehouse>(value).expect("a Lakehouse"));
            }
            Some("SqlWarehouse") => {
                warehouse =
                    Some(serde_yaml::from_value::<SqlWarehouse>(value).expect("a SqlWarehouse"));
            }
            other => panic!("unexpected kind {other:?}"),
        }
    }
    let platform = platform.expect("a PlatformInstance document");
    let lakehouse = lakehouse.expect("a Lakehouse document");
    let spec = &platform.spec;
    assert!(
        !spec.dry_run,
        "the example is the switch that changes the cluster"
    );
    assert!(spec.pillars.lakehouse, "Nova needs the lakehouse pillar");
    assert!(
        spec.pillars.pipelines && spec.pillars.dashboards,
        "the release example turns on what the fresh-node run proves (pipelines, dashboards)"
    );
    assert!(
        !spec.pillars.notebooks,
        "notebooks stay off and visible in the example"
    );
    assert_eq!(spec.identity.mode, IdentityMode::Platform);
    // The two rules the CRD enforces on the API server, checked here as well.
    assert!(
        spec.base_domain.is_some(),
        "identity and ingress both need baseDomain"
    );
    assert!(spec.ingress.enabled);
    assert_eq!(spec.ingress.class_name.as_deref(), Some("traefik"));
    assert!(spec.ingress.tls.enabled && spec.ingress.tls.issuer.is_some());
    assert_eq!(
        lakehouse.metadata.namespace.as_deref(),
        Some(spec.namespace.as_str()),
        "the Lakehouse lives in the platform namespace"
    );
    assert!(!lakehouse.spec.dry_run);
    let warehouse = warehouse.expect("a SqlWarehouse document");
    assert_eq!(
        warehouse.metadata.name.as_deref(),
        Some("small"),
        "the example ships one class, named like the seed's"
    );
    assert_eq!(
        warehouse.metadata.namespace.as_deref(),
        Some(spec.namespace.as_str()),
        "the class lives in the platform namespace"
    );
    assert_eq!(warehouse.spec.size, WarehouseSize::Small);
    assert!(warehouse.spec.default, "the class is the catch-all");
    assert_eq!(warehouse.spec.auto_stop.as_deref(), Some("15m"));
    assert_eq!(warehouse.spec.min_workers, 0);
    assert_eq!(warehouse.spec.max_workers, 1);
    assert_eq!(
        warehouse
            .spec
            .grants
            .iter()
            .map(|grant| grant.group.as_str())
            .collect::<Vec<_>>(),
        vec!["stardelt-users", "stardelt-admins"]
    );
}

#[test]
fn validate_accepts_a_diamond_and_rejects_the_broken_shapes() {
    let diamond = spec_of(vec![
        task("a", TaskKind::Sql, &[]),
        task("b", TaskKind::Sql, &["a"]),
        task("c", TaskKind::Sql, &["a"]),
        task("d", TaskKind::Quality, &["b", "c"]),
    ]);
    assert_eq!(diamond.validate(), Ok(()));

    let twice = spec_of(vec![
        task("a", TaskKind::Sql, &[]),
        task("a", TaskKind::Sql, &[]),
    ]);
    assert!(twice.validate().unwrap_err().contains("used twice"));

    let unknown = spec_of(vec![task("a", TaskKind::Sql, &["ghost"])]);
    assert!(unknown.validate().unwrap_err().contains("ghost"));

    let itself = spec_of(vec![task("a", TaskKind::Sql, &["a"])]);
    assert!(itself.validate().is_err());

    let circle = spec_of(vec![
        task("a", TaskKind::Sql, &["c"]),
        task("b", TaskKind::Sql, &["a"]),
        task("c", TaskKind::Sql, &["b"]),
    ]);
    assert!(circle.validate().unwrap_err().contains("circle"));

    let mut no_sql = task("a", TaskKind::Sql, &[]);
    no_sql.sql = None;
    assert!(
        spec_of(vec![no_sql])
            .validate()
            .unwrap_err()
            .contains("needs a sql")
    );
}

#[test]
fn the_generated_schema_carries_the_cel_rules() {
    let crd = serde_json::to_string(&Pipeline::crd()).expect("serialize CRD");
    assert!(crd.contains("x-kubernetes-validations"));
    assert!(crd.contains("task names must be unique"));
    assert!(crd.contains("a sql task needs a sql statement"));
    assert!(crd.contains("a python task needs config.file (a .py file name)"));
    assert!(crd.contains("python tasks accept only file, objectVersion and params"));
    assert!(crd.contains("python params must be a JSON object string of at most 4096 characters"));
    assert!(crd.contains("a notebook task needs config.notebook"));
    assert!(crd.contains("notebook tasks accept only notebook, objectVersion and params"));
    assert!(crd.contains("a sql task cannot name a connection"));
    assert!(crd.contains("an agent task needs an agent block"));
    assert!(crd.contains("only an agent task has an agent block"));
    assert!(crd.contains("an agent task cannot name a connection"));
    assert!(crd.contains("an agent image is `default` or ghcr.io/stardelt/agent"));
    assert!(crd.contains("an agent model is `default` or the name of a ModelEndpoint"));
    assert!(crd.contains("an agent task names each tool once"));
    assert!(crd.contains("an ingest-files task needs an ingestFiles block"));
    assert!(crd.contains("only an ingest-files task has an ingestFiles block"));
    assert!(crd.contains("an ingest-files task cannot set config"));
    assert!(
        crd.contains("an ingest-files task needs exactly one of ingestFiles.volume and connection")
    );
    assert!(crd.contains("an ingest-files task in merge mode needs at least one mergeKeys entry"));
    assert!(crd.contains("an ingest-files task names mergeKeys only in merge mode"));
    assert!(crd.contains("ingest-files mergeKeys must name each column once"));
    assert!(
        crd.contains("ingest-files prefix must be a relative path without .., // or a leading /")
    );
    assert!(
        crd.contains("ingest-files glob must be a relative path without .., // or a leading /")
    );
    assert!(crd.contains(
        "ingestFiles target, quarantineTable and checkpointTable must name different tables"
    ));
}

#[test]
fn the_generated_pipeline_crd_carries_the_agent_task() {
    let task = pipeline_task_schema();
    assert!(task["properties"]["agent"].is_object());
    assert!(
        task["properties"]["kind"]["enum"]
            .as_array()
            .unwrap()
            .iter()
            .any(|kind| kind == "agent")
    );
    let agent = &task["properties"]["agent"];
    assert!(
        agent["x-kubernetes-validations"]
            .as_array()
            .unwrap()
            .iter()
            .any(|rule| rule["rule"]
                == "!has(self.tools) || self.tools.all(t, self.tools.exists_one(x, x == t))")
    );
    for (rule, message) in [
        (
            "self.kind != 'agent' || has(self.agent)",
            "an agent task needs an agent block",
        ),
        (
            "self.kind == 'agent' || !has(self.agent)",
            "only an agent task has an agent block",
        ),
        (
            "self.kind != 'agent' || !has(self.connection)",
            "an agent task cannot name a connection: its pod reaches only Nova",
        ),
    ] {
        assert!(
            has_cel_rule(&task, rule, message),
            "the task schema lacks `{message}`"
        );
    }
}

fn pipeline_task_schema() -> serde_json::Value {
    let yaml = serde_yaml::to_string(&Pipeline::crd()).unwrap();
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
            ["tasks"]["items"]
            .clone()
}

#[test]
fn a_spark_pipeline_task_carries_its_graph_files() {
    let task = pipeline_task_schema();
    for (rule, message) in [
        (
            "!has(self.files) || self.kind == 'spark-pipeline'",
            "only a spark-pipeline task carries files",
        ),
        (
            "self.kind != 'spark-pipeline' || !has(self.files) || ('spark-pipeline.yml' in self.files)",
            "a spark-pipeline task's files must hold spark-pipeline.yml",
        ),
    ] {
        assert!(
            has_cel_rule(&task, rule, message),
            "the task schema lacks `{message}`"
        );
    }
    let files = &task["properties"]["files"];
    assert_eq!(files["maxProperties"], 64, "the files map caps at 64 keys");
    assert_eq!(
        files["additionalProperties"]["maxLength"], 65536,
        "each graph file caps at 64 KiB"
    );
}

#[test]
fn pipeline_status_carries_runs() {
    let run = PipelineRun {
        id: "2026-10-17T03:00:00Z".into(),
        state: "succeeded".into(),
        started_at: Some("2026-10-17T03:00:00Z".into()),
    };
    let status = PipelineStatus {
        phase: "Ready".into(),
        conditions: vec![],
        observed_generation: None,
        runs: vec![run],
    };
    let json = serde_json::to_value(&status).expect("serialize PipelineStatus");
    assert_eq!(json["runs"][0]["state"], "succeeded");
    assert_eq!(json["conditions"].as_array().map(Vec::len), Some(0));
}

#[test]
fn ingestion_and_pipeline_crd_manifests_generate() {
    let ingest = IngestionSource::crd();
    assert_eq!(ingest.spec.names.kind, "IngestionSource");
    assert_eq!(ingest.spec.scope, "Namespaced");
    let ingest_yaml = serde_yaml::to_string(&ingest).expect("serialize the IngestionSource CRD");
    assert!(
            ingest_yaml.contains(
                "no controller reads this kind in this release — an IngestionSource does nothing (stardelt/stardelt#1896)"
            ),
            "admission refuses every IngestionSource"
        );
    assert!(
        !ingest_yaml.contains("one contract with three domain defaults")
            && !ingest_yaml.contains("one contract, three domain defaults"),
        "the CRD no longer promises three working domain defaults"
    );
    let pipeline = Pipeline::crd();
    assert_eq!(pipeline.spec.names.kind, "Pipeline");
    assert_eq!(pipeline.spec.scope, "Namespaced");
}

#[test]
fn component_value_overrides_default_to_empty() {
    let lh: Lakehouse = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Lakehouse",
        "metadata": { "name": "main", "namespace": "stardelt" },
        "spec": {}
    }))
    .expect("deserialize Lakehouse");
    assert!(lh.spec.component_values.values.is_empty());
    assert!(lh.spec.component_values.set.is_empty());
    assert!(lh.spec.component_values.values_from.is_empty());

    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {}
    }))
    .expect("deserialize PlatformInstance");
    assert!(pi.spec.component_values.values.is_empty());
    assert!(pi.spec.component_values.set.is_empty());
    assert!(pi.spec.component_values.values_from.is_empty());
}

#[test]
fn lakehouse_parses_per_component_values_set_and_values_from() {
    let lh: Lakehouse = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Lakehouse",
            "metadata": { "name": "main", "namespace": "stardelt" },
            "spec": {
                "values": {
                    "trino": {
                        "coordinator": { "jvm": { "maxHeapSize": "4G" } }
                    }
                },
                "set": { "trino": { "server.workers": "3" } },
                "valuesFrom": {
                    "seaweedfs": {
                        "configMapRef": { "name": "sw-values", "key": "values.yaml" }
                    },
                    "lakekeeper": {
                        "secretRef": { "name": "keeper-values", "key": "values.yaml", "namespace": "stardelt" }
                    }
                }
            }
        }))
        .expect("deserialize Lakehouse");

    let overrides = &lh.spec.component_values;
    assert_eq!(
        overrides.values["trino"]["coordinator"]["jvm"]["maxHeapSize"],
        serde_json::json!("4G")
    );
    assert_eq!(overrides.set["trino"]["server.workers"], "3");

    let sw = &overrides.values_from["seaweedfs"];
    let cm = sw.config_map_ref.as_ref().expect("configMapRef");
    assert_eq!(cm.name, "sw-values");
    assert_eq!(cm.key, "values.yaml");
    assert_eq!(cm.namespace, None);
    assert!(sw.secret_ref.is_none());

    let keeper = &overrides.values_from["lakekeeper"];
    let secret = keeper.secret_ref.as_ref().expect("secretRef");
    assert_eq!(secret.name, "keeper-values");
    assert_eq!(secret.namespace.as_deref(), Some("stardelt"));
    assert!(keeper.config_map_ref.is_none());
}

#[test]
fn platform_instance_parses_component_values() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "values": { "cnpg": { "replicaCount": 2 } },
                "set": { "cnpg": { "image.tag": "1.25.0" } },
                "valuesFrom": {
                    "cnpg": { "configMapRef": { "name": "cnpg-values", "key": "values.yaml", "namespace": "stardelt" } }
                }
            }
        }))
        .expect("deserialize PlatformInstance");
    assert_eq!(
        pi.spec.component_values.values["cnpg"]["replicaCount"],
        serde_json::json!(2)
    );
    assert_eq!(pi.spec.component_values.set["cnpg"]["image.tag"], "1.25.0");
    assert!(
        pi.spec.component_values.values_from["cnpg"]
            .config_map_ref
            .is_some()
    );
}

#[test]
fn lakehouse_crd_documents_free_form_component_values() {
    use k8s_openapi::apiextensions_apiserver::pkg::apis::apiextensions::v1::JSONSchemaPropsOrBool;

    let crd = Lakehouse::crd();
    let schema = crd.spec.versions[0]
        .schema
        .as_ref()
        .and_then(|s| s.open_api_v3_schema.as_ref())
        .expect("openAPIV3Schema");
    let spec = schema
        .properties
        .as_ref()
        .and_then(|p| p.get("spec"))
        .expect("spec schema");
    let spec_properties = spec.properties.as_ref().expect("spec properties");

    for field in ["values", "set", "valuesFrom"] {
        assert!(
            spec_properties.contains_key(field),
            "spec.{field} must be part of the CRD schema"
        );
    }

    // `values.<component>` must survive API-server pruning.
    let values = spec_properties.get("values").expect("values schema");
    let per_component = match values
        .additional_properties
        .as_ref()
        .expect("additionalProperties")
    {
        JSONSchemaPropsOrBool::Schema(props) => props,
        JSONSchemaPropsOrBool::Bool(_) => panic!("values.<component> must carry a schema"),
    };
    assert_eq!(
        per_component.x_kubernetes_preserve_unknown_fields,
        Some(true),
        "free-form values must set x-kubernetes-preserve-unknown-fields"
    );
    assert_eq!(
        per_component.type_.as_deref(),
        Some("object"),
        "values.<component> is a values document, i.e. an object"
    );
}

fn connection_spec_schema() -> serde_json::Value {
    let yaml = serde_yaml::to_string(&Connection::crd()).unwrap();
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"].clone()
}

fn connection(spec: serde_json::Value) -> Connection {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Connection",
        "metadata": { "name": "crm-db", "namespace": "stardelt" },
        "spec": spec
    }))
    .expect("deserialize Connection")
}

fn crm(patch: serde_json::Value) -> serde_json::Value {
    let mut spec = serde_json::json!({
        "scope": "group",
        "ownerGroup": "analytics",
        "type": "sqlserver",
        "config": { "host": "crm.example.com", "port": "1433", "database": "sales" },
        "secret": { "keys": ["user", "password"] }
    });
    for (k, v) in patch.as_object().unwrap() {
        if v.is_null() {
            spec.as_object_mut().unwrap().remove(k);
        } else {
            spec[k] = v.clone();
        }
    }
    spec
}

#[test]
fn connection_viewers_are_optional_group_names() {
    let c = connection(crm(
        serde_json::json!({ "viewers": ["visitors", "analytics"] }),
    ));
    assert_eq!(
        c.spec.viewers,
        vec!["visitors".to_string(), "analytics".to_string()]
    );
    assert_eq!(c.spec.validate("crm-db"), Ok(()));

    let empty = connection(crm(serde_json::json!({})));
    assert!(
        !serde_json::to_value(&empty.spec)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("viewers"),
        "an empty viewers list is left out of the spec"
    );

    let bad = connection(crm(
        serde_json::json!({ "viewers": ["visitors", "bad group!"] }),
    ));
    assert_eq!(
        bad.spec.validate("crm-db").unwrap_err(),
        "viewers holds `bad group!`, which is not a group name"
    );
    let many = connection(crm(serde_json::json!({
        "viewers": vec!["visitors"; 17]
    })));
    assert_eq!(
        many.spec.validate("crm-db").unwrap_err(),
        "viewers holds at most 16 groups"
    );
}

#[test]
fn a_group_connection_parses_and_derives_its_store_path_and_names() {
    let c = connection(crm(serde_json::json!({})));
    assert_eq!(c.spec.scope, ConnectionScope::Group);
    assert_eq!(c.spec.type_, ConnectionType::Sqlserver);
    assert_eq!(c.spec.refresh_interval, "15m");
    assert!(c.spec.secret.as_ref().unwrap().remote_ref.is_none());
    assert!(c.spec.validate("crm-db").is_ok());
    assert_eq!(
        c.spec.derived_remote_ref("crm-db"),
        "connections/group/analytics/crm-db"
    );
    assert_eq!(connection_secret_name("crm-db"), "conn-crm-db");
    assert_eq!(connection_env_prefix("crm-db"), "CONN_CRM_DB_");
}

#[test]
fn a_managed_connection_names_the_groups_that_may_use_it() {
    let c = connection(crm(serde_json::json!({
        "scope": "managed", "ownerGroup": null, "usableBy": ["analytics", "finance"]
    })));
    assert!(c.spec.validate("crm-db").is_ok());
    assert_eq!(
        c.spec.derived_remote_ref("crm-db"),
        "connections/managed/crm-db"
    );
}

#[test]
fn a_connection_without_secret_deserialises_and_validates_per_type() {
    let kafka: Connection = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Connection",
            "metadata": { "name": "bus", "namespace": "stardelt" },
            "spec": {
                "scope": "group",
                "ownerGroup": "analytics",
                "type": "kafka",
                "config": { "bootstrapServers": "kafka-kafka-bootstrap.stardelt.svc.cluster.local:9092" }
            }
        }))
        .expect("deserialize Connection without secret");
    assert!(kafka.spec.secret.is_none());
    assert!(kafka.spec.validate("bus").is_ok());

    let pg: Connection = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Connection",
        "metadata": { "name": "db", "namespace": "stardelt" },
        "spec": {
            "scope": "group",
            "ownerGroup": "analytics",
            "type": "postgresql",
            "config": { "host": "db.example.com" }
        }
    }))
    .expect("deserialize Connection without secret");
    assert!(pg.spec.secret.is_none());
    let err = pg.spec.validate("db").unwrap_err();
    assert!(err.contains("user") && err.contains("password"), "{err}");
}

#[test]
fn the_scope_rules_are_enforced() {
    let bad =
        |patch: serde_json::Value| connection(crm(patch)).spec.validate("crm-db").unwrap_err();
    assert!(bad(serde_json::json!({ "ownerGroup": null })).contains("ownerGroup"));
    assert!(bad(serde_json::json!({ "usableBy": ["finance"] })).contains("usableBy"));
    assert!(bad(serde_json::json!({ "ownerGroup": "../finance" })).contains("ownerGroup"));
    assert!(bad(serde_json::json!({ "ownerGroup": "a/b" })).contains("ownerGroup"));
    assert!(
        bad(serde_json::json!({ "scope": "managed", "ownerGroup": null })).contains("usableBy")
    );
    assert!(
        bad(serde_json::json!({ "scope": "managed", "usableBy": ["x/y"], "ownerGroup": null }))
            .contains("usableBy")
    );
}

#[test]
fn each_type_demands_its_settings_and_secret_keys() {
    let bad =
        |patch: serde_json::Value| connection(crm(patch)).spec.validate("crm-db").unwrap_err();
    assert!(bad(serde_json::json!({ "config": { "port": "1433" } })).contains("config.host"));
    assert!(
        bad(serde_json::json!({ "secret": { "keys": ["user"] } })).contains("user and password")
    );
    assert!(bad(serde_json::json!({ "type": "rest-api", "config": { "baseUrl": "https://x" }, "secret": { "keys": ["clientId"] } })).contains("rest-api"));
    assert!(bad(serde_json::json!({ "type": "s3", "config": { "bucket": "b" }, "secret": { "keys": ["accessKeyId"] } })).contains("s3"));
    assert!(bad(serde_json::json!({ "type": "sftp", "config": { "host": "h" }, "secret": { "keys": ["user"] } })).contains("sftp"));
    assert!(
        bad(serde_json::json!({ "type": "kafka", "config": {}, "secret": { "keys": ["x"] } }))
            .contains("kafka")
    );
    for ok in [
        serde_json::json!({ "type": "rest-api", "config": { "baseUrl": "https://x" }, "secret": { "keys": ["token"] } }),
        serde_json::json!({ "type": "rest-api", "config": { "baseUrl": "https://x" }, "secret": { "keys": ["clientId", "clientSecret"] } }),
        serde_json::json!({ "type": "s3", "config": { "bucket": "b" }, "secret": { "keys": ["accessKeyId", "secretAccessKey"] } }),
        serde_json::json!({ "type": "sftp", "config": { "host": "h" }, "secret": { "keys": ["user", "privateKey"] } }),
        serde_json::json!({ "type": "generic", "config": {}, "secret": { "keys": ["anything"] } }),
    ] {
        assert!(connection(crm(ok)).spec.validate("c").is_ok());
    }
}

#[test]
fn an_mlflow_connection_is_admitted_with_a_tracking_url() {
    let schema = connection_spec_schema();
    assert!(
        serde_json::to_string(&schema["properties"]["type"])
            .unwrap()
            .contains("mlflow"),
        "the schema offers the type mlflow"
    );
    assert!(has_cel_rule(
        &schema,
        "self.type != 'mlflow' || (has(self.config) && 'trackingUrl' in self.config)",
        "an mlflow connection needs the setting trackingUrl"
    ));
    let c = connection(serde_json::json!({
        "scope": "group",
        "ownerGroup": "analytics",
        "type": "mlflow",
        "config": { "trackingUrl": "https://mlflow.example.com" }
    }));
    assert_eq!(c.spec.type_, ConnectionType::Mlflow);
    assert!(c.spec.secret.is_none(), "a bare server needs no token");
    assert!(c.spec.validate("tracking").is_ok());
}

#[test]
fn an_mlflow_connection_without_a_tracking_url_is_refused() {
    let c = connection(serde_json::json!({
        "scope": "group",
        "ownerGroup": "analytics",
        "type": "mlflow",
        "config": {}
    }));
    assert_eq!(
        c.spec.validate("tracking").unwrap_err(),
        "an mlflow connection needs the setting trackingUrl"
    );
}

#[test]
fn secrets_do_not_hide_in_config_and_keys_stay_clean() {
    let bad =
        |patch: serde_json::Value| connection(crm(patch)).spec.validate("crm-db").unwrap_err();
    assert!(
        bad(serde_json::json!({ "config": { "host": "h", "dbPassword": "x" } }))
            .contains("looks like a secret")
    );
    assert!(
        bad(serde_json::json!({ "config": { "host": "h", "API_TOKEN": "x" } }))
            .contains("looks like a secret")
    );
    assert!(
        bad(serde_json::json!({ "secret": { "keys": ["user", "password", "user"] } }))
            .contains("unique")
    );
    assert!(
        bad(serde_json::json!({ "secret": { "keys": ["user", "pass word"] } }))
            .contains("secret.keys")
    );
}

#[test]
fn a_store_path_cannot_climb_out_of_its_prefix() {
    let ok = connection(crm(
        serde_json::json!({ "secret": { "keys": ["user", "password"], "remoteRef": "kv/team/crm" } }),
    ));
    assert!(ok.spec.validate("crm-db").is_ok());
    for path in ["connections/group/finance/../analytics/x", "a//b"] {
        let bad = connection(crm(
            serde_json::json!({ "secret": { "keys": ["user", "password"], "remoteRef": path } }),
        ));
        assert!(
            bad.spec
                .validate("crm-db")
                .unwrap_err()
                .contains("remoteRef"),
            "{path}"
        );
    }
}

#[test]
fn names_and_refresh_interval_are_checked() {
    let spec = connection(crm(serde_json::json!({}))).spec;
    for name in ["", "Crm", "1crm", "crm_db", "crm-", &"a".repeat(41)] {
        assert!(spec.validate(name).is_err(), "{name}");
    }
    let mut s = spec.clone();
    for (interval, ok) in [
        ("15m", true),
        ("1m", true),
        ("24h", true),
        ("0m", false),
        ("25h", false),
        ("90s", false),
        ("m", false),
    ] {
        s.refresh_interval = interval.to_string();
        assert_eq!(s.validate("c").is_ok(), ok, "{interval}");
    }
}

#[test]
fn the_connection_crd_carries_the_cel_rules_and_the_bounds() {
    let crd = Connection::crd();
    assert_eq!(crd.spec.names.plural, "connections");
    let yaml = serde_yaml::to_string(&crd).unwrap();
    for needle in [
        "x-kubernetes-validations",
        "a group connection needs ownerGroup and no usableBy",
        "a managed connection needs usableBy and no ownerGroup",
        "config holds settings, not secrets",
        "maxProperties: 32",
        "^[A-Za-z0-9][A-Za-z0-9._-]*$",
    ] {
        assert!(yaml.contains(needle), "the CRD lacks `{needle}`");
    }
    assert!(
        !yaml.contains("password:"),
        "no field may be called password"
    );
}

fn volume(spec: serde_json::Value) -> Volume {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Volume",
        "metadata": { "name": "raw-landing", "namespace": "stardelt" },
        "spec": spec
    }))
    .expect("deserialize Volume")
}

fn volume_spec(patch: serde_json::Value) -> serde_json::Value {
    let mut spec = serde_json::json!({
        "catalog": "analytics",
        "purpose": "data",
        "storage": { "managed": {} },
        "grants": [
            { "group": "analysts", "verbs": ["read"] },
            { "group": "engineers", "verbs": ["read", "write"] }
        ]
    });
    for (k, v) in patch.as_object().unwrap() {
        if v.is_null() {
            spec.as_object_mut().unwrap().remove(k);
        } else {
            spec[k] = v.clone();
        }
    }
    spec
}

#[test]
fn a_managed_volume_parses_and_derives_its_prefix() {
    let v = volume(volume_spec(serde_json::json!({})));
    assert_eq!(v.spec.purpose, VolumePurpose::Data);
    assert!(v.spec.storage.managed.is_some());
    assert!(v.spec.storage.external.is_none());
    assert!(v.spec.validate("raw-landing").is_ok());
    assert_eq!(
        v.spec.derived_prefix("raw-landing"),
        "volumes/analytics/raw-landing/"
    );
}

#[test]
fn an_external_volume_parses_and_keeps_its_prefix() {
    let v = volume(volume_spec(serde_json::json!({
        "storage": { "external": { "connection": "raw-s3", "prefix": "landing/" } }
    })));
    assert_eq!(
        v.spec.storage.external.as_ref().unwrap().connection,
        "raw-s3"
    );
    assert!(v.spec.validate("raw-landing").is_ok());
    assert_eq!(v.spec.derived_prefix("raw-landing"), "landing/");
    let root = volume(volume_spec(serde_json::json!({
        "storage": { "external": { "connection": "raw-s3" } }
    })));
    assert_eq!(root.spec.derived_prefix("raw-landing"), "");
}

#[test]
fn managed_storage_serializes_as_an_empty_object() {
    let v = volume(volume_spec(serde_json::json!({})));
    let json = serde_json::to_value(&v).unwrap();
    assert_eq!(json["spec"]["storage"]["managed"], serde_json::json!({}));
    assert_eq!(json["spec"]["storage"].get("external"), None);
}

#[test]
fn the_storage_choice_is_exclusive() {
    let both = volume(volume_spec(serde_json::json!({
        "storage": { "managed": {}, "external": { "connection": "raw-s3" } }
    })));
    assert_eq!(
        both.spec.validate("raw-landing").unwrap_err(),
        "storage must be either managed or external, not both and not neither"
    );
    let neither = volume(volume_spec(serde_json::json!({ "storage": {} })));
    assert_eq!(
        neither.spec.validate("raw-landing").unwrap_err(),
        "storage must be either managed or external, not both and not neither"
    );
}

#[test]
fn an_external_prefix_cannot_climb_out_of_its_volume() {
    for prefix in ["a/../b", "a//b"] {
        let bad = volume(volume_spec(serde_json::json!({
            "storage": { "external": { "connection": "raw-s3", "prefix": prefix } }
        })));
        assert_eq!(
            bad.spec.validate("raw-landing").unwrap_err(),
            "an external prefix must not contain .. or //",
            "{prefix}"
        );
    }
}

#[test]
fn each_group_appears_once_in_grants() {
    let bad = volume(volume_spec(serde_json::json!({
        "grants": [
            { "group": "analysts", "verbs": ["read"] },
            { "group": "analysts", "verbs": ["write"] }
        ]
    })));
    assert_eq!(
        bad.spec.validate("raw-landing").unwrap_err(),
        "each group may appear once in grants"
    );
}

#[test]
fn a_verb_appears_once_per_grant() {
    let bad = volume(volume_spec(serde_json::json!({
        "grants": [ { "group": "analysts", "verbs": ["read", "read"] } ]
    })));
    assert_eq!(
        bad.spec.validate("raw-landing").unwrap_err(),
        "a verb may appear once per grant"
    );
}

#[test]
fn a_libraries_volume_only_lets_managers_write() {
    let ok = volume(volume_spec(serde_json::json!({
        "purpose": "libraries",
        "grants": [
            { "group": "analysts", "verbs": ["read"] },
            { "group": "engineers", "verbs": ["read", "write", "manage"] }
        ]
    })));
    assert!(ok.spec.validate("raw-landing").is_ok());
    let bad = volume(volume_spec(serde_json::json!({
        "purpose": "libraries",
        "grants": [ { "group": "engineers", "verbs": ["write"] } ]
    })));
    assert_eq!(
        bad.spec.validate("raw-landing").unwrap_err(),
        "on a libraries volume only a group that also manages it may write"
    );
}

#[test]
fn verbs_sort_in_ascending_rights() {
    let mut verbs = vec![VolumeVerb::Manage, VolumeVerb::Read, VolumeVerb::Write];
    verbs.sort();
    assert_eq!(
        verbs,
        vec![VolumeVerb::Read, VolumeVerb::Write, VolumeVerb::Manage]
    );
}

#[test]
fn volume_names_are_checked() {
    let spec = volume(volume_spec(serde_json::json!({}))).spec;
    for name in ["", "Vol", "1vol", "raw_landing", "raw-", &"a".repeat(41)] {
        assert!(spec.validate(name).is_err(), "{name}");
    }
    for name in ["raw-landing", "a", &"a".repeat(40)] {
        assert!(spec.validate(name).is_ok(), "{name}");
    }
}

#[test]
fn the_volume_crd_carries_the_cel_rules_and_the_bounds() {
    let crd = Volume::crd();
    assert_eq!(crd.spec.names.plural, "volumes");
    assert_eq!(crd.spec.names.short_names, Some(vec!["vol".to_string()]));
    let yaml = serde_yaml::to_string(&crd).unwrap();
    for needle in [
        "x-kubernetes-validations",
        "storage must be either managed or external, not both and not neither",
        "an external prefix must not contain .. or //",
        "each group may appear once in grants",
        "a verb may appear once per grant",
        "on a libraries volume only a group that also manages it may write",
    ] {
        assert!(yaml.contains(needle), "the CRD lacks `{needle}`");
    }
    for bound in [
        "maxItems: 20",
        "maxItems: 3",
        "maxLength: 512",
        "maxLength: 64",
    ] {
        assert!(yaml.contains(bound), "the CRD lacks `{bound}`");
    }
}

fn principal(spec: serde_json::Value) -> ServicePrincipal {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "ServicePrincipal",
        "metadata": { "name": "pipeline-analytics", "namespace": "stardelt" },
        "spec": spec
    }))
    .expect("deserialize ServicePrincipal")
}

#[test]
fn a_principal_defaults_to_a_pipeline_identity_for_the_engine() {
    let sp = principal(serde_json::json!({ "ownerGroup": "analytics" }));
    assert_eq!(sp.spec.purpose, PrincipalPurpose::Pipeline);
    assert_eq!(
        sp.spec.audiences,
        vec![PrincipalAudience::Trino, PrincipalAudience::Lakekeeper],
        "a pipeline principal must reach both engines by default (operator#168)"
    );
    assert!(sp.spec.existing_secret_ref.is_none());
    assert!(sp.spec.validate("pipeline-analytics").is_ok());
    assert_eq!(
        principal_client_id("pipeline-analytics"),
        "sp-pipeline-analytics"
    );
}

#[test]
fn a_principal_may_reach_the_catalog_too_and_name_a_secret_for_an_external_provider() {
    let sp = principal(serde_json::json!({
        "ownerGroup": "analytics", "purpose": "maintenance",
        "audiences": ["trino", "lakekeeper"],
        "existingSecretRef": { "name": "sp-maintenance" }
    }));
    assert_eq!(sp.spec.purpose, PrincipalPurpose::Maintenance);
    assert_eq!(sp.spec.audiences.len(), 2);
    assert_eq!(
        sp.spec.existing_secret_ref.as_ref().unwrap().name,
        "sp-maintenance"
    );
    assert!(sp.spec.validate("maintenance").is_ok());
}

#[test]
fn a_catalog_principal_is_accepted() {
    let sp = principal(serde_json::json!({
        "ownerGroup": "stardelt-admins",
        "purpose": "catalog",
        "audiences": ["lakekeeper"]
    }));
    assert_eq!(sp.spec.purpose, PrincipalPurpose::Catalog);
    assert!(sp.spec.validate("catalog-operator").is_ok());
}

#[test]
fn bad_owner_groups_audiences_and_names_are_refused() {
    let bad =
        |spec: serde_json::Value, name: &str| principal(spec).spec.validate(name).unwrap_err();
    assert!(bad(serde_json::json!({ "ownerGroup": "a/b" }), "x").contains("ownerGroup"));
    assert!(bad(serde_json::json!({ "ownerGroup": "../x" }), "x").contains("ownerGroup"));
    assert!(
        bad(
            serde_json::json!({ "ownerGroup": "g", "audiences": ["trino", "trino"] }),
            "x"
        )
        .contains("audience")
    );
    assert!(
        bad(
            serde_json::json!({ "ownerGroup": "g", "audiences": [] }),
            "x"
        )
        .contains("audience")
    );
    for name in ["", "Pipeline", "1p", "p_", "p-", &"a".repeat(41)] {
        assert!(
            bad(serde_json::json!({ "ownerGroup": "g" }), name).contains("name"),
            "{name}"
        );
    }
}

#[test]
fn the_principal_crd_has_the_rule_the_short_name_and_no_secret_field() {
    let crd = ServicePrincipal::crd();
    assert_eq!(crd.spec.names.plural, "serviceprincipals");
    assert_eq!(
        crd.spec.names.short_names.as_deref(),
        Some(&["sp".to_string()][..])
    );
    let yaml = serde_yaml::to_string(&crd).unwrap();
    assert!(yaml.contains("each audience may appear once"));
    assert!(
        !yaml.contains("clientSecret") && !yaml.contains("password"),
        "no field holds a credential"
    );
}

fn catalog(spec: serde_json::Value) -> Catalog {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Catalog",
        "metadata": { "name": "finance", "namespace": "stardelt" },
        "spec": spec
    }))
    .expect("deserialize Catalog")
}

fn finance(patch: serde_json::Value) -> serde_json::Value {
    let mut spec = serde_json::json!({
        "lakehouseRef": { "name": "default" },
        "owner": "stardelt-finops",
        "grants": [
            { "group": "stardelt-finops", "verb": "browse" },
            { "group": "stardelt-analytics", "verb": "browse" },
            { "group": "stardelt-analytics", "verb": "select" }
        ]
    });
    for (k, v) in patch.as_object().unwrap() {
        if v.is_null() {
            spec.as_object_mut().unwrap().remove(k);
        } else {
            spec[k] = v.clone();
        }
    }
    spec
}

#[test]
fn a_catalog_parses_with_its_owner_grants_and_defaults() {
    let c = catalog(finance(serde_json::json!({})));
    assert_eq!(c.spec.owner, "stardelt-finops");
    assert_eq!(c.spec.grants.len(), 3);
    assert_eq!(c.spec.grants[2].verb, DataVerb::Select);
    assert!(
        !c.spec.managed_access,
        "managed access is off unless asked for"
    );
    assert!(c.spec.storage.is_none());
    assert!(c.spec.validate("finance").is_ok());
}

#[test]
fn a_catalog_may_name_its_own_bucket_prefix_and_credential() {
    let c = catalog(finance(serde_json::json!({
        "storage": { "bucket": "finance", "keyPrefix": "warehouse/finance",
                     "credentialSecretRef": { "name": "finance-s3-creds", "key": "identity-entry" } },
        "managedAccess": true
    })));
    let storage = c.spec.storage.as_ref().unwrap();
    assert_eq!(storage.bucket.as_deref(), Some("finance"));
    assert_eq!(
        storage.credential_secret_ref.as_ref().unwrap().key,
        "identity-entry"
    );
    assert!(c.spec.managed_access);
    assert!(c.spec.validate("finance").is_ok());
}

#[test]
fn names_that_are_not_sql_identifiers_or_are_reserved_are_refused() {
    let spec = catalog(finance(serde_json::json!({}))).spec;
    for name in [
        "",
        "Finance",
        "1fin",
        "fin-ance",
        "fin_ance",
        "fin.ance",
        &"a".repeat(41),
    ] {
        assert!(
            spec.validate(name).unwrap_err().contains("SQL identifier"),
            "{name}"
        );
    }
    for name in ["system", "information_schema", "memory", "tpch"] {
        assert!(spec.validate(name).is_err(), "{name}");
    }
}

#[test]
fn catalog_tags_are_validated() {
    let good = catalog(finance(serde_json::json!({
        "tags": ["pii", "domain=finance", "owner-team=ops"]
    })));
    assert!(good.spec.validate("finance").is_ok());

    for tag in ["Domain=finance", "domain=", "=finance", "a=b=c"] {
        let bad = catalog(finance(serde_json::json!({ "tags": [tag] })));
        assert!(
            bad.spec.validate("finance").is_err(),
            "tag {tag:?} must be refused"
        );
    }
    let duplicate = catalog(finance(serde_json::json!({
        "tags": ["pii", "pii"]
    })));
    assert!(
        duplicate
            .spec
            .validate("finance")
            .unwrap_err()
            .contains("unique")
    );
    let many: Vec<String> = (0..21).map(|i| format!("tag{i}")).collect();
    let too_many = catalog(finance(serde_json::json!({ "tags": many })));
    assert!(too_many.spec.validate("finance").is_err());

    let yaml = serde_yaml::to_string(&Catalog::crd()).unwrap();
    assert!(
        yaml.contains("!has(self.tags) || self.tags.all(t, self.tags.exists_one(u, u == t))"),
        "the CRD rule must admit a Catalog without spec.tags"
    );
    assert!(
        yaml.contains("maxLength: 65"),
        "the tags item must bound its length so the CEL uniqueness rule fits the API server's cost budget"
    );
}

#[test]
fn catalog_source_defaults_to_internal_and_validates_unchanged() {
    let c = catalog(finance(serde_json::json!({})));
    assert_eq!(c.spec.source, CatalogSource::Internal);
    assert!(c.spec.external.is_none());
    assert!(c.spec.validate("finance").is_ok());
}

#[test]
fn an_external_read_only_catalog_validates_with_read_grants() {
    let c = catalog(finance(serde_json::json!({
        "source": "external",
        "external": { "connectionRef": "prod-iceberg", "environment": "prod" },
        "grants": [
            { "group": "stardelt-analytics", "verb": "browse" },
            { "group": "stardelt-analytics", "verb": "select" },
            { "group": "stardelt-finops", "verb": "manage" }
        ]
    })));
    assert_eq!(c.spec.source, CatalogSource::External);
    let external = c.spec.external.as_ref().unwrap();
    assert_eq!(external.connection_ref, "prod-iceberg");
    assert!(external.read_only, "readOnly defaults to true");
    assert_eq!(external.environment.as_deref(), Some("prod"));
    assert!(c.spec.validate("finance").is_ok());
}

#[test]
fn external_catalog_rules_are_refused() {
    let cases: Vec<(&str, serde_json::Value, &str)> = vec![
        (
            "missing external",
            serde_json::json!({ "source": "external" }),
            "external catalogs must set spec.external with readOnly: true in v1",
        ),
        (
            "readOnly false",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "prod", "readOnly": false }
            }),
            "external catalogs must set spec.external with readOnly: true in v1",
        ),
        (
            "storage present",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "prod" },
                "storage": { "bucket": "finance" }
            }),
            "external catalogs must not set spec.storage",
        ),
        (
            "write grant",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "prod" },
                "grants": [
                    { "group": "stardelt-analytics", "verb": "browse" },
                    { "group": "stardelt-analytics", "verb": "write" }
                ]
            }),
            "external read-only catalogs cannot grant write or create",
        ),
        (
            "create grant",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "prod" },
                "grants": [ { "group": "stardelt-analytics", "verb": "create" } ]
            }),
            "external read-only catalogs cannot grant write or create",
        ),
        (
            "internal with external",
            serde_json::json!({
                "source": "internal",
                "external": { "connectionRef": "prod" }
            }),
            "spec.external is only valid when spec.source is external",
        ),
        (
            "connectionRef too long",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "a".repeat(64) }
            }),
            "external.connectionRef must be 1 to 63 lower-case letters, digits or dashes",
        ),
        (
            "connectionRef bad characters",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "prod_upper" }
            }),
            "external.connectionRef must be 1 to 63 lower-case letters, digits or dashes",
        ),
        (
            "connectionRef ends with a dash",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "prod-" }
            }),
            "external.connectionRef must be 1 to 63 lower-case letters, digits or dashes",
        ),
        (
            "environment too long",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "prod", "environment": "e".repeat(41) }
            }),
            "external.environment must be 1 to 40 lower-case letters, digits, `.`, `_` or `-`",
        ),
        (
            "environment bad start",
            serde_json::json!({
                "source": "external",
                "external": { "connectionRef": "prod", "environment": ".prod" }
            }),
            "external.environment must be 1 to 40 lower-case letters, digits, `.`, `_` or `-`",
        ),
    ];
    for (label, patch, expected) in cases {
        let c = catalog(finance(patch));
        let err = c.spec.validate("finance").unwrap_err();
        assert!(
            err.contains(expected),
            "{label}: expected `{expected}`, got `{err}`"
        );
    }

    let yaml = serde_yaml::to_string(&Catalog::crd()).unwrap();
    for text in [
        "message: 'external catalogs must set spec.external with readOnly: true in v1'",
        "rule: self.source != 'external' || (has(self.external) && self.external.readOnly == true)",
        "message: spec.external is only valid when spec.source is external",
        "rule: self.source == 'external' || !has(self.external)",
        "message: external catalogs must not set spec.storage",
        "rule: self.source != 'external' || !has(self.storage)",
        "message: external read-only catalogs cannot grant write or create",
        "rule: self.source != 'external' || self.grants.all(g, g.verb != 'write' && g.verb != 'create')",
    ] {
        assert!(yaml.contains(text), "the CRD must carry `{text}`");
    }
    assert!(
        yaml.contains("default: internal"),
        "source defaults to internal"
    );
    assert!(yaml.contains("readOnly:\n                    default: true"));
}

#[test]
fn catalog_supervision_defaults_to_sandbox_and_round_trips_every_tier() {
    let c = catalog(finance(serde_json::json!({})));
    assert_eq!(
        c.spec.supervision, None,
        "an omitted tier stays unset in the spec"
    );
    let json = serde_json::to_value(&c.spec).expect("serialises");
    assert!(json.get("supervision").is_none(), "None is skipped");

    for (tier, name) in [
        (CatalogSupervision::Sandbox, "sandbox"),
        (CatalogSupervision::Curated, "curated"),
        (CatalogSupervision::Production, "production"),
    ] {
        assert_eq!(tier.as_str(), name);
        let parsed: CatalogSupervision =
            serde_json::from_value(serde_json::json!(name)).expect("deserialises");
        assert_eq!(parsed, tier);
        let c = catalog(finance(serde_json::json!({ "supervision": name })));
        assert_eq!(c.spec.supervision, Some(tier));
        assert!(c.spec.validate("finance").is_ok());
    }
    assert!(serde_json::from_value::<CatalogSupervision>(serde_json::json!("strict")).is_err());

    let yaml = serde_yaml::to_string(&Catalog::crd()).unwrap();
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    let schema = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"]
        ["supervision"];
    assert_eq!(
        schema["enum"],
        serde_json::json!(["sandbox", "curated", "production", null])
    );
    assert_eq!(schema["nullable"], serde_json::json!(true));
    assert!(
        schema.get("default").is_none(),
        "an omitted tier stays unset so the legacy environment label can still decide"
    );
}

#[test]
fn a_duplicate_grant_and_a_climbing_prefix_are_refused() {
    let twice = catalog(finance(serde_json::json!({
        "grants": [ { "group": "g", "verb": "select" }, { "group": "g", "verb": "select" } ]
    })));
    assert!(
        twice
            .spec
            .validate("finance")
            .unwrap_err()
            .contains("twice")
    );
    // the same group may hold different verbs
    let two_verbs = catalog(finance(serde_json::json!({
        "grants": [ { "group": "g", "verb": "browse" }, { "group": "g", "verb": "select" } ]
    })));
    assert!(two_verbs.spec.validate("finance").is_ok());
    let climbing = catalog(finance(
        serde_json::json!({ "storage": { "keyPrefix": "a/../b" } }),
    ));
    assert!(
        climbing
            .spec
            .validate("finance")
            .unwrap_err()
            .contains("keyPrefix")
    );
}

#[test]
fn platform_instance_defaults_secrets_to_none() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": {}
    }))
    .expect("deserialize PlatformInstance");
    assert_eq!(
        pi.spec.secrets.mode,
        SecretsMode::None,
        "a CR without spec.secrets installs no secret store"
    );
}

#[test]
fn platform_instance_parses_the_secrets_mode() {
    let pi: PlatformInstance = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "PlatformInstance",
        "metadata": { "name": "cluster" },
        "spec": { "secrets": { "mode": "external" } }
    }))
    .expect("deserialize PlatformInstance");
    assert_eq!(pi.spec.secrets.mode, SecretsMode::External);
}

#[test]
fn there_is_no_use_verb_no_deny_and_no_credential_value_in_the_catalog_crd() {
    assert!(
        serde_json::from_value::<CatalogGrant>(serde_json::json!({ "group": "g", "verb": "use" }))
            .is_err()
    );
    assert!(
        serde_json::from_value::<CatalogGrant>(serde_json::json!({ "group": "g", "verb": "deny" }))
            .is_err()
    );
    let crd = Catalog::crd();
    assert_eq!(crd.spec.names.plural, "catalogs");
    let yaml = serde_yaml::to_string(&crd).unwrap();
    assert!(yaml.contains("each group may hold each verb once"));
    assert!(yaml.contains("credentialSecretRef"));
    assert!(
        !yaml.contains("secretKey:") && !yaml.contains("password"),
        "no field holds a credential"
    );
}

#[test]
fn catalog_maintenance_is_on_by_default_and_conservative() {
    let c: Catalog = serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "Catalog",
        "metadata": { "name": "finance", "namespace": "stardelt" },
        "spec": { "lakehouseRef": { "name": "default" }, "owner": "analytics" }
    }))
    .expect("deserialize Catalog");
    let m = &c.spec.maintenance;
    assert_eq!(m.schedule, "0 2 * * *");
    assert_eq!(m.optimize.file_size_threshold, "128MB");
    assert_eq!(m.optimize.min_small_files, 20);
    assert_eq!(m.expire_snapshots.retention, "7d");
    assert_eq!(m.remove_orphan_files.retention, "7d");
    assert!(m.exclude_tables.is_empty());
}

#[test]
fn catalog_maintenance_refuses_what_the_engine_refuses() {
    let mut m = MaintenanceSpec::default();
    assert!(m.validate().is_ok());

    m.optimize.min_small_files = 0;
    assert!(m.validate().unwrap_err().contains("minSmallFiles"));
    m.optimize.min_small_files = 20;

    m.expire_snapshots.retention = "6d".to_string();
    assert!(m.validate().unwrap_err().contains("at least 7d"));
    m.expire_snapshots.retention = "7d".to_string();

    m.remove_orphan_files.retention = "1d".to_string();
    assert!(m.validate().unwrap_err().contains("at least 7d"));
    m.remove_orphan_files.retention = "30d".to_string();

    assert!(m.validate().is_ok());
}

#[test]
fn catalog_parses_row_filters_and_column_masks_with_default_exempt_groups() {
    let c = catalog(finance(serde_json::json!({
        "rowFilters": [
            { "schema": "shop", "table": "customers",
              "expression": "country = 'de'", "groups": ["finops"],
              "description": "regional only" }
        ],
        "columnMasks": [
            { "schema": "shop", "table": "customers", "column": "email",
              "expression": "'redacted'", "groups": ["finops"],
              "exemptGroups": ["stardelt-admins", "auditors"] }
        ]
    })));
    assert!(c.spec.validate("finance").is_ok());
    let filter = &c.spec.row_filters[0];
    assert_eq!(filter.schema, "shop");
    assert_eq!(filter.table, "customers");
    assert_eq!(filter.expression, "country = 'de'");
    assert_eq!(filter.groups, vec!["finops".to_string()]);
    assert_eq!(filter.exempt_groups, vec!["stardelt-admins".to_string()]);
    assert_eq!(filter.description.as_deref(), Some("regional only"));
    let mask = &c.spec.column_masks[0];
    assert_eq!(mask.column, "email");
    assert_eq!(mask.exempt_groups, vec!["stardelt-admins", "auditors"]);
    let value = serde_json::to_value(&c).unwrap();
    assert_eq!(
        value["spec"]["rowFilters"][0]["exemptGroups"],
        serde_json::json!(["stardelt-admins"])
    );
    assert_eq!(value["spec"]["columnMasks"][0]["column"], "email");
}

#[test]
fn policy_expressions_accept_safe_predicates_and_masks() {
    for expression in [
        "country = 'de'",
        "region IN ('eu', 'uk') AND amount > 10",
        "lower(name) LIKE 'a%'",
        "CAST(amount AS VARCHAR) = '1'",
        "CASE WHEN active THEN id ELSE 0 END > 0",
        "date > DATE '2026-01-01'",
        "id IN (1, 2)",
        "name IS NOT NULL",
        "regexp_like(email, '@example.com')",
        "'O''Brien' = name",
    ] {
        assert!(
            validate_policy_expression(expression).is_ok(),
            "expected {expression:?} to be valid: {:?}",
            validate_policy_expression(expression)
        );
    }
}

#[test]
fn policy_expressions_refuse_injection_and_unknown_functions() {
    let long = "a".repeat(513);
    for (expression, needle) in [
        ("", "empty"),
        ("   ", "empty"),
        ("a; DROP TABLE x", "semicolon"),
        ("a -- comment", "SQL comment"),
        ("a /* comment */", "block comment"),
        ("a */", "block comment"),
        ("a \\ b", "backslash"),
        ("a $ b", "dollar sign"),
        ("a ` b", "backtick"),
        ("(a = 1", "unbalanced"),
        ("a = 1)", "unbalanced"),
        ("name = 'unclosed", "unclosed quote"),
        ("SELECT * FROM t", "SELECT"),
        ("delete from t", "DELETE"),
        ("current_user = 'x' OR EXECUTE('x')", "EXECUTE"),
        ("system.read_file('/etc/passwd')", "function"),
        ("unknown_fn(amount)", "not allowed"),
        ("caf\u{e9}", "ASCII"),
        (long.as_str(), "512"),
    ] {
        let problem = validate_policy_expression(expression)
            .expect_err(&format!("expected {expression:?} to be refused"));
        assert!(
            problem.to_lowercase().contains(&needle.to_lowercase()),
            "{expression:?}: {problem:?} should mention {needle:?}"
        );
    }
    // A qualified call must be refused even when its final name is allowlisted.
    assert!(
        validate_policy_expression("hive.lower(name)")
            .unwrap_err()
            .contains("qualified")
    );
}

#[test]
fn catalog_policy_validation_refuses_bad_groups_and_limits() {
    let policy = |patch: serde_json::Value| {
        let mut value = serde_json::json!({
            "schema": "shop", "table": "customers",
            "expression": "country = 'de'", "groups": ["finops"]
        });
        for (k, v) in patch.as_object().unwrap() {
            if v.is_null() {
                value.as_object_mut().unwrap().remove(k);
            } else {
                value[k] = v.clone();
            }
        }
        catalog(finance(serde_json::json!({ "rowFilters": [value] })))
    };
    let cases = [
        (
            serde_json::json!({ "groups": ["finops", "finops"] }),
            "listed twice",
        ),
        (
            serde_json::json!({ "exemptGroups": ["stardelt-admins", "stardelt-admins"] }),
            "listed twice",
        ),
        (
            serde_json::json!({ "groups": ["finops"], "exemptGroups": ["finops"] }),
            "cannot also be an exempt group",
        ),
        (serde_json::json!({ "groups": ["-bad"] }), "group"),
        (serde_json::json!({ "schema": "" }), "schema"),
        (serde_json::json!({ "table": "" }), "table"),
        (serde_json::json!({ "expression": "a; b" }), "semicolon"),
        (
            serde_json::json!({ "description": "x".repeat(501) }),
            "description",
        ),
    ];
    for (patch, needle) in cases {
        let error = policy(patch).spec.validate("finance").unwrap_err();
        assert!(error.contains(needle), "{error} should contain {needle}");
    }
    let mask = catalog(finance(serde_json::json!({
        "columnMasks": [{
            "schema": "shop", "table": "customers", "column": "",
            "expression": "'x'", "groups": []
        }]
    })));
    assert!(
        mask.spec
            .validate("finance")
            .unwrap_err()
            .contains("column")
    );
    let too_many_filters = catalog(finance(serde_json::json!({
        "rowFilters": (0..51).map(|_| serde_json::json!({
            "schema": "s", "table": "t", "expression": "a = 1", "groups": []
        })).collect::<Vec<_>>()
    })));
    assert!(
        too_many_filters
            .spec
            .validate("finance")
            .unwrap_err()
            .contains("50")
    );
    let too_many_masks = catalog(finance(serde_json::json!({
        "columnMasks": (0..101).map(|_| serde_json::json!({
            "schema": "s", "table": "t", "column": "c",
            "expression": "'x'", "groups": []
        })).collect::<Vec<_>>()
    })));
    assert!(
        too_many_masks
            .spec
            .validate("finance")
            .unwrap_err()
            .contains("100")
    );
    // An empty groups list is allowed: the rule reaches every non-exempt caller.
    assert!(
        policy(serde_json::json!({ "groups": [] }))
            .spec
            .validate("finance")
            .is_ok()
    );
}

#[test]
fn catalog_crd_publishes_policy_fields_and_cel_rules() {
    let yaml = serde_yaml::to_string(&Catalog::crd()).unwrap();
    for key in [
        "rowFilters",
        "columnMasks",
        "exemptGroups",
        "stardelt-admins",
        "groups and exemptGroups must be disjoint",
        "must not contain SQL comments",
        "must not contain forbidden SQL keywords",
    ] {
        assert!(yaml.contains(key), "the catalog CRD is missing {key}");
    }
    assert!(
        !yaml.contains("#50"),
        "CRD doc comments carry no issue number"
    );
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    let spec = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"];
    assert_eq!(spec["rowFilters"]["maxItems"], 50);
    assert_eq!(spec["columnMasks"]["maxItems"], 100);
    assert_eq!(
        spec["rowFilters"]["items"]["properties"]["expression"]["maxLength"],
        512
    );
}

#[test]
fn catalog_crd_carries_the_maintenance_defaults() {
    let yaml = serde_yaml::to_string(&Catalog::crd()).unwrap();
    for key in [
        "fileSizeThreshold",
        "minSmallFiles",
        "expireSnapshots",
        "removeOrphanFiles",
        "excludeTables",
    ] {
        assert!(yaml.contains(key), "the catalog CRD is missing {key}");
    }
    assert!(
        yaml.contains("0 2 * * *"),
        "the default schedule is in the schema"
    );
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    let maintenance = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]
        ["properties"]["maintenance"]["properties"];
    assert_eq!(
        maintenance["optimize"]["properties"]["minSmallFiles"]["minimum"],
        1.0
    );
    for field in ["expireSnapshots", "removeOrphanFiles"] {
        assert_eq!(
            maintenance[field]["properties"]["retention"]["pattern"], "^([7-9]|[1-9][0-9]+)d$",
            "{field} must refuse a retention under the engine's 7-day minimum"
        );
    }
}

fn warehouse(spec: serde_json::Value) -> SqlWarehouse {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "SqlWarehouse",
        "metadata": { "name": "big", "namespace": "stardelt" },
        "spec": spec
    }))
    .expect("deserialize SqlWarehouse")
}

#[test]
fn a_warehouse_defaults_to_a_small_class_that_is_not_the_default_one() {
    let w = warehouse(serde_json::json!({ "lakehouseRef": { "name": "default" } }));
    assert_eq!(w.spec.size, WarehouseSize::Small);
    assert!(!w.spec.default);
    assert!(w.spec.grants.is_empty() && w.spec.concurrency.is_none());
    assert_eq!((w.spec.min_workers, w.spec.max_workers), (1, 1));
    assert!(w.spec.auto_stop.is_none());
    assert!(w.spec.validate("big").is_ok());
}

#[test]
fn a_warehouse_scales_only_when_its_contract_allows_it() {
    let scale = |fields: serde_json::Value| {
        let mut spec = serde_json::json!({ "lakehouseRef": { "name": "default" } });
        let object = spec.as_object_mut().expect("an object");
        for (key, value) in fields.as_object().expect("an object") {
            object.insert(key.clone(), value.clone());
        }
        warehouse(spec)
    };
    let zero = scale(serde_json::json!({ "minWorkers": 0 }));
    assert!(
        zero.spec
            .validate("big")
            .unwrap_err()
            .contains("needs autoStop")
    );
    let idle = scale(serde_json::json!({
        "autoStop": "15m", "minWorkers": 0, "maxWorkers": 2
    }));
    assert_eq!((idle.spec.min_workers, idle.spec.max_workers), (0, 2));
    assert!(idle.spec.validate("big").is_ok());
    for spec in [
        serde_json::json!({ "minWorkers": 5, "maxWorkers": 2 }),
        serde_json::json!({ "minWorkers": 11 }),
        serde_json::json!({ "maxWorkers": 0 }),
        serde_json::json!({ "autoStop": "15s" }),
        serde_json::json!({ "autoStop": "0m" }),
        serde_json::json!({ "autoStop": "25h" }),
        serde_json::json!({ "autoStop": "soon" }),
    ] {
        assert!(scale(spec.clone()).spec.validate("big").is_err(), "{spec}");
    }
    assert_eq!(idle_minutes("15m"), Some(15));
    assert_eq!(idle_minutes("2h"), Some(120));
    assert_eq!(idle_minutes("24h"), Some(1440));
    assert_eq!(idle_minutes("25h"), None);
}

#[test]
fn the_sqlwarehouse_crd_carries_the_scale_contract() {
    let yaml = serde_yaml::to_string(&SqlWarehouse::crd()).unwrap();
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    let spec = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"]["properties"];
    assert_eq!(spec["autoStop"]["pattern"], "^([1-9][0-9]*)(m|h)$");
    assert_eq!(spec["minWorkers"]["default"], 1.0);
    assert_eq!(spec["minWorkers"]["minimum"], 0.0);
    assert_eq!(spec["maxWorkers"]["default"], 1.0);
    assert_eq!(spec["maxWorkers"]["minimum"], 1.0);
    let status = &crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["status"]["properties"];
    assert_eq!(status["scale"]["properties"]["phase"]["type"], "string");
    assert_eq!(
        status["scale"]["properties"]["queriesInFlight"]["type"],
        "integer"
    );
}

#[test]
fn a_warehouse_parses_overrides_grants_and_scheduling_names() {
    let w = warehouse(serde_json::json!({
        "lakehouseRef": { "name": "default" }, "displayName": "Large (analytics)", "size": "large", "default": true,
        "concurrency": { "running": 4, "queued": 20, "memoryShare": "40%", "scheduling": "weighted_fair" },
        "grants": [ { "group": "stardelt-analytics" }, { "group": "stardelt-admins" } ]
    }));
    assert_eq!(w.spec.size, WarehouseSize::Large);
    let c = w.spec.concurrency.as_ref().unwrap();
    assert_eq!((c.running, c.queued), (Some(4), Some(20)));
    assert_eq!(c.scheduling, Some(WarehouseScheduling::WeightedFair));
    assert_eq!(c.memory_share.as_deref(), Some("40%"));
    assert!(w.spec.default && w.spec.grants.len() == 2);
    assert!(w.spec.validate("big").is_ok());
}

#[test]
fn names_duplicate_groups_and_out_of_range_caps_are_refused() {
    let base = warehouse(serde_json::json!({ "lakehouseRef": { "name": "default" } })).spec;
    for name in ["", "Big", "1big", "big_", "big-", &"a".repeat(41)] {
        assert!(base.validate(name).is_err(), "{name}");
    }
    let twice = warehouse(serde_json::json!({
        "lakehouseRef": { "name": "default" }, "grants": [ { "group": "g" }, { "group": "g" } ]
    }));
    assert!(twice.spec.validate("big").unwrap_err().contains("twice"));
    for (running, queued) in [(0, 1), (101, 1), (1, -1), (1, 10001)] {
        let w = warehouse(serde_json::json!({
            "lakehouseRef": { "name": "default" }, "concurrency": { "running": running, "queued": queued }
        }));
        assert!(w.spec.validate("big").is_err(), "{running}/{queued}");
    }
}

fn spark_spec_schema() -> serde_json::Value {
    let yaml = serde_yaml::to_string(&SparkCluster::crd()).unwrap();
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"].clone()
}

fn agent_pod_spec_schema() -> serde_json::Value {
    let yaml = serde_yaml::to_string(&AgentPod::crd()).unwrap();
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"].clone()
}

fn cel_rules(schema: &serde_json::Value) -> Vec<(String, String)> {
    schema["x-kubernetes-validations"]
        .as_array()
        .into_iter()
        .flatten()
        .map(|r| {
            (
                r["rule"].as_str().unwrap_or_default().to_string(),
                r["message"].as_str().unwrap_or_default().to_string(),
            )
        })
        .collect()
}

fn has_cel_rule(schema: &serde_json::Value, rule: &str, message: &str) -> bool {
    cel_rules(schema)
        .iter()
        .any(|(r, m)| r.as_str() == rule && m.as_str() == message)
}

fn spark_cluster(spec: serde_json::Value) -> SparkCluster {
    serde_json::from_value(serde_json::json!({
        "apiVersion": "stardelt.io/v1alpha1",
        "kind": "SparkCluster",
        "metadata": { "name": "shared", "namespace": "stardelt" },
        "spec": spec
    }))
    .expect("deserialize SparkCluster")
}

fn minimal_spark_spec() -> serde_json::Value {
    serde_json::json!({ "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12" })
}

#[test]
fn a_spark_cluster_defaults_to_small_stopped_and_a_one_hour_idle_stop() {
    let c = spark_cluster(minimal_spark_spec());
    assert_eq!(c.spec.size, SparkClusterSize::Small);
    assert_eq!(c.spec.state, SparkClusterState::Stopped);
    assert_eq!(c.spec.idle_stop_minutes, 60);
    assert!(c.spec.env.is_empty() && c.spec.spark_conf.is_empty());
    assert!(c.spec.validate("analytics").is_ok());
    assert_eq!(SparkCluster::crd().spec.names.plural, "sparkclusters");
}

#[test]
fn a_spark_cluster_owner_is_exactly_one_group_or_user() {
    for owner in [
        serde_json::json!({ "group": "analytics", "user": "ada" }),
        serde_json::json!({}),
    ] {
        let c = spark_cluster(serde_json::json!({
            "owner": owner, "runtime": "spark-4.0-py3.12"
        }));
        assert!(
            c.spec
                .validate("analytics")
                .unwrap_err()
                .contains("owner.group and owner.user"),
            "{owner}"
        );
    }
    assert!(has_cel_rule(
        &spark_spec_schema(),
        "has(self.owner.group) != has(self.owner.user)",
        "set exactly one of owner.group and owner.user"
    ));
    let one_person = spark_cluster(serde_json::json!({
        "owner": { "user": "ada" }, "runtime": "spark-4.0-py3.12"
    }));
    assert!(one_person.spec.validate("ada-spark").is_ok());
}

#[test]
fn a_group_whose_driver_service_account_is_invalid_is_refused() {
    for (group, sa) in [
        ("Visitors", "spark-cluster-driver-Visitors"),
        ("team_a", "spark-cluster-driver-team_a"),
        ("team.", "spark-cluster-driver-team."),
    ] {
        let c = spark_cluster(serde_json::json!({
            "owner": { "group": group }, "runtime": "spark-4.0-py3.12"
        }));
        let err = c.spec.validate("analytics").unwrap_err();
        assert!(err.contains(sa), "{group}: {err}");
        assert!(
            err.contains("not a valid Kubernetes name"),
            "{group}: {err}"
        );
    }
    for group in ["analytics", "data-team", "team42"] {
        let c = spark_cluster(serde_json::json!({
            "owner": { "group": group }, "runtime": "spark-4.0-py3.12"
        }));
        assert!(c.spec.validate("analytics").is_ok(), "{group}");
    }
    // The API server has no per-label length limit: a 64-character group makes an
    // 85-character name it accepts (`create serviceaccount … --dry-run=server`).
    let c = spark_cluster(serde_json::json!({
        "owner": { "group": "a".repeat(64) }, "runtime": "spark-4.0-py3.12"
    }));
    assert!(
        c.spec.validate("analytics").is_ok(),
        "a 64-character group is accepted"
    );
}

#[test]
fn spark_cluster_viewers_are_optional_group_names() {
    let schema = spark_spec_schema();
    let viewers = &schema["properties"]["viewers"];
    assert_eq!(viewers["type"], "array");
    assert_eq!(viewers["maxItems"], 16);
    assert_eq!(viewers["items"]["type"], "string");
    assert_eq!(viewers["items"]["maxLength"], 64);
    assert_eq!(
        viewers["items"]["pattern"],
        schema["properties"]["owner"]["properties"]["group"]["pattern"],
        "a viewer is a group name, exactly as the owner group is"
    );
    assert!(
        !schema["required"]
            .as_array()
            .is_some_and(|required| required.iter().any(|key| key == "viewers")),
        "viewers is optional"
    );

    let empty = spark_cluster(minimal_spark_spec());
    assert!(
        !serde_json::to_value(&empty.spec)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("viewers"),
        "an empty viewers list is left out of the spec"
    );
    let mut two = empty;
    two.spec.viewers = vec!["analytics".into(), "visitors".into()];
    assert_eq!(
        serde_json::to_value(&two.spec).unwrap()["viewers"],
        serde_json::json!(["analytics", "visitors"])
    );
}

#[test]
fn spark_cluster_validation_rejects_a_bad_viewer() {
    let mut bad = spark_cluster(minimal_spark_spec());
    bad.spec.viewers = vec!["visitors".into(), "bad group!".into()];
    assert_eq!(
        bad.spec.validate("shared").unwrap_err(),
        "viewers holds `bad group!`, which is not a group name"
    );

    let mut many = spark_cluster(minimal_spark_spec());
    many.spec.viewers = vec!["visitors".into(); 17];
    assert_eq!(
        many.spec.validate("shared").unwrap_err(),
        "viewers holds at most 16 groups"
    );

    let mut good = spark_cluster(minimal_spark_spec());
    good.spec.viewers = vec!["visitors".into()];
    assert_eq!(good.spec.validate("shared"), Ok(()));
}

#[test]
fn a_spark_image_must_be_pinned_by_digest() {
    let unpinned = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
        "image": "ghcr.io/stardelt/spark:4.0"
    }));
    assert!(
        unpinned
            .spec
            .validate("analytics")
            .unwrap_err()
            .contains("pin the image by digest")
    );
    assert!(
        has_cel_rule(
            &spark_spec_schema(),
            "!has(self.image) || self.image.contains('@sha256:')",
            "pin the image by digest"
        ),
        "the CRD schema must refuse an image without a digest"
    );
    let pinned = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
        "image": "ghcr.io/stardelt/spark@sha256:0123456789abcdef"
    }));
    assert!(pinned.spec.validate("analytics").is_ok());
}

#[test]
fn spark_conf_keys_the_platform_manages_are_refused() {
    for key in [
        "spark.kubernetes.authenticate.driver.serviceAccountName",
        "spark.kubernetes.namespace",
        "spark.driver.serviceAccount",
        "spark.hadoop.fs.s3a.access.key",
        "spark.hadoop.fs.s3a.secret.key",
        "spark.sql.catalog.lakekeeper.credential",
        "spark.sql.catalog.lakekeeper.token",
    ] {
        let c = spark_cluster(serde_json::json!({
            "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
            "sparkConf": { (key): "x" }
        }));
        assert_eq!(
            c.spec.validate("analytics").unwrap_err(),
            format!("sparkConf key {key} is managed by the platform"),
            "{key}"
        );
    }
    let allowed = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
        "sparkConf": { "spark.sql.shuffle.partitions": "200" }
    }));
    assert!(allowed.spec.validate("analytics").is_ok());
}

#[test]
fn any_cluster_may_run_without_an_idle_stop() {
    let c = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
        "idleStopMinutes": 0
    }));
    assert!(c.spec.validate("mobility").is_ok());
}

#[test]
fn a_duplicate_spark_env_name_is_refused() {
    let c = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
        "env": [
            { "name": "ETL_HOME", "value": "/opt/etl" },
            { "name": "ETL_HOME", "value": "/var/etl" }
        ]
    }));
    assert!(
        c.spec
            .validate("analytics")
            .unwrap_err()
            .contains("ETL_HOME")
    );
    assert!(has_cel_rule(
        &spark_spec_schema(),
        "!has(self.env) || self.env.all(e, self.env.exists_one(f, f.name == e.name))",
        "each env var name may appear once in env"
    ));
}

#[test]
fn a_spark_spec_without_env_is_admitted() {
    let c = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12"
    }));
    assert!(c.spec.validate("analytics").is_ok());
    assert!(c.spec.env.is_empty());
    assert!(has_cel_rule(
        &spark_spec_schema(),
        "!has(self.env) || self.env.all(e, self.env.exists_one(f, f.name == e.name))",
        "each env var name may appear once in env"
    ));
}

#[test]
fn a_spark_env_var_is_a_value_or_a_connection_key() {
    let both = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
        "env": [ { "name": "PG_PASSWORD", "value": "x",
                   "connectionRef": { "name": "pg", "key": "password" } } ]
    }));
    assert!(
        both.spec
            .validate("analytics")
            .unwrap_err()
            .contains("exactly one of value and connectionRef")
    );
    let env_items = &spark_spec_schema()["properties"]["env"]["items"];
    assert!(has_cel_rule(
        env_items,
        "has(self.value) != has(self.connectionRef)",
        "set exactly one of value and connectionRef"
    ));
    let referenced = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
        "env": [ { "name": "PG_PASSWORD",
                   "connectionRef": { "name": "pg", "key": "password" } } ]
    }));
    assert!(referenced.spec.validate("analytics").is_ok());
    let var = &referenced.spec.env[0];
    assert_eq!(var.connection_ref.as_ref().unwrap().name, "pg");
}

#[test]
fn spark_cluster_round_trips_camel_case() {
    let c = spark_cluster(serde_json::json!({
        "owner": { "group": "analytics" }, "runtime": "spark-4.0-py3.12",
        "displayName": "Analytics Spark", "maxExecutors": 4,
        "idleStopMinutes": 30, "state": "Running",
        "viewers": ["visitors"]
    }));
    let json = serde_json::to_value(&c.spec).expect("serialises");
    for key in ["displayName", "maxExecutors", "idleStopMinutes"] {
        assert!(json.get(key).is_some(), "{key} must be camelCase");
    }
    assert_eq!(c.spec.state, SparkClusterState::Running);
    assert_eq!(c.spec.max_executors, Some(4));
    assert_eq!(c.spec.idle_stop_minutes, 30);
    assert_eq!(c.spec.viewers, vec!["visitors".to_string()]);
}

#[test]
fn the_example_manifest_deserialises_and_validates() {
    let yaml = include_str!("../../../examples/platforminstance-external-entra.yaml");
    let instance: PlatformInstance =
        serde_yaml::from_str(yaml).expect("the documentation example parses");
    assert_eq!(instance.spec.identity.mode, IdentityMode::External);
    assert_eq!(instance.spec.identity.provider, IdentityProvider::Entra);
    crate::identity::validate(&instance.spec).expect("the documentation example validates");
}

#[test]
fn unknown_sizes_and_scheduling_names_do_not_parse() {
    for spec in [
        serde_json::json!({ "lakehouseRef": { "name": "d" }, "size": "2x-small" }),
        serde_json::json!({ "lakehouseRef": { "name": "d" }, "concurrency": { "scheduling": "round-robin" } }),
    ] {
        assert!(serde_json::from_value::<SqlWarehouseSpec>(spec).is_err());
    }
    let crd = SqlWarehouse::crd();
    assert_eq!(crd.spec.names.plural, "sqlwarehouses");
    let yaml = serde_yaml::to_string(&crd).unwrap();
    assert!(yaml.contains("each group may appear once in grants"));
    assert!(yaml.contains("weighted_fair"));
}

#[test]
fn stream_app_defaults_are_spark_merge_json() {
    let spec: StreamAppSpec = serde_json::from_value(serde_json::json!({
        "source": { "connectionRef": "kafka", "topic": "pegelonline.measurements" },
        "sink": {
            "catalog": "shared",
            "table": "gold.pegelonline_hourly",
            "mergeKeys": ["station_uuid", "measured_at"]
        }
    }))
    .expect("minimal stream deserialises");
    assert!(matches!(spec.engine, StreamEngine::Spark));
    assert!(matches!(spec.sink.mode, SinkMode::Merge));
    assert!(matches!(spec.source.format, StreamFormat::Json));
    assert!(matches!(spec.restart_policy, StreamRestartPolicy::Always));
}

fn stream_app_spec_schema() -> serde_json::Value {
    let yaml = serde_yaml::to_string(&StreamApp::crd()).unwrap();
    let crd: serde_json::Value = serde_yaml::from_str(&yaml).unwrap();
    crd["spec"]["versions"][0]["schema"]["openAPIV3Schema"]["properties"]["spec"].clone()
}

fn minimal_stream_spec(
    topic: &str,
    table: &str,
    mode: SinkMode,
    merge_keys: Vec<&str>,
) -> StreamAppSpec {
    serde_json::from_value(serde_json::json!({
        "source": { "connectionRef": "kafka", "topic": topic },
        "sink": {
            "catalog": "shared",
            "table": table,
            "mode": mode,
            "mergeKeys": merge_keys
        }
    }))
    .expect("stream spec parses")
}

#[test]
fn stream_app_deletion_policy_defaults_to_retain() {
    let spec = minimal_stream_spec("orders.v1", "sales.orders", SinkMode::Merge, vec!["id"]);
    assert_eq!(
        spec.deletion_policy,
        DeletionPolicy::Retain,
        "a stream must keep its source topic unless deletion is opted into (D18)"
    );
}

#[test]
fn stream_app_parses_deletion_policy_delete() {
    let spec: StreamAppSpec = serde_json::from_value(serde_json::json!({
        "source": { "connectionRef": "kafka", "topic": "orders.v1" },
        "sink": {
            "catalog": "shared",
            "table": "sales.orders",
            "mode": "merge",
            "mergeKeys": ["id"]
        },
        "deletionPolicy": "Delete"
    }))
    .expect("stream spec parses");
    assert_eq!(spec.deletion_policy, DeletionPolicy::Delete);
    assert_eq!(
        serde_json::to_value(spec.deletion_policy).expect("serialize policy"),
        serde_json::json!("Delete"),
        "the YAML value is PascalCase, like PV reclaim policies"
    );
}

#[test]
fn stream_app_schema_carries_the_deletion_policy_enum() {
    let schema = stream_app_spec_schema();
    let mut values: Vec<&str> = schema["properties"]["deletionPolicy"]["enum"]
        .as_array()
        .expect("deletionPolicy is an enum in the schema")
        .iter()
        .map(|value| value.as_str().expect("enum values are strings"))
        .collect();
    values.sort_unstable();
    assert_eq!(values, ["Delete", "Retain"]);
}

#[test]
fn stream_app_viewers_are_optional_group_names() {
    let schema = stream_app_spec_schema();
    let viewers = &schema["properties"]["viewers"];
    assert_eq!(viewers["type"], "array");
    assert_eq!(viewers["maxItems"], 16);
    assert_eq!(viewers["items"]["type"], "string");
    assert_eq!(viewers["items"]["maxLength"], 64);
    assert_eq!(
        viewers["items"]["pattern"], schema["properties"]["ownerGroup"]["pattern"],
        "a viewer is a group name, exactly as the owner group is"
    );
    let required = schema["required"].as_array().cloned().unwrap_or_default();
    assert!(
        !required.iter().any(|name| name == "viewers"),
        "viewers is not required"
    );

    let empty = minimal_stream_spec(
        "pegelonline.measurements",
        "gold.pegelonline_hourly",
        SinkMode::Merge,
        vec!["station_uuid"],
    );
    assert!(
        !serde_json::to_value(&empty)
            .unwrap()
            .as_object()
            .unwrap()
            .contains_key("viewers"),
        "an empty viewers list is left out of the spec"
    );
}

#[test]
fn stream_app_validation_rejects_a_bad_viewer() {
    let mut spec = minimal_stream_spec(
        "pegelonline.measurements",
        "gold.pegelonline_hourly",
        SinkMode::Merge,
        vec!["station_uuid"],
    );
    spec.viewers = vec!["visitors".into(), "not a group".into()];
    assert!(spec.validate("pegelonline").is_err());

    spec.viewers = (0..17).map(|i| format!("group{i}")).collect();
    assert!(spec.validate("pegelonline").is_err());

    spec.viewers = vec!["visitors".into()];
    assert!(spec.validate("pegelonline").is_ok());
    spec.viewers = vec![];
    assert!(spec.validate("pegelonline").is_ok());
}

#[test]
fn stream_app_validation_rejects_a_bad_topic() {
    let spec = minimal_stream_spec(
        "a/b",
        "gold.pegelonline_hourly",
        SinkMode::Merge,
        vec!["station_uuid"],
    );
    assert!(spec.validate("pegel").is_err());
}

#[test]
fn stream_app_merge_without_keys_is_refused() {
    let spec = minimal_stream_spec(
        "pegelonline.measurements",
        "gold.pegelonline_hourly",
        SinkMode::Merge,
        vec![],
    );
    assert!(spec.validate("pegel").is_err());
}

#[test]
fn stream_app_append_with_keys_is_refused() {
    let spec = minimal_stream_spec(
        "pegelonline.measurements",
        "gold.pegelonline_hourly",
        SinkMode::Append,
        vec!["station_uuid"],
    );
    assert!(spec.validate("pegel").is_err());
}

#[test]
fn stream_app_rejects_a_table_without_a_schema() {
    let spec = minimal_stream_spec(
        "pegelonline.measurements",
        "orders",
        SinkMode::Merge,
        vec!["id"],
    );
    assert!(spec.validate("pegel").is_err());
}

#[test]
fn stream_app_round_trips_camel_case() {
    let mut spec = minimal_stream_spec(
        "pegelonline.measurements",
        "gold.pegelonline_hourly",
        SinkMode::Merge,
        vec!["station_uuid"],
    );
    spec.viewers = vec!["visitors".into()];
    let json = serde_json::to_value(&spec).expect("serialises");
    assert!(json.get("source").unwrap().get("connectionRef").is_some());
    assert!(json.get("sink").unwrap().get("mergeKeys").is_some());
    assert!(json.get("restartPolicy").is_some());
    assert_eq!(json["viewers"], serde_json::json!(["visitors"]));
    // checkpointPrefix and ownerGroup/runAs are absent (skipped when None/empty)
    assert!(json.get("sink").unwrap().get("checkpointPrefix").is_none());
    assert!(json.get("ownerGroup").is_none());
    assert!(json.get("runAs").is_none());
}

#[test]
fn stream_app_without_source_connection_ref_deserialises_to_none() {
    let spec: StreamAppSpec = serde_json::from_value(serde_json::json!({
        "source": { "topic": "pegelonline.measurements" },
        "sink": {
            "catalog": "shared",
            "table": "gold.pegelonline_hourly",
            "mergeKeys": ["station_uuid"]
        }
    }))
    .expect("stream without connectionRef deserialises");
    assert_eq!(spec.source.connection_ref, None);
}

#[test]
fn stream_app_with_source_connection_ref_keeps_it() {
    let spec: StreamAppSpec = serde_json::from_value(serde_json::json!({
        "source": { "connectionRef": "kafka-bus", "topic": "pegelonline.measurements" },
        "sink": {
            "catalog": "shared",
            "table": "gold.pegelonline_hourly",
            "mergeKeys": ["station_uuid"]
        }
    }))
    .expect("stream with connectionRef deserialises");
    assert_eq!(spec.source.connection_ref.as_deref(), Some("kafka-bus"));
}

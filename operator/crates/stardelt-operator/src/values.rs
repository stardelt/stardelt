//! Per-component Helm values: golden defaults, external documents, inline
//! overrides, and the deterministic merge order between them.
//!
//! This module is pure on purpose — fetching a ConfigMap/Secret happens in the
//! controller, which hands the raw document to [`parse_values_document`]. That
//! keeps every merge rule unit-testable without a cluster.
//!
//! Merge order per component, later wins:
//!
//! 1. the operator's golden defaults ([`golden_values`]),
//! 2. `spec.valuesFrom` (external YAML document),
//! 3. `spec.values` (free-form YAML inline in the CR),
//! 4. `spec.set` (passed to Helm as `--set`, which Helm always applies last).

use serde_json::{Map, Value};

use crate::crd::Profile;

/// Golden Helm values for one component: the curated settings that cannot be
/// left to chart defaults without breaking the stack.
///
/// Mirrors the cluster-independent subset of `stardelt-platform/helm-values/`
/// (the platform repo stays the source of truth for the pins). The curated
/// values, with their rationale, live in `values/*.yaml`; components without
/// curated values get an empty document, and every key can be overridden from
/// the CR.
pub fn golden_values(component: &str) -> Value {
    match component {
        "trino" => serde_yaml::from_str(include_str!("../values/trino.yaml"))
            .expect("values/trino.yaml is not valid YAML"),
        "lakekeeper" => serde_yaml::from_str(include_str!("../values/lakekeeper.yaml"))
            .expect("values/lakekeeper.yaml is not valid YAML"),
        // Sign-in goes through the platform IdP, exactly like
        // stardelt-platform/helm-values/jupyterhub.yaml: the hub reads the identity
        // contract (ConfigMap stardelt-identity, Secret stardelt-oidc-clients) of
        // its own namespace. There is no shared-password login.
        //
        // The curated values live in `values/jupyterhub.yaml` (wave 4, #101); the
        // only code-built part is the OIDC snippet, which the file deliberately
        // omits and this arm injects.
        "jupyterhub" => {
            let mut values: Value = serde_yaml::from_str(include_str!("../values/jupyterhub.yaml"))
                .expect("values/jupyterhub.yaml is not valid YAML");
            values["hub"]["extraConfig"]["10-oidc"] =
                Value::String(include_str!("jupyterhub_oidc.py").into());
            // PodSecurity "restricted" for the spawned notebook (platform#1237): the chart has no
            // value for the container's securityContext, so the hub's KubeSpawner gets it through
            // `extra_container_config`. Same snippet as stardelt-platform/helm-values/jupyterhub.yaml,
            // `hub.extraConfig["22-restricted"]`.
            values["hub"]["extraConfig"]["22-restricted"] =
                Value::String(include_str!("jupyterhub_restricted.py").into());
            // Who a notebook pod belongs to (internal#161 slice 4c, platform#809): the
            // platform's `hub.extraConfig["26-spark-labels"]`, so a per-SparkCluster
            // policy admits exactly the owner's pods in both install paths (D44).
            values["hub"]["extraConfig"]["26-spark-labels"] =
                Value::String(include_str!("jupyterhub_labels.py").into());
            values
        }
        "seaweedfs" => serde_yaml::from_str(include_str!("../values/seaweedfs.yaml"))
            .expect("values/seaweedfs.yaml is not valid YAML"),
        // The `pipelines` pillar: the platform's helm-values/airflow.yaml with short in-cluster
        // addresses and no Reloader annotation (see the header of the file).
        "airflow" => serde_yaml::from_str(include_str!("../values/airflow.yaml"))
            .expect("values/airflow.yaml is not valid YAML"),
        // The `dashboards` pillar: the platform's helm-values/superset.yaml with short in-cluster
        // addresses. The analyst-role and nova-user scripts are injected from src/ because the
        // chart mounts `extraConfigs` as a ConfigMap and the init Job runs what is there, exactly
        // like the platform's `--set-file` in its Makefile. The OIDC/login snippet is injected
        // here because it is a Python file, like `jupyterhub_oidc.py`.
        "superset" => {
            let mut values: Value = serde_yaml::from_str(include_str!("../values/superset.yaml"))
                .expect("values/superset.yaml is not valid YAML");
            values["configOverrides"]["oauth"] =
                Value::String(include_str!("superset_oidc.py").into());
            values["extraConfigs"]["superset-analyst-role.py"] =
                Value::String(include_str!("superset_analyst_role.py").into());
            values["extraConfigs"]["superset-nova-user.py"] =
                Value::String(include_str!("superset_nova_user.py").into());
            values
        }
        // The catalog's permission store (O5): the platform's helm-values/openfga.yaml, verbatim —
        // it has no namespace-qualified address (the DSN comes from Secret `openfga-pg-app`).
        "openfga" => serde_yaml::from_str(include_str!("../values/openfga.yaml"))
            .expect("values/openfga.yaml is not valid YAML"),
        // The CNPG operator and its barman-cloud plugin: the platform's helm-values/cnpg.yaml and
        // helm-values/barman-cloud.yaml, pins only (stardelt-platform#1615, D44). The chart version
        // pins the chart, not the image; the barman sidecar is injected into every instance pod.
        "cnpg" => serde_yaml::from_str(include_str!("../values/cnpg.yaml"))
            .expect("values/cnpg.yaml is not valid YAML"),
        "barman-cloud" => serde_yaml::from_str(include_str!("../values/barman-cloud.yaml"))
            .expect("values/barman-cloud.yaml is not valid YAML"),
        // The secrets contract (decision D23): External Secrets Operator, verbatim from
        // stardelt-platform/helm-values/external-secrets.yaml — its three workloads are small and the
        // resource requests are the platform's.
        "external-secrets" => serde_yaml::from_str(include_str!("../values/external-secrets.yaml"))
            .expect("values/external-secrets.yaml is not valid YAML"),
        // The sandbox secret store (decision D23, platform mode): the platform's
        // helm-values/openbao.yaml verbatim — standalone on one volume, auto-unseal by the static key
        // in Secret openbao-seal-key, audit to stdout.
        "openbao" => serde_yaml::from_str(include_str!("../values/openbao.yaml"))
            .expect("values/openbao.yaml is not valid YAML"),
        "kafka" => serde_yaml::from_str(include_str!("../values/kafka.yaml"))
            .expect("values/kafka.yaml is not valid YAML"),
        "spark-operator" => serde_yaml::from_str(include_str!("../values/spark-operator.yaml"))
            .expect("values/spark-operator.yaml is not valid YAML"),
        _ => Value::Object(Map::new()),
    }
}

/// Values layered over a component when the platform has an identity provider. The
/// controller decides that from the cluster (ConfigMap `stardelt-identity` and Trino's key
/// material); the file itself lives next to the golden values so the platform's
/// `helm-values/trino-identity.yaml` and this one can be diffed by eye.
pub fn identity_values(component: &str) -> Value {
    match component {
        "trino" => serde_yaml::from_str(include_str!("../values/trino-identity.yaml"))
            .expect("values/trino-identity.yaml is not valid YAML"),
        // Superset's datasources move to the public Trino host, which exists only with an IdP.
        "superset" => serde_yaml::from_str(include_str!("../values/superset-identity.yaml"))
            .expect("values/superset-identity.yaml is not valid YAML"),
        // The catalog authenticates (twin of platform/helm-values/lakekeeper.yaml:501-529) and
        // trusts Trino's trusted-engine audience. Merged last, so a CR cannot undo it.
        "lakekeeper" => serde_yaml::from_str(include_str!("../values/lakekeeper-identity.yaml"))
            .expect("values/lakekeeper-identity.yaml is not valid YAML"),
        _ => Value::Object(Map::new()),
    }
}

/// Values that exist only with the streaming pillar (D42): the demo Airflow DAGs publish to the
/// bus. Empty `kafka.bootstrap` in the golden file renders no `PEGELONLINE_KAFKA_BOOTSTRAP`, so a
/// platform without the pillar never points a task at a Service that does not exist.
pub fn streaming_values(component: &str) -> Value {
    match component {
        "airflow" => serde_json::json!({"kafka": {"bootstrap": "kafka-kafka-bootstrap:9092"}}),
        _ => Value::Object(Map::new()),
    }
}

/// Replace every `__BASE_DOMAIN__` in the strings of a values document. The identity overlays
/// are checked-in files and cannot read `spec.baseDomain`; `identity_checklist.rs` uses the
/// same placeholder for its commands.
pub fn substitute_base_domain(values: &mut Value, domain: &str) {
    match values {
        Value::String(text) => *text = text.replace("__BASE_DOMAIN__", domain),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| substitute_base_domain(item, domain)),
        Value::Object(map) => map
            .values_mut()
            .for_each(|item| substitute_base_domain(item, domain)),
        _ => {}
    }
}

/// Replace `__ISSUER_URL__`, the identity contract's `issuerUrl`, in a values document. The
/// overlay is a checked-in file, so the issuer — install-time state — arrives this way.
pub fn substitute_issuer(values: &mut Value, issuer: &str) {
    match values {
        Value::String(text) => *text = text.replace("__ISSUER_URL__", issuer),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| substitute_issuer(item, issuer)),
        Value::Object(map) => map
            .values_mut()
            .for_each(|item| substitute_issuer(item, issuer)),
        _ => {}
    }
}

/// Replace every `__NAMESPACE__` in the strings of a values document. The values files are static
/// but `spec.namespace` is not (operator#37), so an in-cluster address that must follow the
/// namespace carries the placeholder and is filled in when the plan is applied.
pub fn substitute_namespace(values: &mut Value, namespace: &str) {
    match values {
        Value::String(text) => *text = text.replace("__NAMESPACE__", namespace),
        Value::Array(items) => items
            .iter_mut()
            .for_each(|item| substitute_namespace(item, namespace)),
        Value::Object(map) => map
            .values_mut()
            .for_each(|item| substitute_namespace(item, namespace)),
        _ => {}
    }
}

/// Sizing for one profile, applied between the golden values and anything the CR asks for.
///
/// The platform already thinks this way: `make install-core SLIM=1` layers
/// `helm-values/slim/` over the base values, and `install` does not. Mirroring that keeps one
/// story — `starter` is the shape that fits a small node or a CI runner (Trino heaps that fit
/// next to everything else, PVCs measured in gigabytes), while `enterprise` is the base values.
/// The deprecated names follow their new word: `demo` is `starter`, `full` and `airgap` are
/// `enterprise` (the air-gap kit is P4 work layered on top of it, not a different size).
///
/// Anything here can be overridden by the CR: this is a default, not a policy.
pub fn profile_values(component: &str, profile: Profile) -> Value {
    if !matches!(profile, Profile::Starter | Profile::Demo) {
        return Value::Object(Map::new());
    }
    match component {
        "trino" => serde_yaml::from_str(include_str!("../values/trino.demo.yaml"))
            .expect("values/trino.demo.yaml is not valid YAML"),
        "seaweedfs" => serde_yaml::from_str(include_str!("../values/seaweedfs.demo.yaml"))
            .expect("values/seaweedfs.demo.yaml is not valid YAML"),
        _ => Value::Object(Map::new()),
    }
}

/// Deep-merge `over` onto `base`.
///
/// Objects merge recursively; every other value — scalars, arrays, null —
/// replaces what was there. Arrays replacing is Helm's own value-file merge
/// behaviour, so what an admin writes here behaves exactly like a `-f` file.
pub fn deep_merge(base: Value, over: Value) -> Value {
    match (base, over) {
        (Value::Object(mut base), Value::Object(over)) => {
            for (key, value) in over {
                let merged = match base.remove(&key) {
                    Some(existing) => deep_merge(existing, value),
                    None => value,
                };
                base.insert(key, merged);
            }
            Value::Object(base)
        }
        // Not both objects: the override replaces the default outright.
        (_, over) => over,
    }
}

/// Parse a free-form values document (`valuesFrom`).
///
/// A Helm values document is a mapping; anchors/aliases and multi-document
/// files are not accepted (serde_yaml rejects the latter).
pub fn parse_values_document(document: &str) -> Result<Value, ValuesError> {
    let value: Value =
        serde_yaml::from_str(document).map_err(|e| ValuesError::InvalidYaml(e.to_string()))?;
    match value {
        Value::Object(_) => Ok(value),
        other => Err(ValuesError::NotAMapping {
            found: type_name(&other),
        }),
    }
}

/// The effective values for one component: golden defaults, then the external
/// document, then the CR's inline values (see the module docs for the full
/// order; `set` is handed to Helm as `--set` and is not part of this document).
pub fn effective_values(
    component: &str,
    profile: Profile,
    external: Option<&Value>,
    inline: Option<&Value>,
) -> Value {
    let airflow_override = std::env::var(crate::airflow::IMAGE_OVERRIDE_ENV).ok();
    effective_values_with_airflow_override(
        component,
        profile,
        external,
        inline,
        airflow_override.as_deref(),
    )
}

fn effective_values_with_airflow_override(
    component: &str,
    profile: Profile,
    external: Option<&Value>,
    inline: Option<&Value>,
    airflow_override: Option<&str>,
) -> Value {
    let mut values = deep_merge(golden_values(component), profile_values(component, profile));
    for over in [external, inline].into_iter().flatten() {
        values = deep_merge(values, over.clone());
    }
    if component == "airflow" {
        crate::airflow::apply_image_override(&mut values, airflow_override);
    }
    values
}

/// A `values` problem worth reporting in the CR status.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum ValuesError {
    #[error("not valid YAML: {0}")]
    InvalidYaml(String),
    #[error("a values document must be a YAML mapping, got {found}")]
    NotAMapping { found: &'static str },
}

fn type_name(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "a boolean",
        Value::Number(_) => "a number",
        Value::String(_) => "a string",
        Value::Array(_) => "a list",
        Value::Object(_) => "a mapping",
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn unknown_components_get_an_empty_document() {
        assert_eq!(golden_values("polaris"), serde_json::json!({}));
        assert_eq!(golden_values("spark"), serde_json::json!({}));
    }

    #[test]
    fn the_cnpg_and_barman_images_are_pinned_by_digest() {
        for component in ["cnpg", "barman-cloud"] {
            let values = golden_values(component);
            let tag = values["image"]["tag"]
                .as_str()
                .unwrap_or_else(|| panic!("{component} has no image.tag"));
            assert!(tag.contains("@sha256:"), "{component} floats on {tag}");
        }
        let barman = golden_values("barman-cloud");
        let sidecar = barman["sidecarImage"]["tag"]
            .as_str()
            .expect("barman-cloud has no sidecarImage.tag");
        assert!(
            sidecar.contains("@sha256:"),
            "the barman sidecar floats on {sidecar}"
        );
    }

    #[test]
    fn golden_values_carry_the_curated_settings() {
        let trino = golden_values("trino");
        assert_eq!(
            trino["additionalConfigProperties"],
            serde_json::json!([
                "http-server.process-forwarded=true",
                "cache-manager.config-files=etc/cache-manager-alluxio.properties",
            ])
        );

        let seaweedfs = golden_values("seaweedfs");
        assert_eq!(seaweedfs["s3"]["enabled"], serde_json::json!(true));
        assert_eq!(
            seaweedfs["volume"]["dataDirs"][0]["type"],
            serde_json::json!("persistentVolumeClaim")
        );
        // A cluster-scoped role would make the second Lakehouse in a cluster
        // uninstallable, so the golden values must keep it off.
        assert_eq!(
            seaweedfs["global"]["seaweedfs"]["createClusterRole"],
            serde_json::json!(false)
        );
        assert_eq!(
            seaweedfs["s3"]["extraArgs"],
            serde_json::json!(["-iam.config=/etc/sw/seaweedfs_s3_config"])
        );
    }

    #[test]
    fn the_spark_operator_webhook_is_on() {
        // The mutating webhook copies a SparkApplication's volumes and volume mounts into the
        // driver/executor pods; without it a StreamApp's job file is never mounted (operator#314).
        let s = golden_values("spark-operator");
        assert_eq!(s["webhook"]["enable"], serde_json::json!(true));
    }

    #[test]
    fn the_spark_operator_keeps_the_submission_webhook_and_memory_budget() {
        let v = crate::values::golden_values("spark-operator");
        assert_eq!(v["webhook"]["enable"], true);
        assert_eq!(v["controller"]["resources"]["limits"]["memory"], "2Gi");
        assert_eq!(v["controller"]["resources"]["requests"]["memory"], "256Mi");
    }

    #[test]
    fn the_strimzi_operator_matches_the_chart_and_the_platform_path() {
        // stardelt-platform install-kafka installs this chart with no values, so the chart's
        // defaults are the platform path; the operator path must not lower them (operator#216).
        let v = crate::values::golden_values("kafka");
        assert_eq!(v["resources"]["requests"]["cpu"], "200m");
        assert_eq!(v["resources"]["requests"]["memory"], "384Mi");
        assert_eq!(v["resources"]["limits"]["cpu"], "1");
        assert_eq!(v["resources"]["limits"]["memory"], "384Mi");
    }

    /// The operator installs the same charts as `stardelt-platform` at the same versions, so every
    /// image the platform pins by digest must be pinned here too (platform#1576). Without these
    /// keys a `PlatformInstance` renders the chart's appVersion tag, which moves on an upgrade.
    #[test]
    fn the_core_service_images_are_pinned_by_digest() {
        assert_eq!(
            golden_values("trino")["image"]["tag"],
            serde_json::json!(
                "484@sha256:2704eb53935af5e582d63d6033e9bf99d20c325e9b0e30b1016ef59a4773979f"
            )
        );
        assert_eq!(
            golden_values("lakekeeper")["catalog"]["image"]["tag"],
            serde_json::json!(
                "v0.15.1@sha256:22dcb6044c106a962c242b70051bd226bd50c9134c763121d8713c37fe9a70ec"
            )
        );
        assert_eq!(
            golden_values("seaweedfs")["image"]["tag"],
            serde_json::json!(
                "4.55@sha256:7ca46aeae2f223b37e5d91593c17ab37738eec6df6ab69b48a0487f7643342b9"
            )
        );
        assert_eq!(
            golden_values("openbao")["server"]["image"]["tag"],
            serde_json::json!(
                "2.7.3@sha256:ba4b133eb9586630024e71a617e66f37f29cc3534cdd46a6233e098ceded8dc9"
            )
        );
    }

    #[test]
    fn the_chart_default_images_are_pinned_by_digest() {
        // The operator installs the same three charts as stardelt-platform (planner.rs names the
        // same versions), so its golden values carry the same six digests (platform#1623/#1624).
        let eso = crate::values::golden_values("external-secrets");
        let eso_digest =
            "v2.15.0@sha256:6888f243e5f8f7592c6d7fae2a5547c9e33531441b47b53807b9093b25a00e31";
        assert_eq!(eso["image"]["tag"], serde_json::json!(eso_digest));
        assert_eq!(
            eso["webhook"]["image"]["tag"],
            serde_json::json!(eso_digest)
        );
        assert_eq!(
            eso["certController"]["image"]["tag"],
            serde_json::json!(eso_digest)
        );
        // The duplicate-key trap: a second `webhook:` key drops the first mapping's resources.
        assert_eq!(eso["webhook"]["resources"]["limits"]["memory"], "128Mi");
        assert_eq!(
            eso["certController"]["resources"]["limits"]["memory"],
            "128Mi"
        );

        let spark = crate::values::golden_values("spark-operator");
        assert_eq!(
            spark["image"]["tag"],
            "2.5.2@sha256:57e146696e49ea1ef3cc199097dabff3d570d9638dc33155b9170293081c49c7"
        );

        let kafka = crate::values::golden_values("kafka");
        let strimzi =
            "1.3.1@sha256:55f43849559a0d151be473c588c89e9d72649ecadf088c8b9d92d37654a5e5eb";
        assert_eq!(kafka["image"]["tag"], strimzi);
        assert_eq!(kafka["topicOperator"]["image"]["tag"], strimzi);
        assert_eq!(kafka["userOperator"]["image"]["tag"], strimzi);
    }

    #[test]
    fn openfga_golden_values_mirror_the_platform_shape() {
        let o = golden_values("openfga");
        assert_eq!(
            o["datastore"]["uriSecret"],
            serde_json::json!("openfga-pg-app")
        );
        assert_eq!(
            o["datastore"]["migrationType"],
            serde_json::json!("initContainer")
        );
        assert_eq!(
            o["image"]["repository"],
            serde_json::json!("openfga/openfga")
        );
        assert_eq!(
            o["image"]["tag"],
            serde_json::json!(
                "v1.22.1@sha256:b852071314f1fda1194d341a6ebac0a4f619b3cd87a6626d2ccc7048af4ec671"
            )
        );
        assert_eq!(
            o["telemetry"]["metrics"]["enabled"],
            serde_json::json!(true),
            "the customer's Prometheus scrapes 2112 (#607)"
        );
        assert_eq!(
            o["livenessProbe"]["enabled"],
            serde_json::json!(false),
            "a liveness probe turns a node stall into a restart, and a restart into a catalog outage"
        );
    }

    #[test]
    fn openfga_golden_values_declare_the_restricted_pod_fields() {
        // Both keys replace the chart's empty blocks (platform#1191); the id is the image's own
        // (`docker image inspect openfga/openfga:v1.22.1` → User=65532).
        let values = effective_values("openfga", Profile::Full, None, None);
        assert_eq!(
            values["podSecurityContext"],
            serde_json::json!({
                "runAsNonRoot": true,
                "runAsUser": 65532,
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
        assert_eq!(
            values["securityContext"],
            serde_json::json!({
                "allowPrivilegeEscalation": false,
                "capabilities": {"drop": ["ALL"]},
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
    }

    #[test]
    fn the_openfga_values_keep_the_platform_shape() {
        // stardelt-platform/helm-values/openfga.yaml carries the same block (#516). This test
        // cannot read the other repository; it only states the shape the two must share.
        let o = golden_values("openfga");
        assert_eq!(o["livenessProbe"]["enabled"], serde_json::json!(false));
        assert_eq!(
            o["resources"]["limits"]["memory"],
            serde_json::json!("512Mi"),
            "192 Mi was OOMKilled on the dev cluster (stardelt-platform#544); the platform carries the same"
        );
        assert_eq!(
            o["resources"]["requests"]["memory"],
            serde_json::json!("128Mi")
        );
        assert_eq!(
            o["telemetry"]["metrics"]["enabled"],
            serde_json::json!(true)
        );
    }

    #[test]
    fn jupyterhub_golden_values_mirror_the_platform_dev_shape() {
        let j = golden_values("jupyterhub");
        assert_eq!(
            j["hub"]["config"]["JupyterHub"]["authenticator_class"],
            serde_json::json!("generic-oauth")
        );
        assert_eq!(
            j["proxy"]["service"]["type"],
            serde_json::json!("ClusterIP")
        );
        assert_eq!(
            j["singleuser"]["storage"]["type"],
            serde_json::json!("dynamic")
        );
        assert_eq!(
            j["singleuser"]["storage"]["capacity"],
            serde_json::json!("2Gi"),
            "platform#696: a stopped notebook server keeps the person's files"
        );
        // An empty storage class is a real class name to the chart: it writes
        // `storageClassName: ""` on claim-<user>, which means "bind only to a
        // pre-made volume", not "use the cluster default" (platform#786,
        // operator#445). The key must be absent or name a class.
        let class = &j["singleuser"]["storage"]["dynamic"]["storageClass"];
        assert!(
            class.is_null() || class.as_str().is_some_and(|s| !s.is_empty()),
            "singleuser.storage.dynamic.storageClass must be absent or a real class, got {class}"
        );
        assert_eq!(j["singleuser"]["defaultUrl"], serde_json::json!("/lab"));
        // The Nova workspace service (operator#484, the operator half of platform#832):
        // the hub exposes a service, the role carries the four scopes, and the idle
        // culler the Nova countdown mirrors.
        assert_eq!(
            j["hub"]["services"]["nova"],
            serde_json::json!({}),
            "the hub needs a `nova` service so the chart generates its token"
        );
        assert_eq!(
            j["hub"]["loadRoles"]["nova-workspace"]["scopes"]
                .as_array()
                .unwrap()
                .len(),
            4
        );
        assert_eq!(
            j["hub"]["networkPolicy"]["ingress"][0]["ports"][0]["port"],
            8081
        );
        assert_eq!(
            j["hub"]["authenticatePrometheus"],
            serde_json::json!(false),
            "the hub serves /hub/metrics without a token; the NetworkPolicy is the gate"
        );
        assert_eq!(
            j["hub"]["networkPolicy"]["ingress"][1]["from"][0]["podSelector"]["matchLabels"]["app.kubernetes.io/name"],
            serde_json::json!("prometheus"),
            "only a scraper pod may read the hub's metrics port"
        );
        assert_eq!(j["cull"]["timeout"].as_i64(), Some(3600));
    }

    #[test]
    fn jupyterhub_golden_values_hold_no_credential() {
        let text = golden_values("jupyterhub").to_string();
        assert!(!text.contains("DummyAuthenticator"));
        assert!(!text.contains("\"password\""));
        assert!(text.contains("stardelt-oidc-clients"));
    }

    #[test]
    fn jupyterhub_identity_references_are_optional() {
        // A cluster without `make install-identity` must still start the hub:
        // the ConfigMap/Secret references are optional, never required objects.
        let hub = golden_values("jupyterhub")["hub"].clone();
        assert_eq!(
            hub["extraEnv"]["STARDELT_OIDC_ISSUER_URL"]["valueFrom"]["configMapKeyRef"]["optional"],
            serde_json::json!(true)
        );
        assert_eq!(
            hub["extraEnv"]["STARDELT_OIDC_CLIENT_SECRET"]["valueFrom"]["secretKeyRef"]["optional"],
            serde_json::json!(true)
        );
        assert_eq!(
            hub["extraEnv"]["STARDELT_OIDC_ISSUER_URL"]["valueFrom"]["configMapKeyRef"]["name"],
            serde_json::json!("stardelt-identity")
        );
        assert_eq!(
            hub["extraEnv"]["STARDELT_OIDC_CLIENT_SECRET"]["valueFrom"]["secretKeyRef"]["name"],
            serde_json::json!("stardelt-oidc-clients")
        );
    }

    #[test]
    fn trino_posts_the_query_log_to_nova() {
        let values = golden_values("trino");
        assert_eq!(
            values["eventListenerProperties"][4],
            serde_json::json!(
                "http-event-listener.connect-http-headers=Authorization:Bearer ${ENV:NOVA_EVENTS_TOKEN},X-Stardelt-Warehouse:default"
            )
        );
        let env = values["env"].as_array().expect("env");
        let token_env = env
            .iter()
            .find(|e| e["name"] == "NOVA_EVENTS_TOKEN")
            .expect("NOVA_EVENTS_TOKEN env var");
        assert_eq!(
            token_env["valueFrom"]["secretKeyRef"],
            serde_json::json!({ "name": "nova-events", "key": "token", "optional": true })
        );
    }

    #[test]
    fn jupyterhub_golden_values_come_from_the_yaml_file() {
        let file: Value = serde_yaml::from_str(include_str!("../values/jupyterhub.yaml"))
            .expect("values/jupyterhub.yaml is valid YAML");
        assert!(file.is_object(), "the values file is a mapping");
        assert!(
            file["hub"]["extraConfig"].get("10-oidc").is_none(),
            "the OIDC snippet is injected in code, not stored in the file"
        );

        let oidc = include_str!("jupyterhub_oidc.py");
        let golden = golden_values("jupyterhub");
        assert_eq!(
            golden["hub"]["extraConfig"]["10-oidc"],
            Value::String(oidc.into())
        );

        // The snippet is discovery-driven (#611): the provider's document names the
        // three endpoints, and a provider outage falls back to the realm layout
        // instead of stopping the hub.
        assert!(
            oidc.contains(".well-known/openid-configuration"),
            "the snippet must fetch the discovery document"
        );
        assert!(
            oidc.contains("authorization_endpoint"),
            "the snippet must read authorization_endpoint from the document"
        );
        assert!(
            oidc.contains("STARDELT_HUB_OAUTH_CALLBACK_URL"),
            "the snippet must still derive the public callback"
        );

        // The file is the whole of the curation: everything the operator applies
        // is the file plus the two injected snippets.
        let mut expected = file;
        expected["hub"]["extraConfig"]["10-oidc"] = Value::String(oidc.into());
        expected["hub"]["extraConfig"]["22-restricted"] =
            Value::String(include_str!("jupyterhub_restricted.py").into());
        expected["hub"]["extraConfig"]["26-spark-labels"] =
            Value::String(include_str!("jupyterhub_labels.py").into());
        assert_eq!(golden, expected);
    }

    #[test]
    fn jupyterhub_golden_values_declare_the_restricted_notebook_container() {
        let golden = golden_values("jupyterhub");
        let snippet = golden["hub"]["extraConfig"]["22-restricted"]
            .as_str()
            .expect("the 22-restricted extraConfig is a string");
        assert_eq!(snippet, include_str!("jupyterhub_restricted.py"));
        // The five fields the restricted profile checks, and the two traits the replacement
        // would otherwise drop.
        for needle in [
            "\"capabilities\": {\"drop\": [\"ALL\"]}",
            "\"runAsNonRoot\": True",
            "\"seccompProfile\": {\"type\": \"RuntimeDefault\"}",
            "\"runAsUser\": c.KubeSpawner.uid",
            "\"allowPrivilegeEscalation\": False",
        ] {
            assert!(snippet.contains(needle), "missing {needle}");
        }
    }

    #[test]
    fn jupyterhub_golden_values_label_notebook_pods_with_the_person_and_their_groups() {
        let golden = golden_values("jupyterhub");
        let snippet = golden["hub"]["extraConfig"]["26-spark-labels"]
            .as_str()
            .expect("the 26-spark-labels extraConfig is a string");
        assert_eq!(snippet, include_str!("jupyterhub_labels.py"));
        for needle in [
            "c.KubeSpawner.modify_pod_hook = _stardelt_labels",
            "labels[\"stardelt.io/user\"] = user",
            "labels[\"stardelt.io/group.\" + name] = \"true\"",
            "len(value) <= 63",
        ] {
            assert!(snippet.contains(needle), "missing {needle}");
        }
    }

    #[test]
    fn notebook_pods_carry_no_privileged_metadata_block() {
        let values = golden_values("jupyterhub");
        assert_eq!(
            values["singleuser"]["cloudMetadata"]["blockWithIptables"],
            serde_json::json!(false),
            "z2jh appends a privileged block-cloud-metadata init container when this is true"
        );
        assert_ne!(
            values["singleuser"]["networkPolicy"]["egressAllowRules"]["cloudMetadataServer"],
            serde_json::json!(true),
            "the metadata endpoint must stay excluded from the single-user egress policy"
        );
    }

    #[test]
    fn notebook_task_image_matches_the_single_user_image() {
        let airflow: Value = serde_yaml::from_str(include_str!("../values/airflow.yaml"))
            .expect("values/airflow.yaml is valid YAML");
        // PIPELINE_NOTEBOOK_IMAGE lives in the `extraEnv: |` block scalar, which is a
        // Helm-templated string (the `{{- if }}` lines make it invalid YAML), so read it
        // as text: the first `value:` line after the name marker.
        let extra_env = airflow["extraEnv"]
            .as_str()
            .expect("values/airflow.yaml has an extraEnv block scalar");
        let task = extra_env
            .split("- name: PIPELINE_NOTEBOOK_IMAGE")
            .nth(1)
            .expect("PIPELINE_NOTEBOOK_IMAGE in extraEnv")
            .lines()
            .map(str::trim)
            .find_map(|line| line.strip_prefix("value:"))
            .expect("PIPELINE_NOTEBOOK_IMAGE has a value")
            .trim();
        let hub: Value = serde_yaml::from_str(include_str!("../values/jupyterhub.yaml"))
            .expect("values/jupyterhub.yaml is valid YAML");
        let hub_tag = hub["singleuser"]["image"]["tag"]
            .as_str()
            .expect("singleuser.image.tag is a string");
        assert_eq!(
            task.split('@').nth(1),
            hub_tag.split('@').nth(1),
            "PIPELINE_NOTEBOOK_IMAGE in values/airflow.yaml must equal \
             singleuser.image.tag in values/jupyterhub.yaml"
        );
    }

    /// A dbt task breaks the release's pin promise when the operator's golden values fall back to
    /// `DEFAULT_IMAGE` (stardelt/stardelt#1914, slice 1 of #1893): the image and its CA Secret must
    /// both be set, and the image by digest.
    #[test]
    fn the_dbt_task_image_is_pinned_by_digest_and_names_the_engine_ca() {
        let airflow: Value = serde_yaml::from_str(include_str!("../values/airflow.yaml"))
            .expect("values/airflow.yaml is valid YAML");
        let extra_env = airflow["extraEnv"]
            .as_str()
            .expect("values/airflow.yaml has an extraEnv block scalar");
        let value_after = |marker: &str| -> String {
            extra_env
                .split(marker)
                .nth(1)
                .unwrap_or_else(|| panic!("{marker} in extraEnv"))
                .lines()
                .map(str::trim)
                .find_map(|line| line.strip_prefix("value:"))
                .unwrap_or_else(|| panic!("{marker} has a value"))
                .trim()
                .to_string()
        };
        let image = value_after("- name: PIPELINE_DBT_IMAGE");
        let digest = image
            .split('@')
            .nth(1)
            .unwrap_or_else(|| panic!("PIPELINE_DBT_IMAGE is not digest-pinned: {image}"));
        assert!(
            digest.len() == 71
                && digest.starts_with("sha256:")
                && digest[7..].chars().all(|c| c.is_ascii_hexdigit()),
            "PIPELINE_DBT_IMAGE must end in @sha256:<64 hex>: {image}"
        );
        assert_eq!(
            value_after("- name: PIPELINE_DBT_TRINO_CA_SECRET"),
            "trino-ca"
        );
    }

    /// platform#1605 pinned the JupyterHub chart's own images; the operator installs the same chart
    /// version (4.4.5), so it must not fall back to the chart's appVersion tags.
    #[test]
    fn the_jupyterhub_chart_images_are_pinned_by_digest() {
        let j = golden_values("jupyterhub");
        assert_eq!(
            j["hub"]["image"]["tag"],
            serde_json::json!(
                "4.4.5@sha256:6ce210488f5598e2dd5130d82e84d9f74b72538b66895861240bd84926ec50bd"
            )
        );
        assert_eq!(
            j["proxy"]["chp"]["image"]["tag"],
            serde_json::json!(
                "5.4.0@sha256:7977d796d372642aa9eb962ff36590b3019f8f24493fcf9f1d07d2c81e8e6080"
            )
        );
        assert_eq!(
            j["singleuser"]["networkTools"]["image"]["tag"],
            serde_json::json!(
                "4.4.5@sha256:58d5d96d850b103d0acd8576b1e5ff9f5f4c19aefbdc889f415db0830774e420"
            )
        );
        assert_eq!(
            j["scheduling"]["userScheduler"]["image"]["tag"],
            serde_json::json!(
                "v1.30.14@sha256:74a5cf9cfa9fcc2246f68c650f1f5c7add20da2145f13800fd97ba1d69fc06c8"
            )
        );
        assert_eq!(
            j["scheduling"]["userPlaceholder"]["image"]["tag"],
            serde_json::json!(
                "3.10.1@sha256:278fb9dbcca9518083ad1e11276933a2e96f23de604a3a08cc3c80002767d24c"
            )
        );
        assert_eq!(
            j["prePuller"]["pause"]["image"]["tag"],
            serde_json::json!(
                "3.10.1@sha256:278fb9dbcca9518083ad1e11276933a2e96f23de604a3a08cc3c80002767d24c"
            )
        );
        assert_eq!(
            j["prePuller"]["hook"]["image"]["tag"],
            serde_json::json!(
                "4.4.5@sha256:29de1a6dc23305505d81bf96172aa20889925e42723be24751b0824e35ed73a0"
            )
        );
    }

    #[test]
    fn jupyterhub_golden_values_round_trip_through_yaml() {
        let values = golden_values("jupyterhub");
        let document = serde_yaml::to_string(&values).expect("golden values serialize as YAML");
        let parsed: Value = serde_yaml::from_str(&document).expect("serialized values parse back");
        assert_eq!(parsed, values);
    }

    #[test]
    fn every_curated_values_file_is_a_non_empty_mapping() {
        for (name, document) in [
            ("lakekeeper.yaml", include_str!("../values/lakekeeper.yaml")),
            (
                "lakekeeper-identity.yaml",
                include_str!("../values/lakekeeper-identity.yaml"),
            ),
            ("seaweedfs.yaml", include_str!("../values/seaweedfs.yaml")),
            ("trino.yaml", include_str!("../values/trino.yaml")),
            (
                "seaweedfs.demo.yaml",
                include_str!("../values/seaweedfs.demo.yaml"),
            ),
            ("trino.demo.yaml", include_str!("../values/trino.demo.yaml")),
            ("jupyterhub.yaml", include_str!("../values/jupyterhub.yaml")),
            ("airflow.yaml", include_str!("../values/airflow.yaml")),
            ("superset.yaml", include_str!("../values/superset.yaml")),
        ] {
            let value: Value = serde_yaml::from_str(document)
                .unwrap_or_else(|e| panic!("values/{name} is not valid YAML: {e}"));
            let mapping = value
                .as_object()
                .unwrap_or_else(|| panic!("values/{name} is not a mapping"));
            assert!(!mapping.is_empty(), "values/{name} is empty");
        }
    }

    #[test]
    fn trino_golden_values_declare_the_restricted_pod_fields() {
        // Both keys replace the chart's block (platform#1190): the ids and the two container
        // fields must stay explicit or the render changes uid or loses capabilities.
        let values = effective_values("trino", Profile::Full, None, None);
        assert_eq!(
            values["securityContext"],
            serde_json::json!({
                "runAsUser": 1000,
                "runAsGroup": 1000,
                "runAsNonRoot": true,
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
        assert_eq!(
            values["containerSecurityContext"],
            serde_json::json!({
                "allowPrivilegeEscalation": false,
                "capabilities": {"drop": ["ALL"]},
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
    }

    /// The Superset chart's three helper containers and its bundled Redis, and the Trino
    /// identity gate, all ran the chart's bare tags until this test existed (platform#1594, #1605).
    #[test]
    fn superset_and_the_trino_gate_are_pinned_by_digest() {
        let s = golden_values("superset");
        assert_eq!(
            s["init"]["initContainers"][0]["image"],
            serde_json::json!(
                "apache/superset:dockerize@sha256:afe59523a6c8774c3b16d0f44146b2e52f327a7d26a47b4cc63b904fcdedf057"
            )
        );
        // platform#3275 slice c: the bundled PostgreSQL block is off only (no image pin);
        // the metadata database is the CNPG Cluster `superset-pg`.
        assert_eq!(s["postgresql"]["enabled"], serde_json::json!(false));
        assert_eq!(
            s["redis"]["image"]["tag"],
            serde_json::json!(
                "7.0.10-debian-11-r4@sha256:224a79826b42869bdc72a70933efd840c5a5f10a70caafca68e57be6901e36fb"
            )
        );
        // The one-shot `wait-for-postgres-redis` container is a second entry under a different
        // section; the rendered document must carry no bare `dockerize` tag at all.
        assert!(!s.to_string().contains("apache/superset:dockerize\""));
    }

    #[test]
    fn trino_golden_values_carry_the_warehouse_catalog() {
        for profile in [Profile::Demo, Profile::Full, Profile::Airgap] {
            let trino = effective_values("trino", profile, None, None);
            let warehouse = trino["catalogs"]["warehouse"]
                .as_str()
                .expect("catalogs.warehouse is a properties document");
            assert!(
                warehouse.contains("iceberg.rest-catalog.uri=http://lakekeeper:8181/catalog"),
                "profile {profile:?}: {warehouse}"
            );
            assert!(
                warehouse.contains("iceberg.rest-catalog.vended-credentials-enabled=true"),
                "profile {profile:?}: the warehouse catalog must enable vended credentials: {warehouse}"
            );
            assert!(
                warehouse.contains("s3.endpoint=http://seaweedfs-s3:8333"),
                "profile {profile:?}: {warehouse}"
            );
            // File-system cache (stardelt-platform#134): Trino 483+ keeps only
            // the switch in the catalog. The directories, size and TTL are the
            // node-level cache manager's, below.
            for prop in ["fs.cache.enabled=true", "fs.s3.enabled=true"] {
                assert!(
                    warehouse.contains(prop),
                    "profile {profile:?}: missing {prop} in {warehouse}"
                );
            }
            for gone in [
                "fs.cache.directories",
                "fs.cache.max-sizes",
                "fs.cache.ttl",
                "fs.native-s3.enabled",
            ] {
                assert!(
                    !warehouse.contains(gone),
                    "profile {profile:?}: the catalog still sets {gone}; Trino 484 refuses it"
                );
            }
            // Every node loads the cache manager through config.properties and
            // the file itself must exist on both roles.
            assert!(
                trino["additionalConfigProperties"]
                    .as_array()
                    .is_some_and(|props| props.contains(&serde_json::json!(
                        "cache-manager.config-files=etc/cache-manager-alluxio.properties"
                    ))),
                "profile {profile:?}: config.properties does not name the cache manager"
            );
            for role in ["coordinator", "worker"] {
                let file = trino[role]["additionalConfigFiles"]["cache-manager-alluxio.properties"]
                    .as_str()
                    .unwrap_or_else(|| {
                        panic!("profile {profile:?}: {role} lacks the cache-manager file")
                    });
                for line in [
                    "cache-manager.name=alluxio",
                    "fs.cache.directories=/var/trino/cache",
                    "fs.cache.max-sizes=10GB",
                    "fs.cache.ttl=7d",
                ] {
                    assert!(
                        file.contains(line),
                        "profile {profile:?}: {role} cache-manager file lacks {line}"
                    );
                }
            }
            // The props without the mount hard-fail the coordinator at startup
            // (CrashLoop: Cannot write to cache directory /var/trino/cache),
            // so the cache volume must ride along on BOTH coordinator and
            // workers — and survive every profile overlay.
            for role in ["coordinator", "worker"] {
                assert_eq!(
                    trino[role]["additionalVolumes"],
                    serde_json::json!([{ "name": "trino-fscache", "emptyDir": { "sizeLimit": "12Gi" } }, { "name": "trino-dumps", "emptyDir": { "sizeLimit": "2Gi" } }]),
                    "profile {profile:?}: {role} lost the cache volume"
                );
                assert_eq!(
                    trino[role]["additionalVolumeMounts"],
                    serde_json::json!([{ "name": "trino-fscache", "mountPath": "/var/trino/cache" }, { "name": "trino-dumps", "mountPath": "/dumps" }]),
                    "profile {profile:?}: {role} lost the cache mount"
                );
                assert!(
                    !trino[role]["additionalVolumes"][0]["emptyDir"]
                        .as_object()
                        .is_some_and(|dir| dir.contains_key("medium")),
                    "profile {profile:?}: {role} cache must not be memory-backed"
                );
            }
            assert_eq!(
                trino["env"][0]["valueFrom"]["secretKeyRef"]["name"],
                serde_json::json!("stardelt-s3-creds"),
                "profile {profile:?}: the S3 access key must come from the install Secret"
            );
            assert_eq!(
                trino["env"][1]["valueFrom"]["secretKeyRef"]["key"],
                serde_json::json!("secret-key"),
                "profile {profile:?}"
            );
        }
    }

    #[test]
    fn the_trino_catalog_signs_in_as_the_catalog_principal() {
        let merged = deep_merge(golden_values("trino"), identity_values("trino"));
        let warehouse = merged["catalogs"]["warehouse"]
            .as_str()
            .expect("catalogs.warehouse is a properties document");
        for needle in [
            "iceberg.rest-catalog.security=OAUTH2",
            "iceberg.rest-catalog.oauth2.server-uri=${ENV:CATALOG_TOKEN_URL}",
            "iceberg.rest-catalog.oauth2.credential=${ENV:CATALOG_CLIENT_ID}:${ENV:CATALOG_CLIENT_SECRET}",
            "iceberg.rest-catalog.oauth2.scope=openid",
            "fs.cache.enabled=true",
            "fs.s3.enabled=true",
            "s3.endpoint=http://seaweedfs-s3:8333",
        ] {
            assert!(
                warehouse.contains(needle),
                "the identity overlay lacks `{needle}`"
            );
        }
        assert!(
            !warehouse.contains("fs.native-s3.enabled")
                && !warehouse.contains("fs.cache.directories"),
            "the identity overlay still carries 480-era cache properties"
        );
        let env = merged["env"].as_array().expect("env");
        let id = env
            .iter()
            .find(|e| e["name"] == "CATALOG_CLIENT_ID")
            .expect("CATALOG_CLIENT_ID");
        assert_eq!(id["valueFrom"]["secretKeyRef"]["name"], "sp-catalog-trino");
        assert!(
            env.iter().any(|e| e["name"] == "CATALOG_TOKEN_URL"
                && e["valueFrom"]["configMapKeyRef"]["name"] == "stardelt-identity"
                && e["valueFrom"]["configMapKeyRef"]["key"] == "tokenEndpoint"),
            "CATALOG_TOKEN_URL must come from the identity contract"
        );
    }

    /// A Trino size such as `600MB`, `1500m` or `2G`, in mebibytes.
    fn megabytes(size: &str) -> u64 {
        let unit_at = size
            .find(|c: char| !c.is_ascii_digit())
            .expect("a size has a unit");
        let (digits, unit) = size.split_at(unit_at);
        let n: u64 = digits.parse().expect("a size starts with digits");
        match unit {
            "MB" | "m" | "Mi" => n,
            "GB" | "G" | "Gi" => n * 1024,
            other => panic!("unknown size unit {other:?} in {size:?}"),
        }
    }

    #[test]
    fn trino_memory_guards_hold_in_every_profile() {
        // platform#54 / operator#73: one oversized query must fail closed
        // (EXCEEDED_LOCAL_MEMORY_LIMIT) instead of OOM-killing the worker. So the per-node
        // limit plus the heap headroom leaves at least 400MB of the heap free, and the
        // kubelet limit sits above the heap.
        let expected = [
            (
                Profile::Starter,
                "1500m",
                "600MB",
                "450MB",
                "1800Mi",
                "2200Mi",
            ),
            (
                Profile::Enterprise,
                "2G",
                "800MB",
                "600MB",
                "2300Mi",
                "3000Mi",
            ),
            (Profile::Airgap, "2G", "800MB", "600MB", "2300Mi", "3000Mi"),
        ];
        for (profile, heap, per_node, headroom, request, limit) in expected {
            let trino = effective_values("trino", profile, None, None);
            for role in ["coordinator", "worker"] {
                let checks = [
                    ("/jvm/maxHeapSize", heap),
                    ("/config/query/maxMemoryPerNode", per_node),
                    ("/config/memory/heapHeadroomPerNode", headroom),
                    ("/resources/requests/memory", request),
                    ("/resources/limits/memory", limit),
                ];
                for (pointer, want) in checks {
                    assert_eq!(
                        trino[role].pointer(pointer),
                        Some(&serde_json::json!(want)),
                        "{profile:?} {role} {pointer}"
                    );
                }
                // The heap dump goes to the bounded emptyDir, in every profile.
                assert!(
                    trino[role]["additionalJVMConfig"]
                        .to_string()
                        .contains("-XX:HeapDumpPath=/dumps"),
                    "{profile:?} {role}: lost the heap-dump path"
                );
                assert!(
                    megabytes(per_node) + megabytes(headroom) + 400 <= megabytes(heap),
                    "{profile:?} {role}: per-node + headroom leave no room in the heap"
                );
                assert!(
                    megabytes(limit) > megabytes(heap),
                    "{profile:?} {role}: the kubelet limit must exceed the heap"
                );
            }
            // The cluster-wide limit equals the per-node limit, as in the platform values.
            assert_eq!(
                trino["server"]["config"]["query"]["maxMemory"],
                serde_json::json!(per_node),
                "{profile:?}"
            );
            // The time limits are coordinator-only: a string in
            // `server.coordinatorExtraConfig`, never in `additionalConfigProperties`
            // (the chart renders that one into the worker ConfigMap too).
            let extra = trino["server"]["coordinatorExtraConfig"]
                .as_str()
                .expect("a properties string");
            assert!(
                extra.contains("query.max-execution-time=10m"),
                "{profile:?}"
            );
            assert!(extra.contains("query.max-run-time=15m"), "{profile:?}");
            assert_eq!(
                trino["additionalConfigProperties"],
                serde_json::json!([
                    "http-server.process-forwarded=true",
                    "cache-manager.config-files=etc/cache-manager-alluxio.properties",
                ]),
                "{profile:?}: coordinator-only keys must not reach the worker, and the \
                 node-level cache manager must stay"
            );
        }
    }

    #[test]
    fn demo_profile_sizes_the_stack_for_a_small_node() {
        // Trino: the heap and the per-node memory limit are a pair — Trino refuses to start
        // if the limit does not fit the heap, which is why both are in the profile.
        let trino = effective_values("trino", Profile::Demo, None, None);
        assert_eq!(
            trino["coordinator"]["jvm"]["maxHeapSize"],
            serde_json::json!("1500m")
        );
        assert_eq!(
            trino["coordinator"]["config"]["query"]["maxMemoryPerNode"],
            serde_json::json!("600MB")
        );
        assert_eq!(trino["server"]["workers"], serde_json::json!(1));
        // SeaweedFS: gigabyte-scale volumes instead of the chart's defaults.
        let seaweedfs = effective_values("seaweedfs", Profile::Demo, None, None);
        assert_eq!(
            seaweedfs["volume"]["dataDirs"][0]["size"],
            serde_json::json!("5Gi")
        );
        // The profile must restate the whole entry: arrays replace, not merge.
        let dir = &seaweedfs["volume"]["dataDirs"][0];
        assert_eq!(dir["type"], serde_json::json!("persistentVolumeClaim"));
        assert_eq!(dir["name"], serde_json::json!("data"));
        assert_eq!(dir["maxVolumes"], serde_json::json!(100));
        // The golden values must survive the overlay: the profile sizes, it does not replace.
        assert_eq!(seaweedfs["s3"]["enabled"], serde_json::json!(true));
    }

    #[test]
    fn every_profile_keeps_seaweedfs_on_a_pvc() {
        for profile in [Profile::Demo, Profile::Full, Profile::Airgap] {
            let values = effective_values("seaweedfs", profile, None, None);
            for pointer in [
                "/volume/dataDirs/0/type",
                "/master/data/type",
                "/filer/data/type",
            ] {
                assert_eq!(
                    values.pointer(pointer),
                    Some(&serde_json::json!("persistentVolumeClaim")),
                    "profile {profile:?} dropped the PVC at {pointer}"
                );
            }
            // The chart has no default size for the PVC type, so an empty request
            // renders as `storage:` with no value and the API server refuses it.
            for pointer in [
                "/master/data/size",
                "/volume/dataDirs/0/size",
                "/filer/data/size",
            ] {
                let size = values
                    .pointer(pointer)
                    .and_then(|v| v.as_str())
                    .unwrap_or("");
                assert!(
                    !size.is_empty(),
                    "profile {profile:?}: {pointer} is empty, the PVC would be invalid"
                );
            }
        }
    }

    #[test]
    fn full_profile_leaves_the_trino_sizing_to_the_chart() {
        // Trino only: the SeaweedFS chart does not size a PVC, so the golden
        // values must carry one (see `every_profile_keeps_seaweedfs_on_a_pvc`).
        assert_eq!(
            effective_values("trino", Profile::Full, None, None),
            golden_values("trino"),
            "trino: full adds no sizing of its own"
        );
    }

    #[test]
    fn a_cr_value_beats_the_profile() {
        let inline = serde_json::json!({ "coordinator": { "jvm": { "maxHeapSize": "8G" } } });
        let merged = effective_values("trino", Profile::Demo, None, Some(&inline));
        assert_eq!(
            merged["coordinator"]["jvm"]["maxHeapSize"],
            serde_json::json!("8G")
        );
        // …and the rest of the profile still applies.
        assert_eq!(merged["server"]["workers"], serde_json::json!(1));
    }

    #[test]
    fn empty_overrides_leave_the_golden_document_untouched() {
        assert_eq!(
            effective_values("trino", Profile::Full, None, None),
            golden_values("trino")
        );
        assert_eq!(
            effective_values(
                "trino",
                Profile::Full,
                Some(&serde_json::json!({})),
                Some(&serde_json::json!({}))
            ),
            golden_values("trino")
        );
    }

    #[test]
    fn inline_values_beat_golden_and_external_documents() {
        let external = serde_json::json!({
            "additionalConfigProperties": ["external.setting=true"],
            "coordinator": { "jvm": { "maxHeapSize": "3G", "gcMethod": { "type": "UseZGC" } } }
        });
        let inline = serde_json::json!({
            "coordinator": { "jvm": { "maxHeapSize": "4G" } }
        });
        let merged = effective_values("trino", Profile::Full, Some(&external), Some(&inline));

        // Inline beats the external document, which beats the golden default.
        assert_eq!(
            merged["coordinator"]["jvm"]["maxHeapSize"],
            serde_json::json!("4G")
        );
        assert_eq!(
            merged["additionalConfigProperties"],
            serde_json::json!(["external.setting=true"])
        );
        // Untouched keys from deeper layers survive the deep merge.
        assert_eq!(
            merged["coordinator"]["jvm"]["gcMethod"]["type"],
            serde_json::json!("UseZGC")
        );
    }

    #[test]
    fn golden_defaults_survive_an_unrelated_override() {
        let inline = serde_json::json!({
            "coordinator": { "resources": { "limits": { "cpu": "2" } } }
        });
        let merged = effective_values("trino", Profile::Full, None, Some(&inline));
        assert_eq!(
            merged["additionalConfigProperties"],
            serde_json::json!([
                "http-server.process-forwarded=true",
                "cache-manager.config-files=etc/cache-manager-alluxio.properties",
            ]),
            "pinning resources must not drop the curated trino settings"
        );
        assert!(
            merged["catalogs"]["warehouse"]
                .as_str()
                .is_some_and(|catalog| catalog
                    .contains("iceberg.rest-catalog.uri=http://lakekeeper:8181/catalog")),
            "pinning resources must not drop the warehouse catalog"
        );
    }

    #[test]
    fn arrays_replace_instead_of_merging_like_helm() {
        let base = serde_json::json!({ "list": ["a", "b"] });
        let over = serde_json::json!({ "list": ["c"] });
        assert_eq!(deep_merge(base, over), serde_json::json!({ "list": ["c"] }));
    }

    #[test]
    fn parsing_accepts_a_yaml_mapping() {
        let parsed = parse_values_document(
            "volume:\n  dataDirs:\n    - name: data\n      storageClass: fast-ssd\n",
        )
        .expect("valid mapping");
        assert_eq!(
            parsed["volume"]["dataDirs"][0]["storageClass"],
            serde_json::json!("fast-ssd")
        );
    }

    #[test]
    fn parsing_rejects_non_mappings() {
        assert_eq!(
            parse_values_document("- a\n- b\n"),
            Err(ValuesError::NotAMapping { found: "a list" })
        );
        assert_eq!(
            parse_values_document("42\n"),
            Err(ValuesError::NotAMapping { found: "a number" })
        );
        assert_eq!(
            parse_values_document(""),
            Err(ValuesError::NotAMapping { found: "null" })
        );
    }

    #[test]
    fn parsing_rejects_malformed_yaml() {
        let err = parse_values_document("a: [unclosed").expect_err("must not parse");
        assert!(
            matches!(err, ValuesError::InvalidYaml(_)),
            "unexpected error: {err}"
        );
    }

    #[test]
    fn lakekeeper_golden_values_use_the_operator_owned_database() {
        let l = golden_values("lakekeeper");
        assert_eq!(l["postgresql"]["enabled"], serde_json::json!(false));
        assert_eq!(
            l["externalDatabase"]["host_write"],
            serde_json::json!("lakekeeper-pg-rw")
        );
        assert_eq!(
            l["externalDatabase"]["passwordSecret"],
            serde_json::json!("lakekeeper-pg-app")
        );
        assert_eq!(l["authz"]["backend"], serde_json::json!("openfga"));
        assert_eq!(
            l["catalog"]["prometheus"]["setScrapeAnnotations"],
            serde_json::json!(true),
            "the chart adds the metrics port (9000) and the scrape annotations (#607)"
        );
    }

    #[test]
    fn lakekeeper_golden_values_use_openfga() {
        let mut l = effective_values("lakekeeper", Profile::Full, None, None);
        assert_eq!(l["authz"]["backend"], serde_json::json!("openfga"));
        assert_eq!(
            l["internalOpenFGA"],
            serde_json::json!(false),
            "the operator deploys the OpenFGA release; the chart must not deploy a second one"
        );
        assert_ne!(
            l.get("OPABridge").and_then(|b| b.get("enabled")),
            Some(&serde_json::json!(true)),
            "the OPA bridge stays off: its sidecar ships no `restricted` securityContext (#1361)"
        );
        substitute_namespace(&mut l, "data");
        let endpoint = l["authz"]["openfga"]["endpoint"]
            .as_str()
            .expect("lakekeeper has no authz.openfga.endpoint");
        assert!(endpoint.contains(":8081"), "{endpoint}");
        assert!(!endpoint.contains("__NAMESPACE__"), "{endpoint}");
    }

    #[test]
    fn lakekeeper_golden_values_declare_the_restricted_pod_fields() {
        // Both keys replace the chart's block (platform#1196); dropping either one re-opens the
        // profile violation on the catalog pod and the migration Job.
        let l = golden_values("lakekeeper");
        assert_eq!(
            l["catalog"]["podSecurityContext"],
            serde_json::json!({
                "runAsNonRoot": true,
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
        assert_eq!(
            l["catalog"]["containerSecurityContext"],
            serde_json::json!({
                "allowPrivilegeEscalation": false,
                "capabilities": {"drop": ["ALL"]},
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
    }

    #[test]
    fn seaweedfs_golden_values_read_identities_from_the_generated_secret() {
        let s = golden_values("seaweedfs");
        assert_eq!(
            s["s3"]["existingConfigSecret"],
            serde_json::json!("seaweedfs-s3-config")
        );
        assert_eq!(s["s3"]["enableAuth"], serde_json::json!(true));
        assert_eq!(
            s["s3"]["createBuckets"][0]["name"],
            serde_json::json!("lakehouse")
        );
    }

    #[test]
    fn values_seaweedfs_parity() {
        // The S3 gateway's memory limit is a measured number, not a guess: a Trino query
        // reading one 2.89 GB Iceberg table OOM-killed the 1 Gi gateway at ~700 MB read
        // and died with ICEBERG_CANNOT_OPEN_SPLIT (stardelt-platform#1219). The platform
        // path carries the same block (helm-values/seaweedfs.yaml); this test cannot read
        // the other repository, it only states the shape both must share.
        let s = golden_values("seaweedfs");
        assert_eq!(s["s3"]["resources"]["limits"]["memory"], "5.5Gi");
        assert_eq!(s["s3"]["resources"]["requests"]["memory"], "256Mi");
        assert_eq!(s["s3"]["resources"]["limits"]["cpu"], "2");
        assert_eq!(s["s3"]["resources"]["requests"]["cpu"], "100m");
        // Pod Security `baseline` refuses hostPath (stardelt-platform#1096 question 5): the
        // chart defaults every component's log volume to one, so all three that have it name
        // emptyDir. `volume` has no log volume by default and is not listed.
        for component in ["master", "filer", "s3"] {
            assert_eq!(
                s[component]["logs"]["type"],
                serde_json::json!("emptyDir"),
                "{component} must not use the chart's hostPath log volume"
            );
        }
        // Every profile keeps the cap: the profile sizes storage, it does not replace s3.
        for profile in [Profile::Demo, Profile::Full, Profile::Airgap] {
            let values = effective_values("seaweedfs", profile, None, None);
            assert_eq!(
                values.pointer("/s3/resources/limits/memory"),
                Some(&serde_json::json!("5.5Gi")),
                "profile {profile:?} dropped the S3 gateway's memory limit"
            );
        }
    }

    #[test]
    fn the_golden_airflow_values_run_tasks_as_pods_and_name_the_operators_secrets() {
        let values = golden_values("airflow");
        assert_eq!(values["executor"], "KubernetesExecutor");
        // The Secret names the chart reads are the ones the operator creates (airflow::SECRETS).
        let names: Vec<&str> = crate::airflow::SECRETS.iter().map(|s| s.name).collect();
        for field in [
            "fernetKeySecretName",
            "apiSecretKeySecretName",
            "webserverSecretKeySecretName",
            "jwtSecretName",
        ] {
            let name = values[field].as_str().expect(field);
            assert!(
                names.contains(&name),
                "{field} names {name}, which the operator does not create"
            );
        }
        assert_eq!(values["fernetKeySecretName"], "airflow-fernet-key");
        // #611: the pipeline runner's token endpoint comes from the identity contract.
        let extra_env = values["extraEnv"].as_str().expect("extraEnv");
        assert!(
            extra_env.contains("name: stardelt-identity"),
            "PIPELINE_TOKEN_URL must read the identity ConfigMap"
        );
        assert!(
            extra_env.contains("key: tokenEndpointInCluster"),
            "PIPELINE_TOKEN_URL must come from the identity contract"
        );
        assert!(
            !extra_env.contains("http://keycloak:8080"),
            "no literal Keycloak token URL may remain in the Airflow values"
        );
        // platform#3275 slice c: the metadata database is the CNPG Cluster `airflow-pg`; the
        // bundled PostgreSQL block is off only.
        assert_eq!(values["postgresql"]["enabled"], serde_json::json!(false));
        assert_eq!(values["data"]["metadataSecretName"], "airflow-pg-app");
        assert_eq!(
            values["enableBuiltInSecretEnvVars"]["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"],
            serde_json::json!(false)
        );
        assert_eq!(
            values["enableBuiltInSecretEnvVars"]["AIRFLOW_CONN_AIRFLOW_DB"],
            serde_json::json!(false)
        );
        let secret = values["secret"]
            .as_array()
            .expect("top-level secret entries");
        assert_eq!(secret.len(), 2);
        for (entry, env_name) in secret.iter().zip([
            "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
            "AIRFLOW_CONN_AIRFLOW_DB",
        ]) {
            assert_eq!(entry["envName"], env_name);
            assert_eq!(entry["secretName"], "airflow-pg-app");
            assert_eq!(entry["secretKey"], "uri");
        }
        // Both Jobs run with `applyCustomEnv: false` (standard_airflow_environment skips the
        // built-in DB variables), so both carry the same two entries in their `env` list.
        for job in ["migrateDatabaseJob", "createUserJob"] {
            let env = values[job]["env"].as_array().expect("a job env list");
            for env_name in [
                "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
                "AIRFLOW_CONN_AIRFLOW_DB",
            ] {
                let matches: Vec<_> = env.iter().filter(|e| e["name"] == env_name).collect();
                assert_eq!(matches.len(), 1, "{job} declares {env_name} once");
                let secret_ref = &matches[0]["valueFrom"]["secretKeyRef"];
                assert_eq!(secret_ref["name"], "airflow-pg-app");
                assert_eq!(secret_ref["key"], "uri");
            }
        }
    }

    /// platform#680: Nova's Airflow service user `nova-api` holds `stardelt-nova-operator` —
    /// Viewer plus run, pause and stop — because Nova's Run/Pause/Resume call Airflow as it.
    #[test]
    fn the_golden_airflow_create_user_job_gives_nova_api_the_operator_role() {
        let values = golden_values("airflow");
        let script = values["createUserJob"]["args"][2]
            .as_str()
            .expect("the script");
        assert!(
            script.contains("sm.add_role(\"stardelt-nova-operator\")"),
            "the nova-api service user needs the stardelt-nova-operator role"
        );
        assert!(
            script.contains("sm.create_permission(action, resource)"),
            "the operator role is Viewer plus the write permissions"
        );
        assert!(
            script.contains("sm.update_user(nova)"),
            "the created user must be moved onto the operator role"
        );
        assert!(
            script.contains("airflow users reset-password"),
            "re-running the Job must set the Secret's password on the existing user"
        );
        assert!(
            script.find("import os") < script.find("os.environ["),
            "os is imported before the environment is read"
        );
        assert_eq!(
            script.matches("--role Viewer").count(),
            1,
            "nova-api is created as Viewer and then moved; no second write role"
        );
        assert!(
            !script.contains("nova-service"),
            "the golden values must not create a second write role for Nova"
        );
    }

    #[test]
    fn the_golden_airflow_webserver_config_maps_group_roles() {
        let text = include_str!("../values/airflow.yaml");
        for needle in [
            "_AuthRolesMapping",
            "get_all_roles",
            "stardelt-group-",
            "AUTH_ROLES_SYNC_AT_LOGIN = True",
            "[(_admin_group, [\"Admin\"])]",
        ] {
            assert!(
                text.contains(needle),
                "the webserver config must contain {needle}"
            );
        }
    }

    #[test]
    fn superset_golden_values_pin_the_image_and_carry_sign_in() {
        let values = golden_values("superset");
        assert_eq!(
            values["image"]["repository"],
            serde_json::json!("ghcr.io/stardelt/superset")
        );
        assert_eq!(
            values["image"]["tag"],
            serde_json::json!(
                "dev@sha256:e7664a39811b92c412efe32460f1a33da53afbf4e28543678cd2e977815d9870"
            )
        );
        let config_overrides = values["configOverrides"].as_object().unwrap();
        assert!(config_overrides.contains_key("iframe_embedding"));
        assert!(!config_overrides.contains_key("password_store"));
        let oauth = values["configOverrides"]["oauth"].as_str().unwrap();
        assert_eq!(oauth, include_str!("superset_oidc.py"));
        assert!(oauth.contains("AUTH_TYPE = AUTH_OAUTH"));
        assert!(oauth.contains("_AuthRolesMapping"));
        assert!(oauth.contains("CUSTOM_SECURITY_MANAGER"));
        // #3072: the person's exchanged `aud: superset` bearer, checked by the loader.
        assert!(oauth.contains("def request_loader(self, request):"));
        assert!(oauth.contains("_stardelt_token_clients"));
        assert!(oauth.contains("STARDELT_SUPERSET_CLIENT_SECRET"));
        assert!(oauth.contains("CACHE_IMPERSONATION"));
        assert!(oauth.contains("SQLALCHEMY_CUSTOM_PASSWORD_STORE = _stardelt_password_store"));
        let text = include_str!("../values/superset.yaml");
        assert!(!text.contains("password_store"));
        assert!(!text.contains("AUTH_TYPE"));
        let extra_env = values["extraEnvRaw"].as_array().unwrap();
        let issuer = extra_env
            .iter()
            .find(|e| e["name"] == "STARDELT_OIDC_ISSUER")
            .unwrap();
        assert_eq!(
            issuer["valueFrom"]["configMapKeyRef"]["name"],
            "stardelt-identity"
        );
        assert_eq!(issuer["valueFrom"]["configMapKeyRef"]["key"], "issuerUrl");
        let secret = extra_env
            .iter()
            .find(|e| e["name"] == "STARDELT_SUPERSET_CLIENT_SECRET")
            .unwrap();
        assert_eq!(
            secret["valueFrom"]["secretKeyRef"]["name"],
            "stardelt-oidc-clients"
        );
        assert_eq!(secret["valueFrom"]["secretKeyRef"]["key"], "superset");
        // platform#3275 slice a: the metadata database is the CNPG Cluster `superset-pg`. The
        // chart reads host/port/user/name from `database`; DB_PASS comes from its generated
        // Secret through `extraEnvRaw`, overriding the chart's own `superset-env` Secret.
        assert_eq!(values["database"]["host"], "superset-pg-rw");
        assert_eq!(values["database"]["port"], serde_json::json!(5432));
        assert_eq!(values["database"]["user"], "superset");
        assert_eq!(values["database"]["name"], "superset");
        assert_eq!(values["postgresql"]["enabled"], serde_json::json!(false));
        let db_pass = extra_env
            .iter()
            .find(|e| e["name"] == "DB_PASS")
            .expect("DB_PASS in extraEnvRaw");
        assert_eq!(
            db_pass["valueFrom"]["secretKeyRef"]["name"],
            "superset-pg-app"
        );
        assert_eq!(db_pass["valueFrom"]["secretKeyRef"]["key"], "password");
        assert!(text.contains("superset-analyst-role.py"));
        assert!(!text.contains("superset-group-roles.py"));
        let init_script = values["extraConfigs"]["superset_init.sh"].as_str().unwrap();
        assert!(!init_script.contains("superset-group-roles.py"));
        let import = values["extraConfigs"]["import_datasources.yaml"]
            .as_str()
            .unwrap();
        assert!(import.contains("trino://superset@trino:8080/"));
        assert!(import.contains("warehouse"));
        assert!(import.contains("shared"));
        assert!(
            !serde_json::to_string(&golden_values("superset"))
                .unwrap()
                .contains("__BASE_DOMAIN__")
        );
    }

    #[test]
    fn superset_golden_values_declare_the_restricted_pod_fields() {
        let values = effective_values("superset", Profile::Full, None, None);
        assert_eq!(values["runAsUser"], serde_json::json!(1000));
        let pod = serde_json::json!({
            "runAsNonRoot": true,
            "seccompProfile": {"type": "RuntimeDefault"}
        });
        let container = serde_json::json!({
            "allowPrivilegeEscalation": false,
            "capabilities": {"drop": ["ALL"]},
            "seccompProfile": {"type": "RuntimeDefault"}
        });
        for workload in ["supersetNode", "supersetWorker", "init"] {
            assert_eq!(values[workload]["podSecurityContext"], pod, "{workload}");
            assert_eq!(
                values[workload]["containerSecurityContext"], container,
                "{workload}"
            );
            let init = values[workload]["initContainers"].as_array().unwrap();
            assert_eq!(init.len(), 1, "{workload}: the chart default has one");
            assert_eq!(init[0]["securityContext"], container, "{workload}");
            assert_eq!(init[0]["envFrom"][0]["secretRef"]["name"], "superset-env");
        }
        assert_eq!(
            values["redis"]["master"]["podSecurityContext"]["fsGroup"],
            serde_json::json!(1001)
        );
        assert_eq!(
            values["redis"]["master"]["containerSecurityContext"]["runAsUser"],
            serde_json::json!(1001)
        );
        assert_eq!(
            values["redis"]["master"]["containerSecurityContext"]["allowPrivilegeEscalation"],
            serde_json::json!(false)
        );
        // platform#3275 slice a: the metadata database is the CNPG Cluster `superset-pg`.
        assert_eq!(values["postgresql"]["enabled"], serde_json::json!(false));
    }

    #[test]
    fn airflow_golden_values_declare_the_restricted_pod_fields() {
        let values =
            effective_values_with_airflow_override("airflow", Profile::Full, None, None, None);
        assert_eq!(
            values["securityContexts"]["pod"],
            serde_json::json!({
                "runAsUser": 50000,
                "fsGroup": 0,
                "runAsNonRoot": true,
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
        assert_eq!(
            values["securityContexts"]["containers"],
            serde_json::json!({
                "allowPrivilegeEscalation": false,
                "capabilities": {"drop": ["ALL"]},
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
        // The chart reads statsd.securityContexts, not the global pod block.
        assert_eq!(
            values["statsd"]["securityContexts"]["pod"],
            serde_json::json!({
                "runAsUser": 65534,
                "runAsNonRoot": true,
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
        assert_eq!(
            values["statsd"]["securityContexts"]["container"],
            serde_json::json!({
                "allowPrivilegeEscalation": false,
                "capabilities": {"drop": ["ALL"]},
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
        // platform#3275 slice a: the metadata database is the CNPG Cluster `airflow-pg`.
        assert_eq!(values["postgresql"]["enabled"], serde_json::json!(false));
    }

    #[test]
    fn superset_only_nova_may_frame_it() {
        let values = golden_values("superset");
        let snippet = values["configOverrides"]["iframe_embedding"]
            .as_str()
            .unwrap();
        assert!(snippet.contains("frame-ancestors 'self' "));
        assert!(snippet.contains("STARDELT_PUBLIC_URL"));
        assert!(snippet.contains("SESSION_COOKIE_SECURE"));
        assert!(!snippet.contains("HTTP_HEADERS = {}"));
    }

    #[test]
    fn superset_init_converges_the_analyst_role() {
        let values = golden_values("superset");
        assert_eq!(
            values["extraConfigs"]["superset-analyst-role.py"],
            include_str!("superset_analyst_role.py")
        );
        let script = include_str!("superset_analyst_role.py");
        assert!(script.contains("catalog_from_uri"));
        assert!(script.contains("\"shared\""));
        assert!(script.contains("stardelt-analyst"));
        // 0.22.8 ignores `init.initscript`; our script is an `extraConfigs` file that the
        // init Job's command sources, and it runs from that mount, so paths are relative.
        let init_script = values["extraConfigs"]["superset_init.sh"].as_str().unwrap();
        assert!(init_script.contains("python \"superset-analyst-role.py\""));
        assert!(init_script.contains("Converging the analyst role"));
        let command = values["init"]["command"].as_array().unwrap();
        assert_eq!(
            command[2].as_str().unwrap(),
            ". {{ .Values.configMountPath }}/superset_bootstrap.sh; . {{ .Values.extraConfigMountPath }}/superset_init.sh"
        );
        let text = include_str!("../values/superset.yaml");
        assert!(!text.contains("catalog_from_uri"));
        let import = values["extraConfigs"]["import_datasources.yaml"]
            .as_str()
            .unwrap();
        assert!(import.contains("trino://superset@trino:8080/shared"));
    }

    /// Every script the init Job runs is in `extraConfigs` (#1734): the init script runs
    /// under `set -eu`, so one missing file fails the hook on every retry.
    #[test]
    fn every_script_the_superset_init_runs_is_shipped() {
        let values = golden_values("superset");
        let init_script = values["extraConfigs"]["superset_init.sh"].as_str().unwrap();
        let mut ran = 0;
        for line in init_script.lines() {
            let line = line.trim();
            if let Some(rest) = line.strip_prefix("python \"") {
                let name = rest.split('"').next().unwrap();
                assert!(
                    values["extraConfigs"][name].is_string(),
                    "superset_init.sh runs {name}, but extraConfigs has no such file"
                );
                ran += 1;
            }
        }
        assert_eq!(
            ran, 2,
            "the init script runs the analyst-role and nova-user scripts"
        );
        assert_eq!(
            values["extraConfigs"]["superset-nova-user.py"],
            include_str!("superset_nova_user.py")
        );
    }

    #[test]
    fn a_pinned_airflow_image_override_changes_the_chart_and_worker_images() {
        let pinned = "ghcr.io/stardelt/airflow:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111";
        let values = effective_values_with_airflow_override(
            "airflow",
            Profile::Full,
            None,
            None,
            Some(pinned),
        );
        assert_eq!(
            values["images"]["airflow"]["repository"],
            serde_json::json!("ghcr.io/stardelt/airflow")
        );
        assert_eq!(values["images"]["airflow"]["tag"], serde_json::json!("dev"));
        assert_eq!(
            values["images"]["airflow"]["digest"],
            serde_json::json!(
                "sha256:1111111111111111111111111111111111111111111111111111111111111111"
            )
        );
        let env = values["env"].as_array().expect("env");
        let entry = |name: &str| {
            env.iter()
                .find(|entry| entry["name"] == name)
                .unwrap_or_else(|| panic!("missing env {name}"))["value"]
                .clone()
        };
        assert_eq!(
            entry("AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_REPOSITORY"),
            serde_json::json!("ghcr.io/stardelt/airflow")
        );
        assert_eq!(
            entry("AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG"),
            serde_json::json!(
                "dev@sha256:1111111111111111111111111111111111111111111111111111111111111111"
            )
        );

        let inline = serde_json::json!({ "env": [{ "name": "OTHER", "value": "kept" }] });
        let merged = effective_values_with_airflow_override(
            "airflow",
            Profile::Full,
            None,
            Some(&inline),
            Some(pinned),
        );
        let merged_env = merged["env"].as_array().expect("env");
        assert_eq!(
            merged_env
                .iter()
                .find(|entry| entry["name"] == "OTHER")
                .expect("the inline entry survives")["value"],
            serde_json::json!("kept")
        );
        assert_eq!(
            merged_env
                .iter()
                .find(|entry| {
                    entry["name"] == "AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG"
                })
                .expect("the worker tag is inserted")["value"],
            serde_json::json!(
                "dev@sha256:1111111111111111111111111111111111111111111111111111111111111111"
            )
        );

        let golden = golden_values("airflow");
        for rejected in [
            None,
            Some(""),
            Some("ghcr.io/stardelt/airflow:latest"),
            Some("ghcr.io/stardelt/airflow:dev@sha256:1234"),
            Some(
                "docker.io/attacker/airflow:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111",
            ),
        ] {
            let untouched = effective_values_with_airflow_override(
                "airflow",
                Profile::Full,
                None,
                None,
                rejected,
            );
            assert_eq!(
                untouched["images"]["airflow"], golden["images"]["airflow"],
                "{rejected:?} must leave the chart image untouched"
            );
            assert_eq!(
                untouched["env"], golden["env"],
                "{rejected:?} must leave the worker image untouched"
            );
        }
    }

    /// platform#1594 pinned the chart's statsd exporter; the bundled PostgreSQL block is off and
    /// unpinned (platform#3275 slice c). The operator installs the same chart version, so it must
    /// not fall back to `v0.30.0`.
    #[test]
    fn the_airflow_dependency_images_are_pinned_by_digest() {
        let a = golden_values("airflow");
        assert_eq!(
            a["images"]["statsd"]["tag"],
            serde_json::json!(
                "v0.30.0@sha256:378cb79c4ac7d6941e5ed71b1f3cd6f4707cf42c72c104ffe81fa4d9026ef659"
            )
        );
        // platform#3275 slice c: the bundled PostgreSQL block is off only.
        assert_eq!(a["postgresql"]["enabled"], serde_json::json!(false));
    }

    #[test]
    fn the_golden_airflow_values_pin_one_image_in_both_places_and_name_no_namespace() {
        let text = include_str!("../values/airflow.yaml");
        let values = golden_values("airflow");
        let digest = values["images"]["airflow"]["digest"]
            .as_str()
            .expect("a digest");
        assert_eq!(
            digest, "sha256:56ea52d1e2d5747a10757ee67425df6b9cb700b748a0df59eaca97762574bbc6",
            "the golden Airflow image must be the Airflow 3.2.2 build (demos#77) with the loader's access_control (platform#493) and the PEGELONLINE demo DAGs (demos#46); and a notebook task's CONN_ variables (demos#64); and the refusal of a connection without a synced Secret (demos#65)"
        );
        let worker = values["env"]
            .as_array()
            .expect("env")
            .iter()
            .find(|e| e["name"] == "AIRFLOW__KUBERNETES_EXECUTOR__WORKER_CONTAINER_TAG")
            .expect("the worker tag");
        assert!(
            worker["value"].as_str().expect("a tag").ends_with(digest),
            "scheduler and worker pods must run the same digest"
        );
        assert!(
            !text.contains(".svc.cluster.local"),
            "the namespace is not written into the values"
        );
        assert!(
            !text.contains("reloader.stakater.com"),
            "the operator installs no Reloader, so no pod asks it to restart"
        );
        assert!(text.contains("http://seaweedfs-s3:8333"));
        assert!(text.contains("http://lakekeeper:8181/catalog"));
    }

    #[test]
    fn the_golden_user_job_creates_the_administrator_and_the_service_user_of_nova() {
        let values = golden_values("airflow");
        let job = &values["createUserJob"];
        let env: Vec<(&str, &str, &str)> = job["env"]
            .as_array()
            .expect("env")
            .iter()
            .map(|e| {
                let source = &e["valueFrom"]["secretKeyRef"];
                (
                    e["name"].as_str().expect("a name"),
                    source["name"].as_str().expect("a Secret"),
                    source["key"].as_str().expect("a key"),
                )
            })
            .collect();
        assert_eq!(
            env,
            [
                ("AIRFLOW_ADMIN_USERNAME", "airflow-admin", "username"),
                ("AIRFLOW_ADMIN_PASSWORD", "airflow-admin", "password"),
                ("AIRFLOW_NOVA_API_USERNAME", "airflow-nova-api", "username"),
                ("AIRFLOW_NOVA_API_PASSWORD", "airflow-nova-api", "password"),
                // platform#3275 slice a: the two metadata database variables, declared here
                // because `applyCustomEnv: false` skips the built-in entries.
                (
                    "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN",
                    "airflow-pg-app",
                    "uri"
                ),
                ("AIRFLOW_CONN_AIRFLOW_DB", "airflow-pg-app", "uri"),
            ]
        );
        let script = job["args"][2].as_str().expect("the script");
        assert_eq!(script.matches("airflow users create").count(), 2);
        assert!(script.contains("airflow users reset-password"));
        assert!(script.contains("--role Admin") && script.contains("--role Viewer"));
        assert!(script.contains("--username \"$AIRFLOW_NOVA_API_USERNAME\""));
        assert!(script.starts_with("set -e"));
        assert!(
            !script.contains("exec "),
            "the second command must still run"
        );
    }

    #[test]
    fn people_who_sign_in_are_members_that_see_no_dag_until_a_group_role_grants_it() {
        let values = golden_values("airflow");
        let config = values["apiServer"]["apiServerConfig"]
            .as_str()
            .expect("the web server config");
        assert!(config.contains("AUTH_USER_REGISTRATION_ROLE = \"stardelt-member\""));
        assert!(!config.contains("AUTH_USER_REGISTRATION_ROLE = \"Viewer\""));
        let script = values["createUserJob"]["args"][2]
            .as_str()
            .expect("the script");
        assert!(script.contains("sm.add_role(\"stardelt-member\")"));
        assert!(script.contains("sm.find_role(\"Viewer\").permissions"));
        assert!(
            script.contains("GLOBAL = {(\"can_read\", \"DAGs\"), (\"can_read\", \"DAG Runs\")}")
        );
    }

    #[test]
    fn trino_identity_values_turn_authentication_on() {
        let values = identity_values("trino");
        assert_eq!(
            values["server"]["config"]["authenticationType"],
            serde_json::json!("PASSWORD,OAUTH2")
        );
        assert_eq!(
            values["server"]["config"]["https"]["port"],
            serde_json::json!(8443)
        );
        assert_eq!(
            values["auth"]["passwordAuthSecret"],
            serde_json::json!("trino-password-db")
        );
        assert_eq!(
            values["coordinator"]["secretMounts"][0]["secretName"],
            serde_json::json!("trino-coordinator-tls")
        );
        let extra = values["server"]["coordinatorExtraConfig"]
            .as_str()
            .expect("a string");
        assert!(extra.contains("http-server.authentication.allow-insecure-over-http=false"));
        assert!(
            extra.contains("http-server.authentication.oauth2.issuer=${ENV:TRINO_OIDC_ISSUER}")
        );
        assert!(
            extra.contains("query.max-execution-time=10m"),
            "the base guards are restated"
        );
        let props = values["additionalConfigProperties"]
            .as_array()
            .expect("a list");
        assert!(props.contains(&serde_json::json!(
            "internal-communication.shared-secret=${ENV:TRINO_INTERNAL_SHARED_SECRET}"
        )));
        assert!(props.contains(&serde_json::json!("http-server.process-forwarded=true")));

        let merged = deep_merge(
            effective_values(
                "trino",
                crate::crd::Profile::Full,
                None,
                Some(&serde_json::json!({
                    "server": {"config": {"authenticationType": "NONE"}}
                })),
            ),
            identity_values("trino"),
        );
        assert_eq!(
            merged["server"]["config"]["authenticationType"],
            serde_json::json!("PASSWORD,OAUTH2")
        );
    }

    /// platform#565: the coordinator must not exit 100 when the IdP is briefly
    /// unavailable. The gate is a chart-level `initContainers.coordinator` entry
    /// that polls the same discovery URL the coordinator uses.
    #[test]
    fn trino_identity_values_wait_for_the_idp() {
        let values = identity_values("trino");
        let init = &values["initContainers"]["coordinator"][0];
        assert_eq!(init["name"], serde_json::json!("wait-for-idp"));
        assert_eq!(
            init["image"],
            serde_json::json!(
                "trinodb/trino:484@sha256:2704eb53935af5e582d63d6033e9bf99d20c325e9b0e30b1016ef59a4773979f"
            )
        );
        assert_eq!(
            init["env"][0]["valueFrom"]["configMapKeyRef"]["name"],
            serde_json::json!("stardelt-identity")
        );
        assert_eq!(
            init["env"][0]["valueFrom"]["configMapKeyRef"]["key"],
            serde_json::json!("issuerUrl")
        );
        assert_eq!(
            init["env"][0]["valueFrom"]["configMapKeyRef"]["optional"],
            serde_json::json!(true)
        );
        assert_eq!(
            init["securityContext"]["allowPrivilegeEscalation"],
            serde_json::json!(false)
        );
        assert_eq!(
            init["securityContext"]["capabilities"]["drop"],
            serde_json::json!(["ALL"])
        );
    }

    /// Pod Security `restricted` admits no pod without a per-container
    /// `securityContext`: the chart's pod/container keys do not reach an init
    /// container. #1722: the release install was refused for the Trino
    /// coordinator because this overlay's `wait-for-idp` had none.
    #[test]
    fn every_init_container_in_the_values_is_restricted() {
        fn check(component: &str, value: &Value, at: &str, seen: &mut usize) {
            match value {
                Value::Object(map) => {
                    for (key, child) in map {
                        let path = format!("{at}.{key}");
                        if key == "initContainers" {
                            let containers: Vec<&Value> = match child {
                                // a chart-level list
                                Value::Array(items) => items.iter().collect(),
                                // a map of lists (`coordinator`, `supersetNode`, …)
                                Value::Object(lists) => {
                                    let mut containers = Vec::new();
                                    for (workload, list) in lists {
                                        let list = list.as_array().unwrap_or_else(|| {
                                            panic!(
                                                "{component}: initContainers.{workload} at \
                                                 {path} is not a list of containers"
                                            )
                                        });
                                        containers.extend(list.iter());
                                    }
                                    containers
                                }
                                _ => panic!("{component}: {path} is not a list of containers"),
                            };
                            for container in containers {
                                *seen += 1;
                                let name = container["name"]
                                    .as_str()
                                    .unwrap_or("<unnamed>")
                                    .to_string();
                                assert_eq!(
                                    container["securityContext"]["allowPrivilegeEscalation"],
                                    serde_json::json!(false),
                                    "{component}: init container {name} at {path} must set \
                                     securityContext.allowPrivilegeEscalation: false"
                                );
                                assert_eq!(
                                    container["securityContext"]["capabilities"]["drop"],
                                    serde_json::json!(["ALL"]),
                                    "{component}: init container {name} at {path} must drop ALL \
                                     capabilities"
                                );
                            }
                        }
                        check(component, child, &path, seen);
                    }
                }
                Value::Array(items) => {
                    for (index, item) in items.iter().enumerate() {
                        check(component, item, &format!("{at}[{index}]"), seen);
                    }
                }
                _ => {}
            }
        }

        // Every component `golden_values`, `identity_values` and `profile_values`
        // know, with the identity overlay merged in as the controller does.
        let mut seen = 0;
        for component in [
            "trino",
            "lakekeeper",
            "jupyterhub",
            "seaweedfs",
            "airflow",
            "superset",
            "openfga",
            "cnpg",
            "barman-cloud",
            "external-secrets",
            "openbao",
            "kafka",
            "spark-operator",
        ] {
            // Both profiles: `profile_values` is one of the layers the test covers.
            for profile in [Profile::Full, Profile::Demo] {
                let values = deep_merge(
                    effective_values(component, profile, None, None),
                    identity_values(component),
                );
                check(component, &values, component, &mut seen);
            }
        }
        // The walk must have looked at the Trino gate and the Superset waiters, or
        // it proves nothing.
        assert!(seen >= 4, "only {seen} init containers were walked");
    }

    #[test]
    fn only_trino_and_lakekeeper_have_identity_values() {
        for component in ["airflow", "cnpg"] {
            assert_eq!(
                identity_values(component),
                serde_json::json!({}),
                "{component}"
            );
        }
    }

    #[test]
    fn lakekeeper_identity_values_authenticate_and_trust_trino() {
        let values = identity_values("lakekeeper");
        let env = values["catalog"]["extraEnv"]
            .as_array()
            .expect("catalog.extraEnv");
        let names: Vec<&str> = env
            .iter()
            .map(|e| e["name"].as_str().expect("a name"))
            .collect();
        assert_eq!(
            names,
            [
                "LAKEKEEPER__OPENID_PROVIDER_URI",
                "LAKEKEEPER__OPENID_AUDIENCE",
                "LAKEKEEPER__TRUSTED_ENGINES__TRINO__TYPE",
                "LAKEKEEPER__TRUSTED_ENGINES__TRINO__OWNER_PROPERTY",
                "LAKEKEEPER__TRUSTED_ENGINES__TRINO__IDENTITIES__OIDC__AUDIENCES",
            ]
        );
        assert_eq!(env[0]["value"], serde_json::json!("__ISSUER_URL__"));
        assert_eq!(
            env[4]["value"],
            serde_json::json!(r#"["lakekeeper-trino"]"#)
        );
    }

    #[test]
    fn streaming_values_set_the_airflow_bus_address() {
        assert_eq!(
            streaming_values("airflow")["kafka"]["bootstrap"],
            serde_json::json!("kafka-kafka-bootstrap:9092")
        );
        assert_eq!(streaming_values("lakekeeper"), serde_json::json!({}));
    }

    #[test]
    fn trino_identity_values_configure_the_group_and_warehouse_files() {
        let values = identity_values("trino");
        let coordinator = &values["coordinator"];
        assert_eq!(
            coordinator["additionalConfigFiles"]["resource-groups.properties"]
                .as_str()
                .unwrap(),
            "resource-groups.configuration-manager=file\n\
             resource-groups.config-file=/etc/trino/warehouses/resource-groups.json\n"
        );
        assert!(
            coordinator["additionalConfigFiles"]["group-provider.properties"]
                .as_str()
                .unwrap()
                .contains("file.group-file=/etc/trino/groups/groups.txt")
        );
        let volumes: Vec<_> = coordinator["additionalVolumes"]
            .as_array()
            .unwrap()
            .iter()
            .map(|v| v["name"].as_str().unwrap())
            .collect();
        assert_eq!(
            volumes,
            vec![
                "trino-groups",
                "trino-warehouses",
                "trino-fscache",
                "trino-dumps"
            ]
        );
        let mounts: Vec<_> = coordinator["additionalVolumeMounts"]
            .as_array()
            .unwrap()
            .iter()
            .map(|m| m["mountPath"].as_str().unwrap())
            .collect();
        assert_eq!(
            mounts,
            vec![
                "/etc/trino/groups",
                "/etc/trino/warehouses",
                "/var/trino/cache",
                "/dumps"
            ]
        );
    }

    #[test]
    fn the_golden_trino_values_stay_anonymous() {
        // The overlay is the only place with an authenticator: a cluster without an IdP must
        // not render one, and a CR must not be able to make it silent either (the overlay is
        // merged last by the controller).
        let text = include_str!("../values/trino.yaml");
        assert!(!text.contains("authenticationType"));
        assert!(!text.contains("passwordAuthSecret"));
        assert!(!text.contains("allow-insecure-over-http=false"));
    }

    #[test]
    fn trino_identity_values_carry_the_file_access_control_rules() {
        let values = identity_values("trino");
        assert_eq!(values["accessControl"]["type"], "configmap");
        let rules: serde_json::Value = serde_json::from_str(
            values["accessControl"]["rules"]["rules.json"]
                .as_str()
                .expect("rules.json"),
        )
        .expect("rules.json is a JSON document");
        let catalogs = rules["catalogs"].as_array().expect("catalogs");
        assert!(
            catalogs
                .iter()
                .any(|r| r["group"] == "stardelt-admins" && r["allow"] == "all")
        );
        // platform#416: `system` is read-only for people (dbt lists relations), tpch/tpcds stay
        // closed. First match wins, so nothing an ordinary person hits before the `system`
        // rule may open that catalog with `"all"`.
        let system_rule = catalogs
            .iter()
            .position(|r| r["catalog"] == "system")
            .expect("a `system` rule");
        assert_eq!(catalogs[system_rule]["allow"], "read-only");
        for rule in &catalogs[..system_rule] {
            if rule.get("group").is_some() {
                continue; // administrators only
            }
            assert_ne!(
                rule["allow"], "all",
                "a rule before the `system` rule lets a non-admin read it with `all`"
            );
            assert!(
                !rule["catalog"].as_str().unwrap_or("").contains("system"),
                "a rule before the `system` rule names it"
            );
        }
        assert!(
            catalogs
                .iter()
                .any(|r| r["catalog"] == "(tpch|tpcds)" && r["allow"] == "none")
        );
        assert!(
            rules["impersonation"]
                .as_array()
                .expect("impersonation")
                .iter()
                .any(|r| {
                    r["original_user"] == "superset"
                        && r["allow"] == serde_json::json!(true)
                        && r["new_user"].as_str().unwrap().contains("[0-9a-f]{8}-")
                })
        );
        // The OPA bridge file does not exist in this crate: listing it would stop Trino.
        let extra = values["server"]["coordinatorExtraConfig"].as_str().unwrap();
        assert!(!extra.contains("access-control.config-files"));
        // The no-IdP path stays without access control (the overlay is merged last).
        assert!(effective_values("trino", Profile::Full, None, None)["accessControl"].is_null());
    }

    #[test]
    fn superset_identity_values_name_the_public_trino_host() {
        let values = identity_values("superset");
        let import = values["extraConfigs"]["import_datasources.yaml"]
            .as_str()
            .expect("import_datasources.yaml");
        assert!(import.contains("trino://superset@trino.__BASE_DOMAIN__:443/warehouse"));
        assert!(import.contains("trino://superset@trino.__BASE_DOMAIN__:443/shared"));
        assert!(import.contains("impersonate_user: true"));
    }

    #[test]
    fn base_domain_is_substituted_in_strings_only() {
        let mut values =
            serde_json::json!({"a": "x.__BASE_DOMAIN__", "b": ["y.__BASE_DOMAIN__"], "n": 1});
        substitute_base_domain(&mut values, "example.com");
        assert_eq!(values["a"], serde_json::json!("x.example.com"));
        assert_eq!(values["b"][0], serde_json::json!("y.example.com"));
        assert_eq!(values["n"], serde_json::json!(1));
    }

    #[test]
    fn namespace_placeholder_is_substituted_in_strings_only() {
        let mut v = serde_json::json!({"a": "x.__NAMESPACE__", "b": ["y.__NAMESPACE__"], "n": 1});
        substitute_namespace(&mut v, "lab");
        assert_eq!(v["a"], serde_json::json!("x.lab"));
        assert_eq!(v["b"][0], serde_json::json!("y.lab"));
        assert_eq!(v["n"], serde_json::json!(1));
    }

    #[test]
    fn the_notebook_reaches_spark_and_the_store_in_its_own_namespace() {
        let mut values = effective_values("jupyterhub", Profile::Full, None, None);
        substitute_namespace(&mut values, "data");
        let single = &values["singleuser"];
        assert!(
            single["extraEnv"].get("SPARK_REMOTE").is_none(),
            "the notebook names its group's cluster, not the shared server: {:?}",
            single["extraEnv"]
                .as_object()
                .and_then(|env| env.get("SPARK_REMOTE"))
        );
        assert_eq!(
            single["extraEnv"]["STARDELT_SECRET_STORE_URL"],
            serde_json::json!("http://openbao.data.svc.cluster.local:8200")
        );
        let rules = single["networkPolicy"]["egress"]
            .as_array()
            .expect("egress rules");
        let labelled = |name: &str| {
            rules
                .iter()
                .find(|rule| {
                    rule["to"][0]["podSelector"]["matchLabels"]["app.kubernetes.io/name"]
                        == serde_json::json!(name)
                })
                .unwrap_or_else(|| panic!("an egress rule for {name}"))
        };
        assert!(
            !rules.iter().any(|rule| {
                rule["to"][0]["podSelector"]["matchLabels"]["app.kubernetes.io/name"]
                    == serde_json::json!("spark-connect")
            }),
            "the shared server's egress rule is gone (#1829): {rules:?}"
        );
        let trino = labelled("trino");
        assert_eq!(trino["ports"][0]["port"], serde_json::json!(8443));
        let store = labelled("openbao");
        assert_eq!(store["ports"][0]["port"], serde_json::json!(8200));
        assert_eq!(
            single["extraEnv"]["STARDELT_NOVA_API_URL"],
            serde_json::json!("http://nova.data.svc.cluster.local:8080")
        );
        let nova = labelled("nova");
        assert_eq!(nova["ports"][0]["port"], serde_json::json!(8080));
        let group = rules
            .iter()
            .find(|rule| {
                rule["to"][0]["podSelector"]["matchExpressions"][0]["key"]
                    == serde_json::json!("sparkoperator.k8s.io/connect-name")
            })
            .expect("a rule for a group's Spark cluster");
        assert_eq!(group["ports"][0]["port"], serde_json::json!(15002));
        // The same rule reaches the group's server in the compute namespace (#1112).
        assert_eq!(
            group["to"][1]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
            serde_json::json!("data-compute")
        );
        assert_eq!(
            group["to"][1]["podSelector"]["matchExpressions"][0]["key"],
            serde_json::json!("sparkoperator.k8s.io/connect-name")
        );
    }

    #[test]
    fn the_notebook_reaches_trino_as_the_person() {
        let values = effective_values("jupyterhub", Profile::Full, None, None);
        let snippet = values["hub"]["extraConfig"]["10-oidc"]
            .as_str()
            .expect("10-oidc");
        assert!(snippet.contains("c.Authenticator.enable_auth_state = True"));
        assert!(snippet.contains("spawner.environment[\"TRINO_TOKEN\"]"));
        assert!(snippet.contains("REQUESTS_CA_BUNDLE"));
        assert_eq!(
            values["hub"]["extraEnv"]["STARDELT_TRINO_URL"]["valueFrom"]["configMapKeyRef"],
            serde_json::json!({ "name": "stardelt-identity", "key": "trinoUrl", "optional": true })
        );
        let single = &values["singleuser"];
        assert_eq!(
            single["image"]["name"],
            "ghcr.io/stardelt/jupyter-singleuser"
        );
        assert!(
            single["image"]["tag"]
                .as_str()
                .unwrap()
                .contains("@sha256:")
        );
        let volume = &single["storage"]["extraVolumes"][0];
        assert_eq!(volume["secret"]["secretName"], "trino-ca");
        assert_eq!(
            volume["secret"]["items"][0],
            serde_json::json!({"key": "tls.crt", "path": "ca.crt"})
        );
        assert_eq!(
            single["storage"]["extraVolumeMounts"][0]["mountPath"],
            "/etc/stardelt/trino-ca"
        );
        assert_eq!(
            single["networkPolicy"]["egress"][0]["ports"][0],
            serde_json::json!({"port": 8443, "protocol": "TCP"})
        );
    }

    #[test]
    fn notebooks_are_framable_by_nova() {
        let values = effective_values("jupyterhub", Profile::Full, None, None);
        let snippet = values["hub"]["extraConfig"]["10-oidc"]
            .as_str()
            .expect("10-oidc");
        assert!(snippet.contains("frame-ancestors 'self' {_nova}"));
        assert!(snippet.contains("STARDELT_NOVA_ORIGIN"));
        assert!(snippet.contains("\"SameSite\": \"None\""));
        for env in [&values["hub"], &values["singleuser"]] {
            assert_eq!(
                env["extraEnv"]["STARDELT_NOVA_URL"]["valueFrom"]["configMapKeyRef"],
                serde_json::json!({ "name": "stardelt-identity", "key": "publicUrl", "optional": true })
            );
        }
    }

    #[test]
    fn openbao_values_mount_the_seal_key_secret() {
        let values = golden_values("openbao");
        assert_eq!(
            values["server"]["extraVolumes"][0]["name"],
            "openbao-seal-key"
        );
        assert_eq!(values["server"]["extraVolumes"][0]["path"], "/openbao/seal");
        assert_eq!(values["injector"]["enabled"], false);
    }

    #[test]
    fn openbao_values_enable_prometheus_metrics() {
        // The platform's listener settings (#607): /v1/sys/metrics answers without
        // a token only with both blocks, and the operator path must not diverge.
        let values = golden_values("openbao");
        let config = values["server"]["standalone"]["config"]
            .as_str()
            .expect("server.standalone.config is a string");
        assert!(config.contains("unauthenticated_metrics_access = true"));
        assert!(config.contains("prometheus_retention_time = \"30s\""));
        assert_eq!(config.matches("telemetry {").count(), 2);
    }

    #[test]
    fn openbao_golden_values_declare_the_restricted_container_fields() {
        // The chart's pod block is already correct; only the container needed the two fields.
        let values = effective_values("openbao", Profile::Full, None, None);
        assert_eq!(
            values["server"]["statefulSet"]["securityContext"]["container"],
            serde_json::json!({
                "allowPrivilegeEscalation": false,
                "capabilities": {"drop": ["ALL"]},
                "seccompProfile": {"type": "RuntimeDefault"}
            })
        );
    }
}

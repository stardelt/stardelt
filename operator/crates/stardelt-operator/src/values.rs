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
#[path = "values_tests.rs"]
mod tests;

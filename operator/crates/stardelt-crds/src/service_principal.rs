//! The `ServicePrincipal` kind (#1628 slice S4): a non-human identity (client credentials) for
//! pipelines, maintenance and collectors, its purposes and audiences, and its probe status. The
//! definitions moved here byte for byte; the operator re-exports every name from `crd.rs`, so
//! `chart/crds/` and `schemas/` do not change.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::condition::Condition;
use crate::pipeline::group_name_ok;

/// What a service principal is for — a pipeline, maintenance, a collector, or the platform's own
/// client. It decides nothing by itself (grants do); it makes the intent visible in `kubectl get`
/// and in Nova.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum PrincipalPurpose {
    /// Runs the tasks of scheduled pipelines (`Pipeline.spec.runAs`).
    #[default]
    Pipeline,
    /// Runs table maintenance (compaction, snapshot expiry).
    Maintenance,
    /// Delivers events or metrics into the platform (for example the query-log collector).
    Collector,
    /// The platform's own client for the catalog (Lakekeeper's management API): grants, warehouses
    /// and the `project_admin` assignment. Not a pipeline identity and not a person.
    Catalog,
}

/// What a principal's tokens are valid for (the `aud` claim of its access token).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum PrincipalAudience {
    /// The query engine.
    Trino,
    /// The catalog.
    Lakekeeper,
    /// The catalog, as the trusted-engine audience: only a client that carries it may write
    /// the reserved view property `trino.run-as-owner` (#486/#393). Never a person's client.
    #[serde(rename = "lakekeeper-trino")]
    LakekeeperTrino,
}

/// A secret that already holds the credentials of an app registration made by the identity
/// provider's administrator (`identity.mode: external`). The Secret must be in the same namespace
/// and have the keys `client-id` and `client-secret`.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct ExistingSecretRef {
    #[schemars(
        length(min = 1, max = 253),
        regex(pattern = r"^[a-z0-9]([-a-z0-9.]*[a-z0-9])?$")
    )]
    pub name: String,
}

/// A non-human identity for jobs, maintenance and collectors (decisions D20 and D21, internal note
/// `design/scheduled-jobs.md`). With the platform identity provider the operator creates a client
/// with a service account and the audiences below and writes its credentials to the Secret
/// `sp-<name>`; with an external provider it only checks the Secret named in `existingSecretRef`.
/// The owner group's members may name the principal as a pipeline's `runAs`; nobody may read the Secret.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "ServicePrincipal",
    namespaced,
    status = "ServicePrincipalStatus",
    shortname = "sp",
    doc = "A non-human identity (client credentials) for pipelines, maintenance and collectors."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.audiences.all(a, self.audiences.exists_one(b, b == a))",
        "message": "each audience may appear once"
    }
]))]
pub struct ServicePrincipalSpec {
    /// The group whose members may use the principal. Members never read its credentials.
    #[serde(rename = "ownerGroup")]
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub owner_group: String,
    #[serde(default)]
    pub purpose: PrincipalPurpose,
    /// What the principal's tokens are valid for; at least one, both engines by default
    /// (`trino` for SQL, `lakekeeper` for the `spark` session in a notebook).
    #[serde(default = "default_principal_audiences")]
    #[schemars(length(min = 1, max = 2))]
    pub audiences: Vec<PrincipalAudience>,
    /// Only with an external identity provider: the Secret that holds the app registration's credentials.
    #[serde(
        default,
        rename = "existingSecretRef",
        skip_serializing_if = "Option::is_none"
    )]
    pub existing_secret_ref: Option<ExistingSecretRef>,
}

fn default_principal_audiences() -> Vec<PrincipalAudience> {
    // Both, because a principal is created before its tasks are known: a SQL task calls Trino,
    // while the `spark` session in a notebook calls Lakekeeper's REST catalog. An extra audience is
    // harmless to the engine that does not use it; a missing `lakekeeper` is an opaque Iceberg
    // `NotAuthorizedException` after the pod has already started (operator#168).
    vec![PrincipalAudience::Trino, PrincipalAudience::Lakekeeper]
}

impl ServicePrincipalSpec {
    /// The rules the schema enforces, repeated for the controller and the tests, plus the resource name.
    pub fn validate(&self, name: &str) -> Result<(), String> {
        let bytes = name.as_bytes();
        let name_ok = !name.is_empty()
            && name.len() <= 40
            && bytes[0].is_ascii_lowercase()
            && bytes[bytes.len() - 1] != b'-'
            && bytes
                .iter()
                .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-');
        if !name_ok {
            return Err(format!(
                "service principal name `{name}` must be 1 to 40 lower-case letters, digits and dashes, starting with a letter"
            ));
        }
        if !group_name_ok(&self.owner_group) {
            return Err("ownerGroup must be a valid group name".to_string());
        }
        let unique: std::collections::BTreeSet<_> =
            self.audiences.iter().map(|a| format!("{a:?}")).collect();
        if self.audiences.is_empty() || unique.len() != self.audiences.len() {
            return Err("audiences must list each audience once, at least one".to_string());
        }
        Ok(())
    }
}

/// The client id of the principal `name` in the identity provider (platform mode) and the name of
/// the Secret that holds its credentials: `client-id`, `client-secret`, `token-url` and `subject`.
pub fn principal_client_id(name: &str) -> String {
    format!("sp-{name}")
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct ServicePrincipalStatus {
    /// True when the client exists (or the referenced Secret is valid) and the Secret is written.
    #[serde(default)]
    pub ready: bool,
    #[serde(default, rename = "clientId", skip_serializing_if = "Option::is_none")]
    pub client_id: Option<String>,
    #[serde(
        default,
        rename = "secretName",
        skip_serializing_if = "Option::is_none"
    )]
    pub secret_name: Option<String>,
    /// The identity provider's user id of this principal (the `sub` of its tokens), written in
    /// platform mode after the client converges. The query log records it as the engine user;
    /// Nova maps it back to `spec.ownerGroup` so a team sees its principals' queries
    /// (stardelt-nova#116). External mode leaves it unset: the provider's administrator owns
    /// the account and the operator never talks to that provider.
    #[serde(default, rename = "subject", skip_serializing_if = "Option::is_none")]
    pub subject: Option<String>,
    /// The catalog principal of this principal's workloads: `kubernetes~<ServiceAccount UID>`
    /// of the ServiceAccount `sp-<name>` the operator creates next to it (#492). Set in every
    /// identity mode: it does not depend on the identity provider.
    #[serde(
        default,
        rename = "workloadIdentity",
        skip_serializing_if = "Option::is_none"
    )]
    pub workload_identity: Option<String>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
}

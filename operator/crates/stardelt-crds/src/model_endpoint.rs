//! The `ModelEndpoint` kind (#1628 slice S4): the plug to the customer's own
//! OpenAI-compatible model endpoint (D46), its limits and its probe status. The definitions
//! moved here byte for byte; the operator re-exports every name from `crd.rs`, so
//! `chart/crds/` and `schemas/` do not change.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::condition::Condition;
use crate::connection_key_ref::ConnectionKeyRef;

/// Where a model endpoint runs: in the customer's network, or at a cloud provider (prompts leave the cluster).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "kebab-case")]
pub enum ModelLocation {
    #[default]
    OnPremise,
    Cloud,
}

/// What a model endpoint is used for.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "lowercase")]
pub enum ModelPurpose {
    Ask,
    Agents,
}

/// Token limits; absent means no limit.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
pub struct ModelQuota {
    #[serde(
        default,
        rename = "perGroupMonthlyTokens",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(range(min = 1, max = 10_000_000_000i64))]
    pub per_group_monthly_tokens: Option<i64>,
    #[serde(
        default,
        rename = "perPersonDailyTokens",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(range(min = 1, max = 1_000_000_000i64))]
    pub per_person_daily_tokens: Option<i64>,
}

/// The plug to the customer's own OpenAI-compatible model endpoint (D46). stardelt ships no model.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "ModelEndpoint",
    namespaced,
    status = "ModelEndpointStatus",
    shortname = "me",
    doc = "The customer's own OpenAI-compatible model endpoint: URL, model, key, where it runs, what it is for and how much each group may use."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.location != 'cloud' || self.url.startsWith('https://')",
        "message": "a cloud endpoint must use https"
    },
    {
        "rule": "self.purposes.all(p, self.purposes.exists_one(q, q == p))",
        "message": "each purpose may appear once"
    }
]))]
pub struct ModelEndpointSpec {
    /// The OpenAI-compatible base URL, for example `https://llm.internal.example/v1`.
    #[schemars(length(min = 8, max = 512), regex(pattern = r"^https?://"))]
    pub url: String,
    /// The model id the endpoint serves.
    #[schemars(length(min = 1, max = 200))]
    pub model: String,
    /// The API key: a key of a `Connection` in the same namespace. Absent for a keyless in-cluster endpoint.
    #[serde(default, rename = "keyRef", skip_serializing_if = "Option::is_none")]
    pub key_ref: Option<ConnectionKeyRef>,
    #[serde(default)]
    pub location: ModelLocation,
    #[serde(default = "default_model_purposes")]
    #[schemars(length(min = 1, max = 2))]
    pub purposes: Vec<ModelPurpose>,
    /// May query results (rows) be sent to this model? Off by default.
    #[serde(default, rename = "sendRows")]
    pub send_rows: bool,
    /// May the log text of pipeline tasks be sent to this model? On by default: the Agent needs a failed run's log to say why it failed (stardelt/stardelt#3100). A task that prints rows puts them in its log; turn this off for a model that must never see any.
    #[serde(default = "default_send_logs", rename = "sendLogs")]
    pub send_logs: bool,
    /// May a query result of exactly one row and one column (a count, a sum, a maximum) be sent to this model when sendRows is off? Off by default: a single number can still be sensitive (stardelt/stardelt#3112).
    #[serde(default, rename = "sendAggregates")]
    pub send_aggregates: bool,
    /// May this model act in Agent mode (propose changes the person approves)? Off by default; Ask always works.
    #[serde(default, rename = "agentWrites")]
    pub agent_writes: bool,
    /// At most this many model calls per task in Ask and Agent mode, 1 to 16. Default 16.
    #[serde(default = "default_max_model_calls", rename = "maxModelCalls")]
    #[schemars(range(min = 1, max = 16))]
    pub max_model_calls: u32,
    /// At most this many tool calls per task in Ask and Agent mode, 1 to 24. Default 24.
    #[serde(default = "default_max_tool_calls", rename = "maxToolCalls")]
    #[schemars(range(min = 1, max = 24))]
    pub max_tool_calls: u32,
    /// At most this many plan proposals per task in Agent mode, 1 to 3. Default 3.
    #[serde(default = "default_max_proposals", rename = "maxProposals")]
    #[schemars(range(min = 1, max = 3))]
    pub max_proposals: u32,
    /// At most this many minutes one task may run in Ask and Agent mode, 1 to 10. Default 10.
    #[serde(default = "default_max_minutes", rename = "maxMinutes")]
    #[schemars(range(min = 1, max = 10))]
    pub max_minutes: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub quota: Option<ModelQuota>,
}

pub fn default_model_purposes() -> Vec<ModelPurpose> {
    vec![ModelPurpose::Ask, ModelPurpose::Agents]
}

pub fn default_max_model_calls() -> u32 {
    16
}

pub fn default_max_tool_calls() -> u32 {
    24
}

pub fn default_max_proposals() -> u32 {
    3
}

pub fn default_max_minutes() -> u32 {
    10
}

pub fn default_send_logs() -> bool {
    true
}

/// What Nova's probe found (slice c writes it).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct ModelEndpointStatus {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reachable: Option<bool>,
    #[serde(
        default,
        rename = "toolCalling",
        skip_serializing_if = "Option::is_none"
    )]
    pub tool_calling: Option<bool>,
    #[serde(
        default,
        rename = "jsonOutput",
        skip_serializing_if = "Option::is_none"
    )]
    pub json_output: Option<bool>,
    #[serde(
        default,
        rename = "contextTokens",
        skip_serializing_if = "Option::is_none"
    )]
    pub context_tokens: Option<i64>,
    #[serde(default, rename = "checkedAt", skip_serializing_if = "Option::is_none")]
    pub checked_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// The conditions Nova reports for this endpoint. `Ready` is `True` when the last probe
    /// found an endpoint that answers and returns a tool call; `False` with a `reason` and a
    /// `message` names what is missing. The `Condition` shape every other status in this file
    /// uses — no new type.
    #[serde(default, rename = "conditions", skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
}

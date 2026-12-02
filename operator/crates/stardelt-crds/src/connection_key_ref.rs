//! The reference to one key of a `Connection` (#1628 slice S4): where an environment
//! variable's value comes from when it is not written in the spec. `SparkEnvVar` and
//! `ModelEndpointSpec.keyRef` both name it, so it lives here rather than with either kind.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// Where an environment variable's value comes from when it is not written in the spec.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct ConnectionKeyRef {
    /// Name of a `Connection` in the same namespace.
    #[serde(rename = "name")]
    #[schemars(length(min = 1, max = 40), regex(pattern = r"^[a-z0-9][a-z0-9-]*$"))]
    pub name: String,
    /// The key inside that connection's synced Secret.
    #[serde(rename = "key")]
    #[schemars(length(min = 1, max = 63), regex(pattern = r"^[A-Za-z][A-Za-z0-9_]*$"))]
    pub key: String,
}

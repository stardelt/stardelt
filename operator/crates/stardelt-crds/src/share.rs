//! The `Share` kind (#49 slice 1): one share of tables, the Recipient resources allowed to
//! read them, for the Delta Sharing protocol and Iceberg REST recipients. This slice carries
//! the types and the rules; nothing serves it yet.

use crate::condition::Condition;
use crate::pipeline::group_name_ok;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

/// One share of tables: `catalog.schema.table` names and the `Recipient` resources allowed to
/// read them.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "Share",
    namespaced,
    status = "ShareStatus",
    shortname = "shr",
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    doc = "One share of tables: catalog.schema.table names and the Recipient resources allowed to read them, for the Delta Sharing protocol and Iceberg REST recipients (#49). The resource is validated, nothing serves it yet."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.tables.all(t, self.tables.exists_one(u, u == t))",
        "message": "spec.tables lists each table once"
    },
    {
        "rule": "!has(self.recipients) || self.recipients.all(r, self.recipients.exists_one(s, s == r))",
        "message": "spec.recipients lists each recipient once"
    }
]))]
pub struct ShareSpec {
    /// The Keycloak group that manages this share.
    #[serde(rename = "ownerGroup")]
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub owner_group: String,
    /// What the share holds, for people reading it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 500))]
    pub description: Option<String>,
    /// The shared tables as `catalog.schema.table`, 1 to 50, each listed once.
    #[schemars(length(min = 1, max = 50), inner(length(min = 5, max = 512)))]
    pub tables: Vec<String>,
    /// Names of `Recipient` resources in the same namespace allowed to read the share.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(max = 20),
        inner(
            length(min = 1, max = 63),
            regex(pattern = r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")
        )
    )]
    pub recipients: Vec<String>,
}

impl ShareSpec {
    /// The rules the schema enforces, repeated so Nova and the tests refuse what admission
    /// would, as the other `validate()`s in this crate do.
    pub fn validate(&self) -> Result<(), String> {
        if !group_name_ok(&self.owner_group) {
            return Err("ownerGroup must be a valid group name".into());
        }
        if self
            .description
            .as_deref()
            .is_some_and(|description| description.chars().count() > 500)
        {
            return Err("description must be at most 500 characters".into());
        }
        if self.tables.is_empty() || self.tables.len() > 50 {
            return Err("tables must hold 1 to 50 tables".into());
        }
        for table in &self.tables {
            let parts: Vec<&str> = table.split('.').collect();
            let shape_ok = parts.len() == 3
                && parts
                    .iter()
                    .all(|part| !part.is_empty() && !part.chars().any(char::is_whitespace));
            if !shape_ok {
                return Err(format!(
                    "shared table `{table}` is not catalog.schema.table"
                ));
            }
        }
        for (index, table) in self.tables.iter().enumerate() {
            if self.tables[..index].contains(table) {
                return Err(format!("shared table `{table}` is listed twice"));
            }
        }
        if self.recipients.len() > 20 {
            return Err("recipients holds at most 20 recipient names".into());
        }
        for name in &self.recipients {
            if !recipient_name_ok(name) {
                return Err(format!(
                    "recipient `{name}` must be 1 to 63 lower-case letters, digits and dashes, starting and ending with a letter or digit"
                ));
            }
        }
        for (index, name) in self.recipients.iter().enumerate() {
            if self.recipients[..index].contains(name) {
                return Err(format!("recipient `{name}` is listed twice"));
            }
        }
        Ok(())
    }
}

fn recipient_name_ok(name: &str) -> bool {
    let bytes = name.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 63
        && (bytes[0].is_ascii_lowercase() || bytes[0].is_ascii_digit())
        && (bytes[bytes.len() - 1].is_ascii_lowercase() || bytes[bytes.len() - 1].is_ascii_digit())
        && bytes
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// What the operator last did with the share.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct ShareStatus {
    /// The share's phase; nothing reconciles it yet.
    #[serde(default)]
    pub phase: String,
    #[serde(default, rename = "conditions", skip_serializing_if = "Vec::is_empty")]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
}

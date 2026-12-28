//! The `Volume` kind (#1628 slice S4): a governed folder of files in the object store with an
//! owner group and grants, its validation, status and derived prefix. The definitions moved
//! here byte for byte; the operator re-exports every name from `crd.rs`, so `chart/crds/` and
//! `schemas/` do not change.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::condition::Condition;
use crate::pipeline::connection_name_ok;

/// What a volume holds. A `libraries` volume is code that every reader executes, so it
/// restricts `write` to groups that also manage it (decision D28, internal note
/// `design/volumes.md` §5).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum VolumePurpose {
    /// Files of any kind: drops, exports, model artifacts, notebook output.
    #[default]
    Data,
    /// Wheels and requirement files, installed into readers' environments.
    Libraries,
}

/// What a grant lets a group do: `read` a file or list a folder, `write` upload, change or
/// delete one, `manage` change the grants and delete the volume.
#[derive(
    Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, PartialOrd, Ord,
)]
#[serde(rename_all = "lowercase")]
pub enum VolumeVerb {
    Read,
    Write,
    Manage,
}

/// One group's rights on a volume. Subjects are groups, never users.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct VolumeGrant {
    /// The Keycloak group whose members hold these verbs.
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub group: String,
    /// At least one verb; each verb at most once.
    #[schemars(length(min = 1, max = 3))]
    pub verbs: Vec<VolumeVerb>,
}

/// Storage the platform owns: the volume gets `volumes/<catalog>/<name>/` in the platform
/// object store. `managed: {}` selects it.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
pub struct ManagedStorage {}

/// A prefix in the customer's own bucket, reached through an `s3` connection.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct ExternalStorage {
    /// Name of the `s3` connection that holds the endpoint, bucket and credentials.
    #[schemars(
        length(min = 1, max = 40),
        regex(pattern = r"^[a-z]([-a-z0-9]*[a-z0-9])?$")
    )]
    pub connection: String,
    /// Key prefix inside the bucket; absent means the prefix the connection already scopes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(length(max = 512), regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9_./-]*$"))]
    pub prefix: Option<String>,
}

/// Where a volume's files live: exactly one of platform-managed storage or an external
/// prefix. Files live in the volume bucket, never in the table bucket (D28).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct VolumeStorage {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub managed: Option<ManagedStorage>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub external: Option<ExternalStorage>,
}

/// A governed folder of files in the object store with an owner group and grants.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "Volume",
    namespaced,
    status = "VolumeStatus",
    shortname = "vol",
    doc = "A governed folder of files in the object store with an owner group and grants."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "has(self.storage.managed) != has(self.storage.external)",
        "message": "storage must be either managed or external, not both and not neither"
    },
    {
        "rule": "!has(self.storage.external) || !has(self.storage.external.prefix) || (!self.storage.external.prefix.contains('..') && !self.storage.external.prefix.contains('//'))",
        "message": "an external prefix must not contain .. or //"
    },
    {
        "rule": "self.grants.all(g, self.grants.exists_one(h, h.group == g.group))",
        "message": "each group may appear once in grants"
    },
    {
        "rule": "self.grants.all(g, g.verbs.all(v, g.verbs.exists_one(w, w == v)))",
        "message": "a verb may appear once per grant"
    },
    {
        "rule": "self.purpose != 'libraries' || self.grants.all(g, !('write' in g.verbs) || ('manage' in g.verbs))",
        "message": "on a libraries volume only a group that also manages it may write"
    }
]))]
pub struct VolumeSpec {
    /// The catalog (Lakehouse) this volume belongs to; the owner group is inherited.
    #[schemars(
        length(min = 1, max = 40),
        regex(pattern = r"^[a-z]([-a-z0-9]*[a-z0-9])?$")
    )]
    pub catalog: String,
    #[serde(default)]
    pub purpose: VolumePurpose,
    pub storage: VolumeStorage,
    #[serde(default)]
    #[schemars(length(max = 20))]
    pub grants: Vec<VolumeGrant>,
}

impl VolumeSpec {
    /// The rules the schema's CEL validations also enforce, plus the resource name, in one
    /// place for the controller and the tests.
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
                "volume name `{name}` must be 1 to 40 lower-case letters, digits and dashes, starting with a letter"
            ));
        }
        if self.storage.managed.is_some() == self.storage.external.is_some() {
            return Err(
                "storage must be either managed or external, not both and not neither".to_string(),
            );
        }
        if let Some(external) = &self.storage.external {
            if !connection_name_ok(&external.connection) {
                return Err(format!(
                    "external.connection `{}` must be 1 to 40 lower-case letters, digits and dashes, starting with a letter",
                    external.connection
                ));
            }
            if let Some(prefix) = &external.prefix {
                if prefix.contains("..") || prefix.contains("//") {
                    return Err("an external prefix must not contain .. or //".to_string());
                }
                if prefix.starts_with('/')
                    || prefix.contains('\\')
                    || prefix.chars().any(char::is_control)
                {
                    return Err(
                        "an external prefix must not start with / or contain backslash or control characters"
                            .to_string(),
                    );
                }
            }
        }
        let groups: std::collections::BTreeSet<&str> =
            self.grants.iter().map(|g| g.group.as_str()).collect();
        if groups.len() != self.grants.len() {
            return Err("each group may appear once in grants".to_string());
        }
        for grant in &self.grants {
            let verbs: std::collections::BTreeSet<&VolumeVerb> = grant.verbs.iter().collect();
            if verbs.len() != grant.verbs.len() {
                return Err("a verb may appear once per grant".to_string());
            }
        }
        if self.purpose == VolumePurpose::Libraries
            && !self.grants.iter().all(|g| {
                !g.verbs.contains(&VolumeVerb::Write) || g.verbs.contains(&VolumeVerb::Manage)
            })
        {
            return Err(
                "on a libraries volume only a group that also manages it may write".to_string(),
            );
        }
        Ok(())
    }

    /// `volumes/<catalog>/<name>/` for managed storage, or the external prefix (an empty
    /// string when the connection already scopes one).
    pub fn derived_prefix(&self, name: &str) -> String {
        if self.storage.managed.is_some() {
            format!("volumes/{}/{name}/", self.catalog)
        } else {
            self.storage
                .external
                .as_ref()
                .and_then(|external| external.prefix.clone())
                .unwrap_or_default()
        }
    }
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct VolumeStatus {
    /// True when the volume's storage is usable and its prefix is resolved: the catalog
    /// exists and, for an external volume, its connection is usable, valid and synced.
    #[serde(default)]
    pub ready: bool,
    /// The object-store prefix the volume maps to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prefix: Option<String>,
    #[serde(default, rename = "sizeBytes", skip_serializing_if = "Option::is_none")]
    pub size_bytes: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objects: Option<i64>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
}

//! The `AgentPod` kind (#2384 slice 1): one agent pod per person, created by Nova and rendered
//! by the operator. This slice carries the types and the rules; nothing renders it yet.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

fn default_idle_stop_minutes() -> i32 {
    60
}

/// One person's agent pod: who it acts as, the image it runs, the model it reaches through Nova,
/// and when it stops by itself.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "AgentPod",
    namespaced,
    status = "AgentPodStatus",
    shortname = "apod",
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    doc = "One agent pod per person: the person's identity-provider subject, their last-known groups, the agent image, the model endpoint and an idle stop. Nova creates it from the Agent panel; the operator renders the ServiceAccount, the Pod and the egress-only NetworkPolicy (#2384)."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.image.matches('^ghcr[.]io/stardelt/agent(:[A-Za-z0-9_][A-Za-z0-9._-]{0,127}(@sha256:[0-9a-f]{64})?|@sha256:[0-9a-f]{64})$')",
        "message": "the agent image is ghcr.io/stardelt/agent, by tag, by digest, or both"
    },
    {
        "rule": "!has(self.groups) || self.groups.all(g, g.matches('^[A-Za-z0-9][A-Za-z0-9._-]*$') && g.size() <= 64)",
        "message": "spec.groups entries are 1 to 64 letters, digits and `.`, `_`, `-`, starting with a letter or digit"
    },
    {
        "rule": "!has(self.groups) || self.groups.all(g, self.groups.exists_one(h, h == g))",
        "message": "spec.groups names each group once"
    },
    {
        "rule": "self.owner == oldSelf.owner",
        "message": "spec.owner is fixed: the pod acts as the person it was created for"
    }
]))]
pub struct AgentPodSpec {
    /// The person's identity-provider subject: Keycloak's `sub` or Entra's `oid`. The pod acts as
    /// this person and nobody else.
    #[schemars(
        length(min = 1, max = 128),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._@|-]*$")
    )]
    pub owner: String,
    /// The person's groups as Nova last saw them, copied into the resource at creation so the
    /// operator never calls the identity provider. Optional and bounded.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(max = 32),
        inner(
            length(min = 1, max = 64),
            regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
        )
    )]
    pub groups: Vec<String>,
    /// The agent harness image: `ghcr.io/stardelt/agent:<tag>`,
    /// `ghcr.io/stardelt/agent@sha256:<64 lower-case hex>` or the pinned form
    /// `ghcr.io/stardelt/agent:<tag>@sha256:<64 lower-case hex>`.
    #[schemars(
        length(min = 1, max = 512),
        regex(
            pattern = r"^ghcr[.]io/stardelt/agent(:[A-Za-z0-9_][A-Za-z0-9._-]{0,127}(@sha256:[0-9a-f]{64})?|@sha256:[0-9a-f]{64})$"
        )
    )]
    pub image: String,
    /// Name of a `ModelEndpoint` in the same namespace: the model the pod reaches through Nova.
    #[serde(rename = "modelEndpoint")]
    #[schemars(
        length(min = 1, max = 63),
        regex(pattern = r"^[a-z0-9]([a-z0-9-]*[a-z0-9])?$")
    )]
    pub model_endpoint: String,
    /// Minutes without a call before the pod stops. Never `0`: a person's pod always has an end.
    #[serde(default = "default_idle_stop_minutes", rename = "idleStopMinutes")]
    #[schemars(range(min = 1, max = 1440))]
    pub idle_stop_minutes: i32,
}

impl AgentPodSpec {
    /// The rules the schema enforces, repeated so the controller and the tests refuse what
    /// admission would (D33/D34), as the other `validate()`s in this crate do.
    pub fn validate(&self) -> Result<(), String> {
        let owner = self.owner.as_bytes();
        let owner_ok = !owner.is_empty()
            && owner.len() <= 128
            && owner[0].is_ascii_alphanumeric()
            && owner.iter().all(|b| {
                b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'@' | b'|' | b'-')
            });
        if !owner_ok {
            return Err(
                "spec.owner must be 1 to 128 letters, digits and `.`, `_`, `@`, `|`, `-`, starting with a letter or digit".into(),
            );
        }
        if self.groups.len() > 32 {
            return Err("spec.groups holds at most 32 groups".into());
        }
        for group in &self.groups {
            let bytes = group.as_bytes();
            let ok = !bytes.is_empty()
                && bytes.len() <= 64
                && bytes[0].is_ascii_alphanumeric()
                && bytes
                    .iter()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-'));
            if !ok {
                return Err(format!(
                    "spec.groups entry `{group}` must be 1 to 64 letters, digits and `.`, `_`, `-`, starting with a letter or digit"
                ));
            }
        }
        for (index, group) in self.groups.iter().enumerate() {
            if self.groups[..index].contains(group) {
                return Err("spec.groups names each group once".into());
            }
        }
        if !agent_image_ok(&self.image) {
            return Err(
                "spec.image must be ghcr.io/stardelt/agent:<tag>, ghcr.io/stardelt/agent@sha256:<64 lower-case hex digits>, or ghcr.io/stardelt/agent:<tag>@sha256:<64 lower-case hex digits>".into(),
            );
        }
        if !model_endpoint_ok(&self.model_endpoint) {
            return Err(
                "spec.modelEndpoint must be 1 to 63 lower-case letters, digits and dashes, starting and ending with a letter or digit".into(),
            );
        }
        if !(1..=1440).contains(&self.idle_stop_minutes) {
            return Err("idleStopMinutes must be between 1 and 1440".into());
        }
        Ok(())
    }
}

/// A `ModelEndpoint` name: 1 to 63 bytes, lower-case letters, digits and dashes, starting and
/// ending with a letter or digit.
pub(crate) fn model_endpoint_ok(name: &str) -> bool {
    let endpoint = name.as_bytes();
    !endpoint.is_empty()
        && endpoint.len() <= 63
        && (endpoint[0].is_ascii_lowercase() || endpoint[0].is_ascii_digit())
        && (endpoint[endpoint.len() - 1].is_ascii_lowercase()
            || endpoint[endpoint.len() - 1].is_ascii_digit())
        && endpoint
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
}

/// `ghcr.io/stardelt/agent:<tag>`, `ghcr.io/stardelt/agent@sha256:<64 lower-case hex>` or the
/// pinned form `ghcr.io/stardelt/agent:<tag>@sha256:<64 lower-case hex>`; no other repository,
/// so the pod can only run the image the platform builds (#2384, #2486).
pub(crate) fn agent_image_ok(image: &str) -> bool {
    const REPOSITORY: &str = "ghcr.io/stardelt/agent";
    let Some(rest) = image.strip_prefix(REPOSITORY) else {
        return false;
    };
    let (tag, digest) = match rest.split_once('@') {
        Some((tag, digest)) => (tag, Some(digest)),
        None => (rest, None),
    };
    if let Some(digest) = digest {
        let Some(hex) = digest.strip_prefix("sha256:") else {
            return false;
        };
        let lower_hex = hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b));
        if !lower_hex {
            return false;
        }
    }
    if tag.is_empty() {
        return digest.is_some();
    }
    let Some(tag) = tag.strip_prefix(':') else {
        return false;
    };
    let bytes = tag.as_bytes();
    !bytes.is_empty()
        && bytes.len() <= 128
        && (bytes[0].is_ascii_alphanumeric() || bytes[0] == b'_')
        && bytes
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
}

/// What the operator last did with the pod.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct AgentPodStatus {
    /// `Pending`, `Running`, `Stopped` or `Failed`.
    #[serde(default)]
    pub phase: String,
    /// `metadata.name` of the Pod the operator rendered.
    #[serde(default, rename = "podName", skip_serializing_if = "Option::is_none")]
    pub pod_name: Option<String>,
    /// `metadata.uid` of that Pod. Nova binds an agent pod's projected token to it: the token
    /// carries the UID of the pod the kubelet minted it for, so a pod that merely took the
    /// recorded name is refused (#2384 slice 3a).
    #[serde(default, rename = "podUid", skip_serializing_if = "Option::is_none")]
    pub pod_uid: Option<String>,
    /// The last heartbeat Nova sent, RFC 3339. The idle stop reads it.
    #[serde(
        default,
        rename = "lastUsedAt",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_used_at: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
}

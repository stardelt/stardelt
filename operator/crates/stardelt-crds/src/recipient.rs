//! The `Recipient` kind (#49 slice 1): one external recipient of shared tables, with its
//! display name, managing group, expiry and optional IP allow-list. This slice carries the
//! types and the rules; nothing issues or serves a profile yet.

use crate::condition::Condition;
use crate::pipeline::group_name_ok;
use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use std::net::IpAddr;

/// One external recipient of shared tables: Nova issues its Delta Sharing profile once and
/// stores the token hashed (#49).
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "Recipient",
    namespaced,
    status = "RecipientStatus",
    shortname = "rcpt",
    printcolumn = r#"{"name":"Phase","type":"string","jsonPath":".status.phase"}"#,
    doc = "One external recipient of shared tables: display name, managing group, expiry and an optional IP allow-list; Nova issues its Delta Sharing profile once and stores the token hashed (#49). The resource is validated, nothing serves it yet."
)]
pub struct RecipientSpec {
    /// A person-readable name for the recipient, for example `Partner BI`.
    #[serde(
        default,
        rename = "displayName",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(min = 1, max = 100))]
    pub display_name: Option<String>,
    /// The Keycloak group that manages this recipient.
    #[serde(rename = "ownerGroup")]
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub owner_group: String,
    /// When the recipient stops having access, an RFC 3339 timestamp such as
    /// `2027-01-15T00:00:00Z`.
    #[serde(rename = "expiresAt")]
    #[schemars(
        length(min = 20, max = 35),
        regex(
            pattern = r"^[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(\.[0-9]{1,9})?(Z|[+-][0-9]{2}:[0-9]{2})$"
        )
    )]
    pub expires_at: String,
    /// IP addresses or CIDR ranges the recipient may read from; empty means no restriction.
    #[serde(default, rename = "allowedIps", skip_serializing_if = "Vec::is_empty")]
    #[schemars(
        length(max = 16),
        inner(
            length(min = 2, max = 45),
            regex(pattern = r"^[0-9A-Fa-f:.]+(/[0-9]{1,3})?$")
        )
    )]
    pub allowed_ips: Vec<String>,
}

impl RecipientSpec {
    /// The rules the schema enforces, repeated so Nova and the tests refuse what admission
    /// would, as the other `validate()`s in this crate do.
    pub fn validate(&self) -> Result<(), String> {
        if !group_name_ok(&self.owner_group) {
            return Err("ownerGroup must be a valid group name".into());
        }
        if let Some(display_name) = &self.display_name {
            let length = display_name.chars().count();
            if !(1..=100).contains(&length) {
                return Err("displayName must be 1 to 100 characters".into());
            }
        }
        if !rfc3339_shape_ok(&self.expires_at) {
            return Err(
                "expiresAt must be an RFC 3339 timestamp such as 2027-01-15T00:00:00Z".into(),
            );
        }
        if self.allowed_ips.len() > 16 {
            return Err("allowedIps holds at most 16 entries".into());
        }
        for entry in &self.allowed_ips {
            if !ip_or_cidr_ok(entry) {
                return Err(format!(
                    "allowedIps entry `{entry}` is not an IP address or CIDR range"
                ));
            }
        }
        Ok(())
    }
}

fn digits(b: &[u8], range: std::ops::Range<usize>) -> bool {
    b.get(range)
        .is_some_and(|s| s.iter().all(u8::is_ascii_digit))
}

fn rfc3339_shape_ok(text: &str) -> bool {
    let b = text.as_bytes();
    if b.len() < 20 || b.len() > 35 {
        return false;
    }
    if !(digits(b, 0..4)
        && b[4] == b'-'
        && digits(b, 5..7)
        && b[7] == b'-'
        && digits(b, 8..10)
        && b[10] == b'T'
        && digits(b, 11..13)
        && b[13] == b':'
        && digits(b, 14..16)
        && b[16] == b':'
        && digits(b, 17..19))
    {
        return false;
    }
    let mut i = 19;
    if b.get(i) == Some(&b'.') {
        i += 1;
        let start = i;
        while i < b.len() && b[i].is_ascii_digit() {
            i += 1;
        }
        if !(1..=9).contains(&(i - start)) {
            return false;
        }
    }
    match b.get(i) {
        Some(b'Z') => i + 1 == b.len(),
        Some(b'+') | Some(b'-') => {
            i + 6 == b.len()
                && digits(b, i + 1..i + 3)
                && b[i + 3] == b':'
                && digits(b, i + 4..i + 6)
        }
        _ => false,
    }
}

fn ip_or_cidr_ok(text: &str) -> bool {
    match text.split_once('/') {
        None => text.parse::<IpAddr>().is_ok(),
        Some((addr, prefix)) => {
            let Ok(ip) = addr.parse::<IpAddr>() else {
                return false;
            };
            if prefix.is_empty() || prefix.len() > 3 || !prefix.bytes().all(|b| b.is_ascii_digit())
            {
                return false;
            }
            let Ok(prefix) = prefix.parse::<u8>() else {
                return false;
            };
            match ip {
                IpAddr::V4(_) => prefix <= 32,
                IpAddr::V6(_) => prefix <= 128,
            }
        }
    }
}

/// What the operator last did with the recipient.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct RecipientStatus {
    /// The recipient's phase; nothing reconciles it yet.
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

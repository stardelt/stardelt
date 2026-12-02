//! The `SqlWarehouse` kind (#1628 slice S4): the compute class inside a `Lakehouse`, its
//! validation and its status. The definitions moved here byte for byte; the operator
//! re-exports every name from `crd.rs`, so `chart/crds/` and `schemas/` do not change.

use kube::CustomResource;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use crate::condition::Condition;

/// The platform's compute classes. A class is a name for four numbers (running, queued, memory
/// share, scheduling), not a promise about hardware: the query engine has resource groups, not
/// separate clusters (internal note `design/multitenant-catalogs.md` §4.3).
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq, Default)]
#[serde(rename_all = "lowercase")]
pub enum WarehouseSize {
    Xs,
    #[default]
    Small,
    Medium,
    Large,
}

/// How queued queries are chosen to run.
#[derive(Serialize, Deserialize, Clone, Copy, Debug, JsonSchema, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub enum WarehouseScheduling {
    Fifo,
    Fair,
    Weighted,
    WeightedFair,
}

/// Overrides of the class defaults. An absent field keeps the class value.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq, Default)]
pub struct WarehouseConcurrency {
    /// Queries that run at the same time (the resource group's hard concurrency limit).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 1, max = 100))]
    pub running: Option<i32>,
    /// Queries that may wait (the resource group's queue limit).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schemars(range(min = 0, max = 10000))]
    pub queued: Option<i32>,
    /// Share of the engine's memory the class may use, for example `40%`.
    #[serde(
        default,
        rename = "memoryShare",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(regex(pattern = r"^([1-9][0-9]?|100)%$"))]
    pub memory_share: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scheduling: Option<WarehouseScheduling>,
}

/// A group that may send queries into a warehouse (the compute verb `use`).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct WarehouseGrant {
    #[schemars(
        length(min = 1, max = 64),
        regex(pattern = r"^[A-Za-z0-9][A-Za-z0-9._-]*$")
    )]
    pub group: String,
}

/// The `Lakehouse` that hosts a catalog or a warehouse.
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, PartialEq, Eq)]
pub struct LakehouseRef {
    #[schemars(
        length(min = 1, max = 63),
        regex(pattern = r"^[a-z0-9]([-a-z0-9]*[a-z0-9])?$")
    )]
    pub name: String,
}

/// The query-serving plug: one named compute class inside the engine of a `Lakehouse`, with its size,
/// its caps and the groups that may use it (decision D21, internal note `design/multitenant-catalogs.md`
/// §4.3). Exactly one warehouse per `Lakehouse` is the default.
#[derive(CustomResource, Serialize, Deserialize, Clone, Debug, JsonSchema)]
#[kube(
    group = "stardelt.io",
    version = "v1alpha1",
    kind = "SqlWarehouse",
    namespaced,
    status = "SqlWarehouseStatus",
    shortname = "wh",
    doc = "A compute class for SQL: size, caps and the groups that may use it."
)]
#[schemars(extend("x-kubernetes-validations" = [
    {
        "rule": "self.grants.all(g, self.grants.exists_one(h, h.group == g.group))",
        "message": "each group may appear once in grants"
    },
    {
        "rule": "!has(self.autoStop) || duration(self.autoStop) <= duration('24h')",
        "message": "autoStop must be at most 24h"
    },
    {
        "rule": "self.minWorkers != 0 || has(self.autoStop)",
        "message": "minWorkers: 0 needs autoStop — a warehouse that never stops cannot ask for no workers"
    },
    {
        "rule": "self.maxWorkers >= self.minWorkers",
        "message": "maxWorkers must be at least minWorkers"
    }
]))]
pub struct SqlWarehouseSpec {
    #[serde(rename = "lakehouseRef")]
    pub lakehouse_ref: LakehouseRef,
    #[serde(
        default,
        rename = "displayName",
        skip_serializing_if = "Option::is_none"
    )]
    #[schemars(length(max = 100))]
    pub display_name: Option<String>,
    #[serde(default)]
    pub size: WarehouseSize,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub concurrency: Option<WarehouseConcurrency>,
    /// How long the engine may sit idle before its workers scale to zero, for example
    /// `15m` or `2h` (platform#131 step A). Absent: the warehouse is always on.
    #[serde(default, rename = "autoStop", skip_serializing_if = "Option::is_none")]
    #[schemars(regex(pattern = r"^([1-9][0-9]*)(m|h)$"))]
    pub auto_stop: Option<String>,
    /// The workers the engine keeps ready while this class may be used. `0` is only legal
    /// with `autoStop` (a class that never stops cannot ask for no workers).
    #[serde(default = "default_min_workers", rename = "minWorkers")]
    #[schemars(range(min = 0, max = 10))]
    pub min_workers: i32,
    /// The most workers the engine may run for this class.
    #[serde(default = "default_max_workers", rename = "maxWorkers")]
    #[schemars(range(min = 1, max = 10))]
    pub max_workers: i32,
    #[serde(default)]
    #[schemars(length(max = 50))]
    pub grants: Vec<WarehouseGrant>,
    /// The class that queries land in when nothing selects another one.
    #[serde(default)]
    pub default: bool,
}

fn default_min_workers() -> i32 {
    1
}

fn default_max_workers() -> i32 {
    1
}

impl SqlWarehouseSpec {
    /// The rules the schema enforces, repeated for the controller and the tests, plus the name: it
    /// becomes the resource group (1 to 40 lower-case letters, digits and dashes, starting with a letter).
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
                "warehouse name `{name}` must be 1 to 40 lower-case letters, digits and dashes, starting with a letter"
            ));
        }
        let mut seen = std::collections::BTreeSet::new();
        for grant in &self.grants {
            if !seen.insert(grant.group.as_str()) {
                return Err(format!("group `{}` appears twice in grants", grant.group));
            }
        }
        if let Some(c) = &self.concurrency {
            if let Some(n) = c.running
                && !(1..=100).contains(&n)
            {
                return Err("concurrency.running must be between 1 and 100".to_string());
            }
            if let Some(n) = c.queued
                && !(0..=10000).contains(&n)
            {
                return Err("concurrency.queued must be between 0 and 10000".to_string());
            }
        }
        if !(0..=10).contains(&self.min_workers) {
            return Err("minWorkers must be between 0 and 10".to_string());
        }
        if !(1..=10).contains(&self.max_workers) {
            return Err("maxWorkers must be between 1 and 10".to_string());
        }
        if self.min_workers == 0 && self.auto_stop.is_none() {
            return Err(
                "minWorkers: 0 needs autoStop — a warehouse that never stops cannot ask for no workers"
                    .to_string(),
            );
        }
        if self.max_workers < self.min_workers {
            return Err("maxWorkers must be at least minWorkers".to_string());
        }
        if let Some(text) = &self.auto_stop
            && idle_minutes(text).is_none()
        {
            return Err(
                "autoStop must be a whole number of minutes or hours between 1m and 24h, for example `15m` or `2h`"
                    .to_string(),
            );
        }
        Ok(())
    }
}

/// Minutes of idle time a duration like `15m` or `2h` means; `None` for anything else.
pub fn idle_minutes(text: &str) -> Option<u64> {
    let (digits, unit) = text.split_at(text.len().checked_sub(1)?);
    if digits.is_empty() || !digits.bytes().all(|b| b.is_ascii_digit()) || digits.starts_with('0') {
        return None;
    }
    let value: u64 = digits.parse().ok()?;
    let minutes = match unit {
        "m" => value,
        "h" => value.checked_mul(60)?,
        _ => return None,
    };
    if !(1..=1440).contains(&minutes) {
        return None;
    }
    Some(minutes)
}

/// The engine's worker scaling, written by the access-sync job (platform#131 step A).
#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default, PartialEq, Eq)]
pub struct WarehouseScale {
    /// `Running`, `Starting` or `Stopped`.
    #[serde(default)]
    pub phase: String,
    /// Worker replicas the engine currently asks for.
    #[serde(default)]
    pub workers: i32,
    /// Queries in flight, as Nova last reported them.
    #[serde(default, rename = "queriesInFlight")]
    pub queries_in_flight: i32,
    /// The last query the engine saw, RFC 3339.
    #[serde(
        default,
        rename = "lastQueryAt",
        skip_serializing_if = "Option::is_none"
    )]
    pub last_query_at: Option<String>,
}

#[derive(Serialize, Deserialize, Clone, Debug, JsonSchema, Default)]
pub struct SqlWarehouseStatus {
    #[serde(default)]
    pub phase: String,
    /// The worker scaling of the engine that serves this class.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scale: Option<WarehouseScale>,
    /// The resource group actually written.
    #[serde(
        default,
        rename = "renderedGroup",
        skip_serializing_if = "Option::is_none"
    )]
    pub rendered_group: Option<String>,
    /// Which engine implements the class, for example `trino@default`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub engine: Option<String>,
    #[serde(default)]
    pub conditions: Vec<Condition>,
    #[serde(
        default,
        rename = "observedGeneration",
        skip_serializing_if = "Option::is_none"
    )]
    pub observed_generation: Option<i64>,
}

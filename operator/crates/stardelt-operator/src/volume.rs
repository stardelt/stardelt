//! The `Volume` controller: validates each volume against its catalog and, for an external
//! volume, its `s3` connection, then reports readiness and the resolved object-store prefix in
//! the volume's status.
//!
//! The deciding logic is a pure function ([`evaluate`]) so every reason is tested without a
//! cluster; [`reconcile_volume`] only fetches the dependencies and writes the status.

use std::sync::Arc;
use std::time::Duration;

use kube::{
    Api, ResourceExt,
    api::{Patch, PatchParams},
    runtime::controller::Action,
};
use serde_json::{Value, json};

use crate::controller::Context;
use crate::crd::{
    Catalog, Connection, ConnectionType, Volume, VolumeStatus, join_s3_prefix, s3_settings_ok,
};

/// The outcome of evaluating a volume against its catalog and connection.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct VolumeCheck {
    pub ready: bool,
    /// A CamelCase reason for the `Ready` condition.
    pub reason: &'static str,
    /// Why the volume is not ready; `None` when it is.
    pub message: Option<String>,
    /// The object-store prefix the volume maps to, when it is ready.
    pub prefix: Option<String>,
}

fn not_ready(reason: &'static str, message: String) -> VolumeCheck {
    VolumeCheck {
        ready: false,
        reason,
        message: Some(message),
        prefix: None,
    }
}

/// Evaluate a volume in order: spec, catalog, managed storage, then the external connection's
/// existence, type, usability, settings and sync state.
pub fn evaluate(
    volume: &Volume,
    catalog: Option<&Catalog>,
    connection: Option<&Connection>,
) -> VolumeCheck {
    let name = volume.name_any();
    if let Err(message) = volume.spec.validate(&name) {
        return not_ready("InvalidSpec", message);
    }
    let Some(catalog) = catalog else {
        return not_ready(
            "CatalogNotFound",
            format!("catalog `{}` does not exist", volume.spec.catalog),
        );
    };
    if volume.spec.storage.managed.is_some() {
        return VolumeCheck {
            ready: true,
            reason: "Ready",
            message: None,
            prefix: Some(format!("{}/{name}/", volume.spec.catalog)),
        };
    }
    let external = volume
        .spec
        .storage
        .external
        .as_ref()
        .expect("validate rejected a storage without managed or external");
    let Some(connection) = connection else {
        return not_ready(
            "ConnectionNotFound",
            format!("connection `{}` does not exist", external.connection),
        );
    };
    if connection.spec.type_ != ConnectionType::S3 {
        return not_ready(
            "ConnectionWrongType",
            format!(
                "connection `{}` is not an s3 connection",
                external.connection
            ),
        );
    }
    if !connection.spec.usable_by_group(&catalog.spec.owner) {
        return not_ready(
            "ConnectionNotUsable",
            format!(
                "connection `{}` is not usable by the volume's owner group `{}`",
                external.connection, catalog.spec.owner
            ),
        );
    }
    if let Err(message) = s3_settings_ok(&connection.spec.config) {
        return not_ready("InvalidConnectionConfig", message);
    }
    if !connection
        .status
        .as_ref()
        .is_some_and(|status| status.ready)
    {
        return not_ready(
            "ConnectionNotReady",
            format!("connection `{}` is not synced yet", external.connection),
        );
    }
    VolumeCheck {
        ready: true,
        reason: "Ready",
        message: None,
        prefix: Some(join_s3_prefix(
            connection.spec.config.get("prefix").map(String::as_str),
            external.prefix.as_deref(),
        )),
    }
}

pub async fn reconcile_volume(
    volume: Arc<Volume>,
    ctx: Arc<Context>,
) -> Result<Action, kube::Error> {
    if volume.metadata.deletion_timestamp.is_some() {
        return Ok(Action::await_change());
    }
    let name = volume.name_any();
    let namespace = volume.namespace().unwrap_or_else(|| "default".into());

    // An invalid spec can be reported without asking the API server for names it may not
    // contain. Valid volumes fetch their catalog and, when external, their connection.
    let (catalog, connection) = if volume.spec.validate(&name).is_ok() {
        let catalog = Api::<Catalog>::namespaced(ctx.client.clone(), &namespace)
            .get_opt(&volume.spec.catalog)
            .await?;
        let connection = match &volume.spec.storage.external {
            Some(external) => {
                Api::<Connection>::namespaced(ctx.client.clone(), &namespace)
                    .get_opt(&external.connection)
                    .await?
            }
            None => None,
        };
        (catalog, connection)
    } else {
        (None, None)
    };

    let check = evaluate(&volume, catalog.as_ref(), connection.as_ref());
    let now = k8s_openapi::jiff::Timestamp::now().to_string();
    let previous = volume
        .status
        .as_ref()
        .and_then(|status| status.conditions.iter().find(|c| c.type_ == "Ready"));
    let condition = crate::conditions::set_condition(
        previous.map(std::slice::from_ref).unwrap_or(&[]),
        "Ready",
        if check.ready { "True" } else { "False" },
        check.reason,
        check.message.clone(),
        volume.metadata.generation,
        &now,
    );
    let status = VolumeStatus {
        ready: check.ready,
        prefix: check.prefix.clone(),
        conditions: vec![condition],
        observed_generation: volume.metadata.generation,
        ..VolumeStatus::default()
    };
    let mut next = serde_json::to_value(&status).expect("a VolumeStatus serialises");
    if check.prefix.is_none() {
        // A merge patch leaves an omitted key alone; clear a prefix from an earlier ready state.
        next["prefix"] = Value::Null;
    }
    let requeue = Duration::from_secs(if check.ready { 300 } else { 30 });
    if crate::conditions::status_is_current(volume.status.as_ref(), &next) {
        return Ok(Action::requeue(requeue));
    }
    Api::<Volume>::namespaced(ctx.client.clone(), &namespace)
        .patch_status(
            &name,
            &PatchParams::default(),
            &Patch::Merge(json!({ "status": next })),
        )
        .await?;
    crate::metrics::record_status_write("volume");
    tracing::info!(
        volume = %name,
        %namespace,
        ready = check.ready,
        reason = check.reason,
        "reconciled"
    );
    Ok(Action::requeue(requeue))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crd::ConnectionStatus;

    fn volume(patch: serde_json::Value) -> Volume {
        let mut spec = json!({
            "catalog": "analytics",
            "purpose": "data",
            "storage": { "managed": {} },
            "grants": [{ "group": "analysts", "verbs": ["read"] }]
        });
        for (key, value) in patch.as_object().expect("object") {
            if value.is_null() {
                spec.as_object_mut().expect("object").remove(key);
            } else {
                spec[key] = value.clone();
            }
        }
        serde_json::from_value(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Volume",
            "metadata": { "name": "raw-landing", "namespace": "stardelt" },
            "spec": spec
        }))
        .expect("volume")
    }

    fn external_volume(prefix: Option<&str>, connection: &str) -> Volume {
        let mut external = json!({ "connection": connection });
        if let Some(prefix) = prefix {
            external["prefix"] = json!(prefix);
        }
        volume(json!({ "storage": { "external": external } }))
    }

    fn catalog(owner: &str) -> Catalog {
        serde_json::from_value(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Catalog",
            "metadata": { "name": "analytics", "namespace": "stardelt" },
            "spec": { "lakehouseRef": { "name": "main" }, "owner": owner }
        }))
        .expect("catalog")
    }

    fn connection(patch: serde_json::Value) -> Connection {
        let mut spec = json!({
            "scope": "group",
            "ownerGroup": "analytics",
            "type": "s3",
            "config": { "bucket": "raw-bucket" },
            "secret": { "keys": ["accessKeyId", "secretAccessKey"] }
        });
        for (key, value) in patch.as_object().expect("object") {
            if value.is_null() {
                spec.as_object_mut().expect("object").remove(key);
            } else {
                spec[key] = value.clone();
            }
        }
        serde_json::from_value(json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Connection",
            "metadata": { "name": "raw-s3", "namespace": "stardelt" },
            "spec": spec,
            "status": { "ready": true }
        }))
        .expect("connection")
    }

    #[test]
    fn an_invalid_spec_is_reported_first() {
        let bad = volume(json!({ "storage": {} }));
        let check = evaluate(
            &bad,
            Some(&catalog("analytics")),
            Some(&connection(json!({}))),
        );
        assert!(!check.ready);
        assert_eq!(check.reason, "InvalidSpec");
        assert!(check.prefix.is_none());

        let bad_connection = external_volume(None, "Raw_S3");
        let check = evaluate(
            &bad_connection,
            Some(&catalog("analytics")),
            Some(&connection(json!({}))),
        );
        assert_eq!(check.reason, "InvalidSpec");

        let bad_prefix = external_volume(Some("/leading"), "raw-s3");
        let check = evaluate(
            &bad_prefix,
            Some(&catalog("analytics")),
            Some(&connection(json!({}))),
        );
        assert_eq!(check.reason, "InvalidSpec");
    }

    #[test]
    fn a_missing_catalog_stops_before_storage_checks() {
        let check = evaluate(
            &external_volume(None, "raw-s3"),
            None,
            Some(&connection(json!({}))),
        );
        assert_eq!(check.reason, "CatalogNotFound");
        assert!(!check.ready);
    }

    #[test]
    fn a_managed_volume_is_ready_with_its_prefix() {
        let check = evaluate(&volume(json!({})), Some(&catalog("analytics")), None);
        assert!(check.ready);
        assert_eq!(check.reason, "Ready");
        assert_eq!(check.prefix.as_deref(), Some("analytics/raw-landing/"));
    }

    #[test]
    fn an_external_volume_checks_its_connection_in_order() {
        let catalog = catalog("analytics");
        let volume = external_volume(Some("landing/"), "raw-s3");

        let check = evaluate(&volume, Some(&catalog), None);
        assert_eq!(check.reason, "ConnectionNotFound");

        let wrong_type = connection(json!({ "type": "postgresql", "config": { "host": "db" } }));
        let check = evaluate(&volume, Some(&catalog), Some(&wrong_type));
        assert_eq!(check.reason, "ConnectionWrongType");

        let group_other = connection(json!({ "ownerGroup": "finance" }));
        let check = evaluate(&volume, Some(&catalog), Some(&group_other));
        assert_eq!(check.reason, "ConnectionNotUsable");

        let managed_unusable = connection(json!({
            "scope": "managed",
            "ownerGroup": null,
            "usableBy": ["finance"]
        }));
        let check = evaluate(&volume, Some(&catalog), Some(&managed_unusable));
        assert_eq!(check.reason, "ConnectionNotUsable");

        let managed_usable = connection(json!({
            "scope": "managed",
            "ownerGroup": null,
            "usableBy": ["analytics"]
        }));
        let check = evaluate(&volume, Some(&catalog), Some(&managed_usable));
        assert!(check.ready, "{check:?}");

        let bad_config = connection(json!({ "config": { "bucket": "Bad_Bucket" } }));
        let check = evaluate(&volume, Some(&catalog), Some(&bad_config));
        assert_eq!(check.reason, "InvalidConnectionConfig");

        let mut not_synced = connection(json!({}));
        not_synced.status = Some(ConnectionStatus {
            ready: false,
            ..ConnectionStatus::default()
        });
        let check = evaluate(&volume, Some(&catalog), Some(&not_synced));
        assert_eq!(check.reason, "ConnectionNotReady");
        assert!(check.prefix.is_none());
    }

    #[test]
    fn an_external_volume_joins_the_connection_and_volume_prefixes() {
        let catalog = catalog("analytics");
        let connection =
            connection(json!({ "config": { "bucket": "raw-bucket", "prefix": "base/" } }));
        let check = evaluate(
            &external_volume(Some("landing/"), "raw-s3"),
            Some(&catalog),
            Some(&connection),
        );
        assert!(check.ready);
        assert_eq!(check.reason, "Ready");
        assert_eq!(check.prefix.as_deref(), Some("base/landing"));

        let root = evaluate(
            &external_volume(None, "raw-s3"),
            Some(&catalog),
            Some(&connection),
        );
        assert_eq!(root.prefix.as_deref(), Some("base"));
    }
}

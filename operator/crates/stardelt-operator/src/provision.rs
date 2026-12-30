//! Applies the prerequisites of a Lakehouse (decision D17) and reports each one as
//! a component status. The objects are built in `prerequisites.rs` and sent with
//! the helpers in `objects.rs`.

use std::collections::BTreeMap;

use k8s_openapi::{
    ByteString,
    api::{
        admissionregistration::v1::ValidatingAdmissionPolicyBinding,
        apps::v1::Deployment,
        batch::v1::Job,
        core::v1::{ConfigMap, Endpoints, Namespace, Secret, Service, ServiceAccount},
        networking::v1::{Ingress, NetworkPolicy},
        rbac::v1::{Role, RoleBinding},
    },
    apimachinery::pkg::apis::meta::v1::OwnerReference,
};
use kube::{
    Api, ResourceExt,
    api::{DeleteParams, ListParams, Patch, PatchParams},
    core::{ApiResource, DynamicObject, ObjectMeta, TypeMeta},
};
use serde_json::json;

use crate::{
    access_sync, airflow,
    controller::Context,
    crd::{
        Catalog, CatalogImpl, ComponentStatus, Connection, ConnectionType, IdentityMode,
        IngressMode, Lakehouse, ModelEndpoint, PlatformInstanceSpec, PrincipalAudience,
        PrincipalPurpose, SecretsMode, ServicePrincipal, StorageImpl, Volume, s3_settings_ok,
    },
    http_route, identity, ingress, kafka, keycloak, network_policy, nova,
    objects::{
        apply, apply_cluster, apply_dynamic, apply_dynamic_cluster, barman_object_store_resource,
        cert_manager_certificate_resource, cert_manager_issuer_resource, cnpg_cluster_resource,
        cnpg_scheduled_backup_resource, kafka_node_pool_resource, kafka_resource, labels, own,
        owner_reference,
    },
    pg_dump,
    prerequisites::{
        AIRFLOW_CLUSTER, CATALOG_CLUSTER, DEFAULT_BUCKET, NOVA_CLUSTER, S3_CONFIG_SECRET,
        S3_SECRET, S3Keys, S3Location, SUPERSET_CLUSTER, airflow_pg_backup, airflow_pg_cluster,
        archive_bucket_job, archive_bucket_job_name, archive_cron_job, barman_cloud_object_stores,
        bootstrap_job, bootstrap_job_name, catalog_cluster, catalog_pg_backup,
        config_document_has_sts, config_document_names_identity, discovery_config_map,
        discovery_config_map_name, generate_sts_signing_key, keycloak_pg_backup,
        keycloak_pg_cluster, notebooks_bucket_job, notebooks_bucket_job_name, nova_pg_backup,
        nova_pg_cluster, openfga_pg_backup, openfga_pg_cluster, platform_namespace,
        s3_creds_secret, s3_endpoint, seaweedfs_config_secret, superset_pg_backup,
        superset_pg_cluster, volumes_bucket_job, volumes_bucket_job_name,
    },
    secrets, spark, superset,
};
use k8s_openapi::api::batch::v1::CronJob;

fn status(name: &str, ready: bool, message: impl Into<String>) -> ComponentStatus {
    ComponentStatus {
        name: name.into(),
        ready,
        message: Some(message.into()),
        applied_hash: None,
    }
}

fn text(secret: &Secret, key: &str) -> Option<String> {
    let ByteString(bytes) = secret.data.as_ref()?.get(key)?;
    String::from_utf8(bytes.clone()).ok()
}

/// The self-signed root of the Trino trust anchor (manifests/trino-tls.yaml, object 1).
pub fn trino_selfsigned_issuer(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "cert-manager.io/v1".into(),
            kind: "Issuer".into(),
        }),
        metadata: ObjectMeta {
            name: Some("trino-selfsigned".into()),
            namespace: Some(namespace.into()),
            labels: Some(labels(namespace, "trino-tls")),
            ..Default::default()
        },
        data: json!({
            "spec": {
                "selfSigned": {}
            }
        }),
    }
}

/// The namespace-local CA certificate (object 2): isCA true, commonName
/// "stardelt internal CA (trino)", secretName "trino-ca", duration "43800h",
/// renewBefore "8760h", usages ["cert sign", "crl sign"], privateKey {algorithm: RSA, size: 2048},
/// issuerRef {name: "trino-selfsigned", kind: "Issuer"}.
pub fn trino_ca_certificate(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "cert-manager.io/v1".into(),
            kind: "Certificate".into(),
        }),
        metadata: ObjectMeta {
            name: Some("trino-ca".into()),
            namespace: Some(namespace.into()),
            labels: Some(labels(namespace, "trino-tls")),
            ..Default::default()
        },
        data: json!({
            "spec": {
                "isCA": true,
                "commonName": "stardelt internal CA (trino)",
                "secretName": "trino-ca",
                "duration": "43800h",
                "renewBefore": "8760h",
                "usages": ["cert sign", "crl sign"],
                "privateKey": {
                    "algorithm": "RSA",
                    "size": 2048
                },
                "issuerRef": {
                    "name": "trino-selfsigned",
                    "kind": "Issuer"
                }
            }
        }),
    }
}

/// The CA issuer that signs the coordinator certificate (object 3): spec.ca.secretName "trino-ca".
pub fn trino_ca_issuer(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "cert-manager.io/v1".into(),
            kind: "Issuer".into(),
        }),
        metadata: ObjectMeta {
            name: Some("trino-ca".into()),
            namespace: Some(namespace.into()),
            labels: Some(labels(namespace, "trino-tls")),
            ..Default::default()
        },
        data: json!({
            "spec": {
                "ca": {
                    "secretName": "trino-ca"
                }
            }
        }),
    }
}

/// The coordinator certificate (object 4), including the PKCS12 keystore Trino loads:
/// secretName "trino-coordinator-tls", duration "2160h", renewBefore "720h",
/// usages ["server auth"], dnsNames ["trino", "trino.<ns>", "trino.<ns>.svc",
/// "trino.<ns>.svc.cluster.local"], keystores.pkcs12 {create: true, profile: "Modern2023",
/// passwordSecretRef {name: "trino-tls-keystore", key: "password"}},
/// issuerRef {name: "trino-ca", kind: "Issuer"}.
pub fn trino_coordinator_certificate(namespace: &str) -> DynamicObject {
    DynamicObject {
        types: Some(TypeMeta {
            api_version: "cert-manager.io/v1".into(),
            kind: "Certificate".into(),
        }),
        metadata: ObjectMeta {
            name: Some("trino-coordinator-tls".into()),
            namespace: Some(namespace.into()),
            labels: Some(labels(namespace, "trino-tls")),
            ..Default::default()
        },
        data: json!({
            "spec": {
                "secretName": "trino-coordinator-tls",
                "duration": "2160h",
                "renewBefore": "720h",
                "usages": ["server auth"],
                "dnsNames": [
                    "trino",
                    format!("trino.{}", namespace),
                    format!("trino.{}.svc", namespace),
                    format!("trino.{}.svc.cluster.local", namespace)
                ],
                "keystores": {
                    "pkcs12": {
                        "create": true,
                        "profile": "Modern2023",
                        "passwordSecretRef": {
                            "name": "trino-tls-keystore",
                            "key": "password"
                        }
                    }
                },
                "issuerRef": {
                    "name": "trino-ca",
                    "kind": "Issuer"
                }
            }
        }),
    }
}

/// The key pair of an existing `stardelt-s3-creds`, if it has both keys.
pub fn read_keys(secret: &Secret) -> Option<S3Keys> {
    Some(S3Keys {
        access_key: text(secret, "access-key")?,
        secret_key: text(secret, "secret-key")?,
    })
}

/// `sts-signing-key` of `stardelt-s3-creds`, written by this operator since stardelt/stardelt#262.
fn read_sts_key(secret: &Secret) -> Option<String> {
    text(secret, "sts-signing-key")
}

/// Where the object store is, if `stardelt-s3-creds` has `endpoint`, `bucket` and `region`.
pub fn read_location(secret: &Secret) -> Option<S3Location> {
    Some(S3Location {
        endpoint: text(secret, "endpoint")?,
        bucket: text(secret, "bucket")?,
        region: text(secret, "region")?,
    })
}

fn bucket(lh: &Lakehouse) -> String {
    lh.spec
        .storage
        .bucket
        .clone()
        .unwrap_or_else(|| DEFAULT_BUCKET.to_string())
}

/// Whether an existing namespace still needs the Pod Security floor: true when it carries no
/// `pod-security.kubernetes.io/*` label at all. A namespace that carries one keeps it — an
/// administrator who set their own level is not overridden (stardelt/stardelt#1706).
pub fn needs_floor(labels: &BTreeMap<String, String>) -> bool {
    !labels
        .keys()
        .any(|key| key.starts_with("pod-security.kubernetes.io/"))
}

/// Creates the namespace the platform is installed into, with the Pod Security floor of
/// the platform repo's `manifests/namespace.yaml` (platform#1096 question 5). An existing
/// namespace that carries no `pod-security.kubernetes.io/*` label gets the floor merged onto it:
/// Helm's `--create-namespace` creates it without labels (stardelt/stardelt#1706). A namespace
/// that carries such a label is left alone: an administrator may have set a stricter level there.
pub async fn ensure_namespace(ctx: &Context, namespace: &str, dry_run: bool) -> ComponentStatus {
    const NAME: &str = "namespace";
    let api: Api<Namespace> = Api::all(ctx.client.clone());
    match api.get_opt(namespace).await {
        Ok(Some(existing)) => {
            let present = existing.metadata.labels.unwrap_or_default();
            if !needs_floor(&present) {
                return status(NAME, true, "present (labels left as they are)");
            }
            if dry_run {
                return status(
                    NAME,
                    false,
                    "planned (dry-run): would add the Pod Security floor to the existing namespace",
                );
            }
            let labels = platform_namespace(namespace)
                .metadata
                .labels
                .unwrap_or_default();
            let patch = json!({ "metadata": { "labels": labels } });
            match api
                .patch(namespace, &PatchParams::default(), &Patch::Merge(&patch))
                .await
            {
                Ok(_) => status(NAME, true, "present; the Pod Security floor added"),
                Err(e) => status(NAME, false, e.to_string()),
            }
        }
        Ok(None) if dry_run => status(
            NAME,
            false,
            "planned (dry-run): would create the namespace with the Pod Security floor",
        ),
        Ok(None) => match apply_cluster(&ctx.client, &platform_namespace(namespace), false).await {
            Ok(_) => status(NAME, true, "created with the Pod Security floor"),
            Err(e) => status(NAME, false, e.to_string()),
        },
        Err(e) => status(NAME, false, e.to_string()),
    }
}

/// `stardelt-s3-creds` and `seaweedfs-s3-config`: created only when absent, never
/// overwritten. With `byoS3` the operator expects the user to have created
/// `stardelt-s3-creds` (five keys) and creates nothing.
pub async fn ensure_s3_secrets(ctx: &Context, lh: &Lakehouse, namespace: &str) -> ComponentStatus {
    const NAME: &str = "s3-credentials";
    let dry_run = lh.spec.dry_run;
    let lakehouse = lh.name_any();
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    let existing = match secrets.get_opt(S3_SECRET).await {
        Ok(found) => found,
        Err(e) => return status(NAME, false, e.to_string()),
    };

    if lh.spec.storage.implementation == StorageImpl::ByoS3 {
        return match existing.as_ref().and_then(read_keys) {
            Some(_) => status(
                NAME,
                !dry_run,
                "using the Secret stardelt-s3-creds you created",
            ),
            None => status(
                NAME,
                false,
                "byoS3: create Secret stardelt-s3-creds with access-key, secret-key, endpoint, bucket, region",
            ),
        };
    }

    let keys = match &existing {
        Some(secret) => match read_keys(secret) {
            Some(keys) => keys,
            None => {
                return status(
                    NAME,
                    false,
                    "Secret stardelt-s3-creds exists but lacks access-key or secret-key",
                );
            }
        },
        None if dry_run => {
            return status(
                NAME,
                false,
                "planned (dry-run): would generate the S3 key pair",
            );
        }
        None => match S3Keys::generate() {
            Ok(keys) => keys,
            Err(e) => return status(NAME, false, e.to_string()),
        },
    };
    // The STS signing key lives beside the key pair (stardelt/stardelt#256/#262). An install
    // from before it has none: generate one and add it; never rotate one that exists.
    let sts = match existing.as_ref().and_then(read_sts_key) {
        Some(key) => key,
        None if dry_run => {
            return status(
                NAME,
                false,
                "planned (dry-run): would add sts-signing-key to stardelt-s3-creds",
            );
        }
        None => match generate_sts_signing_key() {
            Ok(key) => {
                if existing.is_some() {
                    let patch = json!({"stringData": {"sts-signing-key": key}});
                    if let Err(e) = secrets
                        .patch(S3_SECRET, &PatchParams::default(), &Patch::Merge(&patch))
                        .await
                    {
                        return status(NAME, false, e.to_string());
                    }
                }
                key
            }
            Err(e) => return status(NAME, false, e.to_string()),
        },
    };
    if existing.is_none() {
        let secret = s3_creds_secret(&lakehouse, namespace, &bucket(lh), &keys, &sts);
        if let Err(e) = apply(&ctx.client, namespace, &secret, false).await {
            return status(NAME, false, e.to_string());
        }
    }
    let mut foreign = false;
    match secrets.get_opt(S3_CONFIG_SECRET).await {
        Ok(Some(found)) => {
            let document = text(&found, "seaweedfs_s3_config").unwrap_or_default();
            if !config_document_has_sts(&document) {
                if config_document_names_identity(&document, &keys.access_key) {
                    if dry_run {
                        return status(
                            NAME,
                            false,
                            "planned (dry-run): would rewrite seaweedfs-s3-config with the STS half",
                        );
                    }
                    let secret = seaweedfs_config_secret(&lakehouse, namespace, &keys, &sts);
                    if let Err(e) = apply(&ctx.client, namespace, &secret, false).await {
                        return status(NAME, false, e.to_string());
                    }
                } else {
                    // An administrator's own document: never replaced (it may name a
                    // different identity we know nothing about).
                    foreign = true;
                }
            }
        }
        Ok(None) if dry_run => {
            return status(
                NAME,
                false,
                "planned (dry-run): would write seaweedfs-s3-config",
            );
        }
        Ok(None) => {
            let secret = seaweedfs_config_secret(&lakehouse, namespace, &keys, &sts);
            if let Err(e) = apply(&ctx.client, namespace, &secret, false).await {
                return status(NAME, false, e.to_string());
            }
        }
        Err(e) => return status(NAME, false, e.to_string()),
    }
    if foreign {
        return status(
            NAME,
            !dry_run,
            "present; seaweedfs-s3-config names a different identity, so the STS half was not added",
        );
    }
    status(
        NAME,
        !dry_run,
        if dry_run {
            "planned (dry-run): present"
        } else {
            "present"
        },
    )
}

fn cluster_ready(cluster: &DynamicObject) -> bool {
    cluster.data["status"]["conditions"]
        .as_array()
        .is_some_and(|conditions| {
            conditions
                .iter()
                .any(|c| c["type"] == "Ready" && c["status"] == "True")
        })
}

/// The CloudNative-PG `Cluster` that stores the catalog, applied with server-side apply.
pub async fn ensure_catalog_database(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> ComponentStatus {
    const NAME: &str = "catalog-database";
    let dry_run = lh.spec.dry_run;
    let cluster = catalog_cluster(&lh.name_any(), namespace, lh.spec.profile);
    let applied = match apply_dynamic(
        &ctx.client,
        namespace,
        &cnpg_cluster_resource(),
        &cluster,
        dry_run,
    )
    .await
    {
        Err(kube::Error::Api(e)) if e.code == 404 => {
            return status(
                NAME,
                false,
                "CloudNative-PG is not installed: create a PlatformInstance first",
            );
        }
        Err(e) => return status(NAME, false, e.to_string()),
        Ok(applied) => applied,
    };
    if dry_run {
        return status(
            NAME,
            false,
            format!("planned (dry-run): Cluster {CATALOG_CLUSTER}"),
        );
    }
    if let Err(e) = apply_dynamic(
        &ctx.client,
        namespace,
        &cnpg_scheduled_backup_resource(),
        &catalog_pg_backup(&lh.name_any(), namespace),
        false,
    )
    .await
    {
        return status(NAME, false, e.to_string());
    }
    if cluster_ready(&applied) {
        status(NAME, true, "database ready")
    } else {
        status(NAME, false, "waiting for the database to become Ready")
    }
}

/// The permission store's database and its daily base backup (O5), applied by the `Lakehouse`
/// controller like the catalog database. The store is empty and unenforced until the cut-over
/// (platform#304); a missing CloudNative-PG operator is reported the same way.
pub async fn ensure_openfga_database(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> ComponentStatus {
    const NAME: &str = "openfga-database";
    let dry_run = lh.spec.dry_run;
    let cluster = openfga_pg_cluster(namespace);
    let applied = match apply_dynamic(
        &ctx.client,
        namespace,
        &cnpg_cluster_resource(),
        &cluster,
        dry_run,
    )
    .await
    {
        Err(kube::Error::Api(e)) if e.code == 404 => {
            return status(
                NAME,
                false,
                "CloudNative-PG is not installed: create a PlatformInstance first",
            );
        }
        Err(e) => return status(NAME, false, e.to_string()),
        Ok(applied) => applied,
    };
    if dry_run {
        return status(NAME, false, "planned (dry-run): Cluster openfga-pg");
    }
    if let Err(e) = apply_dynamic(
        &ctx.client,
        namespace,
        &cnpg_scheduled_backup_resource(),
        &openfga_pg_backup(namespace),
        false,
    )
    .await
    {
        return status(NAME, false, e.to_string());
    }
    if cluster_ready(&applied) {
        status(NAME, true, "database ready")
    } else {
        status(NAME, false, "waiting for the database to become Ready")
    }
}

/// The Job that bootstraps Lakekeeper and creates or refreshes the warehouse. Its
/// name is recorded in `applied_hash`; once a Job of that name has succeeded it is
/// not applied again (the finished Job is deleted after its TTL).
pub async fn ensure_bootstrap(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
    previous: &[ComponentStatus],
) -> ComponentStatus {
    const NAME: &str = "lakekeeper-bootstrap";
    if lh.spec.dry_run {
        return status(NAME, false, "planned (dry-run)");
    }
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    let keys = match secrets.get_opt(S3_SECRET).await {
        Ok(Some(secret)) => match read_keys(&secret) {
            Some(keys) => keys,
            None => {
                return status(
                    NAME,
                    false,
                    "Secret stardelt-s3-creds lacks access-key or secret-key",
                );
            }
        },
        Ok(None) => return status(NAME, false, "waiting for Secret stardelt-s3-creds"),
        Err(e) => return status(NAME, false, e.to_string()),
    };
    // The bootstrap Job mounts Secrets sp-catalog-operator and sp-catalog-trino (optional). Once
    // the objects exist, both the Secret and its subject must be ready, otherwise the first run
    // would bootstrap anonymously and could never write the project grant.
    let principals: Api<ServicePrincipal> = Api::namespaced(ctx.client.clone(), namespace);
    for name in ["catalog-operator", "catalog-trino"] {
        match principals.get_opt(name).await {
            Ok(Some(sp)) if !sp.status.as_ref().is_some_and(|s| s.ready) => {
                return status(NAME, false, format!("waiting for ServicePrincipal {name}"));
            }
            Ok(_) => {}
            Err(e) => return status(NAME, false, e.to_string()),
        }
    }
    let job_name = bootstrap_job_name(&keys, &bucket(lh), &s3_endpoint(namespace));
    let done = previous
        .iter()
        .any(|p| p.name == NAME && p.ready && p.applied_hash.as_deref() == Some(job_name.as_str()));
    if done {
        return ComponentStatus {
            applied_hash: Some(job_name),
            ..status(NAME, true, "warehouse bootstrapped")
        };
    }
    let job = bootstrap_job(&lh.name_any(), namespace, &job_name, owner_reference(lh));
    match apply::<Job>(&ctx.client, namespace, &job, false).await {
        Err(e) => status(NAME, false, e.to_string()),
        Ok(applied)
            if applied
                .status
                .as_ref()
                .and_then(|s| s.succeeded)
                .unwrap_or(0)
                >= 1 =>
        {
            ComponentStatus {
                applied_hash: Some(job_name),
                ..status(NAME, true, "warehouse bootstrapped")
            }
        }
        Ok(_) => status(NAME, false, "bootstrap Job is running"),
    }
}

/// The versioned bucket for published notebooks, created by a Job (the object store's chart can
/// create a bucket but cannot switch versioning on). `None` with your own object store (`byoS3`):
/// the buckets there are the administrator's, and the notebooks bucket must be created and
/// versioned by hand. Remembered like the bootstrap Job: once it has succeeded for an endpoint it
/// is not applied again.
pub async fn ensure_notebooks_bucket(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
    previous: &[ComponentStatus],
) -> Option<ComponentStatus> {
    const NAME: &str = "notebooks-bucket";
    if lh.spec.storage.implementation != StorageImpl::Seaweedfs {
        return None;
    }
    if lh.spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    match secrets.get_opt(S3_SECRET).await {
        Ok(Some(_)) => {}
        Ok(None) => return Some(status(NAME, false, "waiting for Secret stardelt-s3-creds")),
        Err(e) => return Some(status(NAME, false, e.to_string())),
    }
    let job_name = notebooks_bucket_job_name(&s3_endpoint(namespace));
    let done = previous
        .iter()
        .any(|p| p.name == NAME && p.ready && p.applied_hash.as_deref() == Some(job_name.as_str()));
    if done {
        return Some(ComponentStatus {
            applied_hash: Some(job_name),
            ..status(NAME, true, "bucket notebooks is versioned")
        });
    }
    let job = notebooks_bucket_job(&lh.name_any(), namespace, &job_name, owner_reference(lh));
    match apply::<Job>(&ctx.client, namespace, &job, false).await {
        Err(e) => Some(status(NAME, false, e.to_string())),
        Ok(applied)
            if applied
                .status
                .as_ref()
                .and_then(|s| s.succeeded)
                .unwrap_or(0)
                >= 1 =>
        {
            Some(ComponentStatus {
                applied_hash: Some(job_name),
                ..status(NAME, true, "bucket notebooks is versioned")
            })
        }
        Ok(_) => Some(status(NAME, false, "the bucket Job is running")),
    }
}

/// The plain bucket of the volumes gateway (#92): the files of every Volume. `None` with your
/// own object store (`byoS3`): the buckets there are the administrator's, and the volumes bucket
/// must be created by hand.
pub async fn ensure_volumes_bucket(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
    previous: &[ComponentStatus],
) -> Option<ComponentStatus> {
    const NAME: &str = "volumes-bucket";
    if lh.spec.storage.implementation != StorageImpl::Seaweedfs {
        return None;
    }
    if lh.spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    match secrets.get_opt(S3_SECRET).await {
        Ok(Some(_)) => {}
        Ok(None) => return Some(status(NAME, false, "waiting for Secret stardelt-s3-creds")),
        Err(e) => return Some(status(NAME, false, e.to_string())),
    }
    let job_name = volumes_bucket_job_name(&s3_endpoint(namespace));
    let done = previous
        .iter()
        .any(|p| p.name == NAME && p.ready && p.applied_hash.as_deref() == Some(job_name.as_str()));
    if done {
        return Some(ComponentStatus {
            applied_hash: Some(job_name),
            ..status(NAME, true, "bucket volumes exists")
        });
    }
    let job = volumes_bucket_job(&lh.name_any(), namespace, &job_name, owner_reference(lh));
    match apply::<Job>(&ctx.client, namespace, &job, false).await {
        Err(e) => Some(status(NAME, false, e.to_string())),
        Ok(applied)
            if applied
                .status
                .as_ref()
                .and_then(|s| s.succeeded)
                .unwrap_or(0)
                >= 1 =>
        {
            Some(ComponentStatus {
                applied_hash: Some(job_name),
                ..status(NAME, true, "bucket volumes exists")
            })
        }
        Ok(_) => Some(status(NAME, false, "the bucket Job is running")),
    }
}

/// The streaming bus (D42): one Strimzi `Kafka` and its combined `KafkaNodePool` when
/// `pillars.streaming` is on. `None` when it is off, so a platform that does not stream is
/// unchanged. The Strimzi CRDs arrive with the chart the same reconcile applies, so a first
/// tick reports "waiting for Strimzi" and the next one creates the broker.
pub async fn ensure_kafka_broker(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = kafka::NAME;
    if !spec.pillars.streaming {
        return None;
    }
    let namespace = &spec.namespace;
    for (resource, object) in [
        (
            kafka_node_pool_resource(),
            kafka::node_pool(namespace, spec.profile),
        ),
        (kafka_resource(), kafka::broker(namespace)),
    ] {
        match apply_dynamic(&ctx.client, namespace, &resource, &object, spec.dry_run).await {
            Err(kube::Error::Api(e)) if e.code == 404 => {
                return Some(status(
                    NAME,
                    false,
                    format!(
                        "waiting for Strimzi: CRD {} is not installed yet",
                        resource.plural
                    ),
                ));
            }
            Err(e) => return Some(status(NAME, false, e.to_string())),
            Ok(applied) if resource.plural == "kafkas" && kafka_ready(&applied) => {
                return Some(status(NAME, true, "broker ready"));
            }
            Ok(_) => {}
        }
    }
    if spec.dry_run {
        Some(status(
            NAME,
            false,
            format!("planned (dry-run): Kafka {NAME}"),
        ))
    } else {
        Some(status(NAME, false, "waiting for Kafka to become Ready"))
    }
}

/// Strimzi reports `status.conditions[type=Ready].status == "True"`, the same shape
/// `cluster_ready` reads for CloudNative-PG.
fn kafka_ready(broker: &DynamicObject) -> bool {
    broker.data["status"]["conditions"]
        .as_array()
        .is_some_and(|conditions| {
            conditions
                .iter()
                .any(|c| c["type"] == "Ready" && c["status"] == "True")
        })
}

/// One namespace's Spark driver runtime (#1112 slice 4): the batch and stream driver identities
/// with their Roles and RoleBindings, the ConfigMap janitor, and that namespace's bindings of the
/// four batch and stream guards. [`ensure_spark`] applies it in the compute namespace; the
/// platform namespace's copies were removed in #1112 slice 7. Twin:
/// `platform/manifests/spark-compute-rbac.yaml`, `spark-compute-guards.yaml` and the janitor
/// render in `make install-spark`.
async fn apply_driver_runtime(
    client: &kube::Client,
    namespace: &str,
    dry_run: bool,
) -> Result<(), kube::Error> {
    apply::<ServiceAccount>(
        client,
        namespace,
        &spark::batch_driver_service_account(namespace),
        dry_run,
    )
    .await?;
    apply::<Role>(
        client,
        namespace,
        &spark::batch_driver_role(namespace),
        dry_run,
    )
    .await?;
    apply::<RoleBinding>(
        client,
        namespace,
        &spark::batch_driver_role_binding(namespace),
        dry_run,
    )
    .await?;
    apply::<ServiceAccount>(
        client,
        namespace,
        &spark::stream_driver_service_account(namespace),
        dry_run,
    )
    .await?;
    apply::<Role>(
        client,
        namespace,
        &spark::stream_driver_role(namespace),
        dry_run,
    )
    .await?;
    apply::<RoleBinding>(
        client,
        namespace,
        &spark::stream_driver_role_binding(namespace),
        dry_run,
    )
    .await?;
    apply::<ServiceAccount>(
        client,
        namespace,
        &spark::confmap_janitor_service_account(namespace),
        dry_run,
    )
    .await?;
    apply::<Role>(
        client,
        namespace,
        &spark::confmap_janitor_role(namespace),
        dry_run,
    )
    .await?;
    apply::<RoleBinding>(
        client,
        namespace,
        &spark::confmap_janitor_role_binding(namespace),
        dry_run,
    )
    .await?;
    apply::<ConfigMap>(
        client,
        namespace,
        &spark::confmap_janitor_config_map(namespace),
        dry_run,
    )
    .await?;
    apply::<CronJob>(
        client,
        namespace,
        &spark::confmap_janitor_cron_job(namespace),
        dry_run,
    )
    .await?;
    apply_cluster(client, &spark::stream_pod_guard_binding(namespace), dry_run).await?;
    apply_cluster(
        client,
        &spark::stream_config_map_guard_binding(namespace),
        dry_run,
    )
    .await?;
    apply_cluster(client, &spark::batch_pod_guard_binding(namespace), dry_run).await?;
    apply_cluster(
        client,
        &spark::batch_config_map_guard_binding(namespace),
        dry_run,
    )
    .await?;
    Ok(())
}

/// The Spark runtime a `SparkCluster` and the batch/stream pillars need (stardelt/stardelt#1829):
/// the executor identity, the batch, stream and cluster driver identities and their RBAC, the
/// executor and ConfigMap admission policies and the ConfigMap janitor. The shared
/// `spark-connect` server itself is gone; a group's `SparkCluster` is the Connect server
/// (`spark_cluster.rs`). Applied only with `spec.compute.spark.enabled`, and it reads the
/// Lakehouse's own Secret `stardelt-s3-creds`, so the step waits for it like the bucket Jobs do.
///
/// The component key stays `spark-connect`: live CRs and their readers key on it, and the step
/// still provisions the runtime a Connect server needs.
pub async fn ensure_spark(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "spark-connect";
    if !lh.spec.compute.spark.enabled {
        return None;
    }
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    match secrets.get_opt(S3_SECRET).await {
        Ok(Some(_)) => {}
        Ok(None) => return Some(status(NAME, false, "waiting for Secret stardelt-s3-creds")),
        Err(e) => return Some(status(NAME, false, e.to_string())),
    }
    let dry_run = lh.spec.dry_run;
    let client = &ctx.client;
    // The compute namespace (#1112 slice 1): every Spark driver and executor runs here;
    // slice 7 removed the platform-namespace copies. A name over 63 characters cannot be
    // a namespace; say so instead of failing every apply below it.
    let compute = spark::compute_namespace(namespace);
    if compute.len() > 63 {
        return Some(status(
            NAME,
            false,
            format!("namespace {compute} is longer than 63 characters"),
        ));
    }
    if let Err(e) =
        apply_cluster(client, &spark::compute_namespace_object(namespace), dry_run).await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    let service = Api::<Service>::namespaced(client.clone(), "default")
        .get("kubernetes")
        .await;
    let kubernetes_ip = match service {
        Ok(service) => service
            .spec
            .and_then(|spec| spec.cluster_ip)
            .filter(|ip| !ip.is_empty()),
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    let Some(kubernetes_ip) = kubernetes_ip else {
        return Some(status(
            NAME,
            false,
            "the kubernetes Service has no ClusterIP".to_string(),
        ));
    };
    let endpoints = match Api::<Endpoints>::namespaced(client.clone(), "default")
        .get("kubernetes")
        .await
    {
        Ok(endpoints) => endpoints,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    let mut entries = vec![(kubernetes_ip, 443)];
    let mut has_endpoint = false;
    for subset in endpoints.subsets.unwrap_or_default() {
        let ports = subset.ports.unwrap_or_default();
        let Some(api_port) = ports
            .iter()
            .find(|p| p.name.as_deref() == Some("https"))
            .or_else(|| ports.first())
            .map(|p| p.port)
        else {
            continue;
        };
        for address in subset.addresses.unwrap_or_default() {
            let ip = address.ip;
            if ip.is_empty() {
                continue;
            }
            has_endpoint = true;
            if !entries
                .iter()
                .any(|(seen_ip, seen_port)| *seen_ip == ip && *seen_port == api_port)
            {
                entries.push((ip, api_port));
            }
        }
    }
    if !has_endpoint {
        return Some(status(
            NAME,
            false,
            "the kubernetes Endpoints has no apiserver address".to_string(),
        ));
    }
    if let Err(e) = apply::<NetworkPolicy>(
        client,
        &compute,
        &network_policy::compute_default(namespace, &entries),
        dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply::<ServiceAccount>(
        client,
        &compute,
        &spark::executor_service_account(&compute),
        dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_cluster(client, &spark::stream_pod_guard_policy(), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_cluster(client, &spark::stream_config_map_guard_policy(), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_cluster(client, &spark::batch_pod_guard_policy(), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_cluster(client, &spark::batch_config_map_guard_policy(), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    // The driver runtime in the compute namespace (#1112 slices 4-6): the platform-namespace
    // copies are gone since slice 7, and the leftovers are deleted below.
    if let Err(e) = apply_driver_runtime(client, &compute, dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    // The Airflow worker stays in the platform namespace and submits a batch SparkApplication in
    // the compute namespace through the binding below; the platform-namespace submitter Role
    // `ensure_airflow_rbac` applied is gone since slice 7.
    if let Err(e) = apply::<Role>(
        client,
        &compute,
        &crate::airflow::spark_submitter_role(&compute),
        dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply::<RoleBinding>(
        client,
        &compute,
        &crate::airflow::spark_submitter_binding_in(&compute, namespace),
        dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if !dry_run {
        // One-time cleanup of the slice-6 platform-namespace copies (#1112 slice 7): every
        // reconcile deletes them, ignoring 404 like the ingress HTTPRoute cleanup. Named
        // through the existing constructors, never string literals.
        let service_accounts = Api::<ServiceAccount>::namespaced(client.clone(), namespace);
        for object in [
            spark::executor_service_account(namespace),
            spark::batch_driver_service_account(namespace),
            spark::stream_driver_service_account(namespace),
            spark::cluster_driver_service_account(namespace),
            spark::confmap_janitor_service_account(namespace),
        ] {
            let name = object.name_any();
            match service_accounts
                .delete(&name, &DeleteParams::default())
                .await
            {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Some(status(NAME, false, e.to_string())),
            }
        }
        let roles = Api::<Role>::namespaced(client.clone(), namespace);
        for object in [
            spark::batch_driver_role(namespace),
            spark::stream_driver_role(namespace),
            spark::cluster_driver_role(namespace),
            spark::confmap_janitor_role(namespace),
            crate::airflow::spark_submitter_role(namespace),
        ] {
            let name = object.name_any();
            match roles.delete(&name, &DeleteParams::default()).await {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Some(status(NAME, false, e.to_string())),
            }
        }
        let bindings = Api::<RoleBinding>::namespaced(client.clone(), namespace);
        let mut binding_names: Vec<String> = [
            spark::batch_driver_role_binding(namespace),
            spark::stream_driver_role_binding(namespace),
            spark::cluster_driver_role_binding(namespace),
            spark::confmap_janitor_role_binding(namespace),
            crate::airflow::spark_submitter_binding(namespace),
        ]
        .iter()
        .map(|object| object.name_any())
        .collect();
        // The executor never had a RoleBinding (no Role is bound to it); deleting the name
        // is the 404-ignored cleanup of a pre-slice install that may have created one.
        binding_names.push(spark::executor_service_account(namespace).name_any());
        for name in binding_names {
            match bindings.delete(&name, &DeleteParams::default()).await {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Some(status(NAME, false, e.to_string())),
            }
        }
        let guard_bindings = Api::<ValidatingAdmissionPolicyBinding>::all(client.clone());
        // The pre-slice-7 per-group driver identities in this namespace: no object owns them
        // and zero SparkClusters means nothing prunes them, so delete them here every
        // reconcile (#3502 re-review Medium). `make install-spark`'s path is #3520.
        let group_prefix = format!("{}-", spark::CLUSTER_DRIVER);
        if let Err(e) = delete_group_driver_leftovers(&service_accounts, &group_prefix).await {
            return Some(status(NAME, false, e.to_string()));
        }
        if let Err(e) = delete_group_driver_leftovers(&bindings, &group_prefix).await {
            return Some(status(NAME, false, e.to_string()));
        }
        for object in [
            spark::stream_pod_guard_binding(namespace),
            spark::stream_config_map_guard_binding(namespace),
            spark::batch_pod_guard_binding(namespace),
            spark::batch_config_map_guard_binding(namespace),
            // The cluster guards were applied to the platform namespace before slice 7 and
            // the current `spark_cluster.rs` only applies them in compute; without these two
            // deletes the tightened verify-spark-namespace gate can never pass on an
            // operator-path upgrade (#3502 re-review Medium).
            spark::cluster_pod_guard_binding(namespace),
            spark::cluster_config_map_guard_binding(namespace),
        ] {
            let name = object.name_any();
            match guard_bindings.delete(&name, &DeleteParams::default()).await {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Some(status(NAME, false, e.to_string())),
            }
        }
        // The pre-#3085 platform bindings had no namespace suffix (the constants are the
        // policy names, which those old bindings reused). The tightened verify gate names
        // them, and `make install-spark` removes them (#3520); the operator path removes
        // them here too, or the gate can never pass on that path (#3502 re-review Medium).
        for name in [
            spark::STREAM_POD_GUARD,
            spark::STREAM_CONFIG_MAP_GUARD,
            spark::BATCH_POD_GUARD,
            spark::BATCH_CONFIG_MAP_GUARD,
        ] {
            match guard_bindings.delete(name, &DeleteParams::default()).await {
                Ok(_) => {}
                Err(e) if is_not_found(&e) => {}
                Err(e) => return Some(status(NAME, false, e.to_string())),
            }
        }
    }
    if dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): Spark runtime identities and guards",
        ));
    }
    Some(status(
        NAME,
        true,
        "executor, driver roles, guards and janitor applied",
    ))
}

/// The object-store archive: the destination bucket (a Job, remembered like the notebooks
/// bucket) and the nightly `aws s3 sync` into it. `None` with your own object store (`byoS3`):
/// there the archive destination is the administrator's bucket to create and protect.
pub async fn ensure_archive(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
    previous: &[ComponentStatus],
) -> Option<ComponentStatus> {
    const NAME: &str = "object-store-archive";
    if lh.spec.storage.implementation != StorageImpl::Seaweedfs {
        return None;
    }
    if lh.spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    match secrets.get_opt(S3_SECRET).await {
        Ok(Some(_)) => {}
        Ok(None) => return Some(status(NAME, false, "waiting for Secret stardelt-s3-creds")),
        Err(e) => return Some(status(NAME, false, e.to_string())),
    }
    let job_name = archive_bucket_job_name(&s3_endpoint(namespace));
    let done = previous
        .iter()
        .any(|p| p.name == NAME && p.ready && p.applied_hash.as_deref() == Some(job_name.as_str()));
    if !done {
        let job = archive_bucket_job(&lh.name_any(), namespace, &job_name, owner_reference(lh));
        match apply::<Job>(&ctx.client, namespace, &job, false).await {
            Err(e) => return Some(status(NAME, false, e.to_string())),
            Ok(job_applied)
                if job_applied
                    .status
                    .as_ref()
                    .and_then(|s| s.succeeded)
                    .unwrap_or(0)
                    >= 1 => {}
            Ok(_) => return Some(status(NAME, false, "the archive bucket Job is running")),
        }
    }
    // The CronJob is applied on every reconcile: server-side apply converges it.
    if let Err(e) = apply::<CronJob>(
        &ctx.client,
        namespace,
        &archive_cron_job(namespace, &lh.name_any()),
        false,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    Some(ComponentStatus {
        applied_hash: Some(job_name),
        ..status(
            NAME,
            true,
            "bucket lakehouse-backup exists; archive runs at 03:15",
        )
    })
}

/// The catalog's ingress policy, for a Lakekeeper catalog only. `None` for Polaris.
pub async fn ensure_lakekeeper_network_policy(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "lakekeeper-network-policy";
    if !matches!(lh.spec.catalog.implementation, CatalogImpl::Lakekeeper) {
        return None;
    }
    if let Err(e) = apply::<NetworkPolicy>(
        &ctx.client,
        namespace,
        &network_policy::lakekeeper_ingress(namespace),
        lh.spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if lh.spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicy lakekeeper-ingress",
        ));
    }
    Some(status(NAME, true, "applied: lakekeeper-ingress"))
}

/// The permission store's ingress policy. Applied on every reconcile: it selects pods by
/// label, so it is inert until the OpenFGA release exists.
pub async fn ensure_openfga_network_policy(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "openfga-network-policy";
    if let Err(e) = apply::<NetworkPolicy>(
        &ctx.client,
        namespace,
        &network_policy::openfga_ingress(namespace),
        lh.spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if lh.spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicy openfga-ingress",
        ));
    }
    Some(status(NAME, true, "applied: openfga-ingress"))
}

/// Applies one CNPG Postgres ingress policy and reports it as `name`.
async fn apply_cnpg_ingress(
    ctx: &Context,
    namespace: &str,
    name: &str,
    policy: &NetworkPolicy,
    dry_run: bool,
) -> ComponentStatus {
    let policy_name = policy.metadata.name.as_deref().unwrap_or_default();
    if let Err(e) = apply::<NetworkPolicy>(&ctx.client, namespace, policy, dry_run).await {
        return status(name, false, e.to_string());
    }
    if dry_run {
        return status(
            name,
            false,
            format!("planned (dry-run): NetworkPolicy {policy_name}"),
        );
    }
    status(name, true, format!("applied: {policy_name}"))
}

/// The catalog database's ingress policy: only the CNPG operator, Prometheus,
/// same-cluster peers and Lakekeeper reach `lakekeeper-pg` (stardelt/stardelt#4147).
pub async fn ensure_lakekeeper_pg_network_policy(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "lakekeeper-pg-network-policy";
    if !matches!(lh.spec.catalog.implementation, CatalogImpl::Lakekeeper) {
        return None;
    }
    Some(
        apply_cnpg_ingress(
            ctx,
            namespace,
            NAME,
            &network_policy::lakekeeper_pg_ingress(namespace),
            lh.spec.dry_run,
        )
        .await,
    )
}

/// The permission store's database ingress policy: only the CNPG operator, Prometheus,
/// same-cluster peers and OpenFGA reach `openfga-pg` (stardelt/stardelt#4147).
pub async fn ensure_openfga_pg_network_policy(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "openfga-pg-network-policy";
    Some(
        apply_cnpg_ingress(
            ctx,
            namespace,
            NAME,
            &network_policy::openfga_pg_ingress(namespace),
            lh.spec.dry_run,
        )
        .await,
    )
}

/// The object store's ingress policy, for a SeaweedFS lakehouse only. `byoS3`
/// installs no store, so there is nothing to select.
pub async fn ensure_seaweedfs_network_policy(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "seaweedfs-network-policy";
    if lh.spec.storage.implementation != StorageImpl::Seaweedfs {
        return None;
    }
    if let Err(e) = apply::<NetworkPolicy>(
        &ctx.client,
        namespace,
        &network_policy::seaweedfs_internal(namespace),
        lh.spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if lh.spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicy seaweedfs-internal",
        ));
    }
    Some(status(NAME, true, "applied: seaweedfs-internal"))
}

/// The object store's S3 gateway ingress policy (stardelt/stardelt#4148, slice 5 of #3098):
/// 8333 admits only the named platform callers and 9327 admits Prometheus from any
/// namespace. For a SeaweedFS lakehouse only; `byoS3` installs no gateway to select.
pub async fn ensure_seaweedfs_s3_network_policy(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "seaweedfs-s3-network-policy";
    if lh.spec.storage.implementation != StorageImpl::Seaweedfs {
        return None;
    }
    if let Err(e) = apply::<NetworkPolicy>(
        &ctx.client,
        namespace,
        &network_policy::seaweedfs_s3_ingress(namespace),
        lh.spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if lh.spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicy seaweedfs-s3-ingress",
        ));
    }
    Some(status(NAME, true, "applied: seaweedfs-s3-ingress"))
}

/// Trino's ingress policies (stardelt/stardelt#4129, slice 1 of #3098): the coordinator
/// admits only the named in-cluster callers on 8080 and 8443, and workers accept only
/// Trino pods on 8080. Applied on every reconcile: the policies select pods by label, so
/// they are inert until the Trino release exists.
pub async fn ensure_trino_network_policy(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "trino-network-policy";
    if !spec.pillars.lakehouse {
        return None;
    }
    let policies = [
        network_policy::trino_coordinator_ingress(
            namespace,
            spec.ingress.effective_controller_namespace(),
        ),
        network_policy::trino_worker_ingress(namespace),
    ];
    for policy in &policies {
        if let Err(e) = apply::<NetworkPolicy>(&ctx.client, namespace, policy, spec.dry_run).await {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicies trino-coordinator-ingress, trino-worker-ingress",
        ));
    }
    Some(status(
        NAME,
        true,
        "applied: trino-coordinator-ingress, trino-worker-ingress",
    ))
}

/// Superset's ingress policies (stardelt/stardelt#4130, slice 2 of #3098): the web port
/// admits only the ingress controller namespace and Nova, and the unauthenticated bundled
/// Redis admits only Superset's own pods. Applied on every reconcile for the `dashboards`
/// pillar: the policies select pods by label, so they are inert until Superset exists.
pub async fn ensure_superset_network_policy(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "superset-network-policy";
    if !spec.pillars.dashboards {
        return None;
    }
    let policies = [
        network_policy::superset_ingress(namespace, spec.ingress.effective_controller_namespace()),
        network_policy::superset_redis_ingress(namespace),
    ];
    for policy in &policies {
        if let Err(e) = apply::<NetworkPolicy>(&ctx.client, namespace, policy, spec.dry_run).await {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicies superset-ingress, superset-redis-ingress",
        ));
    }
    Some(status(
        NAME,
        true,
        "applied: superset-ingress, superset-redis-ingress",
    ))
}

/// Airflow's ingress policies (stardelt/stardelt#4146, slice 3 of #3098): the API server
/// admits the ingress controller namespace, Nova and Airflow's own pods; statsd admits
/// Airflow on UDP 9125 and Prometheus on TCP 9102; the triggerer admits only the API
/// server. Applied on every reconcile for the `pipelines` pillar: the policies select pods
/// by label, so they are inert until Airflow exists.
pub async fn ensure_airflow_network_policy(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "airflow-network-policy";
    if !spec.pillars.pipelines {
        return None;
    }
    let policies = [
        network_policy::airflow_api_server_ingress(
            namespace,
            spec.ingress.effective_controller_namespace(),
        ),
        network_policy::airflow_statsd_ingress(namespace),
        network_policy::airflow_triggerer_ingress(namespace),
    ];
    for policy in &policies {
        if let Err(e) = apply::<NetworkPolicy>(&ctx.client, namespace, policy, spec.dry_run).await {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicies airflow-api-server-ingress, airflow-statsd-ingress, airflow-triggerer-ingress",
        ));
    }
    Some(status(
        NAME,
        true,
        "applied: airflow-api-server-ingress, airflow-statsd-ingress, airflow-triggerer-ingress",
    ))
}

/// Keycloak's database ingress policy, for `identity.mode: platform` only
/// (stardelt/stardelt#4147): only the CNPG operator, Prometheus, same-cluster peers and
/// Keycloak reach `keycloak-pg`.
pub async fn ensure_keycloak_pg_network_policy(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "keycloak-pg-network-policy";
    if spec.identity.mode != IdentityMode::Platform {
        return None;
    }
    Some(
        apply_cnpg_ingress(
            ctx,
            namespace,
            NAME,
            &network_policy::keycloak_pg_ingress(namespace),
            spec.dry_run,
        )
        .await,
    )
}

/// Nova's database ingress policy, for the `lakehouse` pillar only (stardelt/stardelt#4147):
/// only the CNPG operator, Prometheus, same-cluster peers and Nova reach `nova-pg`.
pub async fn ensure_nova_pg_network_policy(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "nova-pg-network-policy";
    if !spec.pillars.lakehouse {
        return None;
    }
    Some(
        apply_cnpg_ingress(
            ctx,
            namespace,
            NAME,
            &network_policy::nova_pg_ingress(namespace),
            spec.dry_run,
        )
        .await,
    )
}

/// Superset's database ingress policy, for the `dashboards` pillar only
/// (stardelt/stardelt#4147): only the CNPG operator, Prometheus, same-cluster peers,
/// Superset, its group-roles CronJob and its pg-dump CronJob reach `superset-pg`.
pub async fn ensure_superset_pg_network_policy(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "superset-pg-network-policy";
    if !spec.pillars.dashboards {
        return None;
    }
    Some(
        apply_cnpg_ingress(
            ctx,
            namespace,
            NAME,
            &network_policy::superset_pg_ingress(namespace),
            spec.dry_run,
        )
        .await,
    )
}

/// Airflow's database ingress policy, for the `pipelines` pillar only
/// (stardelt/stardelt#4147): only the CNPG operator, Prometheus, same-cluster peers,
/// `tier: airflow` pods, its group-roles CronJob and its pg-dump CronJob reach `airflow-pg`.
pub async fn ensure_airflow_pg_network_policy(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "airflow-pg-network-policy";
    if !spec.pillars.pipelines {
        return None;
    }
    Some(
        apply_cnpg_ingress(
            ctx,
            namespace,
            NAME,
            &network_policy::airflow_pg_ingress(namespace),
            spec.dry_run,
        )
        .await,
    )
}

/// OpenBao's ingress policy (stardelt/stardelt#4146, slice 3 of #3098): 8200 admits
/// External Secrets, Nova, JupyterHub single-user notebooks and Prometheus; 8201 admits
/// only OpenBao's own server pods; 8202 stays closed. Applied on every reconcile for the
/// `platform` secrets mode, since the store is opt-in and the policy is inert without it.
pub async fn ensure_openbao_network_policy(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "openbao-network-policy";
    if spec.secrets.mode != SecretsMode::Platform {
        return None;
    }
    let policy = network_policy::openbao_ingress(namespace);
    if let Err(e) = apply::<NetworkPolicy>(&ctx.client, namespace, &policy, spec.dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicy openbao-ingress",
        ));
    }
    Some(status(NAME, true, "applied: openbao-ingress"))
}

/// The namespace-wide default-deny ingress policy (stardelt/stardelt#4208, slice 7 of
/// #3098): selects every pod in the namespace and admits no ingress. Applied after every
/// allow policy on each reconcile, so a fresh namespace never runs with the deny before
/// the allows. Mirrors `platform/manifests/default-deny-ingress-network-policy.yaml`.
pub async fn ensure_default_deny_ingress(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "default-deny-ingress";
    let policy = network_policy::default_deny_ingress(namespace);
    if let Err(e) = apply::<NetworkPolicy>(&ctx.client, namespace, &policy, spec.dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicy default-deny-ingress",
        ));
    }
    Some(status(NAME, true, "applied: default-deny-ingress"))
}

/// The control plane's ingress policies (stardelt/stardelt#4207, slice 6 of #3098): CNPG,
/// barman-cloud, the stardelt operator's metrics and, when the matching component is
/// installed, External Secrets and the streaming pillar's Strimzi and Spark Operator.
/// Applied on every reconcile: they select pods by label, so they are inert until the
/// release exists.
pub async fn ensure_control_plane_network_policies(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "control-plane-network-policy";
    let mut policies = vec![network_policy::cnpg_operator_ingress(namespace)];
    if spec.secrets.mode != SecretsMode::None {
        policies.push(network_policy::external_secrets_ingress(namespace));
    }
    if spec.pillars.streaming {
        policies.push(network_policy::spark_operator_ingress(namespace));
        policies.push(network_policy::strimzi_operator_ingress(namespace));
    }
    policies.push(network_policy::operator_metrics_ingress(namespace));
    policies.push(network_policy::barman_cloud_ingress(namespace));
    let names = policies
        .iter()
        .filter_map(|policy| policy.metadata.name.clone())
        .collect::<Vec<_>>()
        .join(", ");
    for policy in &policies {
        if let Err(e) = apply::<NetworkPolicy>(&ctx.client, namespace, policy, spec.dry_run).await {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            format!("planned (dry-run): NetworkPolicies {names}"),
        ));
    }
    Some(status(NAME, true, format!("applied: {names}")))
}

/// The `tokenEndpointCidrs` of the identity contract, split on commas and validated against the
/// same private-CIDR rule as the CRD (`identity::is_private_cidr`); empty without the key. The
/// ConfigMap is a trust boundary: another writer may own it, so an invalid entry is an error
/// rather than an egress rule.
fn token_endpoint_cidrs(identity: Option<&ConfigMap>) -> Result<Vec<String>, String> {
    let Some(value) = identity
        .and_then(|c| c.data.as_ref())
        .and_then(|d| d.get("tokenEndpointCidrs"))
    else {
        return Ok(Vec::new());
    };
    let cidrs: Vec<String> = value
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(String::from)
        .collect();
    if cidrs.len() > 8 {
        return Err("identity contract tokenEndpointCidrs takes at most 8 entries".into());
    }
    for cidr in &cidrs {
        if !identity::is_private_cidr(cidr) {
            return Err(format!(
                "identity contract tokenEndpointCidrs: {cidr} is not a private IPv4 range (10/8, 172.16/12 or 192.168/16, prefix 8 to 32)"
            ));
        }
    }
    Ok(cidrs)
}

/// Egress from scheduled notebook pods (stardelt-platform#1100, twin of the platform's
/// manifest). Applied on every reconcile: it selects pods by label, so it is inert until a
/// pipeline runs a notebook task.
pub async fn ensure_pipeline_notebook_egress(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "pipeline-notebook-egress";
    let identity = match Api::<ConfigMap>::namespaced(ctx.client.clone(), namespace)
        .get_opt(identity::CONFIGMAP_NAME)
        .await
    {
        Ok(identity) => identity,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    let idp_cidrs = match token_endpoint_cidrs(identity.as_ref()) {
        Ok(cidrs) => cidrs,
        Err(e) => return Some(status(NAME, false, e)),
    };
    if let Err(e) = apply::<NetworkPolicy>(
        &ctx.client,
        namespace,
        &network_policy::pipeline_notebook_egress(namespace, &idp_cidrs),
        lh.spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if lh.spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicy pipeline-notebook-egress",
        ));
    }
    Some(status(NAME, true, "applied: pipeline-notebook-egress"))
}

/// The public internet for members' notebook pods only (stardelt-platform#1101, twin of the
/// platform's manifest): a visitor's pod is not selected and reaches no public address.
pub async fn ensure_notebook_public_egress(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "notebook-public-egress";
    if !lh.spec.notebooks.public_egress {
        if lh.spec.dry_run {
            return Some(status(
                NAME,
                false,
                "planned (dry-run): delete NetworkPolicy notebook-public-egress (spec.notebooks.publicEgress is false)",
            ));
        }
        let policies = Api::<NetworkPolicy>::namespaced(ctx.client.clone(), namespace);
        match policies.delete(NAME, &DeleteParams::default()).await {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Some(status(NAME, false, e.to_string())),
        }
        return Some(status(
            NAME,
            true,
            "off: notebook-public-egress removed (spec.notebooks.publicEgress is false)",
        ));
    }
    if let Err(e) = apply::<NetworkPolicy>(
        &ctx.client,
        namespace,
        &network_policy::notebook_public_egress(namespace),
        lh.spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if lh.spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): NetworkPolicy notebook-public-egress",
        ));
    }
    Some(status(NAME, true, "applied: notebook-public-egress"))
}

/// `<lakehouse>-discovery`: the ConfigMap that tells consumers where the catalog, the
/// object store and Trino are. Published once the warehouse is bootstrapped, with
/// server-side apply on every reconcile, and owned by the Lakehouse (it is derived
/// state: a dangling address is worse than none). It never holds a credential.
pub async fn ensure_discovery(
    ctx: &Context,
    lh: &Lakehouse,
    namespace: &str,
    bootstrapped: bool,
    identity: bool,
) -> ComponentStatus {
    const NAME: &str = "discovery";
    if lh.spec.dry_run {
        return status(NAME, false, "planned (dry-run)");
    }
    if !bootstrapped {
        return status(NAME, false, "waiting for the warehouse bootstrap");
    }
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    let location = match secrets.get_opt(S3_SECRET).await {
        Ok(Some(secret)) => match read_location(&secret) {
            Some(location) => location,
            None => {
                return status(
                    NAME,
                    false,
                    "Secret stardelt-s3-creds lacks endpoint, bucket or region",
                );
            }
        },
        Ok(None) => return status(NAME, false, "waiting for Secret stardelt-s3-creds"),
        Err(e) => return status(NAME, false, e.to_string()),
    };
    let lakehouse = lh.name_any();
    let trino_url = crate::identity::trino_url(namespace, identity);
    let config_map = discovery_config_map(
        &lakehouse,
        namespace,
        &location,
        &trino_url,
        owner_reference(lh),
    );
    match apply::<ConfigMap>(&ctx.client, namespace, &config_map, false).await {
        Ok(_) => status(
            NAME,
            true,
            format!(
                "published ConfigMap {}",
                discovery_config_map_name(&lakehouse)
            ),
        ),
        Err(e) => status(NAME, false, e.to_string()),
    }
}

/// The CloudNative-PG `Cluster` of Keycloak plus its daily base backup, for
/// `identity.mode: platform`. `None` in the other modes: without Keycloak there is no
/// identity database to keep. A missing CNPG operator is reported like
/// [`ensure_catalog_database`] does.
pub async fn ensure_keycloak_pg(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if spec.identity.mode != IdentityMode::Platform {
        return None;
    }
    let namespace = &spec.namespace;
    Some(
        ensure_database(
            ctx,
            spec,
            "keycloak-pg",
            keycloak_pg_cluster(namespace),
            keycloak_pg_backup(namespace),
        )
        .await,
    )
}

/// The six barman-cloud `ObjectStore`s (platform#1234 twin; platform#3275 slice a adds
/// Superset and Airflow). Applied after the plan, so the plugin release has created its CRD in
/// the same reconcile. No owner reference: a `Cluster` that is retained when the instance is
/// deleted (D18) must keep the store it names.
pub async fn ensure_barman_cloud(ctx: &Context, spec: &PlatformInstanceSpec) -> ComponentStatus {
    if spec.dry_run {
        return status(
            "barman-cloud-backups",
            false,
            "planned (dry-run): six ObjectStores",
        );
    }
    for store in barman_cloud_object_stores(&spec.namespace) {
        if let Err(error) = apply_dynamic(
            &ctx.client,
            &spec.namespace,
            &barman_object_store_resource(),
            &store,
            false,
        )
        .await
        {
            return match error {
                kube::Error::Api(e) if e.code == 404 => status(
                    "barman-cloud-backups",
                    false,
                    "the barman-cloud plugin is not installed yet: its ObjectStore CRD is missing",
                ),
                other => status("barman-cloud-backups", false, other.to_string()),
            };
        }
    }
    status("barman-cloud-backups", true, "six ObjectStores applied")
}

/// The CloudNative-PG `Cluster` of Nova (its saved queries, settings and query log) plus its
/// daily base backup. `None` without the `lakehouse` pillar: Nova is the interface of the
/// lakehouse, so without one there is nothing to keep.
pub async fn ensure_nova_pg(ctx: &Context, spec: &PlatformInstanceSpec) -> Option<ComponentStatus> {
    if !spec.pillars.lakehouse {
        return None;
    }
    let namespace = &spec.namespace;
    Some(
        ensure_database(
            ctx,
            spec,
            NOVA_CLUSTER,
            nova_pg_cluster(namespace),
            nova_pg_backup(namespace),
        )
        .await,
    )
}

/// The CloudNative-PG `Cluster` of Superset's metadata database plus its daily base backup.
/// `None` without the `dashboards` pillar: without Superset there is no metadata to keep.
pub async fn ensure_superset_pg(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if !spec.pillars.dashboards {
        return None;
    }
    let namespace = &spec.namespace;
    Some(
        ensure_database(
            ctx,
            spec,
            SUPERSET_CLUSTER,
            superset_pg_cluster(namespace),
            superset_pg_backup(namespace),
        )
        .await,
    )
}

/// The CloudNative-PG `Cluster` of Airflow's metadata database plus its daily base backup.
/// `None` without the `pipelines` pillar: without Airflow there is no metadata to keep.
pub async fn ensure_airflow_pg(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if !spec.pillars.pipelines {
        return None;
    }
    let namespace = &spec.namespace;
    Some(
        ensure_database(
            ctx,
            spec,
            AIRFLOW_CLUSTER,
            airflow_pg_cluster(namespace),
            airflow_pg_backup(namespace),
        )
        .await,
    )
}

/// Applies a `Cluster` and then its `ScheduledBackup`, and reports whether the database is
/// Ready. A dry-run applies the Cluster only, as a plan.
async fn ensure_database(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    name: &str,
    cluster: DynamicObject,
    backup: DynamicObject,
) -> ComponentStatus {
    let namespace = &spec.namespace;
    let applied = match apply_dynamic(
        &ctx.client,
        namespace,
        &cnpg_cluster_resource(),
        &cluster,
        spec.dry_run,
    )
    .await
    {
        Err(kube::Error::Api(e)) if e.code == 404 => {
            return status(
                name,
                false,
                "CloudNative-PG is not installed: create a PlatformInstance first",
            );
        }
        Err(e) => return status(name, false, e.to_string()),
        Ok(applied) => applied,
    };
    if spec.dry_run {
        return status(
            name,
            false,
            format!("planned (dry-run): Cluster {}", cluster.name_any()),
        );
    }
    if let Err(e) = apply_dynamic(
        &ctx.client,
        namespace,
        &cnpg_scheduled_backup_resource(),
        &backup,
        false,
    )
    .await
    {
        return status(name, false, e.to_string());
    }
    if cluster_ready(&applied) {
        status(name, true, "database ready")
    } else {
        status(name, false, "waiting for the database to become Ready")
    }
}

/// Secrets the Keycloak Deployment reads. `keycloak-pg-app` is created by CloudNative-PG; the
/// other three by [`ensure_identity_secrets`] (wave 2c-iii — before that the platform's
/// `scripts/identity-bootstrap.sh` created them). Without them Keycloak crashes on boot, so the
/// workload waits instead of applying. The names come from [`keycloak::IDENTITY_SECRETS`], so
/// there is one table of what the operator creates.
pub const KEYCLOAK_SECRETS: [&str; 4] = [
    "keycloak-pg-app",
    keycloak::IDENTITY_SECRETS[0].name,
    keycloak::IDENTITY_SECRETS[1].name,
    keycloak::IDENTITY_SECRETS[2].name,
];

/// The identity Secrets for `identity.mode: platform`, with the semantics of
/// `scripts/identity-bootstrap.sh`: a Secret is created when it is absent; an existing Secret
/// gets only the keys it lacks, and no value that is already there is ever rewritten (the
/// imported realm holds those credentials, so a reconcile must not rotate them). No owner
/// reference: the realm, not the `PlatformInstance`, owns the credentials.
pub async fn ensure_identity_secrets(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if spec.identity.mode != IdentityMode::Platform {
        return None;
    }
    Some(ensure_generated_secrets(ctx, spec, "identity-secrets", &keycloak::IDENTITY_SECRETS).await)
}

/// Nova's session key: Secret `stardelt-nova-session`, key `session`, generated once and kept
/// (rotating it signs everybody out). `None` without the `lakehouse` pillar, like Nova itself.
pub async fn ensure_nova_session(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if !spec.pillars.lakehouse {
        return None;
    }
    Some(ensure_generated_secrets(ctx, spec, "nova-session", &[nova::SESSION]).await)
}

/// Nova's query-log token: Secret `nova-events`, key `token`, generated once and kept. The same
/// value is read by Nova (collector) and by Trino (event listener), so it lives in one Secret.
pub async fn ensure_nova_events(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if !spec.pillars.lakehouse {
        return None;
    }
    Some(ensure_generated_secrets(ctx, spec, "nova-events", &[nova::EVENTS]).await)
}

/// Creates the Secrets in `desired` when absent and adds the keys an existing Secret lacks;
/// never rewrites a value that is there. The status is named `name`.
async fn ensure_generated_secrets(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    name: &str,
    desired: &[keycloak::IdentitySecret],
) -> ComponentStatus {
    let namespace = &spec.namespace;
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    let (mut created, mut kept) = (0, 0);
    for desired in desired {
        let existing = match secrets.get_opt(desired.name).await {
            Ok(existing) => existing,
            Err(e) => return status(name, false, e.to_string()),
        };
        let Some(existing) = existing else {
            let secret = match keycloak::identity_secret(desired, namespace) {
                Ok(secret) => secret,
                Err(e) => return status(name, false, e.to_string()),
            };
            if let Err(e) = apply::<Secret>(&ctx.client, namespace, &secret, spec.dry_run).await {
                return status(name, false, e.to_string());
            }
            created += 1;
            continue;
        };
        // Kept, not rotated: only the keys this Secret lacks are generated and patched in.
        kept += 1;
        let missing = keycloak::missing_keys(&keys_of(&existing), &desired.key_names());
        let mut values = BTreeMap::new();
        for key in missing {
            let value = match desired.fixed.iter().find(|(name, _)| *name == key.as_str()) {
                Some((_, value)) => (*value).to_string(),
                None if desired.fernet.contains(&key.as_str()) => {
                    match keycloak::generate_fernet_key() {
                        Ok(value) => value,
                        Err(e) => return status(name, false, e.to_string()),
                    }
                }
                None => match keycloak::generate_secret() {
                    Ok(value) => value,
                    Err(e) => return status(name, false, e.to_string()),
                },
            };
            values.insert(key, value);
        }
        if values.is_empty() {
            continue;
        }
        if let Err(e) =
            patch_identity_secret(&ctx.client, namespace, desired.name, &values, spec.dry_run).await
        {
            return status(name, false, e.to_string());
        }
    }
    if spec.dry_run {
        return status(name, false, "planned (dry-run)");
    }
    status(
        name,
        true,
        format!("ready: created {created} / kept {kept}"),
    )
}

/// The static auto-unseal key of the sandbox secret store (`scripts/openbao-seal-key.sh`):
/// Secret `openbao-seal-key`, key `key`, 64 hex characters, generated once and **never rotated** —
/// changing it makes the store's data unreadable. The chart mounts it at /openbao/seal (step 2).
pub async fn ensure_openbao_seal_key(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if spec.secrets.mode != SecretsMode::Platform {
        return None;
    }
    const NAME: &str = "openbao-seal-key";
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), &spec.namespace);
    let existing = match secrets.get_opt(NAME).await {
        Ok(existing) => existing,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    if existing.is_some() {
        return Some(status(NAME, true, "ready: kept"));
    }
    let key = match keycloak::generate_hex(32) {
        Ok(key) => key,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    let secret = Secret {
        metadata: ObjectMeta {
            name: Some(NAME.into()),
            namespace: Some(spec.namespace.clone()),
            labels: Some(labels(&spec.namespace, "openbao")),
            ..ObjectMeta::default()
        },
        data: Some(BTreeMap::from([(
            "key".to_string(),
            ByteString(key.into_bytes()),
        )])),
        ..Secret::default()
    };
    if let Err(e) = apply::<Secret>(&ctx.client, &spec.namespace, &secret, spec.dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }
    Some(status(NAME, true, "ready: created"))
}

/// Initialises the sandbox store once (`scripts/openbao-bootstrap.sh`) and keeps the recovery key
/// and the initial root token in Secret `openbao-init`. Runs after the release is applied; when the
/// store does not answer yet the status is not ready and the next reconcile retries.
pub async fn ensure_openbao_init(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "openbao-init";
    if spec.secrets.mode != SecretsMode::Platform {
        return None;
    }
    let secrets_api: Api<Secret> = Api::namespaced(ctx.client.clone(), &spec.namespace);
    match secrets_api.get_opt(secrets::INIT_SECRET).await {
        Ok(Some(existing)) => {
            let complete = text(&existing, "recovery-key").is_some()
                && text(&existing, "root-token").is_some();
            return Some(if complete {
                status(NAME, true, "ready: kept")
            } else {
                status(
                    NAME,
                    false,
                    "Secret openbao-init exists without both keys: the store is initialised and \
                     its root token is gone, restore it by hand",
                )
            });
        }
        Ok(None) => {}
        Err(e) => return Some(status(NAME, false, e.to_string())),
    }
    if spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }
    let uri = secrets::store_proxy_path(&spec.namespace, "/v1/sys/init");
    let body = secrets::init_request_body().to_string();
    let request = match http::Request::builder()
        .method("POST")
        .uri(uri)
        .header(http::header::CONTENT_TYPE, "application/json")
        .body(body.into_bytes())
    {
        Ok(request) => request,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    // `Client::request_text` resolves the relative path against the cluster URL and turns a
    // non-2xx answer into an error; an already initialised store answers 400, which the message
    // above covers on the next reconcile.
    let response = match ctx.client.request_text(request).await {
        Ok(response) => response,
        Err(e) => return Some(status(NAME, false, format!("init request failed: {e}"))),
    };
    let document: serde_json::Value = match serde_json::from_str(&response) {
        Ok(document) => document,
        Err(e) => return Some(status(NAME, false, format!("init answer is not JSON: {e}"))),
    };
    let root_token = document
        .get("root_token")
        .and_then(|v| v.as_str())
        .unwrap_or_default()
        .to_string();
    if root_token.is_empty() {
        return Some(status(
            NAME,
            false,
            "init answer has no root_token; the store's state must be checked by hand",
        ));
    }
    // The platform stores `recovery_keys_b64[0]`; `recovery_keys[0]` is the same key in hex.
    let recovery_key = document
        .get("recovery_keys_b64")
        .and_then(|v| v.get(0))
        .and_then(|v| v.as_str())
        .or_else(|| {
            document
                .get("recovery_keys")
                .and_then(|v| v.get(0))
                .and_then(|v| v.as_str())
        })
        .unwrap_or_default()
        .to_string();
    if recovery_key.is_empty() {
        return Some(status(
            NAME,
            false,
            "init answer has no recovery key; the store's state must be checked by hand",
        ));
    }
    let secret = secrets::init_secret(&spec.namespace, &recovery_key, &root_token);
    match apply::<Secret>(&ctx.client, &spec.namespace, &secret, false).await {
        Ok(_) => Some(status(
            NAME,
            true,
            "initialised; recovery key and root token are in Secret openbao-init (sandbox only)",
        )),
        Err(e) => Some(status(NAME, false, e.to_string())),
    }
}

/// The key names of a Secret. Values are never read: the operator only decides which keys are
/// absent, and a credential must never be logged.
fn keys_of(secret: &Secret) -> BTreeMap<String, String> {
    secret
        .data
        .as_ref()
        .map(|data| {
            data.keys()
                .map(|key| (key.clone(), String::new()))
                .collect()
        })
        .unwrap_or_default()
}

/// Merge-patches `stringData` into an existing Secret: the API server adds exactly these keys to
/// `data` and leaves every other key — and every existing value — alone. `stringData` is
/// write-only, so the credentials never come back out of the API server.
async fn patch_identity_secret(
    client: &kube::Client,
    namespace: &str,
    name: &str,
    keys: &BTreeMap<String, String>,
    dry_run: bool,
) -> Result<(), kube::Error> {
    let params = PatchParams {
        dry_run,
        ..PatchParams::default()
    };
    Api::<Secret>::namespaced(client.clone(), namespace)
        .patch(
            name,
            &params,
            &Patch::Merge(serde_json::json!({ "stringData": keys })),
        )
        .await?;
    Ok(())
}

/// Apply a namespaced object that belongs to the platform instance: the owner reference is
/// stamped first, so the garbage collector removes it when the instance is deleted (D18).
/// Never call this for a Secret, a PVC or a CNPG `Cluster`/`ScheduledBackup`: those are retained.
async fn apply_owned<K>(
    client: &kube::Client,
    namespace: &str,
    owner: &OwnerReference,
    object: &K,
    dry_run: bool,
) -> Result<K, kube::Error>
where
    K: kube::Resource<Scope = k8s_openapi::NamespaceResourceScope, DynamicType = ()>
        + Clone
        + serde::de::DeserializeOwned
        + serde::Serialize
        + std::fmt::Debug,
{
    let mut object = object.clone();
    own(&mut object, owner);
    apply::<K>(client, namespace, &object, dry_run).await
}

/// The Keycloak workload (realm and environment ConfigMaps, Service, Deployment) for
/// `identity.mode: platform`. `None` in the other modes: without Keycloak nothing serves the
/// realm. Nothing is applied until every Secret the Deployment reads exists.
pub async fn ensure_keycloak(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "keycloak";
    if spec.identity.mode != IdentityMode::Platform {
        return None;
    }
    let namespace = &spec.namespace;
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    let mut missing = Vec::new();
    for name in KEYCLOAK_SECRETS {
        match secrets.get_opt(name).await {
            Ok(Some(_)) => {}
            Ok(None) => missing.push(name),
            Err(e) => return Some(status(NAME, false, e.to_string())),
        }
    }
    if !missing.is_empty() {
        return Some(status(
            NAME,
            false,
            format!("waiting for identity secrets: {}", missing.join(", ")),
        ));
    }
    let realm = match keycloak::realm_config_map(spec) {
        Ok(realm) => realm,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    let env = match keycloak::env_config_map(spec) {
        Ok(env) => env,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    let deployment = match identity::keycloak_host(spec) {
        Ok(host) => keycloak::deployment(namespace, spec.identity.ldap.as_ref(), &host),
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    for config_map in [&realm, &env] {
        if let Err(e) =
            apply_owned::<ConfigMap>(&ctx.client, namespace, owner, config_map, spec.dry_run).await
        {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    let service = keycloak::service(namespace);
    if let Err(e) =
        apply_owned::<Service>(&ctx.client, namespace, owner, &service, spec.dry_run).await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    // The IdP's ingress policy (stardelt-platform#1161): applied on every reconcile; it
    // selects pods by label, so it is inert until the Deployment exists.
    if let Err(e) = apply::<NetworkPolicy>(
        &ctx.client,
        namespace,
        &network_policy::keycloak_ingress(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    let applied =
        match apply_owned::<Deployment>(&ctx.client, namespace, owner, &deployment, spec.dry_run)
            .await
        {
            Ok(applied) => applied,
            Err(e) => return Some(status(NAME, false, e.to_string())),
        };
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            format!("planned (dry-run): Deployment {}", keycloak::NAME),
        ));
    }
    if applied
        .status
        .as_ref()
        .and_then(|s| s.available_replicas)
        .unwrap_or(0)
        >= 1
    {
        Some(status(NAME, true, "running"))
    } else {
        Some(status(
            NAME,
            false,
            "waiting for the Deployment to become ready",
        ))
    }
}

/// The Airflow Secrets ([`airflow::SECRETS`]), for the `pipelines` pillar. `None` without it. They
/// are created BEFORE the Airflow release: its pods read them when they start, and the database
/// migration Job gives up after a few tries if its Secret appears late.
pub async fn ensure_airflow_secrets(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if !spec.pillars.pipelines {
        return None;
    }
    Some(ensure_generated_secrets(ctx, spec, "airflow-secrets", &airflow::SECRETS).await)
}

/// The Superset Secrets ([`superset::SECRETS`]), for the `dashboards` pillar. `None` without it.
pub async fn ensure_superset_secrets(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    if !spec.pillars.dashboards {
        return None;
    }
    Some(ensure_generated_secrets(ctx, spec, "superset-secrets", &superset::SECRETS).await)
}

/// The nightly dumps of the Airflow and Superset databases (O8). Each CronJob needs its
/// pillar; the whole step needs the `lakehouse` pillar, because the dump is uploaded to the
/// `backups` bucket with the Lakehouse's S3 keys ([`S3_SECRET`]). No waiting: a job that fires
/// while the chart is still starting fails once, and the next window is a day away.
pub async fn ensure_pg_dumps(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "pg-dumps";
    if !spec.pillars.lakehouse {
        return None;
    }
    let namespace = &spec.namespace;
    let mut applied = Vec::new();
    if spec.pillars.dashboards {
        if let Err(e) = apply_owned::<CronJob>(
            &ctx.client,
            namespace,
            owner,
            &pg_dump::superset_cron_job(namespace),
            spec.dry_run,
        )
        .await
        {
            return Some(status(NAME, false, e.to_string()));
        }
        applied.push(pg_dump::SUPERSET_JOB);
    }
    if spec.pillars.pipelines {
        if let Err(e) = apply_owned::<CronJob>(
            &ctx.client,
            namespace,
            owner,
            &pg_dump::airflow_cron_job(namespace),
            spec.dry_run,
        )
        .await
        {
            return Some(status(NAME, false, e.to_string()));
        }
        applied.push(pg_dump::AIRFLOW_JOB);
    }
    if applied.is_empty() {
        return None;
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            format!("planned (dry-run): {}", applied.join(", ")),
        ));
    }
    Some(status(
        NAME,
        true,
        format!("applied: {}", applied.join(", ")),
    ))
}

/// The `superset` ServiceAccount, the Catalogs read Role and its binding. **Must be applied
/// before the Superset release**: the chart's pods and init Job run as this ServiceAccount,
/// and a Pod naming a ServiceAccount that does not exist stays Pending. `None` without the
/// `dashboards` pillar.
pub async fn ensure_superset_rbac(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "superset-rbac";
    if !spec.pillars.dashboards {
        return None;
    }
    let namespace = &spec.namespace;
    if let Err(e) = apply_owned::<ServiceAccount>(
        &ctx.client,
        namespace,
        owner,
        &superset::service_account(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<Role>(
        &ctx.client,
        namespace,
        owner,
        &superset::catalog_reader_role(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<RoleBinding>(
        &ctx.client,
        namespace,
        owner,
        &superset::catalog_reader_binding(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): ServiceAccount, Role and RoleBinding superset-group-roles",
        ));
    }
    Some(status(NAME, true, "applied: superset-rbac"))
}

/// The ConfigMap with the group-roles script and the CronJob that converges
/// `stardelt-group-<group>` FAB roles from the Catalogs' grants (platform#494). Applied after
/// the release, because the Job reads the chart's `superset-env`/`superset-config` Secrets.
/// `None` without the `dashboards` pillar.
pub async fn ensure_superset_group_roles(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "superset-group-roles";
    if !spec.pillars.dashboards {
        return None;
    }
    let namespace = &spec.namespace;
    let image = superset::image();
    if let Err(e) = apply_owned::<ConfigMap>(
        &ctx.client,
        namespace,
        owner,
        &superset::group_roles_config_map(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<CronJob>(
        &ctx.client,
        namespace,
        owner,
        &superset::group_roles_cron_job(namespace, &image),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): ConfigMap and CronJob superset-group-roles",
        ));
    }
    Some(status(NAME, true, "applied: superset-group-roles"))
}

/// The Role that lets Airflow read the `Pipeline` and `ServicePrincipal` resources, and its
/// binding to the DAG processor and the worker. `None` without the `pipelines` pillar. The
/// ServiceAccounts come with the Airflow release; a binding may name one that does not exist yet.
pub async fn ensure_airflow_rbac(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "airflow-rbac";
    if !spec.pillars.pipelines {
        return None;
    }
    let namespace = &spec.namespace;
    if let Err(e) = apply_owned::<Role>(
        &ctx.client,
        namespace,
        owner,
        &airflow::pipeline_reader_role(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<RoleBinding>(
        &ctx.client,
        namespace,
        owner,
        &airflow::pipeline_reader_binding(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): Role and RoleBinding airflow-pipeline-reader",
        ));
    }
    Some(status(NAME, true, "applied: airflow-pipeline-reader"))
}

/// The CronJob that creates `stardelt-group-<ownerGroup>` FAB roles for the owner groups of
/// Pipelines and ServicePrincipals (platform#477 S1b). `None` without the `pipelines` pillar.
pub async fn ensure_airflow_group_roles(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    ensure_airflow_group_roles_with_lookup(ctx, spec, owner, |name| std::env::var(name).ok()).await
}

/// [`ensure_airflow_group_roles`] with an injected environment lookup, so tests can prove
/// a digest-pinned override reaches the CronJob without mutating the process environment.
pub(crate) async fn ensure_airflow_group_roles_with_lookup<F>(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
    lookup: F,
) -> Option<ComponentStatus>
where
    F: Fn(&str) -> Option<String>,
{
    let image = airflow::image_with(lookup);
    ensure_airflow_group_roles_with_image(ctx, spec, owner, &image).await
}

async fn ensure_airflow_group_roles_with_image(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
    image: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "airflow-group-roles";
    if !spec.pillars.pipelines {
        return None;
    }
    let namespace = &spec.namespace;
    if let Err(e) = apply_owned::<ServiceAccount>(
        &ctx.client,
        namespace,
        owner,
        &airflow::group_roles_service_account(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<ConfigMap>(
        &ctx.client,
        namespace,
        owner,
        &airflow::group_roles_config_map(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<RoleBinding>(
        &ctx.client,
        namespace,
        owner,
        &airflow::group_roles_binding(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<CronJob>(
        &ctx.client,
        namespace,
        owner,
        &airflow::group_roles_cron_job(namespace, image),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): ServiceAccount, ConfigMap, RoleBinding and CronJob airflow-group-roles",
        ));
    }
    Some(status(NAME, true, "applied: airflow-group-roles"))
}

/// The two ConfigMaps the warehouse half of the access sync writes (`trino-warehouses`,
/// `trino-group-file`): created when they are absent, and **never** applied over an existing
/// one — a server-side apply with force would blank the file the sync wrote (`make
/// trino-warehouse-configmaps` in stardelt-platform has the same rule). `trino-warehouses`
/// starts with `access_sync::SEED_RESOURCE_GROUPS` (the admin group and the zero-concurrency
/// `no-warehouse`, #1615) because an empty `resource-groups.json` is not valid JSON and the
/// coordinator crash-loops on it; `trino-group-file` starts empty, which the group provider
/// reads as "no groups". Runs for **any** identity provider (`mode != none`): the access-sync
/// CronJob fills the two files in `platform` mode, while an `external` install keeps the seed
/// and the empty group file. `None` when no identity provider is configured: the identity
/// overlay is not applied then, so nothing reads these files.
pub async fn ensure_trino_config_maps(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "trino-configmaps";
    if spec.identity.mode == IdentityMode::None {
        return None;
    }
    let namespace = &spec.namespace;
    let config_maps: Api<ConfigMap> = Api::namespaced(ctx.client.clone(), namespace);
    let (mut created, mut kept) = (0, 0);
    for desired in [
        access_sync::warehouses_config_map(namespace),
        access_sync::group_file_config_map(namespace),
    ] {
        match config_maps.get_opt(&desired.name_any()).await {
            Err(e) => return Some(status(NAME, false, e.to_string())),
            Ok(Some(_)) => kept += 1,
            Ok(None) => {
                if let Err(e) =
                    apply::<ConfigMap>(&ctx.client, namespace, &desired, spec.dry_run).await
                {
                    return Some(status(NAME, false, e.to_string()));
                }
                created += 1;
            }
        }
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): the ConfigMaps trino-warehouses and trino-group-file when absent",
        ));
    }
    Some(status(
        NAME,
        true,
        format!("created {created} / kept {kept}"),
    ))
}

/// Secret that holds the PKCS12 keystore password of the coordinator certificate. Generated
/// once and kept: a re-issue with a different password needs a new Certificate as well
/// (stardelt-platform/scripts/trino-tls-secret.sh documents the rotation).
pub const TRINO_KEYSTORE_SECRET: &str = "trino-tls-keystore";
const TRINO_KEYSTORE: keycloak::IdentitySecret = keycloak::IdentitySecret {
    name: TRINO_KEYSTORE_SECRET,
    fixed: &[],
    generated: &["password"],
    fernet: &[],
};

/// The Trino trust anchor for any identity provider (`mode != none`): the platform's `make trino`
/// rule creates the same anchor whenever ConfigMap `stardelt-identity` exists. The keystore
/// password Secret comes first (cert-manager never issues a certificate whose keystore password
/// Secret is missing), then the two Issuers and the two Certificates of manifests/trino-tls.yaml.
pub async fn ensure_trino_tls(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "trino-tls";
    if spec.identity.mode == IdentityMode::None {
        return None;
    }
    let namespace = &spec.namespace;
    let secret = ensure_generated_secrets(ctx, spec, NAME, &[TRINO_KEYSTORE]).await;
    if !secret.ready && !spec.dry_run {
        return Some(secret);
    }
    for (resource, object) in [
        (
            cert_manager_issuer_resource(),
            trino_selfsigned_issuer(namespace),
        ),
        (
            cert_manager_certificate_resource(),
            trino_ca_certificate(namespace),
        ),
        (cert_manager_issuer_resource(), trino_ca_issuer(namespace)),
        (
            cert_manager_certificate_resource(),
            trino_coordinator_certificate(namespace),
        ),
    ] {
        if let Err(e) =
            apply_dynamic(&ctx.client, namespace, &resource, &object, spec.dry_run).await
        {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): the Trino TLS Issuers and Certificates",
        ));
    }
    Some(status(
        NAME,
        true,
        "applied: the Trino TLS Issuers and Certificates",
    ))
}

/// Secret that carries the coordinator ↔ worker shared secret (key `shared-secret`). Trino
/// refuses to start with an authenticator and no shared secret.
pub const TRINO_INTERNAL_SECRET: &str = "trino-internal-secret";
const TRINO_INTERNAL: keycloak::IdentitySecret = keycloak::IdentitySecret {
    name: TRINO_INTERNAL_SECRET,
    fixed: &[],
    generated: &["shared-secret"],
    fernet: &[],
};

/// The Trino service account for any identity provider (`mode != none`): Secret
/// `trino-password-db`, keys `password.db` (`superset:<bcrypt>` — the PASSWORD authenticator's
/// file), `password` (the plaintext, which Superset's datasource hook reads) and
/// `username=superset`. Created with the value it needs and never rewritten; a Secret created
/// before this step only gets the missing `password.db`.
pub async fn ensure_trino_auth_secrets(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "trino-auth-secrets";
    if spec.identity.mode == IdentityMode::None {
        return None;
    }
    let internal = ensure_generated_secrets(ctx, spec, NAME, &[TRINO_INTERNAL]).await;
    if !internal.ready && !spec.dry_run {
        return Some(internal);
    }
    let namespace = &spec.namespace;
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    let existing = match secrets.get_opt("trino-password-db").await {
        Err(e) => return Some(status(NAME, false, e.to_string())),
        Ok(existing) => existing,
    };
    let plaintext = existing
        .as_ref()
        .and_then(|s| s.string_data.as_ref())
        .and_then(|d| d.get("password").cloned());
    let has_db_file = existing
        .as_ref()
        .and_then(|s| s.data.as_ref())
        .is_some_and(|d| d.contains_key("password.db"))
        || existing
            .as_ref()
            .and_then(|s| s.string_data.as_ref())
            .is_some_and(|d| d.contains_key("password.db"));
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): the Trino auth Secrets",
        ));
    }
    if let Some(existing) = existing {
        if has_db_file {
            return Some(status(NAME, true, "kept (created 0)"));
        }
        // The plaintext may live under `password` (this operator's key) or, for a Secret the
        // platform made, under `superset-password`. A Secret with neither cannot be completed
        // without rotating the service account: say so instead of guessing.
        let password = plaintext.or_else(|| {
            existing
                .data
                .as_ref()
                .and_then(|d| d.get("superset-password"))
                .and_then(|v| String::from_utf8(v.0.clone()).ok())
        });
        let password = match password {
            Some(password) => password,
            None => {
                return Some(status(
                    NAME,
                    false,
                    "trino-password-db exists without a password key — delete it to regenerate",
                ));
            }
        };
        // Patch only the new key; the API server keeps the others.
        let params = PatchParams {
            dry_run: false,
            ..PatchParams::default()
        };
        if let Err(e) = secrets
            .patch(
                "trino-password-db",
                &params,
                &Patch::Merge(serde_json::json!({
                    "stringData": { "password.db": password_db_line(&password) }
                })),
            )
            .await
        {
            return Some(status(NAME, false, e.to_string()));
        }
        Some(status(NAME, true, "added password.db"))
    } else {
        let mut secret = match keycloak::identity_secret(
            &keycloak::IdentitySecret {
                name: "trino-password-db",
                fixed: &[("username", "superset")],
                generated: &["password"],
                fernet: &[],
            },
            namespace,
        ) {
            Ok(s) => s,
            Err(e) => return Some(status(NAME, false, e.to_string())),
        };
        let password = secret
            .data
            .as_ref()
            .and_then(|d| d.get("password"))
            .and_then(|v| String::from_utf8(v.0.clone()).ok())
            .unwrap_or_default();
        if secret.string_data.is_none() {
            secret.string_data = Some(std::collections::BTreeMap::new());
        }
        secret
            .string_data
            .as_mut()
            .unwrap()
            .insert("password.db".to_string(), password_db_line(&password));
        if let Err(e) = apply::<Secret>(&ctx.client, namespace, &secret, spec.dry_run).await {
            return Some(status(NAME, false, e.to_string()));
        }
        Some(status(NAME, true, "created 2 / kept 0"))
    }
}

/// `superset:<bcrypt>`, in the format the live platform Secret uses (`$2y$10$…`). The Rust
/// crate emits `$2b$`; `2b` and `2y` differ only in an old PHP bug for non-ASCII passwords, so
/// the prefix is rewritten and the hash stays valid (the platform's own `htpasswd -B` output is
/// `$2y$` and Trino accepts it — checked on the dev cluster 2026-11-04).
fn password_db_line(password: &str) -> String {
    let hash = bcrypt::hash(password, 10).expect("bcrypt hashing cannot fail for a short password");
    format!("superset:{}", hash.replacen("$2b$", "$2y$", 1))
}

/// The CronJob that turns `Catalog` objects into Lakekeeper warehouses and `SqlWarehouse`
/// objects into Trino resource groups (platform#305/#306/#312). Applied only when Secret
/// `sp-catalog-operator` exists: it is the job's Lakekeeper credential, and a tick without
/// it fails every two minutes. `None` without the platform identity.
pub async fn ensure_access_sync(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "access-sync";
    if spec.identity.mode != IdentityMode::Platform {
        return None;
    }
    let namespace = &spec.namespace;
    if !spec.dry_run {
        let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
        match secrets.get_opt(access_sync::CLIENT_SECRET).await {
            Ok(Some(_)) => {}
            Ok(None) => {
                return Some(status(
                    NAME,
                    false,
                    format!("waiting for Secret {}", access_sync::CLIENT_SECRET),
                ));
            }
            Err(e) => return Some(status(NAME, false, e.to_string())),
        }
    }
    if let Err(e) = apply_owned::<ServiceAccount>(
        &ctx.client,
        namespace,
        owner,
        &access_sync::service_account(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<ConfigMap>(
        &ctx.client,
        namespace,
        owner,
        &access_sync::script_config_map(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<Role>(
        &ctx.client,
        namespace,
        owner,
        &access_sync::role(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<RoleBinding>(
        &ctx.client,
        namespace,
        owner,
        &access_sync::binding(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    // The compute namespace must exist before a Role can be written into it: `ensure_spark`
    // creates it only for a Lakehouse with `compute.spark.enabled`, so a platform without Spark
    // would otherwise never get its CronJob (the apply below would answer 404).
    let compute = spark::compute_namespace(namespace);
    if compute.len() > 63 {
        return Some(status(
            NAME,
            false,
            format!("namespace {compute} is longer than 63 characters"),
        ));
    }
    if let Err(e) = apply_cluster(
        &ctx.client,
        &spark::compute_namespace_object(namespace),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<Role>(
        &ctx.client,
        &compute,
        owner,
        &access_sync::compute_role(&compute),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    // The twin binding lives in the compute namespace, but its subject is the
    // platform-namespace ServiceAccount (it is not copied): `binding(&compute)`
    // would stamp the compute namespace into the subject too, so re-point it.
    let mut compute_binding = access_sync::binding(&compute);
    if let Some(subjects) = compute_binding.subjects.as_mut() {
        for subject in subjects.iter_mut() {
            subject.namespace = Some(namespace.clone());
        }
    }
    if let Err(e) =
        apply_owned::<RoleBinding>(&ctx.client, &compute, owner, &compute_binding, spec.dry_run)
            .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_owned::<CronJob>(
        &ctx.client,
        namespace,
        owner,
        &access_sync::cron_job(namespace, &spec.identity.admin_group),
        spec.dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): ServiceAccount, ConfigMap, Role, RoleBinding and CronJob access-sync",
        ));
    }
    Some(status(NAME, true, "applied: access-sync"))
}

/// The build of Nova the operator installs: the one `stardelt-platform` pins in
/// `manifests/nova-deployment.yaml`, by digest, so a reconcile never changes it by itself
/// (decision D-op-5 of `design/operator-parity.md`: a constant per operator release).
/// `stardelt-platform`'s `scripts/check-operator-pins.sh` compares this constant with its pin
/// (stardelt-platform#759).
pub const NOVA_IMAGE: &str = "ghcr.io/stardelt/nova:dev@sha256:114abe92029379449ddaf9d6333c9b4b23b95cb1a32f3418910922be4ecc4da1";

/// Environment variable that overrides the embedded Nova image at runtime.
pub const NOVA_IMAGE_OVERRIDE_ENV: &str = "STARDELT_OVERRIDE_NOVA_IMAGE";

/// Repository every Nova image override must belong to.
pub const NOVA_IMAGE_REPOSITORY: &str = "ghcr.io/stardelt/nova";

/// Returns the candidate override when it is pinned by an explicit `@sha256:<64 lowercase hex>`
/// digest and belongs to `expected_repository`. An unset or empty value returns `None` quietly;
/// any other rejected value logs a warning, so the caller keeps the embedded image.
pub fn accepted_override(
    env_var: &str,
    candidate: Option<&str>,
    expected_repository: &str,
) -> Option<String> {
    let candidate = candidate.map(str::trim).filter(|value| !value.is_empty())?;
    if digest_pinned(candidate) && belongs_to_repository(candidate, expected_repository) {
        Some(candidate.to_string())
    } else {
        tracing::warn!(
            env = env_var,
            expected_repository,
            "ignoring image override that is not a digest-pinned image of the expected repository; keeping embedded image"
        );
        None
    }
}

/// Resolves a runtime image override against the embedded release image.
///
/// The dev lab can point the operator at a freshly built image through a
/// `STARDELT_OVERRIDE_*` environment variable. An unset or empty value keeps
/// the embedded default. A non-empty value is accepted only when it is pinned
/// by an explicit `@sha256:<64 lowercase hex>` digest and belongs to
/// `expected_repository`; anything else (such as `:latest` or a foreign
/// registry) is ignored with a warning, so a release cannot silently run a
/// floating or foreign tag.
pub fn image_with_override(
    env_var: &str,
    candidate: Option<&str>,
    embedded: &str,
    expected_repository: &str,
) -> String {
    accepted_override(env_var, candidate, expected_repository)
        .unwrap_or_else(|| embedded.to_string())
}

/// [`image_with_override`] with an injected environment lookup, so tests can exercise the
/// wiring without mutating the process environment.
pub fn image_override_with<F>(
    env_var: &str,
    embedded: &str,
    expected_repository: &str,
    lookup: F,
) -> String
where
    F: Fn(&str) -> Option<String>,
{
    image_with_override(
        env_var,
        lookup(env_var).as_deref(),
        embedded,
        expected_repository,
    )
}

/// [`image_with_override`] reading `env_var` from the process environment.
pub fn image_override(env_var: &str, embedded: &str, expected_repository: &str) -> String {
    image_override_with(env_var, embedded, expected_repository, |name| {
        std::env::var(name).ok()
    })
}

/// True when `image` is a reference pinned by an explicit `@sha256:` digest.
pub fn digest_pinned(image: &str) -> bool {
    let Some((repository, digest)) = image.rsplit_once("@sha256:") else {
        return false;
    };
    !repository.is_empty()
        && !repository.contains('@')
        && !repository.chars().any(char::is_whitespace)
        && digest.len() == 64
        && digest
            .bytes()
            .all(|byte| matches!(byte, b'0'..=b'9' | b'a'..=b'f'))
}

fn belongs_to_repository(image: &str, expected_repository: &str) -> bool {
    let Some((name, _)) = image.rsplit_once("@sha256:") else {
        return false;
    };
    match name.strip_prefix(expected_repository) {
        Some("") => true,
        Some(rest) => rest.strip_prefix(':').is_some_and(valid_tag),
        None => false,
    }
}

/// A container tag as the OCI image reference grammar allows it: up to 128 characters
/// starting with a letter, digit or underscore, then letters, digits, `_`, `.` and `-`.
fn valid_tag(tag: &str) -> bool {
    let mut chars = tag.chars();
    match chars.next() {
        Some(first) if first.is_ascii_alphanumeric() || first == '_' => {}
        _ => return false,
    }
    tag.len() <= 128 && chars.all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '-'))
}

/// Secrets the Nova Deployment reads and cannot start without: the state store's URL
/// (created by CloudNative-PG), the object-store keys (created with the Lakehouse) and the
/// session key ([`ensure_nova_session`]). The workload waits for them instead of applying.
pub const NOVA_SECRETS: [&str; 3] = ["nova-pg-app", S3_SECRET, nova::SESSION_SECRET];

/// Nova: the ServiceAccount, the six Roles with their bindings, the token reviewer's
/// ClusterRole with its binding, the Service, the `nova-ingress` NetworkPolicy and the
/// Deployment. `None` without the `lakehouse`
/// pillar. Nothing is applied until every Secret in
/// [`NOVA_SECRETS`] exists; the identity contract, the OIDC client and the Trino CA are optional
/// for Nova, so the workload does not wait for them.
pub async fn ensure_nova(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    ensure_nova_with_lookup(ctx, spec, owner, |name| std::env::var(name).ok()).await
}

/// [`ensure_nova`] with an injected environment lookup, so tests can prove a
/// digest-pinned override reaches the Deployment without mutating the process environment.
pub(crate) async fn ensure_nova_with_lookup<F>(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
    lookup: F,
) -> Option<ComponentStatus>
where
    F: Fn(&str) -> Option<String>,
{
    let image = nova::image_with(lookup);
    ensure_nova_with_image(ctx, spec, owner, &image).await
}

async fn ensure_nova_with_image(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
    image: &str,
) -> Option<ComponentStatus> {
    const NAME: &str = "nova";
    if !spec.pillars.lakehouse {
        return None;
    }
    let namespace = &spec.namespace;
    let secrets: Api<Secret> = Api::namespaced(ctx.client.clone(), namespace);
    let mut missing = Vec::new();
    // With the `pipelines` pillar Nova also reads the service user's password (airflow::SECRETS).
    let mut required = NOVA_SECRETS.to_vec();
    if spec.pillars.pipelines {
        required.push(airflow::NOVA_API_SECRET);
    }
    for name in required {
        match secrets.get_opt(name).await {
            Ok(Some(_)) => {}
            Ok(None) => missing.push(name),
            Err(e) => return Some(status(NAME, false, e.to_string())),
        }
    }
    if !missing.is_empty() {
        return Some(status(
            NAME,
            false,
            format!("waiting for secrets: {}", missing.join(", ")),
        ));
    }
    let dry_run = spec.dry_run;
    let client = &ctx.client;
    if let Err(e) = apply_owned::<ServiceAccount>(
        client,
        namespace,
        owner,
        &nova::service_account(namespace),
        dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    for role in nova::roles(namespace) {
        if let Err(e) = apply_owned::<Role>(client, namespace, owner, &role, dry_run).await {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    for binding in nova::role_bindings(namespace) {
        if let Err(e) =
            apply_owned::<RoleBinding>(client, namespace, owner, &binding, dry_run).await
        {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    if let Err(e) = apply_cluster(client, &nova::token_reviewer(namespace), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_cluster(client, &nova::token_reviewer_binding(namespace), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_cluster(client, &nova::pod_label_policy(), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_cluster(client, &nova::pod_label_binding(namespace), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) = apply_cluster(client, &nova::replica_set_label_policy(), dry_run).await {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) =
        apply_cluster(client, &nova::replica_set_label_binding(namespace), dry_run).await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    if let Err(e) =
        apply_owned::<Service>(client, namespace, owner, &nova::service(namespace), dry_run).await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    // Nova's ingress policy (stardelt/stardelt#3720): applied before the Deployment so the
    // owner reference is attached; it selects pods by label, so it is inert until the
    // Deployment exists.
    if let Err(e) = apply_owned::<NetworkPolicy>(
        client,
        namespace,
        owner,
        &network_policy::nova_ingress(namespace, spec.ingress.effective_controller_namespace()),
        dry_run,
    )
    .await
    {
        return Some(status(NAME, false, e.to_string()));
    }
    let models = model_keys(client, namespace).await;
    let volume_keys = volume_keys(client, namespace).await;
    let deployment = nova::deployment(
        namespace,
        image,
        spec.base_domain.as_deref(),
        spec.pillars.pipelines,
        &spec.mcp,
        &models,
        &volume_keys,
        spec.default_theme,
    );
    let applied =
        match apply_owned::<Deployment>(client, namespace, owner, &deployment, dry_run).await {
            Ok(applied) => applied,
            Err(e) => return Some(status(NAME, false, e.to_string())),
        };
    if dry_run {
        return Some(status(
            NAME,
            false,
            format!("planned (dry-run): Deployment {}", nova::NAME),
        ));
    }
    if applied
        .status
        .as_ref()
        .and_then(|s| s.available_replicas)
        .unwrap_or(0)
        >= 1
    {
        Some(status(NAME, true, "running"))
    } else {
        Some(status(
            NAME,
            false,
            "waiting for the Deployment to become ready",
        ))
    }
}

/// The model endpoints of the namespace that carry a key, as projected key files. Best
/// effort: a list that fails (the CRD absent, no RBAC) leaves Nova without keys instead of
/// keeping it from starting; the probe then reports the endpoint unreachable.
async fn model_keys(client: &kube::Client, namespace: &str) -> Vec<nova::ModelKey> {
    let api: Api<ModelEndpoint> = Api::namespaced(client.clone(), namespace);
    match api.list(&ListParams::default()).await {
        Ok(list) => model_keys_from(&list.items),
        Err(e) => {
            tracing::warn!(error = %e, "model endpoint list failed; Nova starts without model keys");
            Vec::new()
        }
    }
}

/// The endpoints that name a `keyRef`; a keyless endpoint has no key file.
fn model_keys_from(endpoints: &[ModelEndpoint]) -> Vec<nova::ModelKey> {
    endpoints
        .iter()
        .filter_map(|endpoint| {
            let key = endpoint.spec.key_ref.as_ref()?;
            Some(nova::ModelKey {
                endpoint: endpoint.metadata.name.clone()?,
                connection: key.name.clone(),
                key: key.key.clone(),
            })
        })
        .collect()
}

/// The `s3` connections an external volume uses, as projected credential files for Nova. Best
/// effort like [`model_keys`]: a list that fails leaves Nova without those credentials instead
/// of keeping it from starting.
async fn volume_keys(client: &kube::Client, namespace: &str) -> Vec<nova::VolumeKey> {
    let params = ListParams::default();
    let volumes = match Api::<Volume>::namespaced(client.clone(), namespace)
        .list(&params)
        .await
    {
        Ok(list) => list.items,
        Err(e) => {
            tracing::warn!(error = %e, "volume list failed; Nova starts without volume keys");
            return Vec::new();
        }
    };
    let catalogs = match Api::<Catalog>::namespaced(client.clone(), namespace)
        .list(&params)
        .await
    {
        Ok(list) => list.items,
        Err(e) => {
            tracing::warn!(error = %e, "catalog list failed; Nova starts without volume keys");
            return Vec::new();
        }
    };
    let connections = match Api::<Connection>::namespaced(client.clone(), namespace)
        .list(&params)
        .await
    {
        Ok(list) => list.items,
        Err(e) => {
            tracing::warn!(error = %e, "connection list failed; Nova starts without volume keys");
            return Vec::new();
        }
    };
    volume_keys_from(&volumes, &catalogs, &connections)
}

/// The external volumes whose catalog exists and whose `s3` connection is valid and usable by
/// the catalog's owner group, deduplicated and sorted by connection name.
fn volume_keys_from(
    volumes: &[Volume],
    catalogs: &[Catalog],
    connections: &[Connection],
) -> Vec<nova::VolumeKey> {
    let mut names = std::collections::BTreeSet::new();
    for volume in volumes {
        let Some(external) = volume.spec.storage.external.as_ref() else {
            continue;
        };
        let Some(catalog) = catalogs
            .iter()
            .find(|catalog| catalog.metadata.name.as_deref() == Some(&volume.spec.catalog))
        else {
            continue;
        };
        let Some(connection) = connections
            .iter()
            .find(|connection| connection.metadata.name.as_deref() == Some(&external.connection))
        else {
            continue;
        };
        if connection.spec.type_ != ConnectionType::S3
            || !connection.spec.usable_by_group(&catalog.spec.owner)
            || s3_settings_ok(&connection.spec.config).is_err()
        {
            continue;
        }
        names.insert(external.connection.clone());
    }
    names
        .into_iter()
        .map(|connection| nova::VolumeKey { connection })
        .collect()
}

/// The Ingress objects of the applications (`spec.ingress`): Nova on the base domain, and with
/// `identity.mode: platform` the identity provider on `id.<base domain>`. `None` unless
/// `spec.ingress.enabled`. Nova's Ingress is left out without the `lakehouse` pillar, because
/// Nova is not installed then. An Ingress has no readiness of its own: it is reported ready once
/// it is applied.
pub async fn ensure_ingress(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "ingress";
    if !spec.ingress.enabled {
        return None;
    }
    if spec.ingress.mode == IngressMode::Gateway {
        return ensure_http_routes(ctx, spec, owner).await;
    }
    let mut objects = Vec::new();
    if spec.pillars.lakehouse {
        objects.extend(ingress::nova(spec));
        objects.extend(ingress::trino(spec));
    }
    objects.extend(ingress::keycloak(spec));
    if spec.pillars.pipelines {
        objects.extend(ingress::airflow(spec));
    }
    if spec.pillars.notebooks {
        objects.extend(ingress::jupyterhub(spec));
    }
    if spec.pillars.dashboards {
        objects.extend(ingress::superset(spec));
    }
    if objects.is_empty() {
        return Some(status(
            NAME,
            false,
            "nothing to publish: ingress needs baseDomain and an application that has a host",
        ));
    }
    let namespace = &spec.namespace;
    let mut names = Vec::new();
    for object in &objects {
        if let Err(e) =
            apply_owned::<Ingress>(&ctx.client, namespace, owner, object, spec.dry_run).await
        {
            return Some(status(NAME, false, e.to_string()));
        }
        names.push(object.name_any());
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            format!("planned (dry-run): Ingress {}", names.join(", ")),
        ));
    }
    let routes = Api::<DynamicObject>::namespaced_with(
        ctx.client.clone(),
        namespace,
        &http_route::resource(),
    );
    let mut removed_routes = Vec::new();
    for name in &names {
        let name = name.clone();
        match routes.get_opt(&name).await {
            Ok(Some(existing)) => {
                let ours = existing
                    .metadata
                    .owner_references
                    .as_ref()
                    .map(|owners| owners.iter().any(|candidate| candidate.uid == owner.uid))
                    .unwrap_or(false);
                if !ours {
                    continue;
                }
                match routes
                    .delete(&name, &kube::api::DeleteParams::default())
                    .await
                {
                    Ok(_) => removed_routes.push(name),
                    Err(e) if is_not_found(&e) => {}
                    Err(e) => return Some(status(NAME, false, e.to_string())),
                }
            }
            Ok(None) => {}
            Err(e) => return Some(status(NAME, false, e.to_string())),
        }
    }
    if removed_routes.is_empty() {
        return Some(status(NAME, true, format!("applied: {}", names.join(", "))));
    }
    Some(status(
        NAME,
        true,
        format!(
            "applied: {}; removed HTTPRoute {}",
            names.join(", "),
            removed_routes.join(", ")
        ),
    ))
}

/// The `Ingress` objects `mode: ingress` would render for this spec, by name. The route names
/// are the same, so `mode: gateway` supersedes exactly these.
fn superseded_ingresses(spec: &PlatformInstanceSpec) -> Vec<Ingress> {
    let mut objects = Vec::new();
    if spec.pillars.lakehouse {
        objects.extend(ingress::nova(spec));
        objects.extend(ingress::trino(spec));
    }
    objects.extend(ingress::keycloak(spec));
    if spec.pillars.pipelines {
        objects.extend(ingress::airflow(spec));
    }
    if spec.pillars.notebooks {
        objects.extend(ingress::jupyterhub(spec));
    }
    if spec.pillars.dashboards {
        objects.extend(ingress::superset(spec));
    }
    objects
}

/// `true` for the API server's `404`: the object is already gone, which is the desired state.
fn is_not_found(err: &kube::Error) -> bool {
    matches!(err, kube::Error::Api(answer) if answer.code == 404)
}

/// Delete the platform-namespace leftovers of the pre-slice-7 per-group Spark cluster driver:
/// `spark-cluster-driver-<group>` ServiceAccounts and RoleBindings, 404-ignored like the rest
/// of the slice-7 cleanup. The name prefix is the scope, not a label: the gate FAILs on any
/// such identity even when an older install (or an administrator) created it without
/// `app.kubernetes.io/part-of: stardelt`, so an unlabeled leftover must be deleted too or the
/// upgrade can never pass (#3502 re-review Low). The shared `spark-cluster-driver` (no
/// suffix) is deleted by exact name elsewhere, so the prefix never matches it. Pre-slice-7
/// `spark_cluster.rs` applied these per cluster and nothing owns them, so with zero
/// SparkClusters no reconcile prunes them and the tightened `verify-spark-namespace.sh` gate
/// could never pass on that upgrade (#3502 re-review Medium).
async fn delete_group_driver_leftovers<K>(api: &Api<K>, prefix: &str) -> Result<(), kube::Error>
where
    K: kube::Resource<Scope = k8s_openapi::NamespaceResourceScope, DynamicType = ()>
        + Clone
        + serde::de::DeserializeOwned
        + std::fmt::Debug,
{
    for object in api.list(&ListParams::default()).await?.items {
        let name = object.name_any();
        if !name.starts_with(prefix) {
            continue;
        }
        match api.delete(&name, &DeleteParams::default()).await {
            Ok(_) => {}
            Err(e) if is_not_found(&e) => {}
            Err(e) => return Err(e),
        }
    }
    Ok(())
}

/// The `mode: gateway` arm of [`ensure_ingress`]: one `HTTPRoute` per published application,
/// attached to the Gateway in `spec.ingress.gateway`. No `Ingress` is rendered in this mode, and
/// `className`, `allowedCidrs` and `tls` are ignored — the Gateway's listeners own TLS and source
/// filtering. The switch works both ways: in `mode: gateway` the Ingresses `mode: ingress` would
/// render are removed once every `HTTPRoute` reports `Accepted`, and in `mode: ingress` the
/// `HTTPRoute`s a previous `mode: gateway` instance owns are removed once the Ingresses are
/// applied, so a switch does not leave both paths published.
async fn ensure_http_routes(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "ingress";
    if spec.ingress.gateway.is_none() {
        return Some(status(
            NAME,
            false,
            "spec.ingress.gateway is required when spec.ingress.mode is gateway",
        ));
    }
    let objects = http_route::all(spec);
    if objects.is_empty() {
        return Some(status(
            NAME,
            false,
            "nothing to publish: ingress needs baseDomain and an application that has a host",
        ));
    }
    let resource = http_route::resource();
    let namespace = &spec.namespace;
    let mut names = Vec::new();
    for mut object in objects {
        http_route::own(&mut object, owner);
        let name = object.name_any();
        if let Err(e) =
            apply_dynamic(&ctx.client, namespace, &resource, &object, spec.dry_run).await
        {
            return Some(status(NAME, false, e.to_string()));
        }
        names.push(name);
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            format!("planned (dry-run): HTTPRoute {}", names.join(", ")),
        ));
    }
    let routes = Api::<DynamicObject>::namespaced_with(ctx.client.clone(), namespace, &resource);
    let mut unaccepted = Vec::new();
    for name in &names {
        match routes.get_opt(name).await {
            Ok(Some(route)) => {
                let accepted = route
                    .data
                    .get("status")
                    .and_then(|status| status.get("parents"))
                    .and_then(|parents| parents.as_array())
                    .map(|parents| {
                        parents.iter().any(|parent| {
                            parent
                                .get("conditions")
                                .and_then(|conditions| conditions.as_array())
                                .map(|conditions| {
                                    conditions.iter().any(|condition| {
                                        condition.get("type").and_then(|t| t.as_str())
                                            == Some("Accepted")
                                            && condition.get("status").and_then(|s| s.as_str())
                                                == Some("True")
                                    })
                                })
                                .unwrap_or(false)
                        })
                    })
                    .unwrap_or(false);
                if !accepted {
                    unaccepted.push(name.clone());
                }
            }
            Ok(None) => unaccepted.push(name.clone()),
            Err(e) => return Some(status(NAME, false, e.to_string())),
        }
    }
    if !unaccepted.is_empty() {
        return Some(status(
            NAME,
            true,
            format!(
                "applied: HTTPRoute {}; keeping the old Ingress {} until the Gateway accepts every route \
                 (not accepted: {})",
                names.join(", "),
                names.join(", "),
                unaccepted.join(", ")
            ),
        ));
    }

    let ingresses = Api::<Ingress>::namespaced(ctx.client.clone(), namespace);
    let mut removed = Vec::new();
    for object in superseded_ingresses(spec) {
        let name = object.name_any();
        match ingresses.get_opt(&name).await {
            Ok(Some(existing)) => {
                // Only the object this instance owns: an Ingress of somebody else with the same
                // name is not ours to delete, and it is named in the status below.
                let ours = existing
                    .metadata
                    .owner_references
                    .as_ref()
                    .map(|owners| owners.iter().any(|candidate| candidate.uid == owner.uid))
                    .unwrap_or(false);
                if !ours {
                    continue;
                }
                match ingresses
                    .delete(&name, &kube::api::DeleteParams::default())
                    .await
                {
                    Ok(_) => removed.push(name),
                    Err(e) if is_not_found(&e) => {}
                    Err(e) => return Some(status(NAME, false, e.to_string())),
                }
            }
            Ok(None) => {}
            Err(e) => return Some(status(NAME, false, e.to_string())),
        }
    }
    if removed.is_empty() {
        return Some(status(
            NAME,
            true,
            format!("applied: HTTPRoute {}", names.join(", ")),
        ));
    }
    Some(status(
        NAME,
        true,
        format!(
            "applied: HTTPRoute {}; removed Ingress {}",
            names.join(", "),
            removed.join(", ")
        ),
    ))
}

/// Publish the identity contract (ConfigMap `stardelt-identity`, decision D20) in the platform
/// namespace. `None` when sign-in is off: nothing is planned, nothing is applied, and an
/// existing ConfigMap written by the chart or the scripts is left alone.
pub async fn ensure_identity(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
    owner: &OwnerReference,
) -> Option<ComponentStatus> {
    const NAME: &str = "identity";
    if spec.identity.mode == IdentityMode::None {
        return None;
    }
    let config_map = match identity::config_map(spec, &spec.namespace) {
        Ok(Some(config_map)) => config_map,
        Ok(None) => return None,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    if spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }
    Some(
        match apply_owned::<ConfigMap>(&ctx.client, &spec.namespace, owner, &config_map, false)
            .await
        {
            Ok(_) => status(
                NAME,
                true,
                format!("published ConfigMap {}", identity::CONFIGMAP_NAME),
            ),
            Err(e) => status(NAME, false, e.to_string()),
        },
    )
}

/// The platform clients the catalog needs. In platform mode one principal is the operator's own
/// credential for Lakekeeper's management API (`project_admin`, decision on operator#194); its
/// Secret is what the bootstrap Job and later the access-sync loop read. The second is Trino's
/// (`data_admin`). None without an IdP.
pub async fn ensure_catalog_principals(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "catalog-principals";
    if spec.identity.mode != IdentityMode::Platform {
        return None;
    }
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): ServicePrincipals catalog-operator, catalog-trino",
        ));
    }
    let mut applied = Vec::new();
    for principal in catalog_principals(&spec.namespace) {
        let name = principal.metadata.name.clone().unwrap_or_default();
        match apply::<ServicePrincipal>(&ctx.client, &spec.namespace, &principal, false).await {
            Ok(_) => applied.push(name),
            Err(e) => return Some(status(NAME, false, format!("{name}: {e}"))),
        }
    }
    Some(status(
        NAME,
        true,
        format!("ServicePrincipals {}", applied.join(", ")),
    ))
}

/// The platform's catalog clients. One credential per consumer, the platform's split
/// (`stardelt-platform/scripts/catalog-authz-bootstrap.sh:204-206`): the operator writes
/// `project_admin`, Trino gets `data_admin`.
pub fn catalog_principals(namespace: &str) -> Vec<ServicePrincipal> {
    ["catalog-operator", "catalog-trino"]
        .into_iter()
        .map(|name| catalog_principal(name, namespace))
        .collect()
}

/// The ServicePrincipal of the catalog's own client. The owner group is the platform admins, so
/// the platform — not one team — owns the credential. Audiences: the catalog, and for
/// `catalog-trino` alone the trusted-engine audience `lakekeeper-trino`.
pub fn catalog_principal(name: &str, namespace: &str) -> ServicePrincipal {
    ServicePrincipal {
        metadata: ObjectMeta {
            name: Some(name.into()),
            namespace: Some(namespace.into()),
            labels: Some(BTreeMap::from([(
                "app.kubernetes.io/part-of".to_string(),
                "stardelt".to_string(),
            )])),
            ..ObjectMeta::default()
        },
        spec: crate::crd::ServicePrincipalSpec {
            owner_group: "stardelt-admins".into(),
            purpose: PrincipalPurpose::Catalog,
            // Only the Trino catalog client carries the trusted-engine audience (#486, twin of
            // `platform/Makefile:987-995`): Lakekeeper lets exactly that audience write
            // `trino.run-as-owner`, so no other catalog client and no person may hold it.
            audiences: if name == "catalog-trino" {
                vec![
                    PrincipalAudience::Lakekeeper,
                    PrincipalAudience::LakekeeperTrino,
                ]
            } else {
                vec![PrincipalAudience::Lakekeeper]
            },
            existing_secret_ref: None,
        },
        status: None,
    }
}

/// The secrets contract (decision D23): ConfigMap `stardelt-secrets` tells a namespace's
/// `Connection` objects which store to sync from. Published for every mode, `none` included, so
/// the value is never stale.
pub async fn ensure_secrets_mode(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    let mode = secrets::mode_label(spec.secrets.mode);
    Some(
        match apply::<ConfigMap>(
            &ctx.client,
            &spec.namespace,
            &secrets::mode_config_map(spec, &spec.namespace),
            spec.dry_run,
        )
        .await
        {
            Ok(_) if spec.dry_run => status(
                "secrets-mode",
                false,
                format!("planned (dry-run): stardelt-secrets (mode {mode})"),
            ),
            Ok(_) => status(
                "secrets-mode",
                true,
                format!("published ConfigMap stardelt-secrets (mode {mode})"),
            ),
            Err(e) => status("secrets-mode", false, e.to_string()),
        },
    )
}

/// The enterprise's store (decision D23, `secrets.mode: external`): one ClusterSecretStore.
/// It needs the External Secrets CRDs, so on a first reconcile it reports the 404 and the next
/// one succeeds — that is the documented order, not an error to retry inside the step.
pub async fn ensure_external_store(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "secret-store";
    if secrets::cluster_store_is_left_over(spec) {
        return remove_leftover_cluster_store(ctx, spec).await;
    }
    let store = match secrets::external_store(spec) {
        Ok(None) => return None,
        Err(e) => return Some(status(NAME, false, e.to_string())),
        Ok(Some(s)) => s,
    };
    if spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }
    let dynamic: kube::core::DynamicObject = match serde_json::from_value(store) {
        Ok(d) => d,
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    match apply_dynamic_cluster(
        &ctx.client,
        &secrets::cluster_secret_store_resource(),
        &dynamic,
        false,
    )
    .await
    {
        Err(kube::Error::Api(e)) if e.code == 404 => Some(status(
            NAME,
            false,
            "External Secrets Operator is not installed (make external-secrets)",
        )),
        Err(e) => Some(status(NAME, false, e.to_string())),
        Ok(_) => Some(status(
            NAME,
            true,
            "published ClusterSecretStore enterprise",
        )),
    }
}

/// Deletes `ClusterSecretStore enterprise` when `spec.secrets.groups` replaces it. Only a store
/// this operator published is deleted; a store with other labels is reported, never touched.
async fn remove_leftover_cluster_store(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "secret-store";
    if spec.dry_run {
        return Some(status(
            NAME,
            false,
            "planned (dry-run): remove ClusterSecretStore enterprise",
        ));
    }
    let api = Api::<DynamicObject>::all_with(
        ctx.client.clone(),
        &secrets::cluster_secret_store_resource(),
    );
    let existing = match api.get_opt(secrets::ENTERPRISE_STORE).await {
        Ok(Some(object)) => object,
        Ok(None) => {
            return Some(status(
                NAME,
                true,
                "no cluster-scoped store to remove (one store per owner group)",
            ));
        }
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    let labels = existing.labels();
    let ours = labels.get("stardelt.io/component").map(String::as_str) == Some("secret-store")
        && labels
            .get("app.kubernetes.io/managed-by")
            .map(String::as_str)
            == Some("stardelt-operator");
    if !ours {
        return Some(status(
            NAME,
            false,
            "ClusterSecretStore enterprise exists and is not managed by stardelt-operator; remove it by hand to keep the per-group boundary",
        ));
    }
    match api
        .delete(
            secrets::ENTERPRISE_STORE,
            &kube::api::DeleteParams::default(),
        )
        .await
    {
        Ok(_) => Some(status(
            NAME,
            true,
            "removed the leftover ClusterSecretStore enterprise (one store per owner group)",
        )),
        Err(kube::Error::Api(e)) if e.code == 404 => Some(status(
            NAME,
            true,
            "no cluster-scoped store to remove (one store per owner group)",
        )),
        Err(e) => Some(status(NAME, false, e.to_string())),
    }
}

/// One namespaced `SecretStore` + `eso-<group>` ServiceAccount per owner group in
/// `secrets.mode: external` (#65). The provider block is the administrator's; the
/// ServiceAccount is the identity they bind to the group in their cloud.
pub async fn ensure_external_group_stores(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "secret-group-stores";
    if spec.secrets.mode != SecretsMode::External || spec.secrets.groups.is_empty() {
        return None;
    }
    let Some(external) = spec.secrets.external.as_ref() else {
        return Some(status(
            NAME,
            false,
            "secrets.mode external needs secrets.external.provider",
        ));
    };
    if spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }
    let mut seen = std::collections::BTreeSet::new();
    for group in &spec.secrets.groups {
        if !seen.insert(group.as_str()) {
            continue;
        }
        let sa = match serde_json::from_value::<DynamicObject>(secrets::group_service_account(
            &spec.namespace,
            group,
            "secret-store",
        )) {
            Ok(object) => object,
            Err(e) => return Some(status(NAME, false, e.to_string())),
        };
        let sa_resource = ApiResource::from_gvk_with_plural(
            &kube::core::GroupVersionKind::gvk("", "v1", "ServiceAccount"),
            "serviceaccounts",
        );
        if let Err(e) = apply_dynamic(&ctx.client, &spec.namespace, &sa_resource, &sa, false).await
        {
            return Some(status(NAME, false, e.to_string()));
        }
        let store = match secrets::external_group_store(&spec.namespace, group, &external.provider)
        {
            Ok(store) => store,
            Err(e) => return Some(status(NAME, false, e)),
        };
        let store = match serde_json::from_value::<DynamicObject>(store) {
            Ok(object) => object,
            Err(e) => return Some(status(NAME, false, e.to_string())),
        };
        if let Err(e) = apply_dynamic(
            &ctx.client,
            &spec.namespace,
            &secrets::secret_store_resource(),
            &store,
            false,
        )
        .await
        {
            return Some(status(NAME, false, e.to_string()));
        }
    }
    Some(status(
        NAME,
        true,
        format!("ready: {} external group store(s)", seen.len()),
    ))
}

/// One request to the store through the API server's service proxy. The token is a header and
/// never a log line; the caller decides what to do with the answer.
async fn store_request(
    ctx: &Context,
    namespace: &str,
    method: http::Method,
    path: &str,
    token: &str,
    body: Option<serde_json::Value>,
) -> Result<String, String> {
    let uri = secrets::store_proxy_path(namespace, path);
    let mut builder = http::Request::builder()
        .method(method)
        .uri(uri)
        .header("X-Vault-Token", token);
    let request = if let Some(body) = body {
        builder = builder.header(http::header::CONTENT_TYPE, "application/json");
        builder
            .body(body.to_string().into_bytes())
            .map_err(|e| e.to_string())?
    } else {
        builder.body(Vec::new()).map_err(|e| e.to_string())?
    };
    ctx.client
        .request_text(request)
        .await
        .map_err(|e| e.to_string())
}

/// One secret store per owner group in `secrets.mode: platform` (SC4b, decision D27): the policy
/// and the auth role in the store, then the ServiceAccount and the `SecretStore` in the namespace.
/// Idempotent: writing a policy or a role twice sets the same value.
pub async fn ensure_group_stores(
    ctx: &Context,
    spec: &PlatformInstanceSpec,
) -> Option<ComponentStatus> {
    const NAME: &str = "group-stores";
    if spec.secrets.mode != SecretsMode::Platform || spec.secrets.groups.is_empty() {
        return None;
    }
    if spec.dry_run {
        return Some(status(NAME, false, "planned (dry-run)"));
    }

    let secrets_api: Api<Secret> = Api::namespaced(ctx.client.clone(), &spec.namespace);
    let init_secret = match secrets_api.get_opt(secrets::INIT_SECRET).await {
        Ok(Some(secret)) => secret,
        Ok(None) => {
            return Some(status(
                NAME,
                false,
                "waiting for Secret openbao-init (the store is not initialised yet)",
            ));
        }
        Err(e) => return Some(status(NAME, false, e.to_string())),
    };
    let token = match init_secret
        .data
        .as_ref()
        .and_then(|data| data.get("root-token"))
        .and_then(|value| String::from_utf8(value.0.clone()).ok())
    {
        Some(token) if !token.is_empty() => token,
        _ => {
            return Some(status(NAME, false, "Secret openbao-init has no root-token"));
        }
    };

    // Enable the Kubernetes auth method once: absent in the sandbox until the operator does it.
    let auth = match store_request(
        ctx,
        &spec.namespace,
        http::Method::GET,
        "/v1/sys/auth",
        &token,
        None,
    )
    .await
    {
        Ok(body) => body,
        Err(e) => {
            return Some(status(
                NAME,
                false,
                format!("auth method check failed: {e}"),
            ));
        }
    };
    let kubernetes_enabled = serde_json::from_str::<serde_json::Value>(&auth)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .is_some_and(|map| map.contains_key("kubernetes/"));
    if !kubernetes_enabled {
        if let Err(e) = store_request(
            ctx,
            &spec.namespace,
            http::Method::POST,
            "/v1/sys/auth/kubernetes",
            &token,
            Some(serde_json::json!({"type": "kubernetes"})),
        )
        .await
        {
            return Some(status(
                NAME,
                false,
                format!("enabling the Kubernetes auth method failed: {e}"),
            ));
        }
        if let Err(e) = store_request(
            ctx,
            &spec.namespace,
            http::Method::POST,
            "/v1/auth/kubernetes/config",
            &token,
            Some(serde_json::json!({"kubernetes_host": "https://kubernetes.default.svc"})),
        )
        .await
        {
            return Some(status(
                NAME,
                false,
                format!("configuring the Kubernetes auth method failed: {e}"),
            ));
        }
    }

    let mut seen = std::collections::BTreeSet::new();
    for group in &spec.secrets.groups {
        if !seen.insert(group.as_str()) {
            continue;
        }
        let role = secrets::group_role_name(&spec.namespace, group);
        if let Err(e) = store_request(
            ctx,
            &spec.namespace,
            http::Method::PUT,
            &format!("/v1/sys/policies/acl/{role}"),
            &token,
            Some(serde_json::json!({"policy": secrets::group_policy(group)})),
        )
        .await
        {
            return Some(status(
                NAME,
                false,
                format!("writing policy {role} failed: {e}"),
            ));
        }
        if let Err(e) = store_request(
            ctx,
            &spec.namespace,
            http::Method::POST,
            &format!("/v1/auth/kubernetes/role/{role}"),
            &token,
            Some(serde_json::json!({
                "bound_service_account_names": [format!("eso-{group}")],
                "bound_service_account_namespaces": [&spec.namespace],
                "token_policies": [role],
                "token_ttl": "15m",
            })),
        )
        .await
        {
            return Some(status(
                NAME,
                false,
                format!("writing role {role} failed: {e}"),
            ));
        }
        let sa = match serde_json::from_value::<DynamicObject>(secrets::group_service_account(
            &spec.namespace,
            group,
            "openbao",
        )) {
            Ok(object) => object,
            Err(e) => return Some(status(NAME, false, e.to_string())),
        };
        if let Err(e) = apply_dynamic(
            &ctx.client,
            &spec.namespace,
            &ApiResource::from_gvk_with_plural(
                &kube::core::GroupVersionKind::gvk("", "v1", "ServiceAccount"),
                "serviceaccounts",
            ),
            &sa,
            false,
        )
        .await
        {
            return Some(match e {
                kube::Error::Api(e) if e.code == 404 => status(
                    NAME,
                    false,
                    "External Secrets Operator is not installed (make external-secrets)",
                ),
                other => status(NAME, false, other.to_string()),
            });
        }
        let store = match serde_json::from_value::<DynamicObject>(secrets::group_secret_store(
            &spec.namespace,
            group,
        )) {
            Ok(object) => object,
            Err(e) => return Some(status(NAME, false, e.to_string())),
        };
        if let Err(e) = apply_dynamic(
            &ctx.client,
            &spec.namespace,
            &secrets::secret_store_resource(),
            &store,
            false,
        )
        .await
        {
            return Some(match e {
                kube::Error::Api(e) if e.code == 404 => status(
                    NAME,
                    false,
                    "External Secrets Operator is not installed (make external-secrets)",
                ),
                other => status(NAME, false, other.to_string()),
            });
        }
    }

    Some(status(
        NAME,
        true,
        format!("ready: {} group store(s)", spec.secrets.groups.len()),
    ))
}

#[cfg(test)]
#[path = "provision_tests.rs"]
mod tests;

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
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::{Arc, Mutex};

    /// The owner reference the reconcile stamps on the platform's bare workloads.
    fn owner() -> OwnerReference {
        OwnerReference {
            api_version: "stardelt.io/v1alpha1".into(),
            kind: "PlatformInstance".into(),
            name: "cluster".into(),
            uid: "6f1c2e8a-0000-4000-8000-000000000001".into(),
            controller: Some(true),
            block_owner_deletion: Some(true),
        }
    }

    fn contract_with_cidrs(value: &str) -> ConfigMap {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": { "name": "stardelt-identity", "namespace": "data" },
            "data": { "tokenEndpointCidrs": value }
        }))
        .expect("a ConfigMap")
    }

    #[test]
    fn the_chart_exposes_every_image_override_environment_variable() {
        let template = include_str!("../../../chart/templates/operator.yaml");
        for env in [
            NOVA_IMAGE_OVERRIDE_ENV,
            crate::airflow::IMAGE_OVERRIDE_ENV,
            crate::maintenance::IMAGE_OVERRIDE_ENV,
        ] {
            assert!(
                template.contains(env),
                "chart/templates/operator.yaml must render {env}"
            );
        }
    }

    #[test]
    fn image_overrides_accept_only_digest_pinned_references_of_the_expected_repository() {
        let env = NOVA_IMAGE_OVERRIDE_ENV;
        let pinned = "ghcr.io/stardelt/nova:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111";
        assert_eq!(
            image_with_override(env, None, NOVA_IMAGE, NOVA_IMAGE_REPOSITORY),
            NOVA_IMAGE
        );
        assert_eq!(
            image_with_override(env, Some(pinned), NOVA_IMAGE, NOVA_IMAGE_REPOSITORY),
            pinned
        );
        assert_eq!(
            image_override_with(env, NOVA_IMAGE, NOVA_IMAGE_REPOSITORY, |_| Some(
                pinned.to_string()
            )),
            pinned
        );
        assert_eq!(
            image_override_with(env, NOVA_IMAGE, NOVA_IMAGE_REPOSITORY, |_| None),
            NOVA_IMAGE
        );
        for rejected in [
            "ghcr.io/stardelt/nova:latest",
            "ghcr.io/stardelt/nova:dev",
            "ghcr.io/stardelt/nova@sha256:1111",
            "ghcr.io/stardelt/nova:dev@sha256:111111111111111111111111111111111111111111111111111111111111111g",
            "ghcr.io/stardelt/nova:dev@sha256:11111111111111111111111111111111111111111111111111111111111111111",
            "docker.io/attacker/nova:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "ghcr.io/stardelt/nova-evil:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "ghcr.io/stardelt/nova:dev:x@sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "ghcr.io/stardelt/nova://evil@sha256:1111111111111111111111111111111111111111111111111111111111111111",
            "ghcr.io/stardelt/nova:-bad@sha256:1111111111111111111111111111111111111111111111111111111111111111",
        ] {
            assert_eq!(
                image_with_override(env, Some(rejected), NOVA_IMAGE, NOVA_IMAGE_REPOSITORY),
                NOVA_IMAGE,
                "{rejected} must be rejected"
            );
        }
        assert!(digest_pinned(NOVA_IMAGE));
    }

    #[test]
    fn the_contract_cidrs_are_split_trimmed_and_validated() {
        assert_eq!(
            token_endpoint_cidrs(Some(&contract_with_cidrs(
                " 10.20.0.0/16 , 192.168.5.10/32 "
            ))),
            Ok(vec![
                "10.20.0.0/16".to_string(),
                "192.168.5.10/32".to_string()
            ])
        );
        assert_eq!(token_endpoint_cidrs(None), Ok(Vec::new()));
        let absent: ConfigMap = serde_json::from_value(serde_json::json!({
            "apiVersion": "v1",
            "kind": "ConfigMap",
            "metadata": { "name": "stardelt-identity", "namespace": "data" },
            "data": {}
        }))
        .expect("a ConfigMap");
        assert_eq!(token_endpoint_cidrs(Some(&absent)), Ok(Vec::new()));
        for cidr in ["0.0.0.0/0", "169.254.169.254/32", "fd00::/8"] {
            let error = token_endpoint_cidrs(Some(&contract_with_cidrs(cidr)))
                .expect_err("an invalid CIDR");
            assert!(
                error.contains("not a private IPv4 range"),
                "{cidr}: {error}"
            );
        }
        let nine = (0..9)
            .map(|i| format!("10.{i}.0.0/16"))
            .collect::<Vec<_>>()
            .join(",");
        let error =
            token_endpoint_cidrs(Some(&contract_with_cidrs(&nine))).expect_err("nine entries");
        assert!(error.contains("at most 8"), "{error}");
    }

    #[tokio::test]
    async fn the_pipeline_egress_reads_the_contract_cidrs() {
        let requests: Recorded = Arc::default();
        let recorder = requests.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                let body = String::from_utf8_lossy(&body).to_string();
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    body.clone(),
                ));
                let (status, document) = if method == "GET"
                    && path.ends_with("/configmaps/stardelt-identity")
                {
                    (
                        200,
                        r#"{"apiVersion":"v1","kind":"ConfigMap","metadata":{"name":"stardelt-identity","namespace":"data"},"data":{"tokenEndpointCidrs":"10.20.0.0/16"}}"#.to_string(),
                    )
                } else if method == "PATCH" {
                    (200, body)
                } else {
                    (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        let status = ensure_pipeline_notebook_egress(
            &context(kube::Client::new(service, "data")),
            &lakehouse(),
            "data",
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        let requests = requests.lock().expect("requests poisoned");
        let (_, _, body) = requests
            .iter()
            .find(|(method, _, _)| method == "PATCH")
            .expect("a PATCH");
        let policy: serde_json::Value = serde_json::from_str(body).expect("policy JSON");
        let rules = policy["spec"]["egress"].as_array().expect("egress rules");
        assert_eq!(rules.len(), 7);
        assert_eq!(rules[6]["to"][0]["ipBlock"]["cidr"], "10.20.0.0/16");
        assert_eq!(rules[6]["ports"][0]["protocol"], "TCP");
        assert_eq!(rules[6]["ports"][0]["port"], 443);
    }

    #[test]
    fn the_catalog_principal_is_a_platform_client_owned_by_admins() {
        let sp = catalog_principal("catalog-operator", "data");
        assert_eq!(sp.metadata.name.as_deref(), Some("catalog-operator"));
        assert_eq!(sp.metadata.namespace.as_deref(), Some("data"));
        assert_eq!(sp.spec.owner_group, "stardelt-admins");
        assert_eq!(sp.spec.purpose, PrincipalPurpose::Catalog);
        assert_eq!(sp.spec.audiences, vec![PrincipalAudience::Lakekeeper]);
        assert!(sp.spec.existing_secret_ref.is_none());
        assert_eq!(
            crate::crd::principal_client_id("catalog-operator"),
            "sp-catalog-operator"
        );
    }

    #[test]
    fn only_endpoints_with_a_key_ref_are_projected() {
        let keyed: ModelEndpoint = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1",
            "kind": "ModelEndpoint",
            "metadata": { "name": "default", "namespace": "data" },
            "spec": {
                "url": "https://llm.example/v1",
                "model": "gpt-x",
                "keyRef": { "name": "llm-key", "key": "api-key" }
            }
        }))
        .expect("keyed endpoint");
        let keyless: ModelEndpoint = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1",
            "kind": "ModelEndpoint",
            "metadata": { "name": "local", "namespace": "data" },
            "spec": { "url": "http://llm.data.svc:8000/v1", "model": "local-model" }
        }))
        .expect("keyless endpoint");
        let keys = model_keys_from(&[keyed, keyless]);
        assert_eq!(
            keys,
            vec![nova::ModelKey {
                endpoint: "default".into(),
                connection: "llm-key".into(),
                key: "api-key".into(),
            }]
        );
    }

    #[test]
    fn only_usable_external_volumes_connection_keys_are_projected() {
        let volume = |name: &str, connection: &str, catalog: &str| -> Volume {
            serde_json::from_value(serde_json::json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "Volume",
                "metadata": { "name": name, "namespace": "data" },
                "spec": {
                    "catalog": catalog,
                    "storage": { "external": { "connection": connection } },
                    "grants": []
                }
            }))
            .expect("volume")
        };
        let managed: Volume = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Volume",
            "metadata": { "name": "managed", "namespace": "data" },
            "spec": { "catalog": "analytics", "storage": { "managed": {} }, "grants": [] }
        }))
        .expect("managed volume");
        let catalog = |name: &str, owner: &str| -> Catalog {
            serde_json::from_value(serde_json::json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "Catalog",
                "metadata": { "name": name, "namespace": "data" },
                "spec": { "lakehouseRef": { "name": "main" }, "owner": owner }
            }))
            .expect("catalog")
        };
        let connection = |name: &str,
                          kind: &str,
                          scope: &str,
                          owner: Option<&str>,
                          usable: &[&str]|
         -> Connection {
            let mut spec = serde_json::json!({
                "scope": scope,
                "type": kind,
                "config": { "bucket": "raw-bucket" }
            });
            if let Some(owner) = owner {
                spec["ownerGroup"] = json!(owner);
            }
            if !usable.is_empty() {
                spec["usableBy"] = json!(usable);
            }
            if kind == "postgresql" {
                spec["config"] = json!({ "host": "db", "database": "data" });
            }
            serde_json::from_value(serde_json::json!({
                "apiVersion": "stardelt.io/v1alpha1",
                "kind": "Connection",
                "metadata": { "name": name, "namespace": "data" },
                "spec": spec
            }))
            .expect("connection")
        };
        let volumes = vec![
            managed,
            volume("a", "shared", "analytics"),
            volume("b", "shared", "analytics"),
            volume("c", "wrong-group", "analytics"),
            volume("d", "wrong-type", "analytics"),
            volume("e", "missing-catalog", "nope"),
            volume("f", "missing-connection", "analytics"),
            volume("g", "managed-s3", "analytics"),
        ];
        let catalogs = vec![catalog("analytics", "analysts")];
        let connections = vec![
            connection("shared", "s3", "group", Some("analysts"), &[]),
            connection("wrong-group", "s3", "group", Some("others"), &[]),
            connection("wrong-type", "postgresql", "group", Some("analysts"), &[]),
            connection("managed-s3", "s3", "managed", None, &["analysts"]),
        ];
        assert_eq!(
            volume_keys_from(&volumes, &catalogs, &connections),
            vec![
                nova::VolumeKey {
                    connection: "managed-s3".into()
                },
                nova::VolumeKey {
                    connection: "shared".into()
                }
            ]
        );
    }

    #[test]
    fn the_catalog_principals_include_the_trino_client() {
        let names: Vec<String> = catalog_principals("data")
            .iter()
            .map(|sp| sp.metadata.name.clone().expect("name"))
            .collect();
        assert_eq!(names, vec!["catalog-operator", "catalog-trino"]);
        for sp in catalog_principals("data") {
            assert_eq!(sp.spec.purpose, PrincipalPurpose::Catalog);
            assert_eq!(sp.spec.owner_group, "stardelt-admins");
            let trino = sp.metadata.name.as_deref() == Some("catalog-trino");
            assert_eq!(
                sp.spec.audiences,
                if trino {
                    vec![
                        PrincipalAudience::Lakekeeper,
                        PrincipalAudience::LakekeeperTrino,
                    ]
                } else {
                    vec![PrincipalAudience::Lakekeeper]
                },
                "{:?}",
                sp.metadata.name
            );
        }
    }

    #[test]
    fn only_the_trino_catalog_client_carries_the_trusted_engine_audience() {
        let carriers: Vec<String> = catalog_principals("data")
            .into_iter()
            .filter(|sp| {
                sp.spec
                    .audiences
                    .contains(&PrincipalAudience::LakekeeperTrino)
            })
            .map(|sp| sp.metadata.name.expect("name"))
            .collect();
        assert_eq!(carriers, vec!["catalog-trino"]);
    }

    #[tokio::test]
    async fn a_catalog_principal_exists_only_for_mode_platform() {
        for mode in ["none", "external"] {
            let (client, _store, requests) = identity_client(BTreeMap::new());
            assert!(
                ensure_catalog_principals(&context(client), &platform(mode, false))
                    .await
                    .is_none(),
                "{mode}"
            );
            assert!(
                requests.lock().expect("requests poisoned").is_empty(),
                "{mode} must not touch the cluster"
            );
        }
    }

    #[test]
    fn read_keys_needs_both_keys() {
        let mut data = BTreeMap::new();
        data.insert("access-key".to_string(), ByteString(b"AK".to_vec()));
        let mut secret = Secret {
            data: Some(data.clone()),
            ..Default::default()
        };
        assert!(read_keys(&secret).is_none());
        data.insert("secret-key".to_string(), ByteString(b"SK".to_vec()));
        secret.data = Some(data);
        assert_eq!(read_keys(&secret).unwrap().access_key, "AK");
    }

    #[test]
    fn read_sts_key_is_additive() {
        let mut data = BTreeMap::new();
        data.insert("access-key".to_string(), ByteString(b"AK".to_vec()));
        let mut secret = Secret {
            data: Some(data.clone()),
            ..Default::default()
        };
        assert!(
            read_sts_key(&secret).is_none(),
            "an install from before #262"
        );
        data.insert("sts-signing-key".to_string(), ByteString(b"STS".to_vec()));
        secret.data = Some(data);
        assert_eq!(read_sts_key(&secret).as_deref(), Some("STS"));
    }

    #[test]
    fn a_cluster_is_ready_only_with_a_true_ready_condition() {
        let mut cluster = catalog_cluster("main", "data", crate::crd::Profile::Demo);
        assert!(!cluster_ready(&cluster));
        cluster.data["status"] =
            serde_json::json!({"conditions": [{"type": "Ready", "status": "False"}]});
        assert!(!cluster_ready(&cluster));
        cluster.data["status"] =
            serde_json::json!({"conditions": [{"type": "Ready", "status": "True"}]});
        assert!(cluster_ready(&cluster));
    }

    /// Every request a mock client saw: method, path, body.
    type Recorded = Arc<Mutex<Vec<(String, String, String)>>>;

    /// A kube client that answers `GET secrets/stardelt-s3-creds` with a complete
    /// Secret (or 404) and echoes every PATCH body back. Every request is recorded.
    fn mock_client(secret_present: bool) -> (kube::Client, Recorded) {
        mock_client_lists(secret_present, "[]", "[]")
    }

    /// [`mock_client`] with items in the `serviceaccounts` and `rolebindings` list answers of
    /// the `data` namespace: the slice-7 cleanup lists both to find pre-slice-7 per-group
    /// driver leftovers (#3502 re-review Medium).
    fn mock_client_lists(
        secret_present: bool,
        service_accounts: &'static str,
        role_bindings: &'static str,
    ) -> (kube::Client, Recorded) {
        mock_client_answers(secret_present, service_accounts, role_bindings, 200, 200)
    }

    /// [`mock_client_lists`] with a configurable status for the two list GETs and every DELETE:
    /// the 404-ignored and the reported error arms of the slice-7 cleanup need both
    /// (#3502 re-review Medium).
    fn mock_client_answers(
        secret_present: bool,
        service_accounts: &'static str,
        role_bindings: &'static str,
        list_status: u16,
        delete_status: u16,
    ) -> (kube::Client, Recorded) {
        let requests: Recorded = Arc::default();
        let recorder = requests.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                let body = String::from_utf8_lossy(&body).to_string();
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    body.clone(),
                ));
                let failure = |code: u16| {
                    format!(
                        r#"{{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"{}","code":{code},"message":"boom"}}"#,
                        if code == 404 {
                            "NotFound"
                        } else {
                            "InternalError"
                        }
                    )
                };
                let (status, document) = if method == "PATCH" {
                    (200, body)
                } else if method == "DELETE" {
                    if delete_status == 200 {
                        (
                            200,
                            r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.to_string(),
                        )
                    } else {
                        (delete_status, failure(delete_status))
                    }
                } else if method == "GET" && path == "/api/v1/namespaces/data/serviceaccounts" {
                    if list_status == 200 {
                        (
                            200,
                            format!(
                                r#"{{"apiVersion":"v1","kind":"ServiceAccountList","items":{service_accounts}}}"#
                            ),
                        )
                    } else {
                        (list_status, failure(list_status))
                    }
                } else if method == "GET"
                    && path == "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings"
                {
                    if list_status == 200 {
                        (
                            200,
                            format!(
                                r#"{{"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBindingList","items":{role_bindings}}}"#
                            ),
                        )
                    } else {
                        (list_status, failure(list_status))
                    }
                } else if method == "GET"
                    && path == "/api/v1/namespaces/default/services/kubernetes"
                {
                    (
                        200,
                        r#"{"apiVersion":"v1","kind":"Service","metadata":{"name":"kubernetes","namespace":"default"},"spec":{"clusterIP":"10.43.0.1"}}"#.to_string(),
                    )
                } else if method == "GET"
                    && path == "/api/v1/namespaces/default/endpoints/kubernetes"
                {
                    (
                        200,
                        r#"{"apiVersion":"v1","kind":"Endpoints","metadata":{"name":"kubernetes","namespace":"default"},"subsets":[{"addresses":[{"ip":"192.168.178.135"}],"ports":[{"name":"https","port":6443,"protocol":"TCP"}]}]}"#.to_string(),
                    )
                } else if secret_present {
                    // base64 of: http://seaweedfs-s3.data.svc.cluster.local:8333 / lakehouse / us-east-1
                    (
                        200,
                        r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"stardelt-s3-creds"},"data":{"endpoint":"aHR0cDovL3NlYXdlZWRmcy1zMy5kYXRhLnN2Yy5jbHVzdGVyLmxvY2FsOjgzMzM=","bucket":"bGFrZWhvdXNl","region":"dXMtZWFzdC0x"}}"#.to_string(),
                    )
                } else {
                    (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        (kube::Client::new(service, "data"), requests)
    }

    /// A kube client for the store: `GET …/secrets/openbao-init` is 404, `POST …/v1/sys/init`
    /// answers `init` with 200, every `PATCH` echoes its body. Requests are recorded.
    fn mock_store_client(init: &'static str) -> (kube::Client, Recorded) {
        let requests: Recorded = Arc::default();
        let recorder = requests.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                let body = String::from_utf8_lossy(&body).to_string();
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    body.clone(),
                ));
                let (status, document) = if method == "POST" {
                    (200, init.to_string())
                } else if method == "PATCH" {
                    (200, body)
                } else {
                    (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        (kube::Client::new(service, "stardelt"), requests)
    }

    /// A kube client for the leftover cluster store: `GET` and `DELETE` on
    /// `/apis/external-secrets.io/v1/clustersecretstores/enterprise`. `present: false` answers 404
    /// to both; `labels` is the document's label map.
    fn mock_cluster_store(labels: serde_json::Value, present: bool) -> (kube::Client, Recorded) {
        let requests: Recorded = Arc::default();
        let recorder = requests.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let labels = labels.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    String::from_utf8_lossy(&body).to_string(),
                ));
                let (status, document) = if !present {
                    (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
                } else if method == "DELETE" {
                    (
                        200,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Success"}"#.to_string(),
                    )
                } else {
                    (
                        200,
                        serde_json::json!({
                            "apiVersion": "external-secrets.io/v1",
                            "kind": "ClusterSecretStore",
                            "metadata": { "name": "enterprise", "labels": labels },
                        })
                        .to_string(),
                    )
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        (kube::Client::new(service, "stardelt"), requests)
    }

    /// A kube client for the namespace: `GET /api/v1/namespaces/stardelt` answers `labels`,
    /// every `PATCH` echoes its body. Requests are recorded.
    fn mock_namespace(labels: serde_json::Value) -> (kube::Client, Recorded) {
        let requests: Recorded = Arc::default();
        let recorder = requests.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let labels = labels.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                let body = String::from_utf8_lossy(&body).to_string();
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    body.clone(),
                ));
                let document = if method == "PATCH" {
                    body
                } else {
                    serde_json::json!({
                        "apiVersion": "v1",
                        "kind": "Namespace",
                        "metadata": { "name": "stardelt", "labels": labels },
                    })
                    .to_string()
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(200)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        (kube::Client::new(service, "stardelt"), requests)
    }

    fn external_with_groups() -> PlatformInstanceSpec {
        let mut spec = platform("external", false);
        spec.secrets.mode = SecretsMode::External;
        spec.secrets.groups = vec!["shop".into()];
        spec
    }

    #[tokio::test]
    async fn a_leftover_cluster_store_is_removed() {
        let (client, requests) = mock_cluster_store(
            serde_json::json!({
                "app.kubernetes.io/managed-by": "stardelt-operator",
                "stardelt.io/component": "secret-store",
            }),
            true,
        );
        let status = ensure_external_store(&context(client), &external_with_groups())
            .await
            .expect("a status");
        assert!(status.ready, "{:?}", status.message);
        assert!(
            status.message.as_deref().unwrap_or("").contains("removed"),
            "{:?}",
            status.message
        );
        let seen = requests.lock().expect("requests poisoned").clone();
        assert_eq!(seen[0].0, "GET");
        assert_eq!(
            seen[0].1,
            "/apis/external-secrets.io/v1/clustersecretstores/enterprise"
        );
        assert!(
            seen.iter().any(|(m, p, _)| m == "DELETE"
                && p == "/apis/external-secrets.io/v1/clustersecretstores/enterprise"),
            "{seen:?}"
        );
    }

    #[tokio::test]
    async fn a_cluster_store_of_another_install_is_not_deleted() {
        let (client, requests) = mock_cluster_store(
            serde_json::json!({ "app.kubernetes.io/managed-by": "someone-else" }),
            true,
        );
        let status = ensure_external_store(&context(client), &external_with_groups())
            .await
            .expect("a status");
        assert!(!status.ready);
        assert!(
            status
                .message
                .as_deref()
                .unwrap_or("")
                .contains("not managed by stardelt-operator"),
            "{:?}",
            status.message
        );
        assert!(
            requests
                .lock()
                .expect("requests poisoned")
                .iter()
                .all(|(m, _, _)| m != "DELETE"),
            "a foreign store must never be deleted"
        );
    }

    #[tokio::test]
    async fn a_missing_cluster_store_is_not_an_error() {
        let (client, requests) = mock_cluster_store(serde_json::json!({}), false);
        let status = ensure_external_store(&context(client), &external_with_groups())
            .await
            .expect("a status");
        assert!(status.ready, "{:?}", status.message);
        assert!(
            status
                .message
                .as_deref()
                .unwrap_or("")
                .contains("no cluster-scoped store to remove"),
            "{:?}",
            status.message
        );
        assert!(
            requests
                .lock()
                .expect("requests poisoned")
                .iter()
                .all(|(m, _, _)| m != "DELETE")
        );
    }

    /// A kube client for group stores: the init Secret is present or 404, the Kubernetes auth
    /// method is not enabled yet, and every PATCH/PUT/POST to the API is accepted.
    fn mock_client_with_init(root_token: &str, init_present: bool) -> (kube::Client, Recorded) {
        let requests: Recorded = Arc::default();
        let recorder = requests.clone();
        let root_token_b64 = serde_json::to_value(ByteString(root_token.as_bytes().to_vec()))
            .expect("serialize token")
            .as_str()
            .expect("base64 string")
            .to_string();
        let init_secret = format!(
            r#"{{"apiVersion":"v1","kind":"Secret","metadata":{{"name":"openbao-init"}},"data":{{"root-token":"{root_token_b64}","recovery-key":"cmVj"}}}}"#
        );
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let init_secret = init_secret.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                let body = String::from_utf8_lossy(&body).to_string();
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    body.clone(),
                ));
                let (status, document) = if method == "PATCH" {
                    (200, body)
                } else if path.ends_with("/secrets/openbao-init") && method == "GET" {
                    if init_present {
                        (200, init_secret)
                    } else {
                        (
                            404,
                            r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                        )
                    }
                } else if path.ends_with("/proxy/v1/sys/auth") && method == "GET" {
                    (200, "{}".to_string())
                } else if method == "PUT" || method == "POST" {
                    (204, String::new())
                } else {
                    (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        (kube::Client::new(service, "stardelt"), requests)
    }

    fn context(client: kube::Client) -> Context {
        Context::new(
            client,
            Arc::new(crate::helm::testing::RecordingRunner::default()),
        )
    }

    fn lakehouse() -> Lakehouse {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Lakehouse",
            "metadata": { "name": "main", "namespace": "data", "uid": "u-1" },
            "spec": { "dryRun": false }
        }))
        .expect("deserialize Lakehouse")
    }

    fn platform(mode: &str, dry_run: bool) -> PlatformInstanceSpec {
        let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "namespace": "stardelt",
                "baseDomain": "example.com",
                "dryRun": dry_run,
                "identity": { "mode": mode },
            }
        }))
        .expect("deserialize PlatformInstance");
        instance.spec
    }

    fn platform_store() -> PlatformInstanceSpec {
        let mut spec = platform("platform", false);
        spec.secrets.mode = SecretsMode::Platform;
        spec
    }

    #[tokio::test]
    async fn keycloak_pg_exists_only_for_mode_platform() {
        for mode in ["none", "external"] {
            let (client, requests) = mock_client(true);
            assert!(
                ensure_keycloak_pg(&context(client), &platform(mode, false))
                    .await
                    .is_none(),
                "{mode}"
            );
            assert!(
                requests.lock().expect("requests poisoned").is_empty(),
                "{mode} must not touch the cluster"
            );
        }
    }

    #[tokio::test]
    async fn keycloak_pg_dry_run_plans_only_the_cluster() {
        let (client, requests) = mock_client(true);
        let status = ensure_keycloak_pg(&context(client), &platform("platform", true))
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Cluster keycloak-pg")
        );
        let requests = requests.lock().expect("requests poisoned");
        let paths: Vec<_> = requests
            .iter()
            .filter(|(method, _, _)| method == "PATCH")
            .map(|(_, path, _)| path.as_str())
            .collect();
        assert_eq!(
            paths,
            ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/keycloak-pg"]
        );
    }

    #[tokio::test]
    async fn keycloak_pg_applies_the_cluster_then_the_backup() {
        let (client, requests) = mock_client(true);
        let status = ensure_keycloak_pg(&context(client), &platform("platform", false))
            .await
            .expect("a status");
        assert_eq!(status.name, "keycloak-pg");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for the database to become Ready")
        );
        let requests = requests.lock().expect("requests poisoned");
        let patches: Vec<_> = requests
            .iter()
            .filter(|(method, _, _)| method == "PATCH")
            .collect();
        assert_eq!(patches.len(), 2, "cluster, then the schedule");
        assert_eq!(
            patches[0].1,
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/keycloak-pg"
        );
        assert_eq!(
            patches[1].1,
            "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/keycloak-pg-daily"
        );
        let backup: serde_json::Value = serde_json::from_str(&patches[1].2).expect("JSON body");
        assert_eq!(backup["kind"], "ScheduledBackup");
        assert_eq!(backup["spec"]["cluster"]["name"], "keycloak-pg");
    }

    #[tokio::test]
    async fn barman_cloud_applies_the_six_object_stores() {
        let (client, requests) = mock_client(true);
        let status = ensure_barman_cloud(&context(client), &platform("platform", false)).await;
        assert_eq!(status.name, "barman-cloud-backups");
        assert!(status.ready);
        assert_eq!(status.message.as_deref(), Some("six ObjectStores applied"));
        let requests = requests.lock().expect("requests poisoned");
        let paths: Vec<_> = requests
            .iter()
            .filter(|(method, _, _)| method == "PATCH")
            .map(|(_, path, _)| path.as_str())
            .collect();
        assert_eq!(
            paths,
            [
                "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/nova-pg-backups",
                "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/lakekeeper-pg-backups",
                "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/openfga-pg-backups",
                "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/keycloak-pg-backups",
                "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/superset-pg-backups",
                "/apis/barmancloud.cnpg.io/v1/namespaces/stardelt/objectstores/airflow-pg-backups",
            ]
        );
    }

    #[tokio::test]
    async fn barman_cloud_dry_run_plans_six_object_stores() {
        let (client, requests) = mock_client(true);
        let status = ensure_barman_cloud(&context(client), &platform("platform", true)).await;
        assert_eq!(status.name, "barman-cloud-backups");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): six ObjectStores")
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "dry-run must write nothing"
        );
    }

    #[tokio::test]
    async fn discovery_is_published_once_the_warehouse_is_bootstrapped() {
        let (client, requests) = mock_client(true);
        let status = ensure_discovery(&context(client), &lakehouse(), "data", true, false).await;
        assert!(status.ready, "{status:?}");
        assert_eq!(status.name, "discovery");
        assert_eq!(
            status.message.as_deref(),
            Some("published ConfigMap main-discovery")
        );
        let requests = requests.lock().expect("requests poisoned");
        let patch = requests
            .iter()
            .find(|(method, _, _)| method == "PATCH")
            .expect("a server-side apply");
        assert_eq!(patch.1, "/api/v1/namespaces/data/configmaps/main-discovery");
        let body: serde_json::Value = serde_json::from_str(&patch.2).expect("JSON body");
        // Server-side apply needs the type in the body.
        assert_eq!(body["apiVersion"], "v1");
        assert_eq!(body["kind"], "ConfigMap");
        assert_eq!(
            body["data"]["trinoUrl"],
            "http://trino.data.svc.cluster.local:8080"
        );
        assert_eq!(
            body["data"]["s3Endpoint"],
            "http://seaweedfs-s3.data.svc.cluster.local:8333"
        );
        assert_eq!(body["data"]["s3Bucket"], "lakehouse");
        assert_eq!(body["metadata"]["ownerReferences"][0]["name"], "main");
    }

    #[tokio::test]
    async fn discovery_waits_for_the_bootstrap_and_touches_nothing() {
        let (client, requests) = mock_client(true);
        let status = ensure_discovery(&context(client), &lakehouse(), "data", false, false).await;
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for the warehouse bootstrap")
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn discovery_waits_for_the_s3_secret() {
        let (client, requests) = mock_client(false);
        let status = ensure_discovery(&context(client), &lakehouse(), "data", true, false).await;
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for Secret stardelt-s3-creds")
        );
        assert!(
            requests
                .lock()
                .expect("requests poisoned")
                .iter()
                .all(|(method, _, _)| method == "GET"),
            "nothing may be applied without the Secret"
        );
    }

    /// A kube client for the Keycloak workload: `GET secrets/<name>` answers 404 for the names
    /// in `missing` and a Secret otherwise; a PATCH echoes the applied object, adding
    /// `status.availableReplicas` to the Deployment when `available_replicas` is set. Every
    /// request is recorded.
    fn keycloak_client(
        missing: &[&str],
        available_replicas: Option<i32>,
    ) -> (kube::Client, Recorded) {
        let requests: Recorded = Arc::default();
        let recorder = requests.clone();
        let missing: Vec<String> = missing.iter().map(|name| name.to_string()).collect();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let missing = missing.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                let body = String::from_utf8_lossy(&body).to_string();
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    body.clone(),
                ));
                let (status, document) = if method == "PATCH" {
                    match (available_replicas, path.contains("/deployments/")) {
                        (Some(replicas), true) => {
                            let mut applied: serde_json::Value =
                                serde_json::from_str(&body).expect("the applied Deployment");
                            applied["status"] =
                                serde_json::json!({ "availableReplicas": replicas });
                            (200, applied.to_string())
                        }
                        _ => (200, body),
                    }
                } else if missing.iter().any(|name| path.ends_with(name.as_str())) {
                    (
                        404,
                        r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#.to_string(),
                    )
                } else {
                    (
                        200,
                        r#"{"apiVersion":"v1","kind":"Secret","metadata":{"name":"present"}}"#
                            .to_string(),
                    )
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        (kube::Client::new(service, "stardelt"), requests)
    }

    /// The paths of the server-side applies a request log holds, in order.
    fn applied_paths(requests: &Recorded) -> Vec<String> {
        requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .filter(|(method, _, _)| method == "PATCH")
            .map(|(_, path, _)| path.clone())
            .collect()
    }

    #[tokio::test]
    async fn the_keycloak_workload_exists_only_for_mode_platform() {
        for mode in ["none", "external"] {
            let (client, requests) = keycloak_client(&[], None);
            assert!(
                ensure_keycloak(&context(client), &platform(mode, false), &owner())
                    .await
                    .is_none(),
                "{mode}"
            );
            assert!(
                requests.lock().expect("requests poisoned").is_empty(),
                "{mode} must not touch the cluster"
            );
        }
    }

    #[tokio::test]
    async fn keycloak_waits_for_the_identity_secrets_and_applies_nothing() {
        let (client, requests) =
            keycloak_client(&["stardelt-realm-admin", "stardelt-oidc-clients"], None);
        let status = ensure_keycloak(&context(client), &platform("platform", false), &owner())
            .await
            .expect("a status");
        assert_eq!(status.name, "keycloak");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for identity secrets: stardelt-realm-admin, stardelt-oidc-clients")
        );
        assert!(
            applied_paths(&requests).is_empty(),
            "no ConfigMap, Service or Deployment may be applied without the Secrets"
        );
    }

    #[tokio::test]
    async fn keycloak_dry_run_plans_the_config_maps_the_service_and_the_deployment() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_keycloak(&context(client), &platform("platform", true), &owner())
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Deployment keycloak")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/api/v1/namespaces/stardelt/configmaps/keycloak-realm",
                "/api/v1/namespaces/stardelt/configmaps/keycloak-env",
                "/api/v1/namespaces/stardelt/services/keycloak",
                "/apis/networking.k8s.io/v1/namespaces/stardelt/networkpolicies/keycloak-ingress",
                "/apis/apps/v1/namespaces/stardelt/deployments/keycloak",
            ]
            .map(str::to_string)
        );
        // A server-side apply carries the type, so the API server validates a real object.
        let requests = requests.lock().expect("requests poisoned");
        let deployment = requests
            .iter()
            .find(|(_, path, _)| path.ends_with("/deployments/keycloak"))
            .expect("the Deployment");
        let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
        assert_eq!(body["kind"], "Deployment");
        assert_eq!(
            body["spec"]["template"]["spec"]["containers"][0]["image"],
            crate::keycloak::IMAGE
        );
    }

    #[tokio::test]
    async fn keycloak_applies_the_workload_and_reports_it_running() {
        let (client, requests) = keycloak_client(&[], Some(1));
        let status = ensure_keycloak(&context(client), &platform("platform", false), &owner())
            .await
            .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.message.as_deref(), Some("running"));
        assert_eq!(
            applied_paths(&requests).len(),
            5,
            "two ConfigMaps, the Service, the NetworkPolicy, then the Deployment"
        );
    }

    #[tokio::test]
    async fn keycloak_waits_for_its_deployment_to_become_ready() {
        let (client, _requests) = keycloak_client(&[], None);
        let status = ensure_keycloak(&context(client), &platform("platform", false), &owner())
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for the Deployment to become ready")
        );
    }

    /// A fake API server for the identity Secrets: GET answers from `store`, a server-side apply
    /// stores the object (as the API server would), a merge patch merges `stringData` into
    /// `data`, and a dry-run PATCH is validated but not persisted. Every request is recorded.
    type Store = Arc<Mutex<BTreeMap<String, serde_json::Value>>>;

    fn identity_client(
        initial: BTreeMap<String, serde_json::Value>,
    ) -> (kube::Client, Store, Recorded) {
        let store: Store = Arc::new(Mutex::new(initial));
        let recorder: Recorded = Arc::default();
        let service_store = store.clone();
        let service_recorder = recorder.clone();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let store = service_store.clone();
            let recorder = service_recorder.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            let dry_run = request
                .uri()
                .query()
                .is_some_and(|query| query.contains("dryRun"));
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                let body = String::from_utf8_lossy(&body).to_string();
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    body.clone(),
                ));
                let name = path.rsplit('/').next().expect("a name").to_string();
                let (status, document) = if method == "GET" {
                    match store.lock().expect("store poisoned").get(&name) {
                        Some(object) => (200, object.to_string()),
                        None => (
                            404,
                            r#"{"apiVersion":"v1","kind":"Status","status":"Failure","reason":"NotFound","code":404,"message":"not found"}"#
                                .to_string(),
                        ),
                    }
                } else if dry_run {
                    (200, body)
                } else {
                    let patch: serde_json::Value =
                        serde_json::from_str(&body).expect("a JSON body");
                    let mut store = store.lock().expect("store poisoned");
                    let inserted = name.clone();
                    let object = store.entry(name).or_insert_with(|| {
                        serde_json::json!({
                            "apiVersion": "v1",
                            "kind": "Secret",
                            "metadata": { "name": inserted },
                            "data": {},
                        })
                    });
                    match patch.get("stringData").and_then(|value| value.as_object()) {
                        Some(string_data) => {
                            let data = object["data"].as_object_mut().expect("data");
                            // The API server stores `stringData` base64-encoded under `data`.
                            for (key, value) in string_data {
                                data.insert(
                                    key.clone(),
                                    serde_json::Value::String(standard_base64(
                                        value.as_str().unwrap_or_default().as_bytes(),
                                    )),
                                );
                            }
                        }
                        None => *object = patch,
                    }
                    (200, object.to_string())
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        (kube::Client::new(service, "stardelt"), store, recorder)
    }

    /// Standard base64 (RFC 4648 section 4) with padding, as the API server stores a Secret value.
    fn standard_base64(bytes: &[u8]) -> String {
        const ALPHABET: &[u8; 64] =
            b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
        let mut out = String::new();
        for chunk in bytes.chunks(3) {
            let group = (u32::from(chunk[0]) << 16)
                | (u32::from(*chunk.get(1).unwrap_or(&0)) << 8)
                | u32::from(*chunk.get(2).unwrap_or(&0));
            for position in 0..4 {
                if position <= chunk.len() {
                    out.push(char::from(
                        ALPHABET[((group >> (18 - 6 * position)) & 63) as usize],
                    ));
                } else {
                    out.push('=');
                }
            }
        }
        out
    }

    /// How many writes a request log holds.
    fn patch_count(requests: &Recorded) -> usize {
        requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .filter(|(method, _, _)| method == "PATCH")
            .count()
    }

    /// The body of the first PATCH against Secret `name`.
    fn applied_secret(requests: &Recorded, name: &str) -> serde_json::Value {
        let suffix = format!("/secrets/{name}");
        requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .find(|(method, path, _)| method == "PATCH" && path.ends_with(&suffix))
            .map(|(_, _, body)| serde_json::from_str(body).expect("a JSON body"))
            .expect("an applied Secret")
    }

    /// A base64 string for 48 bytes: 64 characters, no padding (`openssl rand -hex 24`).
    fn assert_base64_of_48_bytes(value: &str) {
        assert_eq!(value.len(), 64, "not 48 bytes of base64");
        assert!(
            value
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || byte == b'+' || byte == b'/'),
            "not base64"
        );
    }

    fn secret_object(name: &str, data: &[(&str, &str)]) -> serde_json::Value {
        serde_json::json!({
            "apiVersion": "v1",
            "kind": "Secret",
            "metadata": { "name": name },
            "data": data
                .iter()
                .map(|(key, value)| {
                    ((*key).to_string(), serde_json::Value::String((*value).to_string()))
                })
                .collect::<serde_json::Map<_, _>>(),
        })
    }

    #[tokio::test]
    async fn identity_secrets_exist_only_for_mode_platform() {
        for mode in ["none", "external"] {
            let (client, _store, requests) = identity_client(BTreeMap::new());
            assert!(
                ensure_identity_secrets(&context(client), &platform(mode, false))
                    .await
                    .is_none(),
                "{mode}"
            );
            assert!(
                requests.lock().expect("requests poisoned").is_empty(),
                "{mode} must not touch the cluster"
            );
        }
    }

    #[tokio::test]
    async fn identity_secrets_are_created_with_the_script_keys_and_kept_on_a_second_reconcile() {
        let (client, store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("platform", false);
        let status = ensure_identity_secrets(&ctx, &spec)
            .await
            .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.name, "identity-secrets");
        assert_eq!(
            status.message.as_deref(),
            Some("ready: created 3 / kept 0"),
            "counts, never values"
        );
        assert_eq!(patch_count(&requests), 3, "one apply per Secret");

        let admin = applied_secret(&requests, "keycloak-admin");
        assert_eq!(admin["apiVersion"], "v1");
        assert_eq!(admin["kind"], "Secret");
        assert_eq!(admin["metadata"]["name"], "keycloak-admin");
        assert_eq!(
            admin["metadata"]["labels"]["app.kubernetes.io/part-of"],
            "stardelt"
        );
        assert!(
            admin["metadata"].get("ownerReferences").is_none(),
            "the realm owns the credentials"
        );
        assert_eq!(admin["data"]["username"], "YWRtaW4=", "base64 of admin");
        assert_base64_of_48_bytes(admin["data"]["password"].as_str().expect("a password"));

        let realm_admin = applied_secret(&requests, "stardelt-realm-admin");
        assert_eq!(realm_admin["data"]["username"], "YWRtaW4=");
        assert_base64_of_48_bytes(
            realm_admin["data"]["password"]
                .as_str()
                .expect("a password"),
        );

        let clients = applied_secret(&requests, "stardelt-oidc-clients");
        let data = clients["data"].as_object().expect("data");
        assert_eq!(
            data.keys().collect::<Vec<_>>(),
            [
                "airflow",
                "jupyterhub",
                "nova",
                "pipeline-runner",
                "superset",
                "trino",
                "trino-group-sync"
            ]
        );
        let mut credentials: Vec<&str> = Vec::new();
        for applied in [&admin, &realm_admin, &clients] {
            for (key, value) in applied["data"].as_object().expect("data") {
                if key != "username" {
                    credentials.push(value.as_str().expect("a base64 string"));
                }
            }
        }
        assert_eq!(credentials.len(), 9, "two passwords and seven clients");
        let unique: std::collections::BTreeSet<&str> = credentials.iter().copied().collect();
        assert_eq!(unique.len(), 9, "two credentials are identical");

        // The mock now serves the objects it stored; a second reconcile must change nothing.
        let before = store.lock().expect("store poisoned").clone();
        let status = ensure_identity_secrets(&ctx, &spec)
            .await
            .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.message.as_deref(), Some("ready: created 0 / kept 3"));
        assert_eq!(patch_count(&requests), 3, "a reconcile may not write");
        assert_eq!(
            *store.lock().expect("store poisoned"),
            before,
            "a credential was rewritten"
        );
    }

    #[tokio::test]
    async fn an_existing_identity_secret_gets_only_its_missing_keys() {
        let initial = BTreeMap::from([
            (
                "keycloak-admin".to_string(),
                secret_object(
                    "keycloak-admin",
                    &[
                        ("username", "YWRtaW4="),
                        ("password", "b2xkLWtleWNsb2FrLXBhc3N3b3Jk"),
                    ],
                ),
            ),
            (
                "stardelt-realm-admin".to_string(),
                secret_object(
                    "stardelt-realm-admin",
                    &[
                        ("username", "YWRtaW4="),
                        ("password", "b2xkLXJlYWxtLXBhc3N3b3Jk"),
                    ],
                ),
            ),
            (
                "stardelt-oidc-clients".to_string(),
                secret_object(
                    "stardelt-oidc-clients",
                    &[
                        ("nova", "b2xkLW5vdmE="),
                        ("superset", "b2xkLXN1cGVyc2V0"),
                        ("airflow", "b2xkLWFpcmZsb3c="),
                        ("jupyterhub", "b2xkLWp1cHl0ZXJodWI="),
                    ],
                ),
            ),
        ]);
        let (client, store, requests) = identity_client(initial);
        let status = ensure_identity_secrets(&context(client), &platform("platform", false))
            .await
            .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.message.as_deref(), Some("ready: created 0 / kept 3"));
        assert_eq!(
            patch_count(&requests),
            1,
            "only the Secret with missing keys"
        );

        let patch = applied_secret(&requests, "stardelt-oidc-clients");
        let added = patch["stringData"].as_object().expect("stringData");
        assert_eq!(
            added.keys().collect::<Vec<_>>(),
            ["pipeline-runner", "trino", "trino-group-sync"]
        );
        for value in added.values() {
            let value = value.as_str().expect("a plain value");
            assert_eq!(value.len(), 48);
            assert!(
                value
                    .bytes()
                    .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte)),
                "not lower-case hex"
            );
        }

        // Every key the Secret already had kept its value.
        let store = store.lock().expect("store poisoned");
        let data = store["stardelt-oidc-clients"]["data"]
            .as_object()
            .expect("data");
        for (key, value) in [
            ("nova", "b2xkLW5vdmE="),
            ("superset", "b2xkLXN1cGVyc2V0"),
            ("airflow", "b2xkLWFpcmZsb3c="),
            ("jupyterhub", "b2xkLWp1cHl0ZXJodWI="),
        ] {
            assert_eq!(data[key], value, "{key} was rewritten");
        }
        assert_eq!(
            store["keycloak-admin"]["data"]["password"],
            "b2xkLWtleWNsb2FrLXBhc3N3b3Jk"
        );
        assert_eq!(
            store["stardelt-realm-admin"]["data"]["password"],
            "b2xkLXJlYWxtLXBhc3N3b3Jk"
        );
    }

    #[tokio::test]
    async fn identity_secrets_dry_run_writes_nothing() {
        let (client, store, requests) = identity_client(BTreeMap::new());
        let status = ensure_identity_secrets(&context(client), &platform("platform", true))
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(status.message.as_deref(), Some("planned (dry-run)"));
        assert_eq!(patch_count(&requests), 3);
        assert!(
            store.lock().expect("store poisoned").is_empty(),
            "dry-run persisted a Secret"
        );
    }

    /// A platform spec with the `lakehouse` pillar switched on or off.
    fn platform_with_lakehouse(lakehouse: bool, dry_run: bool) -> PlatformInstanceSpec {
        let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "namespace": "stardelt",
                "dryRun": dry_run,
                "pillars": { "lakehouse": lakehouse },
            }
        }))
        .expect("deserialize PlatformInstance");
        instance.spec
    }

    #[tokio::test]
    async fn nova_pg_exists_only_with_the_lakehouse_pillar() {
        let (client, requests) = mock_client(true);
        assert!(
            ensure_nova_pg(&context(client), &platform_with_lakehouse(false, false))
                .await
                .is_none()
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "without the pillar the cluster must not be touched"
        );
    }

    #[tokio::test]
    async fn nova_pg_dry_run_plans_only_the_cluster() {
        let (client, requests) = mock_client(true);
        let status = ensure_nova_pg(&context(client), &platform_with_lakehouse(true, true))
            .await
            .expect("a status");
        assert_eq!(status.name, "nova-pg");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Cluster nova-pg")
        );
        assert_eq!(
            applied_paths(&requests),
            ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/nova-pg"]
                .map(str::to_string)
        );
    }

    #[tokio::test]
    async fn nova_pg_applies_the_cluster_then_the_backup() {
        let (client, requests) = mock_client(true);
        let status = ensure_nova_pg(&context(client), &platform_with_lakehouse(true, false))
            .await
            .expect("a status");
        assert_eq!(status.name, "nova-pg");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for the database to become Ready")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/nova-pg",
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/nova-pg-daily",
            ]
            .map(str::to_string)
        );
    }

    #[tokio::test]
    async fn superset_pg_exists_only_with_the_dashboards_pillar() {
        let (client, requests) = mock_client(true);
        assert!(
            ensure_superset_pg(&context(client), &platform_with_dashboards(false, false))
                .await
                .is_none()
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "without the pillar the cluster must not be touched"
        );
    }

    #[tokio::test]
    async fn superset_pg_dry_run_plans_only_the_cluster() {
        let (client, requests) = mock_client(true);
        let status = ensure_superset_pg(&context(client), &platform_with_dashboards(true, true))
            .await
            .expect("a status");
        assert_eq!(status.name, "superset-pg");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Cluster superset-pg")
        );
        assert_eq!(
            applied_paths(&requests),
            ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/superset-pg"]
                .map(str::to_string)
        );
    }

    #[tokio::test]
    async fn superset_pg_applies_the_cluster_then_the_backup() {
        let (client, requests) = mock_client(true);
        let status = ensure_superset_pg(&context(client), &platform_with_dashboards(true, false))
            .await
            .expect("a status");
        assert_eq!(status.name, "superset-pg");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for the database to become Ready")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/superset-pg",
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/superset-pg-daily",
            ]
            .map(str::to_string)
        );
    }

    #[tokio::test]
    async fn airflow_pg_exists_only_with_the_pipelines_pillar() {
        let (client, requests) = mock_client(true);
        assert!(
            ensure_airflow_pg(&context(client), &platform_with_pipelines(false, false))
                .await
                .is_none()
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "without the pillar the cluster must not be touched"
        );
    }

    #[tokio::test]
    async fn airflow_pg_dry_run_plans_only_the_cluster() {
        let (client, requests) = mock_client(true);
        let status = ensure_airflow_pg(&context(client), &platform_with_pipelines(true, true))
            .await
            .expect("a status");
        assert_eq!(status.name, "airflow-pg");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Cluster airflow-pg")
        );
        assert_eq!(
            applied_paths(&requests),
            ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/airflow-pg"]
                .map(str::to_string)
        );
    }

    #[tokio::test]
    async fn airflow_pg_applies_the_cluster_then_the_backup() {
        let (client, requests) = mock_client(true);
        let status = ensure_airflow_pg(&context(client), &platform_with_pipelines(true, false))
            .await
            .expect("a status");
        assert_eq!(status.name, "airflow-pg");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for the database to become Ready")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/airflow-pg",
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/airflow-pg-daily",
            ]
            .map(str::to_string)
        );
    }

    #[tokio::test]
    async fn the_nova_session_key_exists_only_with_the_lakehouse_pillar() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        assert!(
            ensure_nova_session(&context(client), &platform_with_lakehouse(false, false))
                .await
                .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn the_nova_session_key_is_generated_once_and_kept() {
        let (client, store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform_with_lakehouse(true, false);
        let status = ensure_nova_session(&ctx, &spec).await.expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.name, "nova-session");
        assert_eq!(status.message.as_deref(), Some("ready: created 1 / kept 0"));
        assert_eq!(patch_count(&requests), 1);
        let secret = applied_secret(&requests, "stardelt-nova-session");
        assert_eq!(secret["kind"], "Secret");
        assert_eq!(
            secret["metadata"]["labels"]["app.kubernetes.io/part-of"],
            "stardelt"
        );
        let data = secret["data"].as_object().expect("data");
        assert_eq!(data.keys().collect::<Vec<_>>(), ["session"]);
        assert_base64_of_48_bytes(data["session"].as_str().expect("a key"));

        // The second reconcile reads the stored Secret and writes nothing.
        let before = store.lock().expect("store poisoned").clone();
        let status = ensure_nova_session(&ctx, &spec).await.expect("a status");
        assert_eq!(status.message.as_deref(), Some("ready: created 0 / kept 1"));
        assert_eq!(patch_count(&requests), 1, "a reconcile may not write");
        assert_eq!(
            *store.lock().expect("store poisoned"),
            before,
            "the session key was rewritten"
        );
    }

    #[tokio::test]
    async fn the_nova_session_key_dry_run_writes_nothing() {
        let (client, store, requests) = identity_client(BTreeMap::new());
        let status = ensure_nova_session(&context(client), &platform_with_lakehouse(true, true))
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(status.message.as_deref(), Some("planned (dry-run)"));
        assert_eq!(patch_count(&requests), 1);
        assert!(store.lock().expect("store poisoned").is_empty());
    }

    #[tokio::test]
    async fn the_query_log_token_is_generated_once_and_kept() {
        let (client, store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform_with_lakehouse(true, false);
        let status = ensure_nova_events(&ctx, &spec).await.expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.name, "nova-events");
        assert_eq!(status.message.as_deref(), Some("ready: created 1 / kept 0"));
        assert_eq!(patch_count(&requests), 1);
        let secret = applied_secret(&requests, "nova-events");
        assert_eq!(secret["kind"], "Secret");
        assert_eq!(
            secret["metadata"]["labels"]["app.kubernetes.io/part-of"],
            "stardelt"
        );
        let data = secret["data"].as_object().expect("data");
        assert_eq!(data.keys().collect::<Vec<_>>(), ["token"]);
        assert_base64_of_48_bytes(data["token"].as_str().expect("a token"));

        // The second reconcile reads the stored Secret and writes nothing.
        let before = store.lock().expect("store poisoned").clone();
        let status = ensure_nova_events(&ctx, &spec).await.expect("a status");
        assert_eq!(status.message.as_deref(), Some("ready: created 0 / kept 1"));
        assert_eq!(patch_count(&requests), 1, "a reconcile may not write");
        assert_eq!(
            *store.lock().expect("store poisoned"),
            before,
            "the token was rewritten"
        );
    }

    #[tokio::test]
    async fn nova_exists_only_with_the_lakehouse_pillar() {
        let (client, requests) = keycloak_client(&[], Some(1));
        assert!(
            ensure_nova(
                &context(client),
                &platform_with_lakehouse(false, false),
                &owner()
            )
            .await
            .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn nova_waits_for_its_secrets_and_applies_nothing() {
        let (client, requests) = keycloak_client(&["nova-pg-app", "stardelt-nova-session"], None);
        let status = ensure_nova(
            &context(client),
            &platform_with_lakehouse(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(status.name, "nova");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for secrets: nova-pg-app, stardelt-nova-session")
        );
        assert!(
            applied_paths(&requests).is_empty(),
            "nothing may be applied without the Secrets"
        );
    }

    #[tokio::test]
    async fn nova_dry_run_plans_every_object_in_order() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_nova(
            &context(client),
            &platform_with_lakehouse(true, true),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Deployment nova")
        );
        let rbac = "/apis/rbac.authorization.k8s.io/v1/namespaces/stardelt";
        assert_eq!(
            applied_paths(&requests),
            [
                "/api/v1/namespaces/stardelt/serviceaccounts/nova".to_string(),
                format!("{rbac}/roles/nova-workload-reader"),
                format!("{rbac}/roles/nova-connections"),
                format!("{rbac}/roles/nova-sharing"),
                format!("{rbac}/roles/nova-pipelines"),
                format!("{rbac}/roles/nova-agent"),
                format!("{rbac}/roles/nova-agentpods"),
                format!("{rbac}/rolebindings/nova-workload-reader"),
                format!("{rbac}/rolebindings/nova-connections"),
                format!("{rbac}/rolebindings/nova-sharing"),
                format!("{rbac}/rolebindings/nova-pipelines"),
                format!("{rbac}/rolebindings/nova-agent"),
                format!("{rbac}/rolebindings/nova-agentpods"),
                "/apis/rbac.authorization.k8s.io/v1/clusterroles/nova-agent-token-reviewer-stardelt"
                    .to_string(),
                "/apis/rbac.authorization.k8s.io/v1/clusterrolebindings/nova-agent-token-reviewer-stardelt"
                    .to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/nova-pod-label-pods"
                    .to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/nova-pod-label-pods-stardelt"
                    .to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/nova-pod-label-replicasets"
                    .to_string(),
                "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/nova-pod-label-replicasets-stardelt"
                    .to_string(),
                "/api/v1/namespaces/stardelt/services/nova".to_string(),
                "/apis/networking.k8s.io/v1/namespaces/stardelt/networkpolicies/nova-ingress"
                    .to_string(),
                "/apis/apps/v1/namespaces/stardelt/deployments/nova".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn nova_ingress_names_the_platform_ingress_controller_namespace() {
        for (class_name, controller_namespace, expected) in [
            (None, None, "ingress-nginx"),
            (Some("traefik"), None, "traefik"),
            (Some("nginx"), Some("proxy-system"), "proxy-system"),
        ] {
            let (client, requests) = keycloak_client(&[], None);
            let mut spec = platform_with_lakehouse(true, true);
            spec.ingress.class_name = class_name.map(str::to_string);
            spec.ingress.controller_namespace = controller_namespace.map(str::to_string);
            ensure_nova(&context(client), &spec, &owner())
                .await
                .expect("a status");
            let requests = requests.lock().expect("requests poisoned");
            let body = requests
                .iter()
                .find(|(method, path, _)| {
                    method == "PATCH" && path.ends_with("/networkpolicies/nova-ingress")
                })
                .map(|(_, _, body)| body)
                .expect("the NetworkPolicy is applied");
            let body: serde_json::Value = serde_json::from_str(body).expect("JSON body");
            assert_eq!(body["kind"], json!("NetworkPolicy"));
            assert_eq!(
                body["metadata"]["ownerReferences"][0]["kind"],
                json!("PlatformInstance"),
                "the NetworkPolicy carries the owner reference"
            );
            let peers = body["spec"]["ingress"][0]["from"]
                .as_array()
                .expect("ingress peers");
            assert_eq!(
                peers[0]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
                json!(expected),
                "effective_controller_namespace() must reach the policy"
            );
            assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8080));
        }
    }

    #[tokio::test]
    async fn the_nova_workload_carries_the_platform_instance_owner_reference() {
        let (client, requests) = keycloak_client(&[], None);
        ensure_nova(
            &context(client),
            &platform_with_lakehouse(true, true),
            &owner(),
        )
        .await
        .expect("a status");
        let requests = requests.lock().expect("requests poisoned");
        let (_, _, body) = requests
            .iter()
            .find(|(method, path, _)| method == "PATCH" && path.ends_with("/deployments/nova"))
            .expect("the Deployment is applied");
        let body: serde_json::Value = serde_json::from_str(body).expect("JSON body");
        let reference = &body["metadata"]["ownerReferences"][0];
        assert_eq!(reference["apiVersion"], json!("stardelt.io/v1alpha1"));
        assert_eq!(reference["kind"], json!("PlatformInstance"));
        assert_eq!(reference["name"], json!("cluster"));
        assert_eq!(
            reference["uid"],
            json!("6f1c2e8a-0000-4000-8000-000000000001")
        );
        assert_eq!(reference["controller"], json!(true));
    }

    #[tokio::test]
    async fn nova_runs_the_pinned_image_and_reports_it_running() {
        let (client, requests) = keycloak_client(&[], Some(1));
        let status = ensure_nova(
            &context(client),
            &platform_with_lakehouse(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.message.as_deref(), Some("running"));
        let requests = requests.lock().expect("requests poisoned");
        let deployment = requests
            .iter()
            .find(|(_, path, _)| path.ends_with("/deployments/nova"))
            .expect("the Deployment");
        let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
        assert_eq!(body["kind"], "Deployment");
        let image = body["spec"]["template"]["spec"]["containers"][0]["image"]
            .as_str()
            .expect("an image");
        assert!(
            image.starts_with("ghcr.io/stardelt/nova"),
            "the Nova image: {image}"
        );
        assert!(
            image.contains("@sha256:"),
            "the image is pinned by digest: {image}"
        );
    }

    #[tokio::test]
    async fn a_pinned_nova_override_reaches_the_nova_deployment() {
        let pinned = "ghcr.io/stardelt/nova:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111";
        let (client, requests) = keycloak_client(&[], Some(1));
        let status = ensure_nova_with_lookup(
            &context(client),
            &platform_with_lakehouse(true, false),
            &owner(),
            |_| Some(pinned.to_string()),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        let requests = requests.lock().expect("requests poisoned");
        let deployment = requests
            .iter()
            .find(|(_, path, _)| path.ends_with("/deployments/nova"))
            .expect("the Deployment");
        let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
        assert_eq!(
            body["spec"]["template"]["spec"]["containers"][0]["image"],
            serde_json::json!(pinned)
        );
    }

    #[tokio::test]
    async fn nova_waits_for_its_deployment_to_become_ready() {
        let (client, _requests) = keycloak_client(&[], None);
        let status = ensure_nova(
            &context(client),
            &platform_with_lakehouse(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for the Deployment to become ready")
        );
    }

    #[tokio::test]
    async fn nova_links_to_the_applications_under_the_base_domain() {
        let (client, requests) = keycloak_client(&[], Some(1));
        ensure_nova(&context(client), &platform("none", false), &owner())
            .await
            .expect("a status");
        let requests = requests.lock().expect("requests poisoned");
        let deployment = requests
            .iter()
            .find(|(_, path, _)| path.ends_with("/deployments/nova"))
            .expect("the Deployment");
        let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
        let env = body["spec"]["template"]["spec"]["containers"][0]["env"]
            .as_array()
            .expect("env");
        let domain = env
            .iter()
            .find(|var| var["name"] == "NOVA_BASE_DOMAIN")
            .expect("NOVA_BASE_DOMAIN");
        assert_eq!(domain["value"], "example.com");
    }

    #[tokio::test]
    async fn nova_reads_the_jupyterhub_service_token_and_the_same_idle_timeout_as_the_culler() {
        let (client, requests) = keycloak_client(&[], Some(1));
        ensure_nova(&context(client), &platform("none", false), &owner())
            .await
            .expect("a status");
        let requests = requests.lock().expect("requests poisoned");
        let deployment = requests
            .iter()
            .find(|(_, path, _)| path.ends_with("/deployments/nova"))
            .expect("the Deployment");
        let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
        let env = body["spec"]["template"]["spec"]["containers"][0]["env"]
            .as_array()
            .expect("env");
        let names: Vec<&str> = env.iter().filter_map(|var| var["name"].as_str()).collect();
        assert!(names.contains(&"NOVA_JUPYTERHUB_API_URL"), "{names:?}");
        assert!(names.contains(&"NOVA_JUPYTERHUB_API_TOKEN"), "{names:?}");
        assert!(names.contains(&"NOVA_WORKSPACE_IDLE_SECONDS"), "{names:?}");

        let token = env
            .iter()
            .find(|var| var["name"] == "NOVA_JUPYTERHUB_API_TOKEN")
            .expect("NOVA_JUPYTERHUB_API_TOKEN");
        let source = &token["valueFrom"]["secretKeyRef"];
        assert_eq!(source["name"], "hub");
        assert_eq!(source["key"], "hub.services.nova.apiToken");
        assert_eq!(source["optional"], true);

        // The countdown equals the culler: the hub's `cull.timeout` is what stops an
        // idle server, so the two numbers must not drift apart.
        let golden: serde_json::Value =
            serde_yaml::from_str(include_str!("../values/jupyterhub.yaml")).expect("golden values");
        let cull = golden["cull"]["timeout"].as_i64().expect("cull.timeout");
        let idle = env
            .iter()
            .find(|var| var["name"] == "NOVA_WORKSPACE_IDLE_SECONDS")
            .expect("NOVA_WORKSPACE_IDLE_SECONDS");
        assert_eq!(
            idle["value"],
            cull.to_string().as_str(),
            "Nova's countdown must equal the culler"
        );
    }

    /// A platform spec with ingress switched on, the given identity mode and lakehouse pillar.
    fn platform_with_ingress(mode: &str, lakehouse: bool, dry_run: bool) -> PlatformInstanceSpec {
        let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "namespace": "stardelt",
                "baseDomain": "example.com",
                "dryRun": dry_run,
                "identity": { "mode": mode },
                "pillars": { "lakehouse": lakehouse },
                "ingress": { "enabled": true, "className": "traefik" },
            }
        }))
        .expect("deserialize PlatformInstance");
        instance.spec
    }

    const INGRESSES: &str = "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses";

    #[tokio::test]
    async fn ingress_exists_only_when_it_is_enabled() {
        let (client, requests) = keycloak_client(&[], None);
        assert!(
            ensure_ingress(&context(client), &platform("platform", false), &owner())
                .await
                .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn ingress_dry_run_plans_nova_and_the_identity_provider() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_ingress("platform", true, true),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(status.name, "ingress");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Ingress nova, trino, keycloak")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                format!("{INGRESSES}/nova"),
                format!("{INGRESSES}/trino"),
                format!("{INGRESSES}/keycloak")
            ]
        );
    }

    #[tokio::test]
    async fn ingress_applies_the_objects_with_the_hosts_and_the_class() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_ingress("platform", true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: nova, trino, keycloak")
        );
        let requests = requests.lock().expect("requests poisoned");
        let body = |name: &str| -> serde_json::Value {
            let found = requests
                .iter()
                .find(|(method, path, _)| {
                    method == "PATCH" && path.ends_with(&format!("/ingresses/{name}"))
                })
                .expect("an applied Ingress");
            serde_json::from_str(&found.2).expect("JSON body")
        };
        let nova = body("nova");
        assert_eq!(nova["kind"], "Ingress");
        assert_eq!(nova["spec"]["ingressClassName"], "traefik");
        assert_eq!(nova["spec"]["rules"][0]["host"], "example.com");
        let keycloak = body("keycloak");
        assert_eq!(keycloak["spec"]["rules"][0]["host"], "id.example.com");
    }

    /// A platform spec with `mode: gateway`, the given Gateway (or none) and the lakehouse pillar.
    fn platform_with_gateway(
        gateway: Option<(&str, Option<&str>)>,
        lakehouse: bool,
        dry_run: bool,
    ) -> PlatformInstanceSpec {
        let mut ingress = serde_json::json!({ "enabled": true, "mode": "gateway" });
        if let Some((name, namespace)) = gateway {
            ingress["gateway"] = match namespace {
                Some(namespace) => serde_json::json!({ "name": name, "namespace": namespace }),
                None => serde_json::json!({ "name": name }),
            };
        }
        let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "namespace": "stardelt",
                "baseDomain": "example.com",
                "dryRun": dry_run,
                "identity": { "mode": "platform" },
                "pillars": { "lakehouse": lakehouse },
                "ingress": ingress,
            }
        }))
        .expect("deserialize PlatformInstance");
        instance.spec
    }

    const HTTP_ROUTES: &str = "/apis/gateway.networking.k8s.io/v1/namespaces/stardelt/httproutes";

    #[tokio::test]
    async fn gateway_mode_without_a_gateway_reports_the_sentence_and_renders_nothing() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_gateway(None, true, true),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(status.name, "ingress");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("spec.ingress.gateway is required when spec.ingress.mode is gateway")
        );
        assert!(applied_paths(&requests).is_empty());
    }

    #[tokio::test]
    async fn gateway_mode_plans_http_routes_instead_of_ingresses() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_gateway(Some(("platform", None)), true, true),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(status.name, "ingress");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): HTTPRoute nova, trino, keycloak")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                format!("{HTTP_ROUTES}/nova"),
                format!("{HTTP_ROUTES}/trino"),
                format!("{HTTP_ROUTES}/keycloak")
            ]
        );
        let requests = requests.lock().expect("requests poisoned");
        let body = serde_json::from_str::<serde_json::Value>(
            &requests
                .iter()
                .find(|(method, path, _)| method == "PATCH" && path.ends_with("/httproutes/nova"))
                .expect("an applied HTTPRoute")
                .2,
        )
        .expect("JSON body");
        assert_eq!(body["kind"], "HTTPRoute");
        assert_eq!(body["spec"]["parentRefs"], json!([{ "name": "platform" }]));
        assert_eq!(body["spec"]["hostnames"], json!(["example.com"]));
        assert_eq!(
            body["metadata"]["ownerReferences"][0]["kind"],
            "PlatformInstance"
        );
        assert!(
            requests
                .iter()
                .all(|(_, path, _)| !path.contains("/ingresses/")),
            "mode: gateway renders no Ingress"
        );
    }

    /// An `HTTPRoute` document owned by `owner_uid` whose status reports `Accepted` (or not) for
    /// its single parent.
    fn route_status(name: &str, accepted: bool, owner_uid: &str) -> String {
        let conditions = if accepted {
            serde_json::json!([{ "type": "Accepted", "status": "True" }])
        } else {
            serde_json::json!([{ "type": "Accepted", "status": "False" }])
        };
        serde_json::json!({
            "apiVersion": "gateway.networking.k8s.io/v1",
            "kind": "HTTPRoute",
            "metadata": {
                "name": name,
                "namespace": "stardelt",
                "ownerReferences": [{
                    "apiVersion": "stardelt.io/v1alpha1",
                    "kind": "PlatformInstance",
                    "name": "cluster",
                    "uid": owner_uid,
                }],
            },
            "status": { "parents": [{ "conditions": conditions }] }
        })
        .to_string()
    }

    /// A kube client for the gateway arm: a `PATCH` echoes the applied object; a `GET` of an
    /// `httproutes/<name>` answers that route with `Accepted` when the name is in `accepted` and
    /// not accepted otherwise; a `GET` of an `ingresses/<name>` answers an `Ingress` owned by
    /// `ingress_owner`; a `DELETE` is recorded and answers a `Success` status. Every request is
    /// recorded.
    fn route_client(accepted: &[&str], ingress_owner: &str) -> (kube::Client, Recorded) {
        let requests: Recorded = Arc::default();
        let recorder = requests.clone();
        let accepted: Vec<String> = accepted.iter().map(|name| name.to_string()).collect();
        let ingress_owner = ingress_owner.to_string();
        let service = tower::service_fn(move |request: http::Request<kube::client::Body>| {
            let recorder = recorder.clone();
            let accepted = accepted.clone();
            let ingress_owner = ingress_owner.clone();
            let method = request.method().to_string();
            let path = request.uri().path().to_string();
            async move {
                let body = request
                    .into_body()
                    .collect_bytes()
                    .await
                    .expect("mock body");
                let body = String::from_utf8_lossy(&body).to_string();
                recorder.lock().expect("requests poisoned").push((
                    method.clone(),
                    path.clone(),
                    body.clone(),
                ));
                let name = path.rsplit('/').next().unwrap_or_default().to_string();
                let (status, document) = if method == "PATCH" {
                    (200, body)
                } else if method == "DELETE" {
                    (
                        200,
                        r#"{"kind":"Status","status":"Success","code":200}"#.to_string(),
                    )
                } else if path.contains("/httproutes/") {
                    (
                        200,
                        route_status(
                            &name,
                            accepted.iter().any(|accepted| accepted == &name),
                            &ingress_owner,
                        ),
                    )
                } else if path.contains("/ingresses/") {
                    let document = serde_json::json!({
                        "apiVersion": "networking.k8s.io/v1",
                        "kind": "Ingress",
                        "metadata": {
                            "name": name,
                            "namespace": "stardelt",
                            "ownerReferences": [{
                                "apiVersion": "stardelt.io/v1alpha1",
                                "kind": "PlatformInstance",
                                "name": "cluster",
                                "uid": ingress_owner,
                            }]
                        },
                        "spec": {}
                    });
                    (200, document.to_string())
                } else {
                    (200, "[]".to_string())
                };
                Ok::<_, std::convert::Infallible>(
                    http::Response::builder()
                        .status(status)
                        .header("content-type", "application/json")
                        .body(kube::client::Body::from(document.into_bytes()))
                        .expect("valid mock response"),
                )
            }
        });
        (kube::Client::new(service, "stardelt"), requests)
    }

    /// The paths a request log holds for `method`, in order.
    fn paths_of(requests: &Recorded, method: &str) -> Vec<String> {
        requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .filter(|(recorded, _, _)| recorded == method)
            .map(|(_, path, _)| path.clone())
            .collect()
    }

    #[tokio::test]
    async fn gateway_mode_keeps_the_ingresses_while_a_route_is_not_accepted() {
        let (client, requests) = route_client(&["nova", "keycloak"], &owner().uid);
        let status = ensure_ingress(
            &context(client),
            &platform_with_gateway(Some(("platform", None)), true, false),
            &owner(),
        )
        .await
        .expect("a status");
        let message = status.message.clone().expect("a message");
        assert!(status.ready, "{status:?}");
        assert!(message.contains("keeping the old Ingress"), "{message}");
        assert!(message.contains("not accepted: trino"), "{message}");
        assert!(
            paths_of(&requests, "DELETE").is_empty(),
            "no Ingress may be removed while a route is not accepted: {:?}",
            paths_of(&requests, "DELETE")
        );
    }

    #[tokio::test]
    async fn gateway_mode_removes_the_superseded_ingresses_once_every_route_is_accepted() {
        let (client, requests) = route_client(&["nova", "trino", "keycloak"], &owner().uid);
        let status = ensure_ingress(
            &context(client),
            &platform_with_gateway(Some(("platform", None)), true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: HTTPRoute nova, trino, keycloak; removed Ingress nova, trino, keycloak")
        );
        assert_eq!(
            paths_of(&requests, "DELETE"),
            [
                "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/nova",
                "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/trino",
                "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/keycloak",
            ]
            .map(str::to_string)
        );
    }

    #[tokio::test]
    async fn gateway_mode_removes_no_ingress_of_another_instance() {
        let (client, requests) = route_client(
            &["nova", "trino", "keycloak"],
            "00000000-0000-4000-8000-0000000000ff",
        );
        let status = ensure_ingress(
            &context(client),
            &platform_with_gateway(Some(("platform", None)), true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: HTTPRoute nova, trino, keycloak")
        );
        assert!(
            paths_of(&requests, "DELETE").is_empty(),
            "an Ingress of another instance is not ours to delete: {:?}",
            paths_of(&requests, "DELETE")
        );
    }

    #[tokio::test]
    async fn ingress_mode_removes_the_http_routes_of_the_previous_gateway_mode() {
        let (client, requests) = route_client(&[], &owner().uid);
        let status = ensure_ingress(
            &context(client),
            &platform_with_ingress("platform", true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: nova, trino, keycloak; removed HTTPRoute nova, trino, keycloak")
        );
        assert_eq!(
            paths_of(&requests, "DELETE"),
            [
                "/apis/gateway.networking.k8s.io/v1/namespaces/stardelt/httproutes/nova",
                "/apis/gateway.networking.k8s.io/v1/namespaces/stardelt/httproutes/trino",
                "/apis/gateway.networking.k8s.io/v1/namespaces/stardelt/httproutes/keycloak",
            ]
            .map(str::to_string)
        );
    }

    #[tokio::test]
    async fn ingress_mode_removes_no_http_route_of_another_instance() {
        let (client, requests) = route_client(&[], "00000000-0000-4000-8000-0000000000ff");
        let status = ensure_ingress(
            &context(client),
            &platform_with_ingress("platform", true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: nova, trino, keycloak")
        );
        assert!(
            paths_of(&requests, "DELETE").is_empty(),
            "a route of another instance is not ours to delete: {:?}",
            paths_of(&requests, "DELETE")
        );
    }

    #[tokio::test]
    async fn without_the_lakehouse_pillar_nova_gets_no_ingress() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_ingress("platform", false, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(status.message.as_deref(), Some("applied: keycloak"));
        assert_eq!(applied_paths(&requests), [format!("{INGRESSES}/keycloak")]);
    }

    #[tokio::test]
    async fn without_platform_identity_only_nova_gets_an_ingress() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_ingress("none", true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(status.message.as_deref(), Some("applied: nova"));
        assert_eq!(applied_paths(&requests), [format!("{INGRESSES}/nova")]);
    }

    #[tokio::test]
    async fn ingress_with_nothing_to_publish_says_so_and_applies_nothing() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_ingress("none", false, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("nothing to publish: ingress needs baseDomain and an application that has a host")
        );
        assert!(applied_paths(&requests).is_empty());
    }

    #[tokio::test]
    async fn ingress_publishes_airflow_and_jupyterhub_with_their_pillars() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_apps(true, true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: nova, airflow, jupyterhub")
        );
        assert_eq!(
            applied_paths(&requests),
            vec![
                "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/nova".to_string(),
                "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/airflow".to_string(),
                "/apis/networking.k8s.io/v1/namespaces/stardelt/ingresses/jupyterhub".to_string(),
            ]
        );
    }

    fn platform_with_dashboards_ingress(dashboards: bool, dry_run: bool) -> PlatformInstanceSpec {
        let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "namespace": "stardelt",
                "baseDomain": "example.com",
                "dryRun": dry_run,
                "identity": { "mode": "none" },
                "pillars": { "lakehouse": true, "dashboards": dashboards },
                "ingress": { "enabled": true, "className": "traefik" },
            }
        }))
        .expect("deserialize PlatformInstance");
        instance.spec
    }

    #[tokio::test]
    async fn ingress_publishes_superset_with_the_dashboards_pillar() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_dashboards_ingress(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(status.message.as_deref(), Some("applied: nova, superset"));
        assert_eq!(
            applied_paths(&requests),
            vec![format!("{INGRESSES}/nova"), format!("{INGRESSES}/superset"),]
        );
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_ingress(
            &context(client),
            &platform_with_dashboards_ingress(false, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert_eq!(status.message.as_deref(), Some("applied: nova"));
        assert_eq!(applied_paths(&requests), vec![format!("{INGRESSES}/nova")]);
    }

    #[tokio::test]
    async fn the_airflow_secrets_are_created_once_and_the_fernet_key_has_its_format() {
        let (client, store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("none", false);
        let status =
            ensure_generated_secrets(&ctx, &spec, "airflow-secrets", &crate::airflow::SECRETS)
                .await;
        assert!(status.ready, "{status:?}");
        assert_eq!(status.name, "airflow-secrets");
        assert_eq!(status.message.as_deref(), Some("ready: created 5 / kept 0"));
        assert_eq!(patch_count(&requests), 5);
        let fernet = applied_secret(&requests, "airflow-fernet-key");
        let value = fernet["data"]["fernet-key"].as_str().expect("a key");
        // 44 characters of url-safe base64, stored base64 again: 60 characters, one padding sign.
        assert_eq!(value.len(), 60);
        assert!(value.ends_with('='));
        let webserver = applied_secret(&requests, "airflow-webserver-key");
        assert_base64_of_48_bytes(
            webserver["data"]["webserver-secret-key"]
                .as_str()
                .expect("a key"),
        );
        assert_base64_of_48_bytes(webserver["data"]["api-secret-key"].as_str().expect("a key"));
        let nova_api = applied_secret(&requests, "airflow-nova-api");
        assert_eq!(
            nova_api["data"]["username"], "bm92YS1hcGk=",
            "base64 of nova-api"
        );

        // A second reconcile reads the stored Secrets and rewrites nothing.
        let before = store.lock().expect("store poisoned").clone();
        let again =
            ensure_generated_secrets(&ctx, &spec, "airflow-secrets", &crate::airflow::SECRETS)
                .await;
        assert_eq!(again.message.as_deref(), Some("ready: created 0 / kept 5"));
        assert_eq!(patch_count(&requests), 5, "a reconcile may not write");
        assert_eq!(*store.lock().expect("store poisoned"), before);
    }

    #[tokio::test]
    async fn an_airflow_secret_that_lacks_its_fernet_key_gets_one_and_keeps_its_other_keys() {
        let initial = BTreeMap::from([(
            "airflow-fernet-key".to_string(),
            secret_object("airflow-fernet-key", &[("other", "b2xk")]),
        )]);
        let (client, store, _requests) = identity_client(initial);
        let status = ensure_generated_secrets(
            &context(client),
            &platform("none", false),
            "airflow-secrets",
            &crate::airflow::SECRETS[..1],
        )
        .await;
        assert!(status.ready, "{status:?}");
        let store = store.lock().expect("store poisoned");
        let data = store["airflow-fernet-key"]["data"]
            .as_object()
            .expect("data");
        assert_eq!(data["other"], "b2xk", "an existing key is untouched");
        assert_eq!(data["fernet-key"].as_str().expect("a key").len(), 60);
    }

    fn platform_with_pipelines(pipelines: bool, dry_run: bool) -> PlatformInstanceSpec {
        let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "namespace": "stardelt",
                "dryRun": dry_run,
                "pillars": { "pipelines": pipelines },
            }
        }))
        .expect("deserialize PlatformInstance");
        instance.spec
    }

    fn platform_with_dashboards(dashboards: bool, dry_run: bool) -> PlatformInstanceSpec {
        let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "namespace": "stardelt",
                "dryRun": dry_run,
                "pillars": { "dashboards": dashboards },
            }
        }))
        .expect("deserialize PlatformInstance");
        instance.spec
    }

    fn platform_with_apps(pipelines: bool, notebooks: bool, dry_run: bool) -> PlatformInstanceSpec {
        let instance: crate::crd::PlatformInstance = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "PlatformInstance",
            "metadata": { "name": "cluster" },
            "spec": {
                "namespace": "stardelt",
                "baseDomain": "example.com",
                "dryRun": dry_run,
                "identity": { "mode": "none" },
                "pillars": { "lakehouse": true, "pipelines": pipelines, "notebooks": notebooks },
                "ingress": { "enabled": true, "className": "traefik" },
            }
        }))
        .expect("deserialize PlatformInstance");
        instance.spec
    }

    #[tokio::test]
    async fn the_airflow_steps_exist_only_with_the_pipelines_pillar() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform_with_pipelines(false, false);
        assert!(ensure_airflow_secrets(&ctx, &spec).await.is_none());
        assert!(ensure_airflow_rbac(&ctx, &spec, &owner()).await.is_none());
        assert!(
            ensure_airflow_group_roles(&ctx, &spec, &owner())
                .await
                .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn airflow_secrets_are_created_for_the_pipelines_pillar() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        let status =
            ensure_airflow_secrets(&context(client), &platform_with_pipelines(true, false))
                .await
                .expect("a status");
        assert_eq!(status.name, "airflow-secrets");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.message.as_deref(), Some("ready: created 5 / kept 0"));
        assert_eq!(patch_count(&requests), 5);
    }

    #[tokio::test]
    async fn superset_secrets_exist_only_with_the_dashboards_pillar() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        assert!(
            ensure_superset_secrets(&context(client), &platform_with_dashboards(false, false))
                .await
                .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn superset_secrets_are_created_for_the_dashboards_pillar() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        let status =
            ensure_superset_secrets(&context(client), &platform_with_dashboards(true, false))
                .await
                .expect("a status");
        assert_eq!(status.name, "superset-secrets");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.message.as_deref(), Some("ready: created 3 / kept 0"));
        assert_eq!(patch_count(&requests), 3);
    }

    #[tokio::test]
    async fn pg_dumps_follow_the_two_pillars() {
        let (client, _requests) = keycloak_client(&[], None);
        let ctx = context(client);
        assert!(
            ensure_pg_dumps(&ctx, &platform_with_dashboards(false, false), &owner())
                .await
                .is_none()
        );
        let (client, requests) = keycloak_client(&[], None);
        let mut spec = platform_with_apps(false, false, false);
        spec.pillars.dashboards = true;
        let status = ensure_pg_dumps(&context(client), &spec, &owner())
            .await
            .expect("a status");
        assert_eq!(status.message.as_deref(), Some("applied: superset-pg-dump"));
        assert!(status.ready, "{status:?}");
        assert_eq!(
            applied_paths(&requests),
            vec!["/apis/batch/v1/namespaces/stardelt/cronjobs/superset-pg-dump".to_string()]
        );
        let (client, requests) = keycloak_client(&[], None);
        let mut spec = platform_with_apps(true, false, false);
        spec.pillars.dashboards = true;
        let status = ensure_pg_dumps(&context(client), &spec, &owner())
            .await
            .expect("a status");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: superset-pg-dump, airflow-pg-dump")
        );
        assert!(status.ready, "{status:?}");
        assert_eq!(
            applied_paths(&requests),
            vec![
                "/apis/batch/v1/namespaces/stardelt/cronjobs/superset-pg-dump".to_string(),
                "/apis/batch/v1/namespaces/stardelt/cronjobs/airflow-pg-dump".to_string(),
            ]
        );
    }

    #[tokio::test]
    async fn pg_dumps_dry_run_applies_with_dry_run_and_writes_nothing() {
        let (client, _requests) = keycloak_client(&[], None);
        let mut spec = platform_with_apps(true, false, true);
        spec.pillars.dashboards = true;
        let status = ensure_pg_dumps(&context(client), &spec, &owner())
            .await
            .expect("a status");
        assert!(
            status
                .message
                .as_deref()
                .unwrap()
                .starts_with("planned (dry-run):")
        );
        assert!(!status.ready);
    }

    #[tokio::test]
    async fn superset_rbac_and_group_roles_exist_only_with_the_dashboards_pillar() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform_with_dashboards(false, false);
        assert!(ensure_superset_rbac(&ctx, &spec, &owner()).await.is_none());
        assert!(
            ensure_superset_group_roles(&ctx, &spec, &owner())
                .await
                .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn superset_rbac_applies_the_service_account_role_and_binding() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_superset_rbac(
            &context(client),
            &platform_with_dashboards(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.name, "superset-rbac");
        assert_eq!(status.message.as_deref(), Some("applied: superset-rbac"));
        let core = "/api/v1/namespaces/stardelt";
        let rbac = "/apis/rbac.authorization.k8s.io/v1/namespaces/stardelt";
        assert_eq!(
            applied_paths(&requests),
            [
                format!("{core}/serviceaccounts/superset"),
                format!("{rbac}/roles/superset-group-roles"),
                format!("{rbac}/rolebindings/superset-group-roles"),
            ]
        );
    }

    #[tokio::test]
    async fn superset_group_roles_applies_the_config_map_and_cron_job() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_superset_group_roles(
            &context(client),
            &platform_with_dashboards(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: superset-group-roles")
        );
        let core = "/api/v1/namespaces/stardelt";
        let batch = "/apis/batch/v1/namespaces/stardelt";
        assert_eq!(
            applied_paths(&requests),
            [
                format!("{core}/configmaps/superset-group-roles"),
                format!("{batch}/cronjobs/superset-group-roles"),
            ]
        );
    }

    #[tokio::test]
    async fn superset_group_roles_dry_run_says_planned_and_is_not_ready() {
        let (client, _requests) = keycloak_client(&[], None);
        let status = ensure_superset_group_roles(
            &context(client),
            &platform_with_dashboards(true, true),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): ConfigMap and CronJob superset-group-roles")
        );
    }

    #[tokio::test]
    async fn airflow_rbac_applies_the_role_then_its_binding() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_airflow_rbac(
            &context(client),
            &platform_with_pipelines(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.name, "airflow-rbac");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: airflow-pipeline-reader")
        );
        let rbac = "/apis/rbac.authorization.k8s.io/v1/namespaces/stardelt";
        assert_eq!(
            applied_paths(&requests),
            [
                format!("{rbac}/roles/airflow-pipeline-reader"),
                format!("{rbac}/rolebindings/airflow-pipeline-reader"),
            ]
        );
    }

    #[tokio::test]
    async fn airflow_rbac_dry_run_says_planned_and_is_not_ready() {
        let (client, _requests) = keycloak_client(&[], None);
        let status = ensure_airflow_rbac(
            &context(client),
            &platform_with_pipelines(true, true),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Role and RoleBinding airflow-pipeline-reader")
        );
    }

    #[tokio::test]
    async fn airflow_group_roles_applies_the_service_account_config_map_binding_and_job() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_airflow_group_roles(
            &context(client),
            &platform_with_pipelines(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: airflow-group-roles")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/api/v1/namespaces/stardelt/serviceaccounts/airflow-group-roles",
                "/api/v1/namespaces/stardelt/configmaps/airflow-group-roles",
                "/apis/rbac.authorization.k8s.io/v1/namespaces/stardelt/rolebindings/airflow-group-roles",
                "/apis/batch/v1/namespaces/stardelt/cronjobs/airflow-group-roles",
            ]
        );
    }

    #[tokio::test]
    async fn a_pinned_airflow_override_reaches_the_group_roles_cron_job() {
        let pinned = "ghcr.io/stardelt/airflow:dev@sha256:1111111111111111111111111111111111111111111111111111111111111111";
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_airflow_group_roles_with_lookup(
            &context(client),
            &platform_with_pipelines(true, false),
            &owner(),
            |_| Some(pinned.to_string()),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        let requests = requests.lock().expect("requests poisoned");
        let cron_job = requests
            .iter()
            .find(|(_, path, _)| path.ends_with("/cronjobs/airflow-group-roles"))
            .expect("the CronJob");
        let body: serde_json::Value = serde_json::from_str(&cron_job.2).expect("JSON body");
        assert_eq!(
            body["spec"]["jobTemplate"]["spec"]["template"]["spec"]["containers"][0]["image"],
            serde_json::json!(pinned)
        );
    }

    #[tokio::test]
    async fn airflow_group_roles_dry_run_says_planned_and_is_not_ready() {
        let (client, _requests) = keycloak_client(&[], None);
        let status = ensure_airflow_group_roles(
            &context(client),
            &platform_with_pipelines(true, true),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some(
                "planned (dry-run): ServiceAccount, ConfigMap, RoleBinding and CronJob airflow-group-roles"
            )
        );
    }

    #[tokio::test]
    async fn nova_waits_for_the_airflow_service_user_password_only_with_the_pipelines_pillar() {
        // Everything else exists; only the Airflow password Secret is missing.
        let (client, requests) = keycloak_client(&["airflow-nova-api"], None);
        let with = platform_with_pipelines(true, false);
        let status = ensure_nova(&context(client), &with, &owner())
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for secrets: airflow-nova-api")
        );
        assert!(applied_paths(&requests).is_empty());

        let (client, requests) = keycloak_client(&["airflow-nova-api"], Some(1));
        let without = platform_with_lakehouse(true, false);
        let status = ensure_nova(&context(client), &without, &owner())
            .await
            .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(applied_paths(&requests).len(), 22);
    }

    #[tokio::test]
    async fn nova_points_at_airflow_when_the_pipelines_pillar_is_on() {
        let (client, requests) = keycloak_client(&[], Some(1));
        let status = ensure_nova(
            &context(client),
            &platform_with_pipelines(true, false),
            &owner(),
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        let requests = requests.lock().expect("requests poisoned");
        let deployment = requests
            .iter()
            .find(|(_, path, _)| path.ends_with("/deployments/nova"))
            .expect("the Deployment");
        let body: serde_json::Value = serde_json::from_str(&deployment.2).expect("JSON body");
        let env = body["spec"]["template"]["spec"]["containers"][0]["env"]
            .as_array()
            .expect("env");
        let names: Vec<&str> = env.iter().filter_map(|e| e["name"].as_str()).collect();
        assert!(names.contains(&"NOVA_AIRFLOW_URL"), "{names:?}");
        assert!(names.contains(&"NOVA_AIRFLOW_PASSWORD"), "{names:?}");
    }

    fn lakehouse_with_storage(storage: &str, dry_run: bool) -> Lakehouse {
        serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Lakehouse",
            "metadata": { "name": "main", "namespace": "data", "uid": "u-1" },
            "spec": { "dryRun": dry_run, "storage": { "implementation": storage } }
        }))
        .expect("deserialize Lakehouse")
    }

    #[tokio::test]
    async fn no_notebooks_bucket_is_made_in_an_object_store_of_your_own() {
        let (client, requests) = mock_client(true);
        let status = ensure_notebooks_bucket(
            &context(client),
            &lakehouse_with_storage("byoS3", false),
            "data",
            &[],
        )
        .await;
        assert!(status.is_none());
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn the_notebooks_bucket_waits_for_the_object_store_secret_and_applies_nothing() {
        let (client, requests) = mock_client(false);
        let status = ensure_notebooks_bucket(
            &context(client),
            &lakehouse_with_storage("seaweedfs", false),
            "data",
            &[],
        )
        .await
        .expect("a status");
        assert_eq!(status.name, "notebooks-bucket");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for Secret stardelt-s3-creds")
        );
        assert_eq!(patch_count(&requests), 0);
    }

    #[tokio::test]
    async fn the_notebooks_bucket_job_is_applied_once_the_secret_exists() {
        let (client, requests) = mock_client(true);
        let status = ensure_notebooks_bucket(
            &context(client),
            &lakehouse_with_storage("seaweedfs", false),
            "data",
            &[],
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(status.message.as_deref(), Some("the bucket Job is running"));
        let name = notebooks_bucket_job_name(&s3_endpoint("data"));
        assert_eq!(
            applied_paths(&requests),
            [format!("/apis/batch/v1/namespaces/data/jobs/{name}")]
        );
    }

    #[tokio::test]
    async fn a_finished_notebooks_bucket_job_is_remembered_and_not_applied_again() {
        let name = notebooks_bucket_job_name(&s3_endpoint("data"));
        let previous = [ComponentStatus {
            name: "notebooks-bucket".into(),
            ready: true,
            message: None,
            applied_hash: Some(name.clone()),
        }];
        let (client, requests) = mock_client(true);
        let status = ensure_notebooks_bucket(
            &context(client),
            &lakehouse_with_storage("seaweedfs", false),
            "data",
            &previous,
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.applied_hash.as_deref(), Some(name.as_str()));
        assert_eq!(patch_count(&requests), 0);
    }

    #[tokio::test]
    async fn no_volumes_bucket_is_made_in_an_object_store_of_your_own() {
        let (client, requests) = mock_client(true);
        let status = ensure_volumes_bucket(
            &context(client),
            &lakehouse_with_storage("byoS3", false),
            "data",
            &[],
        )
        .await;
        assert!(status.is_none());
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn the_volumes_bucket_job_is_applied_once_the_secret_exists() {
        let (client, requests) = mock_client(true);
        let status = ensure_volumes_bucket(
            &context(client),
            &lakehouse_with_storage("seaweedfs", false),
            "data",
            &[],
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(status.message.as_deref(), Some("the bucket Job is running"));
        let name = volumes_bucket_job_name(&s3_endpoint("data"));
        assert_eq!(
            applied_paths(&requests),
            [format!("/apis/batch/v1/namespaces/data/jobs/{name}")]
        );
    }

    #[tokio::test]
    async fn a_finished_volumes_bucket_job_is_remembered_and_not_applied_again() {
        let name = volumes_bucket_job_name(&s3_endpoint("data"));
        let previous = [ComponentStatus {
            name: "volumes-bucket".into(),
            ready: true,
            message: None,
            applied_hash: Some(name.clone()),
        }];
        let (client, requests) = mock_client(true);
        let status = ensure_volumes_bucket(
            &context(client),
            &lakehouse_with_storage("seaweedfs", false),
            "data",
            &previous,
        )
        .await
        .expect("a status");
        assert!(status.ready, "{status:?}");
        assert_eq!(status.applied_hash.as_deref(), Some(name.as_str()));
        assert_eq!(patch_count(&requests), 0);
    }

    #[tokio::test]
    async fn the_notebooks_bucket_dry_run_plans_and_touches_nothing() {
        let (client, requests) = mock_client(true);
        let status = ensure_notebooks_bucket(
            &context(client),
            &lakehouse_with_storage("seaweedfs", true),
            "data",
            &[],
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(status.message.as_deref(), Some("planned (dry-run)"));
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn the_archive_is_applied_once_the_s3_secret_exists() {
        let (client, requests) = mock_client(true);
        let status = ensure_archive(
            &context(client),
            &lakehouse_with_storage("seaweedfs", false),
            "data",
            &[],
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("the archive bucket Job is running")
        );
        let name = archive_bucket_job_name(&s3_endpoint("data"));
        assert_eq!(
            applied_paths(&requests),
            [format!("/apis/batch/v1/namespaces/data/jobs/{name}")]
        );
    }

    #[tokio::test]
    async fn the_archive_waits_for_the_bucket_job_before_the_cron_job() {
        let (client, requests) = mock_client(true);
        let status = ensure_archive(
            &context(client),
            &lakehouse_with_storage("seaweedfs", false),
            "data",
            &[],
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("the archive bucket Job is running")
        );
        let name = archive_bucket_job_name(&s3_endpoint("data"));
        let paths = applied_paths(&requests);
        assert!(paths.contains(&format!("/apis/batch/v1/namespaces/data/jobs/{name}")));
        assert!(
            !paths
                .iter()
                .any(|p| p.contains("/cronjobs/lakehouse-backup"))
        );
    }

    #[tokio::test]
    async fn the_archive_is_absent_without_the_seaweedfs_store() {
        let (client, requests) = mock_client(true);
        let status = ensure_archive(
            &context(client),
            &lakehouse_with_storage("byoS3", false),
            "data",
            &[],
        )
        .await;
        assert!(status.is_none());
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn catalog_database_applies_the_cluster_then_its_daily_backup() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_catalog_database(&context(client), &lakehouse(), "stardelt").await;
        assert_eq!(status.name, "catalog-database");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for the database to become Ready")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/lakekeeper-pg",
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/lakekeeper-pg-daily",
            ]
        );
    }

    #[tokio::test]
    async fn catalog_database_dry_run_plans_only_the_cluster() {
        let mut lh = lakehouse();
        lh.spec.dry_run = true;
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_catalog_database(&context(client), &lh, "stardelt").await;
        assert_eq!(status.name, "catalog-database");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): Cluster lakekeeper-pg")
        );
        assert_eq!(
            applied_paths(&requests),
            ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/lakekeeper-pg"]
        );
    }

    #[tokio::test]
    async fn the_openfga_database_applies_its_cluster_and_backup() {
        let (client, requests) = keycloak_client(&[], None);
        let lh = lakehouse();
        let status = ensure_openfga_database(&context(client), &lh, "stardelt").await;
        assert_eq!(status.name, "openfga-database");
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/openfga-pg",
                "/apis/postgresql.cnpg.io/v1/namespaces/stardelt/scheduledbackups/openfga-pg-daily",
            ]
        );
    }

    #[tokio::test]
    async fn the_openfga_database_dry_run_plans_only_the_cluster() {
        let (client, requests) = keycloak_client(&[], None);
        let mut lh = lakehouse();
        lh.spec.dry_run = true;
        let status = ensure_openfga_database(&context(client), &lh, "stardelt").await;
        assert_eq!(status.name, "openfga-database");
        assert!(!status.ready);
        assert!(
            status
                .message
                .as_deref()
                .unwrap_or("")
                .starts_with("planned (dry-run):")
        );
        assert_eq!(
            applied_paths(&requests),
            ["/apis/postgresql.cnpg.io/v1/namespaces/stardelt/clusters/openfga-pg"]
        );
    }

    #[tokio::test]
    async fn access_sync_waits_for_its_catalog_client() {
        let (client, _store, _requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("platform", false);
        let status = ensure_access_sync(&ctx, &spec, &owner())
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("waiting for Secret sp-catalog-operator")
        );
        assert_eq!(patch_count(&_requests), 0);
    }

    #[tokio::test]
    async fn access_sync_applies_the_role_twins_and_the_cron_job() {
        let (client, store, requests) = identity_client(BTreeMap::new());
        {
            let mut s = store.lock().expect("store poisoned");
            s.insert(
                "sp-catalog-operator".to_string(),
                serde_json::json!({"apiVersion":"v1","kind":"Secret","metadata":{"name":"sp-catalog-operator"}}),
            );
        }
        let ctx = context(client);
        let spec = platform("platform", false);
        let status = ensure_access_sync(&ctx, &spec, &owner())
            .await
            .expect("a status");
        assert!(status.ready);
        let paths = applied_paths(&requests);
        assert_eq!(paths.len(), 8);
        for (p, suffix) in paths.iter().zip([
            "/serviceaccounts/access-sync",
            "/configmaps/access-sync",
            "/roles/access-sync",
            "/rolebindings/access-sync",
            "/api/v1/namespaces/stardelt-compute",
            "/roles/access-sync",
            "/rolebindings/access-sync",
            "/cronjobs/access-sync",
        ]) {
            assert!(p.ends_with(suffix), "{p}");
        }
        assert!(paths[3].contains("/namespaces/stardelt/"), "{}", paths[3]);
        assert!(
            paths[5].contains("/namespaces/stardelt-compute/"),
            "{}",
            paths[5]
        );
        assert!(
            paths[6].contains("/namespaces/stardelt-compute/"),
            "{}",
            paths[6]
        );
        // The compute twin's subject must stay the platform ServiceAccount.
        let reqs = requests.lock().expect("requests poisoned");
        let bindings: Vec<_> = reqs
            .iter()
            .filter(|(_, p, _)| p.contains("/rolebindings/access-sync"))
            .cloned()
            .collect();
        assert_eq!(bindings.len(), 2);
        let compute_body: serde_json::Value = serde_json::from_str(&bindings[1].2).expect("json");
        assert_eq!(compute_body["metadata"]["namespace"], "stardelt-compute");
        assert_eq!(compute_body["subjects"][0]["namespace"], "stardelt");
        // The compute Role reads ServiceAccounts and nothing else.
        let (_, _, role) = reqs
            .iter()
            .find(|(m, p, _)| {
                m == "PATCH" && p.contains("/namespaces/stardelt-compute/roles/access-sync")
            })
            .expect("the compute Role");
        let role: serde_json::Value = serde_json::from_str(role).expect("json");
        assert_eq!(
            role["rules"],
            json!([{"apiGroups": [""], "resources": ["serviceaccounts"], "verbs": ["get"]}])
        );
    }

    #[tokio::test]
    async fn the_access_sync_cron_job_carries_the_platform_instance_owner_reference() {
        let (client, requests) = keycloak_client(&[], None);
        let status = ensure_access_sync(&context(client), &platform("platform", false), &owner())
            .await
            .expect("a status");
        assert_eq!(status.name, "access-sync");
        let requests = requests.lock().expect("requests poisoned");
        let (_, _, body) = requests
            .iter()
            .find(|(method, path, _)| method == "PATCH" && path.ends_with("/cronjobs/access-sync"))
            .expect("the CronJob is applied");
        let body: serde_json::Value = serde_json::from_str(body).expect("JSON body");
        let reference = &body["metadata"]["ownerReferences"][0];
        assert_eq!(reference["kind"], json!("PlatformInstance"));
        assert_eq!(reference["name"], json!("cluster"));
        assert_eq!(reference["controller"], json!(true));
    }

    #[tokio::test]
    async fn trino_config_maps_are_created_only_when_absent() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client.clone());
        let spec = platform("platform", false);
        let status = ensure_trino_config_maps(&ctx, &spec)
            .await
            .expect("a status");
        assert!(status.ready);
        assert_eq!(status.message.as_deref(), Some("created 2 / kept 0"));
        let count_before = patch_count(&requests);
        assert!(count_before >= 2);

        // second call with objects now in store
        let ctx2 = context(client);
        let status2 = ensure_trino_config_maps(&ctx2, &spec)
            .await
            .expect("a status");
        assert!(status2.ready);
        assert_eq!(status2.message.as_deref(), Some("created 0 / kept 2"));
        assert_eq!(patch_count(&requests), count_before);
    }

    #[tokio::test]
    async fn trino_config_maps_exist_with_an_external_identity_provider() {
        let (client, _store, _requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("external", false);
        let status = ensure_trino_config_maps(&ctx, &spec)
            .await
            .expect("a status");
        assert!(status.ready);
    }

    #[tokio::test]
    async fn access_sync_is_absent_without_the_platform_identity() {
        let (client, _store, _requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("external", false);
        assert!(ensure_access_sync(&ctx, &spec, &owner()).await.is_none());
    }

    #[tokio::test]
    async fn trino_tls_creates_the_anchor_once_identity_is_platform() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("platform", false);
        let status = ensure_trino_tls(&ctx, &spec).await.expect("a status");
        assert!(status.ready);
        let paths = applied_paths(&requests);
        let cert_paths: Vec<String> = paths
            .into_iter()
            .filter(|p| p.contains("/apis/cert-manager.io/v1/"))
            .collect();
        assert_eq!(cert_paths.len(), 4);
        assert!(cert_paths[0].contains("/issuers/"));
        assert!(cert_paths[1].contains("/certificates/"));
        assert!(cert_paths[2].contains("/issuers/"));
        assert!(cert_paths[3].contains("/certificates/"));
        let reqs = requests.lock().expect("requests poisoned");
        let cert_reqs: Vec<_> = reqs
            .iter()
            .filter(|(_, p, _)| p.contains("/apis/cert-manager.io/v1/"))
            .cloned()
            .collect();
        let kinds: Vec<String> = (0..4)
            .map(|i| {
                let body: serde_json::Value = serde_json::from_str(&cert_reqs[i].2).expect("json");
                body["kind"].as_str().unwrap_or("").to_string()
            })
            .collect();
        assert_eq!(
            kinds,
            vec!["Issuer", "Certificate", "Issuer", "Certificate"]
        );
        let coord: serde_json::Value = serde_json::from_str(&cert_reqs[3].2).expect("json");
        assert_eq!(
            coord["spec"]["keystores"]["pkcs12"]["passwordSecretRef"]["name"],
            "trino-tls-keystore"
        );
        let dns = coord["spec"]["dnsNames"].as_array().expect("dnsNames");
        assert_eq!(dns.len(), 4);
    }

    #[tokio::test]
    async fn trino_tls_is_skipped_without_an_identity_provider() {
        let (client, _store, _requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("none", false);
        assert!(ensure_trino_tls(&ctx, &spec).await.is_none());
    }

    #[tokio::test]
    async fn trino_tls_is_created_for_an_external_identity_provider() {
        let (client, _store, requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("external", false);
        let status = ensure_trino_tls(&ctx, &spec).await.expect("a status");
        assert!(status.ready);
        let cert_paths: Vec<String> = applied_paths(&requests)
            .into_iter()
            .filter(|p| p.contains("/apis/cert-manager.io/v1/"))
            .collect();
        assert_eq!(cert_paths.len(), 4);
    }

    #[tokio::test]
    async fn trino_auth_secrets_are_created_once() {
        let (client, store, _requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("platform", false);
        let status = ensure_trino_auth_secrets(&ctx, &spec)
            .await
            .expect("a status");
        assert!(status.ready);
        assert_eq!(status.name, "trino-auth-secrets");
        let store = store.lock().expect("store poisoned");
        let internal = store
            .get("trino-internal-secret")
            .expect("trino-internal-secret");
        assert!(
            internal
                .get("data")
                .and_then(|d| d.get("shared-secret"))
                .is_some()
        );
        let trino_pwd = store.get("trino-password-db").expect("trino-password-db");
        if let Some(s) = trino_pwd
            .get("stringData")
            .and_then(|d| d.get("password.db"))
            .and_then(|v| v.as_str())
        {
            assert!(s.starts_with("superset:$2y$"));
            assert!(s.contains("$10$"));
        } else if let Some(s) = trino_pwd
            .get("data")
            .and_then(|d| d.get("password.db"))
            .and_then(|v| v.as_str())
        {
            assert!(s.contains("$2") || s.starts_with("c3Vw"));
        } else {
            panic!("password.db not found");
        }
    }

    #[tokio::test]
    async fn trino_auth_secrets_complete_an_existing_password_secret() {
        let mut initial = BTreeMap::new();
        initial.insert(
            "trino-password-db".to_string(),
            serde_json::json!({
                "apiVersion": "v1",
                "kind": "Secret",
                "metadata": { "name": "trino-password-db" },
                "stringData": { "password": "s3cret" },
                "data": {}
            }),
        );
        let (client, _store, requests) = identity_client(initial);
        let ctx = context(client);
        let spec = platform("platform", false);
        let status = ensure_trino_auth_secrets(&ctx, &spec)
            .await
            .expect("a status");
        assert!(status.ready);
        assert_eq!(status.message.as_deref(), Some("added password.db"));
        let reqs = requests.lock().expect("requests poisoned");
        let patch_reqs: Vec<_> = reqs
            .iter()
            .filter(|(method, path, _)| {
                method == "PATCH" && path.ends_with("/secrets/trino-password-db")
            })
            .collect();
        assert_eq!(patch_reqs.len(), 1);
        let body: serde_json::Value = serde_json::from_str(&patch_reqs[0].2).expect("JSON body");
        assert!(body.get("data").is_none());
        assert_eq!(
            body["stringData"]
                .as_object()
                .unwrap()
                .keys()
                .collect::<Vec<_>>(),
            vec!["password.db"]
        );
    }

    #[tokio::test]
    async fn trino_auth_secrets_are_skipped_without_an_identity_provider() {
        let (client, _store, _requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("none", false);
        assert!(ensure_trino_auth_secrets(&ctx, &spec).await.is_none());
    }

    #[tokio::test]
    async fn trino_auth_secrets_are_created_for_an_external_identity_provider() {
        let (client, store, _requests) = identity_client(BTreeMap::new());
        let ctx = context(client);
        let spec = platform("external", false);
        let status = ensure_trino_auth_secrets(&ctx, &spec)
            .await
            .expect("a status");
        assert!(status.ready);
        let store = store.lock().expect("store poisoned");
        assert!(store.get("trino-internal-secret").is_some());
        assert!(store.get("trino-password-db").is_some());
    }

    #[tokio::test]
    async fn the_catalog_network_policy_exists_only_for_lakekeeper() {
        let (client, requests) = mock_client(false);
        let status = ensure_lakekeeper_network_policy(&context(client), &lakehouse(), "data")
            .await
            .expect("a status");
        assert_eq!(status.name, "lakekeeper-network-policy");
        let paths = applied_paths(&requests);
        assert_eq!(
            paths.last().cloned().unwrap_or_default(),
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/lakekeeper-ingress"
        );

        let lh_polaris: Lakehouse = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Lakehouse",
            "metadata": { "name": "main", "namespace": "data", "uid": "u-1" },
            "spec": {
                "dryRun": false,
                "catalog": { "implementation": "polaris" }
            }
        }))
        .expect("deserialize Lakehouse");
        let (client2, requests2) = mock_client(false);
        let status2 =
            ensure_lakekeeper_network_policy(&context(client2), &lh_polaris, "data").await;
        assert!(status2.is_none());
        assert!(requests2.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn the_catalog_network_policy_dry_run_writes_nothing() {
        let mut lh = lakehouse();
        lh.spec.dry_run = true;
        let (client, _requests) = mock_client(false);
        let status = ensure_lakekeeper_network_policy(&context(client), &lh, "data")
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): NetworkPolicy lakekeeper-ingress")
        );
    }

    #[tokio::test]
    async fn the_permission_store_network_policy_is_applied() {
        let (client, requests) = mock_client(false);
        let status = ensure_openfga_network_policy(&context(client), &lakehouse(), "data")
            .await
            .expect("a status");
        assert!(status.ready);
        let paths = applied_paths(&requests);
        assert_eq!(
            paths.last().cloned().unwrap_or_default(),
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/openfga-ingress"
        );
    }

    #[tokio::test]
    async fn the_catalog_database_network_policy_is_applied_for_lakekeeper_only() {
        let (client, requests) = mock_client(false);
        let status = ensure_lakekeeper_pg_network_policy(&context(client), &lakehouse(), "data")
            .await
            .expect("a status");
        assert_eq!(status.name, "lakekeeper-pg-network-policy");
        assert!(status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("applied: lakekeeper-pg-ingress")
        );
        let paths = applied_paths(&requests);
        assert_eq!(
            paths.last().cloned().unwrap_or_default(),
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/lakekeeper-pg-ingress"
        );

        let lh_polaris: Lakehouse = serde_json::from_value(serde_json::json!({
            "apiVersion": "stardelt.io/v1alpha1",
            "kind": "Lakehouse",
            "metadata": { "name": "main", "namespace": "data", "uid": "u-1" },
            "spec": {
                "dryRun": false,
                "catalog": { "implementation": "polaris" }
            }
        }))
        .expect("deserialize Lakehouse");
        let (client2, requests2) = mock_client(false);
        let status2 =
            ensure_lakekeeper_pg_network_policy(&context(client2), &lh_polaris, "data").await;
        assert!(status2.is_none());
        assert!(requests2.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn the_catalog_database_network_policy_dry_run_writes_nothing() {
        let mut lh = lakehouse();
        lh.spec.dry_run = true;
        let (client, _requests) = mock_client(false);
        let status = ensure_lakekeeper_pg_network_policy(&context(client), &lh, "data")
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): NetworkPolicy lakekeeper-pg-ingress")
        );
    }

    #[tokio::test]
    async fn the_permission_store_database_network_policy_is_applied() {
        let (client, requests) = mock_client(false);
        let status = ensure_openfga_pg_network_policy(&context(client), &lakehouse(), "data")
            .await
            .expect("a status");
        assert_eq!(status.name, "openfga-pg-network-policy");
        assert!(status.ready);
        let paths = applied_paths(&requests);
        assert_eq!(
            paths.last().cloned().unwrap_or_default(),
            "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/openfga-pg-ingress"
        );
    }

    #[tokio::test]
    async fn platform_cnpg_network_policies_exist_only_with_their_component() {
        let (client, requests) = mock_client(false);
        assert!(
            ensure_keycloak_pg_network_policy(
                &context(client.clone()),
                &platform("none", false),
                "stardelt"
            )
            .await
            .is_none()
        );
        assert!(
            ensure_nova_pg_network_policy(
                &context(client.clone()),
                &platform_with_lakehouse(false, false),
                "stardelt"
            )
            .await
            .is_none()
        );
        assert!(
            ensure_superset_pg_network_policy(
                &context(client.clone()),
                &platform_with_dashboards(false, false),
                "stardelt"
            )
            .await
            .is_none()
        );
        assert!(
            ensure_airflow_pg_network_policy(
                &context(client.clone()),
                &platform_with_pipelines(false, false),
                "stardelt"
            )
            .await
            .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn platform_cnpg_network_policies_are_applied_for_each_component() {
        let (client, requests) = mock_client(false);
        let keycloak = ensure_keycloak_pg_network_policy(
            &context(client.clone()),
            &platform("platform", false),
            "stardelt",
        )
        .await
        .expect("a status");
        assert_eq!(keycloak.name, "keycloak-pg-network-policy");
        assert_eq!(
            keycloak.message.as_deref(),
            Some("applied: keycloak-pg-ingress")
        );
        let nova = ensure_nova_pg_network_policy(
            &context(client.clone()),
            &platform_with_lakehouse(true, false),
            "stardelt",
        )
        .await
        .expect("a status");
        assert_eq!(nova.name, "nova-pg-network-policy");
        assert_eq!(nova.message.as_deref(), Some("applied: nova-pg-ingress"));
        let superset = ensure_superset_pg_network_policy(
            &context(client.clone()),
            &platform_with_dashboards(true, false),
            "stardelt",
        )
        .await
        .expect("a status");
        assert_eq!(superset.name, "superset-pg-network-policy");
        assert_eq!(
            superset.message.as_deref(),
            Some("applied: superset-pg-ingress")
        );
        let airflow = ensure_airflow_pg_network_policy(
            &context(client),
            &platform_with_pipelines(true, false),
            "stardelt",
        )
        .await
        .expect("a status");
        assert_eq!(airflow.name, "airflow-pg-network-policy");
        assert_eq!(
            airflow.message.as_deref(),
            Some("applied: airflow-pg-ingress")
        );
        let paths = applied_paths(&requests);
        for policy in [
            "keycloak-pg-ingress",
            "nova-pg-ingress",
            "superset-pg-ingress",
            "airflow-pg-ingress",
        ] {
            assert!(
                paths
                    .iter()
                    .any(|p| p.ends_with(&format!("/networkpolicies/{policy}"))),
                "{policy} not applied: {paths:?}"
            );
        }
    }

    #[tokio::test]
    async fn trino_network_policies_exist_only_with_the_lakehouse_pillar() {
        let (client, requests) = mock_client(false);
        assert!(
            ensure_trino_network_policy(
                &context(client),
                &platform_with_lakehouse(false, false),
                "data",
            )
            .await
            .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn trino_network_policies_are_applied_with_the_controller_namespace() {
        let (client, requests) = mock_client(false);
        let mut spec = platform_with_lakehouse(true, false);
        spec.ingress.class_name = Some("traefik".to_string());
        let status = ensure_trino_network_policy(&context(client), &spec, "data")
            .await
            .expect("a status");
        assert!(status.ready);
        assert_eq!(status.name, "trino-network-policy");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: trino-coordinator-ingress, trino-worker-ingress")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/trino-coordinator-ingress"
                    .to_string(),
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/trino-worker-ingress"
                    .to_string(),
            ]
        );
        let requests = requests.lock().expect("requests poisoned");
        let coordinator = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH" && path.ends_with("/networkpolicies/trino-coordinator-ingress")
            })
            .map(|(_, _, body)| body)
            .expect("the coordinator NetworkPolicy is applied");
        let body: serde_json::Value = serde_json::from_str(coordinator).expect("JSON body");
        assert_eq!(body["kind"], json!("NetworkPolicy"));
        assert_eq!(
            body["spec"]["ingress"][0]["from"][1]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
            json!("traefik"),
            "effective_controller_namespace() must reach the coordinator policy"
        );
        assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8080));
        assert_eq!(body["spec"]["ingress"][1]["ports"][0]["port"], json!(8443));
        let worker = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH" && path.ends_with("/networkpolicies/trino-worker-ingress")
            })
            .map(|(_, _, body)| body)
            .expect("the worker NetworkPolicy is applied");
        let body: serde_json::Value = serde_json::from_str(worker).expect("JSON body");
        assert_eq!(body["kind"], json!("NetworkPolicy"));
        assert_eq!(
            body["spec"]["podSelector"]["matchLabels"]["app.kubernetes.io/component"],
            json!("worker")
        );
        assert_eq!(
            body["spec"]["ingress"][0]["from"]
                .as_array()
                .expect("worker peers")
                .len(),
            1
        );
        assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8080));
    }

    #[tokio::test]
    async fn trino_network_policies_dry_run_plans_only() {
        let (client, _requests) = mock_client(false);
        let status = ensure_trino_network_policy(
            &context(client),
            &platform_with_lakehouse(true, true),
            "data",
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some(
                "planned (dry-run): NetworkPolicies trino-coordinator-ingress, trino-worker-ingress"
            )
        );
    }

    #[tokio::test]
    async fn superset_network_policies_exist_only_with_the_dashboards_pillar() {
        let (client, requests) = mock_client(false);
        assert!(
            ensure_superset_network_policy(
                &context(client),
                &platform_with_dashboards(false, false),
                "data",
            )
            .await
            .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn superset_network_policies_are_applied_with_the_controller_namespace() {
        let (client, requests) = mock_client(false);
        let mut spec = platform_with_dashboards(true, false);
        spec.ingress.class_name = Some("traefik".to_string());
        let status = ensure_superset_network_policy(&context(client), &spec, "data")
            .await
            .expect("a status");
        assert!(status.ready);
        assert_eq!(status.name, "superset-network-policy");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: superset-ingress, superset-redis-ingress")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/superset-ingress"
                    .to_string(),
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/superset-redis-ingress"
                    .to_string(),
            ]
        );
        let requests = requests.lock().expect("requests poisoned");
        let ingress = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH" && path.ends_with("/networkpolicies/superset-ingress")
            })
            .map(|(_, _, body)| body)
            .expect("the Superset ingress NetworkPolicy is applied");
        let body: serde_json::Value = serde_json::from_str(ingress).expect("JSON body");
        assert_eq!(body["kind"], json!("NetworkPolicy"));
        assert_eq!(
            body["spec"]["ingress"][0]["from"][0]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
            json!("traefik"),
            "effective_controller_namespace() must reach the Superset ingress policy"
        );
        assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8088));
        let redis = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH" && path.ends_with("/networkpolicies/superset-redis-ingress")
            })
            .map(|(_, _, body)| body)
            .expect("the Superset Redis NetworkPolicy is applied");
        let body: serde_json::Value = serde_json::from_str(redis).expect("JSON body");
        assert_eq!(body["kind"], json!("NetworkPolicy"));
        assert_eq!(
            body["spec"]["podSelector"]["matchLabels"]["app.kubernetes.io/name"],
            json!("redis")
        );
        assert_eq!(
            body["spec"]["ingress"][0]["from"]
                .as_array()
                .expect("redis peers")
                .len(),
            3
        );
        assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(6379));
    }

    #[tokio::test]
    async fn superset_network_policies_dry_run_plans_only() {
        let (client, _requests) = mock_client(false);
        let status = ensure_superset_network_policy(
            &context(client),
            &platform_with_dashboards(true, true),
            "data",
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): NetworkPolicies superset-ingress, superset-redis-ingress")
        );
    }

    #[tokio::test]
    async fn airflow_network_policies_exist_only_with_the_pipelines_pillar() {
        let (client, requests) = mock_client(false);
        assert!(
            ensure_airflow_network_policy(
                &context(client),
                &platform_with_pipelines(false, false),
                "data",
            )
            .await
            .is_none()
        );
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn airflow_network_policies_are_applied_with_the_controller_namespace() {
        let (client, requests) = mock_client(false);
        let mut spec = platform_with_pipelines(true, false);
        spec.ingress.class_name = Some("traefik".to_string());
        let status = ensure_airflow_network_policy(&context(client), &spec, "data")
            .await
            .expect("a status");
        assert!(status.ready);
        assert_eq!(status.name, "airflow-network-policy");
        assert_eq!(
            status.message.as_deref(),
            Some(
                "applied: airflow-api-server-ingress, airflow-statsd-ingress, airflow-triggerer-ingress"
            )
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/airflow-api-server-ingress"
                    .to_string(),
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/airflow-statsd-ingress"
                    .to_string(),
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/airflow-triggerer-ingress"
                    .to_string(),
            ]
        );
        let requests = requests.lock().expect("requests poisoned");
        let ingress = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH" && path.ends_with("/networkpolicies/airflow-api-server-ingress")
            })
            .map(|(_, _, body)| body)
            .expect("the Airflow API server NetworkPolicy is applied");
        let body: serde_json::Value = serde_json::from_str(ingress).expect("JSON body");
        assert_eq!(body["kind"], json!("NetworkPolicy"));
        assert_eq!(
            body["spec"]["ingress"][0]["from"][0]["namespaceSelector"]["matchLabels"]["kubernetes.io/metadata.name"],
            json!("traefik"),
            "effective_controller_namespace() must reach the Airflow API server policy"
        );
        assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8080));
        let statsd = requests
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH" && path.ends_with("/networkpolicies/airflow-statsd-ingress")
            })
            .map(|(_, _, body)| body)
            .expect("the Airflow statsd NetworkPolicy is applied");
        let body: serde_json::Value = serde_json::from_str(statsd).expect("JSON body");
        assert_eq!(
            body["spec"]["ingress"][0]["ports"][0]["protocol"],
            json!("UDP")
        );
        assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(9125));
        assert_eq!(body["spec"]["ingress"][1]["ports"][0]["port"], json!(9102));
    }

    #[tokio::test]
    async fn airflow_network_policies_dry_run_plans_only() {
        let (client, _requests) = mock_client(false);
        let status = ensure_airflow_network_policy(
            &context(client),
            &platform_with_pipelines(true, true),
            "data",
        )
        .await
        .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some(
                "planned (dry-run): NetworkPolicies airflow-api-server-ingress, airflow-statsd-ingress, airflow-triggerer-ingress"
            )
        );
    }

    #[tokio::test]
    async fn openbao_network_policy_exists_only_for_mode_platform() {
        for mode in ["none", "external"] {
            let (client, requests) = mock_client(false);
            assert!(
                ensure_openbao_network_policy(&context(client), &platform(mode, false), "data")
                    .await
                    .is_none(),
                "{mode}"
            );
            assert!(
                requests.lock().expect("requests poisoned").is_empty(),
                "{mode} must not touch the cluster"
            );
        }
    }

    #[tokio::test]
    async fn openbao_network_policy_is_applied_in_platform_mode() {
        let (client, requests) = mock_client(false);
        let status = ensure_openbao_network_policy(&context(client), &platform_store(), "data")
            .await
            .expect("a status");
        assert!(status.ready);
        assert_eq!(status.name, "openbao-network-policy");
        assert_eq!(status.message.as_deref(), Some("applied: openbao-ingress"));
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/openbao-ingress"
                    .to_string()
            ]
        );
        let requests = requests.lock().expect("requests poisoned");
        let body: serde_json::Value = serde_json::from_str(&requests[0].2).expect("JSON body");
        assert_eq!(body["kind"], json!("NetworkPolicy"));
        assert_eq!(body["spec"]["ingress"][0]["ports"][0]["port"], json!(8200));
        assert_eq!(body["spec"]["ingress"][1]["ports"][0]["port"], json!(8201));
    }

    #[tokio::test]
    async fn openbao_network_policy_dry_run_plans_only() {
        let (client, _requests) = mock_client(false);
        let mut spec = platform_store();
        spec.dry_run = true;
        let status = ensure_openbao_network_policy(&context(client), &spec, "data")
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): NetworkPolicy openbao-ingress")
        );
    }

    #[tokio::test]
    async fn default_deny_ingress_is_applied() {
        let (client, requests) = mock_client(false);
        let status =
            ensure_default_deny_ingress(&context(client), &platform("none", false), "data")
                .await
                .expect("a status");
        assert!(status.ready);
        assert_eq!(status.name, "default-deny-ingress");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: default-deny-ingress")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/default-deny-ingress"
                    .to_string()
            ]
        );
        let requests = requests.lock().expect("requests poisoned");
        let body: serde_json::Value = serde_json::from_str(&requests[0].2).expect("JSON body");
        assert_eq!(body["kind"], json!("NetworkPolicy"));
        assert_eq!(body["spec"]["podSelector"], json!({}));
        assert_eq!(body["spec"]["policyTypes"], json!(["Ingress"]));
        assert!(body["spec"].get("ingress").is_none());
    }

    #[tokio::test]
    async fn default_deny_ingress_dry_run_plans_only() {
        let (client, _requests) = mock_client(false);
        let spec = platform("none", true);
        let status = ensure_default_deny_ingress(&context(client), &spec, "data")
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(status.name, "default-deny-ingress");
        assert_eq!(
            status.message.as_deref(),
            Some("planned (dry-run): NetworkPolicy default-deny-ingress")
        );
    }

    #[tokio::test]
    async fn control_plane_network_policies_apply_the_default_installation() {
        let (client, requests) = mock_client(false);
        let status = ensure_control_plane_network_policies(
            &context(client),
            &platform("none", false),
            "data",
        )
        .await
        .expect("a status");
        assert!(status.ready);
        assert_eq!(status.name, "control-plane-network-policy");
        assert_eq!(
            status.message.as_deref(),
            Some("applied: cnpg-operator-ingress, stardelt-operator-ingress, barman-cloud-ingress")
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/cnpg-operator-ingress",
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/stardelt-operator-ingress",
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/barman-cloud-ingress",
            ]
        );
    }

    #[tokio::test]
    async fn control_plane_network_policies_follow_external_secrets_and_streaming() {
        let (client, requests) = mock_client(false);
        let mut spec = platform("none", false);
        spec.secrets.mode = SecretsMode::External;
        spec.pillars.streaming = true;
        let status = ensure_control_plane_network_policies(&context(client), &spec, "data")
            .await
            .expect("a status");
        assert!(status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some(
                "applied: cnpg-operator-ingress, external-secrets-ingress, spark-operator-ingress, strimzi-operator-ingress, stardelt-operator-ingress, barman-cloud-ingress"
            )
        );
        assert_eq!(
            applied_paths(&requests),
            [
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/cnpg-operator-ingress",
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/external-secrets-ingress",
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/spark-operator-ingress",
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/strimzi-operator-ingress",
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/stardelt-operator-ingress",
                "/apis/networking.k8s.io/v1/namespaces/data/networkpolicies/barman-cloud-ingress",
            ]
        );
    }

    #[tokio::test]
    async fn control_plane_network_policies_dry_run_plans_only() {
        let (client, _requests) = mock_client(false);
        let spec = platform("none", true);
        let status = ensure_control_plane_network_policies(&context(client), &spec, "data")
            .await
            .expect("a status");
        assert!(!status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some(
                "planned (dry-run): NetworkPolicies cnpg-operator-ingress, stardelt-operator-ingress, barman-cloud-ingress"
            )
        );
    }

    #[tokio::test]
    async fn spark_is_not_applied_unless_compute_spark_is_enabled() {
        let (client, requests) = mock_client(true);
        let lh = lakehouse();
        assert!(ensure_spark(&context(client), &lh, "data").await.is_none());
        assert!(requests.lock().expect("requests poisoned").is_empty());
    }

    #[tokio::test]
    async fn spark_applies_the_runtime_objects_and_no_shared_server() {
        let (client, requests) = mock_client(true);
        let mut lh = lakehouse();
        lh.spec.compute.spark.enabled = true;
        let status = ensure_spark(&context(client), &lh, "data")
            .await
            .expect("a status");
        assert_eq!(status.name, "spark-connect");
        assert!(status.ready);
        let paths: Vec<String> = requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .filter(|(method, _, _)| method == "PATCH")
            .map(|(_, path, _)| path.clone())
            .collect();
        let expected = [
            "/api/v1/namespaces/data-compute",
            "/apis/networking.k8s.io/v1/namespaces/data-compute/networkpolicies/compute-default",
            "/api/v1/namespaces/data-compute/serviceaccounts/spark-executor",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/spark-stream-executor-pods",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/spark-stream-configmaps",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/spark-batch-executor-pods",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicies/spark-batch-configmaps",
            // The compute namespace's copies (#1112 slice 4).
            "/api/v1/namespaces/data-compute/serviceaccounts/spark-batch-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/roles/spark-batch-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/rolebindings/spark-batch-driver",
            "/api/v1/namespaces/data-compute/serviceaccounts/spark-stream-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/roles/spark-stream-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/rolebindings/spark-stream-driver",
            "/api/v1/namespaces/data-compute/serviceaccounts/spark-confmap-janitor",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/roles/spark-confmap-janitor",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/rolebindings/spark-confmap-janitor",
            "/api/v1/namespaces/data-compute/configmaps/spark-confmap-janitor",
            "/apis/batch/v1/namespaces/data-compute/cronjobs/spark-confmap-janitor",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-executor-pods-data-compute",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-configmaps-data-compute",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-executor-pods-data-compute",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-configmaps-data-compute",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/roles/airflow-spark-submitter",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data-compute/rolebindings/airflow-spark-submitter",
        ];
        assert_eq!(paths, expected);
        let policy_body = requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .find(|(method, path, _)| {
                method == "PATCH"
                    && path
                        == "/apis/networking.k8s.io/v1/namespaces/data-compute/networkpolicies/compute-default"
            })
            .map(|(_, _, body)| body.clone())
            .expect("the compute-default policy PATCH body");
        assert!(policy_body.contains("10.43.0.1/32"), "{policy_body}");
        assert!(policy_body.contains("192.168.178.135/32"), "{policy_body}");
        assert!(policy_body.contains("\"port\":443"), "{policy_body}");
        assert!(policy_body.contains("\"port\":6443"), "{policy_body}");
        // The shared server's own objects and the front are not applied any more.
        for path in &paths {
            assert!(
                !path.ends_with("/deployments/spark-connect")
                    && !path.ends_with("/services/spark-connect")
                    && !path.contains("spark-connect-config")
                    && !path.contains("spark-connect-executor-pods")
                    && !path.contains("spark-connect-configmaps")
                    && !path.contains("spark-connect-ingress")
                    && !path.contains("spark-connect-auth"),
                "the shared server's object is still applied: {path}"
            );
        }
    }

    /// The slice-7 every-reconcile cleanup deletes the platform-namespace copies, 404-ignored:
    /// the batch/stream/cluster drivers, the executor, the janitor, the Airflow submitter and
    /// the four platform guard bindings (#3085 ruling on the #3475 risk reviews: the shared
    /// `spark-cluster-driver` Role is a `pods: delete` hole on zero-SparkCluster upgrades).
    #[tokio::test]
    async fn spark_cleanup_deletes_the_platform_copies_including_cluster_driver() {
        let (client, requests) = mock_client(true);
        let mut lh = lakehouse();
        lh.spec.compute.spark.enabled = true;
        let status = ensure_spark(&context(client), &lh, "data")
            .await
            .expect("a status");
        assert!(status.ready);
        let deletes: Vec<String> = requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .filter(|(method, _, _)| method == "DELETE")
            .map(|(_, path, _)| path.clone())
            .collect();
        let expected = [
            // ServiceAccounts.
            "/api/v1/namespaces/data/serviceaccounts/spark-executor",
            "/api/v1/namespaces/data/serviceaccounts/spark-batch-driver",
            "/api/v1/namespaces/data/serviceaccounts/spark-stream-driver",
            "/api/v1/namespaces/data/serviceaccounts/spark-cluster-driver",
            "/api/v1/namespaces/data/serviceaccounts/spark-confmap-janitor",
            // Roles.
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/spark-batch-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/spark-stream-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/spark-cluster-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/spark-confmap-janitor",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/roles/airflow-spark-submitter",
            // RoleBindings.
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-batch-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-stream-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-cluster-driver",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-confmap-janitor",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/airflow-spark-submitter",
            // The executor binding name, 404-ignored for pre-slice installs.
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-executor",
            // The four platform guard bindings, plus the cluster pair the pre-slice-7
            // installs applied, plus the four pre-#3085 unsuffixed bindings.
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-executor-pods-data",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-configmaps-data",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-executor-pods-data",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-configmaps-data",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-cluster-executor-pods-data",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-cluster-configmaps-data",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-executor-pods",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-stream-configmaps",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-executor-pods",
            "/apis/admissionregistration.k8s.io/v1/validatingadmissionpolicybindings/spark-batch-configmaps",
        ];
        for path in expected {
            assert!(
                deletes.iter().any(|d| d == path),
                "the cleanup never deletes {path}; got: {deletes:?}"
            );
        }
        // The set is pinned: an extra DELETE of a shared policy or another instance's object
        // must fail the test, not slip through the "every expected path appears" loop
        // (#3502 re-review Medium).
        let mut unique = deletes.clone();
        unique.sort();
        unique.dedup();
        let mut want: Vec<String> = expected.iter().map(|path| (*path).to_string()).collect();
        want.sort();
        assert_eq!(
            unique, want,
            "the cleanup DELETE set is not exactly the platform copies"
        );
        // Nothing in the compute namespace is deleted: the runtime lives there.
        for path in &deletes {
            assert!(
                !path.contains("data-compute"),
                "the cleanup deletes a compute-namespace object: {path}"
            );
        }
    }

    /// Pre-slice-7 per-group driver identities are deleted even with zero SparkClusters: the
    /// list is the only way to find `spark-cluster-driver-<group>` once no SparkCluster exists
    /// to prune them, and the tightened gate FAILs on any `spark-` identity in the platform
    /// namespace (#3502 re-review Medium). The name prefix is the scope, so an unlabeled
    /// leftover is deleted too (the gate would FAIL on it otherwise), while an object outside
    /// the prefix is untouched (#3502 re-review Low).
    #[tokio::test]
    async fn spark_cleanup_deletes_per_group_cluster_driver_leftovers() {
        let (client, requests) = mock_client_lists(
            true,
            r#"[
                {"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"spark-cluster-driver-trial","namespace":"data","labels":{"app.kubernetes.io/part-of":"stardelt"}}},
                {"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"spark-cluster-driver-unlabelled","namespace":"data"}},
                {"apiVersion":"v1","kind":"ServiceAccount","metadata":{"name":"spark-operator-driver-foreign","namespace":"data"}}
            ]"#,
            r#"[
                {"apiVersion":"rbac.authorization.k8s.io/v1","kind":"RoleBinding","metadata":{"name":"spark-cluster-driver-trial","namespace":"data","labels":{"app.kubernetes.io/part-of":"stardelt"}},"roleRef":{"apiGroup":"rbac.authorization.k8s.io","kind":"Role","name":"spark-cluster-driver"}}
            ]"#,
        );
        let mut lh = lakehouse();
        lh.spec.compute.spark.enabled = true;
        let status = ensure_spark(&context(client), &lh, "data")
            .await
            .expect("a status");
        assert!(status.ready, "{:?}", status.message);
        let deletes: Vec<String> = requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .filter(|(method, _, _)| method == "DELETE")
            .map(|(_, path, _)| path.clone())
            .collect();
        for path in [
            "/api/v1/namespaces/data/serviceaccounts/spark-cluster-driver-trial",
            "/api/v1/namespaces/data/serviceaccounts/spark-cluster-driver-unlabelled",
            "/apis/rbac.authorization.k8s.io/v1/namespaces/data/rolebindings/spark-cluster-driver-trial",
        ] {
            assert!(
                deletes.iter().any(|d| d == path),
                "the per-group cleanup never deletes {path}; got: {deletes:?}"
            );
        }
        assert!(
            !deletes
                .iter()
                .any(|d| d.contains("spark-operator-driver-foreign")),
            "an object outside the cluster-driver prefix is deleted: {deletes:?}"
        );
    }

    /// A list the cleanup cannot read is reported, not silently skipped: the gate FAILs on the
    /// leftover anyway, but the operator status must name the cause (#3502 re-review Medium).
    #[tokio::test]
    async fn spark_cleanup_reports_a_failed_platform_list() {
        let (client, _) = mock_client_answers(true, "[]", "[]", 500, 200);
        let mut lh = lakehouse();
        lh.spec.compute.spark.enabled = true;
        let status = ensure_spark(&context(client), &lh, "data")
            .await
            .expect("a status");
        assert!(!status.ready);
        let message = status.message.unwrap_or_default();
        assert!(
            message.contains("boom"),
            "the list error is not reported: {message}"
        );
    }

    /// A 404 DELETE is the already-desired state; any other error must fail the step instead of
    /// being swallowed by the `is_not_found` arm (#3502 re-review Medium).
    #[tokio::test]
    async fn spark_cleanup_ignores_a_404_delete_and_reports_other_errors() {
        for (code, ready) in [(404, true), (500, false)] {
            let (client, _) = mock_client_answers(true, "[]", "[]", 200, code);
            let mut lh = lakehouse();
            lh.spec.compute.spark.enabled = true;
            let status = ensure_spark(&context(client), &lh, "data")
                .await
                .expect("a status");
            assert_eq!(status.ready, ready, "DELETE {code}: {:?}", status.message);
            if !ready {
                assert!(
                    status.message.unwrap_or_default().contains("boom"),
                    "the delete error is not reported"
                );
            }
        }
    }

    /// `dryRun` plans without touching the cluster: the slice-7 cleanup must not DELETE
    /// (#3502 re-review Low).
    #[tokio::test]
    async fn spark_cleanup_is_skipped_in_dry_run() {
        let (client, requests) = mock_client(true);
        let mut lh = lakehouse();
        lh.spec.compute.spark.enabled = true;
        lh.spec.dry_run = true;
        let status = ensure_spark(&context(client), &lh, "data")
            .await
            .expect("a status");
        assert!(!status.ready);
        assert!(
            status
                .message
                .unwrap_or_default()
                .contains("planned (dry-run)"),
            "the dry run did not report its plan"
        );
        let deletes = requests
            .lock()
            .expect("requests poisoned")
            .iter()
            .filter(|(method, _, _)| method == "DELETE")
            .count();
        assert_eq!(deletes, 0, "a dry run deleted an object");
    }

    #[tokio::test]
    async fn the_store_is_initialised_once_and_kept_in_a_secret() {
        let (client, requests) = mock_store_client(
            r#"{"root_token":"s.roottoken","recovery_keys":["6162"],"recovery_keys_b64":["cmVjb3Zlcnk="]}"#,
        );
        let status = ensure_openbao_init(&context(client), &platform_store())
            .await
            .expect("platform mode runs the step");
        assert!(status.ready, "{:?}", status.message);
        let seen = requests.lock().expect("requests poisoned").clone();
        let post = seen
            .iter()
            .find(|(method, _, _)| method == "POST")
            .expect("the init POST");
        assert_eq!(
            post.1,
            "/api/v1/namespaces/stardelt/services/http:openbao:8200/proxy/v1/sys/init"
        );
        assert_eq!(
            post.2,
            r#"{"recovery_shares":1,"recovery_threshold":1,"secret_shares":0,"secret_threshold":0}"#
        );
        let patch = seen
            .iter()
            .find(|(method, _, _)| method == "PATCH")
            .expect("the Secret");
        assert_eq!(patch.1, "/api/v1/namespaces/stardelt/secrets/openbao-init");
        let document: serde_json::Value = serde_json::from_str(&patch.2).expect("JSON patch");
        // ByteString serializes as base64 of its bytes; recovery_key is the string
        // "cmVjb3Zlcnk=" stored as-is, so the JSON value is base64 of that string.
        assert_eq!(
            document["data"]["recovery-key"],
            serde_json::Value::String("Y21WamIzWmxjbms9".into())
        );
        assert_eq!(
            document["data"]["root-token"],
            serde_json::Value::String("cy5yb290dG9rZW4=".into())
        );
    }

    #[tokio::test]
    async fn a_kept_init_secret_is_not_written_again_and_other_modes_do_nothing() {
        let (client, requests) = mock_store_client("{}");
        let mut spec = platform_store();
        spec.dry_run = true;
        let status = ensure_openbao_init(&context(client), &spec)
            .await
            .expect("platform mode runs the step");
        assert!(!status.ready);
        assert_eq!(status.message.as_deref(), Some("planned (dry-run)"));
        assert!(
            requests
                .lock()
                .expect("requests poisoned")
                .iter()
                .all(|(method, _, _)| method != "POST"),
            "a dry run must not initialise the store"
        );
        let (client, requests) = mock_client(true);
        assert!(
            ensure_openbao_init(&context(client), &platform("platform", false))
                .await
                .is_none(),
            "secrets.mode none must not touch the store"
        );
        assert!(
            requests.lock().expect("requests poisoned").is_empty(),
            "secrets.mode none must not touch the cluster"
        );
    }

    #[tokio::test]
    async fn group_stores_only_for_platform_mode() {
        for mode in ["none", "external"] {
            let mut spec = platform(mode, false);
            spec.secrets.mode = if mode == "none" {
                SecretsMode::None
            } else {
                SecretsMode::External
            };
            spec.secrets.groups = vec!["analytics".into()];
            let (client, requests) = mock_client_with_init("probe-token", true);
            assert!(ensure_group_stores(&context(client), &spec).await.is_none());
            assert!(requests.lock().expect("requests poisoned").is_empty());
        }
    }

    #[test]
    fn a_group_store_can_read_only_its_own_path() {
        let policy = crate::secrets::group_policy("analytics");
        assert!(policy.contains("secret/data/connections/group/analytics/*"));
        assert!(!policy.contains("finance"));
        let store = crate::secrets::group_secret_store("stardelt", "analytics");
        assert_eq!(store["metadata"]["name"], "openbao-analytics");
        assert_eq!(
            store["spec"]["provider"]["vault"]["auth"]["kubernetes"]["role"],
            "eso-stardelt-analytics"
        );
        assert_eq!(
            store["spec"]["provider"]["vault"]["auth"]["kubernetes"]["serviceAccountRef"]["name"],
            "eso-analytics"
        );
        assert_eq!(
            store["spec"]["provider"]["vault"]["server"],
            "http://openbao.stardelt.svc.cluster.local:8200"
        );
        assert_eq!(store["spec"]["provider"]["vault"]["path"], "secret");
        assert_eq!(store["spec"]["provider"]["vault"]["version"], "v2");
    }

    #[tokio::test]
    async fn group_stores_write_the_policy_and_the_role() {
        let (client, requests) = mock_client_with_init("probe-token", true);
        let mut spec = platform("platform", false);
        spec.secrets.mode = SecretsMode::Platform;
        spec.secrets.groups = vec!["analytics".into(), "finance".into()];
        let status = ensure_group_stores(&context(client), &spec)
            .await
            .expect("a status");
        assert!(status.ready);
        assert!(
            status
                .message
                .as_deref()
                .unwrap_or("")
                .contains("2 group store(s)")
        );
        let reqs = requests.lock().expect("requests poisoned").clone();
        let mut index = 0usize;
        let expect =
            |reqs: &Vec<(String, String, String)>, index: &mut usize, method: &str, path: &str| {
                let pos = reqs[*index..]
                    .iter()
                    .position(|(m, p, _)| m == method && p.contains(path))
                    .unwrap_or_else(|| {
                        panic!("missing {method} containing {path} after {index}: {reqs:?}")
                    });
                *index += pos + 1;
            };
        expect(&reqs, &mut index, "POST", "/proxy/v1/sys/auth/kubernetes");
        expect(
            &reqs,
            &mut index,
            "POST",
            "/proxy/v1/auth/kubernetes/config",
        );
        expect(
            &reqs,
            &mut index,
            "PUT",
            "/proxy/v1/sys/policies/acl/eso-stardelt-analytics",
        );
        expect(
            &reqs,
            &mut index,
            "POST",
            "/proxy/v1/auth/kubernetes/role/eso-stardelt-analytics",
        );
        expect(&reqs, &mut index, "PATCH", "/serviceaccounts/eso-analytics");
        expect(
            &reqs,
            &mut index,
            "PATCH",
            "/secretstores/openbao-analytics",
        );
        expect(
            &reqs,
            &mut index,
            "PUT",
            "/proxy/v1/sys/policies/acl/eso-stardelt-finance",
        );
        expect(
            &reqs,
            &mut index,
            "POST",
            "/proxy/v1/auth/kubernetes/role/eso-stardelt-finance",
        );
        expect(&reqs, &mut index, "PATCH", "/serviceaccounts/eso-finance");
        expect(&reqs, &mut index, "PATCH", "/secretstores/openbao-finance");
        for (method, path, body) in &reqs {
            assert!(!path.contains("probe-token"), "{method} {path}");
            assert!(!body.contains("probe-token"), "{method} {path} body");
        }
    }

    #[tokio::test]
    async fn group_stores_report_a_missing_init_secret() {
        let (client, requests) = mock_client_with_init("probe-token", false);
        let mut spec = platform("platform", false);
        spec.secrets.mode = SecretsMode::Platform;
        spec.secrets.groups = vec!["analytics".into()];
        let status = ensure_group_stores(&context(client), &spec)
            .await
            .expect("a status");
        assert!(!status.ready);
        assert!(
            status
                .message
                .as_deref()
                .unwrap_or("")
                .contains("openbao-init")
        );
        let reqs = requests.lock().expect("requests poisoned");
        assert!(
            reqs.iter()
                .all(|(method, _, _)| method != "PUT" && method != "POST"),
            "no store writes expected: {reqs:?}"
        );
    }

    /// stardelt/stardelt#1706: a namespace Helm created with `--create-namespace` carries no
    /// `pod-security.kubernetes.io/*` label, so the operator adds the floor.
    #[test]
    fn needs_floor_is_true_when_the_namespace_carries_no_pod_security_label() {
        let labels = BTreeMap::from([(
            "kubernetes.io/metadata.name".to_string(),
            "stardelt".to_string(),
        )]);
        assert!(needs_floor(&labels));
        assert!(needs_floor(&BTreeMap::new()));
    }

    /// An administrator's own level is not overridden.
    #[test]
    fn needs_floor_is_false_when_an_administrator_set_the_enforce_level() {
        let labels = BTreeMap::from([(
            "pod-security.kubernetes.io/enforce".to_string(),
            "baseline".to_string(),
        )]);
        assert!(!needs_floor(&labels));
    }

    /// stardelt/stardelt#1706: the patch carries `metadata.labels` and nothing else.
    #[tokio::test]
    async fn an_existing_namespace_without_the_floor_is_patched_with_labels_only() {
        let (client, requests) = mock_namespace(serde_json::json!({
            "kubernetes.io/metadata.name": "stardelt"
        }));
        let status = ensure_namespace(&context(client), "stardelt", false).await;
        assert!(status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("present; the Pod Security floor added")
        );
        let reqs = requests.lock().expect("requests poisoned");
        let patches: Vec<_> = reqs
            .iter()
            .filter(|(method, _, _)| method == "PATCH")
            .collect();
        assert_eq!(patches.len(), 1, "{reqs:?}");
        let body: serde_json::Value = serde_json::from_str(&patches[0].2).expect("patch body");
        let object = body.as_object().expect("an object");
        assert_eq!(object.keys().cloned().collect::<Vec<_>>(), vec!["metadata"]);
        let metadata = object["metadata"].as_object().expect("metadata");
        assert_eq!(metadata.keys().cloned().collect::<Vec<_>>(), vec!["labels"]);
        let labels = metadata["labels"].as_object().expect("labels");
        assert_eq!(labels.len(), 7, "{labels:?}");
        assert_eq!(labels["pod-security.kubernetes.io/enforce"], "restricted");
        assert_eq!(labels["pod-security.kubernetes.io/warn"], "restricted");
        assert_eq!(labels["pod-security.kubernetes.io/audit"], "restricted");
    }

    /// An administrator's level is a decision: the operator sends no patch at all.
    #[tokio::test]
    async fn an_existing_namespace_with_its_own_level_is_left_alone() {
        let (client, requests) = mock_namespace(serde_json::json!({
            "pod-security.kubernetes.io/enforce": "baseline"
        }));
        let status = ensure_namespace(&context(client), "stardelt", false).await;
        assert!(status.ready);
        assert_eq!(
            status.message.as_deref(),
            Some("present (labels left as they are)")
        );
        let reqs = requests.lock().expect("requests poisoned");
        assert!(
            reqs.iter().all(|(method, _, _)| method != "PATCH"),
            "{reqs:?}"
        );
    }

    /// A dry run reports the plan and writes nothing.
    #[tokio::test]
    async fn a_dry_run_names_the_floor_but_sends_no_patch() {
        let (client, requests) = mock_namespace(serde_json::json!({}));
        let status = ensure_namespace(&context(client), "stardelt", true).await;
        assert!(!status.ready);
        assert!(
            status
                .message
                .as_deref()
                .unwrap_or("")
                .contains("planned (dry-run)"),
            "{:?}",
            status.message
        );
        let reqs = requests.lock().expect("requests poisoned");
        assert!(
            reqs.iter().all(|(method, _, _)| method != "PATCH"),
            "{reqs:?}"
        );
    }

    /// The floor the platform installs is complete: all six labels cause no further patch.
    #[test]
    fn needs_floor_is_false_when_all_six_labels_are_present() {
        let labels = platform_namespace("stardelt")
            .metadata
            .labels
            .expect("the floor has labels");
        let six = labels
            .iter()
            .filter(|(key, _)| key.starts_with("pod-security.kubernetes.io/"))
            .count();
        assert_eq!(six, 6);
        assert!(!needs_floor(&labels));
    }
}

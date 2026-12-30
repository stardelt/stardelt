use kube::ResourceExt;

use super::*;

fn keys() -> S3Keys {
    S3Keys {
        access_key: "AK".into(),
        secret_key: "SK".into(),
    }
}

#[test]
fn the_platform_namespace_carries_the_pod_security_floor() {
    let ns = platform_namespace("lab");
    assert_eq!(ns.metadata.name.as_deref(), Some("lab"));
    let labels = ns.metadata.labels.expect("labels");
    assert_eq!(
        labels.get("app.kubernetes.io/part-of").map(String::as_str),
        Some("stardelt")
    );
    for key in [
        "pod-security.kubernetes.io/enforce",
        "pod-security.kubernetes.io/enforce-version",
        "pod-security.kubernetes.io/audit",
        "pod-security.kubernetes.io/audit-version",
        "pod-security.kubernetes.io/warn",
        "pod-security.kubernetes.io/warn-version",
    ] {
        assert!(labels.contains_key(key), "missing {key}");
    }
    assert_eq!(labels["pod-security.kubernetes.io/enforce"], "restricted");
    assert_eq!(
        labels["pod-security.kubernetes.io/enforce-version"],
        "latest"
    );
    assert_eq!(labels["pod-security.kubernetes.io/warn"], "restricted");
}

#[test]
fn generated_keys_have_the_documented_length_and_differ() {
    let a = S3Keys::generate().unwrap();
    let b = S3Keys::generate().unwrap();
    assert_eq!((a.access_key.len(), a.secret_key.len()), (20, 40));
    assert_ne!(a, b);
    assert_eq!(format!("{a:?}"), "S3Keys { .. }");
}

#[test]
fn creds_secret_carries_the_five_consumer_keys() {
    let s = s3_creds_secret("main", "data", "lakehouse", &keys(), "STS");
    let d = s.string_data.unwrap();
    for k in [
        "access-key",
        "secret-key",
        "sts-signing-key",
        "endpoint",
        "bucket",
        "region",
    ] {
        assert!(d.contains_key(k), "missing {k}");
    }
    assert_eq!(d["sts-signing-key"], "STS");
    assert_eq!(
        d["endpoint"],
        "http://seaweedfs-s3.data.svc.cluster.local:8333"
    );
    assert_eq!(s.metadata.name.as_deref(), Some("stardelt-s3-creds"));
}

#[test]
fn gateway_config_has_the_same_key_pair() {
    let s = seaweedfs_config_secret("main", "data", &keys(), "STS");
    let json: serde_json::Value =
        serde_json::from_str(&s.string_data.unwrap()["seaweedfs_s3_config"]).unwrap();
    let cred = &json["identities"][0]["credentials"][0];
    assert_eq!(
        (cred["accessKey"].as_str(), cred["secretKey"].as_str()),
        (Some("AK"), Some("SK"))
    );
    assert_eq!(json["sts"]["signingKey"], "STS");
    assert_eq!(json["policy"]["defaultEffect"], "Deny");
    assert_eq!(
        json["roles"][0]["roleArn"],
        "arn:aws:iam::000000000000:role/stardelt"
    );
    assert_eq!(json["policies"][0]["name"], "stardelt-all");
}

#[test]
fn an_old_document_is_recognised() {
    let old = r#"{"identities":[{"name":"stardelt","credentials":[{"accessKey":"AK","secretKey":"SK"}],"actions":["Admin","Read","Write"]}]}"#;
    assert!(!config_document_has_sts(old));
    assert!(config_document_names_identity(old, "AK"));
    assert!(!config_document_names_identity(old, "OTHER"));
    let new = seaweedfs_config_secret("main", "data", &keys(), "STS");
    let document = new.string_data.unwrap()["seaweedfs_s3_config"].clone();
    assert!(config_document_has_sts(&document));
    assert!(config_document_names_identity(&document, "AK"));
    assert!(!config_document_has_sts("not json"));
    assert!(!config_document_names_identity("not json", "AK"));
}

#[test]
fn the_sts_signing_key_is_hex_and_differs() {
    let a = generate_sts_signing_key().unwrap();
    let b = generate_sts_signing_key().unwrap();
    assert_eq!(a.len(), 64);
    assert!(a.chars().all(|c| c.is_ascii_hexdigit()));
    assert_ne!(a, b);
}

#[test]
fn catalog_cluster_is_sized_by_profile() {
    // #62: `starter` is what `demo` was, so it keeps the 2Gi catalog volume.
    for profile in [Profile::Starter, Profile::Demo] {
        let cluster = catalog_cluster("main", "data", profile);
        assert_eq!(
            cluster.data["spec"]["storage"]["size"], "2Gi",
            "{profile:?}"
        );
    }
    for profile in [Profile::Enterprise, Profile::Full, Profile::Airgap] {
        let cluster = catalog_cluster("main", "data", profile);
        assert_eq!(
            cluster.data["spec"]["storage"]["size"], "10Gi",
            "{profile:?}"
        );
    }
    let demo = catalog_cluster("main", "data", Profile::Demo);
    assert_eq!(
        demo.data["spec"]["bootstrap"]["initdb"]["database"],
        "lakekeeper"
    );
    assert_eq!(demo.metadata.name.as_deref(), Some("lakekeeper-pg"));
}

#[test]
fn keycloak_pg_cluster_mirrors_the_platform_manifest() {
    let cluster = keycloak_pg_cluster("stardelt");
    assert_eq!(
        cluster
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "Cluster"))
    );
    assert_eq!(cluster.metadata.name.as_deref(), Some("keycloak-pg"));
    assert_eq!(cluster.metadata.namespace.as_deref(), Some("stardelt"));
    let spec = &cluster.data["spec"];
    assert_eq!(spec["instances"], 1);
    assert_eq!(spec["storage"]["size"], "1Gi");
    assert_eq!(spec["bootstrap"]["initdb"]["database"], "keycloak");
    assert_eq!(spec["bootstrap"]["initdb"]["owner"], "keycloak");
    assert_eq!(spec["resources"]["requests"]["cpu"], "50m");
    assert_eq!(spec["resources"]["requests"]["memory"], "128Mi");
    assert_eq!(spec["resources"]["limits"]["cpu"], "500m");
    assert_eq!(spec["resources"]["limits"]["memory"], "256Mi");
    let plugin = &spec["plugins"][0];
    assert_eq!(plugin["name"], BARMAN_PLUGIN);
    assert_eq!(plugin["enabled"], true);
    assert_eq!(plugin["isWALArchiver"], true);
    assert_eq!(
        plugin["parameters"]["barmanObjectName"],
        "keycloak-pg-backups"
    );
    assert!(spec["backup"].get("barmanObjectStore").is_none());
    // The endpoint still follows the namespace — on the ObjectStore now.
    assert_eq!(
        barman_cloud_object_store("lab", "keycloak-pg").data["spec"]["configuration"]["endpointURL"],
        "http://seaweedfs-s3.lab.svc.cluster.local:8333"
    );
}

#[test]
fn keycloak_pg_backup_is_the_daily_barman_schedule() {
    let backup = keycloak_pg_backup("stardelt");
    assert_eq!(
        backup
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "ScheduledBackup"))
    );
    assert_eq!(backup.metadata.name.as_deref(), Some("keycloak-pg-daily"));
    assert_eq!(backup.metadata.namespace.as_deref(), Some("stardelt"));
    let spec = &backup.data["spec"];
    assert_eq!(spec["schedule"], "0 45 2 * * *");
    assert_eq!(spec["immediate"], true);
    assert_eq!(spec["backupOwnerReference"], "self");
    assert_eq!(spec["method"], "plugin");
    assert_eq!(spec["pluginConfiguration"]["name"], BARMAN_PLUGIN);
    assert_eq!(spec["cluster"]["name"], "keycloak-pg");
}

#[test]
fn the_openfga_cluster_uses_its_own_database_and_backup() {
    let cluster = openfga_pg_cluster("data");
    assert_eq!(
        cluster.data["spec"]["bootstrap"]["initdb"]["database"],
        "openfga"
    );
    assert_eq!(cluster.data["spec"]["storage"]["size"], "1Gi");
    assert_eq!(
        cluster.data["spec"]["plugins"][0]["parameters"]["barmanObjectName"],
        "openfga-pg-backups"
    );
    let backup = openfga_pg_backup("data");
    assert_eq!(backup.data["spec"]["cluster"]["name"], "openfga-pg");
    assert_eq!(backup.data["spec"]["schedule"], "0 30 2 * * *");
    assert_eq!(backup.data["spec"]["method"], "plugin");
    assert_eq!(
        backup.data["spec"]["pluginConfiguration"]["name"],
        BARMAN_PLUGIN
    );
}

#[test]
fn keycloak_pg_objects_carry_the_platform_labels() {
    for (object, name) in [
        (keycloak_pg_cluster("stardelt"), "keycloak-pg"),
        (keycloak_pg_backup("stardelt"), "keycloak-pg-daily"),
    ] {
        assert_eq!(object.metadata.name.as_deref(), Some(name));
        assert_eq!(object.metadata.namespace.as_deref(), Some("stardelt"));
        let labels = object.metadata.labels.as_ref().expect("labels");
        assert_eq!(labels["app.kubernetes.io/part-of"], "stardelt");
        assert_eq!(labels["stardelt.io/component"], "keycloak-pg");
        assert!(
            !labels.contains_key("stardelt.io/lakehouse"),
            "platform-scoped objects are not tied to a Lakehouse"
        );
    }
}

#[test]
fn nova_pg_cluster_mirrors_the_platform_manifest() {
    let cluster = nova_pg_cluster("stardelt");
    assert_eq!(
        cluster
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "Cluster"))
    );
    assert_eq!(cluster.metadata.name.as_deref(), Some("nova-pg"));
    assert_eq!(cluster.metadata.namespace.as_deref(), Some("stardelt"));
    let spec = &cluster.data["spec"];
    assert_eq!(spec["instances"], 1);
    assert_eq!(
        spec["imageName"],
        "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28"
    );
    assert_eq!(spec["storage"]["size"], "1Gi");
    assert_eq!(spec["bootstrap"]["initdb"]["database"], "nova");
    assert_eq!(spec["bootstrap"]["initdb"]["owner"], "nova");
    assert_eq!(spec["resources"]["requests"]["cpu"], "50m");
    assert_eq!(spec["resources"]["requests"]["memory"], "256Mi");
    assert_eq!(spec["resources"]["limits"]["cpu"], "500m");
    assert_eq!(spec["resources"]["limits"]["memory"], "2Gi");
    assert_eq!(spec["postgresql"]["parameters"]["max_connections"], "150");
    assert_eq!(spec["probes"]["startup"]["failureThreshold"], 120);
    let plugin = &spec["plugins"][0];
    assert_eq!(plugin["name"], BARMAN_PLUGIN);
    assert_eq!(plugin["enabled"], true);
    assert_eq!(plugin["isWALArchiver"], true);
    assert_eq!(plugin["parameters"]["barmanObjectName"], "nova-pg-backups");
    assert!(spec["backup"].get("barmanObjectStore").is_none());
    // The endpoint still follows the namespace — on the ObjectStore now.
    assert_eq!(
        barman_cloud_object_store("lab", "nova-pg").data["spec"]["configuration"]["endpointURL"],
        "http://seaweedfs-s3.lab.svc.cluster.local:8333"
    );
}

#[test]
fn nova_pg_backup_runs_after_the_other_two_databases() {
    let backup = nova_pg_backup("stardelt");
    assert_eq!(
        backup
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "ScheduledBackup"))
    );
    assert_eq!(backup.metadata.name.as_deref(), Some("nova-pg-daily"));
    assert_eq!(backup.metadata.namespace.as_deref(), Some("stardelt"));
    let spec = &backup.data["spec"];
    assert_eq!(spec["schedule"], "0 0 3 * * *");
    assert_eq!(spec["immediate"], true);
    assert_eq!(spec["backupOwnerReference"], "self");
    assert_eq!(spec["method"], "plugin");
    assert_eq!(spec["pluginConfiguration"]["name"], BARMAN_PLUGIN);
    assert_eq!(spec["cluster"]["name"], "nova-pg");
    // platform#3275 slice a: the two application databases follow Nova's schedule.
    let schedules: Vec<_> = [
        keycloak_pg_backup("stardelt"),
        nova_pg_backup("stardelt"),
        superset_pg_backup("stardelt"),
        airflow_pg_backup("stardelt"),
    ]
    .iter()
    .map(|backup| backup.data["spec"]["schedule"].clone())
    .collect();
    assert_eq!(
        schedules,
        [
            json!("0 45 2 * * *"),
            json!("0 0 3 * * *"),
            json!("0 15 3 * * *"),
            json!("0 30 3 * * *"),
        ]
    );
}

#[test]
fn superset_pg_cluster_mirrors_the_platform_manifest() {
    let cluster = superset_pg_cluster("stardelt");
    assert_eq!(
        cluster
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "Cluster"))
    );
    assert_eq!(cluster.metadata.name.as_deref(), Some(SUPERSET_CLUSTER));
    assert_eq!(cluster.metadata.namespace.as_deref(), Some("stardelt"));
    let spec = &cluster.data["spec"];
    assert_eq!(spec["instances"], 1);
    assert_eq!(
        spec["imageName"],
        "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28"
    );
    assert_eq!(spec["storage"]["size"], "1Gi");
    assert_eq!(spec["bootstrap"]["initdb"]["database"], "superset");
    assert_eq!(spec["bootstrap"]["initdb"]["owner"], "superset");
    assert_eq!(spec["resources"]["requests"]["cpu"], "50m");
    assert_eq!(spec["resources"]["requests"]["memory"], "256Mi");
    assert_eq!(spec["resources"]["limits"]["cpu"], "500m");
    assert_eq!(spec["resources"]["limits"]["memory"], "2Gi");
    assert_eq!(spec["postgresql"]["parameters"]["max_connections"], "150");
    assert_eq!(spec["probes"]["startup"]["failureThreshold"], 120);
    let plugin = &spec["plugins"][0];
    assert_eq!(plugin["name"], BARMAN_PLUGIN);
    assert_eq!(plugin["enabled"], true);
    assert_eq!(plugin["isWALArchiver"], true);
    assert_eq!(
        plugin["parameters"]["barmanObjectName"],
        "superset-pg-backups"
    );
    assert!(spec["backup"].get("barmanObjectStore").is_none());
}

#[test]
fn superset_pg_backup_runs_after_nova() {
    let backup = superset_pg_backup("stardelt");
    assert_eq!(
        backup
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "ScheduledBackup"))
    );
    assert_eq!(backup.metadata.name.as_deref(), Some("superset-pg-daily"));
    assert_eq!(backup.metadata.namespace.as_deref(), Some("stardelt"));
    let spec = &backup.data["spec"];
    assert_eq!(spec["schedule"], "0 15 3 * * *");
    assert_eq!(spec["immediate"], true);
    assert_eq!(spec["backupOwnerReference"], "self");
    assert_eq!(spec["method"], "plugin");
    assert_eq!(spec["pluginConfiguration"]["name"], BARMAN_PLUGIN);
    assert_eq!(spec["cluster"]["name"], SUPERSET_CLUSTER);
}

#[test]
fn airflow_pg_cluster_mirrors_the_platform_manifest() {
    let cluster = airflow_pg_cluster("stardelt");
    assert_eq!(
        cluster
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "Cluster"))
    );
    assert_eq!(cluster.metadata.name.as_deref(), Some(AIRFLOW_CLUSTER));
    assert_eq!(cluster.metadata.namespace.as_deref(), Some("stardelt"));
    let spec = &cluster.data["spec"];
    assert_eq!(spec["instances"], 1);
    assert_eq!(
        spec["imageName"],
        "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28"
    );
    assert_eq!(spec["storage"]["size"], "1Gi");
    assert_eq!(spec["bootstrap"]["initdb"]["database"], "airflow");
    assert_eq!(spec["bootstrap"]["initdb"]["owner"], "airflow");
    assert_eq!(spec["resources"]["requests"]["cpu"], "50m");
    assert_eq!(spec["resources"]["requests"]["memory"], "256Mi");
    assert_eq!(spec["resources"]["limits"]["cpu"], "500m");
    assert_eq!(spec["resources"]["limits"]["memory"], "2Gi");
    assert_eq!(spec["postgresql"]["parameters"]["max_connections"], "150");
    assert_eq!(spec["probes"]["startup"]["failureThreshold"], 120);
    let plugin = &spec["plugins"][0];
    assert_eq!(plugin["name"], BARMAN_PLUGIN);
    assert_eq!(plugin["enabled"], true);
    assert_eq!(plugin["isWALArchiver"], true);
    assert_eq!(
        plugin["parameters"]["barmanObjectName"],
        "airflow-pg-backups"
    );
    assert!(spec["backup"].get("barmanObjectStore").is_none());
}

#[test]
fn airflow_pg_backup_runs_after_superset() {
    let backup = airflow_pg_backup("stardelt");
    assert_eq!(
        backup
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "ScheduledBackup"))
    );
    assert_eq!(backup.metadata.name.as_deref(), Some("airflow-pg-daily"));
    assert_eq!(backup.metadata.namespace.as_deref(), Some("stardelt"));
    let spec = &backup.data["spec"];
    assert_eq!(spec["schedule"], "0 30 3 * * *");
    assert_eq!(spec["immediate"], true);
    assert_eq!(spec["backupOwnerReference"], "self");
    assert_eq!(spec["method"], "plugin");
    assert_eq!(spec["pluginConfiguration"]["name"], BARMAN_PLUGIN);
    assert_eq!(spec["cluster"]["name"], AIRFLOW_CLUSTER);
}

#[test]
fn nova_pg_objects_carry_the_platform_labels() {
    for (object, name) in [
        (nova_pg_cluster("stardelt"), "nova-pg"),
        (nova_pg_backup("stardelt"), "nova-pg-daily"),
    ] {
        assert_eq!(object.metadata.name.as_deref(), Some(name));
        let labels = object.metadata.labels.as_ref().expect("labels");
        assert_eq!(labels["app.kubernetes.io/part-of"], "stardelt");
        assert_eq!(labels["stardelt.io/component"], "nova-pg");
        assert!(
            !labels.contains_key("stardelt.io/lakehouse"),
            "platform-scoped objects are not tied to a Lakehouse"
        );
    }
}

#[test]
fn keycloak_and_nova_databases_share_one_backup_form_with_different_stores() {
    assert_eq!(
        keycloak_pg_cluster("stardelt").data["spec"]["backup"],
        nova_pg_cluster("stardelt").data["spec"]["backup"]
    );
    assert_eq!(
        keycloak_pg_cluster("stardelt").data["spec"]["plugins"][0]["parameters"]["barmanObjectName"],
        "keycloak-pg-backups"
    );
    assert_eq!(
        nova_pg_cluster("stardelt").data["spec"]["plugins"][0]["parameters"]["barmanObjectName"],
        "nova-pg-backups"
    );
}

#[test]
fn every_cluster_names_an_object_store_the_operator_creates() {
    let namespace = "stardelt";
    let clusters = [
        catalog_cluster("lakehouse", namespace, Profile::Full),
        keycloak_pg_cluster(namespace),
        openfga_pg_cluster(namespace),
        nova_pg_cluster(namespace),
        superset_pg_cluster(namespace),
        airflow_pg_cluster(namespace),
    ];
    let stores: Vec<String> = barman_cloud_object_stores(namespace)
        .iter()
        .map(|store| store.metadata.name.clone().expect("ObjectStore name"))
        .collect();
    for cluster in clusters {
        let name = cluster.metadata.name.clone().expect("Cluster name");
        let store = cluster.data["spec"]["plugins"][0]["parameters"]["barmanObjectName"]
            .as_str()
            .expect("barmanObjectName");
        assert!(
            stores.iter().any(|candidate| candidate == store),
            "{name} names {store}, which is not one of {stores:?}"
        );
    }
}

#[test]
fn every_scheduled_backup_uses_the_plugin() {
    for backup in [
        catalog_pg_backup("lakehouse", "stardelt"),
        keycloak_pg_backup("stardelt"),
        openfga_pg_backup("stardelt"),
        nova_pg_backup("stardelt"),
        superset_pg_backup("stardelt"),
        airflow_pg_backup("stardelt"),
    ] {
        let spec = &backup.data["spec"];
        assert_eq!(
            spec["method"],
            "plugin",
            "{}",
            backup.metadata.name.as_deref().unwrap()
        );
        assert_eq!(
            spec["pluginConfiguration"]["name"], BARMAN_PLUGIN,
            "method: plugin without pluginConfiguration creates no Backup (measured on platform#1236)"
        );
    }
}

#[test]
fn barman_cloud_object_stores_mirror_the_platform_manifest() {
    let stores = barman_cloud_object_stores("stardelt");
    let names: Vec<_> = stores.iter().map(|s| s.name_any()).collect();
    assert_eq!(
        names,
        [
            "nova-pg-backups",
            "lakekeeper-pg-backups",
            "openfga-pg-backups",
            "keycloak-pg-backups",
            "superset-pg-backups",
            "airflow-pg-backups"
        ]
    );
    for store in &stores {
        assert_eq!(store.types.as_ref().unwrap().kind, "ObjectStore");
        assert_eq!(
            store.types.as_ref().unwrap().api_version,
            "barmancloud.cnpg.io/v1"
        );
        let spec = &store.data["spec"];
        assert_eq!(spec["retentionPolicy"], json!("14d"));
        assert_eq!(
            spec["configuration"]["destinationPath"],
            json!("s3://backups/")
        );
        assert_eq!(
            spec["configuration"]["endpointURL"],
            json!("http://seaweedfs-s3.stardelt.svc.cluster.local:8333")
        );
        assert_eq!(
            spec["configuration"]["s3Credentials"]["accessKeyId"]["name"],
            json!(S3_SECRET)
        );
        assert_eq!(spec["configuration"]["wal"]["maxParallel"], json!(2));
        assert_eq!(spec["configuration"]["data"]["compression"], json!("gzip"));
    }
}

#[test]
fn job_name_changes_with_the_access_key() {
    let other = S3Keys {
        access_key: "AK2".into(),
        secret_key: "SK".into(),
    };
    let a = bootstrap_job_name(&keys(), "lakehouse", "http://s3");
    assert_eq!(a, bootstrap_job_name(&keys(), "lakehouse", "http://s3"));
    assert_ne!(a, bootstrap_job_name(&other, "lakehouse", "http://s3"));
    assert!(a.starts_with("lakekeeper-bootstrap-"));
}

#[test]
fn bootstrap_job_name_changes_with_the_script() {
    let a = bootstrap_job_name_for(&keys(), "lakehouse", "http://s3", "script-a");
    let b = bootstrap_job_name_for(&keys(), "lakehouse", "http://s3", "script-b");
    assert_ne!(a, b);
    assert_eq!(
        a,
        bootstrap_job_name_for(&keys(), "lakehouse", "http://s3", "script-a")
    );
}

#[test]
fn bootstrap_job_mounts_the_catalog_principal() {
    let owner = OwnerReference {
        name: "main".into(),
        ..Default::default()
    };
    let job = bootstrap_job("main", "data", "lakekeeper-bootstrap-1", owner);
    let p = job.spec.unwrap().template.spec.unwrap();
    let c = &p.containers[0];
    let m = c.volume_mounts.as_ref().unwrap().first().unwrap();
    assert_eq!(m.name, "catalog-principal");
    assert_eq!(m.mount_path, "/var/run/secrets/catalog-principal");
    let v = p.volumes.as_ref().unwrap().first().unwrap();
    let s = v.secret.as_ref().unwrap();
    assert_eq!(s.secret_name.as_deref(), Some("sp-catalog-operator"));
    assert_eq!(s.optional, Some(true));
    // Trino's own catalog client rides along: the script's `grant data_admin` reads it.
    let m = c.volume_mounts.as_ref().unwrap().get(1).unwrap();
    assert_eq!(m.name, "catalog-trino");
    assert_eq!(m.mount_path, "/var/run/secrets/catalog-trino");
    assert_eq!(m.read_only, Some(true));
    let v = p.volumes.as_ref().unwrap().get(1).unwrap();
    let s = v.secret.as_ref().unwrap();
    assert_eq!(s.secret_name.as_deref(), Some("sp-catalog-trino"));
    assert_eq!(s.optional, Some(true));
}

#[test]
fn the_bootstrap_script_writes_the_project_grant() {
    for needle in [
        "/management/v1/permissions/project/assignments",
        "\"type\":\"%s\"",
        "grant project_admin \"$CRED_DIR\"",
        "grant data_admin /var/run/secrets/catalog-trino",
        "authz-backend",
        "AUTH_ARGS=\"-H @$AUTH_FILE\"",
        "\"sts-enabled\": true",
        "\"sts-endpoint\": \"$S3_ENDPOINT\"",
    ] {
        assert!(
            BOOTSTRAP_SCRIPT.contains(needle),
            "the script lacks `{needle}`"
        );
    }
}

#[test]
fn bootstrap_job_reads_the_s3_secret_and_refreshes_the_credential() {
    let owner = OwnerReference {
        name: "main".into(),
        ..Default::default()
    };
    let job = bootstrap_job("main", "data", "lakekeeper-bootstrap-1", owner);
    let c = &job.spec.unwrap().template.spec.unwrap().containers[0];
    let envs: Vec<_> = c
        .env
        .as_ref()
        .unwrap()
        .iter()
        .map(|e| e.name.as_str())
        .collect();
    assert_eq!(
        envs,
        [
            "LK",
            "S3_ENDPOINT",
            "S3_BUCKET",
            "S3_REGION",
            "S3_ACCESS_KEY",
            "S3_SECRET_KEY"
        ]
    );
    assert!(c.args.as_ref().unwrap()[0].contains("storage-credential"));
    assert_eq!(job.metadata.owner_references.unwrap()[0].name, "main");
}

#[test]
fn the_notebooks_bucket_job_creates_and_versions_the_bucket_with_the_s3_secret() {
    let owner = OwnerReference {
        name: "main".into(),
        ..Default::default()
    };
    let job = notebooks_bucket_job("main", "data", "notebooks-bucket-1", owner);
    assert_eq!(job.metadata.namespace.as_deref(), Some("data"));
    assert_eq!(
        job.metadata.owner_references.expect("owner")[0].name,
        "main"
    );
    let pod = job.spec.expect("spec").template.spec.expect("pod");
    assert_eq!(pod.restart_policy.as_deref(), Some("OnFailure"));
    let c = &pod.containers[0];
    assert_eq!(c.image.as_deref(), Some(AWS_CLI_IMAGE));
    let env: Vec<(&str, Option<&str>)> = c
        .env
        .as_ref()
        .expect("env")
        .iter()
        .map(|e| {
            (
                e.name.as_str(),
                e.value_from
                    .as_ref()
                    .and_then(|v| v.secret_key_ref.as_ref())
                    .map(|s| s.key.as_str()),
            )
        })
        .collect();
    assert_eq!(
        env,
        [
            ("BUCKET", None),
            ("AWS_ACCESS_KEY_ID", Some("access-key")),
            ("AWS_SECRET_ACCESS_KEY", Some("secret-key")),
            ("AWS_ENDPOINT_URL", Some("endpoint")),
            ("AWS_DEFAULT_REGION", Some("region")),
            ("HOME", None),
        ]
    );
    assert_eq!(
        c.env.as_ref().expect("env")[0].value.as_deref(),
        Some("notebooks")
    );
    assert_eq!(
        c.env.as_ref().expect("env")[5].value.as_deref(),
        Some("/tmp"),
        "UID 65534 has no writable home, so `aws` writes to /tmp"
    );
    let script = &c.args.as_ref().expect("args")[0];
    assert!(script.contains("put-bucket-versioning"));
    assert!(script.contains("Status=Enabled"));
    assert!(script.contains("head-bucket"), "an existing bucket is kept");
    assert!(script.contains("put-bucket-lifecycle-configuration"));
    assert!(script.contains("_runs/"));
    assert!(script.contains("run copies kept"));
}

#[test]
fn the_notebooks_bucket_job_name_follows_the_endpoint() {
    let a = notebooks_bucket_job_name("http://seaweedfs-s3.data.svc.cluster.local:8333");
    assert_eq!(
        a,
        notebooks_bucket_job_name("http://seaweedfs-s3.data.svc.cluster.local:8333")
    );
    assert_ne!(
        a,
        notebooks_bucket_job_name("http://seaweedfs-s3.other.svc.cluster.local:8333")
    );
    assert!(a.starts_with("notebooks-bucket-"));
}

#[test]
fn the_notebooks_bucket_job_name_covers_the_script() {
    let endpoint = "http://seaweedfs-s3.data.svc.cluster.local:8333";
    let first = notebooks_bucket_job_name_for(endpoint, "set -e");
    assert_eq!(first, notebooks_bucket_job_name_for(endpoint, "set -e"));
    assert_ne!(
        first,
        notebooks_bucket_job_name_for(endpoint, "set -e\n# a changed script")
    );
    assert!(first.starts_with("notebooks-bucket-"));
}

#[test]
fn the_archive_bucket_job_creates_the_destination_bucket_without_versioning() {
    let owner = OwnerReference {
        name: "main".into(),
        ..Default::default()
    };
    let job = archive_bucket_job("main", "data", "archive-bucket-1", owner);
    let pod = job.spec.expect("spec").template.spec.expect("pod");
    assert_eq!(pod.restart_policy.as_deref(), Some("OnFailure"));
    let c = &pod.containers[0];
    assert_eq!(c.image.as_deref(), Some(AWS_CLI_IMAGE));
    let env: Vec<(&str, Option<&str>)> = c
        .env
        .as_ref()
        .expect("env")
        .iter()
        .map(|e| {
            (
                e.name.as_str(),
                e.value_from
                    .as_ref()
                    .and_then(|v| v.secret_key_ref.as_ref())
                    .map(|s| s.key.as_str()),
            )
        })
        .collect();
    assert_eq!(
        env,
        [
            ("BUCKET", None),
            ("AWS_ACCESS_KEY_ID", Some("access-key")),
            ("AWS_SECRET_ACCESS_KEY", Some("secret-key")),
            ("AWS_ENDPOINT_URL", Some("endpoint")),
            ("AWS_DEFAULT_REGION", Some("region")),
            ("HOME", None),
        ]
    );
    assert_eq!(
        c.env.as_ref().expect("env")[0].value.as_deref(),
        Some("lakehouse-backup")
    );
    assert_eq!(
        c.env.as_ref().expect("env")[5].value.as_deref(),
        Some("/tmp")
    );
    let script = &c.args.as_ref().expect("args")[0];
    assert!(script.contains("create-bucket"));
    assert!(!script.contains("put-bucket-versioning"));
}

#[test]
fn the_volumes_bucket_job_creates_the_plain_bucket() {
    let owner = OwnerReference {
        name: "main".into(),
        ..Default::default()
    };
    let job = volumes_bucket_job("main", "data", "volumes-bucket-1", owner);
    assert_eq!(job.metadata.namespace.as_deref(), Some("data"));
    let pod = job.spec.expect("spec").template.spec.expect("pod");
    assert_eq!(pod.containers.len(), 1);
    let c = &pod.containers[0];
    let env: Vec<(&str, Option<&str>)> = c
        .env
        .as_ref()
        .expect("env")
        .iter()
        .map(|e| (e.name.as_str(), e.value.as_deref()))
        .collect();
    // BUCKET=volumes
    assert!(
        env.iter()
            .any(|(n, v)| *n == "BUCKET" && *v == Some("volumes"))
    );
    let script = &c.args.as_ref().expect("args")[0];
    assert_eq!(script, VOLUMES_BUCKET_SCRIPT);
    assert!(script.contains("create-bucket"));
    assert!(!script.contains("put-bucket-versioning"));
}

#[test]
fn the_volumes_bucket_job_name_follows_the_endpoint() {
    let a = volumes_bucket_job_name("http://seaweedfs-s3.data.svc.cluster.local:8333");
    assert_eq!(
        a,
        volumes_bucket_job_name("http://seaweedfs-s3.data.svc.cluster.local:8333")
    );
    assert_ne!(
        a,
        volumes_bucket_job_name("http://seaweedfs-s3.other.svc.cluster.local:8333")
    );
    assert!(a.starts_with("volumes-bucket-"));
    let b = volumes_bucket_job_name("http://seaweedfs-s3.other.svc.cluster.local:8333");
    assert!(b.starts_with("volumes-bucket-"));
}

#[test]
fn the_archive_cron_job_copies_the_live_bucket_into_the_archive_every_night() {
    let cj = archive_cron_job("data", "main");
    assert_eq!(cj.metadata.name.as_deref(), Some("lakehouse-backup"));
    assert_eq!(cj.spec.schedule, "15 3 * * *");
    let job_spec = cj.spec.job_template.spec.as_ref().unwrap();
    assert_eq!(job_spec.backoff_limit, Some(1));
    let pod_spec = job_spec.template.spec.as_ref().unwrap();
    assert_eq!(pod_spec.restart_policy.as_deref(), Some("Never"));
    assert_eq!(pod_spec.automount_service_account_token, Some(false));
    let c = &pod_spec.containers[0];
    assert_eq!(c.name, "s3-sync");
    assert_eq!(c.image.as_deref(), Some(AWS_CLI_IMAGE));
    let env: Vec<(&str, Option<&str>)> = c
        .env
        .as_ref()
        .expect("env")
        .iter()
        .map(|e| {
            (
                e.name.as_str(),
                e.value_from
                    .as_ref()
                    .and_then(|v| v.secret_key_ref.as_ref())
                    .map(|s| s.key.as_str()),
            )
        })
        .collect();
    assert_eq!(
        env,
        [
            ("AWS_ENDPOINT_URL", Some("endpoint")),
            ("AWS_ACCESS_KEY_ID", Some("access-key")),
            ("AWS_SECRET_ACCESS_KEY", Some("secret-key")),
            ("AWS_DEFAULT_REGION", Some("region")),
            ("SOURCE_BUCKET", Some("bucket")),
            ("DEST_BUCKET", None),
            ("HOME", None),
        ]
    );
    assert_eq!(
        c.env.as_ref().expect("env")[5].value.as_deref(),
        Some("lakehouse-backup")
    );
    assert_eq!(
        c.env.as_ref().expect("env")[6].value.as_deref(),
        Some("/tmp")
    );
    let script = &c.args.as_ref().expect("args")[0];
    assert!(script.contains("aws s3 sync"));
    assert!(!script.contains("--delete"));
}

#[test]
fn the_archive_jobs_declare_the_restricted_pod_fields() {
    let pod = |spec: k8s_openapi::api::core::v1::PodSpec| {
        let sc = spec.security_context.clone().expect("pod securityContext");
        assert_eq!(sc.run_as_non_root, Some(true));
        assert_eq!(sc.run_as_user, Some(65534));
        assert_eq!(sc.run_as_group, Some(65534));
        assert_eq!(sc.seccomp_profile.as_ref().unwrap().type_, "RuntimeDefault");
        spec
    };
    let cj = archive_cron_job("data", "main");
    let cron = cj
        .spec
        .job_template
        .spec
        .as_ref()
        .unwrap()
        .template
        .spec
        .clone()
        .unwrap();
    pod(cron);
    let owner = OwnerReference {
        name: "main".into(),
        ..Default::default()
    };
    let job = archive_bucket_job("main", "data", "archive-bucket-1", owner);
    pod(job.spec.expect("spec").template.spec.expect("pod"));
}

#[test]
fn the_bootstrap_and_notebooks_bucket_jobs_declare_the_restricted_pod_fields() {
    let pod = |spec: k8s_openapi::api::core::v1::PodSpec| {
        let sc = spec.security_context.clone().expect("pod securityContext");
        assert_eq!(sc.run_as_non_root, Some(true));
        assert_eq!(sc.run_as_user, Some(65534));
        assert_eq!(sc.run_as_group, Some(65534));
        assert_eq!(sc.seccomp_profile.as_ref().unwrap().type_, "RuntimeDefault");
        spec
    };
    let owner = OwnerReference {
        name: "main".into(),
        ..Default::default()
    };
    pod(
        bootstrap_job("main", "data", "lakekeeper-bootstrap", owner.clone())
            .spec
            .expect("spec")
            .template
            .spec
            .expect("pod"),
    );
    pod(
        notebooks_bucket_job("main", "data", "notebooks-bucket", owner)
            .spec
            .expect("spec")
            .template
            .spec
            .expect("pod"),
    );
}

#[test]
fn the_archive_bucket_job_name_follows_the_endpoint() {
    let a = archive_bucket_job_name("http://seaweedfs-s3.data.svc.cluster.local:8333");
    assert_eq!(
        a,
        archive_bucket_job_name("http://seaweedfs-s3.data.svc.cluster.local:8333")
    );
    assert_ne!(
        a,
        archive_bucket_job_name("http://seaweedfs-s3.other.svc.cluster.local:8333")
    );
    assert!(a.starts_with("archive-bucket-"));
}

#[test]
fn the_notebooks_bucket_is_the_one_nova_publishes_to() {
    assert_eq!(NOTEBOOKS_BUCKET, crate::nova::NOTEBOOK_BUCKET);
}

#[test]
fn catalog_pg_backup_is_the_daily_barman_schedule() {
    let backup = catalog_pg_backup("main", "data");
    assert_eq!(
        backup
            .types
            .as_ref()
            .map(|t| (t.api_version.as_str(), t.kind.as_str())),
        Some(("postgresql.cnpg.io/v1", "ScheduledBackup"))
    );
    assert_eq!(backup.metadata.name.as_deref(), Some("lakekeeper-pg-daily"));
    assert_eq!(backup.metadata.namespace.as_deref(), Some("data"));
    let spec = &backup.data["spec"];
    assert_eq!(spec["schedule"], "0 30 2 * * *");
    assert_eq!(spec["immediate"], true);
    assert_eq!(spec["backupOwnerReference"], "self");
    assert_eq!(spec["method"], "plugin");
    assert_eq!(spec["pluginConfiguration"]["name"], BARMAN_PLUGIN);
    assert_eq!(spec["cluster"]["name"], "lakekeeper-pg");
}

#[test]
fn the_catalog_cluster_pins_postgresql_17_and_keeps_its_hardening() {
    let cluster = catalog_cluster("main", "data", Profile::Full);
    assert_eq!(
        cluster.data["spec"]["imageName"],
        "ghcr.io/cloudnative-pg/postgresql:17.12-system-trixie@sha256:2c450a191ca6ca0bf199b048dc17510aa22428560e1efe419bad040cc1105ad5"
    );
    assert_eq!(
        cluster.data["spec"]["plugins"][0]["parameters"]["barmanObjectName"],
        "lakekeeper-pg-backups"
    );
    assert!(
        cluster.data["spec"]["backup"]
            .get("barmanObjectStore")
            .is_none(),
        "the native barmanObjectStore form is gone"
    );
    assert_eq!(
        cluster.data["spec"]["postgresql"]["parameters"]["max_connections"],
        "150"
    );
    assert_eq!(
        cluster.data["spec"]["probes"]["startup"]["failureThreshold"],
        120
    );
}

#[test]
fn the_keycloak_cluster_pins_postgresql_18_and_keeps_its_hardening() {
    let cluster = keycloak_pg_cluster("stardelt");
    assert_eq!(
        cluster.data["spec"]["imageName"],
        "ghcr.io/cloudnative-pg/postgresql:18.7-system-trixie@sha256:12865265f2a0f5bb63c3acd644bc8dc6c3bdf688e7c8a6cf77978d69bfbfca28"
    );
    assert_eq!(
        cluster.data["spec"]["postgresql"]["parameters"]["max_connections"],
        "150"
    );
    assert_eq!(
        cluster.data["spec"]["probes"]["startup"]["failureThreshold"],
        120
    );
}

#[test]
fn every_cluster_pins_its_postgres_image_by_digest() {
    for cluster in [
        catalog_cluster("main", "data", Profile::Full),
        keycloak_pg_cluster("stardelt"),
        openfga_pg_cluster("stardelt"),
        nova_pg_cluster("stardelt"),
        superset_pg_cluster("stardelt"),
        airflow_pg_cluster("stardelt"),
    ] {
        let image = cluster.data["spec"]["imageName"]
            .as_str()
            .expect("every Cluster names its postgres image");
        assert!(
            image.contains("@sha256:"),
            "{} runs the floating tag {image}",
            cluster.metadata.name.as_deref().unwrap_or("?")
        );
    }
}

fn location() -> S3Location {
    S3Location {
        endpoint: "http://seaweedfs-s3.data.svc.cluster.local:8333".into(),
        bucket: "lakehouse".into(),
        region: "us-east-1".into(),
    }
}

#[test]
fn discovery_config_map_publishes_the_connection_keys() {
    let owner = OwnerReference {
        name: "main".into(),
        ..Default::default()
    };
    let cm = discovery_config_map(
        "main",
        "data",
        &location(),
        "https://trino.data.svc.cluster.local:8443",
        owner,
    );
    assert_eq!(cm.metadata.name.as_deref(), Some("main-discovery"));
    assert_eq!(cm.metadata.namespace.as_deref(), Some("data"));
    let labels = cm.metadata.labels.as_ref().unwrap();
    assert_eq!(labels["stardelt.io/lakehouse"], "main");
    assert_eq!(labels["stardelt.io/component"], "discovery");
    assert_eq!(cm.metadata.owner_references.unwrap()[0].name, "main");
    let data = cm.data.unwrap();
    let expected = [
        ("lakehouse", "main"),
        (
            "catalogUri",
            "http://lakekeeper.data.svc.cluster.local:8181/catalog",
        ),
        ("warehouse", "warehouse"),
        (
            "s3Endpoint",
            "http://seaweedfs-s3.data.svc.cluster.local:8333",
        ),
        ("s3Bucket", "lakehouse"),
        ("s3Region", "us-east-1"),
        ("trinoUrl", "https://trino.data.svc.cluster.local:8443"),
        ("trinoCatalog", "warehouse"),
    ];
    assert_eq!(data.len(), expected.len(), "unexpected keys: {data:?}");
    for (key, value) in expected {
        assert_eq!(data[key], value, "key {key}");
    }
}

#[test]
fn discovery_config_map_holds_no_credential() {
    let cm = discovery_config_map(
        "main",
        "data",
        &location(),
        "https://trino.data.svc.cluster.local:8443",
        OwnerReference::default(),
    );
    for key in cm.data.unwrap().keys() {
        let key = key.to_lowercase();
        assert!(
            !key.contains("secret") && !key.contains("accesskey"),
            "{key}"
        );
    }
}

#[test]
fn helper_images_are_pinned_by_digest() {
    assert_eq!(
        AWS_CLI_IMAGE,
        "amazon/aws-cli:2.17.0@sha256:643507c10ada7964ca6157b3d799f030b90577643da9955d319a77399ed80d73"
    );
    assert!(CURL_IMAGE.contains("@sha256:"));
}

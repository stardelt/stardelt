#!/usr/bin/env python3
"""Snapshot one frozen Delta Lake table zero-copy into an Iceberg table location."""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from delta_lineage import MIGRATED_FROM  # noqa: E402
from precheck import namespace_and_table, parse_target, protocol_refusal  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Snapshot one frozen Delta table into an empty Iceberg location."
    )
    parser.add_argument("--source", required=True, help="s3:// Delta table location")
    parser.add_argument(
        "--target", required=True, type=parse_target, help="<catalog>.<namespace>.<table>"
    )
    parser.add_argument(
        "--target-location",
        required=True,
        help="s3:// location for the new Iceberg table, holding no files",
    )
    args = parser.parse_args()

    source = args.source.rstrip("/")
    target_identifier = ".".join(args.target)
    namespace, table_name = namespace_and_table(args.target)
    target_location = args.target_location.rstrip("/")

    catalog_uri = os.environ["CATALOG_URI"]
    catalog_token = os.environ["CATALOG_TOKEN"]
    warehouse = os.environ["WAREHOUSE"]
    s3_endpoint = os.environ["S3_ENDPOINT"]
    s3_region = os.environ["S3_REGION"]
    s3_access = os.environ["S3_ACCESS_KEY"]
    s3_secret = os.environ["S3_SECRET_KEY"]
    ssl = "true" if s3_endpoint.startswith("https://") else "false"

    spark = (
        SparkSession.builder.appName("delta-snapshot")
        .config("spark.ui.enabled", "false")
        .config("spark.master", "local[2]")
        .config("spark.driver.memory", "1g")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("ERROR")
    jvm = spark._jvm
    hc = spark._jsc.hadoopConfiguration()
    for key, value in {
        "fs.s3.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.impl": "org.apache.hadoop.fs.s3a.S3AFileSystem",
        "fs.s3a.endpoint": s3_endpoint,
        "fs.s3a.endpoint.region": s3_region,
        "fs.s3a.region": s3_region,
        "fs.s3a.path.style.access": "true",
        "fs.s3a.connection.ssl.enabled": ssl,
        "fs.s3a.access.key": s3_access,
        "fs.s3a.secret.key": s3_secret,
        "fs.s3a.aws.credentials.provider": (
            "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider"
        ),
    }.items():
        hc.set(key, value)

    # Protocol pre-check before any catalog write: read the first Delta log file.
    log_path = jvm.org.apache.hadoop.fs.Path(
        source + "/_delta_log/00000000000000000000.json"
    )
    log_fs = log_path.getFileSystem(hc)
    if not log_fs.exists(log_path):
        print("no Delta log at the source location", file=sys.stderr)
        sys.exit(3)
    stream = log_fs.open(log_path)
    try:
        scanner = jvm.java.util.Scanner(stream, "UTF-8").useDelimiter("\\A")
        text = scanner.next() if scanner.hasNext() else ""
        scanner.close()
    finally:
        stream.close()
    try:
        refusal = protocol_refusal(text.splitlines())
    except ValueError as exc:
        print(str(exc), file=sys.stderr)
        sys.exit(3)
    if refusal is not None:
        print(refusal, file=sys.stderr)
        sys.exit(3)

    props = jvm.java.util.HashMap()
    for key, value in {
        "warehouse": warehouse,
        "uri": catalog_uri,
        "io-impl": "org.apache.iceberg.aws.s3.S3FileIO",
        "rest.auth.type": "oauth2",
        "token": catalog_token,
        "s3.endpoint": s3_endpoint,
        "s3.path-style-access": "true",
        "s3.access-key-id": s3_access,
        "s3.secret-access-key": s3_secret,
        "client.region": s3_region,
        "header.X-Iceberg-Access-Delegation": "vended-credentials",
    }.items():
        props.put(key, value)

    catalog = jvm.org.apache.iceberg.rest.RESTCatalog()
    catalog.initialize(warehouse, props)

    iceberg_namespace = jvm.org.apache.iceberg.Namespace.of(
        jvm.java.util.Collections.singletonList(namespace)
    )
    if not catalog.namespaceExists(iceberg_namespace):
        print(
            f"the target namespace {namespace} does not exist in the catalog",
            file=sys.stderr,
        )
        sys.exit(4)

    identifier = jvm.org.apache.iceberg.catalog.TableIdentifier.parse(
        f"{namespace}.{table_name}"
    )
    provider = (
        jvm.org.apache.iceberg.delta.DeltaLakeToIcebergMigrationActionsProvider.defaultActions()
    )
    action = provider.snapshotDeltaLakeTable(source)
    action = getattr(action, "as")(identifier)
    action = action.tableLocation(target_location)
    action = action.icebergCatalog(catalog)
    action = action.deltaLakeConfiguration(hc)
    result = action.execute()

    imported_files_count = int(result.snapshotDataFilesCount())
    table = catalog.loadTable(identifier)
    table.updateProperties().set(MIGRATED_FROM, source).commit()
    snapshots = 0
    iterator = table.snapshots().iterator()
    while iterator.hasNext():
        iterator.next()
        snapshots += 1

    print(
        f"snapshotted {source} -> {target_identifier} "
        f"(imported_files_count={imported_files_count}, snapshots={snapshots}, "
        f"location={target_location})"
    )
    print(
        f"warning: the Iceberg table shares the Delta files at {source}; freeze or stop "
        f"writers to the source, or copy the table instead (a later Delta write or delete "
        f"breaks it)"
    )


if __name__ == "__main__":
    main()

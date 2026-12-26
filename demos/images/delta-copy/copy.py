#!/usr/bin/env python3
"""Copy one Delta Lake table into a self-contained Iceberg table in the catalog."""

import argparse
import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))

from copy_args import (  # noqa: E402
    overlap_refusal,
    parse_location,
    parse_target,
    quoted_target,
    row_count_refusal,
)
from delta_lineage import MIGRATED_FROM, sql_string_literal  # noqa: E402
from pyspark.sql import SparkSession  # noqa: E402


def main() -> None:
    parser = argparse.ArgumentParser(
        description="Copy one Delta table into a self-contained Iceberg table."
    )
    parser.add_argument("--source", required=True, type=parse_location, help="s3:// Delta table location")
    parser.add_argument(
        "--target", required=True, type=parse_target, help="<catalog>.<namespace>.<table>"
    )
    parser.add_argument(
        "--target-location",
        required=True,
        type=parse_location,
        help="s3:// location for the new Iceberg table",
    )
    args = parser.parse_args()

    source = args.source
    target = args.target
    target_identifier = ".".join(target)
    catalog_name, namespace, _table = target
    target_location = args.target_location

    refusal = overlap_refusal(source, target_location)
    if refusal is not None:
        print(refusal, file=sys.stderr)
        sys.exit(6)

    catalog_uri = os.environ["CATALOG_URI"]
    catalog_token = os.environ["CATALOG_TOKEN"]
    warehouse = os.environ["WAREHOUSE"]
    s3_endpoint = os.environ["S3_ENDPOINT"]
    s3_region = os.environ["S3_REGION"]
    s3_access = os.environ["S3_ACCESS_KEY"]
    s3_secret = os.environ["S3_SECRET_KEY"]
    ssl = "true" if s3_endpoint.startswith("https://") else "false"

    spark = (
        SparkSession.builder.appName("delta-copy")
        .config("spark.ui.enabled", "false")
        .config("spark.master", "local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
        .config("spark.sql.catalog.spark_catalog", "org.apache.spark.sql.delta.catalog.DeltaCatalog")
        .config(f"spark.sql.catalog.{catalog_name}", "org.apache.iceberg.spark.SparkCatalog")
        .config(f"spark.sql.catalog.{catalog_name}.type", "rest")
        .config(f"spark.sql.catalog.{catalog_name}.uri", catalog_uri)
        .config(f"spark.sql.catalog.{catalog_name}.warehouse", warehouse)
        .config(f"spark.sql.catalog.{catalog_name}.token", catalog_token)
        .config(f"spark.sql.catalog.{catalog_name}.rest.auth.type", "oauth2")
        .config(f"spark.sql.catalog.{catalog_name}.io-impl", "org.apache.iceberg.aws.s3.S3FileIO")
        .config(
            f"spark.sql.catalog.{catalog_name}.header.X-Iceberg-Access-Delegation",
            "vended-credentials",
        )
        .config(f"spark.sql.catalog.{catalog_name}.s3.endpoint", s3_endpoint)
        .config(f"spark.sql.catalog.{catalog_name}.s3.region", s3_region)
        .config(f"spark.sql.catalog.{catalog_name}.s3.path-style-access", "true")
        .config(f"spark.sql.catalog.{catalog_name}.s3.access-key-id", s3_access)
        .config(f"spark.sql.catalog.{catalog_name}.s3.secret-access-key", s3_secret)
        .config(f"spark.sql.catalog.{catalog_name}.client.region", s3_region)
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

    # Up front: check the first Delta log file exists through the Hadoop FileSystem.
    log_path = jvm.org.apache.hadoop.fs.Path(
        source + "/_delta_log/00000000000000000000.json"
    )
    log_fs = log_path.getFileSystem(hc)
    if not log_fs.exists(log_path):
        print("no Delta log at the source location", file=sys.stderr)
        sys.exit(3)

    # Check the target namespace exists; never create it.
    namespaces = {
        row[0] for row in spark.sql(f"SHOW NAMESPACES IN `{catalog_name}`").collect()
    }
    if namespace not in namespaces:
        print(
            f"the target namespace {namespace} does not exist in the catalog",
            file=sys.stderr,
        )
        sys.exit(4)

    df = spark.read.format("delta").load(source)
    source_rows = df.count()
    df.createOrReplaceTempView("delta_copy_source")
    spark.sql(
        f"CREATE TABLE {quoted_target(target)} USING iceberg "
        f"LOCATION '{target_location}' AS SELECT * FROM delta_copy_source"
    )
    spark.sql(
        f"ALTER TABLE {quoted_target(target)} SET TBLPROPERTIES "
        f"({sql_string_literal(MIGRATED_FROM)} = {sql_string_literal(source)})"
    )

    copied_rows = spark.sql(
        f"SELECT COUNT(*) FROM {quoted_target(target)}"
    ).collect()[0][0]
    refusal = row_count_refusal(source_rows, copied_rows)
    if refusal is not None:
        print(refusal, file=sys.stderr)
        sys.exit(5)
    print(
        f"copied {source} -> {target_identifier} "
        f"(rows={copied_rows}, location={target_location})"
    )


if __name__ == "__main__":
    main()

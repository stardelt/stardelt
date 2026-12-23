# delta-snapshot tool image

`ghcr.io/stardelt/delta-snapshot:demo` — a dedicated Spark tool image that carries the
pinned `iceberg-delta-lake` / Delta Standalone jar set and snapshots one frozen Delta Lake
table zero-copy into an empty Iceberg table location in the platform's Iceberg catalog.
The platform Spark image stays free of Delta jars; they live only here.

- Base `apache/spark:4.1.4-scala2.13-java17-python3-ubuntu`, pinned by the same digest as
  `platform/images/spark/Dockerfile` (asserted by `tests/test_precheck.py`).
- Ten jars are added at build time (`ADD --checksum=sha256:…` from Maven Central), never
  fetched at pod start: `iceberg-spark-runtime-4.1_2.13-1.12.0`, `iceberg-aws-bundle-1.12.0`,
  `iceberg-delta-lake-1.12.0`, `delta-standalone_2.13-0.6.0`, `delta-storage-2.2.0`,
  `scala-collection-compat_2.13-2.4.3`, `shapeless_2.13-2.3.4`,
  `scala-parallel-collections_2.13-1.0.4`, `hadoop-aws-3.4.2` and `bundle-2.29.52`. The last
  two are the S3A filesystem and AWS SDK v2 the platform Spark image also pins: the base
  image ships hadoop-client without hadoop-aws, and the pre-check reads the Delta log over
  S3A.
- The container runs as uid 1000 with `/work` as its working directory.

## Running

The entrypoint is `/usr/local/bin/stardelt-delta-snapshot`. It requires, and never prints
a value of:

| Variable | Meaning |
|---|---|
| `CATALOG_URI` | the Iceberg REST catalog URI |
| `CATALOG_TOKEN` | the catalog OAuth2 token |
| `WAREHOUSE` | the catalog warehouse name |
| `S3_ENDPOINT` | the S3 endpoint URL |
| `S3_REGION` | the S3 region |
| `S3_ACCESS_KEY` | the S3 access key id |
| `S3_SECRET_KEY` | the S3 secret access key |

A missing variable prints `stardelt-delta-snapshot: <NAME> is not set` to stderr and exits 2.
Arguments are passed on the command line (never the environment):

```console
$ docker run --rm -e CATALOG_URI=… -e CATALOG_TOKEN=… -e WAREHOUSE=… \
    -e S3_ENDPOINT=… -e S3_REGION=… -e S3_ACCESS_KEY=… -e S3_SECRET_KEY=… \
    ghcr.io/stardelt/delta-snapshot:demo \
    --source s3://warehouse/delta/orders \
    --target warehouse.gold.orders \
    --target-location s3://warehouse/iceberg/orders
```

Before any catalog write it reads `_delta_log/00000000000000000000.json` at `--source` and
refuses a protocol above `(1, 2)` (for example column mapping `(2, 7)` or deletion vectors
`(3, 7)`) with the sentence the library raises:

```text
InvalidProtocolVersionException: Delta protocol version (2,7) is too new for this version of Delta Standalone Reader/Writer (1,2)
```

A missing log file prints `no Delta log at the source location` to stderr and exits 3; a
missing target namespace prints `the target namespace <namespace> does not exist in the
catalog` to stderr and exits 4 and is never created. On success it prints:

```text
snapshotted <source> -> <catalog>.<namespace>.<table> (imported_files_count=<n>, snapshots=<n>, location=<target-location>)
warning: the Iceberg table shares the Delta files at <source>; freeze or stop writers to the source, or copy the table instead (a later Delta write or delete breaks it)
```

## Caution: the source must stay frozen

The snapshot shares the Delta files: a later Delta write or delete breaks the Iceberg table.
Freeze or stop writers to the source, or copy the table before snapshotting. The target
location must be empty; Lakekeeper refuses a table whose location holds the Delta files.

## Licences

Apache-2.0: `iceberg-delta-lake` 1.12.0, `delta-standalone` 0.6.0, `delta-storage` 2.2.0,
`scala-collection-compat_2.13` 2.4.3, `shapeless_2.13` 2.3.4,
`scala-parallel-collections_2.13` 1.0.4, `hadoop-aws` 3.4.2, AWS SDK v2 bundle 2.29.52;
Spark 4.1.4 and Iceberg 1.12.0.

## Build and check

```console
$ cd demos && python3 -m unittest discover -s images/delta-snapshot/tests -v
$ hadolint images/delta-snapshot/Dockerfile
$ docker build -t stardelt-delta-snapshot:test -f images/delta-snapshot/Dockerfile .
$ docker run --rm --entrypoint /usr/local/bin/stardelt-delta-snapshot stardelt-delta-snapshot:test
$ docker run --rm --entrypoint python3 stardelt-delta-snapshot:test \
    -c "import sys; sys.path.insert(0, '/opt/delta-snapshot'); import precheck; print(precheck.SNAPSHOT_PROTOCOL)"
```

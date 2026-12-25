# delta-copy tool image

`ghcr.io/stardelt/delta-copy:demo` — a dedicated Spark tool image that carries the
pinned Delta Spark 4.3.1 jars next to the Iceberg 1.12.0 jars, reads any Delta protocol
(including column mapping `(2,7)` and deletion vectors `(3,7)`) and writes a
self-contained Iceberg table into the platform's Iceberg catalog with a row-count check.
The platform Spark image stays free of Delta jars; they live only here.

- Base `apache/spark:4.1.4-scala2.13-java17-python3-ubuntu`, pinned by the same digest as
  `platform/images/spark/Dockerfile` (asserted by `tests/test_copy_args.py`).
- Nine jars are added at build time (`ADD --checksum=sha256:…` from Maven Central), never
  fetched at pod start: `iceberg-spark-runtime-4.1_2.13-1.12.0`, `iceberg-aws-bundle-1.12.0`,
  `hadoop-aws-3.4.2`, `bundle-2.29.52`, `delta-spark_2.13-4.3.1`, `delta-storage-4.3.1`,
  `delta-kernel-api-4.3.1`, `delta-kernel-defaults-4.3.1` and
  `delta-kernel-unitycatalog-4.3.1`. The hadoop-aws and AWS SDK bundle are the S3A
  filesystem and SDK v2 the platform Spark image also pins.
- The container runs as uid 1000 with `/work` as its working directory.

## Running

The entrypoint is `/usr/local/bin/stardelt-delta-copy`. It requires, and never prints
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

A missing variable prints `stardelt-delta-copy: <NAME> is not set` to stderr and exits 2.
Arguments are passed on the command line (never the environment):

| Argument | Meaning |
|---|---|
| `--source` | the `s3://<bucket>/<prefix>` Delta table location |
| `--target` | the Iceberg table as `<catalog>.<namespace>.<table>` |
| `--target-location` | the `s3://<bucket>/<prefix>` location for the new Iceberg table |

A backslash is refused in either location.

```console
$ docker run --rm -e CATALOG_URI=… -e CATALOG_TOKEN=… -e WAREHOUSE=… \
    -e S3_ENDPOINT=… -e S3_REGION=… -e S3_ACCESS_KEY=… -e S3_SECRET_KEY=… \
    ghcr.io/stardelt/delta-copy:demo \
    --source s3://warehouse/delta/orders \
    --target warehouse.gold.orders \
    --target-location s3://warehouse/iceberg/orders
```

The target namespace must already exist; it is never created.

Exit codes:

| Code | Meaning |
|---|---|
| 2 | a required environment variable is missing, or an argument is invalid |
| 3 | no Delta log at the source location |
| 4 | the target namespace does not exist in the catalog (never created) |
| 5 | the row count of the copied table differs from the source; the table is left for inspection |
| 6 | the target location equals, is inside, or is above the source |

On success it prints:

```text
copied <source> -> <catalog>.<namespace>.<table> (rows=<n>, location=<target-location>)
```

## Licences

Apache-2.0: `iceberg-spark-runtime-4.1_2.13` 1.12.0, `iceberg-aws-bundle` 1.12.0,
`delta-spark_2.13` 4.3.1, `delta-storage` 4.3.1, `delta-kernel-api` 4.3.1,
`delta-kernel-defaults` 4.3.1, `delta-kernel-unitycatalog` 4.3.1, `hadoop-aws` 3.4.2,
AWS SDK v2 bundle 2.29.52; Spark 4.1.4.

## Build and check

```console
$ cd demos && python3 -m unittest discover -s images/delta-copy/tests -v
$ hadolint images/delta-copy/Dockerfile
$ docker build -t stardelt-delta-copy:test -f images/delta-copy/Dockerfile .
$ docker run --rm --entrypoint /usr/local/bin/stardelt-delta-copy stardelt-delta-copy:test
$ docker run --rm --entrypoint python3 stardelt-delta-copy:test \
    -c "import sys; sys.path.insert(0, '/opt/delta-copy'); import copy_args; print(copy_args.MAX_LOCATION)"
```

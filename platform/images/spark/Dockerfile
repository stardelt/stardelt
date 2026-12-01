# syntax=docker/dockerfile:1.7
# stardelt's Spark image: Apache Spark 4.1 (Spark Connect server) plus the
# Iceberg runtime, AWS bundle, and Kafka source connector that the upstream
# image does not ship.
#
# Why a derived image instead of `spark.jars.packages`: the platform installs
# from pinned artifacts, not from Maven Central at pod startup (master spec §4,
# "sovereign by default"). The jars are fetched once, at image build time,
# verified against the SHA-256 checksums Maven Central publishes, and then
# delivered by the registry like every other layer.
#
# Built by .github/workflows/image.yml; a push to main publishes `dev` and
# `sha-<short>`. Resolve the tag to a digest when rolling the dev cluster
# (`make pin-images`, which also updates the runtime catalogue).
#
# 4.1.4 is the current Spark 4.1 release and 1.12.0 the Iceberg release that
# publishes `iceberg-spark-runtime-4.1_2.13`. Renovate updates the base image;
# bump ICEBERG_VERSION by hand and keep both on the same Spark minor.
FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu@sha256:c67c7b23fc68fad1d7fd175fa22680722635feccea68dec97afb9f3ff9deeda5

ARG ICEBERG_VERSION=1.12.0

USER root

# Iceberg's Spark runtime: catalog implementations, the Spark extensions, and
# the Iceberg SQL syntax extension Spark loads through spark.sql.extensions.
# A mismatched Scala/Spark ABI is the common failure here, which is why the
# artifact name carries both (`-4.1_2.13-`) and the version is pinned.
ADD --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/${ICEBERG_VERSION}/iceberg-spark-runtime-4.1_2.13-${ICEBERG_VERSION}.jar \
    /opt/spark/jars/iceberg-spark-runtime.jar

# S3FileIO and the AWS SDK v2 it needs. The REST catalog vends a table-scoped
# credential on every load (#75, #840) and S3FileIO signs the data request with
# it: the shared Connect server configures no static key on its driver or its
# executors.
ADD --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar \
    /opt/spark/jars/iceberg-aws-bundle.jar

# Hadoop's S3A filesystem, so a notebook can read *public* S3 buckets with
# `s3a://` (and `s3://`, mapped to the same class in the runtime catalogue).
# The upstream image ships hadoop-client 3.4.2 without hadoop-aws, so
# org.apache.hadoop.fs.s3a.S3AFileSystem does not exist. hadoop-aws must match
# that client version exactly. S3A is pinned to the *anonymous* credentials
# provider in the runtime catalogue and never signs with a vended table credential —
# that belongs to Iceberg's S3FileIO, which is a different client.
#
# hadoop-aws 3.4.2 needs AWS SDK v2 at the version its pom names
# (`aws-java-sdk-v2.version` of hadoop-project 3.4.2 = 2.29.52), shipped as the
# single `software.amazon.awssdk:bundle` artifact; a different SDK version fails
# at the first S3 call. The bundle is ~612 MiB uncompressed (under the 700 MiB
# gate in platform#347; the per-module alternative was not needed).
#
# `--chmod=0644` on these two ADDs, not a `chmod` in the RUN below: the bundle
# is large enough that a chmod would copy the whole file up into a second
# ~536 MiB layer. The RUN still covers the Iceberg jars. Apache-2.0.
ADD --checksum=sha256:d2d24e6b715b5656b9d238bf13b6682a07e2004dd36aad74a73aeb854319f4d9 --chmod=0644 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar \
    /opt/spark/jars/hadoop-aws-3.4.2.jar
ADD --checksum=sha256:62638f33045690c6bc5e496b54b0b2e89a9ad38cbedacdf6e017fea6bc85f55c --chmod=0644 \
    https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar \
    /opt/spark/jars/bundle-2.29.52.jar

# The Kafka source for a StreamApp (D42): `readStream.format("kafka")` needs this
# connector, which upstream Spark does not ship. Spark 4.1.4 is Scala 2.13, so the
# artifact is the `_2.13` one at the same version as the base image; a 2.12 jar
# links against a different Spark ABI. The remaining three are its runtime deps:
# spark-token-provider (same version), kafka-clients 3.9.1 and commons-pool2
# 2.12.1 — the image's commons-pool-1.5.4 is the v1 API and is not it. lz4,
# snappy, zstd, jsr305 and slf4j come from the base image already.
ADD --checksum=sha256:94f9514f64b319aa31c3b2061bf2fb75700f82e14845fda71337a13696855710 \
    https://repo1.maven.org/maven2/org/apache/spark/spark-sql-kafka-0-10_2.13/4.1.4/spark-sql-kafka-0-10_2.13-4.1.4.jar \
    /opt/spark/jars/spark-sql-kafka-0-10_2.13.jar
ADD --checksum=sha256:b641257bf720279865206a9cd8d69691c8004bc18e653829c6e1aa1d748c6716 \
    https://repo1.maven.org/maven2/org/apache/spark/spark-token-provider-kafka-0-10_2.13/4.1.4/spark-token-provider-kafka-0-10_2.13-4.1.4.jar \
    /opt/spark/jars/spark-token-provider-kafka-0-10_2.13.jar
ADD --checksum=sha256:7568b998572d256f0b7bc0afdc1b7a2588b8b08415c62ce314c864a6851ae9d9 \
    https://repo1.maven.org/maven2/org/apache/kafka/kafka-clients/3.9.1/kafka-clients-3.9.1.jar \
    /opt/spark/jars/kafka-clients-3.9.1.jar
ADD --checksum=sha256:5273c8bc8c0dca2211175c0d27efbd7228efae99689aac001a8e1ef8e872e9ef \
    https://repo1.maven.org/maven2/org/apache/commons/commons-pool2/2.12.1/commons-pool2-2.12.1.jar \
    /opt/spark/jars/commons-pool2-2.12.1.jar

# `ADD <url>` lands the file as mode 0600; the container runs as the `spark`
# user (uid 185), so make the jars world-readable or the JVM cannot load them.
RUN chmod 0644 /opt/spark/jars/iceberg-spark-runtime.jar /opt/spark/jars/iceberg-aws-bundle.jar \
    /opt/spark/jars/hadoop-aws-3.4.2.jar /opt/spark/jars/bundle-2.29.52.jar \
    /opt/spark/jars/spark-sql-kafka-0-10_2.13.jar /opt/spark/jars/spark-token-provider-kafka-0-10_2.13.jar \
    /opt/spark/jars/kafka-clients-3.9.1.jar /opt/spark/jars/commons-pool2-2.12.1.jar

# --- Catalog identity from a projected token file ---------------------------
# A workload signs in to the catalog with its ServiceAccount's projected token
# (the projected token's audience is `stardelt-catalog-workload`), which the
# kubelet rewrites before it expires (#492, #769 measured it). Iceberg loads a
# custom `rest.auth.type` with `(String)` and hands the catalog properties to
# `catalogSession`; this class reads the file inside every `authenticate`, so a
# long job survives a rotation without a restart. Compiled here and checked
# here: a class that caches the token fails the build (the check writes a second
# token and compares the header).
#
# The jar goes to /opt/spark/jars so the driver and every executor have it on
# the classpath without a `spark.driver.extraClassPath` setting. Apache-2.0.
#
# The sources arrive as a bind mount, not a COPY: a `rm` in a later layer would
# only hide them from the final filesystem, they would stay in the COPY layer.
# A build mount leaves no layer behind and the RUN below still throws away the
# class files it compiled.
RUN --mount=type=bind,source=TokenFileAuthManager.java,target=/src/TokenFileAuthManager.java \
    --mount=type=bind,source=TokenFileAuthManagerCheck.java,target=/src/TokenFileAuthManagerCheck.java \
    mkdir -p /tmp/stardelt-auth/classes /opt/spark/jars \
    && javac -cp /opt/spark/jars/iceberg-spark-runtime.jar -d /tmp/stardelt-auth/classes \
         /src/TokenFileAuthManager.java \
         /src/TokenFileAuthManagerCheck.java \
    && java -cp /tmp/stardelt-auth/classes:/opt/spark/jars/iceberg-spark-runtime.jar \
         io.stardelt.iceberg.TokenFileAuthManagerCheck \
    && jar --create --file /opt/spark/jars/stardelt-iceberg-auth.jar \
         -C /tmp/stardelt-auth/classes . \
    && chmod 0644 /opt/spark/jars/stardelt-iceberg-auth.jar \
    && rm -rf /tmp/stardelt-auth

# --- Python on the workers: the notebook's Python minor ----------------------
# Python code travels to a worker as a pickle: the notebook pickles it on the
# client (Python 3.13, pyspark 4.2.0), the executor unpickles and runs it.
# PySpark compares *minor* versions and refuses anything else —
#
#   [PYTHON_VERSION_MISMATCH] Python in worker has different version: 3.10
#   than that in driver: 3.13, PySpark cannot run with different minor versions
#
# — which is every UDF, pandas UDF, mapInPandas/applyInPandas, foreach and
# foreachPartition (platform#369). The Ubuntu `python3` in this image (3.10.12)
# stays: it belongs to Spark's own scripts. The workers get a standalone CPython
# from python-build-standalone (PSF licence, the `install_only` archive for
# x86_64-linux-gnu), checksum-verified at build time like the jars above. 3.13.16
# is the 3.13 patch of the 20261020 release; only the minor version has to match
# the notebook.
# keep both on the same Python minor: Spark Connect UDFs fail otherwise
# The archive's minor must equal the notebook image's `ARG STARDELL_PYTHON_MINOR`:
# `scripts/check-python-parity.sh` fails `make lint` when the two drift apart.
#
# pandas, pyarrow and numpy are the notebook image's exact versions
# (images/jupyter/Dockerfile): a pandas UDF pickles pandas objects on the client
# and rebuilds them in the worker, so the two sides must agree. Apart from the
# CLI's five dependencies below, nothing else is installed — a library a user
# imports inside a UDF is not on the executor, and that is stated in the
# quickstart.
ADD --checksum=sha256:0ad293ecda8ea93a28e4a6b5e9cc20ae74be15aafed75be04418b8f82bd0d0da \
    https://github.com/astral-sh/python-build-standalone/releases/download/20261020/cpython-3.13.16%2B20261020-x86_64-unknown-linux-gnu-install_only.tar.gz \
    /tmp/python-3.13.tar.gz
# One RUN: extract, install, and chmod in the same layer, so the `chmod -R` only
# touches metadata of files this layer creates (a later chmod would copy the
# whole tree up into a second layer). `a+rX` because uid 185 runs the image.
# The five after pyarrow are `spark-pipelines`' Python dependencies: the CLI is a
# Spark Connect client and refuses to start without them (platform#1386 S0a,
# `pyspark/sql/connect/utils.py:check_dependencies`). They are the versions the
# S0a spike ran with. Do not bump numpy/pandas/pyarrow here: their minor versions
# must equal the notebook image's (`scripts/check-python-parity.sh`).
RUN mkdir -p /opt/python313 \
    && tar -xzf /tmp/python-3.13.tar.gz --strip-components=1 -C /opt/python313 \
    && rm /tmp/python-3.13.tar.gz \
    && /opt/python313/bin/python3 -m pip install --no-cache-dir \
        numpy==2.5.4 pandas==2.2.3 pyarrow==18.1.0 \
        pyyaml==6.0.3 grpcio==1.85.1 grpcio-status==1.85.1 \
        googleapis-common-protos==1.76.0 zstandard==0.25.0 \
    && chmod -R a+rX /opt/python313 \
    && /opt/python313/bin/python3 -c "import sys, numpy, pandas, pyarrow, yaml, grpc, grpc_status, google.protobuf, zstandard; \
        print('worker python', sys.version.split()[0], '| numpy', numpy.__version__, \
              '| pandas', pandas.__version__, '| pyarrow', pyarrow.__version__, \
              '| pyyaml', yaml.__version__, '| grpcio', grpc.__version__, \
              '| zstandard', zstandard.__version__)"

# Both the driver and the executors (same image) start their Python workers
# through these. Set here, once, rather than in the ConfigMap: a pod that runs
# this image outside the Deployment — a debug shell, a future job — gets the
# same interpreter. `spark.pyspark.python` stays unset on purpose; one place.
ENV PYSPARK_PYTHON=/opt/python313/bin/python3 \
    PYSPARK_DRIVER_PYTHON=/opt/python313/bin/python3

# Starts the Connect server in the foreground and fills in the one address that
# only exists at runtime (the driver's pod IP). See the file for the details.
COPY spark-connect-entrypoint.sh /opt/spark/bin/stardelt-connect-server
RUN chmod 0755 /opt/spark/bin/stardelt-connect-server

# The upstream image runs as the `spark` user (uid 185); keep it that way.
USER 185

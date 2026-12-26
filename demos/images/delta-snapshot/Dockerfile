# syntax=docker/dockerfile:1.7
# The delta-snapshot tool image: pinned Iceberg/Delta jars on the platform's Spark base,
# the pure Delta protocol pre-check and the one-table zero-copy snapshot wrapper.
#
# Base digest matches platform/images/spark/Dockerfile (asserted by tests/test_precheck.py).
FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu@sha256:c67c7b23fc68fad1d7fd175fa22680722635feccea68dec97afb9f3ff9deeda5

USER 0

ADD --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 --chmod=0644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
    /opt/spark/jars/iceberg-spark-runtime-4.1_2.13-1.12.0.jar
ADD --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 --chmod=0644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
    /opt/spark/jars/iceberg-aws-bundle-1.12.0.jar
ADD --checksum=sha256:df33932fdb173092abe8602424e1075871f2ebe99da7bbeacd3bd3a7c5371f57 --chmod=0644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-delta-lake/1.12.0/iceberg-delta-lake-1.12.0.jar \
    /opt/spark/jars/iceberg-delta-lake-1.12.0.jar
ADD --checksum=sha256:bd7cecf2d785afabbe7a457744dd26f4ecfbd6ca388fb001c8d2da3d0ea09af5 --chmod=0644 \
    https://repo1.maven.org/maven2/io/delta/delta-standalone_2.13/0.6.0/delta-standalone_2.13-0.6.0.jar \
    /opt/spark/jars/delta-standalone_2.13-0.6.0.jar
ADD --checksum=sha256:00a0767a5af5731c29f3b4be44b0435a76719a204127d4055a55fa5d4cd51c64 --chmod=0644 \
    https://repo1.maven.org/maven2/io/delta/delta-storage/2.2.0/delta-storage-2.2.0.jar \
    /opt/spark/jars/delta-storage-2.2.0.jar
ADD --checksum=sha256:7f71f1404ce6b54b2f854b0f6c5a5e06c0d915043e44b697a25adf2da573a09e --chmod=0644 \
    https://repo1.maven.org/maven2/org/scala-lang/modules/scala-collection-compat_2.13/2.4.3/scala-collection-compat_2.13-2.4.3.jar \
    /opt/spark/jars/scala-collection-compat_2.13-2.4.3.jar
ADD --checksum=sha256:f964a956c56eb4f26dc1bc04deb6e82507aa6895973a988725e20385baac0d75 --chmod=0644 \
    https://repo1.maven.org/maven2/com/chuusai/shapeless_2.13/2.3.4/shapeless_2.13-2.3.4.jar \
    /opt/spark/jars/shapeless_2.13-2.3.4.jar
ADD --checksum=sha256:68f266c4fa37cb20a76e905ad940e241190ce288b7e4a9877f1dd1261cd1a9a7 --chmod=0644 \
    https://repo1.maven.org/maven2/org/scala-lang/modules/scala-parallel-collections_2.13/1.0.4/scala-parallel-collections_2.13-1.0.4.jar \
    /opt/spark/jars/scala-parallel-collections_2.13-1.0.4.jar
# Hadoop S3A and the AWS SDK v2 it needs (same pins as platform/images/spark/Dockerfile):
# the base image ships hadoop-client 3.4.2 without hadoop-aws, and the pre-check and Delta
# reader open s3:// through S3AFileSystem.
ADD --checksum=sha256:d2d24e6b715b5656b9d238bf13b6682a07e2004dd36aad74a73aeb854319f4d9 --chmod=0644 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar \
    /opt/spark/jars/hadoop-aws-3.4.2.jar
ADD --checksum=sha256:62638f33045690c6bc5e496b54b0b2e89a9ad38cbedacdf6e017fea6bc85f55c --chmod=0644 \
    https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar \
    /opt/spark/jars/bundle-2.29.52.jar

COPY images/delta-snapshot/precheck.py images/delta-snapshot/snapshot.py images/delta_lineage.py /opt/delta-snapshot/
COPY images/delta-snapshot/stardelt-delta-snapshot /usr/local/bin/stardelt-delta-snapshot
RUN chmod 0755 /usr/local/bin/stardelt-delta-snapshot
USER 1000
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/stardelt-delta-snapshot"]

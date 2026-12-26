# syntax=docker/dockerfile:1.7
# The delta-copy tool image: pinned Iceberg and Delta Spark 4.3.1 jars on the platform's
# Spark base, and the Spark program that reads any Delta protocol and writes a
# self-contained Iceberg table into the platform catalog with a row-count check.
#
# Base digest matches platform/images/spark/Dockerfile (asserted by tests/test_copy_args.py).
FROM apache/spark:4.1.4-scala2.13-java17-python3-ubuntu@sha256:c67c7b23fc68fad1d7fd175fa22680722635feccea68dec97afb9f3ff9deeda5

USER 0

ADD --checksum=sha256:3123c3798af642dd537230923548e013ef41cc28b6626e5225808cf5670a0f82 --chmod=0644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-spark-runtime-4.1_2.13/1.12.0/iceberg-spark-runtime-4.1_2.13-1.12.0.jar \
    /opt/spark/jars/iceberg-spark-runtime-4.1_2.13-1.12.0.jar
ADD --checksum=sha256:dd7e49ffa4ac9b215bed846581991259e3aec9bb2fa08d6cec029c46cd66d957 --chmod=0644 \
    https://repo1.maven.org/maven2/org/apache/iceberg/iceberg-aws-bundle/1.12.0/iceberg-aws-bundle-1.12.0.jar \
    /opt/spark/jars/iceberg-aws-bundle-1.12.0.jar
# Hadoop S3A and the AWS SDK v2 it needs (same pins as platform/images/spark/Dockerfile).
ADD --checksum=sha256:d2d24e6b715b5656b9d238bf13b6682a07e2004dd36aad74a73aeb854319f4d9 --chmod=0644 \
    https://repo1.maven.org/maven2/org/apache/hadoop/hadoop-aws/3.4.2/hadoop-aws-3.4.2.jar \
    /opt/spark/jars/hadoop-aws-3.4.2.jar
ADD --checksum=sha256:62638f33045690c6bc5e496b54b0b2e89a9ad38cbedacdf6e017fea6bc85f55c --chmod=0644 \
    https://repo1.maven.org/maven2/software/amazon/awssdk/bundle/2.29.52/bundle-2.29.52.jar \
    /opt/spark/jars/bundle-2.29.52.jar
# Delta Spark 4.3.1 reads every Delta protocol, including column mapping (2,7) and
# deletion vectors (3,7). Apache-2.0.
ADD --checksum=sha256:ebf35a4383f0a653c3ee3c7882c0edcac2f846be31ac61af4b96ccfaaf36c171 --chmod=0644 \
    https://repo1.maven.org/maven2/io/delta/delta-spark_2.13/4.3.1/delta-spark_2.13-4.3.1.jar \
    /opt/spark/jars/delta-spark_2.13-4.3.1.jar
ADD --checksum=sha256:577c12c7e371be4c041714fb48e88ad86e3c3512beea2bdaffbe7a4debf79718 --chmod=0644 \
    https://repo1.maven.org/maven2/io/delta/delta-storage/4.3.1/delta-storage-4.3.1.jar \
    /opt/spark/jars/delta-storage-4.3.1.jar
ADD --checksum=sha256:b081b818d6f5686c7d6406588af72c9f8baf6765a41ada8197364aef90a260e8 --chmod=0644 \
    https://repo1.maven.org/maven2/io/delta/delta-kernel-api/4.3.1/delta-kernel-api-4.3.1.jar \
    /opt/spark/jars/delta-kernel-api-4.3.1.jar
ADD --checksum=sha256:27471cca7dd7a36289af2c8d52d2babb37e9e5a13cdaaea76730120f4c72e62f --chmod=0644 \
    https://repo1.maven.org/maven2/io/delta/delta-kernel-defaults/4.3.1/delta-kernel-defaults-4.3.1.jar \
    /opt/spark/jars/delta-kernel-defaults-4.3.1.jar
ADD --checksum=sha256:a288342b7e53da34a608a1a227c8109aa4681fcb582da499ed19347f2193362b --chmod=0644 \
    https://repo1.maven.org/maven2/io/delta/delta-kernel-unitycatalog/4.3.1/delta-kernel-unitycatalog-4.3.1.jar \
    /opt/spark/jars/delta-kernel-unitycatalog-4.3.1.jar

COPY images/delta-copy/copy.py images/delta-copy/copy_args.py images/delta_lineage.py /opt/delta-copy/
COPY images/delta-copy/stardelt-delta-copy /usr/local/bin/stardelt-delta-copy
RUN chmod 0755 /usr/local/bin/stardelt-delta-copy
USER 1000
WORKDIR /work
ENTRYPOINT ["/usr/local/bin/stardelt-delta-copy"]

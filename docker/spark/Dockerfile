FROM python:3.11-slim-bullseye AS python311

# =============================================================================
# Image Spark dùng chung: master, worker; là stage nguồn cho image Airflow.
# Spark 3.5.0 + Iceberg 1.4.3 + S3A + JDBC (Oracle, Postgres). Jar nướng sẵn, không dùng --packages.
# =============================================================================
FROM apache/spark:3.5.0-python3

USER root

COPY --from=python311 /usr/local /usr/local

ARG ICEBERG_VERSION=1.4.3
ARG HADOOP_VERSION=3.3.4
ARG AWS_SDK_VERSION=1.12.262
ARG ORACLE_JDBC_VERSION=21.9.0.0
ARG PG_JDBC_VERSION=42.7.3

ENV SPARK_JARS_DIR=/opt/spark/jars

# iceberg-aws-bundle chứa AWS SDK v2 mà S3FileIO bắt buộc; aws-java-sdk-bundle (v1) là cho hadoop-aws (s3a).
RUN set -eux; \
    MAVEN="https://repo1.maven.org/maven2"; \
    get() { curl -fsSL "$1" -o "${SPARK_JARS_DIR}/$(basename "$1")"; }; \
    get "${MAVEN}/org/apache/iceberg/iceberg-spark-runtime-3.5_2.12/${ICEBERG_VERSION}/iceberg-spark-runtime-3.5_2.12-${ICEBERG_VERSION}.jar"; \
    get "${MAVEN}/org/apache/iceberg/iceberg-aws-bundle/${ICEBERG_VERSION}/iceberg-aws-bundle-${ICEBERG_VERSION}.jar"; \
    get "${MAVEN}/org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}/hadoop-aws-${HADOOP_VERSION}.jar"; \
    get "${MAVEN}/com/amazonaws/aws-java-sdk-bundle/${AWS_SDK_VERSION}/aws-java-sdk-bundle-${AWS_SDK_VERSION}.jar"; \
    get "${MAVEN}/com/oracle/database/jdbc/ojdbc11/${ORACLE_JDBC_VERSION}/ojdbc11-${ORACLE_JDBC_VERSION}.jar"; \
    get "${MAVEN}/org/postgresql/postgresql/${PG_JDBC_VERSION}/postgresql-${PG_JDBC_VERSION}.jar"; \
    ls "${SPARK_JARS_DIR}"/iceberg-aws-bundle-*.jar

# Python phụ trợ cho job (đọc YAML, ghi ops/Postgres, test)
RUN apt-get update && apt-get install -y --no-install-recommends \
        libbz2-1.0 libffi7 libgdbm6 liblzma5 libncursesw6 libreadline8 libsqlite3-0 libssl1.1 libtinfo6 libuuid1 tzdata zlib1g \
    && rm -rf /var/lib/apt/lists/* \
    && python3.11 -c "import bz2, ctypes, lzma, readline, sqlite3, ssl" \
    && python3.11 -m pip install --no-cache-dir PyYAML==6.0.1 psycopg2-binary==2.9.9 pytest==8.2.2

# Tắt cảnh báo "Cannot locate configuration" của S3A metrics
RUN mkdir -p /opt/spark/conf /opt/spark/work \
    && touch /opt/spark/conf/hadoop-metrics2-s3a-file-system.properties /opt/spark/conf/hadoop-metrics2.properties \
    && chown spark:spark /opt/spark/work

# py4j có tên file chứa version; symlink để PYTHONPATH không phụ thuộc version
RUN ln -sf /opt/spark/python/lib/py4j-*-src.zip /opt/spark/python/lib/py4j-src.zip

ENV PATH="/usr/local/bin:${PATH}" \
    PYTHONPATH=/opt/project:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYSPARK_PYTHON=/usr/local/bin/python3.11 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.11

USER spark

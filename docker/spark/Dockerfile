FROM python:3.11-slim-bullseye@sha256:9e25f400253a5fa3191813d6a67eb801ca1e6f012b3bd2588fa6920b59e3eba6 AS python311

# =============================================================================
# Image Spark dùng chung: master, worker; là stage nguồn cho image Airflow.
# Spark 3.5.10 + Iceberg 1.7.2 + S3A + JDBC (Oracle, Postgres). Jar nướng sẵn, không dùng --packages.
# =============================================================================
FROM apache/spark:3.5.10-python3@sha256:d79ec39f0552167c9f706ba372458a41b608ffe2f7227dd9e692f653361b377a

USER root

COPY --from=python311 /usr/local /usr/local
# Python ở trên build trên Debian 11, còn image Spark 3.5.10 là Ubuntu 22.04 không có gói libssl1.1 và libffi7:
# mang theo đúng ba thư viện của chính image Python đó, không ghi đè bản của Ubuntu.
COPY --from=python311 /usr/lib/*-linux-gnu/libssl.so.1.1 /usr/lib/*-linux-gnu/libcrypto.so.1.1 \
     /usr/lib/*-linux-gnu/libffi.so.7.1.0 /usr/local/lib/

ENV SPARK_JARS_DIR=/opt/spark/jars
COPY jars.lock /tmp/merchantpulse-jars.lock
RUN set -eu; while read -r checksum artifact; do \
      curl -fsSL "https://repo.maven.apache.org/maven2/${artifact}" -o "${SPARK_JARS_DIR}/$(basename "$artifact")"; \
      echo "$checksum  ${SPARK_JARS_DIR}/$(basename "$artifact")" | sha256sum -c -; \
    done < /tmp/merchantpulse-jars.lock
COPY constraints.txt /tmp/merchantpulse-constraints.txt

# Python phụ trợ cho job (đọc YAML, ghi ops/Postgres, test)
RUN apt-get update && apt-get install -y --no-install-recommends \
        libbz2-1.0 libgdbm6 liblzma5 libncursesw6 libreadline8 libsqlite3-0 libtinfo6 libuuid1 tzdata zlib1g \
    && rm -rf /var/lib/apt/lists/* && ldconfig \
    && python3.11 -c "import bz2, ctypes, lzma, readline, sqlite3, ssl" \
    && python3.11 -m pip install --constraint /tmp/merchantpulse-constraints.txt --no-cache-dir PyYAML==6.0.1 psycopg2-binary==2.9.9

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

# =============================================================================
# Airflow 2.10 (LocalExecutor) + Spark client (spark-submit chạy driver ngay trong task).
# Build image Spark trước: docker compose build spark-master
# =============================================================================
FROM merchant-spark:3.5.0 AS spark-stage

FROM apache/airflow:2.10.0

USER root

# Java 17 cho spark-submit (Spark 3.5 chạy được trên 17). Symlink để JAVA_HOME không phụ thuộc kiến trúc.
RUN apt-get update && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && rm -rf /var/lib/apt/lists/* \
    && JAVA_BIN=$(readlink -f /usr/bin/java) \
    && ln -sfn "$(dirname "$(dirname "$JAVA_BIN")")" /usr/local/lib/jvm-17

COPY --from=spark-stage /opt/spark /opt/spark

ENV JAVA_HOME=/usr/local/lib/jvm-17 \
    SPARK_HOME=/opt/spark \
    PATH=$PATH:/opt/spark/bin \
    PYTHONPATH=/opt/project:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip

USER airflow

# PIP_CONSTRAINT="" để tránh hash mismatch khi PyPI re-upload gói trong file constraint của image gốc.
RUN PIP_CONSTRAINT="" pip install --no-cache-dir \
    apache-airflow-providers-apache-spark==4.8.0 \
    apache-airflow-providers-postgres==5.10.0 \
    apache-airflow-providers-common-sql==1.12.0 \
    apache-airflow-providers-sftp==4.10.3 \
    PyYAML==6.0.1 \
    paramiko==3.4.0 \
    oracledb==2.2.1 \
    boto3

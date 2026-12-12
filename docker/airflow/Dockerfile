# =============================================================================
# Airflow 2.10 (LocalExecutor) + Spark client (spark-submit chạy driver ngay trong task).
# Build image Spark trước: docker compose build spark-master
# =============================================================================
FROM merchant-spark:3.5.0-py311 AS spark-stage

FROM apache/airflow:2.10.0-python3.11

USER root

RUN apt-get update && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*

# Dùng cùng Java runtime với Spark master/worker để spark-submit không phụ thuộc package apt khác.
COPY --from=spark-stage /opt/java/openjdk /opt/java/openjdk
COPY --from=spark-stage /opt/spark /opt/spark

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH=/opt/java/openjdk/bin:$PATH:/opt/spark/bin \
    PYTHONPATH=/opt/project:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYSPARK_PYTHON=/usr/local/bin/python3.11 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.11

USER airflow

# PIP_CONSTRAINT="" để tránh hash mismatch khi PyPI re-upload gói trong file constraint của image gốc.
# Spark đã cung cấp PySpark 3.5.0 trong /opt/spark/python; provider này dùng spark-submit.
RUN PIP_CONSTRAINT="" pip install --no-cache-dir --no-deps \
    apache-airflow-providers-apache-spark==4.8.0 \
    && PIP_CONSTRAINT="" pip install --no-cache-dir \
    apache-airflow-providers-postgres==5.10.0 \
    apache-airflow-providers-common-sql==1.14.1 \
    apache-airflow-providers-sftp==4.10.3 \
    PyYAML==6.0.1 \
    paramiko==3.4.0 \
    oracledb==2.2.1 \
    boto3

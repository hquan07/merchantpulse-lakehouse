# =============================================================================
# Airflow 3.4 (LocalExecutor) + Spark client (spark-submit chạy driver ngay trong task).
# Build image Spark trước: docker compose build spark-master
# =============================================================================
ARG SPARK_IMAGE=merchant-spark:3.5.10-py311-v0.2.0
FROM ${SPARK_IMAGE} AS spark-stage

FROM apache/airflow:3.4.1-python3.11@sha256:63b669918abcfc0588dbf7c90328d049919094faa58b268881552aef331a8a5b

USER root

RUN apt-get update && apt-get install -y --no-install-recommends procps \
    && rm -rf /var/lib/apt/lists/*

# Dùng cùng Java runtime với Spark master/worker để spark-submit không phụ thuộc package apt khác.
COPY --from=spark-stage /opt/java/openjdk /opt/java/openjdk
COPY --from=spark-stage /opt/spark /opt/spark
# Driver gửi PYSPARK_PYTHON sang worker, nên đường dẫn Python phải giống nhau ở cả hai image
RUN ln -s /usr/python/bin/python3.11 /usr/local/bin/python3.11

ENV JAVA_HOME=/opt/java/openjdk \
    SPARK_HOME=/opt/spark \
    PATH=/opt/java/openjdk/bin:$PATH:/opt/spark/bin \
    PYTHONPATH=/opt/project:/opt/spark/python:/opt/spark/python/lib/py4j-src.zip \
    PYSPARK_PYTHON=/usr/local/bin/python3.11 \
    PYSPARK_DRIVER_PYTHON=/usr/local/bin/python3.11

USER airflow
COPY constraints.txt /tmp/merchantpulse-constraints.txt

# PIP_CONSTRAINT="" để tránh hash mismatch khi PyPI re-upload gói trong file constraint của image gốc.
# Provider Spark từ 6.0 đòi pyspark-client 4, gói này ghi đè pyspark 3.5; 5.6.0 là bản cuối dùng được với Spark 3.5.
RUN PIP_CONSTRAINT="" pip install --constraint /tmp/merchantpulse-constraints.txt --no-cache-dir \
    apache-airflow==3.4.1 \
    apache-airflow-providers-apache-spark==5.6.0 \
    apache-airflow-providers-postgres==7.1.2 \
    apache-airflow-providers-common-sql==3.2.0 \
    apache-airflow-providers-sftp==7.0.0 \
    apache-airflow-providers-standard==1.22.1 \
    apache-airflow-providers-fab==3.12.0 \
    psycopg2-binary PyYAML paramiko oracledb boto3 \
    pyspark==3.5.10 \
    py4j==0.10.9.7 \
    && pip check

# Image chạy data generator và các script demo Python nhẹ (không cần Spark).
# Pin version để học viên chạy lại ra cùng kết quả.
FROM python:3.11-slim

RUN pip install --no-cache-dir \
        psycopg2-binary==2.9.9 \
        PyYAML==6.0.1 \
        oracledb==2.2.1

ENV PYTHONPATH=/opt/project \
    PYTHONUNBUFFERED=1
WORKDIR /opt/project

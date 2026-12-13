# Image chạy data generator và các script demo Python nhẹ (không cần Spark).
# Pin version để học viên chạy lại ra cùng kết quả.
FROM python:3.11-slim@sha256:7032841967d07aa3353905945dc186901c89b6b319c61425f4439f677a4a8a34

COPY constraints.txt /tmp/merchantpulse-constraints.txt
RUN pip install --constraint /tmp/merchantpulse-constraints.txt --no-cache-dir \
        psycopg2-binary==2.9.9 \
        PyYAML==6.0.1 \
        oracledb==2.2.1

ENV PYTHONPATH=/opt/project \
    PYTHONUNBUFFERED=1
WORKDIR /opt/project
